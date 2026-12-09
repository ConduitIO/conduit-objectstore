// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package writer turns a batch of records into objects and says how many of
// the batch's records are durably stored. It is the ack logic of every
// connector in the object-storage family.
//
// # The stored-count rule (invariants 1 and 3)
//
// Write returns n, and the engine acks records [0, n) and nacks the rest. The
// rule, stated once for all stores:
//
//	n = min { index(r) : r is in the batch and not durably stored }
//
// A record is durably stored when the object that holds it was created, or
// proven identical to the bytes about to be written, by Store.PutIfAbsent.
// Everything before n is stored: that is proven by property test
// (TestWriterProperty_StoredPrefix) for every failure point, not argued.
//
// Records after n may be stored too (a later group, or an earlier object of the
// failed group's successors). They are delivered again when the batch is
// redelivered: a duplicate, never a loss.
//
// # Steps of Write
//
//  1. Check each record in batch order (format check, partitioner, key rules).
//     The first record refused bounds the batch: records before it are
//     written, it and everything after are not.
//  2. Group records [0, limit) by directory (and, for the typed layout, by
//     schema), in first-appearance order.
//  3. Split each group into objects at the rollover bounds.
//  4. Encode each object. An encoded object above the store's bound is split
//     in half and encoded again, recursively, until it fits or one record
//     remains, which fails with codes.RecordTooLarge.
//  5. PutIfAbsent each object, sequentially, in order. The first failure stops
//     the batch.
//  6. Return n.
//
// The writer keeps no state between calls other than the object counter: a
// crash between a PutIfAbsent and the ack redelivers the batch under new keys
// (at-least-once; the duplicate window is one batch).
package writer

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-objectstore/codes"
	"github.com/conduitio/conduit-objectstore/format"
	"github.com/conduitio/conduit-objectstore/internal/logsafe"
	"github.com/conduitio/conduit-objectstore/keys"
	"github.com/conduitio/conduit-objectstore/partitioner"
	"github.com/conduitio/conduit-objectstore/store"
)

// Default rollover bounds: uncompressed bytes of records per object.
const (
	// DefaultMaxBytesParquet is the default for format parquet.
	DefaultMaxBytesParquet int64 = 128 << 20
	// DefaultMaxBytesLines is the default for the line formats.
	DefaultMaxBytesLines int64 = 64 << 20
)

// Config configures a Writer.
type Config struct {
	// Family names the connector in error codes ("s3", "gcs", "azure").
	Family  string
	Store   store.Store
	Encoder format.Encoder
	// Partition returns the directory of a record; nil writes no directories.
	Partition partitioner.Func
	Namer     *keys.Namer
	// Now is the clock the partitioner sees; default time.Now.
	Now func() time.Time
	// MaxBytes bounds the estimated uncompressed size of an object. 0 selects
	// the format's default, lowered to the store's bound. Above the store's
	// bound it is refused by New.
	MaxBytes int64
	// MaxRecords bounds the records of an object; 0 means no bound.
	MaxRecords int
}

// Writer writes batches. It is not safe for concurrent Write calls: the SDK
// calls Write sequentially.
type Writer struct {
	cfg Config
	now func() time.Time
}

// New validates cfg and returns a Writer.
func New(cfg Config) (*Writer, error) {
	if cfg.Store == nil || cfg.Namer == nil {
		return nil, errors.New("writer: Store and Namer are required")
	}
	if cfg.MaxRecords < 0 || cfg.MaxBytes < 0 {
		return nil, errors.New("writer: MaxBytes and MaxRecords must not be negative")
	}
	bound := cfg.Store.MaxObjectBytes()
	if bound <= 0 {
		return nil, errors.New("writer: the store reports no object size bound")
	}
	if cfg.MaxBytes > bound {
		return nil, fmt.Errorf("file.maxBytes: %d is above the store's object bound of %d; lower it", cfg.MaxBytes, bound)
	}
	if cfg.MaxBytes == 0 {
		cfg.MaxBytes = DefaultMaxBytesLines
		if cfg.Encoder.Format == format.Parquet {
			cfg.MaxBytes = DefaultMaxBytesParquet
		}
		cfg.MaxBytes = min(cfg.MaxBytes, bound)
	}
	if cfg.Encoder.Family == "" {
		cfg.Encoder.Family = cfg.Family
	}
	w := &Writer{cfg: cfg, now: cfg.Now}
	if w.now == nil {
		w.now = time.Now
	}
	return w, nil
}

// object is the records of one group that go into one object, as indexes into
// the batch.
type object struct {
	dir  string
	idxs []int
}

// Write stores the records and returns the count of them, from the start of
// the slice, that are durably stored: the SDK acks exactly those and nacks the
// rest with the returned error. See the package documentation for the rule.
func (w *Writer) Write(ctx context.Context, records []opencdc.Record) (int, error) {
	limit, groups, stopErr := w.plan(records)
	stored := make([]bool, limit)
	ext := w.cfg.Encoder.Ext()
	for _, g := range groups {
		for _, o := range w.rollover(records, g) {
			if err := w.put(ctx, records, o, ext, stored); err != nil {
				// Invariant 1: report as stored only records whose object
				// PutIfAbsent confirmed.
				return storedCount(stored), err
			}
		}
	}
	n := storedCount(stored)
	if n == limit && stopErr != nil {
		return limit, stopErr
	}
	return n, nil
}

// storedCount is the stored-count rule: the minimum index of a record not
// confirmed stored, or len(stored) when all are.
func storedCount(stored []bool) int {
	for i, ok := range stored {
		// Invariant 1: n is the minimum index of a record not confirmed
		// stored. Anything else (a count of stored records, the end of the
		// last stored object) can ack a record whose object was never written.
		// guard: stored-count-is-min-unstored-index tests=^TestWriterProperty_StoredPrefix$
		if !ok {
			return i
		}
	}
	return len(stored)
}

type group struct {
	dir  string
	idxs []int
}

// plan checks every record in batch order and groups the accepted prefix by
// directory in first-appearance order. limit is the number of records
// accepted; stopErr is the refusal of record limit, if any.
//
// The checks run here, in batch order, and not per object: a refusal reported
// from inside an object would carry an index into that object, not into the
// batch, and acking up to it could ack records of later groups never written.
func (w *Writer) plan(records []opencdc.Record) (limit int, groups []*group, stopErr error) {
	now := w.now()
	limit = len(records)
	byDir := map[string]*group{}
	ext := w.cfg.Encoder.Ext()
	rules := w.cfg.Store.Rules()
	for i, r := range records {
		fail := func(err error) {
			limit, stopErr = i, err
		}
		if err := w.cfg.Encoder.Check(r); err != nil {
			fail(&format.RecordError{Index: i, Position: r.Position, Err: err})
			break
		}
		dir := ""
		if w.cfg.Partition != nil {
			d, err := w.cfg.Partition(r, now)
			if err != nil {
				fail(err)
				break
			}
			dir = d
		}
		dir = rules.EscapeDir(dir)
		// Invariant 3: a record whose key the store would refuse is refused
		// here, with a code, before anything is written: never rewritten,
		// never left to fail the whole object later.
		// guard: key-rules-before-write tests=^TestWriter_KeyRulesRefuseBeforeWrite$
		if err := rules.Check(w.cfg.Family, w.cfg.Namer.Probe(dir, ext)); err != nil {
			fail(err)
			break
		}
		// One schema per object (invariant 6): the typed layout groups by the
		// record's schema as well as by directory.
		gk, err := w.cfg.Encoder.GroupKey(r)
		if err != nil {
			fail(err)
			break
		}
		g, ok := byDir[dir+"\x00"+gk]
		if !ok {
			g = &group{dir: dir}
			byDir[dir+"\x00"+gk] = g
			groups = append(groups, g)
		}
		g.idxs = append(g.idxs, i)
	}
	return limit, groups, stopErr
}

// rollover splits a group into objects at MaxBytes (estimated, uncompressed)
// and MaxRecords. A record that alone exceeds MaxBytes still gets an object.
func (w *Writer) rollover(records []opencdc.Record, g *group) []object {
	var out []object
	cur := object{dir: g.dir}
	var size int64
	for _, i := range g.idxs {
		est := estimate(records[i])
		full := len(cur.idxs) > 0 && (size+est > w.cfg.MaxBytes ||
			(w.cfg.MaxRecords > 0 && len(cur.idxs) >= w.cfg.MaxRecords))
		if full {
			out = append(out, cur)
			cur, size = object{dir: g.dir}, 0
		}
		cur.idxs = append(cur.idxs, i)
		size += est
	}
	if len(cur.idxs) > 0 {
		out = append(out, cur)
	}
	return out
}

// put encodes the object and stores it, re-splitting in half when the encoded
// bytes exceed the store's bound. It marks the records of every object it
// stores in stored.
func (w *Writer) put(ctx context.Context, records []opencdc.Record, o object, ext string, stored []bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	recs := make([]opencdc.Record, len(o.idxs))
	for j, i := range o.idxs {
		recs[j] = records[i]
	}
	// The row columns of the typed layout carry the object's counter, so it is
	// taken before encoding. A re-split discards the keys of the oversized
	// pieces; counters need to be unique, not dense.
	key, seq := w.cfg.Namer.Next(o.dir, ext)
	body, err := w.cfg.Encoder.MakeObject(recs, format.ObjectMeta{Writer: w.cfg.Namer.ID(), Seq: seq, WrittenAt: w.now()})
	if err != nil {
		// The records were checked in plan, so a refusal here is a bug, and
		// an encoding failure is not attributable to one record: nothing of
		// the object is stored or reported.
		return fmt.Errorf("encoding %d records: %w", len(recs), err)
	}
	if len(body) == 0 {
		// Records that encode to nothing would be acked without being
		// stored (invariant 1); the format checks make this unreachable.
		return fmt.Errorf("%d records encoded to an empty object; not writing or acknowledging them", len(recs))
	}

	// Invariant 1: the bound is checked on the encoded bytes, because the
	// rollover estimate is uncompressed and can undershoot. A store with a
	// commit path above its bound (Azure: Put Block List above one request)
	// must never be handed such a body.
	// guard: encoded-size-bound-before-put tests=^TestWriter_EncodedOverBoundIsResplit$
	if int64(len(body)) > w.cfg.Store.MaxObjectBytes() {
		if len(o.idxs) == 1 {
			return codes.New(w.cfg.Family, codes.RecordTooLarge,
				"the record at position hash %s encodes to %d bytes and the store accepts %d per object; "+
					"reduce the record (a processor can drop or shrink fields)",
				logsafe.KeyHash([]byte(records[o.idxs[0]].Position)), len(body), w.cfg.Store.MaxObjectBytes())
		}
		mid := len(o.idxs) / 2
		if err := w.put(ctx, records, object{dir: o.dir, idxs: o.idxs[:mid]}, ext, stored); err != nil {
			return err
		}
		return w.put(ctx, records, object{dir: o.dir, idxs: o.idxs[mid:]}, ext, stored)
	}

	if err := w.cfg.Store.Rules().Check(w.cfg.Family, key); err != nil {
		return err // plan checked the widest key; unreachable unless a rule changed
	}
	out, err := w.cfg.Store.PutIfAbsent(ctx, key, body, store.Options{
		ContentType:        w.cfg.Encoder.MimeType(),
		ContentDisposition: "attachment",
	})
	if err != nil {
		return fmt.Errorf("writing an object of %d records (key hash %s): %w", len(o.idxs), logsafe.KeyHash([]byte(key)), err)
	}
	// Invariant 1: a nil error from a store that is neither Created nor
	// AlreadyIdentical is not a confirmation.
	// guard: confirmed-outcome-only tests=^TestWriter_UnknownOutcomeIsNotAcked$
	if out != store.Created && out != store.AlreadyIdentical {
		return fmt.Errorf("the store reported outcome %d for the object with key hash %s, which is neither created nor identical; not acknowledging its records", out, logsafe.KeyHash([]byte(key)))
	}
	for _, i := range o.idxs {
		stored[i] = true
	}
	return nil
}

// estimate is the uncompressed size of a record for rollover. It only needs to
// be monotonic in the record's size: the hard bound is checked on the encoded
// bytes.
func estimate(r opencdc.Record) int64 {
	n := int64(64 + len(r.Position) + len(r.Operation.String()))
	n += dataLen(r.Key) + dataLen(r.Payload.After)
	for k, v := range r.Metadata {
		n += int64(len(k) + len(v))
	}
	return n
}

func dataLen(d opencdc.Data) int64 {
	switch v := d.(type) {
	case nil:
		return 0
	case opencdc.RawData:
		return int64(len(v))
	default:
		return int64(len(d.Bytes()))
	}
}
