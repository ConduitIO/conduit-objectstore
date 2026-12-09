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

package writer_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-objectstore/codes"
	"github.com/conduitio/conduit-objectstore/format"
	"github.com/conduitio/conduit-objectstore/keys"
	"github.com/conduitio/conduit-objectstore/partitioner"
	"github.com/conduitio/conduit-objectstore/store"
	"github.com/conduitio/conduit-objectstore/writer"
	"pgregory.net/rapid"
)

func newWriter(t helper, f *fakeStore, ff format.Format, pcfg partitioner.Config, maxRecords int, maxBytes int64) *writer.Writer {
	t.Helper()
	enc, err := format.NewEncoder(ff, "\\n", "", format.CompressionNone)
	if err != nil {
		t.Fatal(err)
	}
	pcfg.Family = "fam"
	part, err := partitioner.New(pcfg)
	if err != nil {
		t.Fatal(err)
	}
	w, err := writer.New(writer.Config{
		Family:     "fam",
		Store:      f,
		Encoder:    enc,
		Partition:  part,
		Namer:      keys.NewNamerWithID("pre", "0123456789abcdef", fixedClock),
		Now:        fixedClock,
		MaxRecords: maxRecords,
		MaxBytes:   maxBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

// helper is the part of testing.TB that *testing.T and *rapid.T share.
type helper interface {
	Helper()
	Fatal(args ...any)
}

// TestWriterProperty_StoredPrefix is the proof of invariants 1 and 3 for the
// write loop: for any batch, any grouping, any rollover bounds, any record
// the format refuses and any failing PutIfAbsent call, the records [0, n) are
// in the store, and n is exactly the smallest index of a record that is not.
func TestWriterProperty_StoredPrefix(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		size := rapid.IntRange(0, 40).Draw(t, "size")
		cols := rapid.IntRange(1, 4).Draw(t, "collections")
		recs := make([]opencdc.Record, size)
		for i := range recs {
			recs[i] = rec(i, fmt.Sprintf("c%d", rapid.IntRange(0, cols-1).Draw(t, "col")), rapid.IntRange(1, 30).Draw(t, "len"))
			if rapid.IntRange(0, 11).Draw(t, "refuse") == 0 {
				// Not valid UTF-8: format json refuses the record.
				recs[i].Payload.After = opencdc.RawData([]byte{0xff, 0xfe})
			}
		}
		f := newFake()
		// Fail up to three PutIfAbsent calls, anywhere in the sequence.
		for range rapid.IntRange(0, 3).Draw(t, "failures") {
			f.failAt[rapid.IntRange(0, 12).Draw(t, "failAt")] = errBoom
		}
		w := newWriter(t, f, format.JSON, partitioner.Config{Kind: "default"},
			rapid.IntRange(0, 6).Draw(t, "maxRecords"), int64(rapid.IntRange(100, 600).Draw(t, "maxBytes")))

		n, err := w.Write(context.Background(), recs)

		got := f.storedPositions()
		firstMissing := size
		for i := 0; i < size; i++ {
			if got[pos(i)] == 0 {
				firstMissing = i
				break
			}
		}
		// Every record before n is in the store (invariants 1 and 3), and n is
		// the smallest index of a record that is not.
		if n != firstMissing {
			t.Fatalf("n = %d, the first record not in the store is %d (err=%v)", n, firstMissing, err)
		}
		if (n < size) != (err != nil) {
			t.Fatalf("n=%d size=%d err=%v: an error exactly when records are unstored", n, size, err)
		}
		for pos, c := range got {
			if c > 1 {
				t.Fatalf("record %s stored %d times in one Write", pos, c)
			}
		}
	})
}

// TestWriterProperty_NothingStoredIsLost: with no failure injected, every
// record of a batch is stored exactly once, whatever the grouping and the
// rollover.
func TestWriterProperty_NothingStoredIsLost(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		size := rapid.IntRange(0, 60).Draw(t, "size")
		recs := make([]opencdc.Record, size)
		for i := range recs {
			recs[i] = rec(i, fmt.Sprintf("c%d", rapid.IntRange(0, 3).Draw(t, "col")), rapid.IntRange(1, 50).Draw(t, "len"))
		}
		f := newFake()
		w := newWriter(t, f, format.JSON, partitioner.Config{Kind: "default"}, rapid.IntRange(0, 5).Draw(t, "maxRecords"), int64(rapid.IntRange(100, 900).Draw(t, "maxBytes")))
		n, err := w.Write(context.Background(), recs)
		if err != nil || n != size {
			t.Fatalf("n=%d err=%v", n, err)
		}
		got := f.storedPositions()
		for i := range recs {
			if got[pos(i)] != 1 {
				t.Fatalf("record %d stored %d times", i, got[pos(i)])
			}
		}
		keys := map[string]bool{}
		for _, o := range f.objects {
			if keys[o.key] {
				t.Fatalf("key %s used twice", o.key)
			}
			keys[o.key] = true
		}
	})
}

// TestWriter_EncodedOverBoundIsResplit: for any records and any store bound, no
// PutIfAbsent receives a body over MaxObjectBytes, and the stored set still
// holds [0, n).
func TestWriter_EncodedOverBoundIsResplit(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		size := rapid.IntRange(1, 30).Draw(t, "size")
		recs := make([]opencdc.Record, size)
		for i := range recs {
			recs[i] = rec(i, "c", rapid.IntRange(1, 40).Draw(t, "len"))
		}
		f := newFake()
		// One json record here is about 140-200 bytes; bounds from one record
		// to a few, and below one record (record_too_large).
		f.bound = int64(rapid.IntRange(120, 700).Draw(t, "bound"))
		// The rollover bound is far above the store's bound, so the
		// estimate lets everything into one object and only the post-encode
		// check can save the store.
		w := newWriter(t, f, format.JSON, partitioner.Config{}, 0, f.bound)
		n, err := w.Write(context.Background(), recs)
		if int64(f.maxBody) > f.bound {
			t.Fatalf("a body of %d bytes reached the store, bound %d", f.maxBody, f.bound)
		}
		got := f.storedPositions()
		for i := 0; i < n; i++ {
			if got[pos(i)] == 0 {
				t.Fatalf("record %d before n=%d is not stored", i, n)
			}
		}
		if err != nil && !codes.Is(err, codes.RecordTooLarge) {
			t.Fatalf("unexpected error %v", err)
		}
		if err == nil && n != size {
			t.Fatalf("no error but n=%d of %d", n, size)
		}
	})
}

// TestWriter_EstimateUndershoot is the deterministic case behind the property:
// the rollover estimate says one object, the encoding is over the bound.
func TestWriter_EstimateUndershoot(t *testing.T) {
	f := newFake()
	f.bound = 500
	// The estimate counts the payload once, the encoding writes it as json
	// twice over (payload, key, metadata, quotes): over the bound together.
	recs := []opencdc.Record{rec(0, "c", 100), rec(1, "c", 100), rec(2, "c", 100), rec(3, "c", 100)}
	w := newWriter(t, f, format.JSON, partitioner.Config{}, 0, 500)
	n, err := w.Write(context.Background(), recs)
	if err != nil || n != 4 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if len(f.objects) < 2 {
		t.Fatalf("expected the object to be split, got %d objects", len(f.objects))
	}
	if f.maxBody > 500 {
		t.Fatalf("body of %d over the bound", f.maxBody)
	}
}

func TestWriter_RecordTooLargeAloneIsCoded(t *testing.T) {
	f := newFake()
	f.bound = 300
	recs := []opencdc.Record{rec(0, "c", 10), rec(1, "c", 1000), rec(2, "c", 10)}
	w := newWriter(t, f, format.JSON, partitioner.Config{}, 1, 300)
	n, err := w.Write(context.Background(), recs)
	if !codes.Is(err, codes.RecordTooLarge) || !strings.Contains(err.Error(), "fam.destination.record_too_large") {
		t.Fatalf("err = %v", err)
	}
	if n != 1 {
		t.Fatalf("n = %d, want 1: record 0 is stored, record 1 is the oversized one", n)
	}
}

// TestWriter_KeyRulesRefuseBeforeWrite: a record whose key the store would
// refuse fails with a code before any object is written, and the records
// before it are still written and acked.
func TestWriter_KeyRulesRefuseBeforeWrite(t *testing.T) {
	f := newFake()
	f.rules = keys.GCS
	good := rec(0, "orders", 5)
	bad := rec(1, strings.Repeat("c", 1100), 5) // collection name makes the key too long
	after := rec(2, "orders", 5)
	w := newWriter(t, f, format.JSON, partitioner.Config{Kind: "default"}, 0, 0)
	n, err := w.Write(context.Background(), []opencdc.Record{good, bad, after})
	if n != 1 {
		t.Fatalf("n = %d, want 1", n)
	}
	if !codes.Is(err, codes.KeyInvalid) || !strings.HasPrefix(err.Error(), "fam.destination.key_invalid") {
		t.Fatalf("err = %v", err)
	}
	if got := f.storedPositions(); got[pos(0)] != 1 || got[pos(1)] != 0 || got[pos(2)] != 0 {
		t.Fatalf("stored %v: only record 0 may be written", got)
	}
}

func TestWriter_AzureEscapesTrailingDotInPartitionDir(t *testing.T) {
	f := newFake()
	f.rules = keys.Azure
	r := rec(0, "orders", 5)
	r.Payload.After = opencdc.StructuredData{"region": "end."}
	w := newWriter(t, f, format.JSON, partitioner.Config{Kind: "field", Fields: []string{"region"}}, 0, 0)
	n, err := w.Write(context.Background(), []opencdc.Record{r})
	if err != nil || n != 1 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if got := f.objects[0].key; !strings.HasPrefix(got, "pre/orders/region=end%2E/") {
		t.Fatalf("key %q", got)
	}
}

func TestWriter_AlreadyIdenticalCountsAsStored(t *testing.T) {
	f := newFake()
	f.outcome = store.AlreadyIdentical
	n, err := newWriter(t, f, format.JSON, partitioner.Config{}, 0, 0).Write(context.Background(), []opencdc.Record{rec(0, "c", 5), rec(1, "c", 5)})
	if err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
}

// A store that returns a nil error with an outcome that is neither Created nor
// AlreadyIdentical must not get its records acked.
func TestWriter_UnknownOutcomeIsNotAcked(t *testing.T) {
	f := newFake()
	f.outcome = store.Outcome(99)
	n, err := newWriter(t, f, format.JSON, partitioner.Config{}, 0, 0).Write(context.Background(), []opencdc.Record{rec(0, "c", 5)})
	if err == nil || n != 0 {
		t.Fatalf("n=%d err=%v: a record was acked against an unconfirmed object", n, err)
	}
}

func TestWriter_KeyExistsNacksTheObject(t *testing.T) {
	f := newFake()
	f.failAt[0] = codes.New("fam", codes.KeyExists, "exists")
	n, err := newWriter(t, f, format.JSON, partitioner.Config{}, 0, 0).Write(context.Background(), []opencdc.Record{rec(0, "c", 5), rec(1, "c", 5)})
	if !codes.Is(err, codes.KeyExists) || n != 0 {
		t.Fatalf("n=%d err=%v", n, err)
	}
}

func TestWriter_ContextCanceledStopsBeforeTheNextObject(t *testing.T) {
	f := newFake()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	n, err := newWriter(t, f, format.JSON, partitioner.Config{}, 1, 0).Write(ctx, []opencdc.Record{rec(0, "c", 5)})
	if !errors.Is(err, context.Canceled) || n != 0 || f.calls != 0 {
		t.Fatalf("n=%d err=%v calls=%d", n, err, f.calls)
	}
}

// A partition failure bounds the batch: earlier records are written and acked,
// the failing one and everything after are not.
func TestWriter_PartitionRefusalBoundsTheBatch(t *testing.T) {
	f := newFake()
	noCol := rec(1, "c", 5)
	delete(noCol.Metadata, opencdc.MetadataCollection)
	recs := []opencdc.Record{rec(0, "c", 5), noCol, rec(2, "c", 5)}
	n, err := newWriter(t, f, format.JSON, partitioner.Config{Kind: "default"}, 0, 0).Write(context.Background(), recs)
	if n != 1 || !codes.Is(err, partitioner.ErrPartitionValue) || !strings.HasPrefix(err.Error(), "fam.destination.partition_value") {
		t.Fatalf("n=%d err=%v", n, err)
	}
}

func TestNew_RefusesMaxBytesAboveStoreBound(t *testing.T) {
	f := newFake()
	f.bound = 1000
	enc, _ := format.NewEncoder(format.JSON, "", "", "")
	_, err := writer.New(writer.Config{Family: "fam", Store: f, Encoder: enc, Namer: keys.NewNamerWithID("", "i", nil), MaxBytes: 2000})
	if err == nil || !strings.Contains(err.Error(), "file.maxBytes") {
		t.Fatalf("err = %v", err)
	}
}

// The typed layout writes one object per schema: a batch holding two versions
// of a schema produces two objects in the same directory, never one object
// with the second version's records under the first version's columns.
func TestWriter_TypedGroupsBySchema(t *testing.T) {
	res := func(_ string, version int) ([]byte, error) {
		if version == 1 {
			return []byte(`{"type":"record","name":"R","fields":[{"name":"id","type":"long"}]}`), nil
		}
		return []byte(`{"type":"record","name":"R","fields":[{"name":"id","type":"long"},{"name":"n","type":["null","string"]}]}`), nil
	}
	enc, err := format.NewEncoder(format.Parquet, "", "", format.CompressionNone)
	if err != nil {
		t.Fatal(err)
	}
	enc, err = enc.WithTyped(format.NewTyped("fam", res, false))
	if err != nil {
		t.Fatal(err)
	}
	mk := func(i, version int) opencdc.Record {
		return opencdc.Record{Operation: opencdc.OperationCreate, Position: opencdc.Position(pos(i)),
			Payload:  opencdc.Change{After: opencdc.StructuredData{"id": int64(i)}},
			Metadata: opencdc.Metadata{opencdc.MetadataPayloadSchemaSubject: "s", opencdc.MetadataPayloadSchemaVersion: fmt.Sprint(version)}}
	}
	f := newFake()
	w, err := writer.New(writer.Config{Family: "fam", Store: f, Encoder: enc, Namer: keys.NewNamerWithID("p", "0123456789abcdef", fixedClock), Now: fixedClock})
	if err != nil {
		t.Fatal(err)
	}
	n, err := w.Write(context.Background(), []opencdc.Record{mk(0, 1), mk(1, 2), mk(2, 1), mk(3, 2)})
	if err != nil || n != 4 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if len(f.objects) != 2 {
		t.Fatalf("%d objects, want 2 (one per schema version)", len(f.objects))
	}
	// A record without a schema bounds the batch.
	noSchema := mk(5, 1)
	delete(noSchema.Metadata, opencdc.MetadataPayloadSchemaSubject)
	n, err = w.Write(context.Background(), []opencdc.Record{mk(4, 1), noSchema, mk(6, 1)})
	if n != 1 || !codes.Is(err, codes.SchemaMissing) {
		t.Fatalf("n=%d err=%v", n, err)
	}
}
