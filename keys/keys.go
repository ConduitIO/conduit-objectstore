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

// Package keys names objects and checks object keys against a store's rules.
//
// Layout, identical to the S3 destination:
//
//	<prefix>/<dir>/<UnixNano>-<writerid>-<counter>.<ext>
//
// The writer id is random per Namer and the counter is per Namer, so no two
// keys of one Namer, and (with overwhelming probability) of two Namers, are
// equal. A key never repeats, which is what lets a conditional create treat
// "already exists" as a signal instead of noise.
package keys

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"path"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/conduitio/conduit-objectstore/codes"
)

// Namer produces object keys. It is safe for concurrent use.
type Namer struct {
	prefix string
	id     string
	seq    atomic.Uint64
	now    func() time.Time
}

// NewNamer returns a Namer for keys under prefix. now defaults to time.Now.
func NewNamer(prefix string, now func() time.Time) (*Namer, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return nil, fmt.Errorf("could not generate the writer id: %w", err)
	}
	return NewNamerWithID(prefix, hex.EncodeToString(b[:]), now), nil
}

// NewNamerWithID is NewNamer with a fixed writer id, for tests and for
// connectors that record the id (the `_conduit_writer` column).
func NewNamerWithID(prefix, id string, now func() time.Time) *Namer {
	if now == nil {
		now = time.Now
	}
	return &Namer{prefix: prefix, id: id, now: now}
}

// ID is the writer id: 16 hex characters, random per Namer.
func (n *Namer) ID() string { return n.id }

// Next returns the key of the next object under dir and its counter value.
// dir is relative, without a leading or trailing slash; empty means none.
func (n *Namer) Next(dir, ext string) (key string, seq uint64) {
	seq = n.seq.Add(1)
	// Invariant 1: a key never repeats, so a conditional create never meets
	// an object whose records were acknowledged.
	name := fmt.Sprintf("%d-%s-%d.%s", n.now().UnixNano(), n.id, seq, ext)
	// path.Join drops empty elements, so no prefix and no directory give the
	// bare name.
	return path.Join(n.prefix, dir, name), seq
}

// Probe returns the longest key Next can produce under dir for ext, so that
// the key rules can be checked per record before any object is written.
func (n *Namer) Probe(dir, ext string) string {
	// 19 digits of UnixNano (until year 2262), a 16-character id, and a
	// 20-digit counter, the widest a uint64 prints.
	name := fmt.Sprintf("%019d-%s-%020d.%s", int64(1<<63-1), n.id, uint64(1<<63), ext)
	return path.Join(n.prefix, dir, name)
}

// Rules are a store's constraints on object keys.
type Rules struct {
	// MaxLen is the longest key. 0 means unchecked. LenInRunes counts
	// characters instead of UTF-8 bytes.
	MaxLen     int
	LenInRunes bool
	// MaxSegments is the most path segments in a key. 0 means unchecked.
	MaxSegments int
	// ForbiddenChars are characters no key may contain.
	ForbiddenChars string
	// ForbiddenNames are whole keys that are not allowed.
	ForbiddenNames []string
	// ForbiddenPrefixes are key prefixes that are not allowed.
	ForbiddenPrefixes []string
	// TrailingDotSegment, when set, means the store refuses a segment that
	// ends with ".". EscapeDir rewrites it as %2E in a directory, and Check
	// refuses it anywhere else (the configured prefix).
	TrailingDotSegment bool
}

// The rules of each store, from the stores' documentation (see the design
// document, "Layout and partitioning").
var (
	// S3: 1024 bytes; escaping covers the rest.
	S3 = Rules{MaxLen: 1024}
	// GCS: 1-1024 bytes of UTF-8, no CR or LF, not "." or "..", not under
	// .well-known/acme-challenge/.
	GCS = Rules{MaxLen: 1024, ForbiddenChars: "\r\n", ForbiddenNames: []string{".", ".."}, ForbiddenPrefixes: []string{".well-known/acme-challenge/"}}
	// Azure: up to 1024 characters, at most 254 segments, no segment that
	// ends with a dot.
	Azure = Rules{MaxLen: 1024, LenInRunes: true, MaxSegments: 254, TrailingDotSegment: true}
	// AzureHNS is Azure on a hierarchical-namespace account: 63 segments.
	AzureHNS = Rules{MaxLen: 1024, LenInRunes: true, MaxSegments: 63, TrailingDotSegment: true}
)

// EscapeDir applies the rules' escapes to a partition directory: a segment
// that ends with "." gets "%2E" in its place on stores that refuse it. A
// reader that decodes Hive-style partition values reads it back as ".".
func (r Rules) EscapeDir(dir string) string {
	if !r.TrailingDotSegment || dir == "" || !strings.Contains(dir, ".") {
		return dir
	}
	segs := strings.Split(dir, "/")
	for i, s := range segs {
		if strings.HasSuffix(s, ".") {
			segs[i] = s[:len(s)-1] + "%2E"
		}
	}
	return strings.Join(segs, "/")
}

// Check returns a codes.KeyInvalid error when key breaks a rule. family names
// the connector in the code. Keys are never rewritten here: a key that fails
// fails the record.
func (r Rules) Check(family, key string) error {
	fail := func(format string, args ...any) error {
		return codes.New(family, codes.KeyInvalid, format, args...)
	}
	n := len(key)
	if r.LenInRunes {
		n = utf8.RuneCountInString(key)
	}
	if key == "" {
		return fail("the object key is empty")
	}
	if r.MaxLen > 0 && n > r.MaxLen {
		return fail("the object key would be %d long and the store allows %d; shorten the key prefix, the collection name or the partition values", n, r.MaxLen)
	}
	if r.ForbiddenChars != "" && strings.ContainsAny(key, r.ForbiddenChars) {
		return fail("the object key contains a character the store forbids; the partition values are escaped, so this is the key prefix")
	}
	for _, name := range r.ForbiddenNames {
		if key == name {
			return fail("the object key %q is not allowed by the store", name)
		}
	}
	for _, p := range r.ForbiddenPrefixes {
		if strings.HasPrefix(key, p) {
			return fail("the object key starts with %q, which the store reserves; change the key prefix", p)
		}
	}
	segs := strings.Split(key, "/")
	if r.MaxSegments > 0 && len(segs) > r.MaxSegments {
		return fail("the object key has %d path segments and the store allows %d; use a shallower partitioner or key prefix", len(segs), r.MaxSegments)
	}
	if r.TrailingDotSegment {
		for _, s := range segs {
			if strings.HasSuffix(s, ".") {
				return fail("a path segment of the object key ends with a dot, which the store refuses; change the key prefix")
			}
		}
	}
	return nil
}
