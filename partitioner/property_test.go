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

package partitioner

import (
	"fmt"
	"path"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"pgregory.net/rapid"
)

// unescape is the reader's side of Escape: it decodes %XX.
func unescape(s string) (string, bool) {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '%' {
			b.WriteByte(s[i])
			continue
		}
		if i+3 > len(s) {
			return "", false
		}
		v, err := strconv.ParseUint(s[i+1:i+3], 16, 8)
		if err != nil {
			return "", false
		}
		b.WriteByte(byte(v))
		i += 2
	}
	return b.String(), true
}

// TestPartitionerProperty_EscapeRoundTrips: for any partition value, the escaped
// segment is one path segment (no slash, never "." or ".."), contains no
// control character or separator, and a reader that decodes %XX gets the value
// back. A value can therefore never change the directory structure or collapse
// under path.Join.
func TestPartitionerProperty_EscapeRoundTrips(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := rapid.String().Draw(t, "value")
		e := Escape(s)
		if strings.Contains(e, "/") || e == "." || e == ".." || e == "" && s != "" {
			t.Fatalf("Escape(%q) = %q is not a single safe segment", s, e)
		}
		for i := 0; i < len(e); i++ {
			if needsEscape(e[i]) && e[i] != '%' {
				t.Fatalf("Escape(%q) = %q leaves %q unescaped", s, e, e[i])
			}
		}
		got, ok := unescape(e)
		if !ok || got != s {
			t.Fatalf("round trip of %q through %q gave %q (ok=%v)", s, e, got, ok)
		}
		if p := path.Join("a", e, "b"); strings.Count(p, "/") != 2 && s != "" {
			t.Fatalf("path.Join collapsed the segment: %q -> %q", e, p)
		}
	})
}

// TestPartitionerProperty_FieldDirectory: the field partitioner's directory is
// <collection>/<field>=<escaped value>, whatever the value.
func TestPartitionerProperty_FieldDirectory(t *testing.T) {
	fn, err := New(Config{Kind: KindField, Fields: []string{"f"}})
	if err != nil {
		t.Fatal(err)
	}
	rapid.Check(t, func(t *rapid.T) {
		v := rapid.StringN(1, 20, -1).Draw(t, "value")
		col := rapid.StringMatching(`[a-z]{1,8}`).Draw(t, "collection")
		r := opencdc.Record{
			Position: opencdc.Position("p"),
			Metadata: opencdc.Metadata{opencdc.MetadataCollection: col},
			Payload:  opencdc.Change{After: opencdc.StructuredData{"f": v}},
		}
		dir, err := fn(r, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if want := col + "/f=" + Escape(v); dir != want {
			t.Fatalf("dir %q, want %q", dir, want)
		}
	})
}

// TestPartitionerProperty_HourlyBuckets: two instants share a directory exactly
// when they fall in the same UTC hour.
func TestPartitionerProperty_HourlyBuckets(t *testing.T) {
	fn, err := New(Config{Kind: KindHourly, TimestampExtractor: ExtractorWallclock})
	if err != nil {
		t.Fatal(err)
	}
	rec := opencdc.Record{Position: opencdc.Position("p"), Metadata: opencdc.Metadata{opencdc.MetadataCollection: "c"}}
	rapid.Check(t, func(t *rapid.T) {
		a := time.Unix(rapid.Int64Range(0, 4e9).Draw(t, "a"), 0).UTC()
		b := time.Unix(rapid.Int64Range(0, 4e9).Draw(t, "b"), 0).UTC()
		da, err := fn(rec, a)
		if err != nil {
			t.Fatal(err)
		}
		db, err := fn(rec, b)
		if err != nil {
			t.Fatal(err)
		}
		same := a.Truncate(time.Hour).Equal(b.Truncate(time.Hour))
		if (da == db) != same {
			t.Fatalf("%s -> %q, %s -> %q: same hour %v", a, da, b, db, same)
		}
		if want := fmt.Sprintf("c/year=%04d/month=%02d/day=%02d/hour=%02d", a.Year(), int(a.Month()), a.Day(), a.Hour()); da != want {
			t.Fatalf("dir %q, want %q", da, want)
		}
	})
}
