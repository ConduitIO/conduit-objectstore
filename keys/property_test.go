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

package keys

import (
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
)

func dirGen() *rapid.Generator[string] {
	seg := rapid.StringMatching(`[a-z0-9=%.]{1,8}`)
	return rapid.Custom(func(t *rapid.T) string {
		return strings.Join(rapid.SliceOfN(seg, 0, 6).Draw(t, "segments"), "/")
	})
}

// TestKeysProperty_EscapeDir: for any directory, Azure's escape leaves no
// segment ending in a dot, keeps the number of segments, is idempotent, and
// everything it produces passes the store's segment rules; stores without the
// rule never see their directory changed.
func TestKeysProperty_EscapeDir(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		dir := dirGen().Draw(t, "dir")
		e := Azure.EscapeDir(dir)
		if strings.Count(e, "/") != strings.Count(dir, "/") {
			t.Fatalf("segment count changed: %q -> %q", dir, e)
		}
		for _, s := range strings.Split(e, "/") {
			if strings.HasSuffix(s, ".") {
				t.Fatalf("segment %q of %q still ends with a dot", s, e)
			}
		}
		if Azure.EscapeDir(e) != e {
			t.Fatalf("not idempotent: %q -> %q -> %q", dir, e, Azure.EscapeDir(e))
		}
		if err := Azure.Check("f", "p/"+e+"/1-i-1.json"); err != nil && !strings.Contains(err.Error(), "segments") {
			t.Fatalf("an escaped directory fails the key rules: %v", err)
		}
		for _, r := range []Rules{S3, GCS} {
			if r.EscapeDir(dir) != dir {
				t.Fatalf("a store without the dot rule changed %q", dir)
			}
		}
	})
}

// TestKeysProperty_ProbeBoundsEveryKey: the key the writer checks before
// writing is never shorter than a key Next can produce, for any prefix,
// directory, extension, clock and counter.
func TestKeysProperty_ProbeBoundsEveryKey(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		prefix := rapid.StringMatching(`[a-z]{0,10}`).Draw(t, "prefix")
		dir := dirGen().Draw(t, "dir")
		ext := rapid.SampledFrom([]string{"json", "json.gz", "parquet", "bin"}).Draw(t, "ext")
		now := rapid.Int64Range(0, 1<<62).Draw(t, "now")
		n := NewNamerWithID(prefix, "0123456789abcdef", func() time.Time { return time.Unix(0, now) })
		for range rapid.IntRange(1, 5).Draw(t, "calls") {
			k, _ := n.Next(dir, ext)
			if p := n.Probe(dir, ext); len(p) < len(k) {
				t.Fatalf("probe %q is shorter than key %q", p, k)
			}
		}
	})
}
