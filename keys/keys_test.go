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

	"github.com/conduitio/conduit-objectstore/codes"
)

func fixedNow() time.Time { return time.Unix(0, 1700000000000000000) }

// The naming scheme is a contract with builtin:s3 and its readers.
func TestNamer_Layout(t *testing.T) {
	n := NewNamerWithID("pre/fix", "0123456789abcdef", fixedNow)
	for i, tc := range []struct{ dir, ext, want string }{
		{"", "json", "pre/fix/1700000000000000000-0123456789abcdef-1.json"},
		{"orders/partition=3", "parquet", "pre/fix/orders/partition=3/1700000000000000000-0123456789abcdef-2.parquet"},
		{"d", "json.gz", "pre/fix/d/1700000000000000000-0123456789abcdef-3.json.gz"},
	} {
		got, seq := n.Next(tc.dir, tc.ext)
		if got != tc.want || seq != uint64(i+1) {
			t.Errorf("Next(%q,%q) = %q,%d want %q,%d", tc.dir, tc.ext, got, seq, tc.want, i+1)
		}
	}
	if got, _ := NewNamerWithID("", "i", fixedNow).Next("", "bin"); got != "1700000000000000000-i-1.bin" {
		t.Errorf("no prefix and no dir: %q", got)
	}
}

func TestNamer_UniqueAndRandomID(t *testing.T) {
	a, err := NewNamer("p", fixedNow)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := NewNamer("p", fixedNow)
	if a.ID() == b.ID() || len(a.ID()) != 16 {
		t.Fatalf("ids %q %q", a.ID(), b.ID())
	}
	seen := map[string]bool{}
	for range 1000 {
		k, _ := a.Next("d", "json")
		if seen[k] {
			t.Fatalf("key repeated: %s", k)
		}
		seen[k] = true
	}
}

// The probe must be at least as long as any key Next produces.
func TestNamer_ProbeIsLongest(t *testing.T) {
	n := NewNamerWithID("p", "0123456789abcdef", fixedNow)
	k, _ := n.Next("d", "parquet")
	if p := n.Probe("d", "parquet"); len(p) < len(k) {
		t.Fatalf("probe %q shorter than key %q", p, k)
	}
}

func TestRules_Check(t *testing.T) {
	long := strings.Repeat("a", 1025)
	cases := []struct {
		name  string
		rules Rules
		key   string
		ok    bool
	}{
		{"s3 ok", S3, "a/b/c.json", true},
		{"s3 too long", S3, long, false},
		{"s3 empty", S3, "", false},
		{"gcs newline", GCS, "a\nb", false},
		{"gcs cr", GCS, "a\rb", false},
		{"gcs dot", GCS, ".", false},
		{"gcs dotdot", GCS, "..", false},
		{"gcs acme", GCS, ".well-known/acme-challenge/x", false},
		{"gcs acme elsewhere", GCS, "x/.well-known/acme-challenge/x", true},
		{"gcs 1024 bytes ok", GCS, strings.Repeat("a", 1024), true},
		{"gcs multibyte counts bytes", GCS, strings.Repeat("é", 513), false},
		{"azure multibyte counts runes", Azure, strings.Repeat("é", 513), true},
		{"azure trailing dot", Azure, "a./b.json", false},
		{"azure ok", Azure, "a/b.json", true},
		{"azure 254 segments", Azure, strings.Repeat("a/", 253) + "a", true},
		{"azure 255 segments", Azure, strings.Repeat("a/", 254) + "a", false},
		{"azure hns 64 segments", AzureHNS, strings.Repeat("a/", 63) + "a", false},
		{"azure hns 63 segments", AzureHNS, strings.Repeat("a/", 62) + "a", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.rules.Check("fam", tc.key)
			if tc.ok != (err == nil) {
				t.Fatalf("Check = %v, want ok=%v", err, tc.ok)
			}
			if err != nil {
				if !codes.Is(err, codes.KeyInvalid) || !strings.HasPrefix(err.Error(), "fam.destination.key_invalid") {
					t.Fatalf("not a coded key_invalid error: %v", err)
				}
			}
		})
	}
}

func TestRules_EscapeDir(t *testing.T) {
	for in, want := range map[string]string{
		"":              "",
		"a/b":           "a/b",
		"orders/x=end.": "orders/x=end%2E",
		"a./b./c":       "a%2E/b%2E/c",
		"a.b/c":         "a.b/c",
	} {
		if got := Azure.EscapeDir(in); got != want {
			t.Errorf("Azure.EscapeDir(%q) = %q want %q", in, got, want)
		}
		if got := S3.EscapeDir(in); got != in {
			t.Errorf("S3.EscapeDir(%q) = %q, must not change", in, got)
		}
	}
	// What EscapeDir produces, Check accepts.
	if err := Azure.Check("f", Azure.EscapeDir("a./b.")+"/x.json"); err != nil {
		t.Fatal(err)
	}
}
