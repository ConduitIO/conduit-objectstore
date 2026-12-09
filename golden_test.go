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

package objectstore_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-objectstore/format"
	"github.com/conduitio/conduit-objectstore/partitioner"
)

// goldenRecords is the record set the golden files were recorded with (see
// testdata/s3golden/gen_test.go.txt). Do not change it.
func goldenRecords() []opencdc.Record {
	return []opencdc.Record{
		{Operation: opencdc.OperationCreate, Position: opencdc.Position("p1"), Key: opencdc.RawData("k1"),
			Payload:  opencdc.Change{After: opencdc.RawData("hello")},
			Metadata: opencdc.Metadata{"opencdc.collection": "orders", "kafka.partition": "3", "opencdc.createdAt": "1700000000000000000"}},
		{Operation: opencdc.OperationUpdate, Position: opencdc.Position("p2"), Key: opencdc.StructuredData{"id": 2},
			Payload:  opencdc.Change{After: opencdc.StructuredData{"id": 2, "name": "ünï", "n": 1.5, "tags": []any{"a", "b"}, "region": "us", "ts": "2023-11-14T21:13:20Z"}},
			Metadata: opencdc.Metadata{"opencdc.collection": "users", "kafka.partition": "7", "opencdc.createdAt": "1700000000000000000"}},
		{Operation: opencdc.OperationDelete, Position: opencdc.Position("p3"), Key: opencdc.RawData("k3"),
			Metadata: opencdc.Metadata{"opencdc.collection": "orders", "kafka.partition": "1"}},
		{Operation: opencdc.OperationSnapshot, Position: opencdc.Position("p4"),
			Payload: opencdc.Change{After: opencdc.RawData("")}},
		{Operation: opencdc.OperationCreate, Position: opencdc.Position("p5"), Key: opencdc.RawData("k5"),
			Payload:  opencdc.Change{After: opencdc.StructuredData{"region": "eu/west", "ts": "2023-11-14T22:13:20Z"}},
			Metadata: opencdc.Metadata{"opencdc.collection": "orders", "kafka.partition": "0"}},
	}
}

type goldenManifest struct {
	Formats      map[string]goldenFormat `json:"formats"`
	Partitioners map[string]json.RawMessage
}

type goldenFormat struct {
	File    string `json:"file"`
	Ext     string `json:"ext"`
	Mime    string `json:"mime"`
	Records int    `json:"records"`
}

func loadManifest(t *testing.T) goldenManifest {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "s3golden", "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m goldenManifest
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	var raw struct {
		Partitioners map[string]json.RawMessage `json:"partitioners"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	m.Partitioners = raw.Partitioners
	return m
}

// TestGolden_S3Formats pins the bytes, extension and content type of every
// format builtin:s3 writes today. Existing users' objects must not change when
// S3 adopts this module.
func TestGolden_S3Formats(t *testing.T) {
	m := loadManifest(t)
	all := goldenRecords()
	pq := goldenRecords()[:4]
	for i := range pq {
		if len(pq[i].Metadata) > 1 {
			pq[i].Metadata = opencdc.Metadata{"opencdc.collection": "x"}
		}
	}
	withPayload := []opencdc.Record{all[0], all[1], all[4]}
	cases := []struct {
		name string
		f    format.Format
		sep  string
		ext  string
		c    format.Compression
		recs []opencdc.Record
	}{
		{"json", format.JSON, "", "", "", all},
		{"json-gzip", format.JSON, "", "", format.CompressionGzip, all},
		{"bytearray", format.ByteArray, "\\n", "", "", withPayload},
		{"bytearray-ext", format.ByteArray, "|", ".dat", "", withPayload},
		{"bytearray-gzip", format.ByteArray, "\\n", "", format.CompressionGzip, withPayload},
		{"parquet-default", format.Parquet, "", "", "", pq},
		{"parquet-none", format.Parquet, "", "", format.CompressionNone, pq},
		{"parquet-snappy", format.Parquet, "", "", format.CompressionSnappy, pq},
	}
	if len(cases) != len(m.Formats) {
		t.Fatalf("manifest has %d formats, test has %d", len(m.Formats), len(cases))
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want, ok := m.Formats[tc.name]
			if !ok {
				t.Fatalf("no golden %q", tc.name)
			}
			enc, err := format.NewEncoder(tc.f, tc.sep, tc.ext, tc.c)
			if err != nil {
				t.Fatal(err)
			}
			got, err := enc.MakeBytes(tc.recs)
			if err != nil {
				t.Fatal(err)
			}
			golden, err := os.ReadFile(filepath.Join("testdata", "s3golden", want.File))
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != string(golden) {
				t.Fatalf("bytes differ from the S3 golden %s (%d bytes, want %d)", want.File, len(got), len(golden))
			}
			if enc.Ext() != want.Ext || enc.MimeType() != want.Mime {
				t.Fatalf("ext/mime = %q/%q, golden %q/%q", enc.Ext(), enc.MimeType(), want.Ext, want.Mime)
			}
		})
	}
}

// TestGolden_S3Partitioners pins the directory of every partitioner for the
// golden records.
func TestGolden_S3Partitioners(t *testing.T) {
	m := loadManifest(t)
	now := time.Date(2023, 11, 14, 22, 13, 20, 0, time.UTC)
	all := goldenRecords()
	var names []string
	for n := range m.Partitioners {
		if n != "escape" {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	if len(names) != 6 {
		t.Fatalf("expected 6 partitioner goldens, got %v", names)
	}
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			var g struct {
				Cfg  partitioner.Config `json:"cfg"`
				Dirs []string           `json:"dirs"`
			}
			if err := json.Unmarshal(m.Partitioners[name], &g); err != nil {
				t.Fatal(err)
			}
			fn, err := partitioner.New(g.Cfg)
			if err != nil {
				t.Fatal(err)
			}
			for i, r := range all {
				d, err := fn(r, now)
				if err != nil {
					d = "ERR"
				}
				if d != g.Dirs[i] {
					t.Errorf("record %d: dir %q, golden %q", i, d, g.Dirs[i])
				}
			}
		})
	}
}

// TestGolden_S3Escape pins the Hive-style escaping of partition values.
func TestGolden_S3Escape(t *testing.T) {
	m := loadManifest(t)
	var esc []string
	if err := json.Unmarshal(m.Partitioners["escape"], &esc); err != nil {
		t.Fatal(err)
	}
	in := []string{"a/b", "a b", "ü", "x%y", "..", ".", "a=b", "tab\t", "end."}
	if len(esc) != len(in) {
		t.Fatalf("%d goldens, %d inputs", len(esc), len(in))
	}
	for i, s := range in {
		if got := s + " -> " + partitioner.Escape(s); got != esc[i] {
			t.Errorf("Escape(%q): %q, golden %q", s, got, esc[i])
		}
	}
}
