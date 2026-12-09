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

package schemamap

import (
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/conduitio/conduit-objectstore/codes"
)

func rat(s string) *big.Rat { r, _ := new(big.Rat).SetString(s); return r }

func conv(t *testing.T, fieldType string) *Converter {
	t.Helper()
	c, err := Convert("fam", []byte(`{"type":"record","name":"R","fields":[{"name":"f","type":`+fieldType+`}]}`))
	if err != nil {
		t.Fatalf("Convert(%s): %v", fieldType, err)
	}
	return c
}

func appendOne(c *Converter, v any) error {
	b := array.NewRecordBuilder(memory.DefaultAllocator, c.Arrow())
	defer b.Release()
	return c.AppendRow(b, map[string]any{"f": v})
}

// TestConvert_TypeMap is the Avro to Arrow table of the design, row by row.
func TestConvert_TypeMap(t *testing.T) {
	for _, tc := range []struct {
		name, avro string
		want       string // Arrow type string
	}{
		{"boolean", `"boolean"`, "bool"},
		{"int", `"int"`, "int32"},
		{"long", `"long"`, "int64"},
		{"float", `"float"`, "float32"},
		{"double", `"double"`, "float64"},
		{"string", `"string"`, "utf8"},
		{"bytes", `"bytes"`, "binary"},
		{"fixed", `{"type":"fixed","name":"F","size":5}`, "fixed_size_binary[5]"},
		{"decimal bytes", `{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}`, "decimal(10, 2)"},
		{"decimal fixed", `{"type":"fixed","name":"D","size":8,"logicalType":"decimal","precision":18,"scale":4}`, "decimal(18, 4)"},
		{"decimal 256", `{"type":"bytes","logicalType":"decimal","precision":50,"scale":5}`, "decimal256(50, 5)"},
		{"date", `{"type":"int","logicalType":"date"}`, "date32"},
		{"time-millis", `{"type":"int","logicalType":"time-millis"}`, "time32[ms]"},
		{"time-micros", `{"type":"long","logicalType":"time-micros"}`, "time64[us]"},
		{"ts millis", `{"type":"long","logicalType":"timestamp-millis"}`, "timestamp[ms, tz=UTC]"},
		{"ts micros", `{"type":"long","logicalType":"timestamp-micros"}`, "timestamp[us, tz=UTC]"},
		{"ts nanos", `{"type":"long","logicalType":"timestamp-nanos"}`, "timestamp[ns, tz=UTC]"},
		{"local ts micros", `{"type":"long","logicalType":"local-timestamp-micros"}`, "timestamp[us]"},
		{"local ts millis", `{"type":"long","logicalType":"local-timestamp-millis"}`, "timestamp[ms]"},
		{"uuid", `{"type":"string","logicalType":"uuid"}`, "extension<arrow.uuid>"},
		{"enum", `{"type":"enum","name":"E","symbols":["A","B"]}`, "utf8"},
		{"array", `{"type":"array","items":"long"}`, "list<element: int64>"},
		{"nullable array item", `{"type":"array","items":["null","long"]}`, "list<element: int64, nullable>"},
		{"map", `{"type":"map","values":"string"}`, "map<utf8, utf8, items_non_nullable>"},
		{"record", `{"type":"record","name":"N","fields":[{"name":"a","type":"int"},{"name":"b","type":["null","string"]}]}`, "struct<a: int32, b: utf8 nullable>"},
		{"nullable", `["null","long"]`, "int64"},
		{"nullable null last", `["long","null"]`, "int64"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := conv(t, tc.avro)
			f := c.Arrow().Field(0)
			if !f.Nullable {
				t.Error("top-level columns must be nullable (a delete row is all nulls)")
			}
			if got := f.Type.String(); got != tc.want {
				t.Errorf("type = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestConvert_EnumSymbolsKeptInMetadata(t *testing.T) {
	c := conv(t, `{"type":"enum","name":"E","symbols":["A","B"]}`)
	i := c.Arrow().Field(0).Metadata.FindKey(MetaEnumSymbols)
	if i < 0 || c.Arrow().Field(0).Metadata.Values()[i] != `["A","B"]` {
		t.Fatalf("metadata = %v", c.Arrow().Field(0).Metadata)
	}
}

// Refusals carry schema_unsupported and name the field: no silent
// stringification.
func TestConvert_Refusals(t *testing.T) {
	for name, avro := range map[string]string{
		"general union":      `["null","string","long"]`,
		"union without null": `["string","long"]`,
		"duration":           `{"type":"fixed","name":"Du","size":12,"logicalType":"duration"}`,
		"recursive":          `{"type":"record","name":"Node","fields":[{"name":"next","type":["null","Node"]}]}`,
		"empty record":       `{"type":"record","name":"Empty","fields":[]}`,
		"null only":          `"null"`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Convert("fam", []byte(`{"type":"record","name":"R","fields":[{"name":"f","type":`+avro+`}]}`))
			if !codes.Is(err, codes.SchemaUnsupported) || !strings.HasPrefix(err.Error(), "fam.destination.schema_unsupported") {
				t.Fatalf("err = %v", err)
			}
		})
	}
	if _, err := Convert("fam", []byte(`"string"`)); !codes.Is(err, codes.SchemaUnsupported) {
		t.Fatalf("a non-record top level must be refused: %v", err)
	}
	if _, err := Convert("fam", []byte(`{not json`)); !codes.Is(err, codes.SchemaUnsupported) {
		t.Fatalf("an unparsable schema must be refused: %v", err)
	}
}

func TestAppend_ValuesAndRefusals(t *testing.T) {
	ts := time.Date(2026, 12, 8, 10, 11, 12, 123000000, time.UTC)
	for _, tc := range []struct {
		name, avro string
		ok         []any
		bad        []any
	}{
		{"int", `"int"`, []any{1, int32(2), int64(3), float64(4)}, []any{int64(1 << 40), 1.5, "1", true, nil}},
		{"long", `"long"`, []any{1, int64(1 << 40), float64(1 << 40)}, []any{1.5, "1", uint64(1 << 63)}},
		{"float", `"float"`, []any{float32(1.5), 2.5, 3}, []any{0.1, "x"}},
		{"double", `"double"`, []any{0.1, float32(1.5), 3}, []any{"x"}},
		{"boolean", `"boolean"`, []any{true}, []any{"true", 1}},
		{"string", `"string"`, []any{"x", ""}, []any{[]byte("x"), 1}},
		{"bytes", `"bytes"`, []any{[]byte{1}, []byte{}}, []any{"x"}},
		{"fixed", `{"type":"fixed","name":"F","size":2}`, []any{[]byte{1, 2}, [2]byte{1, 2}}, []any{[]byte{1}, [3]byte{}}},
		{"decimal", `{"type":"bytes","logicalType":"decimal","precision":5,"scale":2}`, []any{rat("123.45"), rat("-0.01"), rat("0")}, []any{rat("123.456"), rat("1000.00"), "1.5", 1.5}},
		{"date", `{"type":"int","logicalType":"date"}`, []any{time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)}, []any{ts, "2026-01-02"}},
		{"time-millis", `{"type":"int","logicalType":"time-millis"}`, []any{time.Hour + time.Millisecond}, []any{time.Microsecond, 25 * time.Hour, -time.Second, 1}},
		{"time-micros", `{"type":"long","logicalType":"time-micros"}`, []any{time.Microsecond}, []any{time.Nanosecond}},
		{"ts millis", `{"type":"long","logicalType":"timestamp-millis"}`, []any{ts}, []any{ts.Add(time.Nanosecond), "x"}},
		{"ts micros", `{"type":"long","logicalType":"timestamp-micros"}`, []any{ts.Add(time.Microsecond)}, []any{ts.Add(time.Nanosecond)}},
		{"ts nanos", `{"type":"long","logicalType":"timestamp-nanos"}`, []any{ts.Add(time.Nanosecond)}, []any{time.Date(1500, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2300, 1, 1, 0, 0, 0, 0, time.UTC)}},
		{"uuid", `{"type":"string","logicalType":"uuid"}`, []any{"123e4567-e89b-12d3-a456-426614174000"}, []any{"not-a-uuid", "123e4567e89b12d3a456426614174000", 1}},
		{"enum", `{"type":"enum","name":"E","symbols":["A","B"]}`, []any{"A", "B"}, []any{"C", 1, ""}},
		{"array", `{"type":"array","items":"int"}`, []any{[]any{1, 2}, []int{3}, []any{}}, []any{[]any{"x"}, "x", []byte{1}, 1}},
		{"map", `{"type":"map","values":"int"}`, []any{map[string]any{"a": 1}, map[string]int{"b": 2}}, []any{map[string]any{"a": "x"}, map[int]int{1: 1}, "x"}},
		{"record", `{"type":"record","name":"N","fields":[{"name":"a","type":"int"},{"name":"b","type":["null","string"]}]}`,
			[]any{map[string]any{"a": 1, "b": "x"}, map[string]any{"a": 1}}, []any{map[string]any{"b": "x"}, map[string]any{"a": 1, "zzz": 2}, map[string]any{"a": "x"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := conv(t, tc.avro)
			for _, v := range tc.ok {
				if err := appendOne(c, v); err != nil {
					t.Errorf("%#v should be accepted: %v", v, err)
				}
			}
			for _, v := range tc.bad {
				err := appendOne(c, v)
				if err == nil {
					// nil on a top-level column is a null by design.
					if v == nil {
						continue
					}
					t.Errorf("%#v must be refused, never coerced", v)
					continue
				}
				if !codes.Is(err, codes.SchemaViolation) || !strings.HasPrefix(err.Error(), "fam.destination.schema_violation") {
					t.Errorf("%#v: error without the code: %v", v, err)
				}
			}
		})
	}
}

func TestAppendRow_UnknownFieldAndRequired(t *testing.T) {
	c, err := Convert("fam", []byte(`{"type":"record","name":"R","fields":[{"name":"id","type":"long"},{"name":"note","type":["null","string"]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	newB := func() *array.RecordBuilder { return array.NewRecordBuilder(memory.DefaultAllocator, c.Arrow()) }
	if err := c.AppendRow(newB(), map[string]any{"id": 1, "extra": 1}); !codes.Is(err, codes.SchemaViolation) {
		t.Errorf("unknown field: %v", err)
	}
	if err := c.AppendRow(newB(), map[string]any{"note": "x"}); !codes.Is(err, codes.SchemaViolation) {
		t.Errorf("missing required: %v", err)
	}
	if err := c.AppendRow(newB(), map[string]any{"id": 1}); err != nil {
		t.Errorf("missing nullable must be null: %v", err)
	}
}

func TestAppend_ValuesLandExactly(t *testing.T) {
	c, err := Convert("fam", []byte(`{"type":"record","name":"R","fields":[
		{"name":"d","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}},
		{"name":"t","type":{"type":"long","logicalType":"timestamp-micros"}},
		{"name":"e","type":{"type":"enum","name":"E","symbols":["A","B"]}},
		{"name":"m","type":{"type":"map","values":"long"}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	b := array.NewRecordBuilder(memory.DefaultAllocator, c.Arrow())
	defer b.Release()
	ts := time.Date(2026, 12, 8, 1, 2, 3, 4000, time.UTC)
	if err := c.AppendRow(b, map[string]any{"d": rat("-12.34"), "t": ts, "e": "B", "m": map[string]any{"z": 1, "a": 2}}); err != nil {
		t.Fatal(err)
	}
	rec := b.NewRecordBatch()
	defer rec.Release()
	if got := rec.Column(0).(*array.Decimal128).Value(0).BigInt().Int64(); got != -1234 {
		t.Errorf("unscaled decimal = %d", got)
	}
	if got := rec.Column(1).(*array.Timestamp).Value(0); got != arrow.Timestamp(ts.UnixMicro()) {
		t.Errorf("timestamp = %d", got)
	}
	if got := rec.Column(2).(*array.String).Value(0); got != "B" {
		t.Errorf("enum = %q", got)
	}
	m := rec.Column(3).(*array.Map)
	if m.Keys().(*array.String).Value(0) != "a" || m.Keys().(*array.String).Value(1) != "z" {
		t.Error("map keys must be sorted so the output is deterministic")
	}
}

func TestConverter_FingerprintTracksTheSchema(t *testing.T) {
	a := conv(t, `"int"`)
	b := conv(t, `"long"`)
	if a.Fingerprint() == b.Fingerprint() || a.Fingerprint() != conv(t, `"int"`).Fingerprint() {
		t.Fatal("fingerprint must be stable per schema and differ between schemas")
	}
}

func TestConvert_ReservedColumnIsRefused(t *testing.T) {
	_, err := Convert("fam", []byte(`{"type":"record","name":"R","fields":[{"name":"_conduit_op","type":"string"}]}`))
	if !codes.Is(err, codes.ReservedColumn) || !strings.HasPrefix(err.Error(), "fam.destination.reserved_column") {
		t.Fatalf("err = %v", err)
	}
}

func TestAppendBefore(t *testing.T) {
	c, err := Convert("fam", []byte(`{"type":"record","name":"R","fields":[{"name":"id","type":"long"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	sch := arrow.NewSchema([]arrow.Field{{Name: "b", Type: c.BeforeType(), Nullable: true}}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, sch)
	defer b.Release()
	if err := c.AppendBefore(b.Field(0), map[string]any{"id": 7}); err != nil {
		t.Fatal(err)
	}
	if err := c.AppendBefore(b.Field(0), nil); err != nil {
		t.Fatal(err)
	}
	if err := c.AppendBefore(b.Field(0), map[string]any{"x": 1}); !codes.Is(err, codes.SchemaViolation) {
		t.Fatalf("unknown field in before: %v", err)
	}
}

// TestLocalTimestamp_IgnoresTheProcessTimeZone is the regression test for a
// silent shift (invariant 6): the Avro codec decodes local-timestamp-* into the
// wall clock of time.Local, and the column must hold that wall clock, not the
// instant. Under America/Los_Angeles, 10:00 was stored as 18:00.
func TestLocalTimestamp_IgnoresTheProcessTimeZone(t *testing.T) {
	la, err := time.LoadLocation("America/Los_Angeles")
	if err != nil {
		t.Skip("no tzdata")
	}
	old := time.Local
	time.Local = la
	defer func() { time.Local = old }()

	for _, unit := range []string{"millis", "micros", "nanos"} {
		c := conv(t, `{"type":"long","logicalType":"local-timestamp-`+unit+`"}`)
		wall := time.Date(2026, 12, 8, 10, 0, 0, 0, time.Local) // what the codec hands over
		b := array.NewRecordBuilder(memory.DefaultAllocator, c.Arrow())
		if err := c.AppendRow(b, map[string]any{"f": wall}); err != nil {
			t.Fatal(err)
		}
		rec := b.NewRecordBatch()
		got := int64(rec.Column(0).(*array.Timestamp).Value(0))
		rec.Release()
		b.Release()
		want := map[string]int64{"millis": 1796724000000, "micros": 1796724000000000, "nanos": 1796724000000000000}[unit]
		if got != want {
			t.Errorf("local-timestamp-%s: stored %d, want %d (10:00 as if UTC); a difference of %d h is the zone leaking in", unit, got, want, (got-want)/map[string]int64{"millis": 3600000, "micros": 3600000000, "nanos": 3600000000000}[unit])
		}
	}
	// A UTC timestamp is an instant and is not touched.
	c := conv(t, `{"type":"long","logicalType":"timestamp-micros"}`)
	inst := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC).In(la)
	b := array.NewRecordBuilder(memory.DefaultAllocator, c.Arrow())
	defer b.Release()
	if err := c.AppendRow(b, map[string]any{"f": inst}); err != nil {
		t.Fatal(err)
	}
	rec := b.NewRecordBatch()
	defer rec.Release()
	if got := int64(rec.Column(0).(*array.Timestamp).Value(0)); got != 1796724000000000 {
		t.Errorf("timestamp-micros stored %d", got)
	}
}

func TestMapKeepsEnumSymbolsOfItsValues(t *testing.T) {
	c := conv(t, `{"type":"map","values":{"type":"enum","name":"E","symbols":["A","B"]}}`)
	mt := c.Arrow().Field(0).Type.(*arrow.MapType)
	if i := mt.ItemField().Metadata.FindKey(MetaEnumSymbols); i < 0 {
		t.Fatalf("the symbols of a map<string, enum> are lost: %v", mt.ItemField().Metadata)
	}
}

func TestAppendBefore_RequiredFieldIsChecked(t *testing.T) {
	c, err := Convert("fam", []byte(`{"type":"record","name":"R","fields":[{"name":"id","type":"long"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	sch := arrow.NewSchema([]arrow.Field{{Name: "b", Type: c.BeforeType(), Nullable: true}}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, sch)
	defer b.Release()
	if err := c.AppendBefore(b.Field(0), map[string]any{}); !codes.Is(err, codes.SchemaViolation) {
		t.Fatalf("a before image without a required field must be refused: %v", err)
	}
}
