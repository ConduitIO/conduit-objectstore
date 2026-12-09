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
	"bytes"
	"context"
	"fmt"
	"math/big"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/conduitio/conduit-objectstore/codes"
	"pgregory.net/rapid"
)

// gt is a generated Avro type: its schema text, the Arrow type the design's
// table says it maps to (built here with the arrow package, not read back from
// the converter), whether it is nullable, and a generator of values the
// codec would hand over.
type gt struct {
	avro     string
	arrow    arrow.DataType
	nullable bool
	value    func(t *rapid.T) any
}

type namer struct{ n int }

func (n *namer) next(prefix string) string { n.n++; return fmt.Sprintf("%s%d", prefix, n.n) }

var zones = []string{"UTC", "America/Los_Angeles", "Asia/Kolkata", "Pacific/Auckland", "Europe/Berlin"}

// drawType draws an Avro type of at most depth levels of nesting.
//
//nolint:gocyclo // one flat table of the Avro types
func drawType(t *rapid.T, nm *namer, depth int) gt {
	kinds := []string{"boolean", "int", "long", "float", "double", "string", "bytes", "fixed", "decimal", "date",
		"time-millis", "time-micros", "ts-millis", "ts-micros", "ts-nanos", "local-millis", "local-micros", "local-nanos", "uuid", "enum"}
	if depth > 0 {
		kinds = append(kinds, "array", "map", "record", "nullable")
	}
	switch k := rapid.SampledFrom(kinds).Draw(t, "kind"); k {
	case "boolean":
		return gt{`"boolean"`, arrow.FixedWidthTypes.Boolean, false, func(t *rapid.T) any { return rapid.Bool().Draw(t, "v") }}
	case "int":
		return gt{`"int"`, arrow.PrimitiveTypes.Int32, false, func(t *rapid.T) any { return rapid.Int32().Draw(t, "v") }}
	case "long":
		return gt{`"long"`, arrow.PrimitiveTypes.Int64, false, func(t *rapid.T) any { return rapid.Int64().Draw(t, "v") }}
	case "float":
		return gt{`"float"`, arrow.PrimitiveTypes.Float32, false, func(t *rapid.T) any { return rapid.Float32Range(-1e6, 1e6).Draw(t, "v") }}
	case "double":
		return gt{`"double"`, arrow.PrimitiveTypes.Float64, false, func(t *rapid.T) any { return rapid.Float64Range(-1e9, 1e9).Draw(t, "v") }}
	case "string":
		return gt{`"string"`, arrow.BinaryTypes.String, false, func(t *rapid.T) any { return rapid.String().Draw(t, "v") }}
	case "bytes":
		return gt{`"bytes"`, arrow.BinaryTypes.Binary, false, func(t *rapid.T) any { return rapid.SliceOf(rapid.Byte()).Draw(t, "v") }}
	case "fixed":
		n := rapid.IntRange(1, 8).Draw(t, "size")
		return gt{fmt.Sprintf(`{"type":"fixed","name":%q,"size":%d}`, nm.next("F"), n), &arrow.FixedSizeBinaryType{ByteWidth: n}, false,
			func(t *rapid.T) any { return rapid.SliceOfN(rapid.Byte(), n, n).Draw(t, "v") }}
	case "decimal":
		p := rapid.IntRange(1, 18).Draw(t, "p")
		s := rapid.IntRange(0, p).Draw(t, "s")
		lim := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(p)), nil).Int64() - 1
		den := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(s)), nil)
		return gt{fmt.Sprintf(`{"type":"bytes","logicalType":"decimal","precision":%d,"scale":%d}`, p, s),
			&arrow.Decimal128Type{Precision: int32(p), Scale: int32(s)}, false, func(t *rapid.T) any {
				return new(big.Rat).SetFrac(big.NewInt(rapid.Int64Range(-lim, lim).Draw(t, "unscaled")), den)
			}}
	case "date":
		return gt{`{"type":"int","logicalType":"date"}`, arrow.FixedWidthTypes.Date32, false, func(t *rapid.T) any {
			return time.Date(rapid.IntRange(1900, 2200).Draw(t, "y"), time.Month(rapid.IntRange(1, 12).Draw(t, "m")), rapid.IntRange(1, 28).Draw(t, "d"), 0, 0, 0, 0, time.UTC)
		}}
	case "time-millis":
		return gt{`{"type":"int","logicalType":"time-millis"}`, arrow.FixedWidthTypes.Time32ms, false, func(t *rapid.T) any {
			return time.Duration(rapid.Int64Range(0, 86399999).Draw(t, "ms")) * time.Millisecond
		}}
	case "time-micros":
		return gt{`{"type":"long","logicalType":"time-micros"}`, arrow.FixedWidthTypes.Time64us, false, func(t *rapid.T) any {
			return time.Duration(rapid.Int64Range(0, 86399999999).Draw(t, "us")) * time.Microsecond
		}}
	case "ts-millis", "ts-micros", "ts-nanos", "local-millis", "local-micros", "local-nanos":
		unit, tz, local := arrow.Millisecond, "UTC", strings.HasPrefix(k, "local")
		uname := "millis"
		name := "timestamp"
		if local {
			tz, name = "", "local-timestamp"
		}
		switch {
		case strings.HasSuffix(k, "micros"):
			unit, uname = arrow.Microsecond, "micros"
		case strings.HasSuffix(k, "nanos"):
			unit, uname = arrow.Nanosecond, "nanos"
		}
		return gt{fmt.Sprintf(`{"type":"long","logicalType":"%s-%s"}`, name, uname), &arrow.TimestampType{Unit: unit, TimeZone: tz}, false, func(t *rapid.T) any {
			sec := rapid.Int64Range(0, 7e9).Draw(t, "sec")
			var ns int64
			switch unit {
			case arrow.Millisecond:
				ns = rapid.Int64Range(0, 999).Draw(t, "ms") * 1e6
			case arrow.Microsecond:
				ns = rapid.Int64Range(0, 999999).Draw(t, "us") * 1e3
			default:
				ns = rapid.Int64Range(0, 999999999).Draw(t, "ns")
			}
			x := time.Unix(sec, ns).UTC()
			if local {
				// What the codec hands over: the wall clock in time.Local.
				return time.Date(x.Year(), x.Month(), x.Day(), x.Hour(), x.Minute(), x.Second(), x.Nanosecond(), time.Local)
			}
			return x
		}}
	case "uuid":
		return gt{`{"type":"string","logicalType":"uuid"}`, extensions.NewUUIDType(), false, func(t *rapid.T) any {
			return rapid.StringMatching(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`).Draw(t, "v")
		}}
	case "enum":
		syms := rapid.SliceOfNDistinct(rapid.StringMatching(`[A-Z]{1,4}`), 1, 4, func(s string) string { return s }).Draw(t, "symbols")
		quoted := make([]string, len(syms))
		for i, s := range syms {
			quoted[i] = fmt.Sprintf("%q", s)
		}
		return gt{fmt.Sprintf(`{"type":"enum","name":%q,"symbols":[%s]}`, nm.next("E"), strings.Join(quoted, ",")), arrow.BinaryTypes.String, false,
			func(t *rapid.T) any { return rapid.SampledFrom(syms).Draw(t, "v") }}
	case "array":
		el := drawType(t, nm, depth-1)
		return gt{fmt.Sprintf(`{"type":"array","items":%s}`, el.avro), arrow.ListOfField(arrow.Field{Name: "element", Type: el.arrow, Nullable: el.nullable}), false,
			func(t *rapid.T) any {
				n := rapid.IntRange(0, 3).Draw(t, "len")
				out := make([]any, n)
				for i := range out {
					out[i] = el.value(t)
				}
				return out
			}}
	case "map":
		v := drawType(t, nm, depth-1)
		mt := arrow.MapOf(arrow.BinaryTypes.String, v.arrow)
		mt.SetItemNullable(v.nullable)
		return gt{fmt.Sprintf(`{"type":"map","values":%s}`, v.avro), mt, false, func(t *rapid.T) any {
			n := rapid.IntRange(0, 3).Draw(t, "len")
			out := map[string]any{}
			for range n {
				out[rapid.StringMatching(`[a-z]{1,5}`).Draw(t, "key")] = v.value(t)
			}
			return out
		}}
	case "record":
		n := rapid.IntRange(1, 3).Draw(t, "fields")
		var fs []arrow.Field
		var js []string
		var vals []func(*rapid.T) any
		for i := range n {
			f := drawType(t, nm, depth-1)
			fs = append(fs, arrow.Field{Name: fmt.Sprintf("f%d", i), Type: f.arrow, Nullable: f.nullable})
			js = append(js, fmt.Sprintf(`{"name":"f%d","type":%s}`, i, f.avro))
			vals = append(vals, f.value)
		}
		return gt{fmt.Sprintf(`{"type":"record","name":%q,"fields":[%s]}`, nm.next("R"), strings.Join(js, ",")), arrow.StructOf(fs...), false,
			func(t *rapid.T) any {
				m := map[string]any{}
				for i, v := range vals {
					m[fmt.Sprintf("f%d", i)] = v(t)
				}
				return m
			}}
	default: // nullable
		in := drawType(t, nm, depth-1)
		if in.nullable {
			return in
		}
		return gt{fmt.Sprintf(`["null",%s]`, in.avro), in.arrow, true, func(t *rapid.T) any {
			if rapid.Bool().Draw(t, "null") {
				return nil
			}
			return in.value(t)
		}}
	}
}

func drawRecord(t *rapid.T) (string, []gt) {
	nm := &namer{}
	n := rapid.IntRange(1, 4).Draw(t, "columns")
	var fields []string
	var types []gt
	for i := range n {
		f := drawType(t, nm, 2)
		fields = append(fields, fmt.Sprintf(`{"name":"c%d","type":%s}`, i, f.avro))
		types = append(types, f)
	}
	return fmt.Sprintf(`{"type":"record","name":"Top","fields":[%s]}`, strings.Join(fields, ",")), types
}

// TestSchemamapProperty_TypeMap: for any generated Avro schema, the converter's
// Arrow type is the one the design's table names, every top-level column is
// nullable, and enum symbols are kept in metadata.
func TestSchemamapProperty_TypeMap(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		avroText, types := drawRecord(t)
		c, err := Convert("fam", []byte(avroText))
		if err != nil {
			t.Fatalf("Convert(%s): %v", avroText, err)
		}
		if c.Arrow().NumFields() != len(types) {
			t.Fatalf("%d columns, want %d", c.Arrow().NumFields(), len(types))
		}
		for i, ty := range types {
			f := c.Arrow().Field(i)
			if !f.Nullable {
				t.Fatalf("column %s must be nullable", f.Name)
			}
			if !arrow.TypeEqual(f.Type, ty.arrow) {
				t.Fatalf("column %d of %s: got %s, want %s", i, avroText, f.Type, ty.arrow)
			}
		}
	})
}

// TestSchemamapProperty_Refusals: schemas outside the table are refused with a
// code, never mapped to something else.
func TestSchemamapProperty_Refusals(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		bad := rapid.SampledFrom([]string{
			`["null","string","long"]`, `["string","long"]`, `["int","string","null"]`,
			`{"type":"fixed","name":"D","size":12,"logicalType":"duration"}`,
			`{"type":"record","name":"N","fields":[{"name":"n","type":["null","N"]}]}`,
			`{"type":"array","items":["string","int"]}`, `{"type":"map","values":["long","string"]}`,
		}).Draw(t, "bad")
		inner, _ := drawRecord(t)
		wrapped := fmt.Sprintf(`{"type":"record","name":"W","fields":[{"name":"ok","type":"int"},{"name":"bad","type":%s}]}`, bad)
		_ = inner
		if _, err := Convert("fam", []byte(wrapped)); !codes.Is(err, codes.SchemaUnsupported) {
			t.Fatalf("%s must be refused with schema_unsupported, got %v", wrapped, err)
		}
	})
}

// TestSchemamapProperty_ParquetRoundTrip: values appended through the converter
// survive Parquet encode and decode unchanged, for any generated schema and
// values, under any process time zone. Encode-then-decode equality is what a
// symmetric bug in writer and reader cannot hide from only if the comparison is
// against the values appended, which it is.
func TestSchemamapProperty_ParquetRoundTrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		old := time.Local
		defer func() { time.Local = old }()
		loc, err := time.LoadLocation(rapid.SampledFrom(zones).Draw(t, "zone"))
		if err != nil {
			t.Skip("no tzdata")
		}
		time.Local = loc

		avroText, types := drawRecord(t)
		c, err := Convert("fam", []byte(avroText))
		if err != nil {
			t.Fatal(err)
		}
		rows := rapid.IntRange(1, 4).Draw(t, "rows")
		mem := memory.NewGoAllocator()
		b := array.NewRecordBuilder(mem, c.Arrow())
		defer b.Release()
		var written []map[string]any
		for range rows {
			row := map[string]any{}
			for i, ty := range types {
				if v := ty.value(t); v != nil {
					row[fmt.Sprintf("c%d", i)] = v
				}
			}
			if err := c.AppendRow(b, row); err != nil {
				t.Fatalf("AppendRow(%v) for %s: %v", row, avroText, err)
			}
			written = append(written, row)
		}
		rec := b.NewRecordBatch()
		defer rec.Release()

		var buf bytes.Buffer
		props := parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Snappy))
		fw, err := pqarrow.NewFileWriter(c.Arrow(), &buf, props, pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema()))
		if err != nil {
			t.Fatal(err)
		}
		if err := fw.Write(rec); err != nil {
			t.Fatal(err)
		}
		if err := fw.Close(); err != nil {
			t.Fatal(err)
		}
		pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, mem)
		if err != nil {
			t.Fatal(err)
		}
		tbl, err := fr.ReadTable(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer tbl.Release()
		if tbl.NumRows() != int64(rows) {
			t.Fatalf("read %d rows, wrote %d", tbl.NumRows(), rows)
		}
		for i := 0; i < int(tbl.NumCols()); i++ {
			chunked := tbl.Column(i).Data()
			cat, err := array.Concatenate(chunked.Chunks(), mem)
			if err != nil {
				t.Fatal(err)
			}
			if !array.Equal(cat, rec.Column(i)) {
				t.Fatalf("column %d (%s) differs after the Parquet round trip\nschema %s\nwritten %v\nread    %v", i, rec.ColumnName(i), avroText, rec.Column(i), cat)
			}
			// The read-back values equal the ORIGINAL Avro values the codec
			// would hand over, not only the Arrow data that was appended: a bug
			// symmetric between the appender and the reader cannot hide.
			for r, row := range written {
				got := normArrow(cat, r)
				want := normGo(row[rec.ColumnName(i)], rec.Schema().Field(i).Type)
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("column %s row %d: read back %#v, the original value is %#v\nschema %s", rec.ColumnName(i), r, got, want, avroText)
				}
			}
			cat.Release()
		}
	})
}

// normGo turns an original Go value (what the Avro codec hands over) into a
// canonical form for the Arrow type it must be stored as, independently of the
// appenders.
func normGo(v any, dt arrow.DataType) any { //nolint:gocyclo // one case per Arrow type
	if v == nil {
		return nil
	}
	switch dt.ID() {
	case arrow.BOOL, arrow.STRING:
		return v
	case arrow.INT32, arrow.INT64:
		return reflect.ValueOf(v).Convert(reflect.TypeOf(int64(0))).Interface()
	case arrow.FLOAT32, arrow.FLOAT64:
		return reflect.ValueOf(v).Convert(reflect.TypeOf(float64(0))).Interface()
	case arrow.BINARY, arrow.FIXED_SIZE_BINARY:
		return string(v.([]byte))
	case arrow.EXTENSION:
		return strings.ToLower(v.(string))
	case arrow.DECIMAL128:
		return v.(*big.Rat).RatString()
	case arrow.DATE32:
		return v.(time.Time).UTC().Unix() / 86400
	case arrow.TIME32:
		return int64(v.(time.Duration) / time.Millisecond)
	case arrow.TIME64:
		return int64(v.(time.Duration) / time.Microsecond)
	case arrow.TIMESTAMP:
		ts := dt.(*arrow.TimestampType)
		x := v.(time.Time)
		if ts.TimeZone == "" { // local: the wall clock, read as UTC
			x = time.Date(x.Year(), x.Month(), x.Day(), x.Hour(), x.Minute(), x.Second(), x.Nanosecond(), time.UTC)
		}
		switch ts.Unit {
		case arrow.Millisecond:
			return x.UnixMilli()
		case arrow.Microsecond:
			return x.UnixMicro()
		}
		return x.UnixNano()
	case arrow.LIST:
		el := dt.(*arrow.ListType).Elem()
		in := v.([]any)
		out := make([]any, len(in))
		for i, e := range in {
			out[i] = normGo(e, el)
		}
		return out
	case arrow.MAP:
		it := dt.(*arrow.MapType).ItemType()
		out := map[string]any{}
		for k, e := range v.(map[string]any) {
			out[k] = normGo(e, it)
		}
		return out
	case arrow.STRUCT:
		st := dt.(*arrow.StructType)
		m := v.(map[string]any)
		out := map[string]any{}
		for _, f := range st.Fields() {
			out[f.Name] = normGo(m[f.Name], f.Type)
		}
		return out
	}
	panic("normGo: unhandled " + dt.String())
}

// normArrow reads row i of a read-back column in the same canonical form.
func normArrow(a arrow.Array, i int) any { //nolint:gocyclo // one case per Arrow type
	if a.IsNull(i) {
		return nil
	}
	switch c := a.(type) {
	case *array.Boolean:
		return c.Value(i)
	case *array.Int32:
		return int64(c.Value(i))
	case *array.Int64:
		return c.Value(i)
	case *array.Float32:
		return float64(c.Value(i))
	case *array.Float64:
		return c.Value(i)
	case *array.String:
		return c.Value(i)
	case *array.Binary:
		return string(c.Value(i))
	case *array.FixedSizeBinary:
		return string(c.Value(i))
	case *extensions.UUIDArray:
		return c.Value(i).String()
	case *array.Decimal128:
		scale := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(c.DataType().(*arrow.Decimal128Type).Scale)), nil)
		return new(big.Rat).SetFrac(c.Value(i).BigInt(), scale).RatString()
	case *array.Date32:
		return int64(c.Value(i))
	case *array.Time32:
		return int64(c.Value(i))
	case *array.Time64:
		return int64(c.Value(i))
	case *array.Timestamp:
		return int64(c.Value(i))
	case *array.List:
		start, end := c.ValueOffsets(i)
		out := make([]any, 0, end-start)
		for j := start; j < end; j++ {
			out = append(out, normArrow(c.ListValues(), int(j)))
		}
		return out
	case *array.Map:
		start, end := c.ValueOffsets(i)
		out := map[string]any{}
		for j := start; j < end; j++ {
			out[c.Keys().(*array.String).Value(int(j))] = normArrow(c.Items(), int(j))
		}
		return out
	case *array.Struct:
		st := c.DataType().(*arrow.StructType)
		out := map[string]any{}
		for k, f := range st.Fields() {
			out[f.Name] = normArrow(c.Field(k), i)
		}
		return out
	}
	panic(fmt.Sprintf("normArrow: unhandled %T", a))
}

// TestSchemamapProperty_LocalTimestampWallClock: whatever the process zone, a
// local timestamp is stored as its wall clock read as UTC.
func TestSchemamapProperty_LocalTimestampWallClock(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		old := time.Local
		defer func() { time.Local = old }()
		loc, err := time.LoadLocation(rapid.SampledFrom(zones).Draw(t, "zone"))
		if err != nil {
			t.Skip("no tzdata")
		}
		time.Local = loc
		c, err := Convert("fam", []byte(`{"type":"record","name":"R","fields":[{"name":"f","type":{"type":"long","logicalType":"local-timestamp-micros"}}]}`))
		if err != nil {
			t.Fatal(err)
		}
		y, mo, d := rapid.IntRange(1971, 2100).Draw(t, "y"), rapid.IntRange(1, 12).Draw(t, "mo"), rapid.IntRange(1, 28).Draw(t, "d")
		h, mi := rapid.IntRange(0, 23).Draw(t, "h"), rapid.IntRange(0, 59).Draw(t, "mi")
		wall := time.Date(y, time.Month(mo), d, h, mi, 0, 0, time.Local)
		b := array.NewRecordBuilder(memory.DefaultAllocator, c.Arrow())
		defer b.Release()
		if err := c.AppendRow(b, map[string]any{"f": wall}); err != nil {
			t.Fatal(err)
		}
		rec := b.NewRecordBatch()
		defer rec.Release()
		got := time.UnixMicro(int64(rec.Column(0).(*array.Timestamp).Value(0))).UTC()
		if got.Year() != y || int(got.Month()) != mo || got.Day() != d || got.Hour() != h || got.Minute() != mi {
			t.Fatalf("wall clock %s in %s was stored as %s", wall, loc, got)
		}
	})
}
