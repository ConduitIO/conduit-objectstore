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

package format

import (
	"bytes"
	"context"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-objectstore/codes"
)

const ordersAvro = `{"type":"record","name":"Order","fields":[
	{"name":"id","type":"long"},
	{"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}},
	{"name":"placed","type":{"type":"long","logicalType":"timestamp-micros"}},
	{"name":"status","type":{"type":"enum","name":"Status","symbols":["NEW","PAID"]}},
	{"name":"ref","type":{"type":"string","logicalType":"uuid"}},
	{"name":"note","type":["null","string"]},
	{"name":"tags","type":{"type":"array","items":"string"}}]}`

const ordersAvroV2 = `{"type":"record","name":"Order","fields":[
	{"name":"id","type":"long"},{"name":"note","type":["null","string"]},{"name":"extra","type":["null","int"]}]}`

func resolver(_ *testing.T) SchemaResolver {
	return func(subject string, version int) ([]byte, error) {
		switch fmt.Sprintf("%s@%d", subject, version) {
		case "orders@1":
			return []byte(ordersAvro), nil
		case "orders@2":
			return []byte(ordersAvroV2), nil
		case "orders@3": // the same columns as version 1
			return []byte(ordersAvro), nil
		}
		return nil, fmt.Errorf("no schema %s@%d", subject, version)
	}
}

func typedEncoder(t *testing.T, includeBefore bool, c Compression) Encoder {
	t.Helper()
	e := mustEncoder(t, Parquet, "", "", c)
	e.Family = "fam"
	e, err := e.WithTyped(NewTyped("fam", resolver(t), includeBefore))
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func typedRec(pos string, op opencdc.Operation, version int, after, before opencdc.StructuredData) opencdc.Record {
	r := opencdc.Record{
		Operation: op,
		Position:  opencdc.Position(pos),
		Metadata: opencdc.Metadata{
			opencdc.MetadataPayloadSchemaSubject: "orders",
			opencdc.MetadataPayloadSchemaVersion: fmt.Sprint(version),
			opencdc.MetadataCreatedAt:            "1700000000123456000",
		},
	}
	if after != nil {
		r.Payload.After = after
	}
	if before != nil {
		r.Payload.Before = before
	}
	return r
}

var placed = time.Date(2026, 12, 8, 10, 0, 0, 123456000, time.UTC)

func order(id int64, status string) opencdc.StructuredData {
	return opencdc.StructuredData{"id": id, "amount": big.NewRat(12345, 100), "placed": placed, "status": status,
		"ref": "123e4567-e89b-12d3-a456-426614174000", "tags": []any{"a", "b"}}
}

func readBack(t *testing.T, b []byte) arrow.RecordBatch {
	t.Helper()
	pf, err := file.NewParquetReader(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := fr.ReadTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Release()
	tr := array.NewTableReader(tbl, tbl.NumRows())
	defer tr.Release()
	if !tr.Next() {
		t.Fatal("no rows")
	}
	rec := tr.RecordBatch()
	rec.Retain()
	return rec
}

func col(rec arrow.RecordBatch, name string) arrow.Array {
	idx := rec.Schema().FieldIndices(name)
	if len(idx) != 1 {
		panic("no column " + name)
	}
	return rec.Column(idx[0])
}

// TestTyped_RoundTrip writes typed rows, reads them back and compares the
// values, the nulls of a delete, the row columns and the Parquet logical types.
//
//nolint:gocyclo // one assertion per column
func TestTyped_RoundTrip(t *testing.T) {
	for _, comp := range []Compression{CompressionDefault, CompressionNone, CompressionSnappy, CompressionGzip, CompressionZstd} {
		t.Run(string(comp), func(t *testing.T) {
			e := typedEncoder(t, false, comp)
			recs := []opencdc.Record{
				typedRec("p1", opencdc.OperationCreate, 1, order(1, "NEW"), nil),
				typedRec("p2", opencdc.OperationUpdate, 1, func() opencdc.StructuredData { o := order(2, "PAID"); o["note"] = "hi"; return o }(), nil),
				typedRec("p3", opencdc.OperationDelete, 1, nil, nil),
			}
			written := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
			b, err := e.MakeObject(recs, ObjectMeta{Writer: "w1", Seq: 7, WrittenAt: written})
			if err != nil {
				t.Fatal(err)
			}
			rec := readBack(t, b)
			defer rec.Release()
			if rec.NumRows() != 3 {
				t.Fatalf("rows = %d", rec.NumRows())
			}
			id := col(rec, "id").(*array.Int64)
			if id.Value(0) != 1 || id.Value(1) != 2 || !id.IsNull(2) {
				t.Errorf("id column: %v", id)
			}
			amt := col(rec, "amount").(*array.Decimal128)
			if amt.Value(0).BigInt().Int64() != 12345 || !amt.IsNull(2) {
				t.Errorf("amount: %v", amt)
			}
			ts := col(rec, "placed").(*array.Timestamp)
			if ts.Value(0) != arrow.Timestamp(placed.UnixMicro()) {
				t.Errorf("placed = %d", ts.Value(0))
			}
			if col(rec, "status").(*array.String).Value(1) != "PAID" {
				t.Error("enum column")
			}
			note := col(rec, "note").(*array.String)
			if !note.IsNull(0) || note.Value(1) != "hi" {
				t.Error("nullable column")
			}
			op := col(rec, ColOp).(*array.String)
			if op.Value(0) != "create" || op.Value(1) != "update" || op.Value(2) != "delete" {
				t.Errorf("op column must make the delete visible: %v", op)
			}
			if got := col(rec, ColPosition).(*array.Binary).Value(2); string(got) != "p3" {
				t.Errorf("position = %q", got)
			}
			if col(rec, ColWriter).(*array.String).Value(0) != "w1" || col(rec, ColSeq).(*array.Int64).Value(0) != 7 {
				t.Error("writer and seq columns")
			}
			if r := col(rec, ColRow).(*array.Int32); r.Value(0) != 0 || r.Value(2) != 2 {
				t.Error("row column")
			}
			if col(rec, ColWrittenAt).(*array.Timestamp).Value(0) != arrow.Timestamp(written.UnixMicro()) {
				t.Error("written_at")
			}
			if col(rec, ColTS).(*array.Timestamp).Value(0) != arrow.Timestamp(1700000000123456) {
				t.Error("_conduit_ts must be the record's own time")
			}
		})
	}
}

// The Parquet logical types are what a lake reader sees: DECIMAL, TIMESTAMP,
// UUID, STRING.
func TestTyped_ParquetLogicalTypes(t *testing.T) {
	b, err := typedEncoder(t, false, CompressionNone).MakeObject([]opencdc.Record{typedRec("p1", opencdc.OperationCreate, 1, order(1, "NEW"), nil)}, ObjectMeta{Writer: "w", Seq: 1})
	if err != nil {
		t.Fatal(err)
	}
	pf, err := file.NewParquetReader(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	sc := pf.MetaData().Schema
	for i := 0; i < sc.NumColumns(); i++ {
		c := sc.Column(i)
		got[c.Name()] = c.LogicalType().String() + "/" + c.PhysicalType().String()
	}
	for name, want := range map[string]string{"amount": "Decimal", "placed": "Timestamp", "ref": "UUID", "status": "String", "_conduit_ts": "Timestamp"} {
		if !strings.Contains(got[name], want) {
			t.Errorf("column %s is %q, want a %s logical type", name, got[name], want)
		}
	}
	// Non-key columns are OPTIONAL even where Avro says required (a delete row
	// cannot fill them).
	if sc.Column(0).MaxDefinitionLevel() == 0 {
		t.Error("payload columns must be optional")
	}
}

func TestTyped_BeforeColumn(t *testing.T) {
	e := typedEncoder(t, true, CompressionNone)
	rec := typedRec("p1", opencdc.OperationUpdate, 2, opencdc.StructuredData{"id": int64(1), "note": "new"}, opencdc.StructuredData{"id": int64(1), "note": "old"})
	b, err := e.MakeObject([]opencdc.Record{rec}, ObjectMeta{Writer: "w", Seq: 1})
	if err != nil {
		t.Fatal(err)
	}
	r := readBack(t, b)
	defer r.Release()
	bef := col(r, ColBefore).(*array.Struct)
	if got := bef.Field(1).(*array.String).Value(0); got != "old" {
		t.Fatalf("before.note = %q", got)
	}
}

// Invariant 6 refusals: each is a coded error, nothing is written as strings.
func TestTyped_Refusals(t *testing.T) {
	e := typedEncoder(t, false, CompressionNone)
	noSchema := typedRec("p", opencdc.OperationCreate, 1, order(1, "NEW"), nil)
	delete(noSchema.Metadata, opencdc.MetadataPayloadSchemaSubject)
	raw := typedRec("p", opencdc.OperationCreate, 1, nil, nil)
	raw.Payload.After = opencdc.RawData(`{"id":1}`)
	unknown := order(1, "NEW")
	unknown["surprise"] = 1
	badStatus := order(1, "NEW")
	badStatus["status"] = "GONE"
	missing := order(1, "NEW")
	delete(missing, "id")
	noAfter := typedRec("p", opencdc.OperationUpdate, 1, nil, nil)
	unresolvable := typedRec("p", opencdc.OperationCreate, 9, order(1, "NEW"), nil)
	for name, tc := range map[string]struct {
		r    opencdc.Record
		code codes.Code
	}{
		"no schema":       {noSchema, codes.SchemaMissing},
		"unresolvable":    {unresolvable, codes.SchemaMissing},
		"raw payload":     {raw, codes.SchemaViolation},
		"unknown field":   {typedRec("p", opencdc.OperationCreate, 1, unknown, nil), codes.SchemaViolation},
		"bad enum":        {typedRec("p", opencdc.OperationCreate, 1, badStatus, nil), codes.SchemaViolation},
		"missing field":   {typedRec("p", opencdc.OperationCreate, 1, missing, nil), codes.SchemaViolation},
		"update no after": {noAfter, codes.SchemaViolation},
	} {
		t.Run(name, func(t *testing.T) {
			err := e.Check(tc.r)
			if !codes.Is(err, tc.code) || !strings.HasPrefix(err.Error(), "fam.destination."+string(tc.code)) {
				t.Fatalf("err = %v, want code %s", err, tc.code)
			}
			if _, err := e.MakeBytes([]opencdc.Record{tc.r}); err == nil {
				t.Fatal("MakeBytes must refuse it too")
			}
		})
	}
	// The first refused record bounds the batch.
	good := typedRec("g", opencdc.OperationCreate, 1, order(1, "NEW"), nil)
	b, err := e.MakeBytes([]opencdc.Record{good, noSchema, good})
	var re *RecordError
	if err == nil || b == nil || !asRecordError(err, &re) || re.Index != 1 {
		t.Fatalf("b=%d err=%v", len(b), err)
	}
}

func asRecordError(err error, re **RecordError) bool {
	r, ok := err.(*RecordError) //nolint:errorlint // MakeBytes returns it directly
	if ok {
		*re = r
	}
	return ok
}

// An object holds one schema: a batch mixing two versions is refused rather
// than written under the first record's columns.
func TestTyped_OneSchemaPerObject(t *testing.T) {
	e := typedEncoder(t, false, CompressionNone)
	v1 := typedRec("a", opencdc.OperationCreate, 1, order(1, "NEW"), nil)
	// The second record claims schema version 3 but its payload fits version
	// 1's columns, so only the one-schema check stands between it and being
	// written under the wrong schema.
	v2 := typedRec("b", opencdc.OperationCreate, 3, order(2, "NEW"), nil)
	if _, err := e.MakeObject([]opencdc.Record{v1, v2}, ObjectMeta{Writer: "w", Seq: 1}); !codes.Is(err, codes.SchemaViolation) {
		t.Fatalf("err = %v", err)
	}
	k1, _ := e.GroupKey(v1)
	k2, _ := e.GroupKey(v2)
	if k1 == k2 || k1 != "orders@1" {
		t.Fatalf("group keys %q %q", k1, k2)
	}
}

func TestTyped_WithTypedOnlyForParquet(t *testing.T) {
	if _, err := mustEncoder(t, JSON, "", "", CompressionNone).WithTyped(NewTyped("f", nil, false)); err == nil {
		t.Fatal("typed layout with json must be refused")
	}
	if _, err := NewEncoder(JSON, "", "", CompressionZstd); err == nil {
		t.Fatal("zstd with json must be refused")
	}
}

func TestTyped_ResolverIsCachedAndErrorsAreNot(t *testing.T) {
	calls := 0
	var fail bool
	res := func(_ string, _ int) ([]byte, error) {
		calls++
		if fail {
			return nil, fmt.Errorf("registry down")
		}
		return []byte(ordersAvro), nil
	}
	e, _ := mustEncoder(t, Parquet, "", "", CompressionNone).WithTyped(NewTyped("fam", res, false))
	r := typedRec("p", opencdc.OperationCreate, 1, order(1, "NEW"), nil)
	fail = true
	if err := e.Check(r); !codes.Is(err, codes.SchemaMissing) {
		t.Fatalf("err = %v", err)
	}
	fail = false
	for range 3 {
		if err := e.Check(r); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 2 {
		t.Fatalf("resolver called %d times, want 2 (one failure, one success cached)", calls)
	}
}

// TestTyped_WriteSample writes a typed object to $OBJECTSTORE_SAMPLE_DIR so
// that readers outside arrow-go (DuckDB, PyArrow: see testdata/readers) can
// check it. It does nothing otherwise.
func TestTyped_WriteSample(t *testing.T) {
	dir := os.Getenv("OBJECTSTORE_SAMPLE_DIR")
	if dir == "" {
		t.Skip("OBJECTSTORE_SAMPLE_DIR not set")
	}
	recs := []opencdc.Record{
		typedRec("p1", opencdc.OperationCreate, 1, order(1, "NEW"), nil),
		typedRec("p2", opencdc.OperationUpdate, 1, order(2, "PAID"), nil),
		typedRec("p3", opencdc.OperationDelete, 1, nil, nil),
	}
	for _, c := range []Compression{CompressionNone, CompressionSnappy, CompressionGzip, CompressionZstd} {
		b, err := typedEncoder(t, true, c).MakeObject(recs, ObjectMeta{Writer: "w1", Seq: 1, WrittenAt: placed})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "typed-"+string(c)+".parquet"), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}
