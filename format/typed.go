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
	"fmt"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-objectstore/codes"
	"github.com/conduitio/conduit-objectstore/schemamap"
)

// Layout is the column layout of Parquet objects, the setting
// `format.parquet.layout`.
type Layout string

const (
	// LayoutOpenCDC is the default and today's S3 layout: operation, position,
	// payload, key (strings) and metadata (a string map). Records are not
	// interpreted.
	LayoutOpenCDC Layout = "opencdc"
	// LayoutTyped writes the record's After fields as top-level typed columns,
	// from the schema attached to the record, plus the _conduit_* row columns.
	LayoutTyped Layout = "typed"
)

// The columns a typed object adds after the payload fields.
const (
	ColBefore    = "_conduit_before"
	ColOp        = "_conduit_op"
	ColTS        = "_conduit_ts"
	ColPosition  = "_conduit_position"
	ColWriter    = "_conduit_writer"
	ColSeq       = "_conduit_seq"
	ColRow       = "_conduit_row"
	ColWrittenAt = "_conduit_written_at"
)

// SchemaResolver returns the Avro schema text registered for a subject and
// version. Versions are immutable, so Typed caches the answer; an error is not
// cached.
type SchemaResolver func(subject string, version int) ([]byte, error)

// ObjectMeta is what an object's row columns say about the object. It is known
// only when the writer has reserved the object's counter.
type ObjectMeta struct {
	// Writer is the writer id of the object, as in its key.
	Writer string
	// Seq is the writer's counter, as in the key.
	Seq uint64
	// WrittenAt is when the object is written; zero means now.
	WrittenAt time.Time
}

// Typed is the typed-layout state of an Encoder: where schemas come from, and
// the converters built from them. It is safe for concurrent use.
type Typed struct {
	family        string
	resolve       SchemaResolver
	includeBefore bool

	mu    sync.Mutex
	cache map[string]*typedSchema
}

type typedSchema struct {
	conv   *schemamap.Converter
	schema *arrow.Schema
	nPay   int
}

// NewTyped returns the typed-layout state. family names the connector in error
// codes. includeBefore adds the _conduit_before struct column.
func NewTyped(family string, resolve SchemaResolver, includeBefore bool) *Typed {
	return &Typed{family: family, resolve: resolve, includeBefore: includeBefore, cache: map[string]*typedSchema{}}
}

// WithTyped returns e with the typed layout. It is valid only for format
// parquet.
func (e Encoder) WithTyped(t *Typed) (Encoder, error) {
	if e.Format != Parquet {
		return Encoder{}, fmt.Errorf("%s: the typed layout is only supported with format parquet", ConfigKeyFormat)
	}
	e.Typed = t
	return e, nil
}

// GroupKey returns what must be equal for two records to share an object: for
// the typed layout the schema's subject and version, otherwise "". A typed
// record without a schema fails with codes.SchemaMissing: it is never written
// as strings (invariant 6).
func (e Encoder) GroupKey(r opencdc.Record) (string, error) {
	if e.Typed == nil {
		return "", nil
	}
	subject, version, err := e.Typed.schemaOf(r)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s@%d", subject, version), nil
}

func (t *Typed) schemaOf(r opencdc.Record) (string, int, error) {
	subject, err := r.Metadata.GetPayloadSchemaSubject()
	if err != nil {
		return "", 0, codes.New(t.family, codes.SchemaMissing, "the record has no schema attached (%s metadata); the typed layout takes its columns from the record's schema and never from sampling values. "+
			"Enable schema extraction on the source or an encode processor, or use layout opencdc", opencdc.MetadataPayloadSchemaSubject)
	}
	version, err := r.Metadata.GetPayloadSchemaVersion()
	if err != nil {
		return "", 0, codes.New(t.family, codes.SchemaMissing, "the record names the schema subject %q but no valid version (%s metadata)", subject, opencdc.MetadataPayloadSchemaVersion)
	}
	return subject, version, nil
}

// schema returns the converter and the full Arrow schema (payload columns,
// optional before, row columns) of the record's schema.
func (t *Typed) schema(r opencdc.Record) (*typedSchema, error) {
	subject, version, err := t.schemaOf(r)
	if err != nil {
		return nil, err
	}
	key := fmt.Sprintf("%s@%d", subject, version)
	t.mu.Lock()
	defer t.mu.Unlock()
	if ts, ok := t.cache[key]; ok {
		return ts, nil
	}
	if t.resolve == nil {
		return nil, codes.New(t.family, codes.SchemaMissing, "no schema source is configured for the typed layout")
	}
	text, err := t.resolve(subject, version)
	if err != nil {
		return nil, codes.Wrap(t.family, codes.SchemaMissing, err, "could not fetch the schema %q version %d", subject, version)
	}
	conv, err := schemamap.Convert(t.family, text)
	if err != nil {
		return nil, err
	}
	fields := append([]arrow.Field(nil), conv.Arrow().Fields()...)
	nPay := len(fields)
	if t.includeBefore {
		fields = append(fields, arrow.Field{Name: ColBefore, Type: conv.BeforeType(), Nullable: true})
	}
	fields = append(fields,
		arrow.Field{Name: ColOp, Type: arrow.BinaryTypes.String},
		arrow.Field{Name: ColTS, Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, Nullable: true},
		arrow.Field{Name: ColPosition, Type: arrow.BinaryTypes.Binary},
		arrow.Field{Name: ColWriter, Type: arrow.BinaryTypes.String},
		arrow.Field{Name: ColSeq, Type: arrow.PrimitiveTypes.Int64},
		arrow.Field{Name: ColRow, Type: arrow.PrimitiveTypes.Int32},
		arrow.Field{Name: ColWrittenAt, Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}},
	)
	ts := &typedSchema{conv: conv, schema: arrow.NewSchema(fields, nil), nPay: nPay}
	t.cache[key] = ts
	return ts, nil
}

// check refuses a record the typed layout cannot store without changing it.
// It appends the record to a scratch builder, so everything encode can refuse
// is refused here, in batch order, before anything is written.
func (t *Typed) check(r opencdc.Record) error {
	ts, err := t.schema(r)
	if err != nil {
		return err
	}
	b := array.NewRecordBuilder(memory.DefaultAllocator, ts.schema)
	defer b.Release()
	return t.appendRecord(ts, b, r, 0, ObjectMeta{Writer: "check", WrittenAt: time.Unix(0, 0)})
}

func (t *Typed) appendRecord(ts *typedSchema, b *array.RecordBuilder, r opencdc.Record, row int, m ObjectMeta) error {
	var after map[string]any
	switch d := r.Payload.After.(type) {
	case nil:
	case opencdc.StructuredData:
		after = d
	default:
		return codes.New(t.family, codes.SchemaViolation, "the payload is %T, not structured data; the typed layout needs the payload decoded with its schema (enable schema decoding before the destination)", d)
	}
	if r.Operation == opencdc.OperationDelete || after == nil {
		if r.Operation != opencdc.OperationDelete {
			return codes.New(t.family, codes.SchemaViolation, "a %s record has no After image; only a delete may have none", r.Operation)
		}
		ts.conv.AppendNullRow(b)
	} else if err := ts.conv.AppendRow(b, after); err != nil {
		return err
	}
	i := ts.nPay
	if t.includeBefore {
		var before map[string]any
		switch d := r.Payload.Before.(type) {
		case nil:
		case opencdc.StructuredData:
			before = d
		default:
			return codes.New(t.family, codes.SchemaViolation, "the before image is %T, not structured data", d)
		}
		if err := ts.conv.AppendBefore(b.Field(i), before); err != nil {
			return err
		}
		i++
	}
	b.Field(i).(*array.StringBuilder).Append(r.Operation.String())
	if created, err := r.Metadata.GetCreatedAt(); err == nil {
		b.Field(i + 1).(*array.TimestampBuilder).Append(arrow.Timestamp(created.UnixMicro()))
	} else {
		b.Field(i + 1).AppendNull()
	}
	b.Field(i + 2).(*array.BinaryBuilder).Append(r.Position)
	b.Field(i + 3).(*array.StringBuilder).Append(m.Writer)
	b.Field(i + 4).(*array.Int64Builder).Append(int64(m.Seq)) //nolint:gosec // a counter that starts at 1 and cannot reach 2^63
	b.Field(i + 5).(*array.Int32Builder).Append(int32(row))   //nolint:gosec // rows per object are bounded by the object size
	w := m.WrittenAt
	if w.IsZero() {
		w = time.Now()
	}
	b.Field(i + 6).(*array.TimestampBuilder).Append(arrow.Timestamp(w.UnixMicro()))
	return nil
}

// encode writes the records, which share one schema (see GroupKey), as one
// Parquet file.
func (t *Typed) encode(records []opencdc.Record, comp Compression, m ObjectMeta) ([]byte, error) {
	if len(records) == 0 {
		return nil, fmt.Errorf("no records to encode")
	}
	ts, err := t.schema(records[0])
	if err != nil {
		return nil, err
	}
	want := fmt.Sprintf("%s@%d", mustSubject(records[0]), mustVersion(records[0]))
	b := array.NewRecordBuilder(memory.DefaultAllocator, ts.schema)
	defer b.Release()
	for i, r := range records {
		subject, version, err := t.schemaOf(r)
		// Invariant 6: one schema per object. The writer groups by GroupKey,
		// so a mixed object is a bug in the caller; refusing it here keeps a
		// record from being written under another schema's columns.
		// guard: schema-per-object tests=^TestTyped_OneSchemaPerObject$
		if err != nil || fmt.Sprintf("%s@%d", subject, version) != want {
			return nil, codes.New(t.family, codes.SchemaViolation, "record %d has a different schema than record 0; an object holds one schema", i)
		}
		if err := t.appendRecord(ts, b, r, i, m); err != nil {
			return nil, err
		}
	}
	rec := b.NewRecordBatch()
	defer rec.Release()

	var buf bytes.Buffer
	props := parquet.NewWriterProperties(
		parquet.WithCompression(codec(comp)),
		parquet.WithStats(true),
		parquet.WithDictionaryDefault(true),
	)
	fw, err := pqarrow.NewFileWriter(ts.schema, &buf, props, pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema()))
	if err != nil {
		return nil, err
	}
	if err := fw.Write(rec); err != nil {
		return nil, err
	}
	if err := fw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func mustSubject(r opencdc.Record) string { s, _ := r.Metadata.GetPayloadSchemaSubject(); return s }
func mustVersion(r opencdc.Record) int    { v, _ := r.Metadata.GetPayloadSchemaVersion(); return v }

func codec(c Compression) compress.Compression {
	switch c {
	case CompressionNone:
		return compress.Codecs.Uncompressed
	case CompressionSnappy:
		return compress.Codecs.Snappy
	case CompressionZstd:
		return compress.Codecs.Zstd
	default:
		return compress.Codecs.Gzip
	}
}
