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

// Package schemamap converts Avro schemas to Arrow schemas and appends
// decoded record payloads to Arrow builders. It is the one Avro-to-Arrow
// converter of the Conduit connector family: typed Parquet in the
// object-storage connectors uses it, and the Iceberg connector is meant to.
//
// The converter is written against github.com/iskorotkov/avro/v2, the Avro
// library conduit-commons already uses; it does not import arrow-go's own Avro
// reader, which would add a second Avro implementation.
//
// # Type map
//
//	Avro                                 Arrow
//	boolean, int, long, float, double    same
//	string, bytes                        String, Binary
//	fixed(n)                             FixedSizeBinary(n)
//	decimal(p,s) on bytes or fixed       Decimal128 (p <= 38) or Decimal256
//	date                                 Date32
//	time-millis, time-micros             Time32(ms), Time64(us)
//	timestamp-millis, -micros, -nanos    Timestamp(unit, "UTC")
//	local-timestamp-*                    Timestamp(unit) with no zone
//	uuid                                 UUID extension (FixedSizeBinary(16))
//	enum                                 String; the symbols are kept in the
//	                                     field metadata under "avro.enum.symbols"
//	array<T>, map<string,T>, record      List, Map, Struct
//	[null, T] or [T, null]               nullable T
//
// Refused with codes.SchemaUnsupported: any other union, recursive types,
// duration, a top-level schema that is not a record, and field names Arrow or
// Parquet cannot carry. Nothing is stringified.
//
// # Invariant 6
//
// A value that does not fit its declared type (a decimal that does not fit
// (p,s), a timestamp out of range for its unit, an integer out of range, an
// enum symbol that is not declared, a field the schema does not have) is an
// error, never coerced or clamped. Integers and floats are accepted only when
// the conversion is exact.
package schemamap

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/conduitio/conduit-objectstore/codes"
	"github.com/iskorotkov/avro/v2"
)

// MetaEnumSymbols is the Arrow field-metadata key that keeps the symbols of an
// Avro enum (a JSON array), so the information is not lost when the column is a
// string (decision D4).
const MetaEnumSymbols = "avro.enum.symbols"

// Converter is the Arrow form of one Avro record schema. It is immutable and
// safe for concurrent use.
type Converter struct {
	family      string
	name        string
	fingerprint string
	fields      []field
	byName      map[string]int
	schema      *arrow.Schema
	before      arrow.DataType
}

// ReservedPrefix starts the names of the columns the connectors add to a row.
// A payload field with such a name is refused (codes.ReservedColumn).
const ReservedPrefix = "_conduit_"

type field struct {
	name string
	typ  arrow.DataType
	meta arrow.Metadata
	app  appender
	// required: the Avro type is not nullable, so a record that is not a
	// delete must carry a value.
	required bool
}

// Convert parses an Avro schema and returns its converter. Every top-level
// column is nullable: a delete record has no After image, and its row must be
// all nulls (invariant 6: the operation column says why). Nested fields keep
// the nullability the Avro schema declares. family names the connector in error
// codes ("gcs", "azure", "iceberg").
func Convert(family string, avroJSON []byte) (*Converter, error) {
	// A cache of this schema's own: names defined by another schema parsed
	// earlier in the process must not leak in (invariant 6).
	sch, err := avro.ParseBytesWithCache(avroJSON, "", &avro.SchemaCache{}) //nolint:forbidigo // a fresh cache per schema, as conduit-commons does
	if err != nil {
		return nil, codes.Wrap(family, codes.SchemaUnsupported, err, "could not parse the Avro schema")
	}
	rec, ok := sch.(*avro.RecordSchema)
	if !ok {
		return nil, codes.New(family, codes.SchemaUnsupported, "the typed layout needs an Avro record at the top level, got %s", sch.Type())
	}
	sum := sha256.Sum256([]byte(rec.String()))
	c := &Converter{family: family, name: recordName(rec), fingerprint: hex.EncodeToString(sum[:8]), byName: map[string]int{}}
	w := &walker{family: family, stack: map[string]bool{c.name: true}}
	for _, f := range rec.Fields() {
		if strings.HasPrefix(f.Name(), ReservedPrefix) {
			return nil, codes.New(family, codes.ReservedColumn, "the schema %s has a field %q; names starting with %s are reserved for the columns the connector adds (rename the field with a processor)", c.name, f.Name(), ReservedPrefix)
		}
		n, err := w.node(f.Type(), f.Name())
		if err != nil {
			return nil, err
		}
		required := !n.nullable
		n = n.asNullable()
		c.byName[f.Name()] = len(c.fields)
		c.fields = append(c.fields, field{name: f.Name(), typ: n.typ, meta: n.meta, app: n.app, required: required})
	}
	if len(c.fields) == 0 {
		return nil, codes.New(family, codes.SchemaUnsupported, "the record %s has no fields", c.name)
	}
	af := make([]arrow.Field, len(c.fields))
	for i, f := range c.fields {
		af[i] = arrow.Field{Name: f.name, Type: f.typ, Nullable: true, Metadata: f.meta}
	}
	c.schema = arrow.NewSchema(af, nil)
	c.before = arrow.StructOf(af...)
	return c, nil
}

func recordName(r *avro.RecordSchema) string {
	if n := r.FullName(); n != "" {
		return n
	}
	return r.Name()
}

// Name is the Avro record's full name.
func (c *Converter) Name() string { return c.name }

// Fingerprint is a short digest of the schema's canonical form.
func (c *Converter) Fingerprint() string { return c.fingerprint }

// Arrow is the Arrow schema of the record's fields, all top-level columns
// nullable.
func (c *Converter) Arrow() *arrow.Schema { return c.schema }

// FieldNames lists the top-level columns in schema order.
func (c *Converter) FieldNames() []string {
	out := make([]string, len(c.fields))
	for i, f := range c.fields {
		out[i] = f.name
	}
	return out
}

// AppendRow appends one record's fields to b, whose schema is Arrow()
// extended by trailing columns the caller owns. A field that is not in the
// schema is an error (codes.SchemaViolation), as is a missing value for a
// field the Avro schema does not make nullable.
//
// On error b may hold a partial row: callers run AppendRow against a scratch
// builder first (the typed encoder does, in Check) or discard b.
func (c *Converter) AppendRow(b *array.RecordBuilder, data map[string]any) error {
	for k := range data {
		if _, ok := c.byName[k]; !ok {
			return codes.New(c.family, codes.SchemaViolation, "field %q is in the record but not in the schema %s", k, c.name)
		}
	}
	for i, f := range c.fields {
		v := data[f.name]
		if v == nil && f.required {
			return codes.New(c.family, codes.SchemaViolation, "field %q is required by the schema %s and the record has no value for it", f.name, c.name)
		}
		if err := f.app.append(b.Field(i), v); err != nil {
			return err
		}
	}
	return nil
}

// BeforeType is the Arrow type of the `_conduit_before` column: a struct of
// the record's fields, every one nullable.
func (c *Converter) BeforeType() arrow.DataType { return c.before }

// AppendBefore appends the before image of a record to b, a builder of
// BeforeType. A nil image appends a null.
func (c *Converter) AppendBefore(b array.Builder, data map[string]any) error {
	if data == nil {
		b.AppendNull()
		return nil
	}
	for k := range data {
		if _, ok := c.byName[k]; !ok {
			return codes.New(c.family, codes.SchemaViolation, "field %q is in the before image but not in the schema %s", k, c.name)
		}
	}
	for _, f := range c.fields {
		if f.required && data[f.name] == nil {
			return codes.New(c.family, codes.SchemaViolation, "field %q is required by the schema %s and the before image has no value for it", f.name, c.name)
		}
	}
	sb := b.(*array.StructBuilder)
	sb.Append(true)
	for i, f := range c.fields {
		if err := f.app.append(sb.FieldBuilder(i), data[f.name]); err != nil {
			return err
		}
	}
	return nil
}

// AppendNullRow appends a row of nulls: the payload of a delete.
func (c *Converter) AppendNullRow(b *array.RecordBuilder) {
	for i := range c.fields {
		b.Field(i).AppendNull()
	}
}

// walker converts nested Avro schemas. stack holds the named types being
// converted, to refuse recursion.
type walker struct {
	family string
	stack  map[string]bool
}

type node struct {
	typ      arrow.DataType
	meta     arrow.Metadata
	nullable bool
	app      appender
}

// asNullable wraps the appender so that a nil value appends a null.
func (n node) asNullable() node {
	if n.nullable {
		return n
	}
	inner := n.app
	n.nullable = true
	n.app = appenderFunc(func(b builder, v any) error {
		if v == nil {
			b.AppendNull()
			return nil
		}
		return inner.append(b, v)
	})
	return n
}

func (w *walker) unsupported(path, format string, args ...any) error {
	return codes.New(w.family, codes.SchemaUnsupported, "field %q: "+format, append([]any{path}, args...)...)
}

func (w *walker) node(s avro.Schema, path string) (node, error) {
	switch t := s.(type) {
	case *avro.RefSchema:
		// A named type used again. A reference to a record that is being
		// converted is recursion; record() refuses it.
		return w.node(t.Schema().(avro.Schema), path)
	case *avro.PrimitiveSchema:
		return w.primitive(t, path)
	case *avro.FixedSchema:
		return w.fixed(t, path)
	case *avro.EnumSchema:
		syms := t.Symbols()
		sb, _ := json.Marshal(syms)
		set := make(map[string]struct{}, len(syms))
		for _, s := range syms {
			set[s] = struct{}{}
		}
		return node{typ: arrow.BinaryTypes.String, meta: arrow.NewMetadata([]string{MetaEnumSymbols}, []string{string(sb)}),
			app: appenderFunc(func(b builder, v any) error {
				str, ok := v.(string)
				if !ok {
					return w.mismatch(path, "enum symbol (string)", v)
				}
				if _, ok := set[str]; !ok {
					return w.violation(path, "%q is not a symbol of the enum %s", str, t.Name())
				}
				b.(stringBuilder).Append(str)
				return nil
			})}, nil
	case *avro.ArraySchema:
		return w.array(t, path)
	case *avro.MapSchema:
		return w.mapOf(t, path)
	case *avro.RecordSchema:
		return w.record(t, path)
	case *avro.UnionSchema:
		return w.union(t, path)
	case *avro.NullSchema:
		return node{}, w.unsupported(path, "a null-only type has no column")
	default:
		return node{}, w.unsupported(path, "Avro type %s is not supported", s.Type())
	}
}

func (w *walker) union(t *avro.UnionSchema, path string) (node, error) {
	types := t.Types()
	var nonNull []avro.Schema
	hasNull := false
	for _, s := range types {
		if s.Type() == avro.Null {
			hasNull = true
			continue
		}
		nonNull = append(nonNull, s)
	}
	if !hasNull || len(nonNull) != 1 {
		var names []string
		for _, s := range types {
			names = append(names, string(s.Type()))
		}
		return node{}, w.unsupported(path, "the union [%s] is not [null, T]; only nullable fields are supported, a general union has no honest column type", strings.Join(names, ", "))
	}
	n, err := w.node(nonNull[0], path)
	if err != nil {
		return node{}, err
	}
	return n.asNullable(), nil
}

func (w *walker) array(t *avro.ArraySchema, path string) (node, error) {
	el, err := w.node(t.Items(), path+"[]")
	if err != nil {
		return node{}, err
	}
	elf := arrow.Field{Name: "element", Type: el.typ, Nullable: el.nullable, Metadata: el.meta}
	return node{typ: arrow.ListOfField(elf), app: w.listApp(el.app, path)}, nil
}

func (w *walker) mapOf(t *avro.MapSchema, path string) (node, error) {
	v, err := w.node(t.Values(), path+"{}")
	if err != nil {
		return node{}, err
	}
	mt := arrow.MapOfWithMetadata(arrow.BinaryTypes.String, arrow.Metadata{}, v.typ, v.meta)
	mt.SetItemNullable(v.nullable)
	return node{typ: mt, app: w.mapApp(v.app, path)}, nil
}

func (w *walker) record(t *avro.RecordSchema, path string) (node, error) {
	name := recordName(t)
	if w.stack[name] {
		return node{}, w.unsupported(path, "the type %s is recursive; the typed layout cannot flatten a recursive type", name)
	}
	w.stack[name] = true
	defer delete(w.stack, name)
	var fs []arrow.Field
	var apps []appender
	var names []string
	for _, f := range t.Fields() {
		n, err := w.node(f.Type(), path+"."+f.Name())
		if err != nil {
			return node{}, err
		}
		fs = append(fs, arrow.Field{Name: f.Name(), Type: n.typ, Nullable: n.nullable, Metadata: n.meta})
		apps = append(apps, n.app)
		names = append(names, f.Name())
	}
	if len(fs) == 0 {
		return node{}, w.unsupported(path, "the record %s has no fields", name)
	}
	return node{typ: arrow.StructOf(fs...), app: w.structApp(names, apps, path)}, nil
}
