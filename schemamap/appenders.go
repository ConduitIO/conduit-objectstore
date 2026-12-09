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
	"math"
	"math/big"
	"reflect"
	"sort"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-objectstore/codes"
	"github.com/google/uuid"
	"github.com/iskorotkov/avro/v2"
)

// tzUTC is the time zone of Arrow timestamps that are instants.
const tzUTC = "UTC"

type builder = array.Builder

type stringBuilder interface{ Append(string) }

type appender interface {
	append(b builder, v any) error
}

type appenderFunc func(b builder, v any) error

func (f appenderFunc) append(b builder, v any) error { return f(b, v) }

func (w *walker) violation(path, format string, args ...any) error {
	return codes.New(w.family, codes.SchemaViolation, "field %q: "+format, append([]any{path}, args...)...)
}

func (w *walker) mismatch(path, want string, v any) error {
	return w.violation(path, "expected %s, got %T", want, v)
}

//nolint:gocyclo // one flat table of the Avro primitive and logical types; splitting it scatters the type map
func (w *walker) primitive(t *avro.PrimitiveSchema, path string) (node, error) {
	var lt avro.LogicalType
	if l := t.Logical(); l != nil {
		lt = l.Type()
	}
	switch t.Type() {
	case avro.Boolean:
		return node{typ: arrow.FixedWidthTypes.Boolean, app: appenderFunc(func(b builder, v any) error {
			x, ok := v.(bool)
			if !ok {
				return w.mismatch(path, "bool", v)
			}
			b.(*array.BooleanBuilder).Append(x)
			return nil
		})}, nil
	case avro.Int:
		switch lt {
		case "":
			return node{typ: arrow.PrimitiveTypes.Int32, app: appenderFunc(func(b builder, v any) error {
				n, ok := asInt(v)
				if !ok {
					return w.mismatch(path, "int", v)
				}
				if n < math.MinInt32 || n > math.MaxInt32 {
					return w.violation(path, "%d does not fit int", n)
				}
				b.(*array.Int32Builder).Append(int32(n))
				return nil
			})}, nil
		case avro.Date:
			return node{typ: arrow.FixedWidthTypes.Date32, app: appenderFunc(func(b builder, v any) error {
				x, ok := v.(time.Time)
				if !ok {
					return w.mismatch(path, "time.Time (date)", v)
				}
				x = x.UTC()
				if x.Hour() != 0 || x.Minute() != 0 || x.Second() != 0 || x.Nanosecond() != 0 {
					return w.violation(path, "%s has a time of day; a date would lose it", x.Format(time.RFC3339Nano))
				}
				days := x.Unix() / 86400
				if days < math.MinInt32 || days > math.MaxInt32 {
					return w.violation(path, "%s is out of range for a date", x.Format(time.RFC3339))
				}
				b.(*array.Date32Builder).Append(arrow.Date32(days))
				return nil
			})}, nil
		case avro.TimeMillis:
			return node{typ: arrow.FixedWidthTypes.Time32ms, app: appenderFunc(func(b builder, v any) error {
				d, ok := asDuration(v)
				if !ok {
					return w.mismatch(path, "time.Duration (time-millis)", v)
				}
				if d < 0 || d >= 24*time.Hour || d%time.Millisecond != 0 {
					return w.violation(path, "%s is not a whole number of milliseconds within one day", d)
				}
				b.(*array.Time32Builder).Append(arrow.Time32(d / time.Millisecond))
				return nil
			})}, nil
		}
	case avro.Long:
		switch lt {
		case "":
			return node{typ: arrow.PrimitiveTypes.Int64, app: appenderFunc(func(b builder, v any) error {
				n, ok := asInt(v)
				if !ok {
					return w.mismatch(path, "long", v)
				}
				b.(*array.Int64Builder).Append(n)
				return nil
			})}, nil
		case avro.TimeMicros:
			return node{typ: arrow.FixedWidthTypes.Time64us, app: appenderFunc(func(b builder, v any) error {
				d, ok := asDuration(v)
				if !ok {
					return w.mismatch(path, "time.Duration (time-micros)", v)
				}
				if d < 0 || d >= 24*time.Hour || d%time.Microsecond != 0 {
					return w.violation(path, "%s is not a whole number of microseconds within one day", d)
				}
				b.(*array.Time64Builder).Append(arrow.Time64(d / time.Microsecond))
				return nil
			})}, nil
		case avro.TimestampMillis, avro.TimestampMicros, avro.TimestampNanos,
			avro.LocalTimestampMillis, avro.LocalTimestampMicros, avro.LocalTimestampNanos:
			unit := arrow.Millisecond
			switch lt {
			case avro.TimestampMicros, avro.LocalTimestampMicros:
				unit = arrow.Microsecond
			case avro.TimestampNanos, avro.LocalTimestampNanos:
				unit = arrow.Nanosecond
			}
			tz, local := tzUTC, false
			if lt == avro.LocalTimestampMillis || lt == avro.LocalTimestampMicros || lt == avro.LocalTimestampNanos {
				tz, local = "", true
			}
			return node{typ: &arrow.TimestampType{Unit: unit, TimeZone: tz}, app: appenderFunc(func(b builder, v any) error {
				x, ok := v.(time.Time)
				if !ok {
					return w.mismatch(path, "time.Time (timestamp)", v)
				}
				// Invariant 6: a local timestamp has no zone. The Avro codec
				// decodes it into the wall clock of time.Local, so the instant
				// differs by the process's zone; the value to store is the
				// wall clock itself, read as UTC. Without this a pipeline
				// under TZ=America/Los_Angeles wrote 10:00 as 18:00.
				// guard: local-timestamp-wall-clock tests=^TestLocalTimestamp_IgnoresTheProcessTimeZone$
				if local {
					x = time.Date(x.Year(), x.Month(), x.Day(), x.Hour(), x.Minute(), x.Second(), x.Nanosecond(), time.UTC)
				}
				n, err := timestampValue(x, unit)
				if err != nil {
					return w.violation(path, "%v", err)
				}
				b.(*array.TimestampBuilder).Append(arrow.Timestamp(n))
				return nil
			})}, nil
		}
	case avro.Float:
		return node{typ: arrow.PrimitiveTypes.Float32, app: appenderFunc(func(b builder, v any) error {
			f, ok := asFloat(v)
			if !ok {
				return w.mismatch(path, "float", v)
			}
			if !math.IsNaN(f) && !math.IsInf(f, 0) && float64(float32(f)) != f {
				return w.violation(path, "%v does not fit float exactly", f)
			}
			b.(*array.Float32Builder).Append(float32(f))
			return nil
		})}, nil
	case avro.Double:
		return node{typ: arrow.PrimitiveTypes.Float64, app: appenderFunc(func(b builder, v any) error {
			f, ok := asFloat(v)
			if !ok {
				return w.mismatch(path, "double", v)
			}
			b.(*array.Float64Builder).Append(f)
			return nil
		})}, nil
	case avro.String:
		switch lt {
		case "":
			return node{typ: arrow.BinaryTypes.String, app: appenderFunc(func(b builder, v any) error {
				x, ok := v.(string)
				if !ok {
					return w.mismatch(path, "string", v)
				}
				b.(*array.StringBuilder).Append(x)
				return nil
			})}, nil
		case avro.UUID:
			return node{typ: extensions.NewUUIDType(), app: appenderFunc(func(b builder, v any) error {
				x, ok := v.(string)
				if !ok {
					return w.mismatch(path, "string (uuid)", v)
				}
				u, err := uuid.Parse(x)
				if err != nil || len(x) != 36 {
					return w.violation(path, "%q is not a canonical UUID", x)
				}
				b.(*extensions.UUIDBuilder).Append(u)
				return nil
			})}, nil
		}
	case avro.Bytes:
		if d, ok := t.Logical().(*avro.DecimalLogicalSchema); ok {
			return w.decimal(d.Precision(), d.Scale(), path)
		}
		if lt == "" {
			return node{typ: arrow.BinaryTypes.Binary, app: appenderFunc(func(b builder, v any) error {
				x, ok := v.([]byte)
				if !ok {
					return w.mismatch(path, "[]byte", v)
				}
				b.(*array.BinaryBuilder).Append(x)
				return nil
			})}, nil
		}
	}
	return node{}, w.unsupported(path, "the logical type %q on %s is not supported", lt, t.Type())
}

func (w *walker) fixed(t *avro.FixedSchema, path string) (node, error) {
	if l := t.Logical(); l != nil {
		if d, ok := l.(*avro.DecimalLogicalSchema); ok {
			return w.decimal(d.Precision(), d.Scale(), path)
		}
		return node{}, w.unsupported(path, "the logical type %q on fixed is not supported (duration is refused: it has no Parquet column)", l.Type())
	}
	n := t.Size()
	return node{typ: &arrow.FixedSizeBinaryType{ByteWidth: n}, app: appenderFunc(func(b builder, v any) error {
		bs, ok := asFixed(v, n)
		if !ok {
			return w.violation(path, "expected %d bytes, got %T", n, v)
		}
		b.(*array.FixedSizeBinaryBuilder).Append(bs)
		return nil
	})}, nil
}

func (w *walker) decimal(p, s int, path string) (node, error) {
	if p < 1 || s < 0 || s > p {
		return node{}, w.unsupported(path, "decimal(%d,%d) is not a valid precision and scale", p, s)
	}
	if p > 76 {
		return node{}, w.unsupported(path, "decimal precision %d is above 76", p)
	}
	limit := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(p)), nil)
	scale := new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(s)), nil))
	unscaled := func(v any) (*big.Int, error) {
		r, ok := v.(*big.Rat)
		if !ok {
			return nil, w.mismatch(path, "*big.Rat (decimal)", v)
		}
		x := new(big.Rat).Mul(r, scale)
		if !x.IsInt() {
			return nil, w.violation(path, "%s does not fit decimal(%d,%d) without rounding", r.RatString(), p, s)
		}
		n := new(big.Int).Set(x.Num())
		if new(big.Int).Abs(n).Cmp(limit) >= 0 {
			return nil, w.violation(path, "%s does not fit decimal(%d,%d)", r.RatString(), p, s)
		}
		return n, nil
	}
	if p <= 38 {
		return node{typ: &arrow.Decimal128Type{Precision: int32(p), Scale: int32(s)}, app: appenderFunc(func(b builder, v any) error {
			n, err := unscaled(v)
			if err != nil {
				return err
			}
			b.(*array.Decimal128Builder).Append(decimal128.FromBigInt(n))
			return nil
		})}, nil
	}
	return node{typ: &arrow.Decimal256Type{Precision: int32(p), Scale: int32(s)}, app: appenderFunc(func(b builder, v any) error {
		n, err := unscaled(v)
		if err != nil {
			return err
		}
		b.(*array.Decimal256Builder).Append(decimal256.FromBigInt(n))
		return nil
	})}, nil
}

func (w *walker) listApp(el appender, path string) appender {
	return appenderFunc(func(b builder, v any) error {
		rv := reflect.ValueOf(v)
		if rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array || isBytes(v) {
			return w.mismatch(path, "array", v)
		}
		lb := b.(*array.ListBuilder)
		lb.Append(true)
		vb := lb.ValueBuilder()
		for i := 0; i < rv.Len(); i++ {
			if err := el.append(vb, rv.Index(i).Interface()); err != nil {
				return err
			}
		}
		return nil
	})
}

func isBytes(v any) bool { _, ok := v.([]byte); return ok }

func (w *walker) mapApp(val appender, path string) appender {
	return appenderFunc(func(b builder, v any) error {
		rv := reflect.ValueOf(v)
		if rv.Kind() != reflect.Map || rv.Type().Key().Kind() != reflect.String {
			return w.mismatch(path, "map with string keys", v)
		}
		keys := rv.MapKeys()
		sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
		mb := b.(*array.MapBuilder)
		mb.Append(true)
		kb, ib := mb.KeyBuilder().(*array.StringBuilder), mb.ItemBuilder()
		for _, k := range keys {
			kb.Append(k.String())
			if err := val.append(ib, rv.MapIndex(k).Interface()); err != nil {
				return err
			}
		}
		return nil
	})
}

func (w *walker) structApp(names []string, apps []appender, path string) appender {
	idx := make(map[string]int, len(names))
	for i, n := range names {
		idx[n] = i
	}
	return appenderFunc(func(b builder, v any) error {
		m, ok := asMap(v)
		if !ok {
			return w.mismatch(path, "record (map)", v)
		}
		for k := range m {
			if _, ok := idx[k]; !ok {
				return w.violation(path+"."+k, "the field is not in the schema")
			}
		}
		sb := b.(*array.StructBuilder)
		sb.Append(true)
		for i, n := range names {
			if err := apps[i].append(sb.FieldBuilder(i), m[n]); err != nil {
				return err
			}
		}
		return nil
	})
}

func asMap(v any) (map[string]any, bool) {
	switch m := v.(type) {
	case map[string]any:
		return m, true
	case opencdc.StructuredData:
		return m, true
	}
	return nil, false
}

func asInt(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint:
		if uint64(n) > math.MaxInt64 {
			return 0, false
		}
		return int64(n), true
	case uint64:
		if n > math.MaxInt64 {
			return 0, false
		}
		return int64(n), true
	case float64:
		// A JSON-decoded number: accepted only when exactly an integer.
		if n != math.Trunc(n) || math.Abs(n) > 1<<53 {
			return 0, false
		}
		return int64(n), true
	case float32:
		if n != float32(math.Trunc(float64(n))) || math.Abs(float64(n)) > 1<<24 {
			return 0, false
		}
		return int64(n), true
	}
	return 0, false
}

func asFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	}
	if i, ok := asInt(v); ok {
		if i > 1<<53 || i < -(1<<53) {
			return 0, false
		}
		return float64(i), true
	}
	return 0, false
}

func asDuration(v any) (time.Duration, bool) {
	d, ok := v.(time.Duration)
	return d, ok
}

func asFixed(v any, n int) ([]byte, bool) {
	if b, ok := v.([]byte); ok {
		return b, len(b) == n
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Array && rv.Type().Elem().Kind() == reflect.Uint8 && rv.Len() == n {
		out := make([]byte, n)
		reflect.Copy(reflect.ValueOf(out), rv)
		return out, true
	}
	return nil, false
}

// timestampValue converts t to the unit without losing precision or
// overflowing.
func timestampValue(t time.Time, unit arrow.TimeUnit) (int64, error) {
	switch unit {
	case arrow.Millisecond:
		if t.Nanosecond()%1e6 != 0 {
			return 0, errPrecision(t, "milliseconds")
		}
		return t.UnixMilli(), nil
	case arrow.Microsecond:
		if t.Nanosecond()%1e3 != 0 {
			return 0, errPrecision(t, "microseconds")
		}
		return t.UnixMicro(), nil
	default:
		// UnixNano is undefined outside years 1678 to 2262.
		if t.Year() < 1678 || t.Year() > 2261 {
			return 0, &rangeError{t}
		}
		return t.UnixNano(), nil
	}
}

type rangeError struct{ t time.Time }

func (e *rangeError) Error() string {
	return e.t.Format(time.RFC3339) + " is out of range for nanosecond timestamps (years 1678 to 2261)"
}

type precisionError struct {
	t    time.Time
	unit string
}

func (e *precisionError) Error() string {
	return e.t.Format(time.RFC3339Nano) + " has more precision than " + e.unit + "; the column would truncate it"
}

func errPrecision(t time.Time, unit string) error { return &precisionError{t, unit} }
