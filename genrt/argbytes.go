package genrt

// The size of the arguments of a chunk, estimated before anything is rendered: what the bound of a group of chunks
// (MaxBatchBytes) is measured in.

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"reflect"
	"time"
)

const (
	// ArgBytes is what every value counts, whatever it holds: a number, a boolean, a missing (nil) value.
	ArgBytes = 8

	// opaqueBytes is what a value counts that cannot be measured (a function, a channel, a value nested deeper
	// than maxMeasureDepth), and the least a driver.Valuer counts, whose Value() is not called to measure it.
	opaqueBytes = 256

	maxMeasureDepth = 8
)

// ArgsBytes estimates the payload of the arguments of a chunk, which is what the batch holds a few times over: ArgBytes
// per value, plus the length of the text or bytes it holds, wherever they are: a string, a byte slice, a pointer to
// either, the elements of a slice or an array (PostgreSQL arrays), the fields of a struct (sql.Null*), under named
// types as well. A value that cannot be measured counts opaqueBytes, never less. The common types are measured by a
// type switch that allocates nothing; the others by reflection, which only reads.
func ArgsBytes(args []any) int {
	n := 0
	for _, a := range args {
		n += valueBytes(a)
	}
	return n
}

// ValueBytes is the size of one value as ArgsBytes counts it (used by generated Stream methods, for the fields of the
// rows they buffer). It does not allocate for the common types.
func ValueBytes[T any](v T) int {
	if n, ok := commonBytes(any(v)); ok {
		return n
	}
	return reflectBytes(reflect.ValueOf(any(v)), 0)
}

func valueBytes(v any) int {
	if n, ok := commonBytes(v); ok {
		return n
	}
	return reflectBytes(reflect.ValueOf(v), 0)
}

// commonBytes measures the types that make most arguments, without allocating and without reflection.
func commonBytes(v any) (int, bool) {
	switch x := v.(type) {
	case nil, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, uintptr, float32, float64,
		*bool, *int, *int8, *int16, *int32, *int64, *uint, *uint8, *uint16, *uint32, *uint64, *float32, *float64:
		return ArgBytes, true
	case sql.NullBool, sql.NullByte, sql.NullInt16, sql.NullInt32, sql.NullInt64, sql.NullFloat64:
		return 2 * ArgBytes, true // the number and its flag
	case time.Time, *time.Time:
		return 3 * ArgBytes, true
	case sql.NullTime:
		return 4 * ArgBytes, true
	case string:
		return ArgBytes + len(x), true
	case []byte:
		return ArgBytes + len(x), true
	case json.RawMessage:
		return ArgBytes + len(x), true
	case sql.NullString:
		return ArgBytes + len(x.String), true
	case *string:
		if x == nil {
			return ArgBytes, true
		}
		return ArgBytes + len(*x), true
	case *[]byte:
		if x == nil {
			return ArgBytes, true
		}
		return ArgBytes + len(*x), true
	case []string:
		n := ArgBytes
		for _, s := range x {
			n += ArgBytes + len(s)
		}
		return n, true
	case []int64:
		return ArgBytes * (1 + len(x)), true
	case []int32:
		return ArgBytes * (1 + len(x)), true
	case []float64:
		return ArgBytes * (1 + len(x)), true
	}
	return 0, false
}

var (
	timeType   = reflect.TypeFor[time.Time]()
	valuerType = reflect.TypeFor[driver.Valuer]()
)

// reflectBytes measures any other value by what it holds. It is the cold path: it reads values, never calls their
// methods, and never takes more than the size of the value in work.
func reflectBytes(rv reflect.Value, depth int) int {
	if !rv.IsValid() {
		return ArgBytes
	}
	if depth > maxMeasureDepth {
		return opaqueBytes
	}
	t := rv.Type()
	if t == timeType {
		return 3 * ArgBytes
	}
	n := kindBytes(rv, depth)
	if t.Implements(valuerType) { // what Value() returns is not known: not less than an opaque value
		n = max(n, opaqueBytes)
	}
	return n
}

func kindBytes(rv reflect.Value, depth int) int {
	switch rv.Kind() {
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64:
		return ArgBytes
	case reflect.Complex64, reflect.Complex128:
		return 2 * ArgBytes
	case reflect.String:
		return ArgBytes + rv.Len()
	case reflect.Slice, reflect.Array:
		return ArgBytes + elementsBytes(rv, depth)
	case reflect.Pointer, reflect.Interface:
		if rv.IsNil() {
			return ArgBytes
		}
		return reflectBytes(rv.Elem(), depth+1)
	case reflect.Struct:
		n := 0
		for i := range rv.NumField() {
			n += reflectBytes(rv.Field(i), depth+1)
		}
		return max(n, ArgBytes)
	case reflect.Map:
		n := ArgBytes
		for it := rv.MapRange(); it.Next(); {
			n += reflectBytes(it.Key(), depth+1) + reflectBytes(it.Value(), depth+1)
		}
		return n
	}
	return opaqueBytes // a function, a channel, an unsafe pointer
}

// elementsBytes is what the elements of a slice or an array hold.
func elementsBytes(rv reflect.Value, depth int) int {
	switch k := rv.Type().Elem().Kind(); k {
	case reflect.Uint8: // bytes
		return rv.Len()
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr, reflect.Float32, reflect.Float64:
		return rv.Len() * ArgBytes
	}
	n := 0
	for i := range rv.Len() {
		n += reflectBytes(rv.Index(i), depth+1)
	}
	return n
}
