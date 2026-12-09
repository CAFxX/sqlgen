package genrt

import (
	"database/sql/driver"
	"math"
	"reflect"
	"slices"
	"strings"
	"time"
)

// Numbers whose meaning depends on the type of their placeholder. The sequential path describes a statement
// and pgx encodes each argument, in binary, for the type the server gives its placeholder; the PostgreSQL
// flavor's single-round-trip path sends the arguments as text without declared types, and the server reads
// the text as that type. Some numbers mean something else that way:
//
//   - A float32: its text is its shortest decimal (0.1), which a double precision or numeric placeholder
//     reads as another number than the float32's exact value (0.10000000149011612) that the sequential path
//     binds; a json, jsonb or text placeholder stores the shortest decimal on both paths.
//   - A float bound to a real (float4) placeholder that float32 cannot hold: pgx binds an infinity (1e300)
//     or zero (1e-50), where PostgreSQL refuses the text as out of range.
//   - On CockroachDB, any number bound to a real placeholder: CockroachDB keeps a REAL as a float64 and
//     rounds a value to float32 precision only where it arrives as a binary float4, as the sequential path
//     sends it; text, and any cast, keep the value as written.
//
//   - A float bound to a real placeholder that lies exactly halfway between two float32s: pgx rounds it to
//     even, PostgreSQL rounds its text to the nearer one (float32Tie).
//
// An operation with such an argument (TypedArgs) gets the types of its plain statement's parameters
// (describeParamTypes: one description per statement shape, cached), and the argument is bound as the
// sequential path binds it for its type (bindAsSequential). A forwarded value bound to a real placeholder on
// CockroachDB reaches the statement as text, which no cast rounds: that pipeline runs on the sequential path.

// float4OnlyBinary reports whether d's server rounds a float4 parameter to float32 precision only when it
// arrives in the binary format (CockroachDB). Nobody can ask a connection without a describer, and a server
// of dialect postgres may be CockroachDB: it is assumed to, so a number whose text it might keep unrounded
// needs a description, and without one its pipeline runs sequentially.
func float4OnlyBinary(d paramDescriber) bool {
	return d == nil || d.RoundsFloat4OnlyInBinary()
}

// maxExactFloat32Int is the largest magnitude below which every integer is a float32.
const maxExactFloat32Int = 1 << 24

// numberOf returns the number v holds (a value of an int, uint or float kind), following pointers and the
// database/sql Null types as pgx does; ok is false for anything else, NULL included, and for a value whose
// own driver.Valuer pgx would encode instead.
func numberOf(v reflect.Value) (n reflect.Value, ok bool) {
	for range maxValuerDepth {
		if !v.IsValid() || opaqueValuer(v.Type()) {
			return reflect.Value{}, false
		}
		if isNumberKind(v.Kind()) {
			return v, true
		}
		switch v.Kind() {
		case reflect.Pointer:
			if v.IsNil() {
				return reflect.Value{}, false
			}
			v = v.Elem()
		case reflect.Struct:
			if !IsSQLNull(v.Type()) || !v.Field(1).Bool() {
				return reflect.Value{}, false
			}
			v = v.Field(0) // what its Value returns
		default:
			return reflect.Value{}, false
		}
	}
	return reflect.Value{}, false
}

// IsSQLNull reports whether t is one of the database/sql Null types (NullFloat64, NullInt64, Null[T], ...):
// a value and its Valid flag.
func IsSQLNull(t reflect.Type) bool {
	return t.Kind() == reflect.Struct && t.PkgPath() == "database/sql" &&
		t.NumField() == 2 && t.Field(1).Name == "Valid"
}

// opaqueValuer reports whether t is a driver.Valuer other than a database/sql Null type (or a pointer to
// one): pgx encodes what its Value returns, which only calling it tells.
func opaqueValuer(t reflect.Type) bool {
	if !t.Implements(reflect.TypeFor[driver.Valuer]()) {
		return false
	}
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return !IsSQLNull(t)
}

// asFloat32 returns the float32 pgx binds for the number v in a float4 parameter (an integer converts
// directly, as pgx does, not through a float64); ok is false for an unsigned integer pgx refuses (beyond
// int64).
func asFloat32(v reflect.Value) (f float32, ok bool) {
	switch {
	case v.CanInt():
		return float32(v.Int()), true
	case v.CanUint():
		if v.Uint() > math.MaxInt64 {
			return 0, false
		}
		return float32(int64(v.Uint())), true
	}
	return float32(v.Float()), true
}

// meansMoreThanItsText reports whether the number v, sent as text, could mean another value than the
// sequential path binds (see above): a float32 always (for a double precision or numeric parameter), for a
// real parameter a float that float32 cannot hold or that is a float32 tie, and, where float4Binary, any
// number that float32 cannot hold exactly.
func meansMoreThanItsText(v reflect.Value, float4Binary bool) bool {
	switch {
	case v.Kind() == reflect.Float32:
		return true
	case v.CanInt():
		return float4Binary && beyondFloat32Int(v.Int())
	case v.CanUint():
		return float4Binary && v.Uint() > maxExactFloat32Int
	}
	return floatMeansMoreThanItsText(v.Float(), float4Binary)
}

func beyondFloat32Int(n int64) bool { return n > maxExactFloat32Int || n < -maxExactFloat32Int }

// floatMeansMoreThanItsText is meansMoreThanItsText for a float64: where float4Binary, one that is not a
// float32; elsewhere one that float32 cannot hold at all (PostgreSQL refuses its text, where pgx binds an
// infinity or zero) or that lies exactly halfway between two float32s (float32Tie). PostgreSQL reads any
// other float's shortest decimal text as the float32 pgx binds for it.
func floatMeansMoreThanItsText(f float64, float4Binary bool) bool {
	r := float32(f)
	if float4Binary {
		return float64(r) != f && !math.IsNaN(f)
	}
	return f != 0 && !math.IsInf(f, 0) && (r == 0 || math.IsInf(float64(r), 0) || float32Tie(f, r))
}

// float32Tie reports whether f, which rounds to the float32 r, lies exactly halfway between r and its
// neighbour on f's side. pgx rounds a tie to even (1+2^-24 to 1); PostgreSQL rounds the shortest decimal
// text of f (1.0000000596046448), which is not exactly halfway, to the nearer neighbour (1.0000001). Off a
// tie no float32 rounding boundary lies between f and its text (the text rounds back to f as a float64,
// and every boundary is a float64), so both round alike. Both differences are exact (Sterbenz: r and its
// neighbour are within a factor of two of f).
func float32Tie(f float64, r float32) bool {
	d := f - float64(r) // 0 when f is a float32: then o-f, a float32 step (or an infinity), is not 0
	o := math.Nextafter32(r, float32(math.Copysign(math.Inf(1), d)))
	return float64(o)-f == d
}

// numbersOf returns the slice or array arg holds (behind pointers) when its elements are numbers (not
// bytes), each possibly behind a pointer or in a database/sql Null type (numberElem); ok is false otherwise.
func numbersOf(arg any) (v reflect.Value, ok bool) {
	v = reflect.ValueOf(arg)
	for range maxValuerDepth {
		if !v.IsValid() || opaqueValuer(v.Type()) {
			return reflect.Value{}, false
		}
		switch v.Kind() {
		case reflect.Pointer:
			if v.IsNil() {
				return reflect.Value{}, false
			}
			v = v.Elem()
			continue
		case reflect.Slice, reflect.Array: // a nil slice has no elements to change: it stays NULL
		default:
			return reflect.Value{}, false
		}
		if !numberElem(v.Type().Elem()) {
			return reflect.Value{}, false
		}
		return v, true
	}
	return reflect.Value{}, false
}

// numberElem reports whether a list's elements of type t may be numbers: a number kind other than a byte,
// also behind one pointer or in a database/sql Null type. Each element is then what numberOf finds, NULL
// for one that is a driver.Valuer of its own (pgx binds what its Value returns), which leaves it as it is.
func numberElem(t reflect.Type) bool {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if IsSQLNull(t) {
		t = t.Field(0).Type
	}
	return t.Kind() != reflect.Uint8 && isNumberKind(t.Kind())
}

func isNumberKind(k reflect.Kind) bool {
	switch k {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		return true
	}
	return false
}

// TypedArgs reports whether one of args means something else as text without a declared type than what pgx
// binds for the type of its placeholder (see above): a number or a list of numbers that meansMoreThanItsText.
// float4Binary is wire.ParamDescriber's RoundsFloat4OnlyInBinary. A driver that sends arguments as text sends a
// statement with such arguments the way pgx does, with the types the server describes.
func TypedArgs(args []any, float4Binary bool) bool {
	for _, a := range args {
		switch x := a.(type) { // the common types, without reflection
		case nil, string, bool, []byte, time.Time, *argRef:
			continue
		case int64:
			if float4Binary && beyondFloat32Int(x) {
				return true
			}
			continue
		case float64:
			if floatMeansMoreThanItsText(x, float4Binary) {
				return true
			}
			continue
		case []float64:
			if slices.ContainsFunc(x, func(f float64) bool { return floatMeansMoreThanItsText(f, float4Binary) }) {
				return true
			}
			continue
		}
		if v, ok := numberOf(reflect.ValueOf(a)); ok {
			if meansMoreThanItsText(v, float4Binary) {
				return true
			}
			continue
		}
		if v, ok := numbersOf(a); ok {
			for i := range v.Len() {
				if e, ok := numberOf(v.Index(i)); ok && meansMoreThanItsText(e, float4Binary) {
					return true
				}
			}
		}
	}
	return false
}

// sequentialArg returns arg as the sequential path binds it for a parameter of type typ (a server type name,
// see wire.ParamDescriber), and whether that is another argument: a float for a real parameter (where
// float4Binary, any number) becomes the float64 of the float32 pgx binds (an infinity where it overflows,
// as there), its elements for a real[] one; a float32 for a double precision or numeric parameter, its
// elements for an array of them, becomes the float64 it widens to (exactly). A list becomes a []float64, or a
// []*float64 with nil for its NULL elements when it has any. Anything else is sent as it is.
func sequentialArg(arg any, typ string, float4Binary bool) (any, bool) {
	elem, isArray := strings.CutSuffix(typ, "[]")
	if elem != "float4" && elem != "float8" && elem != "numeric" {
		return nil, false
	}
	bind := func(v reflect.Value) (float64, bool) {
		if elem == "float4" && (float4Binary || v.CanFloat()) {
			f, ok := asFloat32(v)
			return float64(f), ok
		}
		if v.Kind() != reflect.Float32 {
			return 0, false
		}
		return v.Float(), true
	}
	if !isArray {
		v, ok := numberOf(reflect.ValueOf(arg))
		if !ok {
			return nil, false
		}
		f, ok := bind(v)
		if !ok || (v.Kind() == reflect.Float64 && (v.Float() == f || math.IsNaN(f))) {
			return nil, false
		}
		return f, true
	}
	v, ok := numbersOf(arg)
	if !ok {
		return nil, false
	}
	out, changed := make([]float64, v.Len()), false
	var null []bool // elements that are NULL (a nil pointer, an invalid Null), when there are any
	for i := range out {
		e, ok := numberOf(v.Index(i))
		if !ok { // numberElem: NULL
			if null == nil {
				null = make([]bool, len(out))
			}
			null[i] = true
			continue
		}
		f, ok := bind(e)
		if !ok {
			return nil, false
		}
		out[i] = f
		changed = changed || e.Kind() != reflect.Float64 || (e.Float() != f && !math.IsNaN(f))
	}
	if !changed {
		return nil, false
	}
	if null == nil {
		return out, true
	}
	withNulls := make([]*float64, len(out))
	for i := range out {
		if !null[i] {
			withNulls[i] = &out[i]
		}
	}
	return withNulls, true
}

// bindAsSequential makes the arguments of ops (with types, per operation, those of the parameters of its
// plain statement, nil where it needs none; see describeParamTypes) mean what they mean on the sequential
// path (sequentialArg): it rewrites them in a copy, which dropCondArgs undoes. A forwarded value bound to a
// real parameter where float4Binary cannot be made to (no cast rounds): the error wraps
// ErrWireNotApplicable, and the pipeline runs on the sequential path.
func bindAsSequential(ops []PipelineOp, types [][]string, float4Binary bool) error {
	for i, t := range types {
		if t == nil {
			continue
		}
		op := &ops[i]
		at := op.argParamTypes(t)
		for k := range min(len(op.Args), len(at)) {
			if _, isRef := op.Args[k].(*argRef); isRef {
				if float4Binary && at[k] == "float4" {
					return NotApplicable(FallbackServer, "%s: a forwarded value bound to a real (float4) parameter: "+
						"CockroachDB rounds it to float32 only when it arrives as a binary float4, which a forwarded "+
						"value cannot", opLabel(op))
				}
				continue
			}
			r, ok := sequentialArg(op.Args[k], at[k], float4Binary)
			if !ok {
				continue
			}
			if !op.argsRewritten {
				op.origArgs, op.argsRewritten = op.Args, true
				op.Args = slices.Clone(op.Args)
			}
			op.Args[k] = r
		}
	}
	return nil
}
