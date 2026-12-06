package rt

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// typesDescriber answers DescribeParams from a table of statement text to parameter types, as a server that
// rounds a float4 only in binary (CockroachDB) when float4Binary is set.
type typesDescriber struct {
	types        map[string][]string
	float4Binary bool
	calls        [][]string
}

func (d *typesDescriber) DescribeParams(_ context.Context, sqls []string) ([][]string, error) {
	d.calls = append(d.calls, slices.Clone(sqls))
	out := make([][]string, len(sqls))
	for i, s := range sqls {
		out[i] = d.types[s]
	}
	return out, nil
}

func (d *typesDescriber) RoundsFloat4OnlyInBinary() bool { return d.float4Binary }

type (
	faPrice   float64
	faSmall   float32
	faValuer  float64 // a driver.Valuer: pgx binds what Value returns, not the number
	faFloats  []float64
	faNumbers [2]float32
)

func (v faValuer) Value() (driver.Value, error) { return "0.1", nil }

// faDeep returns v behind n pointers.
func faDeep(v any, n int) any {
	for range n {
		p := reflect.New(reflect.TypeOf(v))
		p.Elem().Set(reflect.ValueOf(v))
		v = p.Interface()
	}
	return v
}

// faRounderConn is a wire connection of a server that rounds a float4 only in binary.
type faRounderConn struct{ *mockWireConn }

func (faRounderConn) RoundsFloat4OnlyInBinary() bool { return true }

// The describer says, and a connection wrapped by WrapConnector forwards what its driver's connection says.
func TestFloat4OnlyBinary(t *testing.T) {
	t.Parallel()
	if float4OnlyBinary(nil) || float4OnlyBinary(&fakeDescriber{}) || float4OnlyBinary(&typesDescriber{}) || !float4OnlyBinary(&typesDescriber{float4Binary: true}) {
		t.Error("float4OnlyBinary does not follow the describer")
	}
	cfg := &mockDriverConfig{describe: &fakeDescriber{}}
	if !(&pipelineConnWrapper{Conn: faRounderConn{&mockWireConn{mockConn: mockConn{cfg: cfg}}}}).RoundsFloat4OnlyInBinary() ||
		(&pipelineConnWrapper{Conn: &mockWireConn{mockConn: mockConn{cfg: cfg}}}).RoundsFloat4OnlyInBinary() ||
		(&pipelineConnWrapper{Conn: &mockConn{cfg: cfg}}).RoundsFloat4OnlyInBinary() {
		t.Error("the wrapper does not forward RoundsFloat4OnlyInBinary")
	}
}

func TestSequentialArg(t *testing.T) {
	t.Parallel()
	r := float64(float32(0.1))  // 0.1 rounded to float32
	w := float64(float32(0.25)) // exact
	f64 := func(f float64) *float64 { return &f }
	for _, tc := range []struct {
		name   string
		arg    any
		typ    string
		binary bool
		want   any // nil: sent as it is
	}{
		// CockroachDB, a real parameter: the float32 pgx binds, as a float64
		{"float64", 0.1, "float4", true, r},
		{"pointer", f64(0.1), "float4", true, r},
		{"NullFloat64", sql.NullFloat64{Float64: 0.1, Valid: true}, "float4", true, r},
		{"pointer to NullFloat64", &sql.NullFloat64{Float64: 0.1, Valid: true}, "float4", true, r},
		{"Null[float64]", sql.Null[float64]{V: 0.1, Valid: true}, "float4", true, r},
		{"named float64", faPrice(0.1), "float4", true, r},
		{"int64 beyond float32", int64(16777217), "float4", true, float64(16777216)},
		{"int32 beyond float32", int32(16777217), "float4", true, float64(16777216)},
		{"uint64 beyond float32", uint64(16777217), "float4", true, float64(16777216)},
		{"int64 rounded directly, not through float64", int64(1<<62 + 1<<38 + 1), "float4", true, float64(float32(int64(1<<62 + 1<<38 + 1)))},
		{"NullInt64", sql.NullInt64{Int64: 16777217, Valid: true}, "float4", true, float64(16777216)},
		{"a small integer becomes its float", int64(7), "float4", true, float64(7)},
		{"float32", float32(0.1), "float4", true, r},
		{"overflow is an infinity", 1e300, "float4", true, math.Inf(1)},
		{"negative overflow", -1e300, "float4", true, math.Inf(-1)},
		{"underflow is zero", 1e-50, "float4", true, float64(0)},
		{"exact in float32", 0.25, "float4", true, nil},
		{"NaN", math.NaN(), "float4", true, nil},
		{"infinity", math.Inf(1), "float4", true, nil},
		{"uint64 pgx refuses", uint64(math.MaxUint64), "float4", true, nil},
		{"nil pointer", (*float64)(nil), "float4", true, nil},
		{"NULL NullFloat64", sql.NullFloat64{Float64: 0.1}, "float4", true, nil},
		{"a Valuer of its own", faValuer(0.1), "float4", true, nil},
		{"a database/sql struct that is not a Null", sql.NamedArg{Name: "v", Value: 0.1}, "float4", true, nil},
		{"a string", "0.1", "float4", true, nil},
		{"nil", nil, "float4", true, nil},
		{"a float64 for float8", 0.1, "float8", true, nil},
		// PostgreSQL, a real parameter: a float as pgx rounds it (the text would round alike, but is refused
		// beyond float32's range), an integer as it is (its text rounds alike)
		{"a float64 for real on PostgreSQL", 0.1, "float4", false, r},
		{"overflow on PostgreSQL", -1e300, "float4", false, math.Inf(-1)},
		{"underflow on PostgreSQL", 1e-50, "float4", false, float64(0)},
		{"exact on PostgreSQL", 0.25, "float4", false, nil},
		{"an int64 for real on PostgreSQL", int64(16777217), "float4", false, nil},
		// any engine: a float32 for a numeric parameter widens exactly
		{"float32 for float8", float32(0.1), "float8", false, r},
		{"float32 for numeric", float32(0.1), "numeric", false, r},
		{"float32 for real", float32(0.1), "float4", false, r},
		{"named float32 for float8", faSmall(0.1), "float8", false, r},
		{"Null[float32] for numeric", sql.Null[float32]{V: 0.1, Valid: true}, "numeric", false, r},
		{"float32 for jsonb", float32(0.1), "jsonb", false, nil},
		{"float32 for json", float32(0.1), "json", true, nil},
		{"float32 for text", float32(0.1), "text", false, nil},
		{"float32 for int8", float32(2), "int8", true, nil},
		{"float32 for an unknown type", float32(0.1), "", false, nil},
		// arrays, element by element
		{"[]float64 for real[]", []float64{0.1, 0.25}, "float4[]", true, []float64{r, w}},
		{"[]float32 for real[]", []float32{0.1}, "float4[]", true, []float64{r}},
		{"[]int64 for real[]", []int64{16777217}, "float4[]", true, []float64{16777216}},
		{"named slice for real[]", faFloats{0.1}, "float4[]", true, []float64{r}},
		{"pointer to an array for real[]", &faNumbers{0.1, 0.25}, "float4[]", true, []float64{r, w}},
		{"[]float32 for float8[]", []float32{0.1, 0.25}, "float8[]", false, []float64{r, w}},
		{"[2]float32 for numeric[]", faNumbers{0.1, 0.25}, "numeric[]", false, []float64{r, w}},
		{"[]float64 exact in float32", []float64{0.25, math.NaN()}, "float4[]", true, nil},
		{"[]float64 for float8[]", []float64{0.1}, "float8[]", true, nil},
		{"[]float64 for real[] on PostgreSQL", []float64{0.1, 1e300}, "float4[]", false, []float64{r, math.Inf(1)}},
		{"[]int64 for real[] on PostgreSQL", []int64{16777217}, "float4[]", false, nil},
		{"empty", []float32{}, "float8[]", false, nil},
		{"nil slice", []float64(nil), "float4[]", true, nil},
		{"nil pointer to a slice", (*[]float64)(nil), "float4[]", true, nil},
		{"[]uint64 pgx refuses", []uint64{math.MaxUint64}, "float4[]", true, nil},
		{"bytes", []byte{1}, "float4[]", true, nil},
		{"strings", []string{"0.1"}, "float4[]", true, nil},
		{"[]float32 for jsonb[]", []float32{0.1}, "jsonb[]", false, nil},
		{"pointers as deep as followed", faDeep(0.1, maxValuerDepth-1), "float4", true, r},
		{"pointers too deep", faDeep(0.1, maxValuerDepth), "float4", true, nil},
		{"pointers to a slice as deep as followed", faDeep([]float64{0.1}, maxValuerDepth-1), "float4[]", true, []float64{r}},
		{"pointers to a slice too deep", faDeep([]float64{0.1}, maxValuerDepth), "float4[]", true, nil},
		{"a scalar for an array", 0.1, "float4[]", true, nil},
		{"an array for a scalar", []float64{0.1}, "float4", true, nil},
	} {
		got, ok := sequentialArg(tc.arg, tc.typ, tc.binary)
		if ok != (tc.want != nil) {
			t.Errorf("%s: changed = %v (%#v)", tc.name, ok, got)
			continue
		}
		if ok && !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: %#v, want %#v", tc.name, got, tc.want)
		}
	}
	p := f64(0.1)
	if _, _ = sequentialArg(p, "float4", true); *p != 0.1 {
		t.Error("the caller's pointer was written through")
	}
	s := []float64{0.1}
	if _, _ = sequentialArg(s, "float4[]", true); s[0] != 0.1 {
		t.Error("the caller's slice was written")
	}
}

// For every float64 and every int64 bound to a real parameter on CockroachDB: what is sent is the float32
// pgx binds, it is stable, and it is sent instead exactly when it differs; hasTypedArg asks for the types
// of every argument that changes.
func TestPropertySequentialArgRoundsAsPgx(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(1, 2))
	for range 20000 {
		f := math.Float64frombits(rng.Uint64())
		if rng.IntN(2) == 0 { // as often near float32's range
			f = math.Ldexp(rng.Float64(), rng.IntN(300)-150)
		}
		want := float64(float32(f))
		for _, binary := range []bool{true, false} {
			got, ok := sequentialArg(f, "float4", binary)
			if changes := !math.IsNaN(f) && want != f; ok != changes || (ok && got != want) {
				t.Fatalf("%v (binary %v) -> %v, %v; want %v", f, binary, got, ok, want)
			}
			if ok {
				if again, ok := sequentialArg(got, "float4", binary); ok {
					t.Fatalf("%v is not stable: %v", got, again)
				}
			}
			// asked for where the text means another number: CockroachDB, or beyond float32's range
			op := PipelineOp{Args: []any{f}}
			asks := op.hasTypedArg(binary)
			if mustAsk := ok && (binary || want == 0 || math.IsInf(want, 0)); asks != mustAsk {
				t.Fatalf("%v (binary %v): asks for its types %v, want %v", f, binary, asks, mustAsk)
			}
		}

		n := int64(rng.Uint64()) >> rng.IntN(64)
		got, ok := sequentialArg(n, "float4", true)
		if !ok || got != float64(float32(n)) {
			t.Fatalf("%d -> %v, %v", n, got, ok)
		}
		if op := (PipelineOp{Args: []any{n}}); float64(float32(n)) != float64(n) && !op.hasTypedArg(true) {
			t.Fatalf("%d is not a float32, but its types are not asked for", n)
		}
	}
}

func TestHasTypedArg(t *testing.T) {
	t.Parallel()
	f64 := func(f float64) *float64 { return &f }
	for _, tc := range []struct {
		name     string
		arg      any
		pg, crdb bool // asks on PostgreSQL, on CockroachDB
	}{
		{"float32", float32(0.5), true, true},
		{"named float32", faSmall(0.5), true, true},
		{"pointer to float32", func() *float32 { f := float32(0.5); return &f }(), true, true},
		{"Null[float32]", sql.Null[float32]{V: 0.5, Valid: true}, true, true},
		{"[]float32", []float32{0.5}, true, true},
		{"empty []float32", []float32{}, false, false},
		{"float64 not a float32", 0.1, false, true},
		{"float64 a float32", 0.5, false, false},
		{"float64 NaN", math.NaN(), false, false},
		{"float64 infinity", math.Inf(-1), false, false},
		{"float64 zero", math.Copysign(0, -1), false, false},
		{"float64 beyond float32", 1e300, true, true},
		{"negative float64 beyond float32", -1e300, true, true},
		{"float64 below float32", 1e-50, true, true},
		{"float64 a float32 subnormal", 1e-45, false, true},
		{"named float64 beyond float32", faPrice(1e300), true, true},
		{"[]float64 beyond float32", []float64{0.5, 1e300}, true, true},
		{"named []float64 beyond float32", faFloats{0.5, 1e300}, true, true},
		{"pointer to a float64 not a float32", f64(0.1), false, true},
		{"pointer to a float64 a float32", f64(0.5), false, false},
		{"NullFloat64", sql.NullFloat64{Float64: 0.1, Valid: true}, false, true},
		{"NULL NullFloat64", sql.NullFloat64{Float64: 0.1}, false, false},
		{"Null[float64]", sql.Null[float64]{V: 0.1, Valid: true}, false, true},
		{"named float64", faPrice(0.1), false, true},
		{"int64 beyond float32", int64(1<<24 + 1), false, true},
		{"int64 at the edge", int64(1 << 24), false, false},
		{"negative int64 beyond float32", int64(-1<<24 - 1), false, true},
		{"negative int64 at the edge", int64(-1 << 24), false, false},
		{"int beyond float32", 1<<24 + 1, false, true},
		{"int at the edge", -1 << 24, false, false},
		{"uint64 beyond float32", uint64(1<<24 + 1), false, true},
		{"uint64 at the edge", uint64(1 << 24), false, false},
		{"[]float64 not float32", []float64{0.5, 0.1}, false, true},
		{"[]float64 float32", []float64{0.5}, false, false},
		{"[]int64 beyond float32", []int64{1, 1<<24 + 1}, false, true},
		{"a Valuer of its own", faValuer(0.1), false, false},
		{"bytes", []byte{1}, false, false},
		{"a string", "0.1", false, false},
		{"nil", nil, false, false},
		{"a forwarded value", &argRef{}, false, false},
	} {
		op := PipelineOp{Args: []any{"x", tc.arg}}
		if got := op.hasTypedArg(false); got != tc.pg {
			t.Errorf("%s on PostgreSQL: %v", tc.name, got)
		}
		if got := op.hasTypedArg(true); got != tc.crdb {
			t.Errorf("%s on CockroachDB: %v", tc.name, got)
		}
	}
}

var (
	// a list slot, then a scalar after it
	faIn = &QueryDescriptor{Name: "FaIn", StmtID: 9401, StmtVerb: VerbSelect,
		Segments: []string{"SELECT 1 FROM t WHERE v IN (", ") AND id = ", ""}, Slots: []Slot{{Kind: SlotSlice}, {Kind: SlotScalar}}}
	faInPlain = "SELECT 1 FROM t WHERE v IN ($1) AND id = $2"
	// a composed query with a list slot, then a scalar after it
	faSub = &QueryDescriptor{Name: "FaSub", StmtID: 9402, StmtVerb: VerbSelect,
		Segments: []string{"SELECT 1 FROM t WHERE v IN (", ") AND id = ", ""}, Slots: []Slot{{Kind: SlotQuery}, {Kind: SlotScalar}}}
	faSubInner = &QueryDescriptor{Name: "FaSubInner", StmtVerb: VerbSelect,
		Segments: []string{"SELECT v FROM u WHERE v IN (", ")"}, Slots: []Slot{{Kind: SlotSlice}}}
	faSubPlain   = "SELECT 1 FROM t WHERE v IN (SELECT v FROM u WHERE v IN ($1)) AND id = $2"
	faTuplePlain = "INSERT INTO t (id, name) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET name = $3"
)

func faList(desc *QueryDescriptor, n int, last any) PipelineOp {
	op := PipelineOp{Desc: desc, Input: RenderInput{SliceLens: []int{n}}, Decorators: OpDecorators{AssertRows: -1}}
	if desc == faSub {
		op.Input = RenderInput{Subs: []Query{{desc: faSubInner, in: RenderInput{SliceLens: []int{n}}}}}
	}
	for range n {
		op.Args = append(op.Args, 0.1)
	}
	op.Args = append(op.Args, last)
	return op
}

func faTuple(n int, gated bool) PipelineOp {
	op := ptRows(n, gated)
	for i := range op.Args {
		op.Args[i] = 0.1
	}
	op.Args[0] = int64(1<<40 + 1) // the id
	return op
}

// Every row count of a tuple slot and every length of a list slot shares the plain statement's description:
// one describe for all of them, in one call, and each argument is bound for the type of the parameter it is
// the row or element of, not of its position in the plain statement.
func TestBindAsSequentialDescribesEachShapeOnce(t *testing.T) {
	t.Parallel()
	r := float64(float32(0.1))
	d := &typesDescriber{float4Binary: true, types: map[string][]string{
		faInPlain:    {"float4", "int8"},
		faSubPlain:   {"float4", "int8"},
		faTuplePlain: {"int8", "float4", "float4"},
	}}
	cache := NewStmtCache()
	for n := 1; n <= 4; n++ {
		ops, err := ptRender(t, d, cache, faList(faIn, n, int64(1<<40+1)), faList(faSub, n, int64(1<<40+1)), faTuple(n, false), faTuple(n, true))
		if err != nil {
			t.Fatal(err)
		}
		for i := range 2 {
			if got := ops[i].Args; len(got) != n+1 || slices.ContainsFunc(got[:n], func(a any) bool { return a != r }) || got[n] != int64(1<<40+1) {
				t.Errorf("%d elements, op %d: args %v", n, i, got)
			}
		}
		for i := 2; i < 4; i++ {
			got := ops[i].Args
			if got[0] != int64(1<<40+1) || got[len(got)-1] != r {
				t.Errorf("%d rows, op %d: args %v", n, i, got)
			}
			for row := range n {
				if got[2*row+1] != r || (row > 0 && got[2*row] != 0.1) {
					t.Errorf("%d rows, op %d, row %d: args %v", n, i, row, got)
				}
			}
		}
	}
	if len(d.calls) != 1 || !slices.Equal(d.calls[0], []string{faInPlain, faSubPlain, faTuplePlain}) || cache.Stats().WireDescribes != 1 {
		t.Errorf("describes %q (%d counted), want the three plain statements once", d.calls, cache.Stats().WireDescribes)
	}
}

// The arguments of a list slot and of the keyset seek after it (mixed directions: each seek argument is
// written more than once) bind the plain statement's parameters they are the element or the copy of.
func TestArgParamTypes(t *testing.T) {
	t.Parallel()
	desc := &QueryDescriptor{StmtID: 9403, StmtVerb: VerbSelect,
		Segments:  []string{"SELECT 1 FROM t WHERE v IN (", ") AND ", " ORDER BY ", ""},
		Slots:     []Slot{{Kind: SlotSlice}, {Kind: SlotSeek}, {Kind: SlotOrder}},
		OrderCols: []string{"a", "b"}}
	in := RenderInput{OrderSpec: PackOrder(2, Asc(0), Desc(1)), HasSeek: true}
	plainOp := PipelineOp{Desc: desc, Input: in, Args: []any{0.1, int64(1), "x"}}
	plainOp.Input.SliceLens = []int{1}
	if got := plainOp.plainSQL(); strings.Count(got, "$3") == 0 || strings.Contains(got, "$4") {
		t.Fatalf("the plain statement has other parameters than one element and two seek values: %s", got)
	}
	types := []string{"float4", "int8", "text"}
	for n, want := range map[int][]string{
		0: {"int8", "text"},
		1: types,
		3: {"float4", "float4", "float4", "int8", "text"},
	} {
		op := PipelineOp{Desc: desc, Input: in}
		op.Input.SliceLens = []int{n}
		for range n {
			op.Args = append(op.Args, 0.1)
		}
		op.Args = append(op.Args, int64(1), "x")
		plain := types
		if n == 0 {
			plain = types[1:]
		}
		if got := op.argParamTypes(plain); !slices.Equal(got, want) {
			t.Errorf("%d elements: %q, want %q", n, got, want)
		}
	}
}

// Without a cache every flush describes, once, however many shapes it has.
func TestBindAsSequentialOneDescribePerFlush(t *testing.T) {
	t.Parallel()
	d := &typesDescriber{float4Binary: true, types: map[string][]string{faTuplePlain: {"int8", "float4", "float4"}}}
	if _, err := ptRender(t, d, nil, faTuple(2, true), faTuple(3, false)); err != nil {
		t.Fatal(err)
	}
	if len(d.calls) != 1 || !slices.Equal(d.calls[0], []string{faTuplePlain}) {
		t.Errorf("describes %q, want the plain statement once", d.calls)
	}
}

// What is rewritten is a copy, which dropCondArgs restores (a batch declined later runs as queued); the
// render's own rewrite (forwarded values removed) keeps the queued arguments as the ones to restore.
func TestBindAsSequentialRewritesACopy(t *testing.T) {
	t.Parallel()
	p := fwdPipeline(EngineCockroachDB)
	producer := fwdRow(p, fwdGetOrder, "x")
	fwdExec(p, fwdUpdate, 0.1, bound(p, producer.Arg()), int64(7))
	ops := fwdOps(p)
	queued := ops[1].Args
	d := &typesDescriber{float4Binary: true, types: map[string][]string{
		"SELECT id FROM orders WHERE customer = $1":      {"text"},
		"UPDATE orders SET a = $1, b = $2 WHERE id = $3": {"float4", "float8", "int8"},
	}}
	if err := renderPipelineBatch(context.Background(), d, DialectDollar, NewStmtCache(), nil, ops); err != nil {
		t.Fatal(err)
	}
	if got := ops[1].Args; len(got) != 2 || got[0] != float64(float32(0.1)) || got[1] != int64(7) {
		t.Errorf("args %v", got)
	}
	if queued[0] != 0.1 {
		t.Errorf("the queued arguments were written: %v", queued)
	}
	dropCondArgs(ops)
	if len(ops[1].Args) != 3 || ops[1].Args[0] != 0.1 {
		t.Errorf("dropCondArgs restored %v", ops[1].Args)
	}
}

// A forwarded value bound to a real parameter on CockroachDB cannot be rounded (it arrives as text, and no
// cast rounds): the pipeline runs sequentially. Elsewhere, and for other types, it is cast as always.
func TestBindAsSequentialForwardedToReal(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		typ     string
		binary  bool
		decline bool
	}{
		{"float4", true, true},
		{"float8", true, false},
		{"float4", false, false},
	} {
		p := fwdPipeline(EngineCockroachDB)
		producer := fwdRow(p, fwdGetOrder, "x")
		fwdExec(p, fwdUpdate, bound(p, producer.Arg()), 0.5, int64(7))
		d := &typesDescriber{float4Binary: tc.binary, types: map[string][]string{
			"UPDATE orders SET a = $1, b = $2 WHERE id = $3": {tc.typ, "float8", "int8"},
		}}
		err := renderPipelineBatch(context.Background(), d, DialectDollar, NewStmtCache(), nil, fwdOps(p))
		var na *notApplicableError
		if declined := errors.As(err, &na) && na.reason == FallbackServer; declined != tc.decline || (!tc.decline && err != nil) {
			t.Errorf("%s, binary %v: %v", tc.typ, tc.binary, err)
		}
	}
}

// Only what needs the types asks for them: a float64 on PostgreSQL does not, a float32 does (and is
// widened for a numeric parameter only).
func TestBindAsSequentialOnPostgreSQL(t *testing.T) {
	t.Parallel()
	d := &typesDescriber{types: map[string][]string{"UPDATE orders SET a = $1, b = $2 WHERE id = $3": {"float8", "jsonb", "int8"}}}
	p := fwdPipeline(EnginePostgres)
	fwdPlain(p, fwdUpdate, 0.1, 0.1, int64(1<<40+1))
	if err := renderPipelineBatch(context.Background(), d, DialectDollar, NewStmtCache(), nil, fwdOps(p)); err != nil || len(d.calls) != 0 {
		t.Fatalf("float64: %v after %d describes", err, len(d.calls))
	}
	p = fwdPipeline(EnginePostgres)
	fwdPlain(p, fwdUpdate, float32(0.1), float32(0.1), int64(7))
	ops := fwdOps(p)
	if err := renderPipelineBatch(context.Background(), d, DialectDollar, NewStmtCache(), nil, ops); err != nil || len(d.calls) != 1 {
		t.Fatalf("float32: %v after %d describes", err, len(d.calls))
	}
	if got := ops[0].Args; got[0] != float64(float32(0.1)) || got[1] != float32(0.1) || got[2] != int64(7) {
		t.Errorf("args %#v", got)
	}
}
