package rt

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

// typesDescriber answers DescribeParams from a table of statement text to parameter types.
type typesDescriber struct {
	types map[string][]string
	calls [][]string
	err   error
	short bool
}

func (d *typesDescriber) DescribeParams(_ context.Context, sqls []string) ([][]string, error) {
	d.calls = append(d.calls, slices.Clone(sqls))
	if d.err != nil {
		return nil, d.err
	}
	out := make([][]string, len(sqls))
	for i, s := range sqls {
		out[i] = d.types[s]
	}
	if d.short {
		out = out[1:]
	}
	return out, nil
}

func TestRoundedToFloat32(t *testing.T) {
	t.Parallel()
	f32 := float64(float32(0.1))
	ptr := func(f float64) *float64 { return &f }
	for _, tc := range []struct {
		name string
		arg  any
		want any // nil: left alone
	}{
		{"float64", 0.1, f32},
		{"pointer", ptr(0.1), ptr(f32)},
		{"NullFloat64", sql.NullFloat64{Float64: 0.1, Valid: true}, sql.NullFloat64{Float64: f32, Valid: true}},
		{"Null[float64]", sql.Null[float64]{V: 0.1, Valid: true}, sql.Null[float64]{V: f32, Valid: true}},
		{"already a float32", f32, nil},
		{"exact in float32", 0.5, nil},
		{"nil pointer", (*float64)(nil), nil},
		{"NULL NullFloat64", sql.NullFloat64{Float64: 0.1}, nil},
		{"NULL Null[float64]", sql.Null[float64]{V: 0.1}, nil},
		{"NaN", math.NaN(), nil},
		{"infinity", math.Inf(1), nil},
		{"beyond float32", 1e300, nil},
		{"float32 arguments are widened by the driver", float32(0.1), nil},
		{"an integer", int64(1), nil},
		{"a string", "0.1", nil},
		{"nil", nil, nil},
	} {
		got, ok := roundedToFloat32(tc.arg)
		if ok != (tc.want != nil) {
			t.Errorf("%s: changed = %v", tc.name, ok)
			continue
		}
		if !ok {
			continue
		}
		if g, w := deref(got), deref(tc.want); g != w {
			t.Errorf("%s: %v, want %v", tc.name, g, w)
		}
	}
	if p := ptr(0.1); func() bool { roundedToFloat32(p); return *p != 0.1 }() {
		t.Error("the caller's pointer was written through")
	}
}

func deref(a any) any {
	if p, ok := a.(*float64); ok {
		return *p
	}
	return a
}

// For every float64: what comes back is the float32 value, is stable, and differs from the argument.
func TestPropertyRoundedToFloat32(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(1, 2))
	for range 20000 {
		f := math.Float64frombits(rng.Uint64())
		got, ok := roundedToFloat32(f)
		if math.IsNaN(f) || math.IsInf(f, 0) || math.IsInf(float64(float32(f)), 0) || float64(float32(f)) == f {
			if ok {
				t.Fatalf("%v was changed to %v", f, got)
			}
			continue
		}
		if !ok || got.(float64) != float64(float32(f)) {
			t.Fatalf("%v -> %v, %v", f, got, ok)
		}
		if again, ok := roundedToFloat32(got); ok {
			t.Fatalf("%v is not stable: %v", got, again)
		}
	}
}

func TestRoundFloat4Args(t *testing.T) {
	t.Parallel()
	const upd = "UPDATE t SET a = $1, b = $2, c = $3 WHERE id = $4"
	f32 := float64(float32(0.1))
	describer := func() *typesDescriber {
		return &typesDescriber{types: map[string][]string{upd: {"float4", "float8", "float4", "int8"}, "SELECT $1": {"float4"}}}
	}

	t.Run("rounds the arguments of float4 placeholders, in a copy", func(t *testing.T) {
		t.Parallel()
		d, cache := describer(), NewStmtCache()
		queued := []any{0.1, 0.1, 0.5, int64(7)}
		ops := []PipelineOp{{SQL: upd, Args: queued}, {SQL: upd, Args: []any{0.1, 0.1, 0.1, int64(8)}}, {SQL: "SELECT 1"}}
		if err := roundFloat4Args(context.Background(), d, cache, ops); err != nil {
			t.Fatal(err)
		}
		if got := ops[0].Args; got[0] != f32 || got[1] != 0.1 || got[2] != 0.5 || got[3] != int64(7) {
			t.Errorf("args = %v", got)
		}
		if got := ops[1].Args; got[0] != f32 || got[1] != 0.1 || got[2] != f32 {
			t.Errorf("args = %v", got)
		}
		if queued[0] != 0.1 {
			t.Errorf("the queued arguments were changed: %v", queued)
		}
		if len(d.calls) != 1 || len(d.calls[0]) != 1 || cache.Stats().WireDescribes != 1 {
			t.Errorf("describes: %v (%d counted), want one statement in one call", d.calls, cache.Stats().WireDescribes)
		}
		dropCondArgs(ops)
		if ops[0].Args[0] != 0.1 || ops[1].Args[2] != 0.1 {
			t.Errorf("dropCondArgs did not restore the queued arguments: %v %v", ops[0].Args, ops[1].Args)
		}

		// the description is cached: the next batch asks nothing
		again := []PipelineOp{{SQL: upd, Args: []any{0.1, 0.1, 0.1, int64(9)}}}
		if err := roundFloat4Args(context.Background(), d, cache, again); err != nil || again[0].Args[0] != f32 || len(d.calls) != 1 {
			t.Errorf("second batch: %v, %v, %d describes", err, again[0].Args, len(d.calls))
		}
	})

	t.Run("nothing to round, nothing asked", func(t *testing.T) {
		t.Parallel()
		d := describer()
		ops := []PipelineOp{
			{SQL: upd, Args: []any{float32(0.1), "x", int64(1), nil}},
			{SQL: upd, Args: []any{0.1, 0.1, 0.1, int64(8)}, NoOp: true},
			{SQL: "", Args: []any{0.1}},
		}
		if err := roundFloat4Args(context.Background(), d, NewStmtCache(), ops); err != nil || len(d.calls) != 0 {
			t.Errorf("err %v after %d describes", err, len(d.calls))
		}
		if ops[0].argsRewritten || ops[1].argsRewritten {
			t.Error("arguments were rewritten")
		}
	})

	t.Run("arguments beyond the described parameters and other types stay", func(t *testing.T) {
		t.Parallel()
		d := &typesDescriber{types: map[string][]string{"SELECT $1": {"float8"}}}
		ops := []PipelineOp{{SQL: "SELECT $1", Args: []any{0.1, 0.1}}}
		if err := roundFloat4Args(context.Background(), d, NewStmtCache(), ops); err != nil || ops[0].Args[0] != 0.1 || ops[0].Args[1] != 0.1 || ops[0].argsRewritten {
			t.Errorf("%v %v rewritten=%v", err, ops[0].Args, ops[0].argsRewritten)
		}
	})

	t.Run("arguments the render already made private are rounded where they are", func(t *testing.T) {
		t.Parallel()
		orig, spliced := []any{0.1}, []any{0.1}
		ops := []PipelineOp{{SQL: "SELECT $1", Args: spliced, origArgs: orig, argsRewritten: true}}
		if err := roundFloat4Args(context.Background(), describer(), NewStmtCache(), ops); err != nil {
			t.Fatal(err)
		}
		if spliced[0] != f32 || orig[0] != 0.1 || &ops[0].origArgs[0] != &orig[0] {
			t.Errorf("spliced %v, orig %v", spliced, orig)
		}
	})

	t.Run("a description that cannot be had declines the batch", func(t *testing.T) {
		t.Parallel()
		boom := errors.New("boom")
		for name, d := range map[string]paramDescriber{
			"error":        &typesDescriber{err: boom},
			"short answer": &typesDescriber{short: true},
			"no describer": nil,
		} {
			ops := []PipelineOp{{SQL: "SELECT $1", Args: []any{0.1}}, {SQL: upd, Args: []any{0.1, 0.1, 0.1, int64(8)}}}
			err := roundFloat4Args(context.Background(), d, NewStmtCache(), ops)
			if !errors.Is(err, ErrWireNotApplicable) {
				t.Errorf("%s: %v", name, err)
			}
			if name == "error" && !errors.Is(err, boom) {
				t.Errorf("%s: the cause is lost: %v", name, err)
			}
		}
	})
}

// A batch that cannot be rendered is declined before any float argument is looked at.
func TestRenderWireBatchDeclinesBeforeDescribing(t *testing.T) {
	t.Parallel()
	desc := &QueryDescriptor{Name: "FloatSetFwd", StmtID: 9302, StmtVerb: VerbUpdate, Segments: []string{"UPDATE t SET a = ", ", b = ", ""}, Slots: []Slot{{Kind: SlotScalar}, {Kind: SlotScalar}}}
	p := fwdPipeline(EngineCockroachDB)
	producer := fwdRow(p, fwdGetOrder, "x")
	fwdExec(p, desc, bound(p, producer.Arg()), 0.1)
	d := &typesDescriber{}
	err := renderWireBatch(context.Background(), d, EngineCockroachDB, DialectQuestion, NewStmtCache(), nil, fwdOps(p))
	if !errors.Is(err, ErrWireNotApplicable) || len(d.calls) != 0 {
		t.Errorf("err = %v after %d describes", err, len(d.calls))
	}
}

// Only CockroachDB batches are described for their float64 arguments.
func TestRenderWireBatchRoundsOnlyOnCockroachDB(t *testing.T) {
	t.Parallel()
	desc := &QueryDescriptor{Name: "FloatSet", StmtID: 9301, StmtVerb: VerbUpdate, Segments: []string{"UPDATE t SET a = ", ""}, Slots: []Slot{{Kind: SlotScalar}}}
	for _, tc := range []struct {
		engine  Engine
		want    any
		describ int
	}{
		{EngineCockroachDB, float64(float32(0.1)), 1},
		{EnginePostgres, 0.1, 0},
	} {
		p := fwdPipeline(tc.engine)
		fwdPlain(p, desc, 0.1)
		ops := fwdOps(p)
		d := &typesDescriber{types: map[string][]string{"UPDATE t SET a = $1": {"float4"}}}
		if err := renderWireBatch(context.Background(), d, tc.engine, DialectDollar, NewStmtCache(), nil, ops); err != nil {
			t.Fatal(err)
		}
		if ops[0].Args[0] != tc.want || len(d.calls) != tc.describ {
			t.Errorf("%v: arg %v after %d describes, want %v after %d", tc.engine, ops[0].Args[0], len(d.calls), tc.want, tc.describ)
		}
	}
}
