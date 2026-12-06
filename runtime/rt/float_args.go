package rt

import (
	"context"
	"database/sql"
	"fmt"
	"math"
)

// CockroachDB keeps a REAL (float4) as a float64 and rounds a value to float32 precision only where it arrives
// in the binary format as a float4: a value that arrives as text, or as a float8, is stored, and compared,
// exactly as written (PostgreSQL rounds on every path). The sequential path describes the statement and pgx
// encodes a float64 for a placeholder the server types float4 as a float4 (rounded); the single-round-trip
// path sends the argument as text, so on CockroachDB a REAL column compared with, or set to, the float64 0.1
// holds / matches 0.1 on one path and 0.10000000149011612 on the other: the row is not found from the other
// path, and the two paths store different values.
//
// roundFloat4Args gives a float64 argument the value the sequential path sends: rounded to float32 where the
// server types its placeholder float4. The types come from describing the statement as rendered (one extra
// round trip the first time a statement is seen with a float64 argument, cached by its text like the
// descriptions of forwarded values), so only batches with such arguments pay for it.
//
// A float32 argument needs no types: pgxwire sends it widened (exactly), which every placeholder reads as
// the sequential path does.

// roundedToFloat32 returns arg with the float64 it holds rounded to float32 precision, and whether that is a
// different argument. Only values the sequential path would encode as a float64 qualify; a NaN, an infinity
// and a value float32 cannot hold are left alone.
func roundedToFloat32(arg any) (any, bool) {
	round := func(f float64) (float64, bool) {
		r := float64(float32(f))
		return r, r != f && !math.IsInf(r, 0) && !math.IsNaN(f)
	}
	switch a := arg.(type) {
	case float64:
		r, ok := round(a)
		return r, ok
	case *float64:
		if a == nil {
			return nil, false
		}
		r, ok := round(*a)
		return &r, ok
	case sql.NullFloat64:
		r, ok := round(a.Float64)
		return sql.NullFloat64{Float64: r, Valid: a.Valid}, ok && a.Valid
	case sql.Null[float64]:
		r, ok := round(a.V)
		return sql.Null[float64]{V: r, Valid: a.Valid}, ok && a.Valid
	}
	return nil, false
}

// hasFloat64Arg reports whether any argument of op is one roundedToFloat32 handles.
func (op *PipelineOp) hasFloat64Arg() bool {
	for _, a := range op.Args {
		switch a.(type) {
		case float64, *float64, sql.NullFloat64, sql.Null[float64]:
			return true
		}
	}
	return false
}

// roundFloat4Args rewrites, in the operations of ops (rendered: SQL and Args are what is sent), the float64
// arguments of placeholders the server types float4 (see above). An error wraps ErrWireNotApplicable: the
// types could not be had, nothing was sent, and the pipeline runs on the sequential path.
func roundFloat4Args(ctx context.Context, d paramDescriber, cache *StmtCache, ops []PipelineOp) error {
	var (
		shapes []*paramShape // per op, nil: no float64 argument
		miss   []string
		seen   map[string]int // statement text -> index in miss
	)
	for i := range ops {
		op := &ops[i]
		if op.NoOp || op.SQL == "" || !op.hasFloat64Arg() {
			continue
		}
		if shapes == nil {
			shapes = make([]*paramShape, len(ops))
		}
		if s := cache.lookupParamTypes(op.SQL); s != nil {
			shapes[i] = s
			continue
		}
		if _, dup := seen[op.SQL]; !dup {
			if seen == nil {
				seen = make(map[string]int)
			}
			seen[op.SQL] = len(miss)
			miss = append(miss, op.SQL)
		}
	}
	if shapes == nil {
		return nil
	}
	if len(miss) > 0 {
		if d == nil {
			return NotApplicable(FallbackServer, "the connection cannot describe the parameter types of a pipeline statement")
		}
		epoch := cache.paramTypesEpoch()
		got, err := d.DescribeParams(ctx, miss)
		if err == nil && len(got) != len(miss) {
			err = fmt.Errorf("described %d statements, want %d", len(got), len(miss))
		}
		if err != nil {
			return NotApplicableCause(FallbackServer, err, "describing the parameter types of a pipeline statement")
		}
		if cache != nil {
			cache.wireDescribes.Add(1)
		}
		for i, sqlText := range miss {
			cache.storeParamTypes(epoch, sqlText, got[i])
		}
		for i := range ops {
			if shapes[i] == nil && !ops[i].NoOp && ops[i].SQL != "" && ops[i].hasFloat64Arg() {
				shapes[i] = &paramShape{plain: ops[i].SQL, types: got[seen[ops[i].SQL]]}
			}
		}
	}
	for i, s := range shapes {
		if s == nil {
			continue
		}
		op := &ops[i]
		own := false // op.Args is private to this batch (a copy of the queued ones)
		for k, a := range op.Args {
			if k >= len(s.types) || s.types[k] != "float4" {
				continue
			}
			r, ok := roundedToFloat32(a)
			if !ok {
				continue
			}
			if !own {
				if !op.argsRewritten {
					op.origArgs, op.argsRewritten = op.Args, true
					op.Args = append([]any(nil), op.Args...)
				}
				own = true
			}
			op.Args[k] = r
		}
		if own && op.described == nil {
			op.described = s
		}
	}
	return nil
}

// renderWireBatch renders the batch for a PostgreSQL-flavor pipeliner (renderPipelineBatch) and makes its
// arguments mean what they mean on the sequential path where the engine needs that (roundFloat4Args).
func renderWireBatch(ctx context.Context, d paramDescriber, engine Engine, dialect Dialect, cache *StmtCache, tr *tries, ops []PipelineOp) error {
	if err := renderPipelineBatch(ctx, d, dialect, cache, tr, ops); err != nil {
		return err
	}
	if engine != EngineCockroachDB {
		return nil
	}
	return roundFloat4Args(ctx, d, cache, ops)
}
