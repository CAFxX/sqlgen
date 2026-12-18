package genrt

import (
	"context"
	"database/sql"
	"errors"
	"testing"
)

// paramLimitDesc is a statement the generated code does not bound: its arguments are whatever the call
// passes. It has the place of condition columns, so conditions can add theirs.
var paramLimitDesc = &QueryDescriptor{
	Name: "Two", Package: "pkg", StmtVerb: VerbSelect, NotChunked: "it binds more than one collection",
	Segments: []string{"SELECT id ", "FROM t"}, Slots: []Slot{{Kind: SlotColPreds}},
}

// wantParamLimitError fails t unless err is the *CollectionTooLargeError of paramLimitDesc binding items
// parameters past limit.
func wantParamLimitError(t *testing.T, what string, err error, items, limit int, pipeline bool) {
	t.Helper()
	var tl *CollectionTooLargeError
	if !errors.As(err, &tl) || !errors.Is(err, ErrCollectionTooLarge) {
		t.Fatalf("%s: err = %v, want a *CollectionTooLargeError", what, err)
	}
	want := CollectionTooLargeError{Statement: "Two", Package: "pkg", Items: items, Limit: limit, Params: true,
		Reason: paramLimitDesc.NotChunked, Pipeline: pipeline}
	if *tl != want {
		t.Fatalf("%s: err = %+v, want %+v", what, *tl, want)
	}
}

// nothingSent fails t when the mock driver saw anything: a prepare, a statement, a transaction or a batch.
func nothingSent(t *testing.T, what string, cfg *mockDriverConfig) {
	t.Helper()
	n := cfg.prepareCalls.Load() + cfg.execCalls.Load() + cfg.queryCalls.Load() + cfg.beginCalls.Load() +
		cfg.wireCalls.Load() + cfg.wireTxCalls.Load()
	if n != 0 {
		t.Fatalf("%s: %d calls reached the driver, want none", what, n)
	}
}

// A statement's own method whose arguments pass the wire's parameter limit fails with a
// *CollectionTooLargeError before anything is sent, whatever the statement; at the limit it runs.
func TestParamLimitSequentialRefusedBeforeSending(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, dialect := range []Dialect{DialectDollar, DialectQuestion} {
		limit := wireParamLimit(dialect)
		vk, desc, in := MakeVariantKey(1, 0, 0, 0), paramLimitDesc, &RenderInput{}
		calls := map[string]func(c *StmtCache, db *sql.DB, args []any) error{
			"Query": func(c *StmtCache, db *sql.DB, args []any) error {
				rows, call, err := c.Query(ctx, db, nil, false, vk, 1, 0, 0, nil, dialect, desc, in, args...)
				if err == nil {
					ReleaseRows(nil, EnginePostgres, &rows, &call, nil)
				}
				return err
			},
			"QueryRow": func(c *StmtCache, db *sql.DB, args []any) error {
				row, call, err := c.QueryRow(ctx, db, nil, false, vk, 1, 0, 0, nil, dialect, desc, in, args...)
				if err == nil {
					var id int64
					err = call.EndRow(ctx, nil, EnginePostgres, row, row.Scan(&id))
					if errors.Is(err, sql.ErrNoRows) {
						err = nil
					}
				}
				return err
			},
			"Exec": func(c *StmtCache, db *sql.DB, args []any) error {
				_, err := c.Exec(ctx, db, nil, false, vk, 1, 0, 0, nil, dialect, desc, in, args...)
				return err
			},
		}
		for name, call := range calls {
			cfg := &mockDriverConfig{}
			db := newMockDB(t, cfg)
			c := NewStmtCache()
			t.Cleanup(func() { _ = c.Close() })
			wantParamLimitError(t, name, call(c, db, make([]any, limit+1)), limit+1, limit, false)
			nothingSent(t, name, cfg)
			if err := call(c, db, make([]any, limit)); err != nil {
				t.Fatalf("%s at the limit: %v", name, err)
			}
		}
	}
}

// A pipeline operation whose arguments, its conditions' included, pass the wire's parameter limit fails
// the pipeline before anything is sent, on every path: a wire connection, the sequential one, a
// transaction, inside a Try block or an If arm.
func TestParamLimitPipelineRefusedBeforeSending(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	limit := wireParamLimit(DialectDollar)
	scan := func(r RowScanner, v *int64) error { return r.Scan(v) }
	queue := func(p *Pipeline, n int) *RowFuture[int64] {
		args := make([]any, n)
		return QueueRow(p, 1, paramLimitDesc, RenderInput{}, MakeVariantKey(1, 0, 0, 0), nil, &args, nil, scan)
	}
	noop := func(*Pipeline) {}
	builds := map[string]struct {
		build   func(p *Pipeline)
		refused bool // with limit+1 parameters; else the pipeline runs
	}{
		"past the limit":          {func(p *Pipeline) { queue(p, limit+1) }, true},
		"after another operation": {func(p *Pipeline) { queue(p, 1); queue(p, limit+1) }, true},
		"in a Try block":          {func(p *Pipeline) { try(p, func(p *Pipeline) { queue(p, limit+1) }) }, true},
		"in an If arm": {func(p *Pipeline) {
			p.If(queue(p, 1).Found(), func(p *Pipeline) { queue(p, limit+1) })
		}, true},
		"a condition passes the limit": {func(p *Pipeline) { p.If(queue(p, limit).WhereCol("id > ?", 1), noop) }, true},
		"conditions add up past it": {func(p *Pipeline) {
			f := queue(p, limit-1)
			p.If(f.WhereCol("id > ?", 1).And(f.WhereCol("id < ?", 2)), noop)
		}, true},
		"at the limit": {func(p *Pipeline) { queue(p, limit) }, false},
		"at the limit with a condition": {func(p *Pipeline) {
			p.If(queue(p, limit-1).WhereCol("id > ?", 1), noop)
		}, false},
	}
	paths := map[string]func(cfg *mockDriverConfig, build func(p *Pipeline)) error{
		"wire": func(cfg *mockDriverConfig, build func(p *Pipeline)) error {
			cfg.enableWire = true
			db, cache := newWireTxDB(t, cfg)
			p := NewPipeline(ctx, db, cache, nil, false, EnginePostgres)
			build(p)
			return p.Flush()
		},
		"sequential": func(cfg *mockDriverConfig, build func(p *Pipeline)) error {
			db, cache := newWireTxDB(t, cfg)
			p := NewPipeline(ctx, db, cache, nil, false, EnginePostgres)
			build(p)
			return p.Flush()
		},
		"PipelineTx on a wire": func(cfg *mockDriverConfig, build func(p *Pipeline)) error {
			cfg.enableWire, cfg.enableWireTx = true, true
			db, cache := newWireTxDB(t, cfg)
			return pipelineTx(ctx, db, cache, nil, nil, func(p *Pipeline) error { build(p); return nil })
		},
		"PipelineTx sequential": func(cfg *mockDriverConfig, build func(p *Pipeline)) error {
			db, cache := newWireTxDB(t, cfg)
			return pipelineTx(ctx, db, cache, nil, nil, func(p *Pipeline) error { build(p); return nil })
		},
	}
	for path, run := range paths {
		for name, b := range builds {
			cfg := &mockDriverConfig{}
			err := run(cfg, b.build)
			what := path + ", " + name
			if !b.refused {
				if err != nil {
					t.Fatalf("%s: %v", what, err)
				}
				continue
			}
			wantParamLimitError(t, what, err, limit+1, limit, true)
			nothingSent(t, what, cfg)
		}
	}
}

// In a transaction a refused call sends nothing and leaves the transaction as it was: the next statement runs
// in it, and it commits.
func TestParamLimitInTransactionLeavesItUsable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cfg := &mockDriverConfig{}
	db := newMockDB(t, cfg)
	c := NewStmtCache()
	t.Cleanup(func() { _ = c.Close() })
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	tc := NewTxStmtCache(tx)
	limit := wireParamLimit(DialectDollar)
	exec := func(n int) error {
		_, err := c.Exec(ctx, db, tc, false, MakeVariantKey(1, 0, 0, 0), 1, 0, 0, nil, DialectDollar, paramLimitDesc,
			&RenderInput{}, make([]any, n)...)
		return err
	}
	wantParamLimitError(t, "Exec in a transaction", exec(limit+1), limit+1, limit, false)
	if n := cfg.execCalls.Load() + cfg.prepareCalls.Load(); n != 0 {
		t.Fatalf("%d calls reached the driver, want none", n)
	}
	if err := tc.refusal(); err != nil {
		t.Fatalf("the transaction refuses statements after a refused call: %v", err)
	}
	if err := exec(1); err != nil {
		t.Fatal(err)
	}
	if err := tc.Close(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil || cfg.commitCalls.Load() != 1 {
		t.Fatalf("commit: %v, %d commits", err, cfg.commitCalls.Load())
	}
}
