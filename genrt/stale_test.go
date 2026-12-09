package genrt

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// staleServer is a driver that keeps server-side plans the way pgx's stdlib driver does: a text prepared
// explicitly on a connection serves every later call of that text on it (prepared or not) until it is
// deallocated, and a text run unprepared leaves an implicit plan that is dropped when it fails. change()
// alters the schema: a plan made before it fails with the configured error.
type staleServer struct {
	version atomic.Int64
	mu      sync.Mutex
	err     staleErr // what a stale plan raises
	runs    []string // the text of every statement that executed
	raise   error    // raised once by the next statement, after it executed (a procedure that commits and fails)
	prepare func()   // called while a statement is being prepared
}

type staleErr struct {
	state, msg     string
	Where, Routine string // the server's context and the routine that raised, as drivers report them
}

// pgRoutine is the routine PostgreSQL rejects a stale statement in.
func pgRoutine(state string) string {
	switch state {
	case "0A000":
		return "RevalidateCachedQuery"
	case "26000":
		return "FetchPreparedStatement"
	}
	return ""
}

func (e staleErr) Error() string    { return e.msg + " (SQLSTATE " + e.state + ")" }
func (e staleErr) SQLState() string { return e.state }

const stalePlanMsg = "ERROR: cached plan must not change result type"

func (s *staleServer) change() { s.version.Add(1) }

func (s *staleServer) executed() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.runs)
}

func (s *staleServer) Connect(context.Context) (driver.Conn, error) {
	return &staleConn{s: s, explicit: map[string]*stalePlan{}, implicit: map[string]int64{}}, nil
}
func (s *staleServer) Driver() driver.Driver { return nil }

type stalePlan struct {
	version int64
	refs    int
}

type staleConn struct {
	s        *staleServer
	explicit map[string]*stalePlan
	implicit map[string]int64
}

func (c *staleConn) Close() error              { return nil }
func (c *staleConn) Begin() (driver.Tx, error) { return staleTx{}, nil }

func (c *staleConn) Prepare(q string) (driver.Stmt, error) {
	if f := c.s.prepare; f != nil {
		f()
	}
	p := c.explicit[q]
	if p == nil {
		p = &stalePlan{version: c.s.version.Load()}
		c.explicit[q] = p
	}
	p.refs++
	return &staleStmt{c: c, q: q}, nil
}

func (c *staleConn) run(q string) error {
	now := c.s.version.Load()
	planned := now
	if p := c.explicit[q]; p != nil {
		planned = p.version
	} else if v, ok := c.implicit[q]; ok {
		planned = v
	}
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	if planned != now {
		delete(c.implicit, q)
		return c.s.err
	}
	if c.explicit[q] == nil {
		c.implicit[q] = now
	}
	c.s.runs = append(c.s.runs, q)
	err := c.s.raise
	c.s.raise = nil
	return err
}

func (c *staleConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	if err := c.run(q); err != nil {
		return nil, err
	}
	return &staleRows{}, nil
}

func (c *staleConn) ExecContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	if err := c.run(q); err != nil {
		return nil, err
	}
	return driver.RowsAffected(1), nil
}

type staleTx struct{}

func (staleTx) Commit() error   { return nil }
func (staleTx) Rollback() error { return nil }

type staleStmt struct {
	c *staleConn
	q string
}

func (s *staleStmt) NumInput() int { return -1 }
func (s *staleStmt) Close() error {
	if p := s.c.explicit[s.q]; p != nil {
		if p.refs--; p.refs == 0 {
			delete(s.c.explicit, s.q)
		}
	}
	return nil
}
func (s *staleStmt) Exec([]driver.Value) (driver.Result, error) {
	return s.c.ExecContext(context.Background(), s.q, nil)
}
func (s *staleStmt) Query([]driver.Value) (driver.Rows, error) {
	return s.c.QueryContext(context.Background(), s.q, nil)
}

type staleRows struct{ done bool }

func (*staleRows) Columns() []string { return []string{"id"} }
func (*staleRows) Close() error      { return nil }
func (r *staleRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done, dest[0] = true, int64(1)
	return nil
}

type staleFixture struct {
	s     *staleServer
	db    *sql.DB
	cache *StmtCache
	desc  *QueryDescriptor
	key   VariantKey
	slot  atomic.Pointer[ManagedStmt]
}

func newStaleFixture(t *testing.T, state, msg string, conns int, opts ...CacheOption) *staleFixture {
	t.Helper()
	f := &staleFixture{s: &staleServer{err: staleErr{state: state, msg: msg, Routine: pgRoutine(state)}}, key: MakeVariantKey(901, 0, 0, 0, 1)}
	f.db = sql.OpenDB(f.s)
	f.db.SetMaxOpenConns(conns)
	f.db.SetMaxIdleConns(conns)
	f.cache = NewStmtCache(opts...)
	f.desc = &QueryDescriptor{StmtID: 901, StmtVerb: VerbSelect, engine: EnginePostgres, StaticSQL: "SELECT id FROM t",
		Segments: []string{"SELECT id FROM t"}}
	t.Cleanup(func() { _ = f.cache.Close(); _ = f.db.Close() })
	return f
}

// calls are the three ways generated code runs a statement.
var staleCalls = []struct {
	name string
	call func(f *staleFixture, tc *TxStmtCache, prepared bool) error
}{
	{"Query", func(f *staleFixture, tc *TxStmtCache, prepared bool) error {
		rows, ms, err := f.cache.Query(context.Background(), f.db, tc, prepared, f.key, 901, 0, 0, &f.slot, DialectDollar, f.desc, &RenderInput{})
		if err != nil {
			return err
		}
		defer closeRows(rows, ms.ms)
		for rows.Next() {
		}
		return rows.Err()
	}},
	{"QueryRow", func(f *staleFixture, tc *TxStmtCache, prepared bool) error {
		row, ms, err := f.cache.QueryRow(context.Background(), f.db, tc, prepared, f.key, 901, 0, 0, &f.slot, DialectDollar, f.desc, &RenderInput{})
		if err != nil {
			return err
		}
		defer func() { _ = ms.ms.Release() }()
		var id int64
		return tc.observe(EnginePostgres, row.Scan(&id))
	}},
	{"Exec", func(f *staleFixture, tc *TxStmtCache, prepared bool) error {
		_, err := f.cache.Exec(context.Background(), f.db, tc, prepared, f.key, 901, 0, 0, &f.slot, DialectDollar, f.desc, &RenderInput{})
		return err
	}},
}

func (f *staleFixture) warm(t *testing.T, call func(*staleFixture, *TxStmtCache, bool) error, prepared bool) {
	t.Helper()
	for i := 0; i < 5; i++ {
		if err := call(f, nil, prepared); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
}

func TestStaleStatementIsReplacedOutsideATransaction(t *testing.T) {
	t.Parallel()
	for _, state := range [][2]string{{"0A000", stalePlanMsg}, {"26000", `ERROR: prepared statement "x" does not exist`}} {
		for _, prepared := range []bool{true, false} {
			for _, c := range staleCalls {
				f := newStaleFixture(t, state[0], state[1], 1)
				f.warm(t, c.call, prepared)
				for change := 0; change < 3; change++ {
					f.s.change()
					before := f.s.executed()
					for i := 0; i < 4; i++ {
						if err := c.call(f, nil, prepared); err != nil {
							t.Fatalf("%s %s prepared=%v change %d call %d: %v", state[0], c.name, prepared, change, i, err)
						}
					}
					if got := f.s.executed() - before; got != 4 {
						t.Fatalf("%s %s prepared=%v: 4 calls executed %d statements", state[0], c.name, prepared, got)
					}
				}
				if want := prepared; (f.cache.Stats().ActivePrepared == 1) != want {
					t.Fatalf("%s %s prepared=%v: %+v", state[0], c.name, prepared, f.cache.Stats())
				}
				verifyCacheInvariants(t, f.cache)
			}
		}
	}
}

// Somebody else (a concurrent call, a view of a finished transaction that was never closed) still holds the
// stale statement, so the driver has not deallocated it: the retry must not run into it again.
func TestStaleStatementStillHeldElsewhere(t *testing.T) {
	t.Parallel()
	for _, c := range staleCalls {
		f := newStaleFixture(t, "0A000", stalePlanMsg, 1)
		f.warm(t, c.call, true)
		ms := f.slot.Load()
		if ms == nil || !ms.acquire() {
			t.Fatal("not promoted")
		}
		f.s.change()
		for i := 0; i < 4; i++ {
			if err := c.call(f, nil, true); err != nil {
				t.Fatalf("%s call %d: %v", c.name, i, err)
			}
		}
		if got := f.slot.Load(); got == ms {
			t.Fatalf("%s: the stale statement is still in the fast slot", c.name)
		}
		_ = ms.Release()
		verifyCacheInvariants(t, f.cache)
	}
}

func TestStaleStatementInTransactions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	retry := []TxOption{WithTxRetry(TxRetryPolicy{MaxRetries: 2, BaseDelay: 1, MaxDelay: 1})}
	for _, prepared := range []bool{true, false} {
		for _, c := range staleCalls {
			// two idle connections and no limit: a promotion inside a transaction prepares on the other one before the
			// call returns, not in the background
			f := newStaleFixture(t, "0A000", stalePlanMsg, 2)
			f.db.SetMaxOpenConns(0)
			managed := func(opts ...TxOption) (int, error) {
				attempts := 0
				err := RunTxWithRetry(ctx, f.db, nil, nil, nil, opts, func(tc *TxStmtCache) error {
					attempts++
					return c.call(f, tc, prepared)
				})
				return attempts, err
			}
			userTx := func() error {
				tx, err := f.db.BeginTx(ctx, nil)
				if err != nil {
					return err
				}
				defer func() { _ = tx.Rollback() }()
				tc := NewTxStmtCache(tx)
				defer func() { _ = tc.Close() }()
				return c.call(f, tc, prepared)
			}
			healthy := func(what string) {
				t.Helper()
				for i := 0; i < 4; i++ {
					if err := c.call(f, nil, prepared); err != nil {
						t.Fatalf("%s prepared=%v, %s: autocommit call %d: %v", c.name, prepared, what, i, err)
					}
					if _, err := managed(); err != nil {
						t.Fatalf("%s prepared=%v, %s: transaction %d: %v", c.name, prepared, what, i, err)
					}
				}
			}
			healthy("warm")

			f.s.change()
			if attempts, err := managed(retry...); err != nil || attempts < 2 {
				t.Fatalf("%s prepared=%v: managed transaction with retry: %d attempts, %v", c.name, prepared, attempts, err)
			}
			healthy("after a retried transaction")

			for name, run := range map[string]func() error{
				"managed without retry": func() error { _, err := managed(); return err },
				"user transaction":      userTx,
			} {
				// every connection holds a stale plan; the one transaction that may fail leaves nothing broken
				f.s.change()
				before := f.s.executed()
				var se staleErr
				if err := run(); !errors.As(err, &se) {
					t.Fatalf("%s prepared=%v %s: want the stale error, got %v", c.name, prepared, name, err)
				} else if f.s.executed() != before {
					t.Fatalf("%s prepared=%v %s: run again inside a transaction", c.name, prepared, name)
				}
				if err := c.call(f, nil, prepared); err != nil {
					t.Fatalf("%s prepared=%v after %s: %v", c.name, prepared, name, err)
				}
				healthy(name)
			}
			verifyCacheInvariants(t, f.cache)
		}
	}
}

func TestStalePipelineTxIsRetried(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newStaleFixture(t, "0A000", stalePlanMsg, 2)
	f.db.SetMaxOpenConns(0) // as above: prepared by the runs themselves, so that the change finds them prepared
	run := func(opts ...TxOption) error {
		return RunPipelineTx(ctx, f.db, f.cache, nil, true, EnginePostgres, nil, opts, func(p *Pipeline) error {
			QueueRow(p, 901, f.desc, RenderInput{}, f.key, &f.slot, nil, nil, func(r RowScanner, v *int64) error { return r.Scan(v) })
			QueueExec(p, f.desc, f.key, &f.slot)
			return nil
		})
	}
	for i := 0; i < 5; i++ {
		if err := run(); err != nil {
			t.Fatal(err)
		}
	}
	f.s.change()
	if err := run(WithTxRetry(TxRetryPolicy{MaxRetries: 2, BaseDelay: 1, MaxDelay: 1})); err != nil {
		t.Fatalf("PipelineTx with retry: %v", err)
	}
	f.s.change()
	_ = run() // may report the stale statement
	if err := run(); err != nil {
		t.Fatalf("PipelineTx after the failed one: %v", err)
	}
}

// QueueExec queues the fixture's statement as an exec operation.
func QueueExec(p *Pipeline, desc *QueryDescriptor, key VariantKey, slot *atomic.Pointer[ManagedStmt]) {
	p.QueueExec(desc.StmtID, desc, RenderInput{}, key, slot, nil, nil)
}

// Errors that do not prove that nothing ran, or that are not about a stale plan, are the caller's.
func TestStaleStatementClassification(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		err  staleErr
	}{
		{"raised inside a function", staleErr{state: "0A000", msg: stalePlanMsg, Where: "PL/pgSQL function f() line 3 at RETURN QUERY"}},
		{"prepared statement missing inside a function", staleErr{state: "26000", msg: "x", Where: "SQL statement"}},
		{"another unsupported feature", staleErr{state: "0A000", msg: "ERROR: cannot ALTER TABLE"}},
		{"a unique violation", staleErr{state: "23505", msg: stalePlanMsg}},
	} {
		for _, c := range staleCalls {
			f := newStaleFixture(t, tc.err.state, tc.err.msg, 1)
			f.s.err = tc.err
			f.warm(t, c.call, true)
			f.s.change()
			if err := c.call(f, nil, true); err == nil || !strings.Contains(err.Error(), tc.err.msg) {
				t.Fatalf("%s %s: %v", tc.name, c.name, err)
			}
		}
	}
}

// An error that looks like a stale statement's but does not prove the server rejected the statement before
// running it (CockroachDB, a pooler, an error the statement raised itself) is never answered by running the
// statement again: the statement is evicted and the caller gets the error.
func TestStaleStatementWithoutProofIsNotRunAgain(t *testing.T) {
	t.Parallel()
	retry := []TxOption{WithTxRetry(TxRetryPolicy{MaxRetries: 2, BaseDelay: 1, MaxDelay: 1})}
	for _, tc := range []struct {
		name    string
		err     staleErr
		evicted uint64
	}{
		{"no routine", staleErr{state: "26000", msg: "boom"}, 1},
		{"no routine, plan message", staleErr{state: "0A000", msg: stalePlanMsg}, 1},
		{"another server's routine", staleErr{state: "26000", msg: "boom", Routine: "func1"}, 1},
		{"a raise", staleErr{state: "0A000", msg: stalePlanMsg, Routine: "exec_stmt_raise"}, 1},
		{"the routine of the other state", staleErr{state: "26000", msg: "x", Routine: "RevalidateCachedQuery"}, 1},
		{"inside a function", staleErr{state: "26000", msg: "x", Routine: "FetchPreparedStatement", Where: "SQL statement"}, 0},
	} {
		for _, c := range staleCalls {
			for _, prepared := range []bool{true, false} {
				f := newStaleFixture(t, "0A000", stalePlanMsg, 2)
				f.warm(t, c.call, prepared)
				once := func(what string, call func() error) {
					t.Helper()
					f.s.raise = tc.err
					before := f.s.executed()
					var se staleErr
					if err := call(); !errors.As(err, &se) {
						t.Fatalf("%s %s prepared=%v %s: %v", tc.name, c.name, prepared, what, err)
					}
					if got := f.s.executed() - before; got != 1 {
						t.Fatalf("%s %s prepared=%v %s: the statement ran %d times", tc.name, c.name, prepared, what, got)
					}
					f.warm(t, c.call, prepared)
				}
				once("autocommit", func() error { return c.call(f, nil, prepared) })
				if got := f.cache.Stats().Invalidations; got != tc.evicted {
					t.Fatalf("%s %s prepared=%v: %d invalidations, want %d", tc.name, c.name, prepared, got, tc.evicted)
				}
				once("managed transaction", func() error {
					ctx := context.Background()
					return RunTxWithRetry(ctx, f.db, nil, nil, nil, retry, func(txc *TxStmtCache) error {
						return c.call(f, txc, prepared)
					})
				})
				verifyCacheInvariants(t, f.cache)
			}
		}
	}
}

// Many callers of one hot statement meet the schema change at once: none of them fails.
func TestStaleStatementConcurrentCallers(t *testing.T) {
	t.Parallel()
	f := newStaleFixture(t, "0A000", stalePlanMsg, 4)
	call := staleCalls[2].call
	f.warm(t, call, true)
	for change := 0; change < 5; change++ {
		f.s.change()
		var wg sync.WaitGroup
		for range 16 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 20 {
					if err := call(f, nil, true); err != nil {
						t.Error(err)
						return
					}
				}
			}()
		}
		wg.Wait()
	}
	verifyCacheInvariants(t, f.cache)
}

// The single-round-trip path casts forwarded values to parameter types it described once. After a data or
// type error of a batch that used cached descriptions they are described again; the batch is run again only
// when the operation that failed is one that cast, and the server now says otherwise about it: right away
// when the pipeline owns its connection, as another attempt of a managed transaction, never in a
// transaction the caller began.
func TestStaleParamTypesAreDescribedAgain(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	retry := []TxOption{WithTxRetry(TxRetryPolicy{MaxRetries: 3, BaseDelay: 1, MaxDelay: 1})}
	queue := func(p *Pipeline) {
		id := fwdRow(p, fwdInsertOrder, "alice").Arg()
		fwdExec(p, fwdUpdate, "x", bound(p, id), bound(p, id))
	}
	modes := []struct {
		name  string
		wire  bool // a TxPipeliner connection; else a wrapped plain pipeliner, which runs in database/sql's transaction
		again bool // the batch is run again once the types turn out to differ
		run   func(db *sql.DB, cache *StmtCache) error
	}{
		{"own transaction", true, true, func(db *sql.DB, cache *StmtCache) error {
			return pipelineTx(ctx, db, cache, nil, nil, func(p *Pipeline) error { queue(p); return nil })
		}},
		{"PipelineTx with retry", false, true, func(db *sql.DB, cache *StmtCache) error {
			return pipelineTx(ctx, db, cache, nil, retry, func(p *Pipeline) error { queue(p); return nil })
		}},
		{"InTx with retry", false, true, func(db *sql.DB, cache *StmtCache) error {
			return RunTxWithRetry(ctx, db, nil, nil, nil, retry, func(tc *TxStmtCache) error {
				p := NewPipeline(ctx, db, cache, tc, true, EnginePostgres)
				queue(p)
				return p.Flush()
			})
		}},
		{"InTx", false, false, func(db *sql.DB, cache *StmtCache) error {
			return RunTxWithRetry(ctx, db, nil, nil, nil, nil, func(tc *TxStmtCache) error {
				p := NewPipeline(ctx, db, cache, tc, true, EnginePostgres)
				queue(p)
				return p.Flush()
			})
		}},
		{"caller's transaction", false, false, func(db *sql.DB, cache *StmtCache) error {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback() }()
			tc := NewTxStmtCache(tx)
			defer func() { _ = tc.Close() }()
			p := NewPipeline(ctx, db, cache, tc, true, EnginePostgres)
			queue(p)
			if err := p.Flush(); err != nil {
				return err
			}
			return tx.Commit()
		}},
	}
	overflow := staleErr{state: "22003", msg: "integer out of range"}
	for _, m := range modes {
		for _, tc := range []struct {
			name    string
			err     error
			widened bool // the column changed since it was described
			always  bool // the batch fails every time
			relook  bool // the types are described again
			at      int  // the operation that fails: 1 casts with the description, 0 does not
		}{
			{"widened column", overflow, true, false, true, 1},
			{"datatype mismatch", staleErr{state: "42804", msg: "mismatch"}, true, false, true, 1},
			{"a real data error", overflow, false, true, true, 1},
			{"an error after a change too", overflow, true, true, true, 1},
			{"an error of a statement that casts nothing", staleErr{state: "22012", msg: "division by zero"}, true, true, true, 0},
			{"unique violation", staleErr{state: "23505", msg: "duplicate"}, true, true, false, 1},
			{"not a database error", errors.New("boom"), true, true, false, 1},
		} {
			d := &fakeDescriber{n: 3, name: "int4"}
			var failing bool
			var sent int
			var last string
			cfg := &mockDriverConfig{describe: d}
			handle := func(ops []PipelineOp) error {
				sent++
				last = ops[1].SQL
				if failing {
					failing = tc.always
					return TranslateWireError(&ops[tc.at], tc.err) // as a driver reports the operation that failed
				}
				return nil
			}
			var db *sql.DB
			cache := NewStmtCache()
			if m.wire {
				cfg.enableWireTx = true
				cfg.wireTxHandler = func(_ context.Context, _ *sql.TxOptions, ops []PipelineOp) error { return handle(ops) }
				db = newMockDB(t, cfg)
			} else {
				cfg.enableWire = true
				cfg.wireHandler = func(_ context.Context, ops []PipelineOp) error { return handle(ops) }
				db = sql.OpenDB(WrapConnector(&mockConnector{cfg: cfg}))
			}
			what := m.name + ", " + tc.name
			if err := m.run(db, cache); err != nil || d.calls != 1 {
				t.Fatalf("%s: warm-up: %v, %d describes", what, err, d.calls)
			}
			if tc.widened {
				d.name = "int8"
			}
			failing, sent = true, 0
			err := m.run(db, cache)
			again := m.again && tc.widened && tc.relook && tc.at == 1
			wantSent := 1
			if again {
				wantSent = 2
			}
			if wantOK := again && !tc.always; (err == nil) != wantOK || sent != wantSent {
				t.Fatalf("%s: %v after %d batches, want success %v after %d", what, err, sent, wantOK, wantSent)
			}
			if err != nil && !errors.Is(err, tc.err) {
				t.Fatalf("%s: %v does not carry %v", what, err, tc.err)
			}
			// after such an error the cache has been replaced, whatever happened to the batch
			failing = false
			cast := d.name
			if !tc.relook {
				cast = "int4"
			}
			if err := m.run(db, cache); err != nil || !strings.Contains(last, "::"+cast) {
				t.Fatalf("%s: next flush: %v, cast %q missing in %s", what, err, cast, last)
			}
			if relooked := d.calls > 1; relooked != tc.relook {
				t.Fatalf("%s: %d describes", what, d.calls)
			}
			_ = cache.Close()
			_ = db.Close()
		}
	}
}

// The text of a statement is the caller's: whatever it contains, its replacement keeps all of it.
func TestStaleReplacementKeepsTheStatement(t *testing.T) {
	t.Parallel()
	const authored = "DELETE FROM d\n/* sqlgen:replan notes */\nWHERE id = 99 /* end */"
	for _, key := range []VariantKey{MakeVariantKey(901, 0, 0, 0, 1), MakeVariantKey(0, 0, 0, 0, 1)} {
		for _, prepared := range []bool{true, false} {
			for _, c := range staleCalls {
				f := newStaleFixture(t, "26000", `ERROR: prepared statement "x" does not exist`, 1)
				f.key = key
				f.desc.StaticSQL, f.desc.Segments = authored, []string{authored}
				f.warm(t, c.call, prepared)
				for range 3 {
					f.s.change()
					f.warm(t, c.call, prepared)
				}
				for _, run := range f.s.runs {
					if !strings.HasPrefix(run, authored) || strings.Count(run, replanMarker) > 2 {
						t.Fatalf("%s exact=%v prepared=%v: sent %q", c.name, key.isExact(), prepared, run)
					}
				}
				verifyCacheInvariants(t, f.cache)
			}
		}
	}
}

// Caches that share a connection give a statement different replacement texts.
func TestStaleReplacementIsUniqueAcrossCaches(t *testing.T) {
	t.Parallel()
	for _, c := range staleCalls {
		a := newStaleFixture(t, "0A000", stalePlanMsg, 1)
		b := &staleFixture{s: a.s, db: a.db, cache: NewStmtCache(), key: a.key, desc: a.desc}
		t.Cleanup(func() { _ = b.cache.Close() })
		a.warm(t, c.call, true)
		b.warm(t, c.call, true)
		a.s.change()
		a.warm(t, c.call, true) // a holds a plan for its replacement
		a.s.change()
		b.warm(t, c.call, true) // b's first replacement must not be that text
	}
}

// A replacement text outlives the entry: with Tier 1 off a demoted entry leaves the cache, and the next call
// of the variant must not go back to the text that went stale.
func TestStaleReplacementOutlivesItsEntry(t *testing.T) {
	t.Parallel()
	for _, prepared := range []bool{true, false} {
		for _, c := range staleCalls {
			f := newStaleFixture(t, "0A000", stalePlanMsg, 1, WithMaxSQLVariants(0))
			promoteAtOnce(f.cache) // so that the demoted entry, with nowhere to go, leaves the cache
			f.warm(t, c.call, prepared)
			f.s.change()
			f.warm(t, c.call, prepared)
			if last := f.s.runs[len(f.s.runs)-1]; !strings.Contains(last, replanMarker) {
				t.Fatalf("%s prepared=%v: back to %q", c.name, prepared, last)
			}
			verifyCacheInvariants(t, f.cache)
		}
	}
}

// promoteAtOnce makes c prepare a statement the first time it sees it.
func promoteAtOnce(c *StmtCache) {
	c.promoteThresh = 1
	for i := range c.shards {
		c.shards[i].promoteThreshold = 1
	}
}

// A statement that goes stale while an entry that is on no list is being prepared leaves nothing behind.
func TestStaleDuringPromotionLeavesNoOrphan(t *testing.T) {
	t.Parallel()
	f := newStaleFixture(t, "0A000", stalePlanMsg, 1, WithMaxSQLVariants(0))
	promoteAtOnce(f.cache)
	once := false
	f.s.prepare = func() {
		if !once {
			once = true
			f.cache.replaceStale(nil, f.key, nil, f.desc.StaticSQL, f.s.err, f.desc, DialectDollar, &RenderInput{})
		}
	}
	if err := staleCalls[2].call(f, nil, true); err != nil {
		t.Fatal(err)
	}
	if st := f.cache.LookupState(f.key, ""); !once || st != StateAbsent {
		t.Fatalf("replaced=%v, state %v", once, st)
	}
	verifyCacheInvariants(t, f.cache)
}

// A description that was asked for before the descriptions were forgotten is not cached when it arrives.
func TestLateDescribeReplyIsNotCached(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, forget := range []struct {
		name string
		do   func(c *StmtCache)
	}{
		{"forgotten", (*StmtCache).forgetParamTypes},
		{"doubted", func(c *StmtCache) {
			c.doubtParamTypes([]PipelineOp{{described: &paramShape{plain: "other"}}}, staleErr{state: "22003"})
		}},
	} {
		cache := NewStmtCache()
		d := &hookDescriber{fakeDescriber: fakeDescriber{n: 1, name: "int4"}}
		d.hook = func() { forget.do(cache) }
		ops := []PipelineOp{{Desc: fwdUpdate, nRefs: 1, Input: RenderInput{}}}
		plain := ops[0].plainSQL()
		types, err := describeParamTypes(ctx, d, cache, ops, false)
		if err != nil || len(types[0]) != 1 {
			t.Fatalf("%s: %v %v", forget.name, types, err)
		}
		if s := cache.lookupParamTypes(plain); s != nil {
			t.Fatalf("%s: describeParamTypes cached %v", forget.name, s.types)
		}
		if cache.lookAgain(ctx, d, &paramShape{plain: plain, types: []string{"int2"}}); cache.lookupParamTypes(plain) != nil {
			t.Fatalf("%s: lookAgain cached the late reply", forget.name)
		}
		d.hook = nil
		if _, err := describeParamTypes(ctx, d, cache, ops, false); err != nil || cache.lookupParamTypes(plain) == nil {
			t.Fatalf("%s: an undisturbed description is cached: %v", forget.name, err)
		}
	}
}

// hookDescriber runs hook between the question and the answer.
type hookDescriber struct {
	fakeDescriber
	hook func()
}

func (d *hookDescriber) DescribeParams(ctx context.Context, sqls []string) ([][]string, error) {
	got, err := d.fakeDescriber.DescribeParams(ctx, sqls)
	if d.hook != nil {
		d.hook()
	}
	return got, err
}
