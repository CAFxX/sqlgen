package rt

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
}

type staleErr struct {
	state, msg string
	Where      string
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
	return nil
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
	f := &staleFixture{s: &staleServer{err: staleErr{state: state, msg: msg}}, key: MakeVariantKey(901, 0, 0, 0, 1)}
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
		defer closeRows(rows, ms)
		for rows.Next() {
		}
		return rows.Err()
	}},
	{"QueryRow", func(f *staleFixture, tc *TxStmtCache, prepared bool) error {
		row, ms, err := f.cache.QueryRow(context.Background(), f.db, tc, prepared, f.key, 901, 0, 0, &f.slot, DialectDollar, f.desc, &RenderInput{})
		if err != nil {
			return err
		}
		defer func() { _ = ms.Release() }()
		var id int64
		return tc.Observe(EnginePostgres, row.Scan(&id))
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
	for _, c := range staleCalls {
		f := newStaleFixture(t, "0A000", stalePlanMsg, 1)
		f.warm(t, c.call, true)
		ms := f.slot.Load()
		if ms == nil || !ms.Acquire() {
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
	ctx := context.Background()
	retry := []TxOption{WithTxRetry(TxRetryPolicy{MaxRetries: 2, BaseDelay: 1, MaxDelay: 1})}
	for _, prepared := range []bool{true, false} {
		for _, c := range staleCalls {
			// two connections: a promotion inside a transaction prepares on the other one
			f := newStaleFixture(t, "0A000", stalePlanMsg, 2)
			managed := func(opts ...TxOption) (int, error) {
				attempts := 0
				err := RunTxWithRetry(ctx, f.db, nil, nil, opts, func(tc *TxStmtCache) error {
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
				if err := run(); err != nil && !errors.As(err, &se) {
					t.Fatalf("%s prepared=%v %s: %v", c.name, prepared, name, err)
				} else if err != nil && f.s.executed() != before {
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
	ctx := context.Background()
	f := newStaleFixture(t, "0A000", stalePlanMsg, 2)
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

// Many callers of one hot statement meet the schema change at once: none of them fails.
func TestStaleStatementConcurrentCallers(t *testing.T) {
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

// The single-round-trip path casts forwarded values to parameter types it described once. A type error of a
// batch cast with cached descriptions drops them and sends the (rolled back) batch once more.
func TestStaleParamTypesAreDescribedAgain(t *testing.T) {
	overflow := staleErr{state: "22003", msg: "integer out of range"}
	for _, tc := range []struct {
		name     string
		err      error
		failures int // batches that fail after the warm one
		sent     int // batches the failing flush sends
		ok       bool
	}{
		{"stale description", overflow, 1, 2, true},
		{"a real data error", overflow, 2, 2, false},
		{"datatype mismatch", staleErr{state: "42804", msg: "mismatch"}, 1, 2, true},
		{"unique violation", staleErr{state: "23505", msg: "duplicate"}, 1, 1, false},
		{"at commit: unknown outcome", &CommitError{Err: overflow}, 1, 1, false},
		{"not a database error", errors.New("boom"), 1, 1, false},
	} {
		d := &fakeDescriber{}
		fail, sent := 0, 0
		cfg := &mockDriverConfig{enableWireTx: true, describe: d}
		cfg.wireTxHandler = func(context.Context, *sql.TxOptions, []PipelineOp) error {
			sent++
			if fail > 0 {
				fail--
				return tc.err
			}
			return nil
		}
		db, cache := newWireTxDB(t, cfg)
		flush := func() error {
			return pipelineTx(context.Background(), db, cache, nil, nil, func(p *Pipeline) error {
				id := fwdRow(p, fwdInsertOrder, "alice").Arg()
				fwdExec(p, fwdUpdate, "x", id.bind(), id.bind())
				return nil
			})
		}
		if err := flush(); err != nil {
			t.Fatalf("%s: warm: %v", tc.name, err)
		}
		fail, sent = tc.failures, 0
		if err := flush(); (err == nil) != tc.ok {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if sent != tc.sent || d.calls != tc.sent {
			t.Fatalf("%s: %d batches sent, %d describes in all, want %d of each", tc.name, sent, d.calls, tc.sent)
		}
		// descriptions made for the flush itself are not stale: no second attempt
		cache.forgetParamTypes()
		fail, sent = 1, 0
		if err := flush(); err == nil || sent != 1 {
			t.Fatalf("%s: fresh descriptions: %d sent, %v", tc.name, sent, err)
		}
	}
}
