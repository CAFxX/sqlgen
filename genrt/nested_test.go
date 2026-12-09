package genrt

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	stdruntime "runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// logDriver is a database that records what reaches it: BEGIN, COMMIT and ROLLBACK, savepoint statements as
// they are, any other statement as "stmt", and a batch of a wire connection as "batch" with the savepoint
// statements sent in front of it. Like a PostgreSQL or MySQL connection, one whose rows are still being read
// takes no statement: one that reaches it is recorded as "busy: ..." and fails.
type logDriver struct {
	mu  sync.Mutex
	log []string
	// fail answers a statement (or "BEGIN", "COMMIT", "ROLLBACK") with an error; nil succeeds.
	fail func(query string) error
	// rows is the single column value a query returns; nil: no rows.
	rows driver.Value
	// wire: 0 none, 1 a connection that runs batches, 2 one that also takes a preamble.
	wire int
	// preamble overrides how a preamble went; nil: it is sent and completes.
	preamble func(pre *Preamble) error
	// declines makes the wire connection decline every batch, the preamble done.
	declines bool
	// tries makes the wire connection run Try blocks (wire.TryPipeliner), recording what it is handed for them
	// (recordTries) behind the batch; with wire 1, it also describes parameters. unresolved makes the checks of
	// forwarded values that a block catches fail; undos adds to each entry of a step or operation its Undo
	// (undoSep).
	tries, unresolved, undos bool
	prepared                 atomic.Int64
}

func (d *logDriver) record(entry string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.log = append(d.log, entry)
	if d.fail == nil {
		return nil
	}
	return d.fail(entry)
}

func (d *logDriver) entries() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.log)
}

func (d *logDriver) failOn(prefix string, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.fail = func(entry string) error {
		if strings.HasPrefix(entry, prefix) {
			return err
		}
		return nil
	}
}

func (d *logDriver) Connect(context.Context) (driver.Conn, error) {
	conn := logConn{d, new(atomic.Int64)}
	switch d.wire {
	case 1:
		if d.tries {
			return &logTryConn{logWireConn{conn}}, nil
		}
		return &logWireConn{conn}, nil
	case 2:
		return &logPreambleConn{logWireConn{conn}}, nil
	}
	return &conn, nil
}
func (d *logDriver) Driver() driver.Driver { return nil }

type logConn struct {
	d       *logDriver
	reading *atomic.Int64 // the results of the connection that are not closed
}

var errBusyConn = errors.New("the connection is busy with the rows of another statement")

// send records a statement that reaches the connection.
func (c *logConn) send(entry string) error {
	if c.reading.Load() > 0 {
		_ = c.d.record("busy: " + entry)
		return errBusyConn
	}
	return c.d.record(entry)
}

func (c *logConn) Prepare(query string) (driver.Stmt, error) {
	c.d.prepared.Add(1)
	return logStmt{c, query}, nil
}
func (c *logConn) Close() error { return nil }
func (c *logConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}
func (c *logConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return logTx(*c), c.d.record("BEGIN")
}

func statementName(query string) string {
	switch {
	case query == elseDesc.StaticSQL:
		return "stmt else"
	case strings.HasPrefix(query, "UPDATE"):
		return "stmt"
	}
	return query
}

func (c *logConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(1), c.send(statementName(query))
}

func (c *logConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if err := c.send(statementName(query)); err != nil {
		return nil, err
	}
	c.reading.Add(1)
	return &logRows{value: c.d.rows, reading: c.reading}, nil
}

type logStmt struct {
	c     *logConn
	query string
}

func (s logStmt) Close() error  { return nil }
func (s logStmt) NumInput() int { return -1 }
func (s logStmt) Exec([]driver.Value) (driver.Result, error) {
	return s.c.ExecContext(context.Background(), s.query, nil)
}
func (s logStmt) Query([]driver.Value) (driver.Rows, error) {
	return s.c.QueryContext(context.Background(), s.query, nil)
}

type logTx logConn

func (t logTx) Commit() error   { return t.d.record("COMMIT") }
func (t logTx) Rollback() error { return t.d.record("ROLLBACK") }

type logRows struct {
	value   driver.Value
	reading *atomic.Int64
}

func (r *logRows) Columns() []string { return []string{"v"} }
func (r *logRows) Close() error {
	r.reading.Add(-1)
	return nil
}
func (r *logRows) Next(dest []driver.Value) error {
	if r.value == nil {
		return io.EOF
	}
	dest[0], r.value = r.value, nil
	return nil
}

type logWireConn struct{ logConn }

func (c *logWireConn) RunsTryBlocks() bool { return c.d.tries }

type logTryConn struct{ logWireConn }

func (c *logTryConn) RoundsFloat4OnlyInBinary() bool { return false }

func (c *logTryConn) DescribeParams(ctx context.Context, sqls []string) ([][]string, error) {
	return (&fakeDescriber{}).DescribeParams(ctx, sqls)
}

func (c *logWireConn) ExecPipeline(_ context.Context, ops []PipelineOp) error {
	return c.batch("batch", ops)
}

func (c *logWireConn) batch(entry string, ops []PipelineOp) error {
	if c.d.declines {
		c.d.record("declined " + entry)
		return ErrWireNotApplicable
	}
	err := c.send(entry)
	if c.d.tries && err == nil {
		c.d.recordTries(ops)
	}
	for i := range ops {
		if op := &ops[i]; err == nil {
			op.RowCount = 1
			if op.OnDone != nil {
				op.OnDone(1, nil)
			}
		}
	}
	return err
}

type logPreambleConn struct{ logWireConn }

func (c *logPreambleConn) ExecPipelineAfter(_ context.Context, pre *Preamble, ops []PipelineOp) error {
	entry := "batch after " + strings.Join(pre.SQL, "; ")
	if c.d.preamble != nil {
		if err := c.d.preamble(pre); err != nil {
			c.d.record(entry)
			return err
		}
	}
	if c.reading.Load() == 0 { // else the batch below is refused, and nothing of it was sent
		pre.Sent, pre.Done = true, len(pre.SQL)
	}
	return c.batch(entry, ops)
}

// logEnv is a sqlgen.DB on a logDriver.
type logEnv struct {
	t   testing.TB
	drv *logDriver
	db  DB
	ctx context.Context // of the transactions, nested ones included, and their pipeline runs
}

func newLogEnv(t testing.TB, drv *logDriver, opts ...CacheOption) *logEnv {
	t.Helper()
	sqlDB := sql.OpenDB(WrapConnector(drv))
	e := &logEnv{t: t, drv: drv, db: OpenDB(sqlDB, append(opts, WithPrepared(false))), ctx: context.Background()}
	t.Cleanup(func() {
		_ = DBClose(&e.db)
		_ = sqlDB.Close()
	})
	return e
}

func (e *logEnv) inTx(fn func(tx *Tx) error, opts ...TxOption) error {
	return DBInTx(e.ctx, &e.db, opts, func(tx Tx) error { return fn(&tx) })
}

func (e *logEnv) nested(tx *Tx, fn func(tx *Tx) error) error {
	return TxInTx(e.ctx, tx, func(inner Tx) error { return fn(&inner) })
}

// stmt runs a statement of engine in tx.
func (e *logEnv) stmt(tx *Tx, engine Engine) error {
	return scopeExec(tx.cache, tx.db, tx.tc, engine)
}

// write is a nested transaction of one statement that ends with err.
func (e *logEnv) write(tx *Tx, err error) error {
	return e.nested(tx, func(in *Tx) error {
		if serr := e.stmt(in, EnginePostgres); serr != nil {
			return serr
		}
		return err
	})
}

func (e *logEnv) run(tx *Tx) error {
	return TxRun(e.ctx, tx, func(p *Pipeline) { twoOps(p) })
}

func (e *logEnv) wantLog(want ...string) {
	e.t.Helper()
	if got := e.drv.entries(); !slices.Equal(got, want) {
		e.t.Errorf("sent:\n  %s\nwant:\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}

const (
	sp1  = "SAVEPOINT sqlgen_sp1_1"
	rel1 = "RELEASE SAVEPOINT sqlgen_sp1_1"
	rb1  = "ROLLBACK TO SAVEPOINT sqlgen_sp1_1"
	mine = "SAVEPOINT mine" // a savepoint of the caller's own, on the *sql.Tx
	back = "ROLLBACK TO SAVEPOINT mine"
)

var (
	errApp        = errors.New("the application changed its mind")
	pgUnique      = &mockError{msg: "unique violation", sqlState: "23505"}
	pgSerialize   = &mockError{msg: "could not serialize access", sqlState: "40001"}
	errSavepoints = &mockError{msg: "no such savepoint", sqlState: "3B001"}
)

// readRows runs a query of tx and leaves its result open, guarded as generated code guards a Seq in the middle
// of its loop. end ends the loop.
func (e *logEnv) readRows(tx *Tx) (end func()) {
	e.t.Helper()
	parts := BeginParts(tx.tc, true)
	rows, ms, err := tx.cache.Query(context.Background(), tx.db, tx.tc, false, MakeVariantKey(7, 0, 0, 0), 7, 0, 0, nil, DialectDollar, stepDesc, &RenderInput{})
	must(e.t, err)
	return func() {
		must(e.t, rows.Close(), ms.ms.Release())
		parts.End()
	}
}

// raw runs statement on the *sql.Tx of tx, as its holder would.
func (e *logEnv) raw(tx *Tx, statement string) {
	e.t.Helper()
	_, err := TxSQL(tx).Exec(statement)
	must(e.t, err)
}

func must(t testing.TB, errs ...error) {
	t.Helper()
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
}

// What a nested transaction sends: SAVEPOINT ahead of its first statement only, ROLLBACK TO as soon as its
// work is undone, and a RELEASE only when something needs it.
func TestNestedTransactionStatements(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		script func(t *testing.T, e *logEnv, tx *Tx)
		want   []string // between BEGIN and COMMIT
	}{
		"nothing sent": {func(t *testing.T, e *logEnv, tx *Tx) {
			must(t, e.nested(tx, func(*Tx) error { return nil }))
			if err := e.nested(tx, func(*Tx) error { return errApp }); err != errApp {
				t.Errorf("err = %v", err)
			}
			must(t, e.stmt(tx, EnginePostgres))
		}, []string{"stmt"}},
		"kept: the release is owed and the COMMIT covers it": {func(t *testing.T, e *logEnv, tx *Tx) {
			must(t, e.write(tx, nil), e.write(tx, nil), e.stmt(tx, EnginePostgres))
		}, []string{sp1, "stmt", "SAVEPOINT sqlgen_sp1_2", "stmt", "stmt"}},
		"undone, and the one around it goes on": {func(t *testing.T, e *logEnv, tx *Tx) {
			if err := e.write(tx, errApp); err != errApp {
				t.Errorf("err = %v, want the callback's own", err)
			}
			must(t, e.stmt(tx, EnginePostgres), e.write(tx, nil))
		}, []string{sp1, "stmt", rb1, "stmt", "SAVEPOINT sqlgen_sp1_2", "stmt"}},
		"savepoints of the levels around it come first": {func(t *testing.T, e *logEnv, tx *Tx) {
			must(t, e.nested(tx, func(mid *Tx) error {
				if err := e.write(mid, errApp); err != errApp {
					t.Errorf("err = %v", err)
				}
				return e.stmt(mid, EnginePostgres)
			}))
		}, []string{sp1, "SAVEPOINT sqlgen_sp2_2", "stmt", "ROLLBACK TO SAVEPOINT sqlgen_sp2_2", "stmt"}},
		"a swallowed failure of its own is undone": {func(t *testing.T, e *logEnv, tx *Tx) {
			e.drv.failOn("stmt", pgUnique)
			err := e.nested(tx, func(in *Tx) error {
				if serr := e.stmt(in, EnginePostgres); !errors.Is(serr, pgUnique) {
					t.Errorf("statement: %v", serr)
				}
				if serr := e.stmt(in, EnginePostgres); !errors.Is(serr, ErrTxRollbackOnly) || errors.Is(serr, ErrTxAborted) {
					t.Errorf("a statement behind the failure: %v", serr)
				}
				return nil
			})
			var failed *TxFailedError
			if !errors.As(err, &failed) || failed.Aborted || !errors.Is(err, pgUnique) || !strings.Contains(err.Error(), "the nested transaction can only be rolled back") {
				t.Errorf("InTx: %v", err)
			}
			e.drv.failOn("none", nil)
			must(t, e.stmt(tx, EnginePostgres))
		}, []string{sp1, "stmt", rb1, "stmt"}},
		"a panic is undone and passes through": {func(t *testing.T, e *logEnv, tx *Tx) {
			func() {
				defer func() {
					if r := recover(); r != errApp {
						t.Errorf("recovered %v", r)
					}
				}()
				_ = e.nested(tx, func(in *Tx) error { must(t, e.stmt(in, EnginePostgres)); panic(errApp) })
			}()
			must(t, e.stmt(tx, EnginePostgres))
		}, []string{sp1, "stmt", rb1, "stmt"}},
		"unreleased savepoints are bounded": {func(t *testing.T, e *logEnv, tx *Tx) {
			for range maxOwed + 1 {
				must(t, e.write(tx, nil))
			}
		}, func() (want []string) {
			for i := 1; i <= maxOwed+1; i++ {
				if i == maxOwed+1 {
					want = append(want, rel1)
				}
				want = append(want, fmt.Sprintf("SAVEPOINT sqlgen_sp1_%d", i), "stmt")
			}
			return want
		}()},
		"after SQL() savepoints are released at once": {func(t *testing.T, e *logEnv, tx *Tx) {
			TxSQL(tx)
			must(t, e.write(tx, nil))
			_ = e.write(tx, errApp)
		}, []string{sp1, "stmt", rel1, "SAVEPOINT sqlgen_sp1_2", "stmt", "ROLLBACK TO SAVEPOINT sqlgen_sp1_2", "RELEASE SAVEPOINT sqlgen_sp1_2"}},
		"SQL() inside a nested transaction sends its savepoint": {func(t *testing.T, e *logEnv, tx *Tx) {
			must(t, e.nested(tx, func(in *Tx) error {
				_, err := TxSQL(in).Exec("raw")
				return err
			}))
		}, []string{sp1, "raw", rel1}},
		// Handing out the *sql.Tx sends no RELEASE: the connection may be busy with rows, and the holder may set
		// savepoints of its own, which releasing an older one of sqlgen's would destroy. What was owed then is never
		// released; what ends later is released as it ends.
		"SQL() while rows are read, behind a kept nested transaction": {func(t *testing.T, e *logEnv, tx *Tx) {
			must(t, e.write(tx, nil))
			end := e.readRows(tx)
			TxSQL(tx)
			end()
			e.raw(tx, mine)
			must(t, e.write(tx, nil))
			e.raw(tx, back)
		}, []string{sp1, "stmt", "stmt", mine, "SAVEPOINT sqlgen_sp1_2", "stmt", "RELEASE SAVEPOINT sqlgen_sp1_2", back}},
		"SQL() while rows are read inside a nested transaction": {func(t *testing.T, e *logEnv, tx *Tx) {
			must(t, e.nested(tx, func(in *Tx) error {
				must(t, e.write(in, nil))
				end := e.readRows(in)
				TxSQL(in)
				end()
				return nil
			}))
		}, []string{sp1, "SAVEPOINT sqlgen_sp2_2", "stmt", "stmt", rel1}},
		"SQL() inside a nested transaction, the level around it owing": {func(t *testing.T, e *logEnv, tx *Tx) {
			must(t, e.write(tx, nil), e.nested(tx, func(in *Tx) error { e.raw(in, mine); return nil }))
		}, []string{sp1, "stmt", "SAVEPOINT sqlgen_sp1_2", mine, "RELEASE SAVEPOINT sqlgen_sp1_2"}},
		"a savepoint of the caller's own behind SQL() survives": {func(t *testing.T, e *logEnv, tx *Tx) {
			must(t, e.write(tx, nil))
			e.raw(tx, mine)
			must(t, e.write(tx, nil))
			e.raw(tx, back)
		}, []string{sp1, "stmt", mine, "SAVEPOINT sqlgen_sp1_2", "stmt", "RELEASE SAVEPOINT sqlgen_sp1_2", back}},
		// A *sql.Tx taken once and kept: what runs on it in a nested transaction that has sent nothing yet is part of
		// the level around it, what runs behind its savepoint is part of it, and every savepoint that ends from the
		// hand-out on is released as it ends, so that one of the holder's own survives.
		"a *sql.Tx kept across nested transactions": {func(t *testing.T, e *logEnv, tx *Tx) {
			kept := TxSQL(tx)
			raw := func(statement string) {
				_, err := kept.Exec(statement)
				must(t, err)
			}
			if err := e.nested(tx, func(in *Tx) error {
				raw("ahead")
				must(t, e.stmt(in, EnginePostgres))
				raw("inside")
				return errApp
			}); err != errApp {
				t.Errorf("err = %v", err)
			}
			must(t, e.write(tx, nil))
			raw(mine)
			must(t, e.nested(tx, func(mid *Tx) error { return e.write(mid, nil) }))
			raw(back)
			if err := e.nested(tx, func(*Tx) error { raw("alone"); return errApp }); err != errApp {
				t.Errorf("err = %v", err)
			}
		}, []string{"ahead", sp1, "stmt", "inside", rb1, rel1, "SAVEPOINT sqlgen_sp1_2", "stmt", "RELEASE SAVEPOINT sqlgen_sp1_2", mine,
			"SAVEPOINT sqlgen_sp1_3", "SAVEPOINT sqlgen_sp2_4", "stmt", "RELEASE SAVEPOINT sqlgen_sp2_4", "RELEASE SAVEPOINT sqlgen_sp1_3", back, "alone"}},
		"a view of a registered transaction hands it out too": {func(t *testing.T, e *logEnv, tx *Tx) {
			must(t, e.write(tx, nil))
			tx.tc.publish() // as the generated InTx does
			view := NewTxStmtCache(tx.tc.tx)
			must(t, e.write(tx, nil), view.Close())
		}, []string{sp1, "stmt", "SAVEPOINT sqlgen_sp1_2", "stmt", "RELEASE SAVEPOINT sqlgen_sp1_2"}},
		"a release refused behind the caller's own failure rolls the work back": {func(t *testing.T, e *logEnv, tx *Tx) {
			TxSQL(tx)
			refused := false
			e.drv.mu.Lock()
			e.drv.fail = func(entry string) error {
				if entry == rel1 && !refused {
					refused = true
					return pgUnique
				}
				return nil
			}
			e.drv.mu.Unlock()
			if err := e.write(tx, nil); !errors.Is(err, pgUnique) || errors.Is(err, ErrTxRollbackOnly) {
				t.Errorf("InTx: %v", err)
			}
			e.raw(tx, mine)
			must(t, e.write(tx, nil))
			e.raw(tx, back)
		}, []string{sp1, "stmt", rel1, rb1, rel1, mine, "SAVEPOINT sqlgen_sp1_2", "stmt", "RELEASE SAVEPOINT sqlgen_sp1_2", back}},
		"a release refused again behind the rollback ends the transaction": {func(t *testing.T, e *logEnv, tx *Tx) {
			TxSQL(tx)
			e.drv.failOn(rel1, pgUnique)
			if err := e.write(tx, nil); !errors.Is(err, ErrTxAborted) || !errors.Is(err, pgUnique) {
				t.Errorf("InTx: %v", err)
			}
		}, nil},
		"SQL() of a level with a nested one open sends that one's savepoint": {func(t *testing.T, e *logEnv, tx *Tx) {
			must(t, e.write(tx, nil))
			if err := e.nested(tx, func(*Tx) error { _, err := TxSQL(tx).Exec("raw"); must(t, err); return errApp }); err != errApp {
				t.Errorf("err = %v", err)
			}
		}, []string{sp1, "stmt", "SAVEPOINT sqlgen_sp1_2", "raw", "ROLLBACK TO SAVEPOINT sqlgen_sp1_2", "RELEASE SAVEPOINT sqlgen_sp1_2"}},
		"a view made inside belongs to the nested transaction": {func(t *testing.T, e *logEnv, tx *Tx) {
			var view *TxStmtCache
			must(t, e.nested(tx, func(in *Tx) error {
				view = NewTxStmtCache(TxSQL(in))
				return scopeExec(in.cache, in.db, view, EnginePostgres)
			}))
			if err := scopeExec(tx.cache, tx.db, view, EnginePostgres); !errors.Is(err, sql.ErrTxDone) {
				t.Errorf("the view after its level ended: %v", err)
			}
			must(t, view.Close())
		}, []string{sp1, "stmt", rel1}},
		"a statement refused for its ended context, which sent nothing, leaves its level usable": {func(t *testing.T, e *logEnv, tx *Tx) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			must(t, e.nested(tx, func(in *Tx) error {
				_, err := in.cache.Exec(ctx, in.db, in.tc, false, MakeVariantKey(7, 0, 0, 0), 7, 0, 0, nil, DialectDollar, stepDesc, &RenderInput{})
				if !errors.Is(err, context.Canceled) {
					t.Errorf("statement: %v", err)
				}
				return e.stmt(in, EnginePostgres)
			}))
			if err := TxInTx(ctx, tx, func(Tx) error { t.Error("ran"); return nil }); err != context.Canceled {
				t.Errorf("InTx under an ended context: %v", err)
			}
		}, []string{sp1, "stmt"}},
		"a context that ended while the callback ran undoes it": {func(t *testing.T, e *logEnv, tx *Tx) {
			ctx, cancel := context.WithCancel(context.Background())
			err := TxInTx(ctx, tx, func(in Tx) error { must(t, e.stmt(&in, EnginePostgres)); cancel(); return nil })
			if err != context.Canceled {
				t.Errorf("InTx: %v", err)
			}
		}, []string{sp1, "stmt", rb1}},
		"releasing what is owed can fail the nested transaction only": {func(t *testing.T, e *logEnv, tx *Tx) {
			e.drv.failOn("RELEASE", errSavepoints)
			for range maxOwed {
				must(t, e.write(tx, nil))
			}
			err := e.write(tx, nil)
			if !errors.Is(err, errSavepoints) || !errors.Is(err, ErrTxAborted) {
				t.Errorf("InTx: %v", err)
			}
		}, nil},
		"a release and the rollback after it refused": {func(t *testing.T, e *logEnv, tx *Tx) {
			TxSQL(tx)
			e.drv.failOn("R", errSavepoints) // RELEASE and ROLLBACK TO
			if err := e.write(tx, nil); !errors.Is(err, ErrTxAborted) || !errors.Is(err, errSavepoints) {
				t.Errorf("InTx: %v", err)
			}
		}, nil},
		"the release after a rollback refused": {func(t *testing.T, e *logEnv, tx *Tx) {
			TxSQL(tx)
			e.drv.failOn("RELEASE", errSavepoints)
			if err := e.write(tx, errApp); !errors.Is(err, ErrTxAborted) || !errors.Is(err, errSavepoints) || !errors.Is(err, errApp) {
				t.Errorf("InTx: %v", err)
			}
		}, nil},
		"a rollback refused after the level's own failure": {func(t *testing.T, e *logEnv, tx *Tx) {
			e.drv.mu.Lock()
			e.drv.fail = func(entry string) error {
				switch {
				case entry == "stmt":
					return pgUnique
				case strings.HasPrefix(entry, "ROLLBACK TO"):
					return errSavepoints
				}
				return nil
			}
			e.drv.mu.Unlock()
			err := e.nested(tx, func(in *Tx) error { return e.stmt(in, EnginePostgres) })
			if !errors.Is(err, ErrTxAborted) || !errors.Is(err, errSavepoints) || !errors.Is(err, pgUnique) {
				t.Errorf("InTx: %v", err)
			}
		}, nil},
		"the savepoint of the level around cannot be set": {func(t *testing.T, e *logEnv, tx *Tx) {
			e.drv.failOn(sp1, errSavepoints)
			_ = e.nested(tx, func(mid *Tx) error {
				return e.nested(mid, func(in *Tx) error {
					if err := e.stmt(in, EnginePostgres); !errors.Is(err, errSavepoints) || !errors.Is(err, ErrTxAborted) {
						t.Errorf("a statement: %v", err)
					}
					TxSQL(in) // the transaction is lost: nothing more is sent
					if err := in.tc.materialize(context.Background()); !errors.Is(err, ErrTxAborted) {
						t.Errorf("a savepoint after the failure: %v", err)
					}
					return nil
				})
			})
			if got := e.drv.entries(); !slices.Equal(got, []string{"BEGIN", sp1}) {
				t.Errorf("sent %v", got)
			}
		}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newLogEnv(t, &logDriver{rows: int64(1)})
			err := e.inTx(func(tx *Tx) error { c.script(t, e, tx); return nil })
			if c.want == nil { // the transaction is lost, or can only be rolled back: nothing is committed
				if !errors.Is(err, ErrTxRollbackOnly) || slices.Contains(e.drv.entries(), "COMMIT") {
					t.Errorf("outer: %v, sent %v", err, e.drv.entries())
				}
				return
			}
			must(t, err)
			e.wantLog(append(append([]string{"BEGIN"}, c.want...), "COMMIT")...)
		})
	}
}

// A transaction the caller began takes nested transactions too: each releases its savepoint at once, and
// sqlgen neither commits nor rolls the transaction back.
func TestNestedTransactionOnAJoinedTransaction(t *testing.T) {
	t.Parallel()
	e := newLogEnv(t, &logDriver{})
	sqlTx, err := e.db.db.Begin()
	must(t, err)
	tx := JoinTx(&e.db, sqlTx)
	must(t, e.write(&tx, nil))
	if err := e.write(&tx, errApp); err != errApp {
		t.Errorf("err = %v", err)
	}
	must(t, e.stmt(&tx, EnginePostgres), TxClose(&tx), sqlTx.Commit())
	e.wantLog("BEGIN", sp1, "stmt", rel1, "SAVEPOINT sqlgen_sp1_2", "stmt", "ROLLBACK TO SAVEPOINT sqlgen_sp1_2",
		"RELEASE SAVEPOINT sqlgen_sp1_2", "stmt", "COMMIT")
}

// Failures that end the whole transaction: nothing more is sent in it, every level refuses, and only the root
// InTx runs it all again.
func TestNestedTransactionFailuresThatEndTheTransaction(t *testing.T) {
	t.Parallel()
	lost := &mockNetError{msg: "connection reset"}
	for name, c := range map[string]struct {
		failOn string
		err    error
		want   []string // per attempt
		retry  bool
	}{
		"serialization failure":    {"stmt", pgSerialize, []string{"BEGIN", sp1, "SAVEPOINT sqlgen_sp2_2", "stmt", "ROLLBACK"}, true},
		"lost connection":          {"stmt", lost, []string{"BEGIN", sp1, "SAVEPOINT sqlgen_sp2_2", "stmt", "ROLLBACK"}, true},
		"SAVEPOINT fails":          {"SAVEPOINT sqlgen_sp2", errSavepoints, []string{"BEGIN", sp1, "SAVEPOINT sqlgen_sp2_2", "ROLLBACK"}, false},
		"ROLLBACK TO fails":        {"ROLLBACK TO", errSavepoints, []string{"BEGIN", sp1, "SAVEPOINT sqlgen_sp2_2", "stmt", "ROLLBACK TO SAVEPOINT sqlgen_sp2_2", "ROLLBACK"}, false},
		"ROLLBACK TO is transient": {"ROLLBACK TO", pgSerialize, []string{"BEGIN", sp1, "SAVEPOINT sqlgen_sp2_2", "stmt", "ROLLBACK TO SAVEPOINT sqlgen_sp2_2", "ROLLBACK"}, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			drv := &logDriver{}
			e := newLogEnv(t, drv)
			drv.failOn(c.failOn, c.err)
			attempts := 0
			err := e.inTx(func(tx *Tx) error {
				if attempts++; attempts > 1 {
					drv.failOn("none", nil)
				}
				err := e.nested(tx, func(mid *Tx) error {
					err := e.nested(mid, func(in *Tx) error {
						if err := e.stmt(in, EnginePostgres); err != nil {
							return err
						}
						if attempts == 1 {
							return errApp // makes the savepoint statements of the failing cases run
						}
						return nil
					})
					if attempts == 1 {
						if !errors.Is(err, ErrTxAborted) || !errors.Is(err, c.err) {
							t.Errorf("the failing level: %v", err)
						}
						if serr := e.stmt(mid, EnginePostgres); !errors.Is(serr, ErrTxAborted) {
							t.Errorf("a statement around it: %v", serr)
						}
						if ierr := e.nested(mid, func(*Tx) error { t.Error("ran"); return nil }); !errors.Is(ierr, ErrTxAborted) {
							t.Errorf("another nested transaction: %v", ierr)
						}
						return nil // swallowed
					}
					return err
				})
				if attempts == 1 && !errors.Is(err, ErrTxAborted) {
					t.Errorf("the level around it: %v", err)
				}
				return nil // swallowed
			}, scopeTestRetry...)
			if c.retry {
				must(t, err)
				second := []string{"BEGIN", "SAVEPOINT sqlgen_sp1_1", "SAVEPOINT sqlgen_sp2_2", "stmt", "COMMIT"}
				e.wantLog(append(slices.Clone(c.want), second...)...)
				return
			}
			if !errors.Is(err, ErrTxAborted) || !errors.Is(err, c.err) || attempts != 1 {
				t.Errorf("InTx: %v after %d attempts", err, attempts)
			}
			e.wantLog(c.want...)
		})
	}
}

// The error of a nested InTx once the transaction is aborted matches ErrTxAborted and reaches both the cause and
// what the callback returned.
func TestNestedInTxErrorAfterAnAbort(t *testing.T) {
	t.Parallel()
	for name, returned := range map[string]func(statement error) error{
		"nothing":                          func(error) error { return nil },
		"the statement":                    func(err error) error { return err },
		"wrapping it":                      func(err error) error { return fmt.Errorf("transfer: %w", err) },
		"another":                          func(error) error { return errApp },
		"the abort of another transaction": func(error) error { return &TxFailedError{Cause: errApp, Aborted: true} },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newLogEnv(t, &logDriver{})
			e.drv.failOn("stmt", pgSerialize)
			var own error
			err := e.inTx(func(tx *Tx) error {
				err := e.nested(tx, func(in *Tx) error { own = returned(e.stmt(in, EnginePostgres)); return own })
				if !errors.Is(err, ErrTxAborted) || !errors.Is(err, pgSerialize) || own != nil && !errors.Is(err, own) {
					t.Errorf("nested InTx: %v, the callback returned %v", err, own)
				}
				return err
			})
			if !errors.Is(err, ErrTxAborted) {
				t.Errorf("InTx: %v", err)
			}
		})
	}
}

// A statement canceled before its level sent anything fails that level only, whether or not the level around it
// has its savepoint yet.
func TestNestedTransactionCanceledFirstStatement(t *testing.T) {
	t.Parallel()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	for name, c := range map[string]struct {
		aroundSent bool
		want       []string
	}{
		"nothing sent around it":    {false, []string{"BEGIN", sp1, "stmt", "COMMIT"}},
		"the one around it started": {true, []string{"BEGIN", sp1, "stmt", "stmt", "COMMIT"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newLogEnv(t, &logDriver{})
			must(t, e.inTx(func(tx *Tx) error {
				return e.nested(tx, func(mid *Tx) error {
					if c.aroundSent {
						must(t, e.stmt(mid, EnginePostgres))
					}
					err := e.nested(mid, func(in *Tx) error {
						_, err := in.cache.Exec(canceled, in.db, in.tc, false, MakeVariantKey(7, 0, 0, 0), 7, 0, 0, nil, DialectDollar, stepDesc, &RenderInput{})
						return err
					})
					if !errors.Is(err, context.Canceled) {
						t.Errorf("the nested InTx: %v", err)
					}
					return e.stmt(mid, EnginePostgres)
				})
			}))
			e.wantLog(c.want...)
		})
	}
}

// A level admits work only while no nested transaction is open in it, and a nested transaction starts only when
// nothing is under way.
func TestNestedTransactionAdmission(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		script func(t *testing.T, e *logEnv, tx *Tx)
		doomed bool
	}{
		"a statement on the level around it is refused": {func(t *testing.T, e *logEnv, tx *Tx) {
			must(t, e.nested(tx, func(*Tx) error {
				if err := e.stmt(tx, EnginePostgres); !errors.Is(err, ErrInvalidArgument) {
					t.Errorf("statement: %v", err)
				}
				if err := e.nested(tx, func(*Tx) error { t.Error("ran"); return nil }); !errors.Is(err, ErrInvalidArgument) {
					t.Errorf("InTx: %v", err)
				}
				return nil
			}))
		}, false},
		"a Run on the level around it fails that level": {func(t *testing.T, e *logEnv, tx *Tx) {
			err := e.nested(tx, func(*Tx) error {
				if err := e.run(tx); !errors.Is(err, ErrInvalidArgument) {
					t.Errorf("Run: %v", err)
				}
				return nil
			})
			if !errors.Is(err, ErrTxRollbackOnly) {
				t.Errorf("the nested InTx, the level around it being doomed: %v", err)
			}
		}, true},
		"not during a Run": {func(t *testing.T, e *logEnv, tx *Tx) {
			must(t, TxRun(context.Background(), tx, func(p *Pipeline) {
				if err := e.nested(tx, func(*Tx) error { t.Error("ran"); return nil }); !errors.Is(err, ErrInvalidArgument) {
					t.Errorf("InTx: %v", err)
				}
				twoOps(p)
			}))
		}, false},
		"not while rows are being read": {func(t *testing.T, e *logEnv, tx *Tx) {
			rows := BeginParts(tx.tc, true)
			if err := e.nested(tx, func(*Tx) error { t.Error("ran"); return nil }); !errors.Is(err, ErrInvalidArgument) {
				t.Errorf("InTx: %v", err)
			}
			rows.End()
			must(t, e.write(tx, nil))
		}, false},
		"rows not read when it ends doom the transaction": {func(t *testing.T, e *logEnv, tx *Tx) {
			var rows Parts
			err := e.nested(tx, func(in *Tx) error { rows = BeginParts(in.tc, true); return e.stmt(in, EnginePostgres) })
			rows.End()
			if !errors.Is(err, ErrTxRollbackOnly) || !errors.Is(err, sql.ErrTxDone) {
				t.Errorf("InTx: %v", err)
			}
		}, true},
		"the Tx expires with its callback": {func(t *testing.T, e *logEnv, tx *Tx) {
			var kept Tx
			must(t, e.nested(tx, func(in *Tx) error { kept = *in; return nil }))
			if err := e.stmt(&kept, EnginePostgres); !errors.Is(err, sql.ErrTxDone) {
				t.Errorf("statement: %v", err)
			}
			if err := e.run(&kept); !errors.Is(err, sql.ErrTxDone) {
				t.Errorf("Run: %v", err)
			}
			if err := TxClose(&kept); !errors.Is(err, ErrInvalidArgument) {
				t.Errorf("Close: %v", err)
			}
		}, false},
		"depth is bounded": {func(t *testing.T, e *logEnv, tx *Tx) {
			depth := 0
			var deeper func(tx *Tx) error
			deeper = func(tx *Tx) error { depth++; return e.nested(tx, deeper) }
			if err := deeper(tx); !errors.Is(err, ErrInvalidArgument) || depth != maxNesting+1 {
				t.Errorf("InTx: %v at depth %d", err, depth)
			}
		}, false},
		"left through Goexit": {func(t *testing.T, e *logEnv, tx *Tx) {
			done := make(chan struct{})
			go func() {
				defer close(done)
				_ = e.nested(tx, func(*Tx) error { stdruntime.Goexit(); return nil })
			}()
			<-done
		}, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newLogEnv(t, &logDriver{})
			err := e.inTx(func(tx *Tx) error { c.script(t, e, tx); return nil })
			committed := slices.Contains(e.drv.entries(), "COMMIT")
			if c.doomed != errors.Is(err, ErrTxRollbackOnly) || c.doomed == committed || !c.doomed && err != nil {
				t.Errorf("InTx: %v, committed %v", err, committed)
			}
		})
	}
}

// A nested transaction that runs when the transaction's callback returns: what it had not sent is refused and
// nothing is committed, and one whose savepoint is being settled is waited for.
func TestTransactionEndsAroundANestedTransaction(t *testing.T) {
	t.Parallel()
	e := newLogEnv(t, &logDriver{})
	inside, ended := make(chan struct{}), make(chan struct{})
	result := make(chan error, 1)
	err := e.inTx(func(tx *Tx) error {
		go func() {
			result <- e.nested(tx, func(*Tx) error { close(inside); <-ended; return nil })
		}()
		<-inside
		return nil
	})
	close(ended)
	if !errors.Is(err, ErrTxRollbackOnly) || !errors.Is(err, sql.ErrTxDone) {
		t.Errorf("InTx: %v", err)
	}
	if err := <-result; !errors.Is(err, sql.ErrTxDone) {
		t.Errorf("the nested InTx: %v", err)
	}
	e.wantLog("BEGIN", "ROLLBACK")
}

// A COMMIT whose outcome is unknown stays unknown, whatever was nested in the transaction.
func TestNestedTransactionCommitOutcomeUnknown(t *testing.T) {
	t.Parallel()
	e := newLogEnv(t, &logDriver{})
	e.drv.failOn("COMMIT", &mockNetError{msg: "connection reset"})
	attempts := 0
	err := e.inTx(func(tx *Tx) error { attempts++; return e.write(tx, nil) }, scopeTestRetry...)
	if !errors.Is(err, ErrCommitOutcomeUnknown) || attempts != 1 {
		t.Errorf("InTx: %v after %d attempts", err, attempts)
	}
}

// Pipelines of nested transactions: the savepoint statements travel in front of the batch where the connection
// takes them, and ahead of it on their own where it does not.
func TestNestedTransactionPipelines(t *testing.T) {
	t.Parallel()
	runs := func(t *testing.T, e *logEnv, tx *Tx) {
		must(t,
			e.nested(tx, e.run),
			e.nested(tx, func(mid *Tx) error { return e.nested(mid, e.run) }),
			e.run(tx),
			e.run(tx))
		if err := e.nested(tx, func(in *Tx) error { must(t, e.run(in), e.run(in)); return errApp }); err != errApp {
			t.Errorf("err = %v", err)
		}
		must(t, e.run(tx))
	}
	for name, c := range map[string]struct {
		drv  *logDriver
		want []string
	}{
		"with a preamble": {&logDriver{wire: 2}, []string{
			"batch after " + sp1,
			"batch after " + rel1 + "; SAVEPOINT sqlgen_sp1_2; SAVEPOINT sqlgen_sp2_3",
			"batch after RELEASE SAVEPOINT sqlgen_sp1_2",
			"batch",
			"batch after SAVEPOINT sqlgen_sp1_4",
			"batch",
			"ROLLBACK TO SAVEPOINT sqlgen_sp1_4",
			"batch after RELEASE SAVEPOINT sqlgen_sp1_4",
		}},
		"without": {&logDriver{wire: 1}, []string{
			sp1, "batch",
			"SAVEPOINT sqlgen_sp1_2", "SAVEPOINT sqlgen_sp2_3", "batch",
			"batch",
			"batch",
			"SAVEPOINT sqlgen_sp1_4", "batch", "batch",
			"ROLLBACK TO SAVEPOINT sqlgen_sp1_4",
			"batch",
		}},
		// the savepoints are in effect behind a declined batch: none is sent again
		"declined behind a preamble": {&logDriver{wire: 2, declines: true}, []string{
			"declined batch after " + sp1, "stmt", "stmt",
			"declined batch after " + rel1 + "; SAVEPOINT sqlgen_sp1_2; SAVEPOINT sqlgen_sp2_3", "stmt", "stmt",
			"declined batch after RELEASE SAVEPOINT sqlgen_sp1_2", "stmt", "stmt",
			"declined batch", "stmt", "stmt",
			"declined batch after SAVEPOINT sqlgen_sp1_4", "stmt", "stmt",
			"declined batch", "stmt", "stmt",
			"ROLLBACK TO SAVEPOINT sqlgen_sp1_4",
			"declined batch after RELEASE SAVEPOINT sqlgen_sp1_4", "stmt", "stmt",
		}},
		"no wire": {&logDriver{}, []string{
			sp1, "stmt", "stmt",
			"SAVEPOINT sqlgen_sp1_2", "SAVEPOINT sqlgen_sp2_3", "stmt", "stmt",
			"stmt", "stmt", "stmt", "stmt",
			"SAVEPOINT sqlgen_sp1_4", "stmt", "stmt", "stmt", "stmt",
			"ROLLBACK TO SAVEPOINT sqlgen_sp1_4",
			"stmt", "stmt",
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newLogEnv(t, c.drv)
			must(t, e.inTx(func(tx *Tx) error { runs(t, e, tx); return nil }))
			e.wantLog(append(append([]string{"BEGIN"}, c.want...), "COMMIT")...)
		})
	}
}

// What the driver reports of a preamble is what the transaction goes by.
func TestNestedTransactionPreambleFailures(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		preamble func(pre *Preamble) error
		lost     bool
	}{
		"nothing sent":                         {func(*Preamble) error { return errApp }, false},
		"sent, the savepoint did not complete": {func(pre *Preamble) error { pre.Sent = true; return pgUnique }, true},
		"sent, the driver reports nonsense":    {func(pre *Preamble) error { pre.Sent = true; pre.Done = -1; return errApp }, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newLogEnv(t, &logDriver{wire: 2, preamble: c.preamble})
			err := e.inTx(func(tx *Tx) error {
				if err := e.nested(tx, e.run); err == nil || c.lost != errors.Is(err, ErrTxAborted) {
					t.Errorf("nested: %v", err)
				}
				if c.lost {
					return nil
				}
				return e.stmt(tx, EnginePostgres)
			})
			if c.lost != errors.Is(err, ErrTxAborted) || !c.lost && err != nil {
				t.Errorf("InTx: %v", err)
			}
			want := []string{"BEGIN", "batch after " + sp1, "stmt", "COMMIT"}
			if c.lost {
				want = []string{"BEGIN", "batch after " + sp1, "ROLLBACK"}
			}
			e.wantLog(want...)
		})
	}
}

// failureRule is a statement failure, and whether the transaction can go on behind it.
type failureRule struct {
	engine Engine
	err    error
	// timeout is what the server answers about innodb_rollback_on_timeout, begin what SQLite's BEGIN probe gets.
	timeout driver.Value
	begin   error
	// level: the level the statement ran in takes nothing more; whole: nor does the transaction around it
	level, whole bool
}

func failureRules() map[string]failureRule {
	state := func(s string) error { return &mockError{msg: "server error", sqlState: s} }
	text := func(s string) error { return errors.New(s) }
	inTx := text("cannot start a transaction within a transaction")
	rules := map[string]failureRule{}
	add := func(engine Engine, name string, r failureRule) {
		r.engine = engine
		rules[fmt.Sprintf("%d/%s", engine, name)] = r
	}
	for _, engine := range []Engine{EnginePostgres, EngineCockroachDB} {
		for name, r := range map[string]failureRule{
			"unique violation":              {err: state("23505"), level: true},
			"lock not available":            {err: state("55P03"), level: true},
			"serialization failure":         {err: state("40001"), level: true, whole: true},
			"deadlock":                      {err: state("40P01"), level: true, whole: true},
			"statement completion unknown":  {err: state("40003"), level: true, whole: true},
			"backend terminated":            {err: state("57P01"), level: true, whole: true},
			"idle in transaction timeout":   {err: state("25P03"), level: true, whole: true},
			"message of a restart":          {err: text("restart transaction: TransactionRetryWithProtoRefreshError"), level: true, whole: true},
			"message of a deadlock":         {err: text("ERROR: deadlock detected"), level: true, whole: true},
			"message of a serialization":    {err: text("could not serialize access due to concurrent update"), level: true, whole: true},
			"message with the state":        {err: text("failed (SQLSTATE 40001)"), level: true, whole: true},
			"message of some other failure": {err: text("duplicate key value")},
			// CockroachDB cannot always roll back to a savepoint behind a canceled statement
			"query canceled": {err: state("57014"), level: true, whole: engine == EngineCockroachDB},
		} {
			add(engine, name, r)
		}
	}
	for _, engine := range []Engine{EngineMySQL, EngineMariaDB} {
		for number, gone := range map[uint16]bool{1062: false, 1317: false, 3024: false, 1213: true, 1206: true, 1614: true, 1020: true, 9007: true, 8022: true, 8028: true} {
			add(engine, fmt.Sprint("error ", number), failureRule{err: numberedError(number), level: gone, whole: gone})
		}
		add(engine, "lock wait timeout", failureRule{err: numberedError(1205), timeout: "0"})
		add(engine, "lock wait timeout that rolls back", failureRule{err: numberedError(1205), timeout: "1", level: true, whole: true})
		add(engine, "lock wait timeout, setting unknown", failureRule{err: numberedError(1205), level: true, whole: true})
		// the data a server error quotes says nothing about the transaction: the number does
		for _, data := range []string{"please restart transaction", "deadlock detected", "SQLSTATE 40001", "could not serialize access"} {
			msg := "Error 1062 (23000): Duplicate entry '" + data + "' for key 't.PRIMARY'"
			add(engine, "duplicate key quoting "+data, failureRule{err: text(msg)})
			add(engine, "numbered duplicate key quoting "+data, failureRule{err: quotingError{1062, msg}})
		}
	}
	for _, engine := range []Engine{EnginePostgres, EngineCockroachDB, EngineMySQL, EngineMariaDB, EngineSQLite, 0} {
		// go-sql-driver's and pgx's errors for a connection that is gone carry nothing but their text
		for i, err := range []error{driver.ErrBadConn, io.ErrUnexpectedEOF, &mockNetError{msg: "reset"}, text("invalid connection"), fmt.Errorf("commit: %w", text("conn closed"))} {
			add(engine, fmt.Sprint("lost connection ", i), failureRule{err: err, level: true, whole: true})
		}
		if engine != EngineSQLite && engine != 0 {
			add(engine, "a message that only quotes a lost connection", failureRule{err: text("duplicate key value 'conn closed'")})
		}
		// a context error says nothing a server engine would act on; SQLite is asked
		if engine != EngineSQLite {
			add(engine, "canceled", failureRule{err: context.Canceled})
		}
	}
	// a descriptor that names no engine: whatever the database says, nothing is known of what is left
	for name, err := range map[string]error{
		"unique violation":                            state("23505"),
		"duplicate key":                               numberedError(1062),
		"message of no meaning":                       text("duplicate key value"),
		"message of a serialization quoting a number": text("could not serialize access while updating Error 1062 records"),
	} {
		add(0, name, failureRule{err: err, level: true, whole: true})
	}
	add(EngineSQLite, "constraint", failureRule{err: text("constraint failed"), begin: inTx})
	add(EngineSQLite, "constraint that rolls back", failureRule{err: text("constraint failed"), level: true, whole: true})
	add(EngineSQLite, "busy", failureRule{err: text("database is locked"), begin: inTx})
	add(EngineSQLite, "canceled", failureRule{err: context.Canceled, begin: inTx})
	add(EngineSQLite, "canceled, rolling back", failureRule{err: context.Canceled, level: true, whole: true})
	return rules
}

// quotingError is a MySQL driver's error: a number, and a text that quotes the row.
type quotingError struct {
	number uint16
	text   string
}

func (e quotingError) Error() string  { return e.text }
func (e quotingError) Number() uint16 { return e.number }

// A connection lost ahead of the COMMIT loses the transaction, and nothing of it is kept: a retry policy runs it
// again, whether a statement of the transaction itself or of a nested one found out.
func TestConnectionLostAheadOfTheCommitIsRetried(t *testing.T) {
	t.Parallel()
	for name, lost := range map[string]error{
		"driver.ErrBadConn":            driver.ErrBadConn,
		"io.ErrUnexpectedEOF":          io.ErrUnexpectedEOF,
		"a net.Error":                  &mockNetError{msg: "reset"},
		"go-sql-driver's invalid conn": errors.New("invalid connection"),
		"pgx's conn closed":            fmt.Errorf("receive message failed: %w", errors.New("conn closed")),
	} {
		for _, nested := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, nested %v", name, nested), func(t *testing.T) {
				t.Parallel()
				drv := &logDriver{}
				e := newLogEnv(t, drv)
				drv.failOn("stmt", lost)
				attempts := 0
				err := e.inTx(func(tx *Tx) error {
					if attempts++; attempts > 1 {
						drv.failOn("none", nil)
					}
					if nested {
						return e.nested(tx, func(in *Tx) error { return e.stmt(in, EngineMySQL) })
					}
					return e.stmt(tx, EngineMySQL)
				}, scopeTestRetry...)
				commits := 0
				for _, sent := range drv.entries() {
					if sent == "COMMIT" {
						commits++
					}
				}
				if err != nil || attempts != 2 || commits != 1 {
					t.Errorf("InTx %v after %d attempts, %d COMMITs: want a second attempt that commits", err, attempts, commits)
				}
			})
		}
	}
}

// One rule for every level: what a failed statement leaves of the transaction it ran in, per engine, is what it
// leaves of a nested one; only where a savepoint can undo it does the level around a nested one go on.
func TestStatementFailureIsOneRuleForEveryLevel(t *testing.T) {
	t.Parallel()
	for name, r := range failureRules() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for _, nested := range []bool{false, true} {
				drv := &logDriver{rows: r.timeout}
				e := newLogEnv(t, drv)
				sqlTx, err := e.db.db.Begin()
				must(t, err)
				defer func() { _ = sqlTx.Rollback() }()
				tx := JoinTx(&e.db, sqlTx)
				defer func() { _ = TxClose(&tx) }()
				drv.mu.Lock()
				drv.fail = func(entry string) error {
					switch {
					case entry == "stmt" && !slices.Contains(drv.log[:len(drv.log)-1], "stmt"):
						return r.err
					case entry == "BEGIN":
						return r.begin
					case strings.HasPrefix(entry, "SELECT") && r.timeout == nil:
						return errApp
					}
					return nil
				}
				drv.mu.Unlock()
				var own error
				script := func(level *Tx) error {
					if err := e.stmt(level, r.engine); !errors.Is(err, r.err) {
						t.Errorf("nested %v: the statement: %v", nested, err)
					}
					own = e.stmt(level, r.engine) // the callback goes on
					return nil
				}
				if !nested {
					must(t, script(&tx))
				} else {
					err = e.nested(&tx, script)
				}
				doomed := r.level
				if (own != nil) != doomed || doomed && errors.Is(own, ErrTxAborted) != (r.whole || !nested) {
					t.Errorf("nested %v: the statement behind the failure: %v", nested, own)
				}
				if !nested {
					continue
				}
				var failed *TxFailedError
				switch {
				case !r.level && err != nil:
					t.Errorf("the nested InTx that went on: %v", err)
				case r.level && (!errors.As(err, &failed) || failed.Aborted != r.whole || !errors.Is(err, r.err)):
					t.Errorf("the nested InTx: %v, want one that is aborted: %v", err, r.whole)
				}
				if around := e.stmt(&tx, r.engine); (around != nil) != r.whole {
					t.Errorf("the level around it: %v", around)
				}
				sent := drv.entries()
				kept := slices.Contains(sent, rel1) && !slices.Contains(sent, rb1)
				undone := slices.Contains(sent, rb1)
				if kept != !r.level || undone != (r.level && !r.whole) {
					t.Errorf("sent %v", sent)
				}
			}
		})
	}
}

// A panic out of the driver while a savepoint statement runs leaves the transaction's state unknown: it is
// doomed, nothing more is sent in it but the ROLLBACK, and nothing of the nested transaction stays held, so
// that the transaction ends at once.
func TestDriverPanicOnASavepointStatement(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		wire   int
		on     string // the statement that panics
		script func(e *logEnv, tx *Tx)
	}{
		"ROLLBACK TO": {on: "ROLLBACK TO", script: func(e *logEnv, tx *Tx) { _ = e.write(tx, errApp) }},
		"ROLLBACK TO two deep": {on: "ROLLBACK TO", script: func(e *logEnv, tx *Tx) {
			_ = e.nested(tx, func(mid *Tx) error { return e.write(mid, errApp) })
		}},
		"ROLLBACK TO behind a panic of the callback": {on: "ROLLBACK TO", script: func(e *logEnv, tx *Tx) {
			_ = e.nested(tx, func(in *Tx) error { must(e.t, e.stmt(in, EnginePostgres)); panic(errApp) })
		}},
		"ROLLBACK TO of a nested PipelineTx": {wire: 1, on: "ROLLBACK TO", script: func(e *logEnv, tx *Tx) {
			e.drv.mu.Lock()
			fail := e.drv.fail
			e.drv.fail = func(entry string) error {
				if entry == "batch" {
					return errApp
				}
				return fail(entry)
			}
			e.drv.mu.Unlock()
			_ = RunPipelineTx(e.ctx, tx.db, tx.cache, tx.tc, false, EnginePostgres, nil, nil, func(p *Pipeline) error { twoOps(p); return nil })
		}},
		"RELEASE":                        {on: "RELEASE", script: func(e *logEnv, tx *Tx) { TxSQL(tx); _ = e.write(tx, nil) }},
		"SAVEPOINT ahead of a statement": {on: "SAVEPOINT", script: func(e *logEnv, tx *Tx) { _ = e.write(tx, nil) }},
		"SAVEPOINT for the holder of the *sql.Tx": {on: "SAVEPOINT", script: func(e *logEnv, tx *Tx) {
			_ = e.nested(tx, func(in *Tx) error { TxSQL(in); return nil })
		}},
		"a pipeline batch with savepoint statements ahead, before the driver reported them": {wire: 2, on: "none", script: func(e *logEnv, tx *Tx) {
			e.drv.preamble = func(*Preamble) error { panic("the driver panics") }
			_ = e.nested(tx, func(in *Tx) error { return e.run(in) })
		}},
		"the RELEASE of the savepoints owed": {on: "RELEASE", script: func(e *logEnv, tx *Tx) {
			for range maxOwed + 1 {
				must(e.t, e.write(tx, nil))
			}
		}},
	} {
		for _, join := range []bool{false, true} {
			t.Run(fmt.Sprint(name, " join ", join), func(t *testing.T) {
				t.Parallel()
				drv := &logDriver{wire: c.wire}
				e := newLogEnv(t, drv)
				drv.fail = func(entry string) error {
					if strings.HasPrefix(entry, c.on) {
						panic("the driver panics")
					}
					return nil
				}
				// should something stay held, whatever ends the level around it waits: the context of every
				// transaction, nested ones included, bounds that, and its end fails the test
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				e.ctx = ctx
				script := func(tx *Tx) {
					func() {
						defer func() {
							if r := recover(); r != "the driver panics" {
								t.Errorf("recovered %v", r)
							}
						}()
						c.script(e, tx)
					}()
					if tx.tc.scope.busy() || tx.tc.scope.innermost() != tx.tc.scope {
						t.Errorf("held behind the panic: work %v, a nested level %v", tx.tc.scope.busy(), tx.tc.scope.innermost() != tx.tc.scope)
					}
					sent := len(drv.entries())
					if err := e.stmt(tx, EnginePostgres); !errors.Is(err, ErrTxAborted) {
						t.Errorf("a statement behind the panic: %v", err)
					}
					if err := e.nested(tx, func(*Tx) error { t.Error("ran"); return nil }); !errors.Is(err, ErrTxAborted) {
						t.Errorf("a nested transaction behind the panic: %v", err)
					}
					if got := drv.entries()[sent:]; len(got) != 0 {
						t.Errorf("sent behind the panic: %v", got)
					}
				}
				if join {
					sqlTx, err := e.db.db.BeginTx(ctx, nil)
					must(t, err)
					tx := JoinTx(&e.db, sqlTx)
					script(&tx)
					if err := ctx.Err(); err != nil { // which has rolled sqlTx back
						t.Fatalf("a nested transaction waited for what the panic left held: %v", err)
					}
					must(t, TxClose(&tx), sqlTx.Rollback())
				} else if err := e.inTx(func(tx *Tx) error { script(tx); return nil }); !errors.Is(err, ErrTxAborted) || ctx.Err() != nil {
					t.Errorf("InTx: %v, its context: %v", err, ctx.Err())
				}
				if sent := drv.entries(); sent[len(sent)-1] != "ROLLBACK" {
					t.Errorf("sent %v", sent)
				}
			})
		}
	}
}

// A connection that takes no preamble, and a SAVEPOINT that fails ahead of the batch: nothing more is sent.
// A SAVEPOINT that fails ahead of the first statement of a nested transaction, however that one is run, ends
// the transaction: the statement is not sent.
func TestNestedTransactionSavepointFailsAheadOfAStatement(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		wire int
		run  func(e *logEnv, tx *Tx) error
	}{
		"a pipeline run":     {run: (*logEnv).run},
		"one in a batch":     {wire: 1, run: (*logEnv).run},
		"a statement":        {run: func(e *logEnv, tx *Tx) error { return stepExec(tx.cache, tx.db, tx.tc) }},
		"a query":            {run: func(e *logEnv, tx *Tx) error { return stepQuery(tx.cache, tx.db, tx.tc) }},
		"a single-row query": {run: func(e *logEnv, tx *Tx) error { return stepQueryRow(tx.cache, tx.db, tx.tc) }},
		"a query with column conditions": {run: func(e *logEnv, tx *Tx) error {
			p := NewPipeline(context.Background(), tx.db, tx.cache, tx.tc, false, EnginePostgres)
			op := &PipelineOp{Desc: stepDesc, Input: RenderInput{ColPreds: []ColPred{{SQL: "id > 1"}}}}
			_, _, err := p.querySeq(context.Background(), op)
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			drv := &logDriver{wire: c.wire}
			e := newLogEnv(t, drv)
			drv.failOn(sp1, errSavepoints)
			err := e.inTx(func(tx *Tx) error {
				nested := e.nested(tx, func(in *Tx) error { return c.run(e, in) })
				if !errors.Is(nested, errSavepoints) || !errors.Is(nested, ErrTxAborted) {
					t.Errorf("nested: %v", nested)
				}
				return nil
			})
			if !errors.Is(err, ErrTxAborted) {
				t.Errorf("InTx: %v", err)
			}
			e.wantLog("BEGIN", sp1, "ROLLBACK")
		})
	}
}

// The level of a nested transaction that is ending takes no savepoint for a holder of the *sql.Tx.
func TestNestedTransactionExposedWhileItEnds(t *testing.T) {
	t.Parallel()
	e := newLogEnv(t, &logDriver{})
	must(t, e.inTx(func(tx *Tx) error {
		return e.nested(tx, func(in *Tx) error {
			in.tc.scope.gate.state.Or(gateClosed) // as its close, with work still to wait for
			_ = TxSQL(tx)
			in.tc.scope.gate.state.And(^gateClosed)
			return nil
		})
	}))
	e.wantLog("BEGIN", "COMMIT")
}

// A driver that reports a batch as done without having completed what was to go ahead of it is not believed.
func TestNestedTransactionPreambleLeftOut(t *testing.T) {
	t.Parallel()
	pre := &Preamble{SQL: []string{sp1}, Sent: true, steps: make([]preambleStep, 1)}
	root := &txScope{}
	tree := &savepoints{}
	root.tree.Store(tree)
	tree.mu.Lock()
	pre.finish(root, nil)
	if f := root.failure.Load(); f == nil || !f.Aborted {
		t.Errorf("the transaction: %v", f)
	}
}

// Work of a nested transaction that is still under way when its callback returns cannot be rolled back to the
// savepoint: the error says that the whole transaction is aborted, so that whoever began it rolls it back, and
// nothing more is sent in it.
func TestNestedWorkLeftRunningAbortsTheTransaction(t *testing.T) {
	t.Parallel()
	for name, left := range map[string]func(t *testing.T, e *logEnv, tx *Tx) (err error, cleanup func()){
		"rows still to be read": func(t *testing.T, e *logEnv, tx *Tx) (error, func()) {
			var end func()
			err := e.nested(tx, func(in *Tx) error { end = e.readRows(in); return nil })
			return err, end
		},
		"rows still to be read, the callback failing": func(t *testing.T, e *logEnv, tx *Tx) (error, func()) {
			var end func()
			err := e.nested(tx, func(in *Tx) error { end = e.readRows(in); return errApp })
			if !errors.Is(err, errApp) {
				t.Errorf("the callback's error: %v", err)
			}
			return err, end
		},
		"a statement running when the context ends": func(t *testing.T, e *logEnv, tx *Tx) (error, func()) {
			ctx, cancel := context.WithCancel(context.Background())
			var level *TxStmtCache
			err := TxInTx(ctx, tx, func(in Tx) error {
				level = in.tc
				must(t, e.stmt(&in, EnginePostgres), level.enter()) // a statement that does not come back
				cancel()
				return nil
			})
			if !errors.Is(err, context.Canceled) {
				t.Errorf("the cause: %v", err)
			}
			return err, level.leave
		},
		"a nested transaction running in a goroutine": func(t *testing.T, e *logEnv, tx *Tx) (error, func()) {
			opened, release, ended := make(chan struct{}), make(chan struct{}), make(chan error, 1)
			err := e.nested(tx, func(mid *Tx) error {
				go func() {
					ended <- e.nested(mid, func(in *Tx) error {
						serr := e.stmt(in, EnginePostgres)
						close(opened)
						<-release
						return serr
					})
				}()
				if err := heldOrDone(opened, ended); err != nil {
					t.Error(err)
				}
				return nil
			})
			return err, func() {
				close(release)
				if inner := <-ended; !errors.Is(inner, ErrTxAborted) {
					t.Errorf("the nested transaction in the goroutine: %v", inner)
				}
			}
		},
	} {
		for _, join := range []bool{false, true} {
			t.Run(fmt.Sprint(name, " join ", join), func(t *testing.T) {
				t.Parallel()
				e := newLogEnv(t, &logDriver{rows: int64(1)})
				script := func(tx *Tx) {
					before := len(e.drv.entries())
					err, cleanup := left(t, e, tx)
					sent := len(e.drv.entries())
					if !errors.Is(err, ErrTxAborted) || !errors.Is(err, ErrTxRollbackOnly) {
						t.Errorf("the nested InTx: %v", err)
					}
					if serr := e.stmt(tx, EnginePostgres); !errors.Is(serr, ErrTxAborted) {
						t.Errorf("a statement behind it: %v", serr)
					}
					cleanup()
					if got := e.drv.entries()[sent:]; len(got) != 0 {
						t.Errorf("sent behind it: %v", got)
					}
					// nor while it ended: the nested transaction cannot be settled, and the connection may be busy
					for _, entry := range e.drv.entries()[before:] {
						if strings.HasPrefix(entry, "ROLLBACK") || strings.HasPrefix(entry, "RELEASE") || strings.HasPrefix(entry, "busy") {
							t.Errorf("sent into the work left running: %v", e.drv.entries()[before:])
							break
						}
					}
				}
				if join {
					sqlTx, err := e.db.db.Begin()
					must(t, err)
					tx := JoinTx(&e.db, sqlTx)
					script(&tx)
					must(t, TxClose(&tx), sqlTx.Rollback())
					return
				}
				if err := e.inTx(func(tx *Tx) error { script(tx); return nil }); !errors.Is(err, ErrTxAborted) {
					t.Errorf("InTx: %v", err)
				}
			})
		}
	}
}

// The level around a nested transaction ended while that one was ending: nothing is sent for it any more, and
// the transaction is aborted, which the nested one reports at any depth, whether or not it sent anything.
func TestNestedTransactionOutlivesTheOneAroundIt(t *testing.T) {
	t.Parallel()
	for _, deep := range []bool{false, true} {
		for _, sends := range []bool{false, true} {
			t.Run(fmt.Sprintf("in a nested one %v, sends %v", deep, sends), func(t *testing.T) {
				t.Parallel()
				e := newLogEnv(t, &logDriver{})
				sqlTx, err := e.db.db.Begin()
				must(t, err)
				defer func() { _ = sqlTx.Rollback() }()
				tx := JoinTx(&e.db, sqlTx)
				defer func() { _ = TxClose(&tx) }()
				endsAround := func(around *Tx) error {
					err := e.nested(around, func(in *Tx) error {
						if sends {
							must(t, e.stmt(in, EnginePostgres))
						}
						around.tc.scope.gate.state.Or(gateClosed) // as a close that has not yet found the level open
						return nil
					})
					if !errors.Is(err, sql.ErrTxDone) || !errors.Is(err, ErrTxAborted) {
						t.Errorf("the nested InTx: %v", err)
					}
					return err
				}
				want := []string{"BEGIN"}
				if deep {
					if err := e.nested(&tx, endsAround); !errors.Is(err, ErrTxAborted) {
						t.Errorf("the one around it: %v", err)
					}
					if sends {
						want = append(want, sp1, "SAVEPOINT sqlgen_sp2_2", "stmt")
					}
				} else {
					_ = endsAround(&tx)
					if sends {
						want = append(want, sp1, "stmt")
					}
				}
				if err := e.stmt(&tx, EnginePostgres); !errors.Is(err, ErrTxAborted) {
					t.Errorf("a statement behind it: %v", err)
				}
				e.wantLog(want...)
			})
		}
	}
}

// A statement of a level two deep, after the transaction's callback returned, is refused and leaves no trace of
// its admission.
func TestStatementDeepInAnEndedTransaction(t *testing.T) {
	t.Parallel()
	e := newLogEnv(t, &logDriver{})
	inside, ended := make(chan struct{}), make(chan struct{})
	result := make(chan error, 1)
	var scope *txScope
	err := e.inTx(func(tx *Tx) error {
		scope = tx.tc.scope
		go func() {
			result <- e.nested(tx, func(mid *Tx) error {
				return e.nested(mid, func(in *Tx) error {
					close(inside)
					<-ended
					return e.stmt(in, EnginePostgres)
				})
			})
		}()
		<-inside
		return nil
	})
	close(ended)
	if !errors.Is(err, ErrTxRollbackOnly) {
		t.Errorf("InTx: %v", err)
	}
	if err := <-result; !errors.Is(err, sql.ErrTxDone) || scope.busy() {
		t.Errorf("the nested InTx: %v, busy %v", err, scope.busy())
	}
	e.wantLog("BEGIN", "ROLLBACK")
}

// The transaction's handle of a prepared statement does not survive a failure in a nested transaction: it may
// have failed to be prepared, which database/sql remembers, while the transaction goes on.
func TestNestedTransactionForgetsFailedStatements(t *testing.T) {
	t.Parallel()
	drv := &logDriver{}
	sqlDB := sql.OpenDB(drv)
	t.Cleanup(func() { _ = sqlDB.Close() })
	d := OpenDB(sqlDB, []CacheOption{WithPrepared(true)})
	t.Cleanup(func() { _ = DBClose(&d) })
	prepared := func(tx *Tx) error {
		_, err := d.cache.Exec(context.Background(), sqlDB, tx.tc, true, MakeVariantKey(7, 0, 0, 0), 7, 0, 0, nil, DialectDollar, stepDesc, &RenderInput{})
		return err
	}
	for range 8 { // until the cache prepares it
		must(t, DBInTx(context.Background(), &d, nil, func(tx Tx) error { return prepared(&tx) }))
	}
	for name, run := range map[string]func(cache *StmtCache, db *sql.DB, tc *TxStmtCache) error{
		"Exec": func(_ *StmtCache, _ *sql.DB, tc *TxStmtCache) error {
			drv.failOn("none", nil)
			if err := prepared(&Tx{tc: tc}); err != nil {
				return err
			}
			if n := len(tc.stmts().byBase); n != 1 {
				t.Errorf("%d statement handles after a prepared statement, want 1", n)
			}
			drv.failOn("stmt", pgUnique)
			return prepared(&Tx{tc: tc})
		},
	} {
		t.Run(name, func(t *testing.T) {
			must(t, DBInTx(context.Background(), &d, nil, func(tx Tx) error {
				if err := TxInTx(context.Background(), &tx, func(in Tx) error { return run(d.cache, sqlDB, in.tc) }); !errors.Is(err, pgUnique) {
					t.Errorf("nested: %v", err)
				}
				drv.failOn("none", nil)
				if len(tx.tc.byBase) != 0 {
					t.Errorf("the transaction kept %d statement handles", len(tx.tc.byBase))
				}
				return prepared(&tx)
			}))
		})
	}
}

// A transaction keeps nothing of a statement it bound under a context that had ended: neither the handle, which
// may carry the context's error for good, nor its hold on the prepared statement.
func TestStatementBoundUnderAnEndedContext(t *testing.T) {
	t.Parallel()
	sqlDB := sql.OpenDB(&logDriver{})
	t.Cleanup(func() { _ = sqlDB.Close() })
	d := OpenDB(sqlDB, []CacheOption{WithPrepared(true)})
	t.Cleanup(func() { _ = DBClose(&d) })
	var ms *ManagedStmt
	for range 8 { // until the cache prepares it
		must(t, DBInTx(context.Background(), &d, nil, func(tx Tx) error {
			_, err := d.cache.Exec(context.Background(), sqlDB, tx.tc, true, MakeVariantKey(7, 0, 0, 0), 7, 0, 0, nil, DialectDollar, stepDesc, &RenderInput{})
			for held := range tx.tc.byBase {
				ms = held
			}
			return err
		}))
	}
	if ms == nil {
		t.Fatal("the statement was never prepared")
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	must(t, DBInTx(context.Background(), &d, nil, func(tx Tx) error {
		for range 3 {
			if _, err := tx.tc.stmtFromManaged(canceled, ms); err != nil {
				return err
			}
		}
		if held, kept := len(tx.tc.state.heldMS), len(tx.tc.byBase); held != 0 || kept != 0 {
			t.Errorf("the transaction holds %d statements and %d handles", held, kept)
		}
		return nil
	}))
}
