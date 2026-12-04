package rt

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
)

// logDriver is a database that records what reaches it: BEGIN, COMMIT and ROLLBACK, savepoint statements as
// they are, any other statement as "stmt", and a batch of a wire connection as "batch" with the savepoint
// statements sent in front of it.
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
	prepared atomic.Int64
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
	switch d.wire {
	case 1:
		return &logWireConn{logConn{d}}, nil
	case 2:
		return &logPreambleConn{logWireConn{logConn{d}}}, nil
	}
	return &logConn{d}, nil
}
func (d *logDriver) Driver() driver.Driver { return nil }

type logConn struct{ d *logDriver }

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
	if strings.HasPrefix(query, "UPDATE") {
		return "stmt"
	}
	return query
}

func (c *logConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(1), c.d.record(statementName(query))
}

func (c *logConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if err := c.d.record(statementName(query)); err != nil {
		return nil, err
	}
	return &logRows{value: c.d.rows}, nil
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

type logRows struct{ value driver.Value }

func (r *logRows) Columns() []string { return []string{"v"} }
func (r *logRows) Close() error      { return nil }
func (r *logRows) Next(dest []driver.Value) error {
	if r.value == nil {
		return io.EOF
	}
	dest[0], r.value = r.value, nil
	return nil
}

type logWireConn struct{ logConn }

func (c *logWireConn) ExecPipeline(_ context.Context, ops []PipelineOp) error {
	return c.batch("batch", ops)
}

func (c *logWireConn) batch(entry string, ops []PipelineOp) error {
	if c.d.declines {
		c.d.record("declined " + entry)
		return ErrWireNotApplicable
	}
	err := c.d.record(entry)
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
	pre.Sent, pre.Done = true, len(pre.SQL)
	return c.batch(entry, ops)
}

// logEnv is a runtime.DB on a logDriver.
type logEnv struct {
	t   testing.TB
	drv *logDriver
	db  DB
}

func newLogEnv(t testing.TB, drv *logDriver) *logEnv {
	t.Helper()
	sqlDB := sql.OpenDB(WrapConnector(drv))
	e := &logEnv{t: t, drv: drv, db: OpenDB(sqlDB, []CacheOption{WithPrepared(false)})}
	t.Cleanup(func() {
		_ = DBClose(&e.db)
		_ = sqlDB.Close()
	})
	return e
}

func (e *logEnv) inTx(fn func(tx *Tx) error, opts ...TxOption) error {
	return DBInTx(context.Background(), &e.db, opts, func(tx Tx) error { return fn(&tx) })
}

func (e *logEnv) nested(tx *Tx, fn func(tx *Tx) error) error {
	return TxInTx(context.Background(), tx, func(inner Tx) error { return fn(&inner) })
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
	return TxRun(context.Background(), tx, func(p *Pipeline) { twoOps(p) })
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
)

var (
	errApp        = errors.New("the application changed its mind")
	pgUnique      = &mockError{msg: "unique violation", sqlState: "23505"}
	pgSerialize   = &mockError{msg: "could not serialize access", sqlState: "40001"}
	errSavepoints = &mockError{msg: "no such savepoint", sqlState: "3B001"}
)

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
		"SQL() releases what was owed": {func(t *testing.T, e *logEnv, tx *Tx) {
			must(t, e.write(tx, nil))
			TxSQL(tx)
		}, []string{sp1, "stmt", rel1}},
		"SQL() of a level with a nested one open sends that one's savepoint": {func(t *testing.T, e *logEnv, tx *Tx) {
			must(t, e.write(tx, nil))
			if err := e.nested(tx, func(*Tx) error { _, err := TxSQL(tx).Exec("raw"); must(t, err); return errApp }); err != errApp {
				t.Errorf("err = %v", err)
			}
		}, []string{sp1, "stmt", "SAVEPOINT sqlgen_sp1_2", "raw", "ROLLBACK TO SAVEPOINT sqlgen_sp1_2", rel1}},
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
		"a canceled statement fails its level, which sent nothing": {func(t *testing.T, e *logEnv, tx *Tx) {
			ctx, cancel := context.WithCancel(context.Background())
			err := TxInTx(ctx, tx, func(in Tx) error {
				cancel()
				_, serr := in.cache.Exec(ctx, in.db, in.tc, false, MakeVariantKey(7, 0, 0, 0), 7, 0, 0, nil, DialectDollar, stepDesc, &RenderInput{})
				if !errors.Is(serr, context.Canceled) {
					t.Errorf("statement: %v", serr)
				}
				return nil
			})
			if !errors.Is(err, context.Canceled) || !errors.Is(err, ErrTxRollbackOnly) || errors.Is(err, ErrTxAborted) {
				t.Errorf("InTx: %v", err)
			}
			if err := TxInTx(ctx, tx, func(Tx) error { t.Error("ran"); return nil }); err != context.Canceled {
				t.Errorf("InTx under an ended context: %v", err)
			}
			must(t, e.stmt(tx, EnginePostgres))
		}, []string{"stmt"}},
		"a context that ended while the callback ran undoes it": {func(t *testing.T, e *logEnv, tx *Tx) {
			ctx, cancel := context.WithCancel(context.Background())
			err := TxInTx(ctx, tx, func(in Tx) error { must(t, e.stmt(&in, EnginePostgres)); cancel(); return nil })
			if err != context.Canceled {
				t.Errorf("InTx: %v", err)
			}
		}, []string{sp1, "stmt", rb1}},
		"a release refused behind the caller's own failure rolls the work back": {func(t *testing.T, e *logEnv, tx *Tx) {
			TxSQL(tx)
			e.drv.failOn("RELEASE SAVEPOINT sqlgen_sp1_1", pgUnique)
			if err := e.write(tx, nil); !errors.Is(err, pgUnique) || errors.Is(err, ErrTxRollbackOnly) {
				t.Errorf("InTx: %v", err)
			}
			must(t, e.stmt(tx, EnginePostgres))
		}, []string{sp1, "stmt", rel1, rb1, "stmt"}},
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
		"SQL() cannot release what is owed": {func(t *testing.T, e *logEnv, tx *Tx) {
			must(t, e.write(tx, nil))
			e.drv.failOn("RELEASE", errSavepoints)
			TxSQL(tx)
			if err := e.stmt(tx, EnginePostgres); !errors.Is(err, ErrTxAborted) || !errors.Is(err, errSavepoints) {
				t.Errorf("a statement: %v", err)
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
		"a statement canceled while it ran fails its level": {func(t *testing.T, e *logEnv, tx *Tx) {
			e.drv.failOn("stmt", context.Canceled)
			err := e.nested(tx, func(in *Tx) error { _ = e.stmt(in, EnginePostgres); return nil })
			if !errors.Is(err, context.Canceled) || !errors.Is(err, ErrTxRollbackOnly) || errors.Is(err, ErrTxAborted) {
				t.Errorf("InTx: %v", err)
			}
			e.drv.failOn("none", nil)
		}, []string{sp1, "stmt", rb1}},
		"work still under way when its context ends": {func(t *testing.T, e *logEnv, tx *Tx) {
			ctx, cancel := context.WithCancel(context.Background())
			var level *TxStmtCache
			err := TxInTx(ctx, tx, func(in Tx) error {
				level = in.tc
				must(t, e.stmt(&in, EnginePostgres), level.enter()) // a statement that never comes back
				cancel()
				return nil
			})
			level.leave()
			if !errors.Is(err, context.Canceled) {
				t.Errorf("InTx: %v", err)
			}
		}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newLogEnv(t, &logDriver{})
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

// Which failures of a nested transaction's statement end the whole transaction, per engine.
func TestNestedFailureClassification(t *testing.T) {
	t.Parallel()
	state := func(s string) error { return &mockError{msg: "server error", sqlState: s} }
	text := func(s string) error { return errors.New(s) }
	lost := []error{driver.ErrBadConn, io.ErrUnexpectedEOF, &mockNetError{msg: "reset"}}
	postgres := map[string]struct {
		err  error
		ends bool
	}{
		"unique violation":              {state("23505"), false},
		"lock not available":            {state("55P03"), false},
		"query canceled":                {state("57014"), false},
		"serialization failure":         {state("40001"), true},
		"deadlock":                      {state("40P01"), true},
		"statement completion unknown":  {state("40003"), true},
		"message of a restart":          {text("restart transaction: TransactionRetryWithProtoRefreshError"), true},
		"message of a deadlock":         {text("ERROR: deadlock detected"), true},
		"message of a serialization":    {text("could not serialize access due to concurrent update"), true},
		"message with the state":        {text("failed (SQLSTATE 40001)"), true},
		"message of some other failure": {text("duplicate key value"), false},
	}
	type probe struct {
		engine Engine
		err    error
		ends   bool
		// timeout is what the server answers about innodb_rollback_on_timeout, nil: the query fails.
		timeout driver.Value
		// begin answers SQLite's BEGIN probe.
		begin error
	}
	cases := map[string]probe{}
	for _, engine := range []Engine{EnginePostgres, EngineCockroachDB, 0} {
		for name, c := range postgres {
			cases[fmt.Sprintf("%d/%s", engine, name)] = probe{engine: engine, err: c.err, ends: c.ends}
		}
	}
	for _, engine := range []Engine{EngineMySQL, EngineMariaDB, 0} {
		for number, ends := range map[uint16]bool{1062: false, 1317: false, 3024: false, 1213: true, 1206: true, 1614: true, 1020: true, 9007: true, 8022: true, 8028: true} {
			cases[fmt.Sprintf("%d/error %d", engine, number)] = probe{engine: engine, err: numberedError(number), ends: ends}
		}
		cases[fmt.Sprint(engine, "/lock wait timeout")] = probe{engine: engine, err: numberedError(1205), timeout: "0"}
		cases[fmt.Sprint(engine, "/lock wait timeout that rolls back")] = probe{engine: engine, err: numberedError(1205), timeout: "1", ends: true}
		cases[fmt.Sprint(engine, "/lock wait timeout, setting unknown")] = probe{engine: engine, err: numberedError(1205), ends: true}
	}
	for _, engine := range []Engine{EnginePostgres, EngineCockroachDB, EngineMySQL, EngineMariaDB, EngineSQLite, 0} {
		for i, err := range lost {
			cases[fmt.Sprintf("%d/lost connection %d", engine, i)] = probe{engine: engine, err: err, ends: true}
		}
	}
	cases["sqlite/constraint"] = probe{engine: EngineSQLite, err: text("constraint failed"), begin: text("cannot start a transaction within a transaction")}
	cases["sqlite/constraint that rolls back"] = probe{engine: EngineSQLite, err: text("constraint failed"), ends: true}
	cases["sqlite/busy"] = probe{engine: EngineSQLite, err: text("database is locked"), begin: text("cannot start a transaction within a transaction")}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			drv := &logDriver{rows: c.timeout}
			e := newLogEnv(t, drv)
			sqlTx, err := e.db.db.Begin()
			must(t, err)
			defer func() { _ = sqlTx.Rollback() }()
			if c.begin != nil {
				drv.failOn("BEGIN", c.begin)
			}
			if c.err == numberedError(1205) && c.timeout == nil {
				drv.failOn("SELECT", errApp)
			}
			tx := JoinTx(&e.db, sqlTx)
			defer func() { _ = TxClose(&tx) }()
			var nested, around error
			err = e.nested(&tx, func(in *Tx) error {
				in.tc.Observe(c.engine, c.err)
				nested = in.tc.doomed()
				return nil
			})
			around = tx.tc.doomed()
			var failed *TxFailedError
			if !errors.As(nested, &failed) || failed.Aborted != c.ends || !errors.Is(nested, c.err) {
				t.Errorf("the nested transaction: %v, want one that is aborted: %v", nested, c.ends)
			}
			if c.ends != (around != nil) || c.ends != errors.Is(err, ErrTxAborted) {
				t.Errorf("the transaction around it: %v, InTx %v", around, err)
			}
		})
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

// The level around a nested transaction ended while that one was ending: nothing is sent for it any more.
func TestNestedTransactionOutlivesTheOneAroundIt(t *testing.T) {
	t.Parallel()
	e := newLogEnv(t, &logDriver{})
	sqlTx, err := e.db.db.Begin()
	must(t, err)
	defer func() { _ = sqlTx.Rollback() }()
	tx := JoinTx(&e.db, sqlTx)
	defer func() { _ = TxClose(&tx) }()
	err = e.nested(&tx, func(in *Tx) error {
		must(t, e.stmt(in, EnginePostgres))
		tx.tc.scope.gate.state.Or(gateClosed) // as a close that has not yet found the level open
		return nil
	})
	if !errors.Is(err, sql.ErrTxDone) {
		t.Errorf("InTx: %v", err)
	}
	e.wantLog("BEGIN", sp1, "stmt")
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
			if _, err := tx.tc.StmtFromManaged(canceled, ms); err != nil {
				return err
			}
		}
		if held, kept := len(tx.tc.state.heldMS), len(tx.tc.byBase); held != 0 || kept != 0 {
			t.Errorf("the transaction holds %d statements and %d handles", held, kept)
		}
		return nil
	}))
}
