package genrt

// The end of a transaction: the moment the callback of InTx returns, its scope admits nothing more, and what it
// had admitted (work of goroutines the callback did not wait for) is waited for before the transaction is
// committed or rolled back. Everything here waits on conditions: a statement that is blocked in the driver, and
// the end of the transaction that is seen to wait for it.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	stdruntime "runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// stepDriver is a database whose n-th statement can be held and made to fail.
type stepDriver struct {
	blockAt                   int64 // the statement (from 1) that waits for release; 0: none
	blockErr                  error // what it answers then
	entered, release          chan struct{}
	stmts, commits, rollbacks atomic.Int64
}

func newStepDB(t testing.TB, blockAt int64, blockErr error) (*stepDriver, *sql.DB) {
	d := &stepDriver{blockAt: blockAt, blockErr: blockErr, entered: make(chan struct{}), release: make(chan struct{})}
	db := sql.OpenDB(d)
	t.Cleanup(func() { _ = db.Close() })
	return d, db
}

func (d *stepDriver) Connect(context.Context) (driver.Conn, error) { return stepConn{d}, nil }
func (d *stepDriver) Driver() driver.Driver                        { return nil }

func (d *stepDriver) statement() error {
	if d.stmts.Add(1) != d.blockAt {
		return nil
	}
	close(d.entered)
	<-d.release
	return d.blockErr
}

type stepConn struct{ d *stepDriver }

func (c stepConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("no prepare") }
func (c stepConn) Close() error                        { return nil }
func (c stepConn) Begin() (driver.Tx, error)           { return stepTx(c), nil }
func (c stepConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return stepTx(c), nil
}

func (c stepConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	if err := c.d.statement(); err != nil {
		return nil, err
	}
	return driver.RowsAffected(1), nil
}

func (c stepConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	if err := c.d.statement(); err != nil {
		return nil, err
	}
	return &stepRows{}, nil
}

type stepRows struct{ done bool }

func (r *stepRows) Columns() []string { return []string{"n"} }
func (r *stepRows) Close() error      { return nil }
func (r *stepRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done, dest[0] = true, int64(1)
	return nil
}

type stepTx stepConn

func (t stepTx) Commit() error   { t.d.commits.Add(1); return nil }
func (t stepTx) Rollback() error { t.d.rollbacks.Add(1); return nil }

var stepDesc = engineExecDesc(EnginePostgres)

func stepExec(cache *StmtCache, db *sql.DB, tc *TxStmtCache) error {
	_, err := cache.Exec(context.Background(), db, tc, false, MakeVariantKey(7, 0, 0, 0), 7, 0, 0, nil, DialectDollar, stepDesc, &RenderInput{})
	return err
}

func stepQuery(cache *StmtCache, db *sql.DB, tc *TxStmtCache) error {
	rows, ms, err := cache.Query(context.Background(), db, tc, false, MakeVariantKey(7, 0, 0, 0), 7, 0, 0, nil, DialectDollar, stepDesc, &RenderInput{})
	if err == nil {
		err = rows.Close()
		_ = ms.ms.Release()
	}
	return err
}

func stepQueryRow(cache *StmtCache, db *sql.DB, tc *TxStmtCache) error {
	row, ms, err := cache.QueryRow(context.Background(), db, tc, false, MakeVariantKey(7, 0, 0, 0), 7, 0, 0, nil, DialectDollar, stepDesc, &RenderInput{})
	if err == nil {
		err = row.Err() // not scanned: the transaction may be over by now, which closes the row
		var n int64
		_ = row.Scan(&n)
		_ = ms.ms.Release()
	}
	return err
}

func twoOps(p *Pipeline) { queueOn(p, stepDesc); queueOn(p, stepDesc) }

// flight is work of a goroutine that is held in the driver when the callback of the transaction ends.
type flight struct {
	name    string
	blockAt int64
	fail    error
	run     func(lane scopeLane, cache *StmtCache, db *sql.DB, tc *TxStmtCache) error
}

func flights() []flight {
	plainFailure := errors.New("the statement failed") // not the server's: only a failed run dooms for it
	abort := &mockError{msg: "unique violation", sqlState: "23505"}
	run := func(lane scopeLane, cache *StmtCache, db *sql.DB, tc *TxStmtCache) error {
		return lane.run(db, cache, tc, EnginePostgres, twoOps)
	}
	statement := func(do func(*StmtCache, *sql.DB, *TxStmtCache) error) func(scopeLane, *StmtCache, *sql.DB, *TxStmtCache) error {
		return func(_ scopeLane, cache *StmtCache, db *sql.DB, tc *TxStmtCache) error { return do(cache, db, tc) }
	}
	return []flight{
		{"a run that fails", 2, plainFailure, run},
		{"a run that succeeds", 2, nil, run},
		{"an Exec that aborts", 1, abort, statement(stepExec)},
		{"a Query that aborts", 1, abort, statement(stepQuery)},
		{"a QueryRow that aborts", 1, abort, statement(stepQueryRow)},
		{"a statement that succeeds", 1, nil, statement(stepExec)},
	}
}

// awaitClosing yields until the end of s's transaction is waiting for the work in s; it fails if the
// transaction ends instead.
func awaitClosing(t testing.TB, s *txScope, ended <-chan struct{}) {
	for s.gate.drained.Load() == nil {
		select {
		case <-ended:
			t.Error("the transaction ended without waiting for the work in it")
			return
		default:
			stdruntime.Gosched()
		}
	}
}

// lateWork tries every way of starting work on tc.
func lateWork(lane scopeLane, cache *StmtCache, db *sql.DB, tc *TxStmtCache) map[string]error {
	return map[string]error{
		"Exec":     stepExec(cache, db, tc),
		"Query":    stepQuery(cache, db, tc),
		"QueryRow": stepQueryRow(cache, db, tc),
		"run":      lane.run(db, cache, tc, EnginePostgres, twoOps),
		"nested InTx": RunTxWithRetry(context.Background(), db, nil, tc, nil, nil, func(*TxStmtCache) error {
			return errors.New("must not be called")
		}),
		"nested PipelineTx": RunPipelineTx(context.Background(), db, cache, tc, false, EnginePostgres, nil, nil, func(*Pipeline) error {
			return errors.New("must not be called")
		}),
	}
}

func TestTransactionEndWaitsForWorkInFlight(t *testing.T) {
	t.Parallel()
	exits := []string{"returns nil", "returns an error", "panics", "calls Goexit"}
	for _, lane := range scopeLanes {
		for _, exit := range exits {
			for _, f := range flights() {
				t.Run(lane.name+", "+f.name+", the callback "+exit, func(t *testing.T) {
					t.Parallel()
					drv, db := newStepDB(t, f.blockAt, f.fail)
					cache := NewStmtCache(WithPrepared(false))
					t.Cleanup(func() { _ = cache.Close() })
					own := errors.New("the application's")
					ended := make(chan struct{})
					work := make(chan error, 1)
					var (
						err       error
						recovered any
						exited    = true // by Goexit
						scope     *txScope
						late      map[string]error
						observed  = make(chan struct{})
					)
					go func() {
						defer close(ended)
						defer func() { recovered = recover() }()
						err = lane.inTx(db, cache, nil, func(tc *TxStmtCache) error {
							scope = tc.scope
							go func() { work <- f.run(lane, cache, db, tc) }()
							<-drv.entered
							go func() {
								defer close(observed)
								defer close(drv.release)
								awaitClosing(t, tc.scope, ended)
								sent := drv.stmts.Load()
								late = lateWork(lane, cache, db, tc)
								if n := drv.stmts.Load(); n != sent || drv.commits.Load() != 0 || drv.rollbacks.Load() != 0 {
									t.Errorf("while waiting: %d statements sent late, %d commits, %d rollbacks", n-sent, drv.commits.Load(), drv.rollbacks.Load())
								}
							}()
							switch exit {
							case "returns an error":
								return own
							case "panics":
								panic("boom")
							case "calls Goexit":
								stdruntime.Goexit()
							}
							return nil
						})
						exited = false
					}()
					<-ended
					workErr := <-work
					<-observed
					if !errors.Is(workErr, f.fail) || (f.fail == nil) != (workErr == nil) {
						t.Errorf("the work in flight: %v, want %v", workErr, f.fail)
					}
					for what, lerr := range late {
						if !errors.Is(lerr, sql.ErrTxDone) {
							t.Errorf("late %s: %v, want sql.ErrTxDone", what, lerr)
						}
					}
					commits := int64(0)
					switch {
					case exit == "returns nil" && f.fail == nil:
						commits = 1
						if err != nil {
							t.Errorf("InTx: %v", err)
						}
					case exit == "returns nil":
						if !errors.Is(err, ErrTxRollbackOnly) || !errors.Is(err, f.fail) {
							t.Errorf("InTx: %v, want a rollback-only failure of %v", err, f.fail)
						}
					case exit == "returns an error":
						if err != own {
							t.Errorf("InTx: %v", err)
						}
					case exit == "panics":
						if recovered != "boom" {
							t.Errorf("recovered %v", recovered)
						}
					default:
						if !exited || recovered != nil {
							t.Errorf("Goexit: exited %v, recovered %v", exited, recovered)
						}
					}
					if c, r := drv.commits.Load(), drv.rollbacks.Load(); c != commits || r != 1-commits {
						t.Errorf("%d commits, %d rollbacks", c, r)
					}
					if scope.busy() {
						t.Error("the scope still counts work")
					}
				})
			}
		}
	}
}

// A nested transaction still running when the callback returns is not waited for and cannot finish: it aborts
// the transaction, and says so, whatever its own callback returns. A run (Run, a nested PipelineTx) whose build is still running is
// waited for and completes.
func TestTransactionEndAndWorkThatHasNotSentYet(t *testing.T) {
	t.Parallel()
	type held struct {
		name string
		run  func(lane scopeLane, cache *StmtCache, db *sql.DB, tc *TxStmtCache, hold func()) error
		// the transaction waits for the work, which then completes and is committed
		waited bool
		sent   []string // what reaches the server between BEGIN and the end of the transaction
	}
	nestedInTx := func(swallow bool) func(scopeLane, *StmtCache, *sql.DB, *TxStmtCache, func()) error {
		return func(_ scopeLane, cache *StmtCache, db *sql.DB, tc *TxStmtCache, hold func()) error {
			return RunTxWithRetry(context.Background(), db, nil, tc, nil, nil, func(tc *TxStmtCache) error {
				if err := stepExec(cache, db, tc); err != nil {
					return err
				}
				hold()
				if err := stepExec(cache, db, tc); !swallow {
					return err
				}
				return nil
			})
		}
	}
	cases := []held{
		{"a nested InTx that returns the refusal", nestedInTx(false), false, []string{sp1, "stmt"}},
		{"a nested InTx that swallows the refusal", nestedInTx(true), false, []string{sp1, "stmt"}},
		{"a nested PipelineTx", func(_ scopeLane, cache *StmtCache, db *sql.DB, tc *TxStmtCache, hold func()) error {
			return RunPipelineTx(context.Background(), db, cache, tc, false, EnginePostgres, nil, nil, func(p *Pipeline) error {
				hold()
				twoOps(p)
				return nil
			})
		}, true, []string{sp1, "stmt", "stmt"}},
		{"a run", func(lane scopeLane, cache *StmtCache, db *sql.DB, tc *TxStmtCache, hold func()) error {
			return lane.run(db, cache, tc, EnginePostgres, func(p *Pipeline) { hold(); twoOps(p) })
		}, true, []string{"stmt", "stmt"}},
	}
	for _, lane := range scopeLanes {
		for _, c := range cases {
			// a pipeline made and flushed by hand is admitted at Flush, so nothing holds it before that
			if lane.name == "generated" && c.name == "a run" {
				continue
			}
			t.Run(lane.name+", "+c.name, func(t *testing.T) {
				t.Parallel()
				drv := &logDriver{}
				db := sql.OpenDB(drv)
				t.Cleanup(func() { _ = db.Close() })
				cache := NewStmtCache(WithPrepared(false))
				t.Cleanup(func() { _ = cache.Close() })
				holding, release, ended := make(chan struct{}), make(chan struct{}), make(chan struct{})
				work := make(chan error, 1)
				var err error
				go func() {
					defer close(ended)
					err = lane.inTx(db, cache, nil, func(tc *TxStmtCache) error {
						go func() {
							work <- c.run(lane, cache, db, tc, func() { close(holding); <-release })
						}()
						if err := heldOrDone(holding, work); err != nil {
							return err
						}
						go func() {
							if c.waited {
								awaitClosing(t, tc.scope, ended)
							} else {
								<-ended
							}
							close(release)
						}()
						return nil
					})
				}()
				<-ended
				workErr := <-work
				end := "COMMIT"
				if !c.waited {
					end = "ROLLBACK"
					for who, e := range map[string]error{"InTx": err, "the work": workErr} {
						if !errors.Is(e, ErrTxAborted) || !errors.Is(e, sql.ErrTxDone) {
							t.Errorf("%s: %v, want an aborted transaction", who, e)
						}
					}
				} else if err != nil || workErr != nil {
					t.Errorf("InTx %v, the work %v", err, workErr)
				}
				if got, want := drv.entries(), append(append([]string{"BEGIN"}, c.sent...), end); !slices.Equal(got, want) {
					t.Errorf("sent %v, want %v", got, want)
				}
			})
		}
	}
}

// heldOrDone waits until the work reporting to done is held, which closes holding. Work that ends first never
// will be: its outcome stays in done, which is buffered, and the error says so.
func heldOrDone(holding <-chan struct{}, done chan error) error {
	select {
	case <-holding:
		return nil
	case err := <-done:
		done <- err
		return fmt.Errorf("the work ended before it was held: %v", err)
	}
}

// A nested PipelineTx that is under way when the callback around it returns is waited for, and one that fails
// then was never heard of: the transaction is not committed, whether the end of the transaction starts before
// the failed run lets go of it or (releasing) just as it does.
func TestNestedPipelineTxFailingBehindTheCallback(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	exits := map[string]struct {
		exit func() error
		want error // of the transaction
		got  any   // by the goroutine of the nested one: its error, or what it recovers
	}{
		"fails":        {func() error { return boom }, boom, boom},
		"panics":       {func() error { panic(boom) }, errNoReturn, boom},
		"calls Goexit": {func() error { stdruntime.Goexit(); return nil }, errNoReturn, nil},
	}
	for name, e := range exits {
		for _, asItReleases := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, the end starts as it releases: %v", name, asItReleases), func(t *testing.T) {
				t.Parallel()
				drv, db := newStepDB(t, 0, nil)
				cache := NewStmtCache(WithPrepared(false))
				t.Cleanup(func() { _ = cache.Close() })
				holding, release, ended := make(chan struct{}), make(chan struct{}), make(chan struct{})
				work := make(chan error, 1)
				var (
					err error
					got any // read once work was
				)
				go func() {
					defer close(ended)
					err = RunTxWithRetry(context.Background(), db, nil, nil, nil, nil, func(tc *TxStmtCache) error {
						go func() {
							var werr error
							defer func() {
								if r := recover(); r != nil {
									got = r
								} else if werr != nil {
									got = werr
								}
								work <- werr
							}()
							werr = RunPipelineTx(context.Background(), db, cache, tc, false, EnginePostgres, nil, nil, func(p *Pipeline) error {
								if asItReleases {
									tc.scope.tree.Load().releasing = sync.OnceFunc(func() {
										// nobody receives an error of a run that left by Goexit: the level around it
										// must be doomed before it lets go of the run
										if name == "calls Goexit" && tc.scope.failure.Load() == nil {
											t.Error("the run is let go of before the level around it is doomed")
										}
										close(holding) // the callback returns now
										awaitClosing(t, tc.scope, ended)
									})
								} else {
									close(holding)
									<-release
								}
								return e.exit()
							})
						}()
						if err := heldOrDone(holding, work); err != nil {
							return err
						}
						if !asItReleases {
							go func() { awaitClosing(t, tc.scope, ended); close(release) }()
						}
						return nil
					})
				}()
				<-ended
				<-work
				if got != e.got || !errors.Is(err, e.want) || !errors.Is(err, ErrTxRollbackOnly) || drv.commits.Load() != 0 || drv.rollbacks.Load() != 1 {
					t.Fatalf("InTx %v, the nested PipelineTx %v, %d commits, %d rollbacks", err, got, drv.commits.Load(), drv.rollbacks.Load())
				}
			})
		}
	}
}

// A level admits a nested transaction, which then opens, although the level was closed meanwhile: the close
// waits for it like for anything else it admitted.
func TestAdmittedNestedTransactionOpensInAClosingLevel(t *testing.T) {
	t.Parallel()
	s, ended := &txScope{managed: true}, make(chan struct{})
	if !s.enter() {
		t.Fatal("not admitted")
	}
	go func() { defer close(ended); _ = s.close(context.Background()) }()
	awaitClosing(t, s, ended)
	if !s.claim(false) {
		t.Error("the admitted nested transaction was refused")
	}
	s.leave(nil)
	<-ended
}

// The wait for work in flight ends with the transaction's context: nothing is committed.
func TestTransactionEndGivesUpWithItsContext(t *testing.T) {
	t.Parallel()
	drv, db := newStepDB(t, 0, nil)
	d := OpenDB(db, []CacheOption{WithPrepared(false)})
	t.Cleanup(func() { _ = DBClose(&d) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	holding, release, ended := make(chan struct{}), make(chan struct{}), make(chan struct{})
	work := make(chan error, 1)
	var err error
	var scope *txScope
	go func() {
		defer close(ended)
		err = DBInTx(ctx, &d, nil, func(tx Tx) error {
			scope = tx.tc.scope
			go func() {
				work <- TxRun(context.Background(), &tx, func(p *Pipeline) { close(holding); <-release; twoOps(p) })
			}()
			<-holding
			go func() { awaitClosing(t, tx.tc.scope, ended); cancel() }()
			return nil
		})
	}()
	<-ended
	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrCommitOutcomeUnknown) {
		t.Errorf("InTx: %v", err)
	}
	close(release)
	if werr := <-work; !errors.Is(werr, sql.ErrTxDone) {
		t.Errorf("the run: %v", werr)
	}
	if drv.commits.Load() != 0 || drv.stmts.Load() != 0 || scope.busy() {
		t.Errorf("%d commits, %d statements, busy %v", drv.commits.Load(), drv.stmts.Load(), scope.busy())
	}
}

// A pipeline queued during the transaction and flushed after it: nothing is sent, and the futures say why.
func TestFlushAfterTheTransactionEnded(t *testing.T) {
	t.Parallel()
	for _, lane := range scopeLanes {
		t.Run(lane.name, func(t *testing.T) {
			t.Parallel()
			drv, db := newStepDB(t, 0, nil)
			cache := NewStmtCache(WithPrepared(false))
			t.Cleanup(func() { _ = cache.Close() })
			var p *Pipeline
			var future *ExecFuture
			if err := lane.inTx(db, cache, nil, func(tc *TxStmtCache) error {
				p = NewPipeline(context.Background(), db, cache, tc, false, EnginePostgres)
				future = queueOn(p, stepDesc)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := p.Flush(); !errors.Is(err, sql.ErrTxDone) {
					t.Fatalf("Flush: %v", err)
				}
			}
			if _, err := future.Result(); !errors.Is(err, sql.ErrTxDone) || drv.stmts.Load() != 0 {
				t.Fatalf("future: %v, %d statements", err, drv.stmts.Load())
			}
		})
	}
}

// Closing a view (WithTx, a joined sqlgen.Tx) of a transaction while work on it is in flight keeps what that
// work finds out: the scope stays registered until the work has left, and a failure outlives it.
func TestCloseOfAViewWithWorkInFlight(t *testing.T) {
	t.Parallel()
	abort := &mockError{msg: "unique violation", sqlState: "23505"}
	views := map[string]func(d *DB, tx *sql.Tx) (tc *TxStmtCache, close func() error){
		"WithTx": func(_ *DB, tx *sql.Tx) (*TxStmtCache, func() error) {
			tc := NewTxStmtCache(tx)
			return tc, tc.Close
		},
		"Join": func(d *DB, tx *sql.Tx) (*TxStmtCache, func() error) {
			j := JoinTx(d, tx)
			return j.tc, func() error { return TxClose(&j) }
		},
	}
	works := map[string]func(cache *StmtCache, db *sql.DB, tc *TxStmtCache) error{
		"run": func(cache *StmtCache, db *sql.DB, tc *TxStmtCache) error {
			p := NewPipeline(context.Background(), db, cache, tc, false, EnginePostgres)
			queueOn(p, stepDesc)
			return p.Flush()
		},
		"Exec": stepExec, "QueryRow": stepQueryRow,
	}
	for view, open := range views {
		for work, do := range works {
			for _, fail := range []error{abort, nil} {
				for _, another := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s, %s, fails %v, another view meanwhile %v", view, work, fail != nil, another), func(t *testing.T) {
						t.Parallel()
						drv, db := newStepDB(t, 1, fail)
						d := OpenDB(db, []CacheOption{WithPrepared(false)})
						t.Cleanup(func() { _ = DBClose(&d) })
						tx, err := db.BeginTx(context.Background(), nil)
						if err != nil {
							t.Fatal(err)
						}
						defer func() { _ = tx.Rollback() }()
						tc, closeView := open(&d, tx)
						done := make(chan error, 1)
						go func() { done <- do(d.cache, db, tc) }()
						<-drv.entered
						if err := closeView(); err != nil {
							t.Fatal(err)
						}
						var meanwhile *TxStmtCache
						if another {
							meanwhile = NewTxStmtCache(tx)
						}
						close(drv.release)
						if err := <-done; !errors.Is(err, fail) {
							t.Fatalf("the work: %v", err)
						}
						after := NewTxStmtCache(tx)
						if err := after.refusal(); (fail != nil) != errors.Is(err, ErrTxAborted) || fail == nil && err != nil {
							t.Errorf("a view made afterwards: %v", err)
						}
						_ = after.Close()
						if meanwhile != nil {
							_ = meanwhile.Close()
						}
						txScopes.mu.Lock()
						defer txScopes.mu.Unlock()
						if s := txScopes.live[tx]; s != nil {
							t.Errorf("the scope is still registered: %d refs, state %d", s.refs, s.gate.state.Load())
						}
					})
				}
			}
		}
	}
}

// Whatever races the closing of a scope: once close returned, nothing admitted is still inside, and nothing is
// admitted any more.
func TestGateClosesAfterTheLastUnit(t *testing.T) {
	t.Parallel()
	for round := range 200 {
		var s txScope
		var inside, closedSeen atomic.Int64
		var wg sync.WaitGroup
		for range 1 + rand.IntN(6) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for s.enter() {
					inside.Add(1)
					if closedSeen.Load() != 0 {
						t.Error("admitted after close returned")
					}
					if rand.IntN(4) == 0 {
						stdruntime.Gosched()
					}
					inside.Add(-1)
					s.leave(nil)
				}
			}()
		}
		for range rand.IntN(4) {
			stdruntime.Gosched()
		}
		if err := s.close(context.Background()); err != nil {
			t.Fatal(err)
		}
		if n := inside.Load(); n != 0 {
			t.Fatalf("round %d: %d units inside a closed scope", round, n)
		}
		closedSeen.Store(1)
		wg.Wait()
		if s.enter() || !s.closed() || s.busy() {
			t.Fatalf("round %d: closed %v, busy %v", round, s.closed(), s.busy())
		}
	}
}

// An operation of several statements under way when the callback returns dooms the transaction at once; one
// that ended before commits with the rest. (Generated code does this: internal/testfixtures/clearing.)
func TestPartsUnderWayAtTheEndDoomTheTransaction(t *testing.T) {
	t.Parallel()
	for _, lane := range scopeLanes {
		for _, c := range []struct {
			name            string
			several, finish bool
		}{{"under way", true, false}, {"finished", true, true}, {"one statement", false, false}} {
			t.Run(lane.name+", "+c.name, func(t *testing.T) {
				t.Parallel()
				drv, db := newStepDB(t, 0, nil)
				cache := NewStmtCache(WithPrepared(false))
				t.Cleanup(func() { _ = cache.Close() })
				var parts Parts
				var scope *txScope
				err := lane.inTx(db, cache, nil, func(tc *TxStmtCache) error {
					scope = tc.scope
					parts = BeginParts(tc, c.several)
					if err := stepExec(cache, db, tc); err != nil {
						return err
					}
					if c.finish {
						parts.End()
						parts = Parts{}
					}
					return nil
				})
				doomed := c.several && !c.finish
				if doomed != errors.Is(err, ErrTxRollbackOnly) || doomed != errors.Is(err, sql.ErrTxDone) || !doomed && err != nil {
					t.Fatalf("InTx: %v", err)
				}
				if commits := drv.commits.Load(); commits == 1 == doomed {
					t.Fatalf("%d commits", commits)
				}
				parts.End() // late: harmless
				if n := scope.parts.Load(); n != 0 {
					t.Fatalf("%d still counted", n)
				}
			})
		}
	}
	BeginParts(nil, true).End() // no transaction
}

// Work begun on a transaction that already admits nothing is refused and leaves what the callback did alone,
// even while the transaction still waits for a statement before it commits.
func TestPartsBegunTooLateDoomNothing(t *testing.T) {
	t.Parallel()
	for _, lane := range scopeLanes {
		t.Run(lane.name, func(t *testing.T) {
			t.Parallel()
			drv, db := newStepDB(t, 1, nil)
			cache := NewStmtCache(WithPrepared(false))
			t.Cleanup(func() { _ = cache.Close() })
			views := make(chan *TxStmtCache, 1)
			ran := make(chan error, 1)
			go func() {
				tc := <-views
				for !tc.scope.closed() {
					stdruntime.Gosched()
				}
				late := BeginParts(tc, true)
				if err := stepExec(cache, db, tc); !errors.Is(err, sql.ErrTxDone) {
					t.Errorf("late statement: %v", err)
				}
				late.End()
				close(drv.release)
			}()
			err := lane.inTx(db, cache, nil, func(tc *TxStmtCache) error {
				go func() { ran <- stepExec(cache, db, tc) }()
				<-drv.entered
				views <- tc
				return nil
			})
			if rerr := <-ran; err != nil || rerr != nil || drv.commits.Load() != 1 {
				t.Fatalf("InTx: %v, statement: %v, %d commits", err, rerr, drv.commits.Load())
			}
		})
	}
}

// database/sql drops what the rest of a result says when the first row of a single-row statement cannot be
// scanned: on an engine that may have rolled the transaction back there and still accept its COMMIT, InTx then
// does not send one. The errors are database/sql's own, from its own Row.Scan.
func TestUnscannableRowDoomsTheTransaction(t *testing.T) {
	t.Parallel()
	scans := []struct {
		name   string
		dest   func() []any
		unread bool
	}{
		{"scanned", func() []any { return []any{new(int64)} }, false},
		{"a value of the wrong type", func() []any { return []any{new(time.Time)} }, true},
		{"too many destinations", func() []any { return []any{new(int64), new(int64)} }, true},
		{"RawBytes", func() []any { return []any{new(sql.RawBytes)} }, true},
	}
	engines := map[Engine]bool{0: true, EngineMySQL: true, EngineMariaDB: true, EnginePostgres: false, EngineCockroachDB: false, EngineSQLite: false}
	for _, lane := range scopeLanes {
		for engine, canLose := range engines {
			for _, c := range scans {
				t.Run(lane.name+", "+engine.String()+", "+c.name, func(t *testing.T) {
					t.Parallel()
					drv, db := newStepDB(t, 0, nil)
					cache := NewStmtCache(WithPrepared(false))
					t.Cleanup(func() { _ = cache.Close() })
					var scanErr error
					err := lane.inTx(db, cache, nil, func(tc *TxStmtCache) error {
						row := tc.tx.QueryRowContext(context.Background(), "q")
						scanErr = row.Scan(c.dest()...)
						if got := new(Call).EndRow(context.Background(), tc, engine, row, scanErr); got != scanErr {
							t.Errorf("EndRow returned %v for %v", got, scanErr)
						}
						return nil // the callback carries on
					})
					if (scanErr != nil) != c.unread {
						t.Fatalf("scan: %v", scanErr)
					}
					doomed := c.unread && canLose
					if doomed && (!errors.Is(err, ErrTxRollbackOnly) || !errors.Is(err, scanErr)) || !doomed && err != nil {
						t.Fatalf("InTx: %v", err)
					}
					if (drv.commits.Load() == 1) == doomed {
						t.Fatalf("%d commits", drv.commits.Load())
					}
				})
			}
		}
	}
}

// What leaves nothing unread, and a transaction InTx does not end, are left to Observe.
func TestRowOutcomesThatDoomNothing(t *testing.T) {
	t.Parallel()
	_, db := newStepDB(t, 0, nil)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	unread := errors.New("sql: Scan error on column index 0")
	row := tx.QueryRowContext(context.Background(), "q")
	if err := row.Scan(new(int64)); err != nil {
		t.Fatal(err)
	}
	users := NewTxStmtCache(tx)
	t.Cleanup(func() { _ = users.Close() })
	if new(Call).EndRow(context.Background(), users, EngineMySQL, row, unread) != unread || users.refusal() != nil {
		t.Fatalf("a transaction of the caller's: %v", users.refusal())
	}
	if new(Call).EndRow(context.Background(), (*TxStmtCache)(nil), EngineMySQL, row, unread) != unread {
		t.Fatal("no transaction")
	}
	for _, e := range []error{nil, sql.ErrNoRows, sql.ErrTxDone, numberError(1062)} {
		tc := newFieldTxStmtCache(tx)
		if new(Call).EndRow(context.Background(), tc, EngineMySQL, row, e) != e || tc.refusal() != nil {
			t.Fatalf("%v: %v", e, tc.refusal())
		}
	}
}

// An operation that ends after the level closed, before the end of the transaction looked, dooms it too.
func TestPartsEndingWhileTheTransactionEnds(t *testing.T) {
	t.Parallel()
	var s txScope
	tc := &TxStmtCache{scope: &s}
	parts := BeginParts(tc, true)
	if !s.enter() {
		t.Fatal("refused")
	}
	closed := make(chan error, 1)
	go func() { closed <- s.close(context.Background()) }()
	for s.gate.drained.Load() == nil {
		stdruntime.Gosched()
	}
	parts.End()
	s.leave(nil)
	if err := <-closed; err != nil || s.failure.Load() == nil {
		t.Fatalf("close: %v, failure %v", err, s.failure.Load())
	}
}

// database/sql cannot say which *sql.DB a transaction belongs to; the runtime reads it, so that Join can refuse
// a transaction of another pool at once instead of failing once a statement is promoted. A Go release that
// moves the field fails here.
func TestJoinRefusesAForeignTx(t *testing.T) {
	t.Parallel()
	if txOwner < 0 {
		t.Fatal("database/sql.Tx no longer has a field db *sql.DB: foreignTx checks nothing")
	}
	ctx := context.Background()
	d := newHandleDB(t, &mockDriverConfig{})
	other := newMockDB(t, &mockDriverConfig{})
	foreign, err := other.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = foreign.Rollback() }()
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Error("Join of another *sql.DB's transaction did not panic")
			}
		}()
		JoinTx(d, foreign)
	}()
	conn, err := d.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	for name, begin := range map[string]func() (*sql.Tx, error){
		"DB.BeginTx":   func() (*sql.Tx, error) { return d.db.BeginTx(ctx, nil) },
		"Conn.BeginTx": func() (*sql.Tx, error) { return conn.BeginTx(ctx, nil) },
	} {
		tx, err := begin()
		if err != nil {
			t.Fatal(name, err)
		}
		j := JoinTx(d, tx)
		for range 3 { // past the promotion to a prepared statement
			if err := stepExec(d.cache, d.db, j.tc); err != nil {
				t.Error(name, err)
			}
		}
		_ = TxClose(&j)
		_ = tx.Rollback()
	}
}
