package rt

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"runtime"
	"testing"
	"time"
)

var scopeTestRetry = []TxOption{WithTxRetry(TxRetryPolicy{MaxRetries: 2, BaseDelay: 1, MaxDelay: time.Microsecond})}

// scopeLane is a way applications get transactions: the generated Queries' InTx / PipelineTx, whose scopes live
// in the process-wide registry, or a runtime.DB's, whose scope is a field of the Tx. Every guarantee of a
// transaction scope is tested on both.
type scopeLane struct {
	name       string
	inTx       func(db *sql.DB, cache *StmtCache, opts []TxOption, body func(s *TxStmtCache) error) error
	pipelineTx func(db *sql.DB, cache *StmtCache, opts []TxOption, build func(p *Pipeline) error) error
	// run queues operations (of engine) on a pipeline of s's transaction and flushes it.
	run func(db *sql.DB, cache *StmtCache, s *TxStmtCache, engine Engine, queue func(p *Pipeline)) error
}

var scopeLanes = []scopeLane{
	{
		name: "generated",
		inTx: func(db *sql.DB, cache *StmtCache, opts []TxOption, body func(*TxStmtCache) error) error {
			return RunTxWithRetry(context.Background(), db, nil, nil, opts, body)
		},
		pipelineTx: func(db *sql.DB, cache *StmtCache, opts []TxOption, build func(*Pipeline) error) error {
			return pipelineTx(context.Background(), db, cache, nil, opts, build)
		},
		run: func(db *sql.DB, cache *StmtCache, s *TxStmtCache, engine Engine, queue func(*Pipeline)) error {
			p := NewPipeline(context.Background(), db, cache, s, true, engine) // as a generated Queries does by default
			queue(p)
			return p.Flush()
		},
	},
	{
		name: "handle",
		inTx: func(db *sql.DB, cache *StmtCache, opts []TxOption, body func(*TxStmtCache) error) error {
			d := &DB{db: db, cache: cache}
			return DBInTx(context.Background(), d, opts, func(t Tx) error { return body(t.tc) })
		},
		pipelineTx: func(db *sql.DB, cache *StmtCache, opts []TxOption, build func(*Pipeline) error) error {
			return DBPipelineTx(context.Background(), &DB{db: db, cache: cache}, opts, build)
		},
		run: func(db *sql.DB, cache *StmtCache, s *TxStmtCache, _ Engine, queue func(*Pipeline)) error {
			return TxRun(context.Background(), &Tx{db: db, cache: cache, tc: s}, queue)
		},
	},
}

// onEveryLane runs test once per scopeLane, in parallel.
func onEveryLane(t *testing.T, test func(t *testing.T, lane scopeLane)) {
	t.Helper()
	for _, lane := range scopeLanes {
		t.Run(lane.name, func(t *testing.T) {
			t.Parallel()
			test(t, lane)
		})
	}
}

// pgExecDesc is wireTxTestDesc as generated code registers it for PostgreSQL: a runtime.DB's pipeline takes its
// engine from it.
var pgExecDesc = &QueryDescriptor{StmtID: 7, StmtVerb: VerbUpdate, StaticSQL: wireTxTestDesc.StaticSQL, Segments: wireTxTestDesc.Segments, engine: EnginePostgres}

func queuePgExec(p *Pipeline) {
	p.QueueExec(7, pgExecDesc, RenderInput{}, MakeVariantKey(7, 0, 0, 0), nil, nil, nil)
}

// scopeExec runs one statement of engine in tc's transaction, as a generated exec method does.
func scopeExec(cache *StmtCache, db *sql.DB, tc *TxStmtCache, engine Engine) error {
	desc := &QueryDescriptor{StmtID: 7, StmtVerb: VerbUpdate, StaticSQL: wireTxTestDesc.StaticSQL, Segments: wireTxTestDesc.Segments, engine: engine}
	_, err := cache.Exec(context.Background(), db, tc, false, MakeVariantKey(7, 0, 0, 0), 7, 0, 0, nil, engine.Dialect(), desc, &RenderInput{})
	return err
}

// What the attempt's own database calls return may ask for a retry, whatever its form; the same value coming
// from the application may not.
func TestRetryNeedsTheDatabase(t *testing.T) {
	t.Parallel()
	onEveryLane(t, testRetryNeedsTheDatabase)
}

func testRetryNeedsTheDatabase(t *testing.T, lane scopeLane) {
	for name, tc := range map[string]struct {
		err       error
		statement int // attempts when the scope's statement returns it
		app       int // attempts when the callback produces it itself
	}{
		"bad connection":   {driver.ErrBadConn, 3, 1},
		"EOF":              {io.ErrUnexpectedEOF, 3, 1},
		"net error":        {&mockNetError{msg: "reset"}, 3, 1},
		"message only":     {errors.New("database is locked"), 3, 1},
		"bare Code method": {&mockError{msg: "opaque", errCode: 5}, 3, 1},
		"SQLSTATE":         {&mockError{msg: "opaque", sqlState: "40001"}, 3, 3},
		"permanent":        {&mockError{msg: "opaque", sqlState: "23505"}, 1, 1},
		// database/sql's complaints quote data
		"scan error": {errors.New(`sql: Scan error on column index 0: converting "deadlock detected"`), 1, 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := &mockDriverConfig{failExec: tc.err}
			db, cache := newWireTxDB(t, cfg)
			run := func(fn func(tc *TxStmtCache) error) int {
				attempts := 0
				err := lane.inTx(db, cache, scopeTestRetry, func(tc *TxStmtCache) error { attempts++; return fn(tc) })
				if !errors.Is(err, tc.err) {
					t.Errorf("err = %v, want %v", err, tc.err)
				}
				return attempts
			}
			// database/sql itself retries driver.ErrBadConn outside transactions only
			got := run(func(s *TxStmtCache) error { return fmt.Errorf("use case: %w", scopeExec(cache, db, s, EnginePostgres)) })
			if got != tc.statement {
				t.Errorf("a statement of the scope: %d attempts, want %d", got, tc.statement)
			}
			if got = run(func(*TxStmtCache) error { return fmt.Errorf("use case: %w", tc.err) }); got != tc.app {
				t.Errorf("the application's own error: %d attempts, want %d", got, tc.app)
			}
			builds := 0
			err := lane.pipelineTx(db, cache, scopeTestRetry, func(p *Pipeline) error { builds++; queuePgExec(p); return nil })
			if !errors.Is(err, tc.err) || builds != tc.statement {
				t.Errorf("a statement of a PipelineTx: err = %v after %d attempts, want %d", err, builds, tc.statement)
			}
		})
	}
	t.Run("begin", func(t *testing.T) {
		t.Parallel()
		cfg := &mockDriverConfig{failBegin: io.ErrUnexpectedEOF}
		db, cache := newWireTxDB(t, cfg)
		err := lane.inTx(db, cache, scopeTestRetry, func(*TxStmtCache) error { return nil })
		if !errors.Is(err, io.ErrUnexpectedEOF) || cfg.beginCalls.Load() != 3 {
			t.Fatalf("InTx: err = %v after %d begins", err, cfg.beginCalls.Load())
		}
		err = lane.pipelineTx(db, cache, scopeTestRetry, func(p *Pipeline) error { queuePgExec(p); return nil })
		if !errors.Is(err, io.ErrUnexpectedEOF) || cfg.beginCalls.Load() != 6 {
			t.Fatalf("PipelineTx: err = %v after %d begins", err, cfg.beginCalls.Load())
		}
	})
}

// What aborts the transaction depends on the engine; after it nothing is sent and nothing is committed.
func TestAbortingErrorsDoomTheScope(t *testing.T) {
	t.Parallel()
	deadlock := &mockError{msg: "opaque", errCode: 1213}
	for name, tc := range map[string]struct {
		engine Engine
		err    error
		doomed bool
	}{
		"postgres, any server error":  {EnginePostgres, &mockError{msg: "opaque", sqlState: "23505"}, true},
		"postgres, a client error":    {EnginePostgres, errors.New("cannot encode"), false},
		"cockroach, message only":     {EngineCockroachDB, errors.New("restart transaction"), true},
		"mysql deadlock":              {EngineMySQL, deadlock, true},
		"mysql deadlock, text":        {EngineMySQL, errors.New("Error 1213 (40001): Deadlock found"), true},
		"mysql duplicate key":         {EngineMySQL, errors.New("Error 1062 (23000): Duplicate entry 'Error 1213'"), false},
		"mariadb snapshot conflict":   {EngineMariaDB, &mockError{msg: "opaque", errCode: 1020}, true},
		"lost connection":             {EngineMySQL, io.ErrUnexpectedEOF, true},
		"canceled statement":          {EnginePostgres, fmt.Errorf("x: %w", context.DeadlineExceeded), false},
		"lock wait timeout, unknown":  {EngineMySQL, &mockError{msg: "opaque", errCode: 1205}, true}, // the setting cannot be read
		"descriptor without engine":   {0, deadlock, true},
		"empty result is not a fault": {EnginePostgres, sql.ErrNoRows, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			onEveryLane(t, func(t *testing.T, lane scopeLane) {
				cfg := &mockDriverConfig{failExec: tc.err, failQuery: errors.New("no variables here")}
				db, cache := newWireTxDB(t, cfg)
				attempts := 0
				var later error
				err := lane.inTx(db, cache, nil, func(s *TxStmtCache) error {
					attempts++
					_ = scopeExec(cache, db, s, tc.engine) // swallowed
					cfg.mu.Lock()
					cfg.failExec = nil
					cfg.mu.Unlock()
					later = scopeExec(cache, db, s, tc.engine)
					return nil
				})
				if !tc.doomed {
					if later != nil || err != nil || cfg.commitCalls.Load() != 1 {
						t.Fatalf("later = %v, scope = %v: the transaction must stay usable", later, err)
					}
					return
				}
				var failed *TxFailedError
				if !errors.As(later, &failed) || !errors.Is(later, ErrTxAborted) || !errors.Is(later, ErrTxRollbackOnly) || !errors.Is(later, tc.err) {
					t.Fatalf("later statement: %v", later)
				}
				if err != later || cfg.execCalls.Load() != 1 || cfg.commitCalls.Load() != 0 || cfg.rollbackCalls.Load() != 1 {
					t.Fatalf("scope = %v, execs = %d, commits = %d, rollbacks = %d", err, cfg.execCalls.Load(), cfg.commitCalls.Load(), cfg.rollbackCalls.Load())
				}
			})
		})
	}
}

// An error that surfaces while the rows are read dooms the scope like one the statement returned.
func TestRowsErrorsAreObserved(t *testing.T) {
	t.Parallel()
	onEveryLane(t, testRowsErrorsAreObserved)
}

func testRowsErrorsAreObserved(t *testing.T, lane scopeLane) {
	deadlock := &mockError{msg: "deadlock", sqlState: "40P01"}
	for _, atClose := range []bool{false, true} {
		cfg := &mockDriverConfig{rowsData: [][]driver.Value{{int64(1)}, {int64(2)}}}
		if atClose {
			cfg.failRowsClose = deadlock
		} else {
			cfg.failRowsNext, cfg.failRowsNextAt = deadlock, 2
		}
		db, cache := newWireTxDB(t, cfg)
		err := lane.inTx(db, cache, nil, func(s *TxStmtCache) error {
			rows, err := s.Tx().Query("SELECT id")
			if err != nil {
				return err
			}
			rows.Next()
			if !atClose {
				for rows.Next() {
				}
			}
			var ms *ManagedStmt
			ReleaseRows(s, EnginePostgres, &rows, &ms) // closing early or after the iteration ended
			return nil
		})
		if !errors.Is(err, ErrTxAborted) || !errors.Is(err, deadlock) || cfg.commitCalls.Load() != 0 {
			t.Errorf("at close %v: err = %v, commits = %d", atClose, err, cfg.commitCalls.Load())
		}
	}
}

// A pipeline flushed through a wrapped connector. In a transaction InTx manages any failure dooms it, and a
// swallowed failure is retried exactly when a returned one would be; only the database's errors count as an
// abort. A transaction the caller began is doomed by those only.
func TestWirePipelineInScope(t *testing.T) {
	t.Parallel()
	serialization := &mockError{msg: "serialize", sqlState: "40001"}
	assertion := &AssertionError{}
	unique := &mockError{msg: "the application's", sqlState: "23505"}
	transient := &mockError{msg: "the application's, typed", sqlState: "40001"}
	aborted := func(_ context.Context, ops []PipelineOp) error { return ops[len(ops)-1].AbortErr }
	for name, tc := range map[string]struct {
		handler  func(context.Context, []PipelineOp) error
		abort    error
		cause    error
		server   bool
		attempts int
	}{
		"server error":     {handler: func(context.Context, []PipelineOp) error { return serialization }, cause: serialization, server: true, attempts: 3},
		"assertion":        {handler: func(context.Context, []PipelineOp) error { return assertion }, cause: assertion, attempts: 1},
		"abort":            {abort: unique, handler: aborted, cause: unique, attempts: 1},
		"abort, retryable": {abort: transient, handler: aborted, cause: transient, attempts: 3},
	} {
		for _, managed := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/managed %v", name, managed), func(t *testing.T) {
				t.Parallel()
				onEveryLane(t, func(t *testing.T, lane scopeLane) {
					cfg := &mockDriverConfig{enableWire: true, wireHandler: tc.handler}
					db, cache := newWireTxDB(t, cfg)
					attempts := 0
					var flush, later error
					body := func(s *TxStmtCache) error {
						attempts++
						flush = lane.run(db, cache, s, EnginePostgres, func(p *Pipeline) {
							queuePgExec(p)
							if tc.abort != nil {
								p.Abort(tc.abort)
							}
						})
						cfg.wireHandler = nil
						later = lane.run(db, cache, s, EnginePostgres, queuePgExec)
						cfg.wireHandler = tc.handler
						return nil
					}
					var err error
					if managed {
						err = lane.inTx(db, cache, scopeTestRetry, body)
					} else { // a transaction the caller began: a WithTx view, or a runtime.DB's Join
						tx, berr := db.BeginTx(context.Background(), nil)
						if berr != nil {
							t.Fatal(berr)
						}
						defer func() { _ = tx.Rollback() }()
						s := NewTxStmtCache(tx)
						if lane.name == "handle" {
							joined := JoinTx(&DB{db: db, cache: cache}, tx)
							s = joined.tc
						}
						defer func() { _ = s.Close() }()
						err = body(s)
					}
					want := 1
					if managed {
						want = tc.attempts
					}
					if !errors.Is(flush, tc.cause) || attempts != want {
						t.Fatalf("flush = %v, attempts = %d, want %d", flush, attempts, want)
					}
					doomed := managed || tc.server
					if doomed != errors.Is(later, ErrTxRollbackOnly) || !doomed && later != nil || tc.server != errors.Is(later, ErrTxAborted) ||
						managed != errors.Is(err, tc.cause) || !managed && err != nil {
						t.Fatalf("later = %v, scope = %v", later, err)
					}
				})
			})
		}
	}
}

// Views made separately on one transaction share its scope, a view made after the others were closed still
// refuses, and a scope that cannot be left never runs.
func TestViewsOfOneTransactionShareItsFailure(t *testing.T) {
	t.Parallel()
	cfg := &mockDriverConfig{}
	db, cache := newWireTxDB(t, cfg)
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	one, two := NewTxStmtCache(tx), NewTxStmtCache(tx)
	boom := errors.New("boom")
	if err := RunTxWithRetry(context.Background(), db, one, nil, nil, func(*TxStmtCache) error { return boom }); err != boom {
		t.Fatalf("err = %v", err)
	}
	refused := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, ErrTxRollbackOnly) || errors.Is(err, ErrTxAborted) || !errors.Is(err, boom) {
			t.Errorf("%s: %v, want rollback-only wrapping %v", what, err, boom)
		}
	}
	refused("the other view", scopeExec(cache, db, two, EnginePostgres))
	ran := false
	refused("a joined InTx", RunTxWithRetry(context.Background(), db, two, nil, nil, func(*TxStmtCache) error { ran = true; return nil }))
	refused("a joined PipelineTx", RunPipelineTx(context.Background(), db, cache, two, false, EnginePostgres, nil, nil, func(*Pipeline) error { ran = true; return nil }))
	_ = one.Close()
	_ = two.Close()
	three := NewTxStmtCache(tx)
	defer func() { _ = three.Close() }()
	refused("a view made later", scopeExec(cache, db, three, EnginePostgres))
	if ran || cfg.execCalls.Load() != 0 {
		t.Fatalf("a doomed transaction ran something: callback %v, execs %d", ran, cfg.execCalls.Load())
	}
}

// A joined scope that leaves through runtime.Goexit has failed too.
func TestJoinedScopeThatDoesNotReturnDoomsTheTransaction(t *testing.T) {
	t.Parallel()
	cfg := &mockDriverConfig{}
	db, _ := newWireTxDB(t, cfg)
	err := RunTxWithRetry(context.Background(), db, nil, nil, nil, func(s *TxStmtCache) error {
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = RunTxWithRetry(context.Background(), db, s, nil, nil, func(*TxStmtCache) error { runtime.Goexit(); return nil })
		}()
		<-done
		return nil
	})
	if !errors.Is(err, ErrTxRollbackOnly) || cfg.commitCalls.Load() != 0 {
		t.Fatalf("err = %v, commits = %d", err, cfg.commitCalls.Load())
	}
}

// A statement promoted to a prepared one is prepared on another connection of the pool: its failure is the
// attempt's own, so a transient one is retried, and it says nothing about the transaction.
func TestPrepareFailureOnThePoolIsRetriedAndAbortsNothing(t *testing.T) {
	t.Parallel()
	desc := &QueryDescriptor{StmtID: 7, StmtVerb: VerbUpdate, StaticSQL: wireTxTestDesc.StaticSQL, Segments: wireTxTestDesc.Segments, engine: EnginePostgres}
	key := MakeVariantKey(7, 0, 0, 0)
	ctx := context.Background()
	type call func(db *sql.DB, cache *StmtCache, s *TxStmtCache) error
	exec := func(db *sql.DB, cache *StmtCache, s *TxStmtCache) error {
		_, err := cache.Exec(ctx, db, s, true, key, 7, 0, 0, nil, DialectDollar, desc, &RenderInput{})
		return err
	}
	for name, run := range map[string]call{
		"exec": exec,
		"query": func(db *sql.DB, cache *StmtCache, s *TxStmtCache) error {
			rows, ms, err := cache.Query(ctx, db, s, true, key, 7, 0, 0, nil, DialectDollar, desc, &RenderInput{})
			if err == nil {
				ReleaseRows(s, EnginePostgres, &rows, &ms)
			}
			return err
		},
		"query row": func(db *sql.DB, cache *StmtCache, s *TxStmtCache) error {
			row, ms, err := cache.QueryRow(ctx, db, s, true, key, 7, 0, 0, nil, DialectDollar, desc, &RenderInput{})
			if err == nil {
				_ = row.Scan()
				_ = ms.Release()
			}
			return err
		},
		"pipeline": func(db *sql.DB, cache *StmtCache, s *TxStmtCache) error {
			p := NewPipeline(ctx, db, cache, s, true, EnginePostgres)
			p.QueueExec(7, desc, RenderInput{}, key, nil, nil, nil)
			return p.Flush()
		},
		"handle run": func(db *sql.DB, cache *StmtCache, s *TxStmtCache) error {
			return TxRun(ctx, &Tx{db: db, cache: cache, tc: s}, func(p *Pipeline) { p.QueueExec(7, desc, RenderInput{}, key, nil, nil, nil) })
		},
	} {
		for cause, fault := range map[string]error{"lost connection": io.ErrUnexpectedEOF, "server error": &mockError{msg: "opaque", sqlState: "XX000"}} {
			t.Run(name+"/"+cause, func(t *testing.T) {
				t.Parallel()
				cfg := &mockDriverConfig{}
				db, cache := newWireTxDB(t, cfg)
				failOnce := func() {
					cfg.mu.Lock()
					defer cfg.mu.Unlock()
					cfg.failPrepare = fault
				}
				cfg.prepareHook = func(string) {
					cfg.mu.Lock()
					defer cfg.mu.Unlock()
					if cfg.prepareCalls.Load() > 1 {
						cfg.failPrepare = nil
					}
				}
				if err := exec(db, cache, nil); err != nil { // seen once: the next use promotes it
					t.Fatal(err)
				}
				failOnce()
				// a transaction the caller began stays usable, whatever failed on the other connection
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				s := NewTxStmtCache(tx)
				if err := run(db, cache, s); !errors.Is(err, fault) {
					t.Fatalf("prepare failure: %v", err)
				}
				if err := exec(db, cache, s); err != nil {
					t.Fatalf("after it: %v", err)
				}
				_ = s.Close()
				_ = tx.Rollback()
				if cause != "lost connection" {
					return
				}
				// returned from an InTx attempt, a transient one is retried
				cfg2 := &mockDriverConfig{}
				for _, lane := range scopeLanes {
					cfg2.prepareCalls.Store(0)
					db, cache = newWireTxDB(t, cfg2)
					cfg2.prepareHook = nil
					if err := exec(db, cache, nil); err != nil {
						t.Fatal(err)
					}
					cfg2.prepareHook = func(string) {
						cfg2.mu.Lock()
						defer cfg2.mu.Unlock()
						cfg2.failPrepare = nil
						if cfg2.prepareCalls.Load() == 1 {
							cfg2.failPrepare = fault
						}
					}
					cfg2.prepareCalls.Store(0)
					attempts := 0
					err = lane.inTx(db, cache, scopeTestRetry, func(s *TxStmtCache) error { attempts++; return run(db, cache, s) })
					if err != nil || attempts != 2 {
						t.Fatalf("%s InTx: err = %v after %d attempts, want a successful retry", lane.name, err, attempts)
					}
				}
			})
		}
	}
}

// The same error value seen twice is judged twice: what it did the first time says nothing about the second.
func TestRepeatedErrorValueIsStillExamined(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)
	busy := errors.New("database is locked")
	for _, lane := range scopeLanes { // one connection: one at a time
		err = lane.inTx(db, NewStmtCache(), nil, func(s *TxStmtCache) error {
			_ = s.Observe(EngineSQLite, busy) // the transaction survived
			if _, err := s.Tx().Exec("ROLLBACK"); err != nil {
				t.Fatal(err)
			}
			_ = s.Observe(EngineSQLite, busy) // this time it is gone
			return nil
		})
		if !errors.Is(err, ErrTxAborted) {
			t.Fatalf("%s: err = %v", lane.name, err)
		}
	}
}

// Transactions that ended leave nothing behind in the registry of scopes.
func TestScopeRegistryIsEmptiedWhenViewsClose(t *testing.T) {
	t.Parallel()
	cfg := &mockDriverConfig{}
	db, _ := newWireTxDB(t, cfg)
	var seen *sql.Tx
	if err := RunTxWithRetry(context.Background(), db, nil, nil, nil, func(s *TxStmtCache) error {
		seen = s.Tx()
		return NewTxStmtCache(seen).Close()
	}); err != nil {
		t.Fatal(err)
	}
	txScopes.mu.Lock()
	defer txScopes.mu.Unlock()
	if _, live := txScopes.live[seen]; live {
		t.Fatal("the scope of a finished InTx is still registered")
	}
}

// SQLite is asked whether a failed statement took the transaction with it.
func TestSQLiteIsAskedWhetherTheTransactionSurvived(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY);
		CREATE TRIGGER no BEFORE INSERT ON t WHEN new.id = 2 BEGIN SELECT RAISE(ROLLBACK, 'no'); END;
		INSERT INTO t VALUES (1)`); err != nil {
		t.Fatal(err)
	}
	for id, gone := range map[int]bool{1: false, 2: true} { // a duplicate key, then the trigger
		for _, lane := range scopeLanes {
			var cause error
			err := lane.inTx(db, NewStmtCache(), nil, func(s *TxStmtCache) error {
				_, cause = s.Tx().Exec("INSERT INTO t VALUES (?)", id)
				_ = s.Observe(EngineSQLite, cause)
				return nil
			})
			if cause == nil || !gone && err != nil || errors.Is(err, ErrTxAborted) != gone || errors.Is(err, cause) != gone {
				t.Errorf("%s, id %d: cause = %v, scope = %v", lane.name, id, cause, err)
			}
		}
	}
}

func TestPanicInJoinedScopeIsTheCause(t *testing.T) {
	t.Parallel()
	for _, value := range []any{errors.New("boom"), "text"} {
		db, _ := newWireTxDB(t, &mockDriverConfig{})
		err := RunTxWithRetry(context.Background(), db, nil, nil, nil, func(s *TxStmtCache) error {
			defer func() {
				if recover() != value {
					t.Error("the panic did not pass through the joined scope")
				}
			}()
			return RunTxWithRetry(context.Background(), db, s, nil, nil, func(*TxStmtCache) error { panic(value) })
		})
		// the outer callback recovered and returned its zero result
		want := fmt.Sprintf("sqlgen: the transaction can only be rolled back, a pipeline or a joined scope in it failed: sqlgen: a joined transaction scope panicked: %v", value)
		if cause, ok := value.(error); !errors.Is(err, ErrTxRollbackOnly) || ok && !errors.Is(err, cause) || err.Error() != want {
			t.Errorf("err = %v, want %s", err, want)
		}
	}
}

type numberedError uint16

func (e numberedError) Error() string  { return "numbered" }
func (e numberedError) Number() uint16 { return uint16(e) }

type fieldError struct {
	Number uint16
	Text   string
}

func (*fieldError) Error() string { return "field" }

// Driver codes are found anywhere in an error tree, and read from the types of drivers the runtime does not import.
func TestDriverCodes(t *testing.T) {
	t.Parallel()
	joined := errors.Join(errors.New("other"), fmt.Errorf("x: %w", numberedError(1213)))
	if !transientDatabaseCode(joined) || mysqlErrorNumber(joined) != 1213 || transientDatabaseCode(errors.Join(errors.New("other"))) {
		t.Error("a code inside errors.Join")
	}
	const pkg = "github.com/CAFxX/sqlgen/runtime/rt"
	if n, ok := driverField(&fieldError{Number: 1205}, pkg, "fieldError", "Number"); !ok || n != 1205 {
		t.Errorf("driverField = %d, %v", n, ok)
	}
	for _, field := range []string{"Text", "Missing"} {
		if _, ok := driverField(&fieldError{}, pkg, "fieldError", field); ok {
			t.Errorf("driverField read %s", field)
		}
	}
	if _, ok := driverField(numberedError(1), pkg, "numberedError", "Number"); ok {
		t.Error("driverField read a non-struct")
	}
}
