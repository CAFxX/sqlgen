package genrt

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"testing"
)

func newHandleDB(t testing.TB, cfg *mockDriverConfig, opts ...CacheOption) *DB {
	t.Helper()
	d := OpenDB(newMockDB(t, cfg), opts)
	t.Cleanup(func() { _ = DBClose(&d) })
	return &d
}

// engineExecDesc is wireTxTestDesc as generated code registers it for engine.
func engineExecDesc(engine Engine) *QueryDescriptor {
	return &QueryDescriptor{StmtID: 7, StmtVerb: VerbUpdate, StaticSQL: wireTxTestDesc.StaticSQL, Segments: wireTxTestDesc.Segments, Slots: wireTxTestDesc.Slots, engine: engine}
}

func queueOn(p *Pipeline, desc *QueryDescriptor) *ExecFuture {
	return p.QueueExec(7, desc, RenderInput{}, MakeVariantKey(7, 0, 0, 0), nil, nil, nil)
}

const (
	stepStatement   = iota // a direct statement of the transaction
	stepRun                // a pipeline of it
	stepAbort              // a pipeline that ends in an Abort
	stepAssert             // a pipeline with a failing assertion
	stepApplication        // the callback returns an error of its own
	numSteps
)

// scriptStep is one thing a transaction callback does.
type scriptStep struct {
	kind      int
	fault     error // what the database answers, in the first failFor attempts
	failFor   int
	propagate bool // the callback returns the step's error instead of carrying on
}

type txScript struct {
	engine     Engine
	retries    int
	steps      []scriptStep
	returnLast bool // at the end the callback returns the last error it swallowed
	failCommit error
}

func randomScript(r *rand.Rand) txScript {
	faults := []error{
		nil, nil, nil,
		&mockError{msg: "unique", sqlState: "23505"},
		&mockError{msg: "serialize", sqlState: "40001"},
		&mockError{msg: "deadlock", errCode: 1213},
		&mockError{msg: "duplicate", errCode: 1062},
		io.ErrUnexpectedEOF,
		errors.New("cannot encode"),
	}
	s := txScript{engine: []Engine{EnginePostgres, EngineMySQL, EngineCockroachDB}[r.IntN(3)], retries: r.IntN(3), returnLast: r.IntN(3) == 0}
	if r.IntN(6) == 0 {
		s.failCommit = faults[3+r.IntN(len(faults)-3)]
	}
	for range 1 + r.IntN(5) {
		kind := r.IntN(numSteps)
		if kind == stepApplication && r.IntN(3) != 0 {
			kind = stepRun
		}
		s.steps = append(s.steps, scriptStep{kind: kind, fault: faults[r.IntN(len(faults))], failFor: 1 + r.IntN(3), propagate: r.IntN(4) == 0})
	}
	return s
}

// play runs the script on lane and returns everything an application and a database could observe of it.
func (s txScript) play(t *testing.T, lane scopeLane) []string {
	t.Helper()
	cfg := &mockDriverConfig{failCommit: s.failCommit, failQuery: errors.New("no variables here")}
	db, cache := newWireTxDB(t, cfg)
	desc := engineExecDesc(s.engine)
	var trace []string
	note := func(what string, err error) { trace = append(trace, fmt.Sprintf("%s: %v", what, err)) }
	attempts := 0
	opts := []TxOption{WithTxRetry(TxRetryPolicy{MaxRetries: s.retries, BaseDelay: 1, MaxDelay: 1})}
	err := lane.inTx(db, cache, opts, func(tc *TxStmtCache) error {
		attempts++
		var swallowed error
		for i, step := range s.steps {
			fault := step.fault
			if attempts > step.failFor {
				fault = nil
			}
			cfg.mu.Lock()
			cfg.failExec = fault
			cfg.mu.Unlock()
			var err error
			var future *ExecFuture
			switch step.kind {
			case stepStatement:
				_, err = cache.Exec(context.Background(), db, tc, false, MakeVariantKey(7, 0, 0, 0), 7, 0, 0, nil, s.engine.dialect(), desc, &RenderInput{})
			case stepRun, stepAbort, stepAssert:
				err = lane.run(db, cache, tc, s.engine, func(p *Pipeline) {
					future = queueOn(p, desc)
					if step.kind == stepAssert {
						future.AssertRows(2)
					}
					if step.kind == stepAbort {
						p.Abort(fmt.Errorf("abort %d", i))
					}
				})
				_, got := future.RowsAffected()
				note("future", got)
			case stepApplication:
				note("application", nil)
				return fmt.Errorf("application error at step %d", i)
			}
			note(fmt.Sprintf("step %d", i), err)
			if err != nil {
				swallowed = err
				if step.propagate {
					return fmt.Errorf("use case: %w", err)
				}
			}
		}
		if s.returnLast {
			return swallowed
		}
		return nil
	})
	note("InTx", err)
	return append(trace, fmt.Sprintf("attempts %d, begins %d, executions %d, commits %d, rollbacks %d, rollback-only %v, aborted %v",
		attempts, cfg.beginCalls.Load(), cfg.execCalls.Load(), cfg.commitCalls.Load(), cfg.rollbackCalls.Load(),
		errors.Is(err, ErrTxRollbackOnly), errors.Is(err, ErrTxAborted)))
}

// Whatever a transaction callback does, a sqlgen.DB's InTx behaves exactly like the generated InTx: the same
// errors, attempts, statements sent, commits and rollbacks. And on both, a transaction in which something
// dooming happened is never committed.
func TestHandleTransactionsBehaveLikeGeneratedOnes(t *testing.T) {
	t.Parallel()
	const scripts, shards = 800, 8
	for shard := range shards {
		t.Run(fmt.Sprint(shard), func(t *testing.T) {
			t.Parallel()
			for seed := shard; seed < scripts; seed += shards {
				s := randomScript(rand.New(rand.NewPCG(1, uint64(seed))))
				generated, handle := s.play(t, scopeLanes[0]), s.play(t, scopeLanes[1])
				if !slices.Equal(generated, handle) {
					t.Fatalf("seed %d, %+v:\ngenerated:\n%s\nhandle:\n%s", seed, s, strings.Join(generated, "\n"), strings.Join(handle, "\n"))
				}
				doomed := false
				for _, step := range s.steps {
					// in the last attempt a committed transaction ran every step; a pipeline that failed dooms it
					if step.kind == stepAbort || step.kind == stepAssert {
						doomed = true
					}
				}
				summary := handle[len(handle)-1]
				if doomed && !strings.Contains(summary, "commits 0") {
					t.Fatalf("seed %d: a transaction with a failed pipeline was committed:\n%s", seed, strings.Join(handle, "\n"))
				}
			}
		})
	}
}

// The scope of a DB's InTx is a field of the Tx: it enters the process-wide registry only when the *sql.Tx is
// asked for, so that views of it share the scope, and leaves it when InTx and those views are done.
func TestHandleScopeEntersTheRegistryOnlyThroughSQL(t *testing.T) {
	t.Parallel()
	registered := func(tx *sql.Tx) *txScope {
		txScopes.mu.Lock()
		defer txScopes.mu.Unlock()
		return txScopes.live[tx]
	}
	for _, tc := range []struct {
		name     string
		viewOpen bool // a view made of SQL() is still open when InTx returns
		viewFail bool // a statement of the view aborts the transaction
	}{{"closed view", false, false}, {"view left open", true, false}, {"failing view", false, true}, {"failing view left open", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := &mockDriverConfig{}
			d := newHandleDB(t, cfg)
			var tx *sql.Tx
			var view *TxStmtCache
			var held Tx
			err := DBInTx(context.Background(), d, nil, func(h Tx) error {
				held = h
				if registered(h.tc.tx) != nil {
					t.Error("InTx registered its scope")
				}
				tx = TxSQL(&h)
				if TxSQL(&h) != tx || registered(tx) != h.tc.scope {
					t.Error("SQL() did not publish the scope of the Tx")
				}
				view = NewTxStmtCache(tx) // WithTx, or Join
				if view.scope != h.tc.scope {
					t.Error("a view of SQL() has a scope of its own")
				}
				if tc.viewFail {
					cfg.failExec = &mockError{msg: "unique", sqlState: "23505"}
					_ = scopeExec(d.cache, d.db, view, EnginePostgres)
					cfg.failExec = nil
					if err := TxRun(context.Background(), &h, queuePgExec); !errors.Is(err, ErrTxAborted) {
						t.Errorf("Run after the view's statement aborted the transaction: %v", err)
					}
				} else if err := TxRun(context.Background(), &h, queuePgExec); err != nil {
					t.Error(err)
				}
				if !tc.viewOpen {
					_ = view.Close()
				}
				return nil
			})
			if tc.viewFail != errors.Is(err, ErrTxAborted) || !tc.viewFail && err != nil {
				t.Fatalf("InTx: %v", err)
			}
			if TxSQL(&held) != tx { // after the end: the same *sql.Tx, and nothing new is registered
				t.Fatal("SQL() of an ended Tx")
			}
			if got := registered(tx) != nil; got != tc.viewOpen {
				t.Fatalf("registered after InTx: %v, want %v", got, tc.viewOpen)
			}
			if tc.viewFail { // a view made after everything ended still refuses
				_ = view.Close()
				late := NewTxStmtCache(tx)
				if err := scopeExec(d.cache, d.db, late, EnginePostgres); !errors.Is(err, ErrTxAborted) {
					t.Fatalf("a later view of an aborted transaction: %v", err)
				}
				_ = late.Close()
			}
			_ = view.Close()
			if registered(tx) != nil {
				t.Fatal("the registry kept the scope of an ended transaction")
			}
		})
	}
}

// A Tx cannot be used once its InTx attempt ended, however it ended, or once a joined one was closed:
// nothing reaches the database.
func TestEndedTxRefusesEverything(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	for name, end := range map[string]func(t *testing.T, d *DB) Tx{
		"committed": func(t *testing.T, d *DB) (held Tx) {
			if err := DBInTx(context.Background(), d, nil, func(h Tx) error { held = h; return nil }); err != nil {
				t.Fatal(err)
			}
			return held
		},
		"rolled back": func(t *testing.T, d *DB) (held Tx) {
			if err := DBInTx(context.Background(), d, nil, func(h Tx) error { held = h; return boom }); err != boom {
				t.Fatal(err)
			}
			return held
		},
		"panicked": func(t *testing.T, d *DB) (held Tx) {
			defer func() {
				if recover() != boom {
					t.Error("the panic did not pass through InTx")
				}
			}()
			_ = DBInTx(context.Background(), d, nil, func(h Tx) error { held = h; panic(boom) })
			return held
		},
		"joined, closed": func(t *testing.T, d *DB) Tx {
			tx, err := d.db.BeginTx(context.Background(), nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = tx.Rollback() })
			j := JoinTx(d, tx)
			if err := errors.Join(TxClose(&j), TxClose(&j)); err != nil {
				t.Fatal(err)
			}
			return j
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := &mockDriverConfig{}
			d := newHandleDB(t, cfg)
			held := end(t, d)
			if name == "panicked" && cfg.rollbackCalls.Load() != 1 {
				t.Fatalf("rollbacks = %d", cfg.rollbackCalls.Load())
			}
			ran := false
			if err := TxRun(context.Background(), &held, func(*Pipeline) { ran = true }); !errors.Is(err, sql.ErrTxDone) || ran {
				t.Errorf("Run: %v, callback ran: %v", err, ran)
			}
			target := TargetOf(&held)
			for what, call := range map[string]func() error{
				"exec": func() error {
					_, err := target.Cache.Exec(context.Background(), target.DB, target.TxCache, true, MakeVariantKey(7, 0, 0, 0), 7, 0, 0, nil, DialectDollar, pgExecDesc, &RenderInput{})
					return err
				},
				"query": func() error {
					_, _, err := target.Cache.Query(context.Background(), target.DB, target.TxCache, true, MakeVariantKey(7, 0, 0, 0), 7, 0, 0, nil, DialectDollar, pgExecDesc, &RenderInput{})
					return err
				},
				"query row": func() error {
					_, _, err := target.Cache.QueryRow(context.Background(), target.DB, target.TxCache, true, MakeVariantKey(7, 0, 0, 0), 7, 0, 0, nil, DialectDollar, pgExecDesc, &RenderInput{})
					return err
				},
				"pipeline": func() error {
					p := NewPipeline(context.Background(), target.DB, target.Cache, target.TxCache, true, EnginePostgres)
					queuePgExec(p)
					return p.Flush()
				},
				"chunked": func() error {
					return RunTxWithRetry(context.Background(), target.DB, nil, target.TxCache, nil, nil, func(*TxStmtCache) error { return nil })
				},
			} {
				if err := call(); !errors.Is(err, sql.ErrTxDone) || errors.Is(err, ErrTxRollbackOnly) {
					t.Errorf("%s: %v", what, err)
				}
			}
			if n := cfg.execCalls.Load() + cfg.queryCalls.Load() + cfg.wireCalls.Load(); n != 0 {
				t.Errorf("%d statements reached the database", n)
			}
		})
	}
}

// A Run whose callback panics or leaves through runtime.Goexit sends nothing, expires the pipeline and, in a
// transaction InTx manages, dooms it even if the panic is recovered. A transaction the caller joined stays theirs.
func TestRunThatDoesNotReturn(t *testing.T) {
	t.Parallel()
	for name, leave := range map[string]func(){"panic": func() { panic("boom") }, "goexit": runtime.Goexit} {
		for _, joined := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/joined %v", name, joined), func(t *testing.T) {
				t.Parallel()
				cfg := &mockDriverConfig{}
				d := newHandleDB(t, cfg)
				var kept *Pipeline
				var future *ExecFuture
				body := func(h Tx) error {
					done := make(chan struct{})
					go func() {
						defer close(done)
						defer func() { _ = recover() }()
						_ = TxRun(context.Background(), &h, func(p *Pipeline) {
							kept, future = p, queueOn(p, pgExecDesc)
							leave()
						})
						t.Error("Run returned")
					}()
					<-done
					if _, err := future.RowsAffected(); !errors.Is(err, errDidNotReturn) {
						t.Errorf("future: %v", err)
					}
					if _, err := queueOn(kept, pgExecDesc).RowsAffected(); !errors.Is(err, ErrPipelineRan) {
						t.Errorf("queued after it: %v", err)
					}
					err := TxRun(context.Background(), &h, func(*Pipeline) {}) // nothing queued: the scope's state
					if joined != (err == nil) || !joined && !errors.Is(err, ErrTxRollbackOnly) {
						t.Errorf("the scope after it: %v", err)
					}
					return nil
				}
				if joined {
					tx, err := d.db.BeginTx(context.Background(), nil)
					if err != nil {
						t.Fatal(err)
					}
					defer func() { _ = tx.Rollback() }()
					j := JoinTx(d, tx)
					_ = body(j)
				} else if err := DBInTx(context.Background(), d, nil, body); !errors.Is(err, ErrTxRollbackOnly) || cfg.commitCalls.Load() != 0 {
					t.Errorf("InTx: %v, commits = %d", err, cfg.commitCalls.Load())
				}
				if cfg.execCalls.Load() != 0 {
					t.Errorf("executions = %d", cfg.execCalls.Load())
				}
			})
		}
	}
}

// The pipelines of DB.Pipeline and DB.PipelineTx (and of the generated PipelineTx) expire when their callback
// does not return normally, and nothing is sent.
func TestBuildThatDoesNotSucceedSendsNothing(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	entry := map[string]func(d *DB, build func(*Pipeline) error) error{
		"Pipeline":   func(d *DB, b func(*Pipeline) error) error { return DBPipeline(context.Background(), d, b) },
		"PipelineTx": func(d *DB, b func(*Pipeline) error) error { return DBPipelineTx(context.Background(), d, nil, b) },
		"generated PipelineTx": func(d *DB, b func(*Pipeline) error) error {
			return pipelineTx(context.Background(), d.db, d.cache, nil, nil, b)
		},
	}
	for name, run := range entry {
		for _, panics := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/panic %v", name, panics), func(t *testing.T) {
				t.Parallel()
				cfg := &mockDriverConfig{enableWireTx: true}
				d := newHandleDB(t, cfg)
				var kept *Pipeline
				var future *ExecFuture
				func() {
					defer func() {
						if r := recover(); panics != (r == boom) {
							t.Errorf("recovered %v", r)
						}
					}()
					err := run(d, func(p *Pipeline) error {
						kept, future = p, queueOn(p, pgExecDesc)
						if panics {
							panic(boom)
						}
						return boom
					})
					if err != boom {
						t.Errorf("err = %v", err)
					}
				}()
				want := boom
				if panics {
					want = errDidNotReturn
				}
				if _, err := future.RowsAffected(); !errors.Is(err, want) {
					t.Errorf("future: %v, want %v", err, want)
				}
				if _, err := queueOn(kept, pgExecDesc).RowsAffected(); !errors.Is(err, ErrPipelineRan) {
					t.Errorf("queued after it: %v", err)
				}
				if n := cfg.wireCalls.Load() + cfg.wireTxCalls.Load() + cfg.beginCalls.Load() + cfg.execCalls.Load(); n != 0 {
					t.Errorf("%d database calls", n)
				}
			})
		}
	}
}

// ReadOnly and Isolation reach BEGIN (or the single-round-trip transaction) on every entry point that begins a
// transaction; options that are nil, repeated, contradict a *sql.TxOptions or ask for another mode of a
// transaction that exists are refused before anything is sent.
func TestTransactionOptions(t *testing.T) {
	t.Parallel()
	serializable := TxIsolation(sql.LevelSerializable)
	retry := WithTxRetry(DefaultRetryPolicy())
	for name, tc := range map[string]struct {
		given   *sql.TxOptions
		opts    []TxOption
		want    sql.TxOptions
		refused string
	}{
		"none":              {},
		"read only":         {opts: []TxOption{TxReadOnly()}, want: sql.TxOptions{ReadOnly: true}},
		"isolation":         {opts: []TxOption{serializable, retry}, want: sql.TxOptions{Isolation: sql.LevelSerializable}},
		"both":              {opts: []TxOption{TxReadOnly(), serializable}, want: sql.TxOptions{Isolation: sql.LevelSerializable, ReadOnly: true}},
		"given":             {given: &sql.TxOptions{ReadOnly: true}, opts: []TxOption{retry}, want: sql.TxOptions{ReadOnly: true}},
		"nil option":        {opts: []TxOption{nil}, refused: "a nil transaction option"},
		"retry twice":       {opts: []TxOption{retry, retry}, refused: "WithTxRetry was passed twice"},
		"isolation twice":   {opts: []TxOption{serializable, TxIsolation(sql.LevelDefault)}, refused: "Isolation was passed twice"},
		"read only twice":   {opts: []TxOption{TxReadOnly(), TxReadOnly()}, refused: "ReadOnly was passed twice"},
		"given and options": {given: &sql.TxOptions{}, opts: []TxOption{TxReadOnly()}, refused: "both a *sql.TxOptions and"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			cfg := &mockDriverConfig{}
			d := newHandleDB(t, cfg)
			wireCfg := &mockDriverConfig{enableWireTx: true}
			var sent []sql.TxOptions
			wireCfg.wireTxHandler = func(_ context.Context, o *sql.TxOptions, _ []PipelineOp) error {
				if o == nil {
					o = &sql.TxOptions{}
				}
				sent = append(sent, *o)
				return nil
			}
			wired := newHandleDB(t, wireCfg)
			ran := 0
			build := func(p *Pipeline) error { ran++; queuePgExec(p); return nil }
			body := func(*TxStmtCache) error { ran++; return nil }
			errs := map[string]error{
				"generated InTx":       RunTxWithRetry(ctx, d.db, nil, nil, tc.given, tc.opts, body),
				"generated PipelineTx": RunPipelineTx(ctx, wired.db, wired.cache, nil, true, EnginePostgres, tc.given, tc.opts, build),
			}
			if tc.given == nil {
				errs["DB.InTx"] = DBInTx(ctx, d, tc.opts, func(Tx) error { ran++; return nil })
				errs["DB.PipelineTx"] = DBPipelineTx(ctx, wired, tc.opts, build)
			}
			for what, err := range errs {
				if tc.refused == "" && err != nil || tc.refused != "" && (!errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), tc.refused)) {
					t.Errorf("%s: %v, want refusal %q", what, err, tc.refused)
				}
			}
			if tc.refused != "" {
				if ran != 0 || cfg.beginCalls.Load() != 0 || len(sent) != 0 {
					t.Errorf("a refused call ran %d callbacks, %d BEGINs, %d batches", ran, cfg.beginCalls.Load(), len(sent))
				}
				return
			}
			want := driver.TxOptions{Isolation: driver.IsolationLevel(tc.want.Isolation), ReadOnly: tc.want.ReadOnly}
			if cfg.lastTxOptions != want {
				t.Errorf("BEGIN got %+v, want %+v", cfg.lastTxOptions, want)
			}
			for _, o := range sent {
				if o != tc.want {
					t.Errorf("the batch got %+v, want %+v", o, tc.want)
				}
			}
			// a transaction that exists has its modes already; a retry policy is accepted and not used
			err := RunTxWithRetry(ctx, d.db, nil, nil, nil, nil, func(s *TxStmtCache) error {
				err := RunTxWithRetry(ctx, d.db, nil, s, tc.given, tc.opts, body)
				if wants := tc.want != (sql.TxOptions{}) || tc.given != nil; wants != errors.Is(err, ErrInvalidArgument) {
					t.Errorf("joined InTx: %v", err)
				}
				err = RunPipelineTx(ctx, d.db, d.cache, s, true, EnginePostgres, tc.given, tc.opts, build)
				if wants := tc.want != (sql.TxOptions{}) || tc.given != nil; wants != errors.Is(err, ErrInvalidArgument) {
					t.Errorf("joined PipelineTx: %v", err)
				}
				return nil
			})
			if err != nil {
				t.Error(err)
			}
		})
	}
}

// With WithWire(WireOff) nothing takes the single-round-trip path, on connections that could: every pipeline
// runs statement by statement and is counted under FallbackWireOff.
func TestWireOffRunsEverythingSequentially(t *testing.T) {
	t.Parallel()
	for _, wireTx := range []bool{true, false} {
		t.Run(fmt.Sprintf("transaction pipeliner %v", wireTx), func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			cfg := &mockDriverConfig{enableWireTx: wireTx, enableWire: true}
			d := newHandleDB(t, cfg, WithWire(WireOff))
			var futures []*ExecFuture
			build := func(p *Pipeline) error { futures = append(futures, queueOn(p, pgExecDesc)); return nil }
			err := errors.Join(
				DBPipeline(ctx, d, build),
				DBPipelineTx(ctx, d, nil, build),
				DBInTx(ctx, d, nil, func(h Tx) error { return TxRun(ctx, &h, func(p *Pipeline) { _ = build(p) }) }),
				pipelineTx(ctx, d.db, d.cache, nil, nil, build),
			)
			if err != nil {
				t.Fatal(err)
			}
			for i, f := range futures {
				if n, err := f.RowsAffected(); n != 1 || err != nil {
					t.Errorf("future %d: %d, %v", i, n, err)
				}
			}
			st := DBStats(d)
			if st.WirePipelines != 0 || st.SequentialPipelines != 4 || st.FallbackReasons[FallbackWireOff] != 4 {
				t.Errorf("stats = %+v", st)
			}
			if w, e, b, c := cfg.wireCalls.Load()+cfg.wireTxCalls.Load(), cfg.execCalls.Load(), cfg.beginCalls.Load(), cfg.commitCalls.Load(); w != 0 || e != 4 || b != 4 || c != 4 {
				t.Errorf("batches %d, statements %d, BEGINs %d, COMMITs %d", w, e, b, c)
			}
			if got := FallbackWireOff.String(); got != "wire-off" || !strings.Contains(FallbackWireOff.detail(), "WireOff") {
				t.Errorf("FallbackWireOff = %q, %q", got, FallbackWireOff.detail())
			}
		})
	}
}

// A DB's pipeline takes its engine from the first statement queued on it. Without any statement there is nothing
// to ask a database for.
func TestHandlePipelineEngine(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stop := errors.New("stop")
	cfg := &mockDriverConfig{}
	d := newHandleDB(t, cfg)

	// two engines in one pipeline
	err := DBPipeline(ctx, d, func(p *Pipeline) error {
		p.Abort(stop) // no statement: fixes nothing
		queueOn(p, engineExecDesc(EngineMySQL))
		queueOn(p, pgExecDesc)
		return nil
	})
	if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "generated for postgres and cannot run on a pipeline for mysql") {
		t.Errorf("mixed engines: %v", err)
	}
	// a hand-built descriptor without an engine still runs on the database
	if err := DBPipeline(ctx, d, func(p *Pipeline) error { queueOn(p, wireTxTestDesc); return nil }); err != nil || cfg.execCalls.Load() != 1 {
		t.Errorf("descriptor without engine: %v, executions %d", err, cfg.execCalls.Load())
	}
	// a multi-row statement with no rows fixes the engine too, and is held to it like any other
	for name, build := range map[string]func(p *Pipeline){
		"no-op first":     func(p *Pipeline) { QueueSliceNoop[int64](p, pgExecDesc); queueOn(p, engineExecDesc(EngineSQLite)) },
		"statement first": func(p *Pipeline) { queueOn(p, engineExecDesc(EngineSQLite)); QueueSliceNoop[int64](p, pgExecDesc) },
		"two no-ops": func(p *Pipeline) {
			QueueSliceNoop[int64](p, engineExecDesc(EngineSQLite))
			QueueSliceNoop[int64](p, pgExecDesc)
		},
	} {
		err := DBPipeline(ctx, d, func(p *Pipeline) error { build(p); return nil })
		if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "cannot run on a pipeline for") {
			t.Errorf("engine of a no-op, %s: %v", name, err)
		}
	}
	// what is queued after a pipeline ran changes nothing about what it reported
	var ran *Pipeline
	var noop *ExecFuture
	if err := DBPipeline(ctx, d, func(p *Pipeline) error { ran, noop = p, p.QueueExecNoop(); return nil }); err != nil {
		t.Fatal(err)
	}
	queueOn(ran, engineExecDesc(EngineMySQL))
	QueueSliceNoop[int64](ran, engineExecDesc(EngineMySQL))
	if res, err := noop.Result(); err != nil {
		t.Error(err)
	} else if _, err := res.LastInsertId(); !errors.Is(err, ErrLastInsertIDNotAvailable) {
		t.Errorf("LastInsertId after a late statement: %v", err)
	}
	// nothing but Abort and a statement with no rows: the Abort is reported, whatever the database would say
	down := newHandleDB(t, &mockDriverConfig{failBegin: io.ErrUnexpectedEOF})
	abortAfterNoop := func(p *Pipeline) error { QueueSliceNoop[int64](p, pgExecDesc); p.Abort(stop); return nil }
	for name, err := range map[string]error{
		"Pipeline":   DBPipeline(ctx, down, abortAfterNoop),
		"PipelineTx": DBPipelineTx(ctx, down, nil, abortAfterNoop),
	} {
		if !errors.Is(err, stop) || errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("%s of an Abort after a no-op: %v", name, err)
		}
	}

	before := cfg.beginCalls.Load()
	var empty *ExecFuture
	var rows *SliceFuture[int64]
	if err := DBPipeline(ctx, d, func(p *Pipeline) error {
		empty = p.QueueExecNoop()
		p.If(empty.Found(), func(p *Pipeline) { p.Abort(stop) })
		rows = QueueSliceNoop[int64](p, nil)
		return nil
	}); err != nil {
		t.Fatalf("client-side only: %v", err)
	}
	if got, err := rows.Get(); len(got) != 0 || err != nil {
		t.Errorf("rows = %v, %v", got, err)
	}
	res, err := empty.Result()
	if err != nil {
		t.Fatal(err)
	}
	if n, err := res.RowsAffected(); n != 0 || err != nil {
		t.Errorf("rows affected = %d, %v", n, err)
	}
	if _, err := res.LastInsertId(); !errors.Is(err, ErrLastInsertIDNotAvailable) {
		t.Errorf("LastInsertId without an engine: %v", err)
	}
	for name, run := range map[string]func() error{
		"Pipeline":   func() error { return DBPipeline(ctx, d, func(p *Pipeline) error { p.Abort(stop); return nil }) },
		"PipelineTx": func() error { return DBPipelineTx(ctx, d, nil, func(p *Pipeline) error { p.Abort(stop); return nil }) },
		"assertion": func() error {
			return DBPipeline(ctx, d, func(p *Pipeline) error { p.QueueExecNoop().AssertRows(1); return nil })
		},
	} {
		if err := run(); !errors.Is(err, stop) && !errors.Is(err, ErrAssertionFailed) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if cfg.beginCalls.Load() != before {
		t.Errorf("a pipeline with nothing to send began a transaction")
	}
	// in a transaction, a failing one is a failed Run
	if err := DBInTx(ctx, d, nil, func(h Tx) error {
		_ = TxRun(ctx, &h, func(p *Pipeline) { p.Abort(stop) })
		return nil
	}); !errors.Is(err, ErrTxRollbackOnly) || !errors.Is(err, stop) {
		t.Errorf("InTx: %v", err)
	}
}

// A sqlgen.DB holds a fast slot for every statement registered before it was opened; WithPrepared(false) keeps
// any cache from preparing, slots included.
func TestFastSlotsAndWithoutPrepared(t *testing.T) {
	t.Parallel()
	register := func(name string) *QueryDescriptor {
		return RegisterDescriptor(EnginePostgres, &QueryDescriptor{Name: name, StmtVerb: VerbUpdate, StaticSQL: "UPDATE " + name + " SET x = 1", Segments: []string{"UPDATE " + name + " SET x = 1"}})
	}
	early := register("early")
	for _, prepared := range []bool{true, false} {
		t.Run(fmt.Sprint(prepared), func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			cfg := &mockDriverConfig{}
			d := newHandleDB(t, cfg, WithPrepared(prepared))
			late := register(fmt.Sprintf("late_%v", prepared))
			target := TargetOf(d)
			if target.TxCache != nil || target.DB != d.db {
				t.Fatalf("target = %+v", target)
			}
			slot := target.Cache.slot(early.StmtID)
			if slot == nil || target.Cache.slot(late.StmtID) != nil || target.Cache.slot(^uint32(0)) != nil {
				t.Fatalf("slots: early %p, late %p", slot, target.Cache.slot(late.StmtID))
			}
			old := NewStmtCache()
			if old.slot(early.StmtID) != nil || (*StmtCache)(nil).slot(early.StmtID) != nil {
				t.Fatal("a cache that no sqlgen.DB opened has slots")
			}
			exec := func(desc *QueryDescriptor) {
				t.Helper()
				key := MakeVariantKey(desc.StmtID, 0, 0, 0)
				if _, err := target.Cache.Exec(ctx, target.DB, nil, true, key, desc.StmtID, 0, 0, target.Cache.slot(desc.StmtID), DialectDollar, desc, &RenderInput{}); err != nil {
					t.Fatal(err)
				}
			}
			for range 5 {
				exec(early)
				exec(late)
			}
			if err := DBPipeline(ctx, d, func(p *Pipeline) error {
				if p.Slot(early.StmtID) != slot {
					t.Error("the pipeline's slot is not the cache's")
				}
				p.QueueExec(early.StmtID, early, RenderInput{}, MakeVariantKey(early.StmtID, 0, 0, 0), p.Slot(early.StmtID), nil, nil)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if got := slot.Load() != nil; got != prepared {
				t.Errorf("slot filled: %v", got)
			}
			st := DBStats(d)
			if prepared && (st.ActivePrepared != 2 || st.PreparedHits < 6) || !prepared && (cfg.prepareCalls.Load() != 0 || st.PreparedHits != 0) {
				t.Errorf("prepares %d, stats %+v", cfg.prepareCalls.Load(), st)
			}
			if err := DBClose(d); err != nil || slot.Load() != nil {
				t.Errorf("Close: %v, slot %v", err, slot.Load())
			}
		})
	}
	for last, want := range map[uint32]int{0: 1, 7: 8, maxSlots - 2: maxSlots - 1, maxSlots: maxSlots, ^uint32(0): maxSlots} {
		if got := slotTableLen(last); got != want {
			t.Errorf("slotTableLen(%d) = %d, want %d", last, got, want)
		}
	}
}

// Misuse of the handles that cannot be reported as an error panics, saying what to do instead.
func TestInvalidHandlesPanic(t *testing.T) {
	t.Parallel()
	d := newHandleDB(t, &mockDriverConfig{})
	for name, tc := range map[string]struct {
		call func()
		want string
	}{
		"Open nil":    {func() { OpenDB(nil, nil) }, "Open of a nil *sql.DB"},
		"Join nil":    {func() { JoinTx(d, nil) }, "Join of a nil *sql.Tx"},
		"nil handle":  {func() { TargetOf(nil) }, "nil sqlgen.Handle"},
		"zero DB":     {func() { TargetOf(&DB{}) }, "zero *sqlgen.DB"},
		"nil DB":      {func() { DBStats(nil) }, "zero *sqlgen.DB"},
		"zero DB run": {func() { _ = DBPipeline(context.Background(), &DB{}, nil) }, "zero *sqlgen.DB"},
		"zero Tx":     {func() { TargetOf(&Tx{}) }, "zero *sqlgen.Tx"},
		"nil Tx":      {func() { TxSQL(nil) }, "zero *sqlgen.Tx"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			defer func() {
				if got := fmt.Sprint(recover()); !strings.HasPrefix(got, "sqlgen: ") || !strings.Contains(got, tc.want) {
					t.Errorf("panic = %s, want %q", got, tc.want)
				}
			}()
			tc.call()
		})
	}
}

// The Tx of an InTx callback is ended by InTx, not by Close.
func TestCloseOfAManagedTxIsRefused(t *testing.T) {
	t.Parallel()
	cfg := &mockDriverConfig{}
	d := newHandleDB(t, cfg)
	if err := DBInTx(context.Background(), d, nil, func(h Tx) error {
		if err := TxClose(&h); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("Close: %v", err)
		}
		return TxRun(context.Background(), &h, queuePgExec) // still usable
	}); err != nil || cfg.commitCalls.Load() != 1 {
		t.Errorf("InTx: %v", err)
	}
	if err := DBInTx(context.Background(), newHandleDB(t, &mockDriverConfig{failBegin: io.ErrUnexpectedEOF}), nil, func(Tx) error { return nil }); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("BEGIN failure: %v", err)
	}
}
