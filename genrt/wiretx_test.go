package genrt

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// mockWireTxConn is a mockWireConn that can also run a whole transaction in one call.
type mockWireTxConn struct {
	mockWireConn
}

func (w *mockWireTxConn) ExecTxPipeline(ctx context.Context, txOpts *sql.TxOptions, ops []PipelineOp) error {
	w.cfg.wireTxCalls.Add(1)
	if h := w.cfg.wireTxHandler; h != nil {
		return h(ctx, txOpts, ops)
	}
	for i := range ops {
		ops[i].RowCount = 1
		if ops[i].Decorators.ProduceCond != nil {
			ops[i].CondVal, ops[i].CondSet = true, true
		}
	}
	return nil
}

var wireTxTestDesc = &QueryDescriptor{
	StmtID:    7,
	StmtVerb:  VerbUpdate,
	StaticSQL: "UPDATE items SET score = 1",
	Segments:  []string{"UPDATE items SET score = 1", ""},
	Slots:     []Slot{{Kind: SlotBranchGuardWhere}},
}

func queueTestExec(p *Pipeline) *ExecFuture {
	return p.QueueExec(7, wireTxTestDesc, RenderInput{}, MakeVariantKey(7, 0, 0, 0), nil, nil, nil)
}

func newWireTxDB(t *testing.T, cfg *mockDriverConfig) (*sql.DB, *StmtCache) {
	t.Helper()
	cache := NewStmtCache()
	t.Cleanup(func() { _ = cache.Close() })
	return newMockDB(t, cfg), cache
}

func pipelineTx(ctx context.Context, db *sql.DB, cache *StmtCache, txOpts *sql.TxOptions, opts []TxOption, fn func(p *Pipeline) error) error {
	return RunPipelineTx(ctx, db, cache, nil, true, EnginePostgres, txOpts, opts, fn)
}

func TestRunPipelineTxWireSingleCall(t *testing.T) {
	t.Parallel()
	cfg := &mockDriverConfig{enableWireTx: true}
	var gotOpts *sql.TxOptions
	var gotOps int
	cfg.wireTxHandler = func(ctx context.Context, txOpts *sql.TxOptions, ops []PipelineOp) error {
		gotOpts, gotOps = txOpts, len(ops)
		for i := range ops {
			if ops[i].SQL == "" {
				t.Errorf("op %d reached the wire pipeliner unrendered", i)
			}
			ops[i].RowCount = 3
		}
		return nil
	}
	db, cache := newWireTxDB(t, cfg)
	want := &sql.TxOptions{Isolation: sql.LevelSerializable, ReadOnly: true}
	var f1, f2 *ExecFuture
	err := pipelineTx(context.Background(), db, cache, want, nil, func(p *Pipeline) error {
		f1 = queueTestExec(p)
		f2 = queueTestExec(p)
		return nil
	})
	if err != nil {
		t.Fatalf("PipelineTx: %v", err)
	}
	if gotOpts != want || gotOps != 2 {
		t.Fatalf("ExecTxPipeline got opts=%v ops=%d", gotOpts, gotOps)
	}
	for i, f := range []*ExecFuture{f1, f2} {
		if n, err := f.RowsAffected(); err != nil || n != 3 {
			t.Fatalf("future %d: RowsAffected = %d, %v", i, n, err)
		}
	}
	if b, c := cfg.beginCalls.Load(), cfg.commitCalls.Load(); b != 0 || c != 0 {
		t.Fatalf("driver BeginTx/Commit must not be used on the wire path, got %d/%d", b, c)
	}
	if st := cache.Stats(); st.WirePipelines != 1 || st.SequentialPipelines != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestRunPipelineTxWireRetries(t *testing.T) {
	t.Parallel()
	serialization := &mockError{msg: "could not serialize access", sqlState: "40001"}
	cases := []struct {
		name      string
		failures  []error // returned by successive ExecTxPipeline calls; then success
		wantCalls int64
		wantErr   error
		wantStrip bool // the returned error must not be a *CommitError
	}{
		{"retry on a statement error", []error{serialization, serialization}, 3, nil, false},
		{"retry on a commit-time serialization failure", []error{&CommitError{Err: serialization}}, 2, nil, false},
		{"a connection drop during COMMIT is not retried", []error{&CommitError{Err: io.ErrUnexpectedEOF}}, 1, io.ErrUnexpectedEOF, true},
		{"permanent errors are not retried", []error{errors.New("boom")}, 1, nil, false},
		// the batch committed and only reading a result failed: the outcome is known, a retry would apply
		// the writes twice (even when the read error looks like a connection drop)
		{"a committed batch whose result could not be read is not retried", []error{fmt.Errorf("%w: %w", ErrCommittedResultUnreadable, io.ErrUnexpectedEOF)}, 1, ErrCommittedResultUnreadable, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			onEveryLane(t, func(t *testing.T, lane scopeLane) {
				cfg := &mockDriverConfig{enableWireTx: true}
				var n int
				cfg.wireTxHandler = func(context.Context, *sql.TxOptions, []PipelineOp) error {
					n++
					if n <= len(tc.failures) {
						return tc.failures[n-1]
					}
					return nil
				}
				db, cache := newWireTxDB(t, cfg)
				builds := 0
				err := lane.pipelineTx(db, cache,
					[]TxOption{WithTxRetry(TxRetryPolicy{MaxRetries: 5, BaseDelay: time.Microsecond, MaxDelay: time.Microsecond})},
					func(p *Pipeline) error { builds++; queuePgExec(p); return nil })
				if got := cfg.wireTxCalls.Load(); got != tc.wantCalls {
					t.Fatalf("ExecTxPipeline calls = %d, want %d (err=%v)", got, tc.wantCalls, err)
				}
				if int64(builds) != tc.wantCalls {
					t.Fatalf("build ran %d times, want one per attempt (%d)", builds, tc.wantCalls)
				}
				switch {
				case tc.wantErr != nil:
					if !errors.Is(err, tc.wantErr) {
						t.Fatalf("err = %v, want %v", err, tc.wantErr)
					}
				case tc.name == "permanent errors are not retried":
					if err == nil || err.Error() != "boom" {
						t.Fatalf("err = %v", err)
					}
				default:
					if err != nil {
						t.Fatalf("err = %v", err)
					}
				}
				var ce *CommitError
				if errors.As(err, &ce) {
					t.Fatalf("CommitError marker leaked to the caller: %v", err)
				}
				if st := cache.Stats(); int64(st.WirePipelines) != tc.wantCalls || st.SequentialPipelines != 0 {
					t.Fatalf("stats = %+v, want %d wire pipelines", st, tc.wantCalls)
				}
			})
		})
	}
}

func TestRunPipelineTxRetryStopsWhenContextEnds(t *testing.T) {
	t.Parallel()
	cfg := &mockDriverConfig{enableWireTx: true}
	cfg.wireTxHandler = func(context.Context, *sql.TxOptions, []PipelineOp) error {
		return &mockError{msg: "deadlock detected", sqlState: "40P01"}
	}
	db, cache := newWireTxDB(t, cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := pipelineTx(ctx, db, cache, nil,
		[]TxOption{WithTxRetry(TxRetryPolicy{MaxRetries: 1000, BaseDelay: time.Second, MaxDelay: time.Second})},
		func(p *Pipeline) error { queueTestExec(p); return nil })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
}

func TestRunPipelineTxBuildErrorsNeverTouchTheDatabase(t *testing.T) {
	t.Parallel()
	cfg := &mockDriverConfig{enableWireTx: true}
	db, cache := newWireTxDB(t, cfg)
	boom := errors.New("build failed")
	if err := pipelineTx(context.Background(), db, cache, nil, nil, func(p *Pipeline) error {
		queueTestExec(p)
		return boom
	}); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	// an invalid argument recorded while queuing is surfaced by the flush, still without any I/O
	err := pipelineTx(context.Background(), db, cache, nil, nil, func(p *Pipeline) error {
		p.setBuildError(boom)
		queueTestExec(p)
		return nil
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	// nothing queued: no transaction at all
	if err := pipelineTx(context.Background(), db, cache, nil, nil, func(p *Pipeline) error { return nil }); err != nil {
		t.Fatalf("empty PipelineTx: %v", err)
	}
	if cfg.wireTxCalls.Load() != 0 || cfg.beginCalls.Load() != 0 {
		t.Fatalf("the database was used: wireTx=%d begin=%d", cfg.wireTxCalls.Load(), cfg.beginCalls.Load())
	}
	if st := cache.Stats(); st.WirePipelines != 0 || st.SequentialPipelines != 0 {
		t.Fatalf("stats = %+v", st)
	}
	defer func() {
		if r := recover(); r != "panic in build" {
			t.Fatalf("recover() = %v", r)
		}
	}()
	_ = pipelineTx(context.Background(), db, cache, nil, nil, func(p *Pipeline) error { panic("panic in build") })
}

func TestFlushInsidePipelineTxIsRejected(t *testing.T) {
	t.Parallel()
	cfg := &mockDriverConfig{enableWireTx: true}
	db, cache := newWireTxDB(t, cfg)
	var flushErr error
	err := pipelineTx(context.Background(), db, cache, nil, nil, func(p *Pipeline) error {
		queueTestExec(p)
		flushErr = p.Flush()
		return nil
	})
	if err != nil {
		t.Fatalf("PipelineTx: %v", err)
	}
	if !errors.Is(flushErr, ErrFlushInPipelineTx) {
		t.Fatalf("Flush inside PipelineTx = %v", flushErr)
	}
	if cfg.wireTxCalls.Load() != 1 {
		t.Fatalf("the transaction must still flush the pipeline once, calls = %d", cfg.wireTxCalls.Load())
	}
}

func TestStandalonePipelineUsesWireTxPipeliner(t *testing.T) {
	t.Parallel()
	cfg := &mockDriverConfig{enableWireTx: true}
	db, cache := newWireTxDB(t, cfg)
	p := NewPipeline(context.Background(), db, cache, nil, true, EnginePostgres)
	f := queueTestExec(p)
	if err := p.Flush(); err != nil {
		t.Fatal(err)
	}
	if n, _ := f.RowsAffected(); n != 1 || cfg.wireTxCalls.Load() != 1 || cfg.wireCalls.Load() != 0 || cfg.beginCalls.Load() != 0 {
		t.Fatalf("rows=%d wireTx=%d wire=%d begin=%d", n, cfg.wireTxCalls.Load(), cfg.wireCalls.Load(), cfg.beginCalls.Load())
	}
	if st := cache.Stats(); st.WirePipelines != 1 || st.SequentialPipelines != 0 {
		t.Fatalf("stats = %+v", st)
	}

	// A COMMIT failure is reported to a standalone caller without the internal marker.
	cfg.wireTxHandler = func(context.Context, *sql.TxOptions, []PipelineOp) error {
		return &CommitError{Err: io.ErrUnexpectedEOF}
	}
	p = NewPipeline(context.Background(), db, cache, nil, true, EnginePostgres)
	queueTestExec(p)
	err := p.Flush()
	var ce *CommitError
	if !errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &ce) {
		t.Fatalf("err = %v", err)
	}
}

// A driver that only implements wire.Pipeliner cannot begin/commit by itself: PipelineTx falls back to
// BeginTx + one wire call for the operations + Commit.
func TestRunPipelineTxWithPlainWirePipeliner(t *testing.T) {
	t.Parallel()
	cfg := &mockDriverConfig{enableWire: true}
	db, cache := newWireTxDB(t, cfg)
	var f *ExecFuture
	if err := pipelineTx(context.Background(), db, cache, nil, nil, func(p *Pipeline) error { f = queueTestExec(p); return nil }); err != nil {
		t.Fatal(err)
	}
	if n, _ := f.RowsAffected(); n != 1 {
		t.Fatalf("rows = %d", n)
	}
	if cfg.beginCalls.Load() != 1 || cfg.wireCalls.Load() != 1 || cfg.commitCalls.Load() != 1 {
		t.Fatalf("begin=%d wire=%d commit=%d", cfg.beginCalls.Load(), cfg.wireCalls.Load(), cfg.commitCalls.Load())
	}
	if st := cache.Stats(); st.WirePipelines != 1 || st.SequentialPipelines != 0 {
		t.Fatalf("stats = %+v", st)
	}

	// An error from the wire call rolls the transaction back.
	cfg.wireHandler = func(context.Context, []PipelineOp) error { return errors.New("wire failed") }
	err := pipelineTx(context.Background(), db, cache, nil, nil, func(p *Pipeline) error { queueTestExec(p); return nil })
	if err == nil || err.Error() != "wire failed" || cfg.rollbackCalls.Load() != 1 {
		t.Fatalf("err=%v rollbacks=%d", err, cfg.rollbackCalls.Load())
	}
}

func TestRunPipelineTxPortablePathCommitErrors(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"sequential", "plain wire"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			cfg := &mockDriverConfig{enableWire: mode == "plain wire"}
			db, cache := newWireTxDB(t, cfg)

			// serialization failure at COMMIT is retried, with the whole attempt re-built
			cfg.failCommit, cfg.failCommitOnce = &mockError{msg: "serialize", sqlState: "40001"}, true
			builds := 0
			err := pipelineTx(context.Background(), db, cache, nil,
				[]TxOption{WithTxRetry(TxRetryPolicy{MaxRetries: 2, BaseDelay: time.Microsecond})},
				func(p *Pipeline) error { builds++; queueTestExec(p); return nil })
			if err != nil || builds != 2 || cfg.commitCalls.Load() != 2 {
				t.Fatalf("err=%v builds=%d commits=%d", err, builds, cfg.commitCalls.Load())
			}

			// a connection drop at COMMIT is surfaced as is, and not retried
			cfg.failCommit = io.ErrUnexpectedEOF
			err = pipelineTx(context.Background(), db, cache, nil,
				[]TxOption{WithTxRetry(TxRetryPolicy{MaxRetries: 2, BaseDelay: time.Microsecond})},
				func(p *Pipeline) error { queueTestExec(p); return nil })
			var ce *CommitError
			if !errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &ce) {
				t.Fatalf("err = %v", err)
			}
			cfg.failCommit = nil

			// BeginTx failure
			cfg.failBegin = errors.New("no connection")
			err = pipelineTx(context.Background(), db, cache, nil, nil, func(p *Pipeline) error { queueTestExec(p); return nil })
			if err == nil || err.Error() != "no connection" {
				t.Fatalf("err = %v", err)
			}
			cfg.failBegin = nil

			st := cache.Stats()
			if mode == "sequential" && (st.SequentialPipelines == 0 || st.WirePipelines != 0) {
				t.Fatalf("stats = %+v", st)
			}
			if mode == "plain wire" && (st.WirePipelines == 0 || st.SequentialPipelines != 0) {
				t.Fatalf("stats = %+v", st)
			}
		})
	}
}

func TestRunPipelineTxPortablePathRollsBackOnFailureAndPanic(t *testing.T) {
	t.Parallel()
	cfg := &mockDriverConfig{}
	db, cache := newWireTxDB(t, cfg)

	cfg.failExec = errors.New("exec failed")
	err := pipelineTx(context.Background(), db, cache, nil, nil, func(p *Pipeline) error { queueTestExec(p); return nil })
	if err == nil || cfg.rollbackCalls.Load() != 1 || cfg.commitCalls.Load() != 0 {
		t.Fatalf("err=%v rollbacks=%d commits=%d", err, cfg.rollbackCalls.Load(), cfg.commitCalls.Load())
	}
	cfg.failExec = nil

	func() {
		defer func() {
			if r := recover(); r != "scan exploded" {
				t.Fatalf("recover() = %v", r)
			}
		}()
		_ = pipelineTx(context.Background(), db, cache, nil, nil, func(p *Pipeline) error {
			f := queueTestExec(p)
			f.op.OnDone = func(int64, error) { panic("scan exploded") }
			return nil
		})
	}()
	if cfg.rollbackCalls.Load() != 2 {
		t.Fatalf("a panic while the transaction is open must roll it back, rollbacks = %d", cfg.rollbackCalls.Load())
	}
}

func TestRunPipelineTxInsideUserManagedTransaction(t *testing.T) {
	t.Parallel()
	cfg := &mockDriverConfig{enableWire: true}
	db, cache := newWireTxDB(t, cfg)
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	tc := NewTxStmtCache(tx)
	var f *ExecFuture
	err = RunPipelineTx(context.Background(), db, cache, tc, true, EnginePostgres, nil, nil, func(p *Pipeline) error {
		f = queueTestExec(p)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := f.RowsAffected(); n != 1 || cfg.wireCalls.Load() != 1 || cfg.beginCalls.Load() != 1 || cfg.commitCalls.Load() != 0 {
		t.Fatalf("rows=%d wire=%d begin=%d commit=%d", n, cfg.wireCalls.Load(), cfg.beginCalls.Load(), cfg.commitCalls.Load())
	}
	boom := errors.New("build failed")
	if err := RunPipelineTx(context.Background(), db, cache, tc, true, EnginePostgres, nil, nil, func(*Pipeline) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	if st := cache.Stats(); st.WirePipelines != 1 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestWireTxPipelinerOnTheOnlyConnection(t *testing.T) {
	t.Parallel()
	// MaxOpenConns(1): the batch takes the only connection, BEGIN and COMMIT included, as on a larger pool.
	cfg := &mockDriverConfig{enableWireTx: true}
	db, cache := newWireTxDB(t, cfg)
	db.SetMaxOpenConns(1)
	for _, run := range []func() error{
		func() error { return runTestPipelineTx(db, cache) },
		func() error {
			p := NewPipeline(context.Background(), db, cache, nil, true, EnginePostgres)
			queueTestExec(p)
			return p.Flush()
		},
	} {
		if err := run(); err != nil {
			t.Fatal(err)
		}
	}
	if cfg.wireTxCalls.Load() != 2 || cfg.beginCalls.Load() != 0 || cfg.wireCalls.Load() != 0 {
		t.Fatalf("wireTx=%d begin=%d wire=%d", cfg.wireTxCalls.Load(), cfg.beginCalls.Load(), cfg.wireCalls.Load())
	}
	if st := cache.Stats(); st.WirePipelines != 2 || st.SequentialPipelines != 0 {
		t.Fatalf("%+v", st)
	}

	// A context that is already canceled cannot get a connection: the error surfaces from BeginTx.
	db.SetMaxOpenConns(0)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := pipelineTx(ctx, db, cache, nil, nil, func(p *Pipeline) error { queueTestExec(p); return nil })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
}

// A transaction (a sequential pipeline's, an InTx attempt, a generated multi-chunk insert's) holds a
// connection of the pool: with the others taken by a transaction of the caller's, neither it nor the run that
// committed it may wait for the prepare of a statement. Here the prepare does not end before the run returned,
// so a run that waited for it would deadlock the bubble. A pool of one connection runs the statement as text.
func TestTransactionNeverWaitsForAPrepare(t *testing.T) {
	t.Parallel()
	runs := []struct {
		name string
		run  func(ctx context.Context, db *sql.DB, cache *StmtCache) error
	}{
		{"standalone pipeline", func(ctx context.Context, db *sql.DB, cache *StmtCache) error {
			p := NewPipeline(ctx, db, cache, nil, true, EnginePostgres)
			queueTestExec(p)
			return p.Flush()
		}},
		{"PipelineTx", func(ctx context.Context, db *sql.DB, cache *StmtCache) error {
			return pipelineTx(ctx, db, cache, nil, nil, func(p *Pipeline) error { queueTestExec(p); return nil })
		}},
		{"InTx", func(ctx context.Context, db *sql.DB, cache *StmtCache) error {
			return RunTxWithRetry(ctx, db, nil, nil, nil, nil, func(tc *TxStmtCache) error {
				key := MakeVariantKey(7, 0, 0, 0)
				_, err := cache.Exec(ctx, db, tc, true, key, 7, 0, 0, nil, DialectDollar, wireTxTestDesc,
					&RenderInput{})
				return err
			})
		}},
		{"sqlgen.DB InTx", func(ctx context.Context, db *sql.DB, cache *StmtCache) error {
			return DBInTx(ctx, &DB{db: db, cache: cache}, nil, func(tx Tx) error {
				key := MakeVariantKey(7, 0, 0, 0)
				_, err := cache.Exec(ctx, db, tx.tc, true, key, 7, 0, 0, nil, DialectDollar, wireTxTestDesc,
					&RenderInput{})
				return err
			})
		}},
		// the chunked inserts of the generated packages wrap their own transaction as one of the caller's
		{"generated autoTx insert", func(ctx context.Context, db *sql.DB, cache *StmtCache) error {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			tc := NewTxStmtCache(tx)
			defer func() { _ = tc.Close(); _ = tx.Rollback() }()
			key := MakeVariantKey(7, 0, 0, 0)
			if _, err := cache.Exec(ctx, db, tc, true, key, 7, 0, 100, nil, DialectDollar, wireTxTestDesc,
				&RenderInput{}); err != nil {
				return err
			}
			return CommitTx(ctx, tx)
		}},
	}
	for _, r := range runs {
		for _, conns := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s, %d connections", r.name, conns), func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) {
					cache := NewStmtCache(withPromoteThreshold(1)) // promotion on first use
					t.Cleanup(func() { _ = cache.Close() })
					returned := make(chan struct{})
					cfg := &mockDriverConfig{prepareHook: func(string) { <-returned }}
					db := newMockDB(t, cfg)
					db.SetMaxOpenConns(conns)
					ctx := context.Background()
					if conns == 2 {
						userTx, err := db.BeginTx(ctx, nil)
						if err != nil {
							t.Fatal(err)
						}
						defer func() { _ = userTx.Rollback() }()
					}
					for i := range 2 {
						if err := r.run(ctx, db, cache); err != nil {
							t.Fatalf("run %d: %v", i, err)
						}
						if i == 0 {
							close(returned)
						}
						awaitPrepares(cache)
						// the first run starts the prepare; the second runs the statement
						st, n := cache.Stats(), map[bool]int{true: 1}[conns > 1]
						if st.Promotions != uint64(n) || st.ActivePrepared != n || st.PreparedHits != uint64(i*n) ||
							cfg.prepareCalls.Load() != int64(n) {
							t.Fatalf("run %d: %d prepares, %+v", i, cfg.prepareCalls.Load(), st)
						}
					}
				})
			})
		}
	}
}

func TestWireTxPipelinerHelpers(t *testing.T) {
	t.Parallel()
	if wireTxPipelinerOf(struct{}{}) != nil || wireTxPipelinerOf(&pipelineConnWrapper{Conn: &mockConn{}}) != nil {
		t.Fatal("a connection without ExecTxPipeline must not be reported as wireTxPipeliner")
	}
	raw := &mockWireTxConn{}
	if wireTxPipelinerOf(raw) == nil || wireTxPipelinerOf(&pipelineConnWrapper{Conn: raw}) == nil {
		t.Fatal("a wireTxPipeliner must be found directly and behind WrapConnector")
	}
	w := &pipelineConnWrapper{Conn: &mockConn{}}
	if err := w.ExecTxPipeline(context.Background(), nil, nil); !errors.Is(err, driver.ErrSkip) {
		t.Fatalf("err = %v", err)
	}
	var nilCache *StmtCache
	nilCache.noteWire() // must not panic

	ce := &CommitError{Err: io.EOF}
	if ce.Error() != io.EOF.Error() || !errors.Is(ce, io.EOF) {
		t.Fatalf("CommitError = %v", ce)
	}
}

func TestWireResultKinds(t *testing.T) {
	t.Parallel()
	cond := &PipelineCond{kind: condRowsGt}
	cases := []struct {
		name string
		op   PipelineOp
		want WireResultKind
	}{
		{"plain exec", PipelineOp{Decorators: OpDecorators{AssertRows: -1}}, WireResultCommandTag},
		{"exec with assertion", PipelineOp{Decorators: OpDecorators{AssertRows: 1}}, WireResultGuarded},
		{"exec with condition", PipelineOp{Decorators: OpDecorators{AssertRows: -1, ProduceCond: cond}}, WireResultGuarded},
		{"row query", PipelineOp{HasResultCols: true, Decorators: OpDecorators{AssertRows: 1, ProduceCond: cond}}, WireResultRows},
		{"abort", PipelineOp{Decorators: OpDecorators{AssertRows: -1, IsAbort: true}}, WireResultDiscard},
	}
	for _, tc := range cases {
		if got := tc.op.WireResult(); got != tc.want {
			t.Errorf("%s: WireResult = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// A second If over the same future needs its own server-side recording: the branch gates of its
// operations read sqlgen.c<ID> for that ID, so it must be set by the SQL of the producing operation.
func TestExtraConditionsAreRecordedServerSide(t *testing.T) {
	t.Parallel()
	get := &QueryDescriptor{
		Name: "Get", StmtID: 2, StmtVerb: VerbSelect,
		StaticSQL:      "SELECT id FROM t WHERE id = $1",
		Segments:       []string{"SELECT ", " FROM t WHERE id = ", ""},
		Slots:          []Slot{{Kind: SlotSelectCols}, {Kind: SlotScalar}},
		SelectColExprs: []string{"id"},
	}
	upd := &QueryDescriptor{
		Name: "Upd", StmtID: 3, StmtVerb: VerbUpdate,
		StaticSQL: "UPDATE t SET v = v + $1 WHERE id = $2",
		Segments:  []string{"UPDATE t SET v = v + ", " WHERE ", "id = ", "", ""},
		Slots:     []Slot{{Kind: SlotScalar}, {Kind: SlotBranchGuardOpen}, {Kind: SlotScalar}, {Kind: SlotBranchGuardClose}},
	}
	p := NewPipeline(context.Background(), nil, nil, nil, true, EnginePostgres)
	f := QueueRow[int64](p, 2, get, RenderInput{}, MakeVariantKey(2, 0, 0, 0), nil, nil, nil,
		func(s RowScanner, dst *int64) error { return s.Scan(dst) })
	p.If(f.Found(), func(p *Pipeline) { p.QueueExec(3, upd, RenderInput{}, MakeVariantKey(3, 0, 0, 0), nil, nil, nil) })
	p.If(f.NotFound(), nil).Else(func(p *Pipeline) { p.QueueExec(3, upd, RenderInput{}, MakeVariantKey(3, 0, 0, 0), nil, nil, nil) })
	p.If(f.RowsGe(1), nil)
	p.syncOpsFromPtrs()
	renderPipelineBatch(context.Background(), nil, DialectDollar, nil, nil, p.ops)

	op := p.ops[0]
	if len(op.ExtraConds) != 2 || len(op.Decorators.ExtraConds) != 2 {
		t.Fatalf("ExtraConds = %d / %d", len(op.ExtraConds), len(op.Decorators.ExtraConds))
	}
	for _, want := range []string{
		"_sqlgen_cond AS (SELECT COUNT(*) AS _cnt, set_config('sqlgen.c1'",
		"_sqlgen_x2 AS (SELECT COUNT(*) AS _cnt, set_config('sqlgen.c2'",
		"_sqlgen_x3 AS (SELECT COUNT(*) AS _cnt, set_config('sqlgen.c3'",
		"(SELECT _ok FROM _sqlgen_x2) AS _x2",
		"AND _f._x3 IS NOT NULL",
	} {
		if !strings.Contains(op.SQL, want) {
			t.Fatalf("SQL lacks %q:\n%s", want, op.SQL)
		}
	}
	if est := estimateOpBytes(op.Desc, &op.Input, &op.Decorators); est < len(op.SQL) {
		t.Fatalf("estimateOpBytes = %d < rendered %d", est, len(op.SQL))
	}

	// an exec producer reads every guard in the target list of its final SELECT, with and without an
	// assertion (a guard the statement never reads would be pruned by the planner)
	exec := PipelineOp{Desc: upd, Decorators: OpDecorators{AssertRows: -1, ProduceCond: &PipelineCond{kind: condRowsGt}, CondID: 1,
		ExtraConds: []ProducedCond{{CondID: 2, Cond: &PipelineCond{kind: condRowsEq, threshold: 1}}}}}
	for _, assert := range []int64{-1, 1} {
		exec.Decorators.AssertRows = assert
		ops := []PipelineOp{exec}
		renderPipelineBatch(context.Background(), nil, DialectDollar, nil, nil, ops)
		if !strings.Contains(ops[0].SQL, "SELECT (SELECT COUNT(*) FROM _sqlgen_op) AS _cnt") ||
			!strings.Contains(ops[0].SQL, "(SELECT _ok FROM _sqlgen_cond) AS _c, (SELECT _ok FROM _sqlgen_x2) AS _x2") ||
			strings.Contains(ops[0].SQL, "(SELECT _ok FROM _sqlgen_chk) AS _a") != (assert >= 0) {
			t.Fatalf("assert=%d: unexpected SQL:\n%s", assert, ops[0].SQL)
		}
		if est := estimateOpBytes(upd, &RenderInput{}, &exec.Decorators); est < len(ops[0].SQL) {
			t.Fatalf("estimateOpBytes = %d < rendered %d", est, len(ops[0].SQL))
		}
	}

	// values read back from the server win over the Go evaluation
	p2 := NewPipeline(context.Background(), nil, nil, nil, true, EnginePostgres)
	f2 := QueueRow[int64](p2, 2, get, RenderInput{}, MakeVariantKey(2, 0, 0, 0), nil, nil, nil,
		func(s RowScanner, dst *int64) error { return s.Scan(dst) })
	r1 := p2.If(f2.Found(), nil)
	r2 := p2.If(f2.NotFound(), nil)
	p2.syncOpsFromPtrs()
	p2.ops[0].CondVal, p2.ops[0].CondSet = true, true
	p2.ops[0].ExtraConds[0].Val, p2.ops[0].ExtraConds[0].Set = true, true // the Go evaluation would say false
	if err := p2.executePipelineOps(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	if !r1.Taken(0) || !r2.Taken(0) {
		t.Fatalf("taken = %v / %v", r1.Taken(0), r2.Taken(0))
	}
}

// Wrapping a wrapped connector again is harmless: it returns the same connector.
func TestWrapConnectorIsIdempotent(t *testing.T) {
	t.Parallel()
	w := WrapConnector(&mockConnector{cfg: &mockDriverConfig{}})
	if WrapConnector(w) != w {
		t.Fatal("WrapConnector wrapped its own result again")
	}
}

// forwardingConnector stands for a third-party driver wrapper: wrap keeps some of a wire connection's methods.
type forwardingConnector struct {
	*mockConnector
	wrap func(*mockWireTxConn) driver.Conn
}

func (c forwardingConnector) Connect(context.Context) (driver.Conn, error) {
	return c.wrap(&mockWireTxConn{mockWireConn{mockConn{cfg: c.cfg}}}), nil
}

// describesOnly is wire.ParamDescriber's DescribeParams alone.
type describesOnly interface {
	DescribeParams(ctx context.Context, sqls []string) ([][]string, error)
}

// Each wire method a wrapper forwards counts on its own: the connection takes the single-round-trip paths the
// forwarded ones allow, and a pipeline that needs a dropped one runs sequentially. A change to the driver
// contract must not take the wire path away from a connection that forwards only a part of it.
func TestPartiallyForwardedWireConnection(t *testing.T) {
	t.Parallel()
	nothing := func(c *mockWireTxConn) driver.Conn { return struct{ driver.Conn }{c} }
	plainOnly := func(c *mockWireTxConn) driver.Conn {
		return struct {
			driver.Conn
			wirePipeliner
		}{c, c}
	}
	txOnly := func(c *mockWireTxConn) driver.Conn {
		return struct {
			driver.Conn
			wireTxPipeliner
		}{c, c}
	}
	describeOnly := func(c *mockWireTxConn) driver.Conn { // DescribeParams without RoundsFloat4OnlyInBinary
		return struct {
			driver.Conn
			wireTxPipeliner
			describesOnly
		}{c, c, c}
	}
	describing := func(c *mockWireTxConn) driver.Conn {
		return struct {
			driver.Conn
			wireTxPipeliner
			paramDescriber
		}{c, c, c}
	}
	floats := &QueryDescriptor{StmtID: 9, StmtVerb: VerbUpdate, Segments: []string{"UPDATE items SET score = ", ""},
		Slots: []Slot{{Kind: SlotScalar}}}
	exec := func(p *Pipeline) { queueTestExec(p) }
	// their arguments need wire.ParamDescriber (float32 on any server, the others on one that rounds a float4 only
	// in binary, which a connection that cannot say is taken to be); the Try block needs wire.TryPipeliner
	arg := func(v any) func(*Pipeline) { return func(p *Pipeline) { fwdPlain(p, floats, v) } }
	block := func(p *Pipeline) { try(p, exec) }

	standalone := func(db *sql.DB, cache *StmtCache, build func(*Pipeline)) error {
		p := NewPipeline(context.Background(), db, cache, nil, true, EnginePostgres)
		build(p)
		return p.Flush()
	}
	ownTx := func(db *sql.DB, cache *StmtCache, build func(*Pipeline)) error {
		return pipelineTx(context.Background(), db, cache, nil, nil, func(p *Pipeline) error { build(p); return nil })
	}
	userTx := func(db *sql.DB, cache *StmtCache, build func(*Pipeline)) error {
		tx, err := db.Begin()
		if err != nil {
			return err
		}
		tc := NewTxStmtCache(tx)
		p := NewPipeline(context.Background(), db, cache, tc, true, EnginePostgres)
		build(p)
		return errors.Join(p.Flush(), tc.Close(), tx.Rollback())
	}

	const wired = NumFallbackReasons // not a fallback
	for _, tc := range []struct {
		name          string
		wrap          func(*mockWireTxConn) driver.Conn
		flush         func(*sql.DB, *StmtCache, func(*Pipeline)) error
		build         func(*Pipeline)
		plain, wireTx int64 // calls of ExecPipeline and ExecTxPipeline
		fallback      FallbackReason
	}{
		{"nothing, standalone", nothing, standalone, exec, 0, 0, FallbackNotWireConn},
		{"nothing, PipelineTx", nothing, ownTx, exec, 0, 0, FallbackNotWireConn},
		{"nothing, caller's tx", nothing, userTx, exec, 0, 0, FallbackNotWireConn},
		{"ExecPipeline, standalone", plainOnly, standalone, exec, 1, 0, wired},
		{"ExecPipeline, PipelineTx", plainOnly, ownTx, exec, 1, 0, wired},
		{"ExecPipeline, caller's tx", plainOnly, userTx, exec, 1, 0, wired},
		{"ExecTxPipeline, standalone", txOnly, standalone, exec, 0, 1, wired},
		{"ExecTxPipeline, PipelineTx", txOnly, ownTx, exec, 0, 1, wired},
		{"ExecTxPipeline, caller's tx", txOnly, userTx, exec, 0, 0, FallbackNotWireConn},
		{"no describer, float32", txOnly, ownTx, arg(float32(0.1)), 0, 0, FallbackServer},
		{"no describer, float64", txOnly, ownTx, arg(0.1), 0, 0, FallbackServer},
		{"no describer, a large int", txOnly, ownTx, arg(int64(1<<24 + 1)), 0, 0, FallbackServer},
		{"no describer, numbers a float32 holds", txOnly, ownTx, arg([]float64{0.5, 1 << 24}), 0, 1, wired},
		{"half a describer, float64", describeOnly, ownTx, arg(0.1), 0, 0, FallbackServer},
		{"a describer, float64", describing, ownTx, arg(0.1), 0, 1, wired},
		{"no RunsTryBlocks", txOnly, ownTx, block, 0, 0, FallbackTry},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := &mockDriverConfig{}
			db := sql.OpenDB(WrapConnector(forwardingConnector{&mockConnector{cfg: cfg}, tc.wrap}))
			t.Cleanup(func() { _ = db.Close() })
			cache := NewStmtCache()
			t.Cleanup(func() { _ = cache.Close() })
			if err := tc.flush(db, cache, tc.build); err != nil {
				t.Fatal(err)
			}
			if p, x := cfg.wireCalls.Load(), cfg.wireTxCalls.Load(); p != tc.plain || x != tc.wireTx {
				t.Errorf("ExecPipeline %d, ExecTxPipeline %d, want %d, %d", p, x, tc.plain, tc.wireTx)
			}
			st := cache.Stats()
			if tc.fallback == wired {
				if st.SequentialPipelines != 0 || reasonSum(st) != 0 {
					t.Errorf("fell back: %+v", st)
				}
			} else if st.SequentialPipelines != 1 || st.FallbackReasons[tc.fallback] != 1 || reasonSum(st) != 1 {
				t.Errorf("want one %v fallback, got %+v", tc.fallback, st)
			}
		})
	}
}
