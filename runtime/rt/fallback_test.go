package rt

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
)

// The sequential fallback is observable: CacheStats.FallbackReasons says why, and a Queries made with
// WithWire(WireRequired) turns every fallback into an error before anything is sent.

// markedConnector is a connector whose driver is marked as a wire driver that cannot batch in a user
// transaction (what mysqlwire reports).
type markedConnector struct{ driver.Connector }

func (c markedConnector) Driver() driver.Driver { return MarkWireDriver(c.Connector.Driver()) }

func reasonSum(st CacheStats) (sum uint64) {
	for _, n := range st.FallbackReasons {
		sum += n
	}
	return sum
}

func runTestPipelineTx(db *sql.DB, cache *StmtCache) error {
	return pipelineTx(context.Background(), db, cache, nil, nil, func(p *Pipeline) error {
		queueTestExec(p)
		return nil
	})
}

func TestFallbackReasonsAreCounted(t *testing.T) {
	t.Parallel()
	t.Run("a plain driver", func(t *testing.T) {
		t.Parallel()
		db, cache := newWireTxDB(t, &mockDriverConfig{})
		if err := runTestPipelineTx(db, cache); err != nil {
			t.Fatal(err)
		}
		st := cache.Stats()
		if st.SequentialPipelines != 1 || st.FallbackReasons[FallbackNotWireConn] != 1 || reasonSum(st) != 1 {
			t.Fatalf("stats %+v", st)
		}
	})
	t.Run("a driver that declines the batch", func(t *testing.T) {
		t.Parallel()
		cfg := &mockDriverConfig{enableWireTx: true}
		cfg.wireTxHandler = func(context.Context, *sql.TxOptions, []PipelineOp) error {
			return NotApplicable(FallbackPacketSize, "batch of %d bytes exceeds max_allowed_packet", 99)
		}
		db, cache := newWireTxDB(t, cfg)
		if err := runTestPipelineTx(db, cache); err != nil {
			t.Fatal(err)
		}
		st := cache.Stats()
		if st.SequentialPipelines != 1 || st.FallbackReasons[FallbackPacketSize] != 1 || reasonSum(st) != 1 {
			t.Fatalf("stats %+v", st)
		}
	})
	t.Run("a driver that declines without a reason", func(t *testing.T) {
		t.Parallel()
		cfg := &mockDriverConfig{enableWireTx: true}
		cfg.wireTxHandler = func(context.Context, *sql.TxOptions, []PipelineOp) error { return ErrWireNotApplicable }
		db, cache := newWireTxDB(t, cfg)
		if err := runTestPipelineTx(db, cache); err != nil {
			t.Fatal(err)
		}
		if st := cache.Stats(); st.FallbackReasons[FallbackOther] != 1 || reasonSum(st) != st.SequentialPipelines {
			t.Fatalf("stats %+v", st)
		}
	})
	t.Run("a wire flush is not a fallback", func(t *testing.T) {
		t.Parallel()
		cfg := &mockDriverConfig{enableWireTx: true}
		cfg.wireTxHandler = func(_ context.Context, _ *sql.TxOptions, ops []PipelineOp) error { return nil }
		db, cache := newWireTxDB(t, cfg)
		if err := runTestPipelineTx(db, cache); err != nil {
			t.Fatal(err)
		}
		if st := cache.Stats(); st.WirePipelines != 1 || st.SequentialPipelines != 0 || reasonSum(st) != 0 {
			t.Fatalf("stats %+v", st)
		}
	})
	t.Run("one connection, and a transaction of the caller's, on a driver that needs its own", func(t *testing.T) {
		t.Parallel()
		cache := NewStmtCache()
		t.Cleanup(func() { _ = cache.Close() })
		db := sql.OpenDB(markedConnector{&mockConnector{cfg: &mockDriverConfig{}}})
		t.Cleanup(func() { _ = db.Close() })
		db.SetMaxOpenConns(1)
		if err := runTestPipelineTx(db, cache); err != nil {
			t.Fatal(err)
		}
		if st := cache.Stats(); st.FallbackReasons[FallbackSingleConn] != 1 || reasonSum(st) != 1 {
			t.Fatalf("one connection: %+v", st)
		}
		db.SetMaxOpenConns(2)
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		p := NewPipeline(context.Background(), db, cache, NewTxStmtCache(tx), true, EnginePostgres)
		queueTestExec(p)
		if err := p.Flush(); err != nil {
			t.Fatal(err)
		}
		_ = tx.Rollback()
		if st := cache.Stats(); st.FallbackReasons[FallbackUserTx] != 1 || reasonSum(st) != st.SequentialPipelines {
			t.Fatalf("user transaction: %+v", st)
		}
	})
}

func TestWireRequiredRefusesEveryFallback(t *testing.T) {
	t.Parallel()
	newRequired := func(t *testing.T, cfg *mockDriverConfig) (*sql.DB, *StmtCache) {
		db := newMockDB(t, cfg)
		cache := NewStmtCache(WithWire(WireRequired))
		t.Cleanup(func() { _ = cache.Close() })
		return db, cache
	}
	check := func(t *testing.T, err error, cfg *mockDriverConfig, cache *StmtCache, reason FallbackReason, text string) {
		t.Helper()
		if !errors.Is(err, ErrWireNotApplicable) {
			t.Fatalf("error = %v, want ErrWireNotApplicable", err)
		}
		for _, want := range []string{"WireRequired", reason.String(), text} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("error %q lacks %q", err, want)
			}
		}
		if n := cfg.execCalls.Load() + cfg.queryCalls.Load() + cfg.prepareCalls.Load() + cfg.wireCalls.Load(); n != 0 {
			t.Fatalf("%d statements reached the server", n)
		}
		if cfg.beginCalls.Load() != 0 {
			t.Fatalf("a transaction was begun")
		}
		if st := cache.Stats(); st.SequentialPipelines != 0 || reasonSum(st) != 0 {
			t.Fatalf("a refused flush ran nothing: %+v", st)
		}
	}
	t.Run("a plain driver", func(t *testing.T) {
		t.Parallel()
		cfg := &mockDriverConfig{}
		db, cache := newRequired(t, cfg)
		err := runTestPipelineTx(db, cache)
		check(t, err, cfg, cache, FallbackNotWireConn, "sqlgen wire driver")
		// a standalone pipeline, and the error reaches the futures
		p := NewPipeline(context.Background(), db, cache, nil, true, EnginePostgres)
		f := queueTestExec(p)
		check(t, p.Flush(), cfg, cache, FallbackNotWireConn, "sqlgen wire driver")
		if _, err := f.Result(); !errors.Is(err, ErrWireNotApplicable) {
			t.Fatalf("future: %v", err)
		}
	})
	t.Run("a wrapped connector over a driver that runs no batches", func(t *testing.T) {
		t.Parallel()
		cfg := &mockDriverConfig{}
		db := sql.OpenDB(WrapConnector(&mockConnector{cfg: cfg}))
		t.Cleanup(func() { _ = db.Close() })
		cache := NewStmtCache(WithWire(WireRequired))
		t.Cleanup(func() { _ = cache.Close() })
		err := runTestPipelineTx(db, cache)
		check(t, err, cfg, cache, FallbackNotWireConn, "sqlgen wire driver")
		var wre *WireRequiredError
		if !errors.As(err, &wre) || wre.Reason != FallbackNotWireConn || wre.Detail == "" {
			t.Fatalf("errors.As: %v", err)
		}
	})
	t.Run("a driver that declines the batch", func(t *testing.T) {
		t.Parallel()
		cfg := &mockDriverConfig{enableWireTx: true}
		cfg.wireTxHandler = func(context.Context, *sql.TxOptions, []PipelineOp) error {
			return NotApplicable(FallbackTxOptions, "isolation level %v has no equivalent", sql.LevelSnapshot)
		}
		db, cache := newRequired(t, cfg)
		check(t, runTestPipelineTx(db, cache), cfg, cache, FallbackTxOptions, "isolation level")
	})
	t.Run("a transaction of the caller's", func(t *testing.T) {
		t.Parallel()
		cfg := &mockDriverConfig{}
		cache := NewStmtCache(WithWire(WireRequired))
		t.Cleanup(func() { _ = cache.Close() })
		db := sql.OpenDB(markedConnector{&mockConnector{cfg: cfg}})
		t.Cleanup(func() { _ = db.Close() })
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		p := NewPipeline(context.Background(), db, cache, NewTxStmtCache(tx), true, EnginePostgres)
		queueTestExec(p)
		err = p.Flush()
		if !errors.Is(err, ErrWireNotApplicable) || !strings.Contains(err.Error(), FallbackUserTx.String()) || !strings.Contains(err.Error(), "PipelineTx") {
			t.Fatalf("error = %v", err)
		}
		if n := cfg.execCalls.Load() + cfg.queryCalls.Load() + cfg.prepareCalls.Load(); n != 0 {
			t.Fatalf("%d statements reached the server", n)
		}
	})
	t.Run("a wire flush is unaffected", func(t *testing.T) {
		t.Parallel()
		cfg := &mockDriverConfig{enableWireTx: true}
		cfg.wireTxHandler = func(context.Context, *sql.TxOptions, []PipelineOp) error { return nil }
		db, cache := newRequired(t, cfg)
		if err := runTestPipelineTx(db, cache); err != nil {
			t.Fatal(err)
		}
		if st := cache.Stats(); st.WirePipelines != 1 {
			t.Fatalf("stats %+v", st)
		}
	})
}

func TestWithWireRejectsAnUnknownMode(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Fatal("WithWire(WireMode(9)) must panic")
		}
	}()
	WithWire(WireMode(9))
}

func TestFallbackReasonNames(t *testing.T) {
	t.Parallel()
	seen := map[string]bool{}
	for r := FallbackReason(0); r < NumFallbackReasons; r++ {
		if n := r.String(); n == "" || n == "unknown" || seen[n] {
			t.Fatalf("reason %d has name %q", r, n)
		}
		seen[r.String()] = true
	}
	if FallbackReason(NumFallbackReasons).String() != "unknown" {
		t.Fatal("an out-of-range reason must read unknown")
	}
	var nilCache *StmtCache
	nilCache.noteSequential(FallbackStatement) // must not panic
	c := NewStmtCache()
	defer c.Close()
	c.noteSequential(NumFallbackReasons + 3) // an unknown reason is filed under Other
	if st := c.Stats(); st.FallbackReasons[FallbackOther] != 1 || st.SequentialPipelines != 1 {
		t.Fatalf("stats %+v", st)
	}
}
