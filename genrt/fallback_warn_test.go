package genrt

import (
	"context"
	"database/sql"
	"log/slog"
	"sync"
	"testing"
)

// The first fallback of each reason on a Queries is logged at Warn through the default logger, with its reason,
// detail and fix; later ones, WireOff, WireRequired, SQLite and the single-round-trip path are silent.

// captureLog is a slog.Handler that keeps the records it is given.
type captureLog struct {
	mu   *sync.Mutex
	recs *[]map[string]any
}

func (captureLog) Enabled(context.Context, slog.Level) bool { return true }
func (h captureLog) WithAttrs([]slog.Attr) slog.Handler     { return h }
func (h captureLog) WithGroup(string) slog.Handler          { return h }
func (h captureLog) Handle(_ context.Context, r slog.Record) error {
	rec := map[string]any{"level": r.Level, "msg": r.Message}
	r.Attrs(func(a slog.Attr) bool { rec[a.Key] = a.Value.Any(); return true })
	h.mu.Lock()
	*h.recs = append(*h.recs, rec)
	h.mu.Unlock()
	return nil
}

// captureDefaultLog makes the records of slog's default logger visible until the test ends. The default logger
// is process-wide: the tests that use it are serial.
func captureDefaultLog(t *testing.T) (taken func() []map[string]any) {
	t.Helper()
	var mu sync.Mutex
	var recs []map[string]any
	prev := slog.Default()
	slog.SetDefault(slog.New(captureLog{mu: &mu, recs: &recs}))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return func() []map[string]any {
		mu.Lock()
		defer mu.Unlock()
		out := recs
		recs = nil
		return out
	}
}

// declining returns a mock driver whose wire connection declines every batch for reason.
func declining(reason FallbackReason) *mockDriverConfig {
	cfg := &mockDriverConfig{enableWireTx: true}
	cfg.wireTxHandler = func(context.Context, *sql.TxOptions, []PipelineOp) error {
		return NotApplicable(reason, "the driver says %v", reason)
	}
	return cfg
}

func wantOneWarning(t *testing.T, recs []map[string]any, reason FallbackReason) {
	t.Helper()
	if len(recs) != 1 {
		t.Fatalf("%d records, want 1: %v", len(recs), recs)
	}
	r := recs[0]
	if r["level"] != slog.LevelWarn || r["reason"] != reason.String() {
		t.Fatalf("record %v, want a Warn for %v", r, reason)
	}
	for _, key := range []string{"detail", "fix"} {
		if s, _ := r[key].(string); s == "" {
			t.Fatalf("record %v has no %s", r, key)
		}
	}
}

//sqlgen:serial it swaps slog's process-wide default logger
func TestFallbackIsLoggedOncePerReasonAndQueries(t *testing.T) {
	taken := captureDefaultLog(t)
	run := func(t *testing.T, db *sql.DB, cache *StmtCache) {
		t.Helper()
		for range 3 {
			if err := runTestPipelineTx(db, cache); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Every reason a driver or the runtime can name: three fallbacks, one record, and the detail is the driver's.
	for reason := range NumFallbackReasons {
		if reason == FallbackWireOff || reason == FallbackNotWireConn {
			continue
		}
		t.Run(reason.String(), func(t *testing.T) {
			db, cache := newWireTxDB(t, declining(reason))
			run(t, db, cache)
			recs := taken()
			wantOneWarning(t, recs, reason)
			if recs[0]["detail"] != "the driver says "+reason.String() {
				t.Fatalf("detail %q is not the driver's", recs[0]["detail"])
			}
			if st := cache.Stats(); st.SequentialPipelines != 3 || st.FallbackReasons[reason] != 3 {
				t.Fatalf("every fallback is still counted: %+v", st)
			}
		})
	}
	t.Run("not-wire-connection", func(t *testing.T) {
		db, cache := newWireTxDB(t, &mockDriverConfig{})
		run(t, db, cache)
		wantOneWarning(t, taken(), FallbackNotWireConn)
		// another Queries on the same *sql.DB has its own
		other := NewStmtCache()
		t.Cleanup(func() { _ = other.Close() })
		run(t, db, other)
		wantOneWarning(t, taken(), FallbackNotWireConn)
	})
	t.Run("a second reason is logged on its own", func(t *testing.T) {
		cfg := declining(FallbackPacketSize)
		db, cache := newWireTxDB(t, cfg)
		run(t, db, cache)
		wantOneWarning(t, taken(), FallbackPacketSize)
		cfg.wireTxHandler = func(context.Context, *sql.TxOptions, []PipelineOp) error {
			return NotApplicable(FallbackArgument, "argument 1")
		}
		run(t, db, cache)
		wantOneWarning(t, taken(), FallbackArgument)
		run(t, db, cache)
		if recs := taken(); len(recs) != 0 {
			t.Fatalf("logged again: %v", recs)
		}
	})
	t.Run("a reason outside the set is filed as other, once", func(t *testing.T) {
		db, cache := newWireTxDB(t, declining(FallbackReason(200)))
		run(t, db, cache)
		if recs := taken(); len(recs) != 1 || recs[0]["reason"] != "unknown" {
			t.Fatalf("records %v", recs)
		}
		if st := cache.Stats(); st.FallbackReasons[FallbackOther] != 3 {
			t.Fatalf("stats %+v", st)
		}
	})
	t.Run("concurrent fallbacks log once", func(t *testing.T) {
		db, cache := newWireTxDB(t, declining(FallbackServer))
		var wg sync.WaitGroup
		for range 16 {
			wg.Go(func() {
				if err := runTestPipelineTx(db, cache); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		wantOneWarning(t, taken(), FallbackServer)
	})
	t.Run("WireOff is intended: counted, not logged", func(t *testing.T) {
		db := newMockDB(t, &mockDriverConfig{enableWireTx: true})
		cache := NewStmtCache(WithWire(WireOff))
		t.Cleanup(func() { _ = cache.Close() })
		run(t, db, cache)
		if recs := taken(); len(recs) != 0 {
			t.Fatalf("logged: %v", recs)
		}
		if st := cache.Stats(); st.FallbackReasons[FallbackWireOff] != 3 {
			t.Fatalf("stats %+v", st)
		}
	})
	t.Run("WireRequired fails the flush and logs nothing", func(t *testing.T) {
		db := newMockDB(t, &mockDriverConfig{})
		cache := NewStmtCache(WithWire(WireRequired))
		t.Cleanup(func() { _ = cache.Close() })
		if err := runTestPipelineTx(db, cache); err == nil {
			t.Fatal("no error")
		}
		if recs := taken(); len(recs) != 0 {
			t.Fatalf("logged: %v", recs)
		}
	})
	t.Run("a single-round-trip flush logs nothing", func(t *testing.T) {
		cfg := &mockDriverConfig{enableWireTx: true}
		cfg.wireTxHandler = func(context.Context, *sql.TxOptions, []PipelineOp) error { return nil }
		db, cache := newWireTxDB(t, cfg)
		run(t, db, cache)
		if recs := taken(); len(recs) != 0 {
			t.Fatalf("logged: %v", recs)
		}
	})
	t.Run("SQLite has no single round trip: not logged", func(t *testing.T) {
		db, cache := newWireTxDB(t, &mockDriverConfig{})
		for range 3 {
			fn := func(p *Pipeline) error {
				queueTestExec(p)
				return nil
			}
			err := RunPipelineTx(context.Background(), db, cache, nil, true, EngineSQLite, nil, nil, fn)
			if err != nil {
				t.Fatal(err)
			}
		}
		if recs := taken(); len(recs) != 0 {
			t.Fatalf("logged: %v", recs)
		}
		if st := cache.Stats(); st.FallbackReasons[FallbackNotWireConn] != 3 {
			t.Fatalf("stats %+v", st)
		}
	})
	t.Run("a standalone Flush is logged too", func(t *testing.T) {
		db, cache := newWireTxDB(t, &mockDriverConfig{})
		p := NewPipeline(context.Background(), db, cache, nil, true, EnginePostgres)
		queueTestExec(p)
		if err := p.Flush(); err != nil {
			t.Fatal(err)
		}
		wantOneWarning(t, taken(), FallbackNotWireConn)
	})
}

// Once a reason is logged, deciding not to log it again is one atomic load: no allocation, on every path.
//
//sqlgen:serial testing.AllocsPerRun counts the allocations of the whole process (and panics in a parallel test)
func TestWarnedFallbackCostsNoAllocation(t *testing.T) {
	c := NewStmtCache()
	t.Cleanup(func() { _ = c.Close() })
	if !c.firstWarning(FallbackServer) || c.firstWarning(FallbackServer) {
		t.Fatal("firstWarning is not once")
	}
	if n := testing.AllocsPerRun(100, func() { c.firstWarning(FallbackServer) }); n != 0 {
		t.Fatalf("%v allocations", n)
	}
}
