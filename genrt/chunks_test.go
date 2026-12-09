package genrt

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"math/rand/v2"
	"slices"
	"testing"
)

// runChunks runs n one-row chunks of one statement as a generated method does.
func runChunks(ctx context.Context, db *sql.DB, cache *StmtCache, caller *TxStmtCache, n int) (sql.Result, error) {
	run, err := BeginChunks(ctx, db, cache, caller, true, EnginePostgres, pgExecDesc, 0, n)
	if err != nil {
		return nil, err
	}
	defer run.Close()
	for range n {
		if err := execChunk(run, RenderInput{}); err != nil {
			return nil, err
		}
	}
	return run.Finish()
}

// execChunk runs one one-row chunk of the test statement.
func execChunk(run *ChunkRun, in RenderInput) error {
	return run.Exec(MakeVariantKey(7, 0, 0, 0), 1, in, AcquireArgsCap(0))
}

type chunkCalls struct{ begin, commit, rollback, exec, wire, wireTx int64 }

func callsOf(cfg *mockDriverConfig) chunkCalls {
	return chunkCalls{
		cfg.beginCalls.Load(), cfg.commitCalls.Load(), cfg.rollbackCalls.Load(),
		cfg.execCalls.Load(), cfg.wireCalls.Load(), cfg.wireTxCalls.Load(),
	}
}

func newChunkDB(t *testing.T, cfg *mockDriverConfig, opts ...CacheOption) (*sql.DB, *StmtCache) {
	t.Helper()
	cache := NewStmtCache(opts...)
	t.Cleanup(func() { _ = cache.Close() })
	return newMockDB(t, cfg), cache
}

func TestChunkCount(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(3, 4))
	for range 2000 {
		first := 1 + r.IntN(100)
		total := 1 + r.IntN(10000)
		n := ChunkCount(total, first)
		// n chunks of first rows hold total rows, with the last one not empty
		if n*first < total || (n-1)*first >= total {
			t.Fatalf("ChunkCount(%d, %d) = %d", total, first, n)
		}
	}
}

// The calls a run of n chunks makes to each kind of pool. A pool of the sequential kind takes a transaction of
// its own for several chunks; one that runs batches takes one batch for up to MaxChunksPerRoundTrip chunks, and
// beyond that a transaction and one batch per group; a plain wire.Pipeliner has no transaction of its own to
// offer, so its batch is the operations only, which it runs atomically.
func cfgWireTx() *mockDriverConfig { return &mockDriverConfig{enableWireTx: true} }
func cfgWire() *mockDriverConfig   { return &mockDriverConfig{enableWire: true} }

func TestChunkRunCalls(t *testing.T) {
	t.Parallel()
	const m = MaxChunksPerRoundTrip
	groups := func(n int) int64 { return int64((n + m - 1) / m) }
	cases := []struct {
		name string
		cfg  func() *mockDriverConfig
		// wire counts the batches sent in a transaction (the caller's or the run's), wireTx the single ones
		want func(n int) chunkCalls
	}{
		{"sequential pool", func() *mockDriverConfig { return &mockDriverConfig{} }, func(n int) chunkCalls {
			if n == 1 {
				return chunkCalls{exec: 1}
			}
			return chunkCalls{begin: 1, commit: 1, exec: int64(n)}
		}},
		{"batch pool with transactions", cfgWireTx, func(n int) chunkCalls {
			switch {
			case n == 1:
				return chunkCalls{exec: 1}
			case n <= m:
				return chunkCalls{wireTx: 1}
			}
			return chunkCalls{begin: 1, commit: 1, wire: groups(n)}
		}},
		{"batch pool without", cfgWire, func(n int) chunkCalls {
			switch {
			case n == 1:
				return chunkCalls{exec: 1}
			case n <= m:
				return chunkCalls{wire: 1}
			}
			return chunkCalls{begin: 1, commit: 1, wire: groups(n)}
		}},
	}
	for _, c := range cases {
		for _, n := range []int{1, 2, m - 1, m, m + 1, 2 * m, 2*m + 1, 5 * m} {
			t.Run(c.name+"/"+itoa(n), func(t *testing.T) {
				t.Parallel()
				cfg := c.cfg()
				db, cache := newChunkDB(t, cfg)
				res, err := runChunks(context.Background(), db, cache, nil, n)
				if err != nil {
					t.Fatal(err)
				}
				if rows, err := res.RowsAffected(); err != nil || rows != int64(n) {
					t.Fatalf("RowsAffected = %d, %v; want %d", rows, err, n)
				}
				if got, want := callsOf(cfg), c.want(n); got != want {
					t.Fatalf("calls = %+v, want %+v", got, want)
				}
			})
		}
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for ; n > 0; n /= 10 {
		b = append([]byte{byte('0' + n%10)}, b...)
	}
	return string(b)
}

// No group has more than MaxChunksPerRoundTrip chunks, they arrive in order and nothing is dropped or repeated.
func TestChunkRunGroupsAreBoundedAndInOrder(t *testing.T) {
	t.Parallel()
	for _, n := range []int{MaxChunksPerRoundTrip + 1, 3*MaxChunksPerRoundTrip + 5} {
		cfg := &mockDriverConfig{enableWireTx: true}
		var sizes []int
		var seen []int
		cfg.wireHandler = func(_ context.Context, ops []PipelineOp) error {
			sizes = append(sizes, len(ops))
			for i := range ops {
				seen = append(seen, ops[i].Input.TupleLens[0])
				ops[i].RowCount = 1
			}
			return nil
		}
		db, cache := newChunkDB(t, cfg)
		run, err := BeginChunks(context.Background(), db, cache, nil, true, EnginePostgres, pgExecDesc, 0, n)
		if err != nil {
			t.Fatal(err)
		}
		for i := range n {
			if err := execChunk(run, RenderInput{TupleLens: []int{i}}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := run.Finish(); err != nil {
			t.Fatal(err)
		}
		run.Close()
		for _, s := range sizes {
			if s > MaxChunksPerRoundTrip || s == 0 {
				t.Fatalf("group sizes %v", sizes)
			}
		}
		for i, v := range seen {
			if v != i {
				t.Fatalf("chunk %d arrived as %d: %v", i, v, seen)
			}
		}
		if len(seen) != n {
			t.Fatalf("%d chunks arrived, want %d", len(seen), n)
		}
	}
}

var errChunk = errors.New("chunk failed")

// A failure leaves nothing behind: the batch of the run's own transaction is rolled back by the driver (a single
// batch), a transaction the run began is rolled back and not committed (groups), no later group is sent, and the
// error is the driver's.
func TestChunkRunFailure(t *testing.T) {
	t.Parallel()
	const m = MaxChunksPerRoundTrip
	t.Run("single batch", func(t *testing.T) {
		t.Parallel()
		cfg := &mockDriverConfig{enableWireTx: true}
		cfg.wireTxHandler = func(context.Context, *sql.TxOptions, []PipelineOp) error { return errChunk }
		db, cache := newChunkDB(t, cfg)
		if _, err := runChunks(context.Background(), db, cache, nil, 5); !errors.Is(err, errChunk) {
			t.Fatalf("err = %v", err)
		}
		if got := callsOf(cfg); got != (chunkCalls{wireTx: 1}) {
			t.Fatalf("calls = %+v", got)
		}
	})
	t.Run("second group", func(t *testing.T) {
		t.Parallel()
		cfg := &mockDriverConfig{enableWireTx: true}
		cfg.wireHandler = func(_ context.Context, ops []PipelineOp) error {
			if cfg.wireCalls.Load() == 2 {
				return errChunk
			}
			for i := range ops {
				ops[i].RowCount = 1
			}
			return nil
		}
		db, cache := newChunkDB(t, cfg)
		if _, err := runChunks(context.Background(), db, cache, nil, 3*m); !errors.Is(err, errChunk) {
			t.Fatalf("err = %v", err)
		}
		if got := callsOf(cfg); got != (chunkCalls{begin: 1, rollback: 1, wire: 2}) {
			t.Fatalf("calls = %+v: want the third group unsent, a rollback and no commit", got)
		}
	})
	t.Run("sequential statement", func(t *testing.T) {
		t.Parallel()
		cfg := &mockDriverConfig{failExec: errChunk}
		db, cache := newChunkDB(t, cfg)
		if _, err := runChunks(context.Background(), db, cache, nil, 3); !errors.Is(err, errChunk) {
			t.Fatalf("err = %v", err)
		}
		if got := callsOf(cfg); got != (chunkCalls{begin: 1, rollback: 1, exec: 1}) {
			t.Fatalf("calls = %+v", got)
		}
	})
	t.Run("begin", func(t *testing.T) {
		t.Parallel()
		cfg := &mockDriverConfig{failBegin: errChunk}
		db, cache := newChunkDB(t, cfg)
		if _, err := runChunks(context.Background(), db, cache, nil, 3); !errors.Is(err, errChunk) {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("commit", func(t *testing.T) {
		t.Parallel()
		cfg := &mockDriverConfig{failCommit: errChunk}
		db, cache := newChunkDB(t, cfg)
		if _, err := runChunks(context.Background(), db, cache, nil, 3); !errors.Is(err, errChunk) {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("canceled", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		for _, cfg := range []*mockDriverConfig{{}, {enableWireTx: true}} {
			db, cache := newChunkDB(t, cfg)
			if _, err := runChunks(ctx, db, cache, nil, 3); !errors.Is(err, context.Canceled) {
				t.Fatalf("err = %v", err)
			}
			if c := callsOf(cfg); c.commit != 0 || c.exec != 0 {
				t.Fatalf("calls = %+v after a canceled context", c)
			}
		}
	})
}

// A run that is closed before Finish sends nothing of what it queued and rolls back the transaction it began.
func TestChunkRunCloseWithoutFinish(t *testing.T) {
	t.Parallel()
	for _, n := range []int{3, 3 * MaxChunksPerRoundTrip} {
		cfg := &mockDriverConfig{enableWireTx: true}
		db, cache := newChunkDB(t, cfg)
		run, err := BeginChunks(context.Background(), db, cache, nil, true, EnginePostgres, pgExecDesc, 0, n)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := execChunk(run, RenderInput{}); err != nil {
				t.Fatal(err)
			}
		}
		run.Close()
		want := chunkCalls{}
		if n > MaxChunksPerRoundTrip {
			want = chunkCalls{begin: 1, rollback: 1}
		}
		if got := callsOf(cfg); got != want {
			t.Fatalf("n=%d: calls = %+v, want %+v", n, got, want)
		}
	}
}

// A declined batch runs on the sequential path, in a transaction of its own, with the same result, also on a
// Queries made with WireRequired (a method call is no pipeline). WireOff does not offer the batch at all.
func TestChunkRunDeclinedAndWireModes(t *testing.T) {
	t.Parallel()
	declined := func(string) *mockDriverConfig {
		cfg := &mockDriverConfig{enableWireTx: true}
		cfg.wireTxHandler = func(context.Context, *sql.TxOptions, []PipelineOp) error {
			return NotApplicable(FallbackPacketSize, "too large")
		}
		return cfg
	}
	for _, mode := range []WireMode{WirePreferred, WireRequired} {
		cfg := declined("")
		db, cache := newChunkDB(t, cfg, WithWire(mode))
		res, err := runChunks(context.Background(), db, cache, nil, 4)
		if err != nil {
			t.Fatalf("mode %d: %v", mode, err)
		}
		if rows, _ := res.RowsAffected(); rows != 4 {
			t.Fatalf("mode %d: %d rows", mode, rows)
		}
		if got := callsOf(cfg); got != (chunkCalls{begin: 1, commit: 1, exec: 4, wireTx: 1}) {
			t.Fatalf("mode %d: calls = %+v", mode, got)
		}
		if st := cache.Stats(); st.SequentialPipelines != 1 || st.FallbackReasons[FallbackPacketSize] != 1 {
			t.Fatalf("mode %d: stats %+v: a declined batch is counted", mode, st)
		}
	}
	// a pool that is no wire pool at all: not counted as anything, whatever the mode
	cfg := &mockDriverConfig{}
	db, cache := newChunkDB(t, cfg, WithWire(WireRequired))
	if _, err := runChunks(context.Background(), db, cache, nil, 4); err != nil {
		t.Fatal(err)
	}
	if st := cache.Stats(); st.SequentialPipelines != 0 {
		t.Fatalf("stats %+v", st)
	}
	cfg = &mockDriverConfig{enableWireTx: true}
	db, cache = newChunkDB(t, cfg, WithWire(WireOff))
	if _, err := runChunks(context.Background(), db, cache, nil, 4); err != nil {
		t.Fatal(err)
	}
	if got := callsOf(cfg); got != (chunkCalls{begin: 1, commit: 1, exec: 4}) {
		t.Fatalf("WireOff: calls = %+v", got)
	}
}

// In the caller's transaction the chunks neither begin nor commit one, and a wire pool runs them in batches of
// that transaction, with the failure of one of them the caller's to handle.
func TestChunkRunInCallersTransaction(t *testing.T) {
	t.Parallel()
	const m = MaxChunksPerRoundTrip
	for _, kind := range []string{"sequential", "wire"} {
		for _, n := range []int{1, 3, m + 1} {
			cfg := &mockDriverConfig{enableWire: kind == "wire"}
			db, cache := newChunkDB(t, cfg)
			tx, err := db.BeginTx(context.Background(), nil)
			if err != nil {
				t.Fatal(err)
			}
			tc := NewTxStmtCache(tx)
			if _, err := runChunks(context.Background(), db, cache, tc, n); err != nil {
				t.Fatalf("%s n=%d: %v", kind, n, err)
			}
			want := chunkCalls{begin: 1, exec: int64(n)}
			if kind == "wire" && n > 1 {
				want = chunkCalls{begin: 1, wire: int64((n + m - 1) / m)}
			}
			if got := callsOf(cfg); got != want {
				t.Fatalf("%s n=%d: calls = %+v, want %+v", kind, n, got, want)
			}
			_ = tc.Close()
			_ = tx.Rollback()
		}
	}
}

var chunkSelDesc = &QueryDescriptor{
	StmtID: 8, StmtVerb: VerbSelect, StaticSQL: "SELECT id FROM items", Segments: []string{"SELECT id FROM items"},
	engine: EnginePostgres,
}

func scanInt64(rs RowScanner, dst *int64) error { return rs.Scan(dst) }

// queryChunks runs n chunks of a SELECT, as a generated slice method does.
func queryChunks(
	ctx context.Context, db *sql.DB, cache *StmtCache, caller *TxStmtCache, n int, scan func(RowScanner, *int64) error,
) ([]int64, error) {
	run, err := BeginChunks(ctx, db, cache, caller, true, EnginePostgres, chunkSelDesc, 0, n)
	if err != nil {
		return nil, err
	}
	defer run.Close()
	var out []int64
	for range n {
		vk := MakeVariantKey(8, 0, 0, 0)
		if err := QueryChunk(run, &out, vk, 1, RenderInput{}, AcquireArgsCap(0), scan); err != nil {
			return nil, err
		}
	}
	if _, err := run.Finish(); err != nil {
		return nil, err
	}
	return out, nil
}

// feedRows answers the operations of a batch with the rows i*10, i*10+1 of the i-th chunk of the run: seen counts
// the chunks answered so far, across batches.
func feedRows(ctx context.Context, cfg *mockDriverConfig, seen *int, ops []PipelineOp) error {
	for i := range ops {
		op := &ops[i]
		first := int64(*seen * 10)
		dRows := &mockRows{cfg: cfg, cols: []string{"id"}, data: [][]driver.Value{{first}, {first + 1}}}
		*seen++
		sqlRows, err := rowsFromDriverRows(ctx, dRows)
		if err != nil {
			return err
		}
		n, err := op.ScanWireRows(sqlRows)
		_ = sqlRows.Close()
		if err != nil {
			return err
		}
		op.RowCount = n
		if op.OnDone != nil {
			op.OnDone(n, nil)
		}
	}
	return nil
}

func wantRows(chunks int) []int64 {
	var out []int64
	for i := range chunks {
		out = append(out, int64(i*10), int64(i*10+1))
	}
	return out
}

// The rows of the chunks come back concatenated, in order, whichever way the chunks ran, and a failure anywhere
// (the query, the scan of a row, a batch) is the call's error with nothing committed.
func TestQueryChunk(t *testing.T) {
	t.Parallel()
	const m = MaxChunksPerRoundTrip
	t.Run("sequential", func(t *testing.T) {
		t.Parallel()
		cfg := &mockDriverConfig{rowsData: [][]driver.Value{{int64(1)}, {int64(2)}}}
		db, cache := newChunkDB(t, cfg)
		got, err := queryChunks(context.Background(), db, cache, nil, 3, scanInt64)
		if want := []int64{1, 2, 1, 2, 1, 2}; err != nil || !slices.Equal(got, want) {
			t.Fatalf("rows = %v, %v; want %v", got, err, want)
		}
		if c := cfg.queryCalls.Load(); c != 3 || cfg.beginCalls.Load() != 1 || cfg.commitCalls.Load() != 1 {
			t.Fatalf("calls: %d queries, %d begin, %d commit", c, cfg.beginCalls.Load(), cfg.commitCalls.Load())
		}
	})
	t.Run("sequential failures", func(t *testing.T) {
		t.Parallel()
		twoRows := [][]driver.Value{{int64(1)}, {int64(2)}}
		for name, c := range map[string]struct {
			cfg  *mockDriverConfig
			scan func(RowScanner, *int64) error
		}{
			"query": {&mockDriverConfig{failQuery: errChunk}, scanInt64},
			"scan":  {&mockDriverConfig{rowsData: twoRows}, func(RowScanner, *int64) error { return errChunk }},
			"rows":  {&mockDriverConfig{rowsData: twoRows, failRowsNextAt: 2, failRowsNext: errChunk}, scanInt64},
		} {
			db, cache := newChunkDB(t, c.cfg)
			if _, err := queryChunks(context.Background(), db, cache, nil, 2, c.scan); !errors.Is(err, errChunk) {
				t.Fatalf("%s: err = %v", name, err)
			}
			if c.cfg.commitCalls.Load() != 0 || c.cfg.rollbackCalls.Load() != 1 {
				t.Fatalf("%s: %d commits, %d rollbacks", name, c.cfg.commitCalls.Load(), c.cfg.rollbackCalls.Load())
			}
		}
	})
	t.Run("batched", func(t *testing.T) {
		t.Parallel()
		for _, n := range []int{2, m, m + 1, 2*m + 3} {
			cfg := &mockDriverConfig{enableWireTx: true}
			seen := 0
			cfg.wireHandler = func(ctx context.Context, ops []PipelineOp) error {
				return feedRows(ctx, cfg, &seen, ops)
			}
			cfg.wireTxHandler = func(ctx context.Context, _ *sql.TxOptions, ops []PipelineOp) error {
				return feedRows(ctx, cfg, &seen, ops)
			}
			db, cache := newChunkDB(t, cfg)
			got, err := queryChunks(context.Background(), db, cache, nil, n, scanInt64)
			if err != nil || !slices.Equal(got, wantRows(n)) {
				t.Fatalf("n=%d: rows = %v, %v", n, got, err)
			}
			if c := cfg.queryCalls.Load(); c != 0 {
				t.Fatalf("n=%d: %d statements sent one by one", n, c)
			}
		}
	})
	t.Run("batched failures", func(t *testing.T) {
		t.Parallel()
		cfg := &mockDriverConfig{enableWireTx: true}
		seen := 0
		cfg.wireTxHandler = func(ctx context.Context, _ *sql.TxOptions, ops []PipelineOp) error {
			return feedRows(ctx, cfg, &seen, ops)
		}
		db, cache := newChunkDB(t, cfg)
		failing := func(rs RowScanner, dst *int64) error {
			if err := rs.Scan(dst); err != nil || *dst < 10 {
				return err
			}
			return errChunk
		}
		if _, err := queryChunks(context.Background(), db, cache, nil, 3, failing); !errors.Is(err, errChunk) {
			t.Fatalf("scan: err = %v", err)
		}
		cfg.wireTxHandler = func(context.Context, *sql.TxOptions, []PipelineOp) error { return errChunk }
		if _, err := queryChunks(context.Background(), db, cache, nil, 3, scanInt64); !errors.Is(err, errChunk) {
			t.Fatalf("batch: err = %v", err)
		}
	})
}
