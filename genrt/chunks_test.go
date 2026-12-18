package genrt

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
)

// runChunks runs n one-row chunks of one statement as a generated method does.
func runChunks(ctx context.Context, db *sql.DB, cache *StmtCache, caller *TxStmtCache, n int) (sql.Result, error) {
	var run ChunkRun
	err := run.Begin(ctx, db, cache, caller, true, EnginePostgres, pgExecDesc, 0, n)
	if err != nil {
		return nil, err
	}
	defer run.Close()
	for range n {
		if err := execChunk(&run, RenderInput{}); err != nil {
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

// DistinctElems keeps the first of each run of equal elements, in order, never modifies its argument, returns it as
// it is when nothing repeats, and leaves alone what == cannot compare safely.
func TestDistinctElems(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(5, 6))
	type pair struct {
		A int64
		B string
	}
	for range 2000 {
		n := r.IntN(40)
		in := make([]pair, n)
		for i := range in {
			in[i] = pair{int64(r.IntN(6)), string(rune('a' + r.IntN(3)))}
		}
		orig := slices.Clone(in)
		got := DistinctElems(in)
		var want []pair
		for _, v := range in {
			if !slices.Contains(want, v) {
				want = append(want, v)
			}
		}
		if !slices.Equal(got, want) && !(len(got) == 0 && len(want) == 0) {
			t.Fatalf("DistinctElems(%v) = %v, want %v", in, got, want)
		}
		if !slices.Equal(in, orig) {
			t.Fatalf("DistinctElems modified its argument: %v, was %v", in, orig)
		}
		if len(got) == len(in) && n > 0 && &got[0] != &in[0] {
			t.Fatalf("DistinctElems(%v) copied a slice without repeats", in)
		}
	}

	// A pointer element (a nullable list, []*int64) binds the value it points to, or NULL: it compares by that,
	// nil equal to nil only. A pointer inside a struct compares by address. NaN is never equal to itself.
	x, y, zero := int64(1), int64(1), int64(0)
	got := DistinctElems([]*int64{&x, nil, &y, &zero, nil, &x})
	if len(got) != 3 || got[0] != &x || got[1] != nil || got[2] != &zero {
		t.Fatalf("pointers: %v", got)
	}
	type withPtr struct{ P *int64 }
	if got := DistinctElems([]withPtr{{&x}, {&y}, {&x}}); len(got) != 2 {
		t.Fatalf("pointer fields: %v, want two (by address)", got)
	}
	if got := DistinctElems([]*[]byte{{'a'}, {'a'}}); len(got) != 2 {
		t.Fatalf("pointers to slices: %v, want them unchanged", got)
	}
	nan := math.NaN()
	if got := DistinctElems([]float64{nan, nan, 0, math.Copysign(0, -1)}); len(got) != 3 {
		t.Fatalf("floats: %v, want NaN, NaN, 0", got)
	}
	if got := DistinctElems([][2]int{{1, 2}, {1, 2}, {2, 1}}); len(got) != 2 {
		t.Fatalf("arrays: %v", got)
	}
	// Types == may panic on, or cannot compare: unchanged.
	type withBytes struct{ B []byte }
	type withAny struct{ V any }
	bs := []withBytes{{[]byte("a")}, {[]byte("a")}}
	if got := DistinctElems(bs); len(got) != 2 || &got[0] != &bs[0] {
		t.Fatalf("[]byte fields: %v", got)
	}
	as := []withAny{{[]int{1}}, {[]int{1}}}
	if got := DistinctElems(as); len(got) != 2 {
		t.Fatalf("interface fields: %v", got)
	}
	if got := DistinctElems([]any{1, 1}); len(got) != 2 {
		t.Fatalf("interfaces: %v", got)
	}
	if got := DistinctElems([][1][]byte{{[]byte("a")}, {[]byte("a")}}); len(got) != 2 {
		t.Fatalf("arrays of slices: %v", got)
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
		var run ChunkRun
		err := run.Begin(context.Background(), db, cache, nil, true, EnginePostgres, pgExecDesc, 0, n)
		if err != nil {
			t.Fatal(err)
		}
		for i := range n {
			if err := execChunk(&run, RenderInput{TupleLens: []int{i}}); err != nil {
				t.Fatal(err)
			}
		}
		if err := run.Commit(); err != nil {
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

// A run that is closed before Finish sends nothing of what it queued: a run on a wire pool begins its transaction
// only when a second group is due, so it has none to roll back; one that began a transaction rolls it back.
func TestChunkRunCloseWithoutFinish(t *testing.T) {
	t.Parallel()
	for _, n := range []int{3, 3 * MaxChunksPerRoundTrip} {
		cfg := &mockDriverConfig{enableWireTx: true}
		db, cache := newChunkDB(t, cfg)
		var run ChunkRun
		if err := run.Begin(context.Background(), db, cache, nil, true, EnginePostgres, pgExecDesc, 0, n); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := execChunk(&run, RenderInput{}); err != nil {
				t.Fatal(err)
			}
		}
		run.Close()
		if got := callsOf(cfg); got != (chunkCalls{}) {
			t.Fatalf("n=%d: calls = %+v, want none", n, got)
		}
	}
	cfg := &mockDriverConfig{}
	db, cache := newChunkDB(t, cfg)
	var run ChunkRun
	if err := run.Begin(context.Background(), db, cache, nil, true, EnginePostgres, pgExecDesc, 0, 3); err != nil {
		t.Fatal(err)
	}
	if err := execChunk(&run, RenderInput{}); err != nil {
		t.Fatal(err)
	}
	run.Close()
	if got := callsOf(cfg); got != (chunkCalls{begin: 1, rollback: 1, exec: 1}) {
		t.Fatalf("sequential pool: calls = %+v, want the transaction of the run rolled back", got)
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

// scanFunc is what QueryChunk takes of a statement that selects one int64 column.
type scanFunc = func(rs RowScanner, dst *int64, colMask, flagMask uint64) error

func scanFails(RowScanner, *int64, uint64, uint64) error { return errChunk }

func scanInt64(rs RowScanner, dst *int64, _, _ uint64) error { return rs.Scan(dst) }

// queryChunks runs n chunks of a SELECT, as a generated slice method does.
func queryChunks(
	ctx context.Context, db *sql.DB, cache *StmtCache, caller *TxStmtCache, n int, scan scanFunc,
) ([]int64, error) {
	var run ChunkRun
	err := run.Begin(ctx, db, cache, caller, true, EnginePostgres, chunkSelDesc, 0, n)
	if err != nil {
		return nil, err
	}
	defer run.Close()
	var out []int64
	for range n {
		vk := MakeVariantKey(8, 0, 0, 0)
		if err := QueryChunk(&run, &out, vk, 1, RenderInput{}, AcquireArgsCap(0), scan); err != nil {
			return nil, err
		}
	}
	if err := run.Commit(); err != nil {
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
			scan scanFunc
		}{
			"query": {&mockDriverConfig{failQuery: errChunk}, scanInt64},
			"scan":  {&mockDriverConfig{rowsData: twoRows}, scanFails},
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
		failing := func(rs RowScanner, dst *int64, _, _ uint64) error {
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

// execChunkOf runs one one-row chunk of the test statement whose arguments are args.
func execChunkOf(run *ChunkRun, i int, args ...any) error {
	a := AcquireArgsCap(len(args))
	*a = append(*a, args...)
	return run.Exec(MakeVariantKey(7, 0, 0, 0), 1, RenderInput{TupleLens: []int{i}}, a)
}

func TestArgsBytes(t *testing.T) {
	t.Parallel()
	big := string(make([]byte, 1000))
	for name, c := range map[string]struct {
		args []any
		want int
	}{
		"none":          {nil, 0},
		"numbers":       {[]any{1, int64(2), 3.5, true, nil}, 5 * ArgBytes},
		"string":        {[]any{big}, ArgBytes + 1000},
		"bytes":         {[]any{[]byte(big), 7}, 2*ArgBytes + 1000},
		"raw json":      {[]any{json.RawMessage(big)}, ArgBytes + 1000},
		"null string":   {[]any{sql.NullString{String: big, Valid: true}}, ArgBytes + 1000},
		"empty strings": {[]any{"", []byte(nil)}, 2 * ArgBytes},
	} {
		if got := ArgsBytes(c.args); got != c.want {
			t.Errorf("%s: ArgsBytes = %d, want %d", name, got, c.want)
		}
	}
}

// The groups of a call are closed by payload as well as by count, before the chunk that would pass either bound is
// queued: whatever the sizes, no group holds more than MaxChunksPerRoundTrip chunks or MaxBatchBytes (except a chunk
// that is larger on its own), a group is closed only when the next chunk did not fit, and the chunks arrive in order,
// in one transaction when there are several groups and in the batch's own when there is one.
func TestChunkRunGroupsAreBoundedByPayload(t *testing.T) {
	t.Parallel()
	const m = MaxChunksPerRoundTrip
	sizes := []int{0, 100, 1 << 10, 256 << 10, 1 << 20, 3 << 20, MaxBatchBytes, 5 << 20}
	r := rand.New(rand.NewPCG(11, 12))
	for iter := range 60 {
		n := 2 + r.IntN(3*m)
		payload := make([]int, n)
		for i := range payload {
			payload[i] = sizes[r.IntN(len(sizes))]
			if iter%3 == 0 { // a mostly small call, which the count closes
				payload[i] = sizes[r.IntN(3)]
			}
		}
		cfg := &mockDriverConfig{enableWireTx: true}
		var groups [][]int
		take := func(ops []PipelineOp) {
			var g []int
			for i := range ops {
				g = append(g, ops[i].Input.TupleLens[0])
				ops[i].RowCount = 1
			}
			groups = append(groups, g)
		}
		cfg.wireHandler = func(_ context.Context, ops []PipelineOp) error { take(ops); return nil }
		cfg.wireTxHandler = func(_ context.Context, _ *sql.TxOptions, ops []PipelineOp) error { take(ops); return nil }
		db, cache := newChunkDB(t, cfg)
		var run ChunkRun
		if err := run.Begin(context.Background(), db, cache, nil, true, EnginePostgres, pgExecDesc, 0, n); err != nil {
			t.Fatal(err)
		}
		for i, p := range payload {
			if err := execChunkOf(&run, i, make([]byte, p)); err != nil {
				t.Fatal(err)
			}
		}
		if res, err := run.Finish(); err != nil {
			t.Fatal(err)
		} else if rows, _ := res.RowsAffected(); rows != int64(n) {
			t.Fatalf("iter %d: %d rows, want %d", iter, rows, n)
		}
		run.Close()

		next := 0
		weight := func(i int) int { return ArgBytes + payload[i] }
		for gi, g := range groups {
			sum := 0
			for _, i := range g {
				if i != next {
					t.Fatalf("iter %d: chunk %d arrived where %d was due: %v", iter, i, next, groups)
				}
				next++
				sum += weight(i)
			}
			if len(g) > m || (len(g) > 1 && sum > MaxBatchBytes) {
				t.Fatalf("iter %d: group %d holds %d chunks, %d bytes", iter, gi, len(g), sum)
			}
			if gi+1 < len(groups) && len(g) < m && sum+weight(next) <= MaxBatchBytes { // closed with room left
				t.Fatalf("iter %d: group %d (%d chunks, %d bytes) was closed with room for chunk %d",
					iter, gi, len(g), sum, next)
			}
		}
		if next != n {
			t.Fatalf("iter %d: %d chunks arrived, want %d", iter, next, n)
		}
		want := chunkCalls{begin: 1, commit: 1, wire: int64(len(groups))}
		if len(groups) == 1 {
			want = chunkCalls{wireTx: 1}
		}
		if got := callsOf(cfg); got != want {
			t.Fatalf("iter %d: %d groups, calls = %+v, want %+v", iter, len(groups), got, want)
		}
	}
}

// A batch the connection declines is not rendered again for each group of the rest of the call: the rest runs
// statement by statement, in the transaction of the run.
func TestChunkRunDeclineIsRememberedForTheCall(t *testing.T) {
	t.Parallel()
	const n = 3 * MaxChunksPerRoundTrip
	cfg := &mockDriverConfig{enableWireTx: true}
	cfg.wireHandler = func(context.Context, []PipelineOp) error {
		return NotApplicable(FallbackPacketSize, "too large")
	}
	db, cache := newChunkDB(t, cfg)
	res, err := runChunks(context.Background(), db, cache, nil, n)
	if err != nil {
		t.Fatal(err)
	}
	if rows, _ := res.RowsAffected(); rows != n {
		t.Fatalf("%d rows, want %d", rows, n)
	}
	if got := callsOf(cfg); got != (chunkCalls{begin: 1, commit: 1, exec: n, wire: 1}) {
		t.Fatalf("calls = %+v: want one declined batch, then the chunks one by one in one transaction", got)
	}
}

// When a chunk of a call of several fails, the transaction InTx ends is doomed, whichever way the chunks ran, so
// that a callback that swallows the error cannot commit the chunks before it; a call of one chunk is one statement,
// whose failure is the callback's to handle.
func TestChunkRunFailureDoomsTheCallersTransaction(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"sequential", "wire"} {
		for _, n := range []int{1, 3} {
			t.Run(kind+"/"+itoa(n), func(t *testing.T) {
				t.Parallel()
				cfg := &mockDriverConfig{enableWire: kind == "wire"}
				if kind == "wire" {
					cfg.wireHandler = func(context.Context, []PipelineOp) error { return errChunk }
				}
				d := OpenDB(newMockDB(t, cfg), nil)
				defer DBClose(&d)
				err := DBInTx(context.Background(), &d, nil, func(tx Tx) error {
					var run ChunkRun
					ctx := context.Background()
					err := run.Begin(ctx, tx.db, tx.cache, tx.tc, true, EnginePostgres, pgExecDesc, 0, n)
					if err != nil {
						return err
					}
					defer run.Close()
					for i := range n {
						if i == n-1 {
							cfg.failExec = errChunk // the last chunk of a sequential run (the only one of one)
						}
						if err := execChunk(&run, RenderInput{}); err != nil {
							if !errors.Is(err, errChunk) {
								t.Errorf("chunk error = %v", err)
							}
							return nil // swallowed
						}
					}
					if _, err := run.Finish(); err != nil && !errors.Is(err, errChunk) {
						t.Errorf("finish error = %v", err)
					}
					return nil // swallowed
				})
				commits, rollbacks := cfg.commitCalls.Load(), cfg.rollbackCalls.Load()
				var failed *TxFailedError
				if n == 1 {
					if err != nil || commits != 1 {
						t.Fatalf("a failed single statement dooms nothing: err = %v, %d commits", err, commits)
					}
					return
				}
				if !errors.As(err, &failed) || !errors.Is(err, errChunk) || commits != 0 || rollbacks != 1 {
					t.Fatalf("err = %v, %d commits, %d rollbacks: want the transaction doomed and rolled back",
						err, commits, rollbacks)
				}
			})
		}
	}
}

// A transaction that cannot be begun for the second group fails the call before that group, or anything of it, is
// sent (the begin is the only call made); the group queued so far is dropped.
func TestChunkRunBeginFailureBeforeASecondGroup(t *testing.T) {
	t.Parallel()
	const n = MaxChunksPerRoundTrip + 1
	for name, run := range map[string]func(*sql.DB, *StmtCache) error{
		"exec": func(db *sql.DB, cache *StmtCache) error {
			_, err := runChunks(context.Background(), db, cache, nil, n)
			return err
		},
		"query": func(db *sql.DB, cache *StmtCache) error {
			_, err := queryChunks(context.Background(), db, cache, nil, n, scanInt64)
			return err
		},
	} {
		cfg := &mockDriverConfig{enableWireTx: true, failBegin: errChunk}
		db, cache := newChunkDB(t, cfg)
		if err := run(db, cache); !errors.Is(err, errChunk) {
			t.Fatalf("%s: err = %v", name, err)
		}
		if got := callsOf(cfg); got != (chunkCalls{begin: 1}) {
			t.Fatalf("%s: calls = %+v, want only the failed begin", name, got)
		}
	}
}

// runPayloads runs one chunk per payload size (a byte slice of that size is its only argument) and finishes.
func runPayloads(cfg *mockDriverConfig, t *testing.T, payload ...int) error {
	t.Helper()
	db, cache := newChunkDB(t, cfg)
	var run ChunkRun
	err := run.Begin(context.Background(), db, cache, nil, true, EnginePostgres, pgExecDesc, 0, len(payload))
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()
	for i, p := range payload {
		if err := execChunkOf(&run, i, make([]byte, p)); err != nil {
			return err
		}
	}
	_, err = run.Finish()
	return err
}

// A group may hold exactly MaxBatchBytes, and not a byte more: two chunks that fill the bound are one batch, and the
// same with one byte more are two groups, in one transaction.
func TestChunkRunGroupFillsTheBudgetExactly(t *testing.T) {
	t.Parallel()
	half := MaxBatchBytes/2 - ArgBytes // a chunk of one []byte argument counts ArgBytes and its length
	for name, c := range map[string]struct {
		payload []int
		want    chunkCalls
	}{
		"exactly the bound": {[]int{half, half}, chunkCalls{wireTx: 1}},
		"one byte over":     {[]int{half, half + 1}, chunkCalls{begin: 1, commit: 1, wire: 2}},
	} {
		cfg := &mockDriverConfig{enableWireTx: true}
		if err := runPayloads(cfg, t, c.payload...); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := callsOf(cfg); got != c.want {
			t.Errorf("%s: calls = %+v, want %+v", name, got, c.want)
		}
	}
}

// Groups closed by payload are several groups of one call like any others: they run in one transaction that is
// begun before the first is sent, committed once at the end, and rolled back when a later one fails.
func TestChunkRunGroupsClosedByPayloadShareOneTransaction(t *testing.T) {
	t.Parallel()
	third := 3 << 20 // two of them pass the bound: three groups
	cfg := &mockDriverConfig{enableWireTx: true}
	if err := runPayloads(cfg, t, third, third, third); err != nil {
		t.Fatal(err)
	}
	if got := callsOf(cfg); got != (chunkCalls{begin: 1, commit: 1, wire: 3}) {
		t.Fatalf("calls = %+v, want a transaction around three groups", got)
	}
	cfg = &mockDriverConfig{enableWireTx: true}
	cfg.wireHandler = func(_ context.Context, ops []PipelineOp) error {
		if cfg.wireCalls.Load() == 2 {
			return errChunk
		}
		for i := range ops {
			ops[i].RowCount = 1
		}
		return nil
	}
	if err := runPayloads(cfg, t, third, third, third); !errors.Is(err, errChunk) {
		t.Fatalf("err = %v", err)
	}
	if got := callsOf(cfg); got != (chunkCalls{begin: 1, rollback: 1, wire: 2}) {
		t.Fatalf("calls = %+v, want the first group rolled back and the third never sent", got)
	}
}

// A queued chunk keeps what generated code sets of its RenderInput, in copies of the call's own arrays: the fields
// of RenderInput are all carried (pipeline-only ones aside, which the pipeline sets), so that a field added to it is
// not silently dropped from the chunks of a batch.
func TestRenderInputDetached(t *testing.T) {
	t.Parallel()
	in := RenderInput{
		ColMask: 5, FlagMask: 6, OrderSpec: 7, HasSeek: true,
		SliceLens: []int{1, 2}, TupleLens: []int{3}, Subs: make([]Query, 2),
	}
	got := in.detached()
	if !reflect.DeepEqual(got, in) {
		t.Fatalf("detached = %+v, want %+v", got, in)
	}
	got.SliceLens[0], got.TupleLens[0] = 9, 9
	if in.SliceLens[0] != 1 || in.TupleLens[0] != 3 {
		t.Fatalf("detached shares its arrays with the call's: %+v", in)
	}
	if n := reflect.TypeFor[RenderInput]().NumField(); n != 9 {
		t.Fatalf("RenderInput has %d fields: detached must carry the new ones (or the pipeline sets them)", n)
	}
}

// The error names the statement and the sizes, and says why the statement's own method did not chunk it.
func TestCollectionTooLargeErrorSaysWhy(t *testing.T) {
	t.Parallel()
	const head = `sqlgen: statement "db.S": collection of 30 items exceeds the single-statement limit of 10 items`
	const params = `sqlgen: statement "S": its 9 bound parameters exceed the engine's limit of 8 for one statement`
	for _, tc := range []struct {
		err  CollectionTooLargeError
		want string
	}{
		{CollectionTooLargeError{Statement: "S", Package: "db", Items: 30, Limit: 10, Reason: "it uses GROUP BY"},
			head + ", and the statement cannot be chunked: it uses GROUP BY"},
		{CollectionTooLargeError{Statement: "S", Package: "db", Items: 30, Limit: 10},
			head + ", and the statement cannot be chunked"},
		// Params: Items and Limit count bound parameters (every pipeline operation's error, and a call's past
		// the engine's limit); the reason, else that a pipeline operation is never chunked.
		{CollectionTooLargeError{Statement: "S", Items: 9, Limit: 8, Params: true, Pipeline: true},
			params + ", and a pipeline operation is never chunked (split the collection over several operations, " +
				"or call the statement's own method)"},
		{CollectionTooLargeError{Statement: "S", Items: 9, Limit: 8, Params: true, Pipeline: true, Reason: "r"},
			params + ", and the statement cannot be chunked: r"},
		{CollectionTooLargeError{Statement: "S", Items: 9, Limit: 8, Params: true},
			params + ", and the statement cannot be chunked"},
	} {
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("Error() = %q\nwant      %q", got, tc.want)
		}
		if !errors.Is(&tc.err, ErrCollectionTooLarge) {
			t.Errorf("%v: not ErrCollectionTooLarge", &tc.err)
		}
	}
}
