package genrt

// A driver that prepares in-band (MarkInbandPreparer): the statement cache keeps deciding what is hot, within the
// same bounds and by the same policy as when it holds *sql.Stmt handles, but never prepares on the pool and tells
// the driver instead, on every path.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// The marks of this package are found in whatever order they wrap each other.
func TestMarksOfSeesThroughTheWrappers(t *testing.T) {
	t.Parallel()
	base := &mockDriver{}
	wrap := func(cfg *mockDriverConfig) driver.Driver { return WrapConnector(&mockConnector{cfg: cfg}).Driver() }
	for _, tc := range []struct {
		name string
		d    driver.Driver
		want driverMarks
	}{
		{"a plain driver", base, driverMarks{}},
		{"no driver", nil, driverMarks{}},
		{"in-band", MarkInbandPreparer(base), driverMarks{inband: true}},
		{"in-band under WrapConnector", wrap(&mockDriverConfig{inband: true}),
			driverMarks{wrapped: true, inband: true}},
		{"WrapConnector under in-band", MarkInbandPreparer(wrap(&mockDriverConfig{})),
			driverMarks{wrapped: true, inband: true}},
		{"WrapConnector", wrap(&mockDriverConfig{}), driverMarks{wrapped: true}},
	} {
		if got := marksOf(tc.d); got != tc.want {
			t.Errorf("%s: marksOf = %+v, want %+v", tc.name, got, tc.want)
		}
	}
}

// markConnector is a connector whose driver is mark applied to its own.
type markConnector struct {
	driver.Connector
	mark func(driver.Driver) driver.Driver
}

func (c markConnector) Driver() driver.Driver { return c.mark(c.Connector.Driver()) }

// Wherever the in-band mark is among the other wrappers, a pipeline in the caller's transaction keeps its single
// round trip and its statements their hints, and a pipeline that falls back gives the same reason.
func TestInbandMarkOrderDoesNotMatter(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	key, desc := MakeVariantKey(1, 0, 0, 0), staticExecDesc(1, "t")
	inside := WrapConnector(&mockConnector{cfg: &mockDriverConfig{enableWire: true, inband: true}})
	plain := WrapConnector(&mockConnector{cfg: &mockDriverConfig{enableWire: true}})
	outside := markConnector{plain, MarkInbandPreparer}
	for name, conn := range map[string]driver.Connector{"inside WrapConnector": inside, "outside": outside} {
		db := sql.OpenDB(conn)
		t.Cleanup(func() { _ = db.Close() })
		c := NewStmtCache(WithWire(WireRequired), withPromoteThreshold(1))
		t.Cleanup(func() { _ = c.Close() })
		var prepares []int
		for range 2 {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			tc := NewTxStmtCache(tx)
			p := NewPipeline(ctx, db, c, tc, true, EnginePostgres)
			QueueExec(p, desc, key, nil)
			if err := p.Flush(); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			prepares = append(prepares, p.ops[0].Prepare)
			_ = tc.Close()
			_ = tx.Rollback()
		}
		// A connection without a transaction of its own takes a PipelineTx inside one the runtime begins.
		err := RunPipelineTx(ctx, db, c, nil, true, EnginePostgres, nil, nil, func(p *Pipeline) error {
			QueueExec(p, desc, key, nil)
			return nil
		})
		if err != nil {
			t.Fatalf("%s: PipelineTx: %v", name, err)
		}
		if st := c.Stats(); st.WirePipelines != 3 || prepares[1] == 0 || !c.inbandFor(nil) {
			t.Errorf("%s: hints %v, %+v", name, prepares, st)
		}
	}
	// Without WrapConnector the in-band mark carries no batch: the pipeline falls back for that reason.
	db := sql.OpenDB(markConnector{&mockConnector{cfg: &mockDriverConfig{}}, MarkInbandPreparer})
	t.Cleanup(func() { _ = db.Close() })
	c := NewStmtCache()
	t.Cleanup(func() { _ = c.Close() })
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	p := NewPipeline(ctx, db, c, NewTxStmtCache(tx), true, EnginePostgres)
	QueueExec(p, desc, key, nil)
	if err := p.Flush(); err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback()
	if st := c.Stats(); st.FallbackReasons[FallbackNotWireConn] != 1 {
		t.Errorf("in-band alone: fallback reasons %v", st.FallbackReasons)
	}
}

// A pipeline counts each statement once, also when its batch was rendered and then declined, or rendered again:
// as many uses as on a pool of *sql.Stmt handles, where only the sequential run counts.
func TestInbandDeclinedPipelineCountsOnce(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	key, desc := MakeVariantKey(1, 0, 0, 0), staticExecDesc(1, "t")
	decline := func(context.Context, []PipelineOp) error { return NotApplicable(FallbackOther, "declined") }
	run := func(t *testing.T, inband, inTx, noOp bool) (CacheStats, int64) {
		cfg := &mockDriverConfig{enableWire: true, inband: inband, wireHandler: decline}
		db := newMockDB(t, cfg)
		c := NewStmtCache()
		t.Cleanup(func() { _ = c.Close() })
		var tc *TxStmtCache
		if inTx {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback() }()
			tc = NewTxStmtCache(tx)
		}
		p := NewPipeline(ctx, db, c, tc, true, EnginePostgres)
		if noOp {
			p.QueueExecNoop() // the batch is a copy of the pipeline's operations
		}
		QueueExec(p, desc, key, nil)
		if err := p.Flush(); err != nil {
			t.Fatal(err)
		}
		if cfg.wireCalls.Load() != 1 {
			t.Fatalf("the batch was offered %d times", cfg.wireCalls.Load())
		}
		return c.Stats(), cfg.hinted.Load()
	}
	for _, inTx := range []bool{false, true} {
		for _, noOp := range []bool{false, true} {
			stmt, _ := run(t, false, inTx, noOp)
			inband, hinted := run(t, true, inTx, noOp)
			if stmt != inband || hinted != 0 {
				t.Errorf("in a transaction %v, with a NoOp %v: hinted %d\n*sql.Stmt %+v\nin-band   %+v",
					inTx, noOp, hinted, stmt, inband)
			}
		}
	}

	c := NewStmtCache()
	t.Cleanup(func() { _ = c.Close() })
	c.inbandFor(newMockDB(t, &mockDriverConfig{inband: true}))
	ops := []PipelineOp{{key: key, stmtID: 1, Desc: desc, Decorators: OpDecorators{AssertRows: -1}}}
	var stats [2]CacheStats
	for i := range 2 { // as a batch is rendered again after its parameter types were looked up again
		if err := renderPipelineBatch(ctx, nil, DialectDollar, c, nil, ops); err != nil {
			t.Fatal(err)
		}
		stats[i] = c.Stats()
	}
	if stats[0] != stats[1] || stats[0].Misses != 1 || ops[0].SQL != BuildComposedSQL(desc, nil, DialectDollar) {
		t.Fatalf("one statement rendered twice: %q, %+v, then %+v", ops[0].SQL, stats[0], stats[1])
	}
}

// A cache whose first use is a pipeline knows it prepares in-band, and a hot statement's hint is the bound.
func TestInbandFirstUseIsAPipeline(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newInbandFixture(t, true, WithMaxPreparedStmts(48))
	key, desc := MakeVariantKey(1, 0, 0, 0), staticExecDesc(1, "t")
	for range 3 {
		p := NewPipeline(ctx, f.db, f.c, nil, true, EnginePostgres)
		QueueExec(p, desc, key, nil)
		if err := p.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if st := f.c.Stats(); len(f.prepares) != 3 || f.prepares[0] != 0 || f.prepares[1] != 48 || st.Promotions != 1 {
		t.Fatalf("hints %v, %+v", f.prepares, st)
	}
	if _, err := f.c.Exec(ctx, f.db, nil, true, key, 1, 0, 0, nil, DialectDollar, desc, &RenderInput{}); err != nil {
		t.Fatal(err)
	}
	if h := f.cfg.hint.Load(); h != 48 {
		t.Fatalf("PrepareHint %d, want the bound 48", h)
	}
}

// A driver that renders its batches itself (mysqlwire, through RenderMySQLBatch) gets the same hints as one whose
// batches the runtime renders: a plain operation counts towards making its statement hot, one with an assertion
// towards making the text rendered for it hot, as it renders it. On a pipeline of its own, in a transaction of the
// runtime's, and in the caller's. Its op.SQL is the batch's.
func TestInbandSelfRenderingDriverGetsHints(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newInbandFixture(t, true, WithMaxPreparedStmts(48))
	f.cfg.flavor = WireFlavorMySQL
	key, desc := MakeVariantKey(1, 0, 0, 0), staticExecDesc(1, "t")
	var named []bool
	f.cfg.wireHandler = func(_ context.Context, ops []PipelineOp) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: &MySQLFlavor{}, Preparer: &namePreparer{}})
		if err != nil {
			return err
		}
		for i := range ops {
			f.prepares = append(f.prepares, ops[i].Prepare)
			named = append(named, b.Named(i))
			ops[i].RowCount = 1
			if ops[i].OnDone != nil {
				ops[i].OnDone(1, nil)
			}
		}
		return nil
	}
	f.cfg.wireTxHandler = func(ctx context.Context, _ *sql.TxOptions, ops []PipelineOp) error {
		return f.cfg.wireHandler(ctx, ops)
	}
	arg := func() *[]any { a := []any{int64(7)}; return &a }
	queue := func(p *Pipeline) {
		p.QueueExec(1, desc, RenderInput{}, key, nil, arg(), nil)                              // plain
		p.QueueExec(1, desc, RenderInput{}, key, nil, arg(), nil).AssertRows(1)                // guarded
		p.QueueExec(1, desc, RenderInput{BranchGates: []BranchGate{{}}}, key, nil, arg(), nil) // gated
	}
	p := NewPipeline(ctx, f.db, f.c, nil, true, EngineMySQL)
	queue(p)
	if err := p.Flush(); err != nil {
		t.Fatal(err)
	}
	err := RunPipelineTx(ctx, f.db, f.c, nil, true, EngineMySQL, nil, nil, func(p *Pipeline) error {
		queue(p)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	p = NewPipeline(ctx, f.db, f.c, NewTxStmtCache(tx), true, EngineMySQL)
	queue(p)
	if err := p.Flush(); err != nil {
		t.Fatal(err)
	}
	// the plain statement is cold on its first use and hot from its second (threshold 2), the third operation's
	// (whose gate the runtime decides) is that second; the text rendered for the assertion is a statement of its
	// own, hot from its second batch on
	want := "[0 0 48 48 48 48 48 48 48]"
	if fmt.Sprint(f.prepares) != want || fmt.Sprint(named) != "[false false true true true true true true true]" {
		t.Fatalf("hints %v, want %s; named %v", f.prepares, want, named)
	}
	if st := f.c.Stats(); st.Promotions != 2 || st.WirePipelines != 3 {
		t.Fatalf("%+v", st)
	}

	// without the in-band mark the hints stay 0 and nothing is counted
	g := newInbandFixture(t, false)
	g.cfg.flavor = WireFlavorMySQL
	for range 3 {
		p := NewPipeline(ctx, g.db, g.c, nil, true, EngineMySQL)
		queue(p)
		if err := p.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if st := g.c.Stats(); fmt.Sprint(g.prepares) != "[0 0 0 0 0 0 0 0 0]" || st.Misses != 0 || st.Promotions != 0 {
		t.Fatalf("not in-band: hints %v, %+v", g.prepares, st)
	}
	hintPipelineOps(nil, DialectQuestion, []PipelineOp{{Prepare: 7}}) // no cache: nothing to do, no panic
	abort := []PipelineOp{{Decorators: OpDecorators{IsAbort: true}, Prepare: 7}}
	if hintPipelineOps(f.c, DialectQuestion, abort); abort[0].Prepare != 0 {
		t.Fatalf("an Abort, which runs no statement, was hinted %d", abort[0].Prepare)
	}
}

// On a cache that does not prepare in-band, a pipeline only reads what sequential calls cached: it counts nothing,
// so it never makes the sequential path prepare a statement on the pool.
func TestTouchWithoutInbandOnlyReads(t *testing.T) {
	t.Parallel()
	static := &QueryDescriptor{StmtID: 1, StaticSQL: "SELECT 1"}
	dynamic := staticExecDesc(2, "t")
	exact, inexact := MakeVariantKey(2, 0, 0, 0), MakeVariantKey(2, 0, 0, 0, 1, 2, 3, 4, 5)
	var none *StmtCache
	if text, _, ok := none.touch(&PipelineOp{Desc: static}, DialectDollar); !ok || text != "SELECT 1" {
		t.Fatalf("no cache, a static statement: %q %v", text, ok)
	}
	if _, _, ok := none.touch(&PipelineOp{Desc: dynamic, key: exact}, DialectDollar); ok {
		t.Fatal("no cache answered for a statement to render")
	}
	c := NewStmtCache(withPromoteThreshold(1))
	t.Cleanup(func() { _ = c.Close() })
	c.inbandFor(newMockDB(t, &mockDriverConfig{}))
	for range 3 {
		if _, _, ok := c.touch(&PipelineOp{Desc: dynamic, key: exact}, DialectDollar); ok {
			t.Fatal("a cold cache answered")
		}
		if _, _, ok := c.touch(&PipelineOp{Desc: dynamic, key: inexact}, DialectDollar); ok {
			t.Fatal("answered for a statement keyed by its SQL")
		}
	}
	if st := c.Stats(); st != (CacheStats{SQLKeyed: 3}) {
		t.Fatalf("touch counted: %+v", st)
	}
	if _, _, _, err := c.resolve(context.Background(), nil, nil, true, exact, 2, 0, 0, nil, DialectDollar, dynamic,
		&RenderInput{}); err != nil {
		t.Fatal(err)
	}
	before := c.Stats()
	if text, prepare, ok := c.touch(&PipelineOp{Desc: dynamic, key: exact}, DialectDollar); !ok || prepare != 0 ||
		text != BuildComposedSQL(dynamic, &RenderInput{}, DialectDollar) {
		t.Fatalf("a warm cache: %q %d %v", text, prepare, ok)
	}
	if after := c.Stats(); after != before {
		t.Fatalf("touch counted: %+v, then %+v", before, after)
	}
}

// inbandWorkload runs one random workload through two caches with the same options: stmt, on a pool it prepares
// *sql.Stmt handles on, through resolve, and inband, on a pool marked with MarkInbandPreparer, through resolve
// (sequential calls) and touch (pipelines) at random. Hotness, promotions, demotions, evictions and bounds must be
// the same after every call; the in-band pool is never asked to prepare.
func inbandWorkload(t *testing.T, rng *rand.Rand, history *[]string) CacheStats {
	ctx := context.Background()
	maxPrep := []int{1, 2, 3, 8, 16, 17, 33}[rng.IntN(7)]
	opts := []CacheOption{
		WithMaxPreparedStmts(maxPrep),
		WithMaxSQLVariants(1 + rng.IntN(48)),
		withPromoteThreshold(uint8(1 + rng.IntN(3))),
	}
	stmtCfg, inbandCfg := &mockDriverConfig{}, &mockDriverConfig{inband: true}
	stmtDB, inbandDB := newMockDB(t, stmtCfg), newMockDB(t, inbandCfg)
	stmt, inband := NewStmtCache(opts...), NewStmtCache(opts...)
	defer func() { _ = stmt.Close() }()
	defer func() { _ = inband.Close() }()
	inband.inbandFor(inbandDB) // as NewPipeline does

	n := 2 + rng.IntN(60)
	keys := make([]VariantKey, n)
	descs := make([]*QueryDescriptor, n)
	for i := range n {
		id := uint32(i + 1)
		keys[i] = MakeVariantKey(id, 0, 0, 0)
		if rng.IntN(8) == 0 { // keyed by its SQL
			keys[i] = MakeVariantKey(id, 0, 0, 0, 1, 2, 3, 4, 5)
		}
		descs[i] = staticExecDesc(id, "t"+strconv.Itoa(i)+strings.Repeat("x", rng.IntN(40)))
	}
	*history = (*history)[:0]
	for step := range 200 + rng.IntN(200) {
		i := rng.IntN(1 + rng.IntN(n)) // skewed: low indexes are hot
		usePrepared := rng.IntN(10) != 0
		pipeline := rng.IntN(2) == 0
		*history = append(*history, fmt.Sprintf("%d: key %d prepared %v pipeline %v", step, i, usePrepared, pipeline))
		ms, stmtText, _, err := stmt.resolve(ctx, stmtDB, nil, usePrepared, keys[i], uint32(i+1), 0, 0, nil,
			DialectDollar, descs[i], &RenderInput{})
		if err != nil {
			t.Fatal(err)
		}
		var text string
		var prepare int
		if pipeline {
			op := &PipelineOp{key: keys[i], stmtID: uint32(i + 1), Desc: descs[i], unprepared: !usePrepared}
			var ok bool
			if text, prepare, ok = inband.touch(op, DialectDollar); !ok {
				t.Fatal("touch on an in-band cache did not answer")
			}
		} else {
			var inMS *ManagedStmt
			inMS, text, prepare, err = inband.resolve(ctx, inbandDB, nil, usePrepared, keys[i], uint32(i+1), 0, 0, nil,
				DialectDollar, descs[i], &RenderInput{})
			if err != nil || inMS != nil {
				t.Fatalf("in-band resolve: statement %v, error %v", inMS, err)
			}
		}
		sentA := stmtText
		if ms != nil {
			sentA = ms.text
		}
		// A stale statement's replacement texts differ between the caches: they are unique per process.
		if want := BuildComposedSQL(descs[i], &RenderInput{}, DialectDollar); unreplaced(text) != want {
			t.Fatalf("in-band text %q, want %q", text, want)
		}
		if unreplaced(sentA) != unreplaced(text) {
			t.Fatalf("texts differ: %q and %q", sentA, text)
		}
		if hot := ms != nil; (prepare > 0) != hot || prepare != 0 && prepare != maxPrep {
			t.Fatalf("prepared statement %v, in-band hint %d (bound %d)", hot, prepare, maxPrep)
		}
		if rng.IntN(12) == 0 { // the statement went stale
			*history = append(*history, "  stale")
			stale := staleErr{state: "0A000", msg: stalePlanMsg, Routine: pgRoutine("0A000")}
			stmt.replaceStale(nil, keys[i], ms, stmtText, stale, descs[i], DialectDollar, &RenderInput{})
			inband.replaceStale(nil, keys[i], nil, text, stale, descs[i], DialectDollar, &RenderInput{})
		}
		_ = ms.Release()
		if a, b := stmt.Stats(), inband.Stats(); a != b {
			t.Fatalf("stats differ:\n*sql.Stmt %+v\nin-band   %+v", a, b)
		}
	}
	for i, key := range keys {
		sql := BuildComposedSQL(descs[i], &RenderInput{}, DialectDollar)
		if a, b := stmt.LookupState(key, sql), inband.LookupState(key, sql); a != b {
			t.Fatalf("key %d: state %v with *sql.Stmt, %v in-band", i, a, b)
		}
	}
	verifyCacheInvariants(t, stmt)
	verifyCacheInvariants(t, inband)
	st := inband.Stats()
	if st.ActivePrepared > maxPrep {
		t.Fatalf("%d hot statements, bound %d", st.ActivePrepared, maxPrep)
	}
	if got := stmtCfg.prepareCalls.Load(); got != int64(st.Promotions) {
		t.Fatalf("the *sql.Stmt pool prepared %d times for %d promotions", got, st.Promotions)
	}
	if got := inbandCfg.prepareCalls.Load(); got != 0 {
		t.Fatalf("the in-band pool was asked to prepare %d times", got)
	}
	return st
}

// unreplaced is text without the marker of a stale statement's replacement.
func unreplaced(text string) string {
	sql, _, _ := strings.Cut(text, replanMarker)
	return sql
}

func TestPropertyInbandHotnessMatchesPreparedStatements(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(2026, 12))
	var history []string
	var total CacheStats
	for run := range 150 {
		ok := t.Run(strconv.Itoa(run), func(t *testing.T) {
			st := inbandWorkload(t, rng, &history)
			total.Promotions += st.Promotions
			total.Demotions += st.Demotions
			total.Evictions += st.Evictions
			total.RejectedAdmits += st.RejectedAdmits
			total.Invalidations += st.Invalidations
		})
		if !ok {
			t.Fatalf("run %d, last steps:\n%s", run, strings.Join(history[max(0, len(history)-20):], "\n"))
		}
	}
	// The workloads reach every transition the two modes must agree on.
	if total.Promotions == 0 || total.Demotions == 0 || total.Evictions == 0 || total.RejectedAdmits == 0 ||
		total.Invalidations == 0 {
		t.Fatalf("the workloads miss a transition: %+v", total)
	}
}

// inbandFixture is a cache on a pool of single-round-trip connections, whose driver prepares in-band or not, and
// records the Prepare hint of every pipeline statement.
type inbandFixture struct {
	cfg      *mockDriverConfig
	db       *sql.DB
	c        *StmtCache
	mu       sync.Mutex
	prepares []int // PipelineOp.Prepare of every statement the pipelines sent
}

func newInbandFixture(t *testing.T, inband bool, opts ...CacheOption) *inbandFixture {
	f := &inbandFixture{}
	f.cfg = &mockDriverConfig{enableWire: true, enableWireTx: true, inband: inband}
	record := func(ctx context.Context, ops []PipelineOp) {
		f.mu.Lock()
		defer f.mu.Unlock()
		for i := range ops {
			f.prepares = append(f.prepares, ops[i].Prepare)
			if ops[i].Prepare > 0 { // the driver prepares what it is told to, once per statement it runs
				NoteInbandPrepare(ctx)
			}
			ops[i].RowCount = 1
			if ops[i].OnDone != nil {
				ops[i].OnDone(1, nil)
			}
		}
	}
	f.cfg.wireHandler = func(ctx context.Context, ops []PipelineOp) error { record(ctx, ops); return nil }
	f.cfg.wireTxHandler = func(ctx context.Context, _ *sql.TxOptions, ops []PipelineOp) error {
		record(ctx, ops)
		return nil
	}
	f.db = newMockDB(t, f.cfg)
	f.c = NewStmtCache(opts...)
	t.Cleanup(func() { _ = f.c.Close() })
	return f
}

// run makes every kind of call with the statement key/desc: the three sequential ones, alone and in a
// transaction, and a pipeline, alone and in a transaction of its own.
func (f *inbandFixture) run(t *testing.T, key VariantKey, desc *QueryDescriptor, usePrepared bool) {
	t.Helper()
	ctx := context.Background()
	id := desc.StmtID
	in := &RenderInput{}
	sequential := func(tc *TxStmtCache) {
		t.Helper()
		if _, err := f.c.Exec(ctx, f.db, tc, usePrepared, key, id, 0, 0, nil, DialectDollar, desc, in); err != nil {
			t.Fatal(err)
		}
		rows, ms, err := f.c.Query(ctx, f.db, tc, usePrepared, key, id, 0, 0, nil, DialectDollar, desc, in)
		if err != nil {
			t.Fatal(err)
		}
		_ = rows.Close()
		_ = ms.ms.Release()
		row, ms, err := f.c.QueryRow(ctx, f.db, tc, usePrepared, key, id, 0, 0, nil, DialectDollar, desc, in)
		if err != nil {
			t.Fatal(err)
		}
		_ = row.Err()
		_ = ms.ms.Release()
	}
	sequential(nil)
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	tc := NewTxStmtCache(tx)
	sequential(tc)
	_ = tc.Close()
	_ = tx.Rollback()

	p := NewPipeline(ctx, f.db, f.c, nil, usePrepared, EnginePostgres)
	QueueExec(p, desc, key, nil)
	if err := p.Flush(); err != nil {
		t.Fatal(err)
	}
	err = RunPipelineTx(ctx, f.db, f.c, nil, usePrepared, EnginePostgres, nil, nil, func(p *Pipeline) error {
		QueueExec(p, desc, key, nil)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// On an in-band pool, a hot statement is never prepared on the pool, on any path: the driver is told, in the
// context of a sequential call and in PipelineOp.Prepare. A pool without the mark sees neither, as before.
func TestInbandNeverPreparesOnThePool(t *testing.T) {
	t.Parallel()
	for _, inband := range []bool{true, false} {
		t.Run(fmt.Sprintf("in-band %v", inband), func(t *testing.T) {
			t.Parallel()
			f := newInbandFixture(t, inband, WithMaxPreparedStmts(32))
			const n = 6
			for range 4 {
				for i := range n {
					id := uint32(i + 1)
					f.run(t, MakeVariantKey(id, 0, 0, 0), staticExecDesc(id, "t"+strconv.Itoa(i)), true)
				}
			}
			st := f.c.Stats()
			if st.Promotions != n || st.ActivePrepared != n {
				t.Fatalf("every statement is hot: %+v", st)
			}
			hot := 0
			for _, p := range f.prepares {
				if p != 0 && (!inband || p != 32) {
					t.Fatalf("PipelineOp.Prepare %d", p)
				}
				hot += min(p, 1)
			}
			prepares, hinted, marked := f.cfg.prepareCalls.Load(), f.cfg.hinted.Load(), f.cfg.marked.Load()
			if inband {
				// Only the first call of each statement is cold (it is promoted by the second): its other 23
				// sequential calls and all 8 pipeline statements are hot. Every sequential call, the cold one
				// included, carries the hint, which tells the driver that the statement is sqlgen's. The mock driver
				// prepares each hot one and says so: every such statement, of either kind, reaches InbandPrepares.
				if got := st.InbandPrepares; got != uint64(hinted)+uint64(hot) {
					t.Fatalf("InbandPrepares %d, the driver prepared %d sequential and %d pipelined", got, hinted, hot)
				}
				if prepares != 0 || hinted != 23*n || marked != 24*n || f.cfg.hint.Load() != 32 || hot != 8*n ||
					f.cfg.openStmts.Load() != 0 {
					t.Fatalf("prepared %d, hinted %d of %d, hot pipeline statements %d, open %d",
						prepares, hinted, marked, hot, f.cfg.openStmts.Load())
				}
				return
			}
			if prepares < n || hinted != 0 || marked != 0 || hot != 0 || st.InbandPrepares != 0 {
				t.Fatalf("prepared %d, hinted %d of %d, hot pipeline statements %d", prepares, hinted, marked, hot)
			}
		})
	}
}

// Only a cache that prepares in-band hands its contexts the counter: a driver that notes a prepare under any other
// context (the application's own call, a pool without the mark, a cache of another pool) changes no statistic.
func TestNoteInbandPrepareCountsOnlyForItsCache(t *testing.T) {
	t.Parallel()
	NoteInbandPrepare(context.Background()) // no counter: nothing happens
	ctx := context.Background()
	other := newInbandFixture(t, true)
	other.c.inbandFor(other.db)
	for _, inband := range []bool{true, false} {
		f := newInbandFixture(t, inband)
		driver := func(ctx context.Context, ops []PipelineOp) error {
			NoteInbandPrepare(ctx) // by the driver of f, and, with another cache's context, of another pool
			NoteInbandPrepare(other.c.withHint(ctx, 1))
			for i := range ops {
				ops[i].RowCount = 1
			}
			return nil
		}
		f.cfg.wireHandler = driver
		f.cfg.wireTxHandler = func(ctx context.Context, _ *sql.TxOptions, ops []PipelineOp) error {
			return driver(ctx, ops)
		}
		p := NewPipeline(ctx, f.db, f.c, nil, true, EnginePostgres)
		QueueExec(p, staticExecDesc(1, "t"), MakeVariantKey(1, 0, 0, 0), nil)
		if err := p.Flush(); err != nil {
			t.Fatal(err)
		}
		if got, want := f.c.Stats().InbandPrepares, map[bool]uint64{true: 1, false: 0}[inband]; got != want {
			t.Errorf("in-band %v: InbandPrepares %d, want %d", inband, got, want)
		}
	}
	if got := other.c.Stats().InbandPrepares; got != 2 {
		t.Errorf("the other cache counted %d, want the 2 prepares noted under its context", got)
	}
}

// A view or a cache that asked for no prepared statements gets no hint: the statement is not hot for it.
func TestInbandRespectsWithPreparedFalse(t *testing.T) {
	t.Parallel()
	key, desc := MakeVariantKey(1, 0, 0, 0), staticExecDesc(1, "t")
	t.Run("the view", func(t *testing.T) {
		t.Parallel()
		f := newInbandFixture(t, true, withPromoteThreshold(1))
		f.run(t, key, desc, true) // hot
		f.mu.Lock()
		f.prepares = nil
		f.mu.Unlock()
		before := f.cfg.hinted.Load()
		f.run(t, key, desc, false)
		if f.cfg.hinted.Load() != before || len(f.prepares) != 2 || f.prepares[0] != 0 || f.prepares[1] != 0 {
			t.Fatalf("hinted %d more, pipeline hints %v", f.cfg.hinted.Load()-before, f.prepares)
		}
	})
	t.Run("the cache", func(t *testing.T) {
		t.Parallel()
		f := newInbandFixture(t, true, WithPrepared(false), withPromoteThreshold(1))
		f.run(t, key, desc, true)
		f.run(t, key, desc, true)
		hinted, marked := f.cfg.hinted.Load(), f.cfg.marked.Load()
		if hinted != 0 || marked == 0 || f.prepares[len(f.prepares)-1] != 0 || f.c.Stats().Promotions != 0 {
			t.Fatalf("hinted %d of %d, pipeline hints %v, %+v", hinted, marked, f.prepares, f.c.Stats())
		}
	})
}

// After a statement went stale (replaceStale), pipelines send its replacement text, as the sequential path does: a
// driver that prepares in-band names a statement by its text, so the stale one is not used again.
func TestStaleReplacementReachesPipelines(t *testing.T) {
	t.Parallel()
	for _, inband := range []bool{false, true} {
		t.Run(fmt.Sprintf("in-band %v", inband), func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			var sent []string
			cfg := &mockDriverConfig{enableWire: true, inband: inband}
			cfg.wireHandler = func(_ context.Context, ops []PipelineOp) error {
				for i := range ops {
					sent = append(sent, ops[i].SQL)
				}
				return nil
			}
			db := newMockDB(t, cfg)
			c := NewStmtCache()
			t.Cleanup(func() { _ = c.Close() })
			key, desc := MakeVariantKey(1, 0, 0, 0), staticExecDesc(1, "t")
			for range 3 {
				_, err := c.Exec(ctx, db, nil, true, key, 1, 0, 0, nil, DialectDollar, desc, &RenderInput{})
				if err != nil {
					t.Fatal(err)
				}
			}
			stale := staleErr{state: "0A000", msg: stalePlanMsg, Routine: pgRoutine("0A000")}
			sent0 := BuildComposedSQL(desc, &RenderInput{}, DialectDollar)
			next, again := c.replaceStale(nil, key, nil, sent0, stale, desc, DialectDollar, &RenderInput{})
			if !again || !strings.Contains(next, replanMarker) {
				t.Fatalf("replacement %q, again %v", next, again)
			}
			p := NewPipeline(ctx, db, c, nil, true, EnginePostgres)
			QueueExec(p, desc, key, nil)
			if err := p.Flush(); err != nil {
				t.Fatal(err)
			}
			if len(sent) != 1 || sent[0] != next {
				t.Fatalf("the pipeline sent %q, want the replacement %q", sent, next)
			}
		})
	}
}

// Sequential calls and pipelines of many goroutines on one in-band cache: the bounds and the lists hold, and the
// pool is never asked to prepare.
func TestInbandConcurrentCallers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cfg := &mockDriverConfig{inband: true}
	db := newMockDB(t, cfg)
	const bound = 5
	c := NewStmtCache(WithMaxPreparedStmts(bound), WithMaxSQLVariants(20), withPromoteThreshold(1))
	t.Cleanup(func() { _ = c.Close() })
	c.inbandFor(db)
	const n = 40
	var wg sync.WaitGroup
	var hot atomic.Int64
	for g := range 8 {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(g), 7))
			for range 300 {
				i := rng.IntN(1 + rng.IntN(n))
				key, desc := MakeVariantKey(uint32(i+1), 0, 0, 0), staticExecDesc(uint32(i+1), "t"+strconv.Itoa(i))
				var prepare int
				if rng.IntN(2) == 0 {
					_, prepare, _ = c.touch(&PipelineOp{key: key, stmtID: uint32(i + 1), Desc: desc}, DialectDollar)
				} else {
					var err error
					_, _, prepare, err = c.resolve(ctx, db, nil, true, key, uint32(i+1), 0, 0, nil, DialectDollar, desc,
						&RenderInput{})
					if err != nil {
						t.Error(err)
						return
					}
				}
				if prepare != 0 {
					hot.Add(1)
				}
			}
		})
	}
	wg.Wait()
	verifyCacheInvariants(t, c)
	if st := c.Stats(); st.ActivePrepared > bound || st.Promotions == 0 || hot.Load() == 0 {
		t.Fatalf("hot calls %d, %+v", hot.Load(), st)
	}
	if got := cfg.prepareCalls.Load(); got != 0 {
		t.Fatalf("the pool was asked to prepare %d times", got)
	}
}

// BenchmarkPipelineFlushWarm is the pipeline hot path: four statements the cache knows, flushed through a
// single-round-trip connection, and (sequential) through one that cannot run batches, whose fallback is
// reported once and then only counted.
func BenchmarkPipelineFlushWarm(b *testing.B) {
	for _, mode := range []string{"in-band=false", "in-band=true", "sequential"} {
		b.Run(mode, func(b *testing.B) {
			ctx := context.Background()
			db := newMockDB(b, &mockDriverConfig{enableWire: mode != "sequential", inband: mode == "in-band=true"})
			c := NewStmtCache()
			b.Cleanup(func() { _ = c.Close() })
			const n = 4
			var descs [n]*QueryDescriptor
			var keys [n]VariantKey
			for i := range n {
				descs[i] = staticExecDesc(uint32(i+1), "t"+strconv.Itoa(i))
				keys[i] = MakeVariantKey(uint32(i+1), 0, 0, 0)
				_, _, _, err := c.resolve(ctx, db, nil, true, keys[i], uint32(i+1), 0, 0, nil, DialectDollar, descs[i],
					&RenderInput{})
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				p := NewPipeline(ctx, db, c, nil, true, EnginePostgres)
				for i := range n {
					QueueExec(p, descs[i], keys[i], nil)
				}
				if err := p.Flush(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
