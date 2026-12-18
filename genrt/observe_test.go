package genrt

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// The observer (observe.go) over the mock drivers of runtime_test.go: what SQLite cannot reach (the wire path, the
// fallback reasons, a COMMIT whose outcome is unknown, the bound on a Trace, the turn counter, the observer's own
// panics). The generated-code side, on SQLite, is the root package's observe_test.go.

// obsLog collects the Traces an observer is handed.
type obsLog struct {
	mu  sync.Mutex
	got []*Trace
}

func (l *obsLog) add(t *Trace) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.got = append(l.got, t)
}

func (l *obsLog) take() []*Trace {
	l.mu.Lock()
	defer l.mu.Unlock()
	got := l.got
	l.got = nil
	return got
}

func (l *obsLog) one(t *testing.T) *Trace {
	t.Helper()
	got := l.take()
	if len(got) != 1 {
		t.Fatalf("%d traces, want 1:\n%s", len(got), renderAll(got))
	}
	return got[0]
}

func renderAll(ts []*Trace) string {
	var b strings.Builder
	for _, tr := range ts {
		b.WriteString(tr.String())
	}
	return b.String()
}

// obsDesc is the one statement the tests run: UPDATE items SET n = $1 WHERE id = $2.
var obsDesc = &QueryDescriptor{
	StmtID:    7,
	Name:      "Bump",
	Package:   "obs",
	StmtVerb:  VerbUpdate,
	StaticSQL: "UPDATE items SET n = $1 WHERE id = $2",
	Segments:  []string{"UPDATE items SET n = ", " WHERE ", "id = ", "", ""},
	Slots: []Slot{
		{Kind: SlotScalar},
		{Kind: SlotBranchGuardOpen},
		{Kind: SlotScalar},
		{Kind: SlotBranchGuardClose},
	},
}

const obsSQL = "UPDATE items SET n = $1 WHERE id = $2"

var obsKey = MakeVariantKey(7, 0, 0, 0)

// obsEnv is an observed cache over a mock database.
type obsEnv struct {
	cfg   *mockDriverConfig
	db    *sql.DB
	cache *StmtCache
	log   obsLog
}

func newObsEnv(t testing.TB, cfg *mockDriverConfig, opts ...CacheOption) *obsEnv {
	t.Helper()
	e := &obsEnv{cfg: cfg, db: newMockDB(t, cfg)}
	e.setCache(t, opts...)
	return e
}

func (e *obsEnv) setCache(t testing.TB, opts ...CacheOption) {
	t.Helper()
	e.cache = NewStmtCache(append([]CacheOption{WithObserver(e.log.add)}, opts...)...)
	t.Cleanup(func() { _ = e.cache.Close() })
}

// bump is one call of the statement, in tc's transaction (nil: none).
func (e *obsEnv) bump(ctx context.Context, tc *TxStmtCache, args ...any) error {
	_, err := e.cache.Exec(ctx, e.db, tc, true, obsKey, obsDesc.StmtID, 0, 0, nil, DialectDollar, obsDesc,
		&RenderInput{}, args...)
	return err
}

func (e *obsEnv) queue(p *Pipeline, args ...any) *ExecFuture {
	ab := AcquireArgsCap(len(args))
	*ab = append(*ab, args...)
	return p.QueueExec(obsDesc.StmtID, obsDesc, RenderInput{}, obsKey, nil, ab, nil)
}

// flush runs a pipeline of n statements in tc's transaction (nil: its own).
func (e *obsEnv) flush(ctx context.Context, tc *TxStmtCache, n int) error {
	p := NewPipeline(ctx, e.db, e.cache, tc, true, EnginePostgres)
	for i := range n {
		e.queue(p, int64(i), int64(1))
	}
	return p.Flush()
}

func (e *obsEnv) inTx(ctx context.Context, fn func(*TxStmtCache) error, opts ...TxOption) error {
	return RunTxWithRetry(ctx, e.db, e.cache, nil, nil, opts, fn)
}

func (e *obsEnv) pipelineTx(ctx context.Context, n int, opts ...TxOption) error {
	return RunPipelineTx(ctx, e.db, e.cache, nil, true, EnginePostgres, nil, opts, func(p *Pipeline) error {
		for i := range n {
			e.queue(p, int64(i), int64(1))
		}
		return nil
	})
}

func TestObserveCallFields(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	e := newObsEnv(t, &mockDriverConfig{})

	before := time.Now()
	if err := e.bump(ctx, nil, int64(5), int64(1)); err != nil {
		t.Fatal(err)
	}
	after := time.Now()
	tr := e.log.one(t)
	if tr.Kind != TraceCall || tr.Name != "obs.Bump" || tr.Err != nil {
		t.Fatalf("kind %v name %q err %v:\n%s", tr.Kind, tr.Name, tr.Err, tr)
	}
	if tr.Wire || tr.Tx != TxNone || tr.Attempt != 0 || tr.Turns != -1 || len(tr.Units) != 0 || tr.Omitted != 0 {
		t.Fatalf("a call outside a transaction on a plain driver: %+v", *tr)
	}
	if tr.Start.Before(before) || tr.Start.After(after) || tr.Duration <= 0 || tr.Duration > after.Sub(before) {
		t.Fatalf("start %v duration %v, outside [%v, %v]", tr.Start, tr.Duration, before, after)
	}
	if len(tr.Statements) != 1 {
		t.Fatalf("%d statements, want 1", len(tr.Statements))
	}
	st := tr.Statements[0]
	e.cfg.mu.Lock()
	sent := e.cfg.lastSQL // what the driver received, independently of the Trace
	e.cfg.mu.Unlock()
	if st.SQL != obsSQL || st.SQL != sent || st.Name != "obs.Bump" || st.Rows != 1 || st.Err != nil ||
		st.Skipped || st.Args != nil {
		t.Fatalf("statement %+v, driver got %q", st, sent)
	}
}

func TestObserveCallFailure(t *testing.T) {
	t.Parallel()
	boom := errors.New("exec failed")
	e := newObsEnv(t, &mockDriverConfig{failExec: boom})
	if err := e.bump(context.Background(), nil, int64(5), int64(1)); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	tr := e.log.one(t)
	if !errors.Is(tr.Err, boom) || len(tr.Statements) != 1 || !errors.Is(tr.Statements[0].Err, boom) ||
		tr.Statements[0].Rows != -1 {
		t.Fatalf("a failed call:\n%s%+v", tr, tr.Statements)
	}
}

// A statement is Prepared exactly when the driver was asked to prepare it: the flag follows the statement cache's
// promotion, which the mock driver counts independently.
func TestObserveCallPreparedFollowsPromotion(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cfg := &mockDriverConfig{}
	e := newObsEnv(t, cfg, withPromoteThreshold(3))
	var flags []bool
	for i := range 8 {
		if err := e.bump(ctx, nil, int64(i), int64(1)); err != nil {
			t.Fatal(err)
		}
		prepared := e.log.one(t).Statements[0].Prepared
		if want := cfg.prepareCalls.Load() > 0; prepared != want {
			t.Fatalf("call %d: Prepared = %v, the driver prepared %d statements", i, prepared, cfg.prepareCalls.Load())
		}
		flags = append(flags, prepared)
	}
	if flags[0] || !flags[len(flags)-1] || !slices.IsSorted(boolInts(flags)) {
		t.Fatalf("Prepared over 8 calls = %v: want false first, true last, never back", flags)
	}

	// no statement is prepared when the call says so
	e2 := newObsEnv(t, &mockDriverConfig{}, withPromoteThreshold(1))
	for i := range 4 {
		_, err := e2.cache.Exec(ctx, e2.db, nil, false, obsKey, obsDesc.StmtID, 0, 0, nil, DialectDollar, obsDesc,
			&RenderInput{}, int64(i), int64(1))
		if err != nil {
			t.Fatal(err)
		}
		if e2.log.one(t).Statements[0].Prepared {
			t.Fatalf("call %d: Prepared with usePrepared false", i)
		}
	}
}

func boolInts(bs []bool) []int {
	out := make([]int, len(bs))
	for i, b := range bs {
		if b {
			out[i] = 1
		}
	}
	return out
}

func TestObserveWirePipelineAndFallbackReasons(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		cfg  *mockDriverConfig
		opts []CacheOption
		wire bool
		why  FallbackReason
	}{
		{"one batch", &mockDriverConfig{enableWire: true}, nil, true, 0},
		{"wire off", &mockDriverConfig{enableWire: true}, []CacheOption{WithWire(WireOff)}, false, FallbackWireOff},
		{"plain connection", &mockDriverConfig{}, nil, false, FallbackNotWireConn},
	} {
		for _, kind := range []TraceKind{TracePipeline, TracePipelineTx} {
			e := newObsEnv(t, tc.cfg, tc.opts...)
			var err error
			if kind == TracePipeline {
				err = e.flush(ctx, nil, 3)
			} else {
				err = e.pipelineTx(ctx, 3)
			}
			if err != nil {
				t.Fatalf("%s %v: %v", tc.name, kind, err)
			}
			tr := e.log.one(t)
			if tr.Kind != kind || tr.Wire != tc.wire || tr.Tx != TxCommitted || tr.Err != nil || tr.Name != "" {
				t.Fatalf("%s %v:\n%s", tc.name, kind, tr)
			}
			if (kind == TracePipelineTx) != (tr.Attempt == 1) {
				t.Fatalf("%s %v: attempt %d", tc.name, kind, tr.Attempt)
			}
			if !tc.wire && tr.Fallback != tc.why {
				t.Fatalf("%s %v: fallback %v, want %v", tc.name, kind, tr.Fallback, tc.why)
			}
			if len(tr.Statements) != 3 {
				t.Fatalf("%s %v: %d statements, want 3", tc.name, kind, len(tr.Statements))
			}
			for i, st := range tr.Statements {
				if st.Name != "obs.Bump" || st.SQL != obsSQL || st.Rows != 1 || st.Skipped || st.Err != nil {
					t.Fatalf("%s %v: statement %d = %+v", tc.name, kind, i, st)
				}
			}
			if got := tc.cfg.wireCalls.Swap(0) == 1; got != tc.wire {
				t.Fatalf("%s %v: a batch was sent: %v, Wire = %v", tc.name, kind, got, tc.wire)
			}
			text := tr.String()
			if tc.wire != strings.Contains(text, "one batch") ||
				(!tc.wire && !strings.Contains(text, "sequential ("+tc.why.String()+")")) {
				t.Fatalf("%s %v: rendering does not say how it went:\n%s", tc.name, kind, text)
			}
		}
	}
}

// A pipeline whose first statement fails: the statements after it are Skipped, the transaction is rolled back, and
// nothing was committed.
func TestObserveFailedPipelineSkipsTheRest(t *testing.T) {
	t.Parallel()
	boom := errors.New("exec failed")
	cfg := &mockDriverConfig{failExec: boom}
	e := newObsEnv(t, cfg)
	if err := e.flush(context.Background(), nil, 3); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	tr := e.log.one(t)
	if tr.Tx != TxRolledBack || !errors.Is(tr.Err, boom) || len(tr.Statements) != 3 {
		t.Fatalf("a failed pipeline:\n%s", tr)
	}
	if !errors.Is(tr.Statements[0].Err, boom) || tr.Statements[0].Skipped || tr.Statements[0].Rows != -1 {
		t.Fatalf("the failing statement: %+v", tr.Statements[0])
	}
	for _, st := range tr.Statements[1:] {
		if !st.Skipped || st.Rows != -1 || st.Err != nil {
			t.Fatalf("a statement after the failure: %+v", st)
		}
	}
	if cfg.commitCalls.Load() != 0 || cfg.rollbackCalls.Load() != 1 {
		t.Fatalf("commits %d, rollbacks %d", cfg.commitCalls.Load(), cfg.rollbackCalls.Load())
	}
}

// Each statement of a pipeline says where it sits among the If arms and Try blocks around it (Branch), whether it ran
// or was skipped, and whether a Try block undid it (RolledBack), however the arms nest: the arm of a chain by its
// position, a Try inside an arm, an arm inside a Try, a Try inside a Try, and the Else of a Try.
func TestObserveBranchesAndRolledBackBlocks(t *testing.T) {
	t.Parallel()
	e := newObsEnv(t, &mockDriverConfig{})
	run := func(p *Pipeline) error {
		q := func(p *Pipeline) *ExecFuture { return e.queue(p, int64(0), int64(1)) }
		q(p) // 0: outside everything
		try(p, func(p *Pipeline) {
			f := q(p) // 1
			ifThen(p, f.RowsEq(2), func(p *Pipeline) { q(p) /* 2 */ }).
				ElseIf(f.RowsEq(1), func(p *Pipeline) {
					try(p, func(p *Pipeline) { q(p) /* 3 */ })
					g := q(p) // 4
					ifThen(p, g.RowsEq(2), func(p *Pipeline) { q(p) /* 5 */ }).Else(func(p *Pipeline) { q(p) /* 6 */ })
				}).
				ElseIf(f.Found(), func(p *Pipeline) { q(p) /* 7 */ }).
				Else(func(p *Pipeline) { q(p) /* 8 */ })
		}).Else(func(p *Pipeline) { q(p) /* 9 */ })
		try(p, func(p *Pipeline) {
			q(p)               // 10: succeeds, and is undone with the block
			q(p).AssertRows(2) // 11: fails, and the block is rolled back
			try(p, func(p *Pipeline) { q(p) /* 12 */ })
			q(p) // 13
		}).Else(func(p *Pipeline) {
			f := q(p) // 14
			ifThen(p, f.RowsEq(1), func(p *Pipeline) { q(p) /* 15 */ })
		})
		return nil
	}
	if err := RunPipelineTx(context.Background(), e.db, e.cache, nil, true, EnginePostgres, nil, nil, run); err != nil {
		t.Fatal(err)
	}
	tr := e.log.one(t)
	type want struct {
		branch  string
		skipped bool
		rolled  bool
		failed  bool // the statement the block caught
	}
	wants := []want{
		{"", false, false, false}, {"Try", false, false, false}, {"Try > If", true, false, false},
		{"Try > ElseIf > Try", false, false, false}, {"Try > ElseIf", false, false, false},
		{"Try > ElseIf > If", true, false, false}, {"Try > ElseIf > Else", false, false, false},
		{"Try > ElseIf 2", true, false, false}, {"Try > Else", true, false, false}, {"Try Else", true, false, false},
		{"Try", false, true, false}, {"Try", false, true, true}, {"Try > Try", true, false, false},
		{"Try", true, false, false}, {"Try Else", false, false, false}, {"Try Else > If", false, false, false},
	}
	if len(tr.Statements) != len(wants) {
		t.Fatalf("%d statements, want %d:\n%s", len(tr.Statements), len(wants), tr)
	}
	for i, w := range wants {
		st := tr.Statements[i]
		got := want{st.Branch, st.Skipped, st.RolledBack, st.Err != nil}
		if got != w {
			t.Errorf("statement %d: branch %q skipped %v rolled back %v err %v; want %+v", i, st.Branch, st.Skipped,
				st.RolledBack, st.Err, w)
		}
	}
	if t.Failed() {
		t.Log("\n" + tr.String())
	}
}

// What a failed COMMIT says about the transaction: one that may have happened is TxUnknown, one the database refused
// (a serialization failure) is TxRolledBack, and a retry is a second Trace with the next Attempt.
func TestObserveTransactionOutcomes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	serialization := &mockError{msg: "serialization failure on commit", sqlState: "40001"}
	policy := TxRetryPolicy{MaxRetries: 2, BaseDelay: time.Microsecond, MaxDelay: time.Microsecond}
	body := func(e *obsEnv) func(*TxStmtCache) error {
		return func(tc *TxStmtCache) error { return e.bump(ctx, tc, int64(1), int64(1)) }
	}
	for _, kind := range []TraceKind{TraceInTx, TracePipelineTx} {
		run := func(e *obsEnv, opts ...TxOption) error {
			if kind == TraceInTx {
				return e.inTx(ctx, body(e), opts...)
			}
			return e.pipelineTx(ctx, 1, opts...)
		}
		// the connection broke at COMMIT: it may or may not have happened
		e := newObsEnv(t, &mockDriverConfig{failCommit: io.EOF})
		if err := run(e); !errors.Is(err, ErrCommitOutcomeUnknown) {
			t.Fatalf("%v: err = %v", kind, err)
		}
		if tr := e.log.one(t); tr.Kind != kind || tr.Tx != TxUnknown || !errors.Is(tr.Err, ErrCommitOutcomeUnknown) ||
			!strings.Contains(tr.String(), "COMMIT; /* outcome unknown */") {
			t.Fatalf("%v, COMMIT failed with EOF:\n%s", kind, tr)
		}
		// the database refused the COMMIT, and the transaction is retried
		e = newObsEnv(t, &mockDriverConfig{failCommit: serialization, failCommitOnce: true})
		if err := run(e, WithTxRetry(policy)); err != nil {
			t.Fatalf("%v: err = %v", kind, err)
		}
		got := e.log.take()
		if len(got) != 2 {
			t.Fatalf("%v: %d traces for a retried transaction:\n%s", kind, len(got), renderAll(got))
		}
		if got[0].Attempt != 1 || got[0].Tx != TxRolledBack || !errors.Is(got[0].Err, serialization) ||
			got[1].Attempt != 2 || got[1].Tx != TxCommitted || got[1].Err != nil || got[0].Kind != kind {
			t.Fatalf("%v: the attempts:\n%s", kind, renderAll(got))
		}
		if !strings.Contains(got[1].String(), "(attempt 2)") || strings.Contains(got[0].String(), "attempt 1") {
			t.Fatalf("%v: the attempt is rendered:\n%s", kind, renderAll(got))
		}
	}
}

func TestObserveBeginFailure(t *testing.T) {
	t.Parallel()
	boom := errors.New("cannot begin")
	e := newObsEnv(t, &mockDriverConfig{failBegin: boom})
	ran := false
	err := e.inTx(context.Background(), func(*TxStmtCache) error { ran = true; return nil })
	if !errors.Is(err, boom) || ran {
		t.Fatalf("err = %v, ran = %v", err, ran)
	}
	tr := e.log.one(t)
	if tr.Kind != TraceInTx || tr.Tx != TxNone || !errors.Is(tr.Err, boom) || tr.Attempt != 1 || len(tr.Units) != 0 {
		t.Fatalf("a transaction that never began:\n%s", tr)
	}
}

// A transaction whose function panics (or whose goroutine exits) is rolled back, and so its Trace says; the panic
// goes on.
func TestObserveInTxThatDoesNotReturn(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cfg := &mockDriverConfig{}
	e := newObsEnv(t, cfg)
	func() {
		defer func() {
			if r := recover(); r != "app panic" {
				t.Fatalf("recovered %v, want the application's panic", r)
			}
		}()
		_ = e.inTx(ctx, func(tc *TxStmtCache) error {
			if err := e.bump(ctx, tc, int64(1), int64(1)); err != nil {
				t.Error(err)
			}
			panic("app panic")
		})
		t.Fatal("InTx returned")
	}()
	tr := e.log.one(t)
	if tr.Tx != TxRolledBack || !errors.Is(tr.Err, errUnitPanicked) || len(tr.Units) != 1 || tr.Units[0].Err != nil {
		t.Fatalf("a panicking transaction:\n%s", tr)
	}
	if cfg.commitCalls.Load() != 0 || cfg.rollbackCalls.Load() != 1 {
		t.Fatalf("commits %d, rollbacks %d", cfg.commitCalls.Load(), cfg.rollbackCalls.Load())
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = e.inTx(ctx, func(*TxStmtCache) error { runtime.Goexit(); return nil })
	}()
	wg.Wait()
	if tr := e.log.one(t); tr.Tx != TxRolledBack || !errors.Is(tr.Err, errUnitPanicked) {
		t.Fatalf("an exiting transaction:\n%s", tr)
	}
}

// A unit that begins after its transaction ended (a *Queries kept past InTx) is reported on its own: the
// transaction's Trace was handed over already.
func TestObserveUnitAfterItsTransactionEnded(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	e := newObsEnv(t, &mockDriverConfig{})
	var kept *TxStmtCache
	if err := e.inTx(ctx, func(tc *TxStmtCache) error { kept = tc; return nil }); err != nil {
		t.Fatal(err)
	}
	if tr := e.log.one(t); tr.Kind != TraceInTx || len(tr.Units) != 0 {
		t.Fatalf("the transaction:\n%s", tr)
	}
	if err := e.bump(ctx, kept, int64(1), int64(1)); err == nil {
		t.Fatal("a statement in a finished transaction succeeded")
	}
	if tr := e.log.one(t); tr.Kind != TraceCall || tr.Err == nil {
		t.Fatalf("the late call:\n%s", tr)
	}
}

// The bound on a Trace: MaxTraceEntries statements (or units) are kept, Omitted counts the rest, and the cost of
// the bound is not a lost unit: the transaction still ran them all.
func TestObserveMaxTraceEntries(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, n := range []int{0, 1, MaxTraceEntries - 1, MaxTraceEntries, MaxTraceEntries + 1, MaxTraceEntries + 37} {
		wantKept, wantOmitted := min(n, MaxTraceEntries), max(n-MaxTraceEntries, 0)
		check := func(what string, got, omitted int, tr *Trace) {
			t.Helper()
			if got != wantKept || omitted != wantOmitted {
				t.Fatalf("%d %s: kept %d, omitted %d; want %d, %d", n, what, got, omitted, wantKept, wantOmitted)
			}
			if wantOmitted > 0 && !strings.Contains(tr.String(), "/* ... "+strconv.Itoa(wantOmitted)+" more */\n") {
				t.Fatalf("%d %s: the rendering does not count the omitted:\n%s", n, what, tail(tr.String(), 3))
			}
		}
		cfg := &mockDriverConfig{enableWire: true}
		e := newObsEnv(t, cfg)
		if err := e.flush(ctx, nil, n); err != nil && n > 0 {
			t.Fatal(err)
		}
		if n > 0 {
			tr := e.log.one(t)
			check("statements of one batch", len(tr.Statements), tr.Omitted, tr)
		}

		e = newObsEnv(t, &mockDriverConfig{})
		err := e.inTx(ctx, func(tc *TxStmtCache) error {
			for i := range n {
				if err := e.bump(ctx, tc, int64(i), int64(1)); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		tr := e.log.one(t)
		check("units of a transaction", len(tr.Units), tr.Omitted, tr)
		if int(e.cfg.execCalls.Load()) != n {
			t.Fatalf("%d units: the driver ran %d statements", n, e.cfg.execCalls.Load())
		}
	}
}

func tail(s string, lines int) string {
	parts := strings.Split(strings.TrimRight(s, "\n"), "\n")
	return strings.Join(parts[max(len(parts)-lines, 0):], "\n")
}

// Units that end concurrently on one transaction (calls from several goroutines on the transaction's statement
// cache) are all kept, up to the bound, without a race.
func TestObserveConcurrentUnitsOfOneTransaction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	e := newObsEnv(t, &mockDriverConfig{})
	const workers, each = 8, MaxTraceEntries/8 + 20
	err := e.inTx(ctx, func(tc *TxStmtCache) error {
		var wg sync.WaitGroup
		for w := range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range each {
					if err := e.bump(ctx, tc, int64(w), int64(i)); err != nil {
						t.Error(err)
						return
					}
				}
			}()
		}
		wg.Wait()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	tr := e.log.one(t)
	if len(tr.Units) != MaxTraceEntries || tr.Omitted != workers*each-MaxTraceEntries {
		t.Fatalf("%d units kept, %d omitted of %d", len(tr.Units), tr.Omitted, workers*each)
	}
}

// The turns of a unit are the turns of a connection whose driver counts them (wire.TurnCounting): one per write
// of the client answered by the server, whatever the write carried. Over the mock wire connection below each
// statement, BEGIN, COMMIT and batch is one turn.
func TestObserveTurnsOfACountingConnection(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cfg := &mockDriverConfig{enableWire: true}
	connector := &obsTurnConnector{mockConnector: &mockConnector{cfg: cfg}}
	e := &obsEnv{cfg: cfg, db: sql.OpenDB(WrapConnector(connector))}
	t.Cleanup(func() { _ = e.db.Close() })
	e.db.SetMaxOpenConns(1)
	e.setCache(t)

	if err := e.bump(ctx, nil, int64(1), int64(1)); err != nil {
		t.Fatal(err)
	}
	if tr := e.log.one(t); tr.Turns != 1 {
		t.Fatalf("a call: %d turns, want 1:\n%s", tr.Turns, tr)
	}
	if err := e.flush(ctx, nil, 4); err != nil {
		t.Fatal(err)
	}
	if tr := e.log.one(t); !tr.Wire || tr.Turns != 1 {
		t.Fatalf("a pipeline of 4 statements in one batch: %d turns, want 1:\n%s", tr.Turns, tr)
	}

	// BEGIN, the two statements, COMMIT: the transaction's, the COMMIT's included
	err := e.inTx(ctx, func(tc *TxStmtCache) error {
		for range 2 {
			if err := e.bump(ctx, tc, int64(1), int64(1)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	tr := e.log.one(t)
	if tr.Turns != 4 || len(tr.Units) != 2 || tr.Units[0].Turns != 1 || tr.Units[1].Turns != 1 {
		t.Fatalf("a transaction of 2 calls: %d turns, want 4:\n%s", tr.Turns, tr)
	}
	if !strings.Contains(tr.String(), "4 network turns") || !strings.Contains(tr.Units[0].String(), "1 network turn,") {
		t.Fatalf("the turns are rendered:\n%s", tr)
	}
	// the sentinel that points the counter at the transaction is answered by the wrapper, never sent
	if cfg.execCalls.Load() != 3 { // the call, and the two calls of the transaction
		t.Fatalf("the driver ran %d statements, want 3", cfg.execCalls.Load())
	}

	// a rolled back transaction counts its ROLLBACK, a panicking one too
	boom := errors.New("boom")
	if err := e.inTx(ctx, func(tc *TxStmtCache) error { return boom }); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	if tr := e.log.one(t); tr.Turns != 2 || tr.Tx != TxRolledBack { // BEGIN, ROLLBACK
		t.Fatalf("a rolled back transaction: %d turns, want 2:\n%s", tr.Turns, tr)
	}
	func() {
		defer func() { _ = recover() }()
		_ = e.inTx(ctx, func(tc *TxStmtCache) error { panic("boom") })
	}()
	if tr := e.log.one(t); tr.Turns != 2 || tr.Tx != TxRolledBack {
		t.Fatalf("a panicking transaction: %d turns, want 2:\n%s", tr.Turns, tr)
	}
}

// obsTurnConnector makes connections that count their turns the way pgxwire does: their traffic goes through a
// TurnCounter over a net.Pipe, whose far end answers every byte.
type obsTurnConnector struct{ *mockConnector }

func (c *obsTurnConnector) Connect(ctx context.Context) (driver.Conn, error) {
	cli, srv := net.Pipe()
	go func() { // the server: answers each byte with one
		var b [1]byte
		for {
			if _, err := srv.Read(b[:]); err != nil {
				return
			}
			if _, err := srv.Write(b[:]); err != nil {
				return
			}
		}
	}()
	tc := NewTurnCounter(ctx)
	return &obsTurnConn{mockWireConn: mockWireConn{mockConn{cfg: c.cfg}}, tc: tc, cli: tc.Conn(cli), srv: srv}, nil
}

type obsTurnConn struct {
	mockWireConn
	tc       *TurnCounter
	cli, srv net.Conn
}

func (c *obsTurnConn) TurnCounter() *TurnCounter { return c.tc }

func (c *obsTurnConn) turn() {
	var b [1]byte
	_, _ = c.cli.Write(b[:])
	_, _ = c.cli.Read(b[:])
}

func (c *obsTurnConn) Close() error {
	_ = c.cli.Close()
	return c.srv.Close()
}

func (c *obsTurnConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	c.turn()
	return c.mockConn.ExecContext(ctx, q, args)
}

func (c *obsTurnConn) ExecPipeline(ctx context.Context, ops []PipelineOp) error {
	c.turn()
	return c.mockWireConn.ExecPipeline(ctx, ops)
}

func (c *obsTurnConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.turn()
	tx, err := c.mockConn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &obsTurnTx{Tx: tx, c: c}, nil
}

type obsTurnTx struct {
	driver.Tx
	c *obsTurnConn
}

func (t *obsTurnTx) Commit() error   { t.c.turn(); return t.Tx.Commit() }
func (t *obsTurnTx) Rollback() error { t.c.turn(); return t.Tx.Rollback() }

// fakeNet is a net.Conn whose reads return what the test says: 1 byte, or none.
type fakeNet struct {
	net.Conn
	empty bool
}

func (f *fakeNet) Write(p []byte) (int, error) { return len(p), nil }
func (f *fakeNet) Read(p []byte) (int, error) {
	if f.empty {
		return 0, io.EOF
	}
	return 1, nil
}

// observingOn makes the process observed for good, as one with any observed cache is.
func observingOn() { _ = NewStmtCache(WithObserver(func(*Trace) {})).Close() }

// The counter's rule, over random traffic: a read that returns data, after at least one write since the previous
// such read, is one turn. Reads of nothing, reads without a write, and any number of writes in a row count none.
func TestTurnCounterCountsReadsThatAnswerWrites(t *testing.T) {
	t.Parallel()
	observingOn()
	rng := rand.New(rand.NewPCG(11, 22))
	for round := range 300 {
		u := newUnit(TraceCall, nil, nil)
		tc := NewTurnCounter(u.in(context.Background()))
		nc := &fakeNet{}
		c := tc.Conn(nc)
		want, wrote := 0, false
		for range rng.IntN(40) {
			switch rng.IntN(4) {
			case 0, 1:
				if _, err := c.Write([]byte{1}); err != nil {
					t.Fatal(err)
				}
				wrote = true
			case 2:
				nc.empty = false
				if _, err := c.Read(make([]byte, 1)); err != nil {
					t.Fatal(err)
				}
				if wrote {
					want++
				}
				wrote = false
			default: // the answer did not arrive: no turn, and the write still waits for it
				nc.empty = true
				if _, err := c.Read(make([]byte, 1)); err == nil {
					t.Fatal("read of nothing succeeded")
				}
			}
		}
		u.end(nil)
		if u.t.Turns != want {
			t.Fatalf("round %d: %d turns, want %d", round, u.t.Turns, want)
		}
	}
}

// A counter made outside any observed unit counts for nobody: the turns of units stay unknown (-1) until it is
// pointed at one, and then they are counted for that unit alone.
func TestTurnCounterWithoutAUnitCountsNothing(t *testing.T) {
	t.Parallel()
	observingOn()
	turn := func(c net.Conn) {
		_, _ = c.Write([]byte{1})
		_, _ = c.Read(make([]byte, 1))
	}
	tc := NewTurnCounter(context.Background())
	under := &fakeNet{}
	c := tc.Conn(under)
	if got := c.(interface{ NetConn() net.Conn }).NetConn(); got != under {
		t.Fatalf("NetConn() = %v, want the counted connection", got)
	}
	bystander := newUnit(TraceCall, nil, nil)
	turn(c)
	bystander.end(nil)
	if bystander.t.Turns != -1 {
		t.Fatalf("turns = %d, want -1 (not counted)", bystander.t.Turns)
	}
	u := newUnit(TraceCall, nil, nil)
	tc.track(u.in(context.Background()))
	turn(c)
	turn(c)
	u.end(nil)
	if u.t.Turns != 2 || bystander.turns.n.Load() != 0 {
		t.Fatalf("turns = %d (bystander's %d), want 2 (0)", u.t.Turns, bystander.turns.n.Load())
	}
	if turnCounterOf(struct{}{}) != nil || turnCounterOf(&obsTurnConn{tc: tc}) != tc {
		t.Fatal("turnCounterOf does not find the counter of a connection that has one, and only that")
	}
}

// An observer that panics changes nothing about what a unit returns, whichever unit it is.
func TestObserverPanicsAreRecovered(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cfg := &mockDriverConfig{enableWire: true}
	e := &obsEnv{cfg: cfg, db: newMockDB(t, cfg)}
	panics := 0
	e.cache = NewStmtCache(WithObserver(func(*Trace) { panics++; panic("observer bug") }))
	t.Cleanup(func() { _ = e.cache.Close() })
	boom := errors.New("body failed")
	if err := e.bump(ctx, nil, int64(1), int64(1)); err != nil {
		t.Fatalf("call: %v", err)
	}
	if err := e.flush(ctx, nil, 2); err != nil {
		t.Fatalf("pipeline: %v", err)
	}
	if err := e.pipelineTx(ctx, 2); err != nil {
		t.Fatalf("PipelineTx: %v", err)
	}
	if err := e.inTx(ctx, func(tc *TxStmtCache) error { return e.bump(ctx, tc, int64(1), int64(1)) }); err != nil {
		t.Fatalf("InTx: %v", err)
	}
	if err := e.inTx(ctx, func(*TxStmtCache) error { return boom }); err != boom {
		t.Fatalf("a failing InTx returned %v, want its own error", err)
	}
	func() {
		defer func() {
			if r := recover(); r != "app panic" {
				t.Fatalf("a panic of the application became %v", r)
			}
		}()
		_ = e.inTx(ctx, func(*TxStmtCache) error { panic("app panic") })
	}()
	if panics != 6 { // synchronous, on this goroutine: one per unit, the transaction's units being its own
		t.Fatalf("the observer ran %d times, want 6", panics)
	}
}

//sqlgen:serial slog's default logger and observerPanicked are process-wide
func TestObserverPanicIsLoggedOnce(t *testing.T) {
	var out bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&out, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	observerPanicked.Store(false)
	cfg := &mockDriverConfig{}
	e := &obsEnv{cfg: cfg, db: newMockDB(t, cfg)}
	e.cache = NewStmtCache(WithObserver(func(*Trace) { panic("first bug") }))
	t.Cleanup(func() { _ = e.cache.Close() })
	for range 3 {
		if err := e.bump(context.Background(), nil, int64(1), int64(1)); err != nil {
			t.Fatal(err)
		}
	}
	log := out.String()
	if n := strings.Count(log, "an observer (WithObserver) panicked"); n != 1 || !strings.Contains(log, "first bug") ||
		!strings.Contains(log, "level=WARN") {
		t.Fatalf("%d warnings logged, want 1 naming the panic:\n%s", n, log)
	}
}

// Arguments are recorded only when asked for, and then as copies: nothing the caller or the runtime reuses (a
// []byte, the runtime's pooled argument slice) shows through.
func TestObservedArgsAreOptInAndIsolated(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, wire := range []bool{false, true} {
		for _, withArgs := range []bool{false, true} {
			cfg := &mockDriverConfig{enableWire: wire}
			var opts []CacheOption
			if withArgs {
				opts = append(opts, WithObservedArgs())
			}
			e := newObsEnv(t, cfg, opts...)
			payload := []byte("payload")
			if err := e.bump(ctx, nil, payload, int64(1)); err != nil {
				t.Fatal(err)
			}
			p := NewPipeline(ctx, e.db, e.cache, nil, true, EnginePostgres)
			e.queue(p, payload, int64(2))
			e.queue(p, nil, int64(3))
			if err := p.Flush(); err != nil {
				t.Fatal(err)
			}
			clear(payload) // the caller reuses its buffer
			copy(payload, "REUSED!")
			got := e.log.take()
			if len(got) != 2 || len(got[0].Statements) != 1 || len(got[1].Statements) != 2 {
				t.Fatalf("wire=%v: traces:\n%s", wire, renderAll(got))
			}
			all := []TraceStatement{got[0].Statements[0], got[1].Statements[0], got[1].Statements[1]}
			for i, st := range all {
				if !withArgs {
					if st.Args != nil || strings.Contains(got[min(i, 1)].String(), "args") {
						t.Fatalf("wire=%v: statement %d has args %v without WithObservedArgs", wire, i, st.Args)
					}
					continue
				}
				if len(st.Args) != 2 || st.Args[1] != int64(i+1) {
					t.Fatalf("wire=%v: statement %d args = %#v", wire, i, st.Args)
				}
			}
			if withArgs {
				for i := range 2 {
					if !bytes.Equal(all[i].Args[0].([]byte), []byte("payload")) {
						t.Fatalf("wire=%v: statement %d saw the caller's buffer change: %q", wire, i, all[i].Args[0])
					}
				}
				if b, ok := all[2].Args[0].([]byte); ok || all[2].Args[0] != nil {
					t.Fatalf("wire=%v: a nil argument became %#v %v", wire, all[2].Args[0], b)
				}
			}
		}
	}
}

// A statement sent again after going stale: the failed send gets the error, unless the trace was full and it was
// not recorded, where the error must not land on an unrelated earlier statement.
func TestSentAgainBlamesTheFailedSend(t *testing.T) {
	t.Parallel()
	observing.Store(true) // as any observed cache sets it, for good
	desc := &QueryDescriptor{Package: "p", Name: "N"}
	stale := errors.New("stale")
	for _, full := range []bool{false, true} {
		u := newUnit(TraceCall, nil, nil)
		ctx := u.in(context.Background())
		n := 1
		if full {
			n = MaxTraceEntries + 1
		}
		for range n {
			sent(ctx, desc, "SELECT 1", nil, 0, nil)
		}
		sentAgain(ctx, desc, "SELECT 2", stale, nil)
		blamed := 0
		for _, st := range u.t.Statements {
			if st.Err != nil {
				blamed++
			}
		}
		last := u.t.Statements[len(u.t.Statements)-1]
		if full && (blamed != 0 || u.t.Omitted != 2) ||
			!full && (blamed != 1 || len(u.t.Statements) != 2 || last.SQL != "SELECT 2" || last.Prepared) {
			t.Fatalf("full %v: %d blamed, %d omitted: %+v", full, blamed, u.t.Omitted, last)
		}
	}
}

// The MySQL flavor inlines the arguments into its batch (RenderMySQLBatch sets each op.SQL to its part of it): the
// Trace has the statement with its placeholders, and no argument value anywhere unless WithObservedArgs.
func TestObserveMySQLBatchCarriesNoArguments(t *testing.T) {
	t.Parallel()
	for _, args := range []bool{false, true} {
		cfg := &mockDriverConfig{enableWire: true, wireHandler: func(_ context.Context, ops []PipelineOp) error {
			_, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: &MySQLFlavor{}})
			return err
		}}
		var opts []CacheOption
		if args {
			opts = append(opts, WithObservedArgs())
		}
		e := newObsEnv(t, cfg, opts...)
		p := NewPipeline(context.Background(), e.db, e.cache, nil, true, EngineMySQL)
		e.queue(p, int64(-987654), int64(424242))
		if err := p.Flush(); err != nil {
			t.Fatal(err)
		}
		tr := e.log.one(t)
		st := tr.Statements[0]
		text := tr.String()
		leaked := strings.Contains(text, "987654") || strings.Contains(text, "424242")
		if !tr.Wire || st.SQL != "UPDATE items SET n = ? WHERE id = ?" || leaked != args || (st.Args != nil) != args {
			t.Fatalf("args %v: %q, args %v:\n%s", args, st.SQL, st.Args, text)
		}
	}
}

// The statement of an If arm in a MySQL batch is shown as itself, with its placeholders: not with the PostgreSQL
// settings the question dialect would render its gate with, which the batch does not carry.
func TestObserveMySQLBatchShowsAGatedStatementWithoutItsGate(t *testing.T) {
	t.Parallel()
	cfg := &mockDriverConfig{enableWire: true, wireHandler: func(_ context.Context, ops []PipelineOp) error {
		_, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: &MySQLFlavor{}})
		return err
	}}
	e := newObsEnv(t, cfg)
	p := NewPipeline(context.Background(), e.db, e.cache, nil, true, EngineMySQL)
	f := e.queue(p, int64(1), int64(2))
	ifThen(p, f.Found(), func(p *Pipeline) { e.queue(p, int64(3), int64(4)) })
	if err := p.Flush(); err != nil {
		t.Fatal(err)
	}
	tr := e.log.one(t)
	if !tr.Wire || len(tr.Statements) != 2 || tr.Statements[1].Branch != "If" {
		t.Fatalf("the trace:\n%s", tr)
	}
	for _, st := range tr.Statements {
		if st.SQL != "UPDATE items SET n = ? WHERE id = ?" {
			t.Fatalf("statement %q", st.SQL)
		}
	}
}

// A transaction's Trace is bounded as a whole: its units hold MaxTraceEntries statements between them, and a unit
// that would exceed that keeps its line, its statements counted in its Omitted.
func TestAdoptBoundsTheWholeTrace(t *testing.T) {
	t.Parallel()
	tx := newUnit(TraceInTx, nil, nil)
	half := MaxTraceEntries/2 + 1
	for i := range 3 {
		child := &Trace{Statements: make([]TraceStatement, half)}
		if !tx.adopt(child) {
			t.Fatal("refused")
		}
		want := 0
		if i == 0 {
			want = half
		}
		if len(child.Statements) != want || child.Omitted != half-want {
			t.Fatalf("unit %d: %d statements, %d omitted", i, len(child.Statements), child.Omitted)
		}
	}
	if len(tx.t.Units) != 3 || tx.nested != half {
		t.Fatalf("%d units, %d statements", len(tx.t.Units), tx.nested)
	}
}

// A named []byte type is copied too, keeping its type.
func TestCopyArgsCopiesNamedByteSlices(t *testing.T) {
	t.Parallel()
	type raw []byte
	orig := raw("{}")
	cp := copyArgs([]any{orig})[0].(raw)
	orig[0] = 'x'
	if string(cp) != "{}" {
		t.Fatalf("the copy changed with the original: %q", cp)
	}
}

// A single round trip that failed tells nothing of what each of its statements did: their rows are unknown, and
// the error is the trace's.
func TestObserveFailedWireBatch(t *testing.T) {
	t.Parallel()
	boom := errors.New("batch failed")
	cfg := &mockDriverConfig{enableWire: true, wireHandler: func(context.Context, []PipelineOp) error { return boom }}
	e := newObsEnv(t, cfg)
	if err := e.flush(context.Background(), nil, 3); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	tr := e.log.one(t)
	if !tr.Wire || tr.Tx != TxRolledBack || !errors.Is(tr.Err, boom) || len(tr.Statements) != 3 {
		t.Fatalf("a failed batch:\n%s", tr)
	}
	for _, st := range tr.Statements {
		if st.Rows != -1 {
			t.Fatalf("a statement of a failed batch: %+v", st)
		}
	}
}

// copyArgs over random argument lists: equal to the original, sharing nothing mutable with it.
func TestCopyArgsSharesNothing(t *testing.T) {
	t.Parallel()
	if copyArgs(nil) != nil {
		t.Fatal("copyArgs(nil) != nil")
	}
	rng := rand.New(rand.NewPCG(5, 6))
	for round := range 500 {
		orig := make([]any, rng.IntN(8))
		snapshot := make([]any, len(orig))
		for i := range orig {
			switch rng.IntN(5) {
			case 0:
				orig[i] = nil
			case 1:
				orig[i] = rng.Int64()
			case 2:
				orig[i] = strings.Repeat("s", rng.IntN(5))
			case 3:
				orig[i] = []byte(nil)
			default:
				b := make([]byte, rng.IntN(6))
				for j := range b {
					b[j] = byte(rng.IntN(256))
				}
				orig[i] = b
			}
			if b, ok := orig[i].([]byte); ok && b != nil {
				snapshot[i] = bytes.Clone(b)
			} else {
				snapshot[i] = orig[i]
			}
		}
		cp := copyArgs(orig)
		for i := range orig { // the owner reuses everything
			if b, ok := orig[i].([]byte); ok {
				for j := range b {
					b[j]++
				}
			}
			orig[i] = "overwritten"
		}
		if len(cp) != len(snapshot) {
			t.Fatalf("round %d: %d args, want %d", round, len(cp), len(snapshot))
		}
		for i := range cp {
			b, isBytes := cp[i].([]byte)
			sb, wantBytes := snapshot[i].([]byte)
			switch {
			case isBytes != wantBytes || (isBytes && !bytes.Equal(b, sb)):
				t.Fatalf("round %d arg %d: %#v, want %#v", round, i, cp[i], snapshot[i])
			case !isBytes && cp[i] != snapshot[i]:
				t.Fatalf("round %d arg %d: %#v, want %#v", round, i, cp[i], snapshot[i])
			case isBytes && (b == nil) != (sb == nil):
				t.Fatalf("round %d arg %d: nil-ness of the bytes changed", round, i)
			}
		}
	}
}

func TestTraceKindAndOutcomeNames(t *testing.T) {
	t.Parallel()
	for k, want := range map[TraceKind]string{
		TraceCall: "call", TracePipeline: "Pipeline", TracePipelineTx: "PipelineTx", TraceInTx: "InTx", 77: "unknown",
	} {
		if got := k.String(); got != want {
			t.Errorf("TraceKind(%d) = %q, want %q", k, got, want)
		}
	}
	for o, want := range map[TxOutcome]string{
		TxNone: "none", TxCommitted: "committed", TxRolledBack: "rolled back", TxUnknown: "outcome unknown",
		9: "unknown",
	} {
		if got := o.String(); got != want {
			t.Errorf("TxOutcome(%d) = %q, want %q", o, got, want)
		}
	}
	unknown := fmtErr{ErrCommitOutcomeUnknown}
	for _, tc := range []struct {
		err          error
		duringCommit bool
		want         TxOutcome
	}{
		{nil, false, TxCommitted},
		{nil, true, TxCommitted},
		{errors.New("body"), false, TxRolledBack},
		{errors.New("commit refused"), true, TxRolledBack},
		{unknown, true, TxUnknown},
		{unknown, false, TxRolledBack}, // an unknown outcome before the COMMIT is a mark the body gave
	} {
		if got := txOutcomeOf(tc.err, tc.duringCommit); got != tc.want {
			t.Errorf("txOutcomeOf(%v, %v) = %v, want %v", tc.err, tc.duringCommit, got, tc.want)
		}
	}
}

type fmtErr struct{ error }

func (e fmtErr) Unwrap() error { return e.error }

// rowsFail is a result that cannot say how many rows it changed.
type rowsFail struct{}

func (rowsFail) LastInsertId() (int64, error) { return 0, errors.New("no id") }
func (rowsFail) RowsAffected() (int64, error) { return 0, errors.New("no count") }

// The ends of a unit are safe on no unit (a call nobody observes), and take the rows of a result as it can tell them.
func TestUnitEndsAreSafeOnNoUnitAndOnOddResults(t *testing.T) {
	t.Parallel()
	var none *unit
	none.end(nil)
	none.endTx(TxCommitted, nil)
	none.endCall(1, nil)
	none.endExec(nil, nil)

	failed := errors.New("failed")
	for _, tc := range []struct {
		name string
		res  sql.Result
		err  error
		want int64
	}{
		{"affected", driver.RowsAffected(3), nil, 3},
		{"no result", nil, nil, -1},
		{"failed", driver.RowsAffected(3), failed, -1},
		{"no count", rowsFail{}, nil, -1},
	} {
		u := newUnit(TraceCall, nil, nil)
		u.addStatement(TraceStatement{Name: "x", Rows: -1})
		u.endExec(tc.res, tc.err)
		if got := u.t.Statements[0]; got.Rows != tc.want || got.Err != tc.err || u.t.Err != tc.err || !u.ended {
			t.Errorf("%s: statement %+v, unit error %v, ended %v", tc.name, got, u.t.Err, u.ended)
		}
	}
}

// A call that reads one row ends with its row: the rows are 1, 0 for no row, and -1 where the row could not be read.
func TestObserveQueryRowEndsWithItsRow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	desc := &QueryDescriptor{
		StmtID: 1, Name: "Find", Package: "obs", StmtVerb: VerbSelect,
		StaticSQL: "SELECT id FROM items WHERE id = $1",
		Segments:  []string{"SELECT id ", "FROM items WHERE id = ", ""},
		Slots:     []Slot{{Kind: SlotColPreds}, {Kind: SlotScalar}},
	}
	scanFailure := errors.New("connection lost while reading")
	for _, tc := range []struct {
		name string
		cfg  *mockDriverConfig
		rows int64
		err  error
	}{
		{"a row", &mockDriverConfig{rowsData: [][]driver.Value{{int64(5)}}}, 1, nil},
		{"no row", &mockDriverConfig{}, 0, sql.ErrNoRows},
		{"a row that cannot be read", &mockDriverConfig{
			rowsData: [][]driver.Value{{int64(5)}}, failRowsNextAt: 1, failRowsNext: scanFailure}, -1, scanFailure},
		{"a query that failed", &mockDriverConfig{failQuery: scanFailure}, -1, scanFailure},
	} {
		e := newObsEnv(t, tc.cfg)
		sqlRow, call, err := e.cache.QueryRow(ctx, e.db, nil, true, MakeVariantKey(1, 0, 0, 0), 1, 0, 0, nil,
			DialectDollar, desc, &RenderInput{}, int64(5))
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		var id int64
		err = call.EndRow(ctx, nil, EnginePostgres, sqlRow, sqlRow.Scan(&id))
		tr := e.log.one(t)
		if !errors.Is(err, tc.err) || !errors.Is(tr.Err, tc.err) || (tr.Err == nil) != (tc.err == nil) ||
			len(tr.Statements) != 1 || tr.Statements[0].Rows != tc.rows || tr.Statements[0].Name != "obs.Find" {
			t.Fatalf("%s: err %v, trace:\n%s", tc.name, err, tr)
		}
	}
}

// A call of several chunks is one Trace of the call, whatever pool runs it: a statement per chunk, the transaction
// the chunks run in being the call's own (committed, or rolled back when a chunk fails), joined to the enclosing one
// when the caller has one.
func TestObserveChunkedCalls(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const m = MaxChunksPerRoundTrip
	pools := map[string]func() *mockDriverConfig{
		"sequential pool":              func() *mockDriverConfig { return &mockDriverConfig{} },
		"batch pool":                   cfgWire,
		"batch pool with transactions": cfgWireTx,
	}
	for name, newCfg := range pools {
		for _, n := range []int{1, 2, m, m + 1, 2*m + 1} {
			cfg := newCfg()
			e := newObsEnv(t, cfg)
			if _, err := runChunks(ctx, e.db, e.cache, nil, n); err != nil {
				t.Fatalf("%s, %d chunks: %v", name, n, err)
			}
			tr := e.log.one(t)
			wantTx := TxCommitted
			if n == 1 {
				wantTx = TxNone
			}
			wantWire := n > 1 && (cfg.enableWire || cfg.enableWireTx) // a single chunk is a statement of its own
			wantName := qualify(pgExecDesc.Package, pgExecDesc.Name)
			if tr.Kind != TraceCall || tr.Name != wantName || tr.Tx != wantTx || tr.Err != nil ||
				len(tr.Statements) != n || (n > 1 && tr.Wire != wantWire) {
				t.Fatalf("%s, %d chunks:\n%s", name, n, tail(tr.String(), 4))
			}
			for i, st := range tr.Statements {
				if st.Rows != 1 || st.Err != nil || st.Skipped {
					t.Fatalf("%s, %d chunks: chunk %d = %+v", name, n, i, st)
				}
			}

			// in the caller's transaction the call is a unit of it, and begins none
			e = newObsEnv(t, newCfg())
			err := e.inTx(ctx, func(tc *TxStmtCache) error {
				_, err := runChunks(ctx, e.db, e.cache, tc, n)
				return err
			})
			if err != nil {
				t.Fatalf("%s, %d chunks in a transaction: %v", name, n, err)
			}
			tr = e.log.one(t)
			if tr.Kind != TraceInTx || len(tr.Units) != 1 || tr.Units[0].Kind != TraceCall ||
				tr.Units[0].Tx != TxNone || len(tr.Units[0].Statements) != n {
				t.Fatalf("%s, %d chunks in a transaction:\n%s", name, n, tr)
			}
		}
	}

	// a chunk that fails: the call's transaction is rolled back
	boom := errors.New("exec failed")
	e := newObsEnv(t, &mockDriverConfig{failExec: boom})
	if _, err := runChunks(ctx, e.db, e.cache, nil, 3); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	if tr := e.log.one(t); tr.Kind != TraceCall || tr.Tx != TxRolledBack || !errors.Is(tr.Err, boom) {
		t.Fatalf("a failed chunked call:\n%s", tr)
	}

	// a COMMIT that fails without proof that nothing was committed: the outcome is unknown
	e = newObsEnv(t, &mockDriverConfig{failCommit: errors.New("connection reset")})
	if _, err := runChunks(ctx, e.db, e.cache, nil, 2); !errors.Is(err, ErrCommitOutcomeUnknown) {
		t.Fatalf("err = %v", err)
	}
	if tr := e.log.one(t); tr.Kind != TraceCall || tr.Tx != TxUnknown || !errors.Is(tr.Err, ErrCommitOutcomeUnknown) {
		t.Fatalf("a chunked call whose COMMIT outcome is unknown:\n%s", tr)
	}
}

// A call that panics inside the driver reports the panic as its error, and the panic goes on.
func TestObserveCallThatPanics(t *testing.T) {
	t.Parallel()
	cfg := &mockDriverConfig{stmtExecHook: func(string, []driver.NamedValue) { panic("driver bug") }}
	e := newObsEnv(t, cfg, withPromoteThreshold(1))
	func() {
		defer func() {
			if r := recover(); r != "driver bug" {
				t.Fatalf("recovered %v, want the driver's panic", r)
			}
		}()
		_ = e.bump(context.Background(), nil, int64(1), int64(1))
		t.Fatal("the call returned")
	}()
	tr := e.log.one(t)
	if tr.Kind != TraceCall || !errors.Is(tr.Err, errUnitPanicked) || tr.Tx != TxNone {
		t.Fatalf("a call that panicked:\n%s", tr)
	}
}

// A condition's arguments are part of the statement the Trace shows, at the placeholders of its column: on the MySQL
// flavor's wire path (which inlines them into its batch, so the operation's own Args lack them) as on the sequential
// path. H14.
func TestObserveWireStatementHasTheArgumentsOfItsConditions(t *testing.T) {
	t.Parallel()
	// The condition column sits before the operation's arguments (a plain SELECT), or between them.
	descs := []struct {
		desc *QueryDescriptor
		own  []any
		sql  string
		args func(cond ...any) []any
	}{
		{&QueryDescriptor{Name: "Get", StmtID: 2, StmtVerb: VerbSelect, Package: "obs",
			Segments: []string{"SELECT id ", "FROM t WHERE id = ", ""},
			Slots:    []Slot{{Kind: SlotColPreds}, {Kind: SlotScalar}}},
			[]any{int64(1)}, "SELECT id , CASE WHEN (%s) THEN 1 ELSE 0 END AS _sqlgen_wc1 FROM t WHERE id = ?",
			func(c ...any) []any { return append(slices.Clone(c), int64(1)) }},
		{&QueryDescriptor{Name: "Mid", StmtID: 2, StmtVerb: VerbSelect, Package: "obs",
			Segments: []string{"SELECT id + ", " ", "FROM t WHERE id = ", ""},
			Slots:    []Slot{{Kind: SlotScalar}, {Kind: SlotColPreds}, {Kind: SlotScalar}}},
			[]any{int64(7), int64(1)},
			"SELECT id + ? , CASE WHEN (%s) THEN 1 ELSE 0 END AS _sqlgen_wc1 FROM t WHERE id = ?",
			func(c ...any) []any { return append([]any{int64(7)}, append(slices.Clone(c), int64(1))...) }},
	}
	preds := []struct {
		pred string
		args []any
	}{
		{"n >= ?", []any{int64(3)}},
		{"n BETWEEN ? AND ?", []any{int64(3), int64(9)}},
		{"n IS NOT NULL", nil},
	}
	for _, d := range descs {
		for _, pr := range preds {
			for _, mode := range []string{"mysql wire", "prerendered wire", "sequential"} {
				cfg := &mockDriverConfig{enableWire: mode != "sequential", rowsCols: []string{"id", "_sqlgen_wc1"},
					rowsData: [][]driver.Value{{int64(1), int64(1)}}}
				if mode == "mysql wire" {
					cfg.flavor = WireFlavorMySQL
				}
				cfg.wireHandler = func(_ context.Context, ops []PipelineOp) error {
					fl := &MySQLFlavor{Returning: true, Forwarding: true}
					_, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl})
					return err
				}
				e := newObsEnv(t, cfg, WithObservedArgs())
				p := NewPipeline(context.Background(), e.db, e.cache, nil, true, EngineMySQL)
				key := MakeVariantKey(d.desc.StmtID, 0, 0, 0)
				f := QueueRow[int64](p, d.desc.StmtID, d.desc, RenderInput{}, key, nil, argsOf(d.own...), nil,
					func(s RowScanner, dst *int64) error { return s.Scan(dst) })
				ifThen(p, f.WhereCol(pr.pred, pr.args...), func(p *Pipeline) { e.queue(p, int64(3), int64(4)) })
				if err := p.Flush(); err != nil {
					t.Fatalf("%s %s: %v", d.desc.Name, mode, err)
				}
				tr := e.log.one(t)
				if tr.Wire != (mode != "sequential") {
					t.Fatalf("%s %s: wire %v:\n%s", d.desc.Name, mode, tr.Wire, tr)
				}
				st := tr.Statements[0]
				wantSQL := strings.Replace(d.sql, "%s", pr.pred, 1)
				if st.SQL != wantSQL || !slices.Equal(st.Args, d.args(pr.args...)) ||
					strings.Count(st.SQL, "?") != len(st.Args) {
					t.Fatalf("%s %s %q:\nsql  %s\nwant %s\nargs %v, want %v",
						d.desc.Name, mode, pr.pred, st.SQL, wantSQL, st.Args, d.args(pr.args...))
				}
			}
		}
	}
}

// A forwarded value (Arg) is shown in the Trace as the value the producer produced, as the sequential path shows it,
// never as the runtime's marker of it: the MySQL flavor sends the consumer the producer's session variable, so its
// Args hold the marker until the Trace swaps it. A producer that gave no value shows nil. The PostgreSQL flavor reads
// the value from a setting, and its statement has no argument for it. H15.
func TestObserveWireStatementShowsItsForwardedArguments(t *testing.T) {
	t.Parallel()
	const produced = int64(42)
	type shape struct {
		name     string
		producer string
		flavor   WireFlavor
		engine   Engine
		// want is the consumer's Args when the producer produced a value, and when it did not.
		want, wantNone []any
	}
	own := []any{"sku", int64(2)}
	with, without := append([]any{produced}, own...), append([]any{nil}, own...)
	shapes := []shape{
		{"mysql row", "row", WireFlavorMySQL, EngineMySQL, with, without},
		{"mysql lastid", "lastid", WireFlavorMySQL, EngineMySQL, with, without},
		{"postgres row", "row", WireFlavorPostgres, EnginePostgres, own, own},
	}
	for _, sh := range shapes {
		for _, unresolved := range []bool{false, true} {
			cfg := &mockDriverConfig{enableWire: true, flavor: sh.flavor, describe: &fakeDescriber{}}
			cfg.wireHandler = func(ctx context.Context, ops []PipelineOp) error {
				if sh.flavor == WireFlavorMySQL {
					fl := &MySQLFlavor{Returning: true, Forwarding: true}
					if _, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl}); err != nil {
						return err
					}
				}
				for i := range ops {
					op := &ops[i]
					op.RowCount = 1
					if unresolved {
						continue
					}
					op.lastID, op.lastIDKnown = produced, true
					if op.HasResultCols && op.ScanWireRows != nil {
						data := [][]driver.Value{{produced}}
						rows, err := rowsFromDriverRows(ctx, &mockRows{cfg: cfg, cols: []string{"id"}, data: data})
						if err != nil {
							return err
						}
						_, err = op.ScanWireRows(rows)
						_ = rows.Close()
						if err != nil {
							return err
						}
					}
				}
				return nil
			}
			e := newObsEnv(t, cfg, WithObservedArgs())
			p := NewPipeline(context.Background(), e.db, e.cache, nil, true, sh.engine)
			var forwarded Arg[int64]
			if sh.producer == "row" {
				key := MakeVariantKey(fwdInsertOrder.StmtID, 0, 0, 0)
				scan := func(s RowScanner, dst *int64) error { return s.Scan(dst) }
				d := fwdInsertOrder
				f := QueueRow[int64](p, d.StmtID, d, RenderInput{}, key, nil, argsOf("alice"), nil, scan)
				forwarded = f.Arg()
			} else {
				forwarded = fwdPlain(p, fwdInsertPlain, "alice").LastInsertIDArg()
			}
			fwdExec(p, fwdInsertLine, bound(p, forwarded), "sku", int64(2))
			name := sh.name + " unresolved=" + strconv.FormatBool(unresolved)
			if err := p.Flush(); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			tr := e.log.one(t)
			if !tr.Wire || len(tr.Statements) != 2 {
				t.Fatalf("%s: the trace:\n%s", name, tr)
			}
			st, want := tr.Statements[1], sh.want
			if unresolved {
				want = sh.wantNone
			}
			if !slices.Equal(st.Args, want) {
				t.Fatalf("%s: %q, arguments %#v, want %#v", name, st.SQL, st.Args, want)
			}
			if sh.flavor == WireFlavorMySQL && strings.Count(st.SQL, "?") != len(st.Args) {
				t.Fatalf("%s: %q has %d placeholders for %#v", name, st.SQL, strings.Count(st.SQL, "?"), st.Args)
			}
		}
	}
}
