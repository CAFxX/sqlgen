package genrt

// The batches of a pipeline on a driver that prepares in-band: an operation whose text the runtime renders is
// hinted like a plain one, and a batch that failed because a statement the driver had prepared went stale gets
// the statement a new text and is sent once more when it ran in a transaction of its own, never otherwise.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"
)

// Operations with forwarded values, a condition and gates are rendered for the batch: the same text on every call,
// a statement of its own, prepared from its second use with no plain use of the statement it starts from. A
// rendered use neither counts for the plain statement nor caches the rendering under its key (the sequential path
// would run it).
func TestInbandRenderedOperationsAreHinted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, inband := range []bool{false, true} {
		c := NewStmtCache(WithMaxPreparedStmts(16))
		t.Cleanup(func() { _ = c.Close() })
		c.inbandFor(newMockDB(t, &mockDriverConfig{inband: inband}))
		var hints [][]int
		var first []string
		for call := range 3 {
			p := NewPipeline(ctx, nil, c, nil, true, EnginePostgres)
			order := fwdRow(p, fwdInsertOrder, "alice")
			id := order.Arg()
			fwdExec(p, fwdInsertLine, bound(p, id), "sku", int64(2+call)) // the values change, the texts do not
			p.If(order.Found(), func(p *Pipeline) { fwdExec(p, fwdUpdate, bound(p, id), "b", bound(p, id)) })
			ops := fwdOps(p)
			if err := renderPipelineBatch(ctx, &fakeDescriber{}, DialectDollar, c, nil, ops); err != nil {
				t.Fatal(err)
			}
			var h []int
			for i := range ops {
				base := BuildComposedSQL(ops[i].Desc, &RenderInput{}, DialectDollar)
				if ops[i].SQL == base || ops[i].counted || ops[i].renderedSQL != "" {
					t.Fatalf("operation %d was not rendered for the batch, or counted: %s", i, ops[i].SQL)
				}
				if call == 0 {
					first = append(first, ops[i].SQL)
				} else if ops[i].SQL != first[i] {
					t.Fatalf("operation %d: call %d rendered %q, the first %q", i, call, ops[i].SQL, first[i])
				}
				text, prepare, _ := c.peek(true, ops[i].key, DialectDollar, ops[i].Desc, &RenderInput{})
				if text != base || prepare != 0 {
					t.Fatalf("operation %d: the plain statement %q is hinted %d with %q", i, base, prepare, text)
				}
				// The text rendered for the batch follows the operation's check in the batch's text: a hot one is
				// the cache's copy instead, which a connection may keep without keeping the batch's.
				if check := ops[i].CheckSQL; check != "" {
					end := unsafe.Add(unsafe.Pointer(unsafe.StringData(check)), len(check))
					follows := unsafe.Pointer(unsafe.StringData(ops[i].SQL)) == end
					if follows != (ops[i].Prepare == 0) {
						t.Fatalf("operation %d, hinted %d: its text is a slice of the batch's: %v", i, ops[i].Prepare,
							follows)
					}
				}
				h = append(h, ops[i].Prepare)
			}
			hints = append(hints, h)
		}
		want := [][]int{{0, 0, 0}, {16, 16, 16}, {16, 16, 16}}
		if !inband {
			want = [][]int{{0, 0, 0}, {0, 0, 0}, {0, 0, 0}}
		}
		if fmt.Sprint(hints) != fmt.Sprint(want) {
			t.Errorf("in-band %v: hints %v, want %v", inband, hints, want)
		}
	}
}

// hotnessWorkload is a random workload of uses on a cache that prepares in-band: texts rendered for a batch, of a
// few shapes (the same text on every call) or that change with every value (a literal of their own), and plain
// uses of a few statements. use reports whether the use was hinted and the text it sends.
type hotnessWorkload struct {
	c      *StmtCache
	shapes int
	plains uint32
}

func newHotnessWorkload(t *testing.T, shapes int, plains uint32, opts ...CacheOption) *hotnessWorkload {
	c := NewStmtCache(opts...)
	t.Cleanup(func() { _ = c.Close() })
	c.inbandFor(newMockDB(t, &mockDriverConfig{inband: true}))
	return &hotnessWorkload{c: c, shapes: shapes, plains: plains}
}

// next draws a use: a rendered text (id 0) or a plain statement (id > 0).
func (w *hotnessWorkload) next(rng *rand.Rand, unique func() int) (text string, id uint32) {
	const head = "WITH _sqlgen_op AS (UPDATE t SET v = $1 WHERE k = $2 RETURNING 1), " +
		"_sqlgen_chk AS (SELECT CASE WHEN COUNT(*) = "
	switch rng.IntN(3) {
	case 0:
		return fmt.Sprintf("%s1 THEN 1 END AS _ok FROM _sqlgen_op) SELECT %d", head, rng.IntN(w.shapes)), 0
	case 1:
		return fmt.Sprintf("%s%d THEN 1 END AS _ok FROM _sqlgen_op) SELECT 0", head, unique()), 0
	}
	return "", 1 + rng.Uint32N(w.plains)
}

// plainDesc is the descriptor of plain statement id, of a text of its own.
func plainDesc(id uint32) *QueryDescriptor { return staticExecDesc(id, fmt.Sprintf("t%d", id)) }

func (w *hotnessWorkload) use(text string, id uint32) (hinted bool, sent string) {
	if id == 0 {
		op := PipelineOp{SQL: text}
		w.c.hintRendered(&op)
		return op.Prepare > 0, op.SQL
	}
	op := PipelineOp{Desc: plainDesc(id), key: MakeVariantKey(id, 0, 0, 0), stmtID: id}
	sent, prepare, _ := w.c.touch(&op, DialectDollar)
	return prepare > 0, sent
}

// The hotness of rendered texts against a model, on random workloads of rendered and plain uses. Where the bounds
// leave room for everything, a use is hinted exactly when its text (or plain statement) was used before. Under any
// bounds: no use is hinted the first time, so a text that changes with the values is never prepared; a rendered
// use never makes a plain statement hot; the text sent is the one rendered; the cache holds no more than its bounds.
func TestInbandRenderedHotnessModel(t *testing.T) {
	t.Parallel()
	const maxPrep, maxTexts = 4, 32
	for seed := range uint64(64) {
		roomy := seed%2 == 0
		// Roomy: 16 hot statements and 256 texts a shard, more than a workload uses.
		opts := []CacheOption{WithMaxPreparedStmts(256)}
		if !roomy {
			opts = []CacheOption{WithMaxPreparedStmts(maxPrep), WithMaxSQLVariants(maxTexts)}
		}
		rng := rand.New(rand.NewPCG(seed, 41))
		w := newHotnessWorkload(t, 1+rng.IntN(8), 1+rng.Uint32N(8), opts...)
		n := 0
		uses := map[string]int{} // rendered texts, and plain statements by their text
		for i := range 300 {
			text, id := w.next(rng, func() int { n++; return 1000 + n })
			hinted, sent := w.use(text, id)
			if id > 0 {
				text = BuildComposedSQL(plainDesc(id), &RenderInput{}, DialectDollar)
			}
			if sent != text {
				t.Fatalf("seed %d, use %d: sent %q for %q", seed, i, sent, text)
			}
			if hinted && uses[text] == 0 || roomy && hinted != (uses[text] > 0) {
				t.Fatalf("seed %d, use %d: hinted %v after %d uses of %q", seed, i, hinted, uses[text], text)
			}
			uses[text]++
			if s := w.c.Stats(); !roomy && (s.ActivePrepared > maxPrep || s.ActivePartial > maxTexts) {
				t.Fatalf("seed %d, use %d: %d hot, %d texts", seed, i, s.ActivePrepared, s.ActivePartial)
			}
		}
	}
}

// Concurrent uses keep the bounds and never hint a text more often than it was used before: a text used once, as a
// text that changes with the values is, is never prepared.
func TestInbandRenderedHotnessConcurrent(t *testing.T) {
	t.Parallel()
	const maxPrep, maxTexts, workers, perWorker = 4, 32, 8, 200
	w := newHotnessWorkload(t, 6, 4, WithMaxPreparedStmts(maxPrep), WithMaxSQLVariants(maxTexts))
	var unique atomic.Int64
	type tally struct{ uses, hinted int }
	results := make([]map[string]tally, workers)
	var wg sync.WaitGroup
	for g := range workers {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(g), 43))
			seen := map[string]tally{}
			for range perWorker {
				text, id := w.next(rng, func() int { return int(unique.Add(1)) })
				hinted, sent := w.use(text, id)
				if id == 0 && sent != text {
					t.Errorf("sent %q for %q", sent, text)
				}
				tl := seen[sent]
				tl.uses++
				if hinted {
					tl.hinted++
				}
				seen[sent] = tl
			}
			results[g] = seen
		})
	}
	wg.Wait()
	all := map[string]tally{}
	for _, seen := range results {
		for text, tl := range seen {
			a := all[text]
			a.uses, a.hinted = a.uses+tl.uses, a.hinted+tl.hinted
			all[text] = a
		}
	}
	for text, tl := range all {
		if tl.hinted > tl.uses-1 {
			t.Errorf("%q: hinted %d times in %d uses", text, tl.hinted, tl.uses)
		}
	}
	if s := w.c.Stats(); s.ActivePrepared > maxPrep || s.ActivePartial > maxTexts {
		t.Fatalf("%d hot, %d texts", s.ActivePrepared, s.ActivePartial)
	}
}

// A text rendered for the batch that goes stale again under its replacement gets another replacement of the
// rendering itself, which the next batch sends.
func TestInbandRenderedTextGoesStaleTwice(t *testing.T) {
	t.Parallel()
	w := newHotnessWorkload(t, 1, 1, WithMaxPreparedStmts(16))
	const rendered = "WITH _sqlgen_op AS (SELECT 1) SELECT 2"
	var sent []string
	for range 2 {
		w.use(rendered, 0)
		w.use(rendered, 0)
		op := PipelineOp{SQL: rendered, Decorators: OpDecorators{AssertRows: 1}}
		w.c.hintRendered(&op)
		op.Err = stmtGone.err()
		if op.Prepare == 0 || !w.c.replaceStaleWire([]PipelineOp{op}, DialectDollar, op.Err) {
			t.Fatalf("%q, hinted %d: not replaced", op.SQL, op.Prepare)
		}
		_, text := w.use(rendered, 0)
		sent = append(sent, text)
	}
	for _, text := range sent {
		if !strings.HasPrefix(text, rendered+replanMarker) || strings.Count(text, replanMarker) != 1 {
			t.Fatalf("sent %q", sent)
		}
	}
	if sent[0] == sent[1] {
		t.Fatalf("the second replacement is the first: %q", sent[0])
	}
}

type staleState string

const (
	stmtGone    staleState = "26000"
	planChanged staleState = "0A000"
)

func (s staleState) err() error {
	msg := "prepared statement \"sqlgen_x\" does not exist"
	if s == planChanged {
		msg = stalePlanMsg
	}
	return staleErr{state: string(s), msg: msg, Routine: pgRoutine(string(s))}
}

// queueStaleProbe queues the statement of the stale tests: as it is, or with an assertion, which renders a text of
// its own for the batch.
func queueStaleProbe(p *Pipeline, rendered bool) {
	key, desc := MakeVariantKey(1, 0, 0, 0), staticExecDesc(1, "t")
	f := p.QueueExec(desc.StmtID, desc, RenderInput{}, key, nil, nil, nil)
	if rendered {
		f.AssertRows(1)
	}
}

// sentText is what a stale test's driver records: the hint, and whether the text is a replacement.
func sentText(op *PipelineOp) string {
	if strings.Contains(op.SQL, replanMarker) {
		return fmt.Sprintf("[%d replaced]", op.Prepare)
	}
	return fmt.Sprintf("[%d original]", op.Prepare)
}

// A statement that went stale gets a new text, which the batch sent once more uses, unprepared: that is the same use,
// not counted again. A text rendered for the batch gets a replacement of its own; the plain statement keeps its text.
func TestInbandStaleBatchIsSentOnceMore(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	key, desc := MakeVariantKey(1, 0, 0, 0), staticExecDesc(1, "t")
	text := BuildComposedSQL(desc, &RenderInput{}, DialectDollar)
	for _, tc := range []struct {
		name     string
		rendered bool
		fail     func(op *PipelineOp) error // the failure of the first batch that sends the statement prepared
		// what the driver is sent by the second call (prepared: the statement's hint; text: whether the original)
		want    string
		wantErr func(error) bool
	}{
		{"unknown statement", false, func(op *PipelineOp) error { op.Err = stmtGone.err(); return op.Err },
			"[16 original] [0 replaced]", nil},
		{"stale plan", false, func(op *PipelineOp) error { op.Err = planChanged.err(); return op.Err },
			"[16 original] [0 replaced]", nil},
		{"unknown statement, rendered", true, func(op *PipelineOp) error { op.Err = stmtGone.err(); return op.Err },
			"[16 original] [0 replaced]", nil},
		{"stale plan, rendered", true, func(op *PipelineOp) error { op.Err = planChanged.err(); return op.Err },
			"[16 original] [0 replaced]", nil},
		{"stale, but at the COMMIT", false, func(op *PipelineOp) error {
			op.Err = planChanged.err()
			return &CommitError{Err: op.Err}
		},
			"[16 original]", func(err error) bool { return errors.Is(err, planChanged.err()) }},
		{"stale, but the outcome was committed", false, func(op *PipelineOp) error {
			op.Err = planChanged.err()
			return fmt.Errorf("%w: %w", ErrCommittedResultUnreadable, op.Err)
		}, "[16 original]", func(err error) bool { return errors.Is(err, ErrCommittedResultUnreadable) }},
		{"another error", false, func(op *PipelineOp) error { op.Err = errors.New("boom"); return op.Err },
			"[16 original]", func(err error) bool { return err != nil && err.Error() == "boom" }},
		{"stale, of a statement sent unprepared", false, func(op *PipelineOp) error {
			op.Prepare = 0
			op.Err = planChanged.err()
			return op.Err
		}, "[16 original]", func(err error) bool { return errors.Is(err, planChanged.err()) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := &mockDriverConfig{enableWire: true, enableWireTx: true, inband: true}
			var sent []string
			failed := false
			cfg.wireTxHandler = func(_ context.Context, _ *sql.TxOptions, ops []PipelineOp) error {
				op := &ops[0]
				sent = append(sent, sentText(op))
				if op.Prepare > 0 && !failed {
					failed = true
					return tc.fail(op)
				}
				op.RowCount = 1
				return nil
			}
			db := newMockDB(t, cfg)
			c := NewStmtCache(WithMaxPreparedStmts(16))
			t.Cleanup(func() { _ = c.Close() })
			var errs []error
			for range 2 {
				sent = sent[:0]
				queue := func(p *Pipeline) error {
					queueStaleProbe(p, tc.rendered)
					return nil
				}
				errs = append(errs, RunPipelineTx(ctx, db, c, nil, true, EnginePostgres, nil, nil, queue))
			}
			if errs[0] != nil || strings.Join(sent, " ") != tc.want {
				t.Fatalf("first call %v; the second sent %v, want %s", errs[0], sent, tc.want)
			}
			if plain, _, _ := c.peek(true, key, DialectDollar, desc, &RenderInput{}); tc.rendered && plain != text {
				t.Fatalf("the plain statement's text is %q", plain)
			}
			if ok := tc.wantErr == nil && errs[1] == nil || tc.wantErr != nil && tc.wantErr(errs[1]); !ok {
				t.Fatalf("the second call: %v", errs[1])
			}
		})
	}
}

// In a transaction the caller began, the error is the caller's; the next batch sends the new text, of the plain
// statement or of the text rendered for the batch.
func TestInbandStaleInTheCallersTransaction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, rendered := range []bool{false, true} {
		cfg := &mockDriverConfig{enableWire: true, inband: true}
		var sent []string
		failed := false
		cfg.wireHandler = func(_ context.Context, ops []PipelineOp) error {
			op := &ops[0]
			sent = append(sent, sentText(op))
			if op.Prepare > 0 && !failed {
				failed = true
				op.Err = stmtGone.err()
				return op.Err
			}
			op.RowCount = 1
			return nil
		}
		db := newMockDB(t, cfg)
		c := NewStmtCache(WithMaxPreparedStmts(16))
		t.Cleanup(func() { _ = c.Close() })
		var errs []error
		for range 3 {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			p := NewPipeline(ctx, db, c, NewTxStmtCache(tx), true, EnginePostgres)
			queueStaleProbe(p, rendered)
			errs = append(errs, p.Flush())
			_ = tx.Rollback()
		}
		want := []string{"[0 original]", "[16 original]", "[16 replaced]"}
		if !slices.Equal(sent, want) || errs[0] != nil || errs[2] != nil || !errors.Is(errs[1], stmtGone.err()) {
			t.Fatalf("rendered %v: sent %v, want %v; errors %v", rendered, sent, want, errs)
		}
	}
}
