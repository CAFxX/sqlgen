package genrt

// The batches of a pipeline on a driver that prepares in-band: an operation whose text the runtime renders is
// hinted like a plain one, and a batch that failed because a statement the driver had prepared went stale gets
// the statement a new text and is sent once more when it ran in a transaction of its own, never otherwise.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// Operations with forwarded values, a condition and gates are rendered for the batch, and prepared once the
// statements they start from are hot from their plain uses. A rendered use only reads the cache: it neither
// counts nor caches the rendering's text for the plain statement (the sequential path would run it).
func TestInbandRenderedOperationsAreHinted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, inband := range []bool{false, true} {
		c := NewStmtCache(WithMaxPreparedStmts(16))
		t.Cleanup(func() { _ = c.Close() })
		c.inbandFor(newMockDB(t, &mockDriverConfig{inband: inband}))
		var hints [][]int
		for range 3 {
			p := NewPipeline(ctx, nil, c, nil, true, EnginePostgres)
			order := fwdRow(p, fwdInsertOrder, "alice")
			id := order.Arg()
			fwdExec(p, fwdInsertLine, bound(p, id), "sku", int64(2))
			p.If(order.Found(), func(p *Pipeline) { fwdExec(p, fwdUpdate, bound(p, id), "b", bound(p, id)) })
			ops := fwdOps(p)
			for i := range ops { // a plain use of each statement
				plain := ops[i]
				plain.Input = RenderInput{}
				if _, _, ok := c.touch(&plain, DialectDollar); !ok && inband {
					t.Fatalf("operation %d: no plain text", i)
				}
			}
			if err := renderPipelineBatch(ctx, &fakeDescriber{}, DialectDollar, c, nil, ops); err != nil {
				t.Fatal(err)
			}
			var h []int
			for i := range ops {
				base := BuildComposedSQL(ops[i].Desc, &RenderInput{}, DialectDollar)
				if ops[i].SQL == base || ops[i].counted {
					t.Fatalf("operation %d was not rendered for the batch, or counted: %s", i, ops[i].SQL)
				}
				if text, _, _ := c.peek(true, ops[i].key, DialectDollar, ops[i].Desc, &RenderInput{}); text != base {
					t.Fatalf("operation %d: the cache holds %q for the plain statement %q", i, text, base)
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

func TestInbandStaleBatchIsSentOnceMore(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	key, desc := MakeVariantKey(1, 0, 0, 0), staticExecDesc(1, "t")
	text := BuildComposedSQL(desc, &RenderInput{}, DialectDollar)
	for _, tc := range []struct {
		name string
		fail func(op *PipelineOp) error // the failure of the first batch that sends the statement prepared
		// what the driver is sent by the second call (prepared: the statement's hint; text: whether the original)
		want    string
		wantErr func(error) bool
	}{
		{"unknown statement", func(op *PipelineOp) error { op.Err = stmtGone.err(); return op.Err },
			"[16 original] [0 replaced]", nil},
		{"stale plan", func(op *PipelineOp) error { op.Err = planChanged.err(); return op.Err },
			"[16 original] [0 replaced]", nil},
		{"stale, but at the COMMIT", func(op *PipelineOp) error {
			op.Err = planChanged.err()
			return &CommitError{Err: op.Err}
		},
			"[16 original]", func(err error) bool { return errors.Is(err, planChanged.err()) }},
		{"stale, but the outcome was committed", func(op *PipelineOp) error {
			op.Err = planChanged.err()
			return fmt.Errorf("%w: %w", ErrCommittedResultUnreadable, op.Err)
		}, "[16 original]", func(err error) bool { return errors.Is(err, ErrCommittedResultUnreadable) }},
		{"another error", func(op *PipelineOp) error { op.Err = errors.New("boom"); return op.Err },
			"[16 original]", func(err error) bool { return err != nil && err.Error() == "boom" }},
		{"stale, of a statement sent unprepared", func(op *PipelineOp) error {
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
				which := "original"
				if op.SQL != text {
					which = "replaced"
				}
				sent = append(sent, fmt.Sprintf("[%d %s]", op.Prepare, which))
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
					QueueExec(p, desc, key, nil)
					return nil
				}
				errs = append(errs, RunPipelineTx(ctx, db, c, nil, true, EnginePostgres, nil, nil, queue))
			}
			if errs[0] != nil || strings.Join(sent, " ") != tc.want {
				t.Fatalf("first call %v; the second sent %v, want %s", errs[0], sent, tc.want)
			}
			if ok := tc.wantErr == nil && errs[1] == nil || tc.wantErr != nil && tc.wantErr(errs[1]); !ok {
				t.Fatalf("the second call: %v", errs[1])
			}
		})
	}
}

// In a transaction the caller began, the error is the caller's; the next batch sends the new text.
func TestInbandStaleInTheCallersTransaction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	key, desc := MakeVariantKey(1, 0, 0, 0), staticExecDesc(1, "t")
	text := BuildComposedSQL(desc, &RenderInput{}, DialectDollar)
	cfg := &mockDriverConfig{enableWire: true, inband: true}
	var sent []string
	failed := false
	cfg.wireHandler = func(_ context.Context, ops []PipelineOp) error {
		op := &ops[0]
		sent = append(sent, fmt.Sprintf("%d %v", op.Prepare, op.SQL == text))
		if op.Prepare > 0 && !failed {
			failed = true
			op.Err = stmtGone.err()
			return op.Err
		}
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
		QueueExec(p, desc, key, nil)
		errs = append(errs, p.Flush())
		_ = tx.Rollback()
	}
	want := []string{"0 true", "16 true", "16 false"}
	if !slices.Equal(sent, want) || errs[0] != nil || errs[2] != nil || !errors.Is(errs[1], stmtGone.err()) {
		t.Fatalf("sent %v, want %v; errors %v", sent, want, errs)
	}
}
