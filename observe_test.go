package sqlgen_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/a"
)

// The observer (WithObserver) through the facade, on the generated package a over SQLite: what each kind of unit
// reports, and that observing never changes what runs. The paths SQLite cannot reach (the single round trip, a
// COMMIT of unknown outcome, the bound on a Trace, the turn counter) are tested in genrt/observe_test.go.

// obsRec collects the Traces an observer is handed.
type obsRec struct {
	mu  sync.Mutex
	got []*sqlgen.Trace
}

func (r *obsRec) add(t *sqlgen.Trace) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, t)
}

func (r *obsRec) take() []*sqlgen.Trace {
	r.mu.Lock()
	defer r.mu.Unlock()
	got := r.got
	r.got = nil
	return got
}

func (r *obsRec) one(t testing.TB) *sqlgen.Trace {
	t.Helper()
	got := r.take()
	if len(got) != 1 {
		t.Fatalf("%d traces, want 1:\n%s", len(got), obsText(got))
	}
	return got[0]
}

func obsText(ts []*sqlgen.Trace) string {
	var b strings.Builder
	for _, tr := range ts {
		b.WriteString(tr.String())
	}
	return b.String()
}

// observed is a generated Queries over a fresh items table, observed into rec.
func observed(t testing.TB, opts ...sqlgen.CacheOption) (*a.Queries, *sql.DB, *obsRec) {
	t.Helper()
	db, rec := openItems(t), new(obsRec)
	q := a.New(db, append([]sqlgen.CacheOption{sqlgen.WithObserver(rec.add)}, opts...)...)
	t.Cleanup(func() { _ = q.Close() })
	return q, db, rec
}

// retryable is a transient failure of the database: WithTxRetry runs the transaction again.
type retryable struct{}

func (retryable) Error() string    { return "serialization failure" }
func (retryable) SQLState() string { return "40001" }

var fastRetry = sqlgen.WithTxRetry(
	sqlgen.TxRetryPolicy{MaxRetries: 3, BaseDelay: time.Microsecond, MaxDelay: time.Microsecond})

// itemRow is a row of the items table, as the tests model it.
type itemRow struct {
	grp  int64
	name string
}

func snapshot(t testing.TB, db *sql.DB) map[int64]itemRow {
	t.Helper()
	rows, err := db.Query("SELECT id, grp, name FROM items")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := map[int64]itemRow{}
	for rows.Next() {
		var id int64
		var r itemRow
		if err := rows.Scan(&id, &r.grp, &r.name); err != nil {
			t.Fatal(err)
		}
		got[id] = r
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestObserveCalls(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		run  func(q *a.Queries) error
		sql  string
		rows int64
		err  error
		args []any
	}{
		{"GetItem", func(q *a.Queries) error { _, err := q.GetItem(ctx, 1); return err },
			"SELECT id, name FROM items WHERE id = ?", 1, nil, []any{int64(1)}},
		{"GetItem of no row", func(q *a.Queries) error { _, err := q.GetItem(ctx, 99); return err },
			"SELECT id, name FROM items WHERE id = ?", 0, sql.ErrNoRows, []any{int64(99)}},
		{"ListItems", func(q *a.Queries) error { _, err := q.ListItems(ctx, a.PickQuery(1)); return err },
			"SELECT id, name FROM items WHERE id IN (SELECT id FROM items WHERE grp = ?) ORDER BY id", 2, nil,
			[]any{int64(1)}},
		{"Touch", func(q *a.Queries) error { _, err := q.Touch(ctx, "n", 2); return err },
			"UPDATE items SET name = ? WHERE id = ?", 1, nil, []any{"n", int64(2)}},
		{"Touch of no row", func(q *a.Queries) error { _, err := q.Touch(ctx, "n", 99); return err },
			"UPDATE items SET name = ? WHERE id = ?", 0, nil, []any{"n", int64(99)}},
		{"AddItem", func(q *a.Queries) error { _, err := q.AddItem(ctx, 3, "new"); return err },
			"INSERT INTO items (grp, name) VALUES (?, ?)", 1, nil, []any{int64(3), "new"}},
	} {
		for _, withArgs := range []bool{false, true} {
			var opts []sqlgen.CacheOption
			if withArgs {
				opts = append(opts, sqlgen.WithObservedArgs())
			}
			q, _, rec := observed(t, opts...)
			before := time.Now()
			err := tc.run(q)
			after := time.Now()
			if !errors.Is(err, tc.err) {
				t.Fatalf("%s: err = %v, want %v", tc.name, err, tc.err)
			}
			tr := rec.one(t)
			if want := "a." + strings.Fields(tc.name)[0]; tr.Kind != sqlgen.TraceCall || tr.Name != want ||
				!errors.Is(tr.Err, tc.err) || (tr.Err == nil) != (tc.err == nil) {
				t.Fatalf("%s: kind %v name %q (want %q) err %v", tc.name, tr.Kind, tr.Name, want, tr.Err)
			}
			if tr.Wire || tr.Tx != sqlgen.TxNone || tr.Attempt != 0 || tr.Turns != -1 || len(tr.Units) != 0 ||
				tr.Omitted != 0 {
				t.Fatalf("%s: a call on SQLite: %+v", tc.name, *tr)
			}
			if tr.Start.Before(before) || tr.Start.After(after) || tr.Duration <= 0 || tr.Duration > after.Sub(before) {
				t.Fatalf("%s: start %v, duration %v, outside [%v, %v]", tc.name, tr.Start, tr.Duration, before, after)
			}
			if len(tr.Statements) != 1 {
				t.Fatalf("%s: %d statements", tc.name, len(tr.Statements))
			}
			st := tr.Statements[0]
			if st.Name != tr.Name || st.SQL != tc.sql || st.Rows != tc.rows || !errors.Is(st.Err, tc.err) ||
				st.Skipped {
				t.Fatalf("%s: statement %+v", tc.name, st)
			}
			if withArgs != (st.Args != nil) || (withArgs && !slices.Equal(st.Args, tc.args)) {
				t.Fatalf("%s: args = %#v with WithObservedArgs = %v, want %#v", tc.name, st.Args, withArgs, tc.args)
			}
		}
	}
}

// A call whose collection does not fit one statement runs it in chunks, in a transaction of its own: still one
// call, one Trace, whose statements are the chunks and whose Tx is that transaction's.
func TestObserveChunkedCall(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	q, db, rec := observed(t, sqlgen.WithMaxBatchParams(4))
	ids := []int64{1, 2, 3, 4, 5, 6, 7, 8}
	if _, err := q.DropItems(ctx, a.DropItemsParams{G: 1, IDs: ids}); err != nil {
		t.Fatal(err)
	}
	tr := rec.one(t)
	if tr.Kind != sqlgen.TraceCall || tr.Name != "a.DropItems" || tr.Tx != sqlgen.TxCommitted || tr.Err != nil ||
		len(tr.Units) != 0 {
		t.Fatalf("a chunked call:\n%s", tr)
	}
	var deleted int64
	for _, st := range tr.Statements {
		deleted += st.Rows
		if st.Name != "a.DropItems" || st.Rows < 0 || st.Skipped || st.Err != nil {
			t.Fatalf("a chunk: %+v", st)
		}
	}
	if len(tr.Statements) < 3 || deleted != 2 || len(snapshot(t, db)) != 1 { // ids 1 and 3 are of group 1
		t.Fatalf("%d chunks deleted %d rows, %d rows left:\n%s", len(tr.Statements), deleted, len(snapshot(t, db)), tr)
	}
	// the same call inside a transaction joins that transaction's Trace and begins none
	q2, _, rec2 := observed(t, sqlgen.WithMaxBatchParams(4))
	err := q2.InTx(ctx, nil, func(tq *a.Queries) error {
		_, err := tq.DropItems(ctx, a.DropItemsParams{G: 1, IDs: ids})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	tr = rec2.one(t)
	if tr.Kind != sqlgen.TraceInTx || len(tr.Units) != 1 || tr.Units[0].Tx != sqlgen.TxNone ||
		len(tr.Units[0].Statements) < 3 {
		t.Fatalf("a chunked call in a transaction:\n%s", tr)
	}
}

// A statement is Prepared once the statement cache promoted it, and never when the Queries does not prepare.
func TestObserveCallPrepared(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	q, _, rec := observed(t)
	var flags []bool
	for range 12 {
		if _, err := q.GetItem(ctx, 1); err != nil {
			t.Fatal(err)
		}
		flags = append(flags, rec.one(t).Statements[0].Prepared)
	}
	if flags[0] || !flags[len(flags)-1] || !slices.IsSortedFunc(flags, func(x, y bool) int { return b2i(x) - b2i(y) }) {
		t.Fatalf("Prepared over 12 calls = %v: want false first, true last, never back", flags)
	}
	if q.CacheStats().Promotions == 0 {
		t.Fatal("the statement ran prepared without a promotion")
	}
	for range 12 {
		if _, err := q.WithPrepared(false).GetItem(ctx, 1); err != nil {
			t.Fatal(err)
		}
		if rec.one(t).Statements[0].Prepared {
			t.Fatal("a statement of a Queries that does not prepare ran prepared")
		}
	}
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

// The arguments of every Trace stay what the call passed, although the runtime pools and reuses its buffers: 60
// calls, each with its own arguments, are checked after all of them ran.
func TestObservedArgsSurviveBufferReuse(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	q, _, rec := observed(t, sqlgen.WithObservedArgs())
	var want [][]any
	var got []*sqlgen.Trace
	for i := range 60 {
		name, id := fmt.Sprintf("name-%d", i), int64(1+i%3)
		if _, err := q.Touch(ctx, name, id); err != nil {
			t.Fatal(err)
		}
		want = append(want, []any{name, id})
		got = append(got, rec.one(t))
	}
	for i, tr := range got {
		if !slices.Equal(tr.Statements[0].Args, want[i]) {
			t.Fatalf("call %d: args %#v, want %#v", i, tr.Statements[0].Args, want[i])
		}
	}
	// pipelines too: the pooled buffer of the queued operation is the runtime's, reused by the next pipeline
	got = got[:0]
	for i := range 20 {
		p := q.Pipeline(ctx)
		p.Touch(fmt.Sprint("p", i), 1)
		p.Touch(fmt.Sprint("q", i), 2)
		if err := p.Flush(); err != nil {
			t.Fatal(err)
		}
		got = append(got, rec.one(t))
	}
	for i, tr := range got {
		if len(tr.Statements) != 2 || !slices.Equal(tr.Statements[0].Args, []any{fmt.Sprint("p", i), int64(1)}) ||
			!slices.Equal(tr.Statements[1].Args, []any{fmt.Sprint("q", i), int64(2)}) {
			t.Fatalf("pipeline %d:\n%s%+v", i, tr, tr.Statements)
		}
	}
}

func TestObservePipelines(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	t.Run("statements in queue order", func(t *testing.T) {
		t.Parallel()
		q, _, rec := observed(t)
		p := q.Pipeline(ctx)
		p.GetItem(1)
		p.Touch("n", 2)
		p.ListItems(a.PickQuery(1))
		p.AddItem(1, "new")
		if err := p.Flush(); err != nil {
			t.Fatal(err)
		}
		tr := rec.one(t)
		if tr.Kind != sqlgen.TracePipeline || tr.Name != "" || tr.Tx != sqlgen.TxCommitted || tr.Err != nil ||
			tr.Wire || tr.Fallback != sqlgen.FallbackNotWireConn || tr.Attempt != 0 || tr.Turns != -1 ||
			tr.Duration <= 0 || tr.Start.IsZero() || len(tr.Units) != 0 {
			t.Fatalf("a pipeline on SQLite: %+v", *tr)
		}
		var names []string
		var rows []int64
		for _, st := range tr.Statements {
			names, rows = append(names, st.Name), append(rows, st.Rows)
			if st.SQL == "" || st.Skipped || st.Err != nil || st.Args != nil {
				t.Fatalf("statement %+v", st)
			}
		}
		if !slices.Equal(names, []string{"a.GetItem", "a.Touch", "a.ListItems", "a.AddItem"}) ||
			!slices.Equal(rows, []int64{1, 1, 2, 1}) {
			t.Fatalf("names %v, rows %v", names, rows)
		}
	})
	t.Run("a skipped arm", func(t *testing.T) {
		t.Parallel()
		q, db, rec := observed(t)
		p := q.Pipeline(ctx)
		row := p.GetItem(99)
		p.If(row.Found(), func(p *a.Pipeline) { p.Touch("skipped", 1) })
		if err := p.Flush(); err != nil {
			t.Fatal(err)
		}
		tr := rec.one(t)
		if len(tr.Statements) != 2 || tr.Statements[0].Rows != 0 || tr.Statements[0].Skipped ||
			!tr.Statements[1].Skipped || tr.Statements[1].Rows != -1 || tr.Statements[1].Name != "a.Touch" {
			t.Fatalf("a taken and a skipped statement:\n%s", tr)
		}
		if snapshot(t, db)[1].name != "x" {
			t.Fatal("the skipped statement ran")
		}
	})
	t.Run("a failed assertion", func(t *testing.T) {
		t.Parallel()
		q, db, rec := observed(t)
		before := snapshot(t, db)
		err := q.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
			p.Touch("n", 1)
			p.GetItem(1).AssertRows(5)
			p.Touch("m", 2)
			return nil
		})
		if !errors.Is(err, sqlgen.ErrAssertionFailed) {
			t.Fatalf("err = %v", err)
		}
		tr := rec.one(t)
		if tr.Kind != sqlgen.TracePipelineTx || tr.Attempt != 1 || tr.Tx != sqlgen.TxRolledBack ||
			!errors.Is(tr.Err, sqlgen.ErrAssertionFailed) || len(tr.Statements) != 3 {
			t.Fatalf("a failed PipelineTx:\n%s", tr)
		}
		s := tr.Statements
		if s[0].Rows != 1 || s[0].Err != nil || !errors.Is(s[1].Err, sqlgen.ErrAssertionFailed) || s[1].Rows != -1 ||
			!s[2].Skipped || s[2].Err != nil {
			t.Fatalf("the statements around the failure:\n%s", tr)
		}
		if !maps.Equal(snapshot(t, db), before) {
			t.Fatal("a rolled back PipelineTx changed the table")
		}
	})
	t.Run("an abort", func(t *testing.T) {
		t.Parallel()
		q, db, rec := observed(t)
		stop := errors.New("stop here")
		err := q.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
			p.Touch("n", 1)
			p.Abort(stop)
			p.Touch("m", 2)
			return nil
		})
		tr := rec.one(t)
		if !errors.Is(err, stop) || !errors.Is(tr.Err, stop) || tr.Tx != sqlgen.TxRolledBack ||
			len(tr.Statements) != 2 || !tr.Statements[1].Skipped || snapshot(t, db)[1].name != "x" {
			t.Fatalf("an aborted PipelineTx (err %v):\n%s", err, tr)
		}
	})
}

// A PipelineTx that fails while it queues sends nothing: its Trace is the attempt that ran. A panic of the
// application goes on unchanged and is not reported as a commit.
func TestObservePipelineTxThatNeverRan(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	q, db, rec := observed(t)
	attempts := 0
	err := q.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
		attempts++
		if attempts == 1 {
			return retryable{}
		}
		p.Touch("n", 1)
		return nil
	}, fastRetry)
	if err != nil || attempts != 2 {
		t.Fatalf("err = %v after %d attempts", err, attempts)
	}
	if tr := rec.one(t); tr.Kind != sqlgen.TracePipelineTx || tr.Attempt != 2 || tr.Tx != sqlgen.TxCommitted {
		t.Fatalf("the attempt that ran:\n%s", tr)
	}
	func() {
		defer func() {
			if r := recover(); r != "app panic" {
				t.Fatalf("recovered %v, want the application's panic", r)
			}
		}()
		_ = q.PipelineTx(ctx, nil, func(p *a.Pipeline) error { p.Touch("lost", 2); panic("app panic") })
	}()
	for _, tr := range rec.take() {
		if tr.Tx == sqlgen.TxCommitted {
			t.Fatalf("a panicking PipelineTx was reported as committed:\n%s", tr)
		}
	}
	if snapshot(t, db)[2].name != "y" {
		t.Fatal("a panicking PipelineTx changed the table")
	}
}

func TestObserveInTx(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	t.Run("one trace holds the units run in it", func(t *testing.T) {
		t.Parallel()
		q, db, rec := observed(t, sqlgen.WithObservedArgs())
		err := q.InTx(ctx, nil, func(tq *a.Queries) error {
			if _, err := tq.GetItem(ctx, 1); err != nil {
				return err
			}
			p := tq.Pipeline(ctx)
			p.Touch("zz", 3)
			if err := p.Flush(); err != nil {
				return err
			}
			err := tq.PipelineTx(ctx, nil, func(p *a.Pipeline) error { p.Touch("n", 2); return nil })
			if err != nil {
				return err
			}
			// a nested transaction: its units are the enclosing one's
			return tq.InTx(ctx, nil, func(tq *a.Queries) error {
				_, err := tq.AddItem(ctx, 9, "nested")
				return err
			})
		})
		if err != nil {
			t.Fatal(err)
		}
		tr := rec.one(t) // and none of the units on its own
		if tr.Kind != sqlgen.TraceInTx || tr.Attempt != 1 || tr.Tx != sqlgen.TxCommitted || tr.Err != nil ||
			tr.Name != "" || len(tr.Statements) != 0 || tr.Omitted != 0 || tr.Duration <= 0 || tr.Start.IsZero() {
			t.Fatalf("the transaction:\n%s%+v", tr, *tr)
		}
		var kinds, names []string
		for _, u := range tr.Units {
			kinds, names = append(kinds, u.Kind.String()), append(names, u.Statements[0].Name)
			if u.Tx != sqlgen.TxNone || u.Err != nil || u.Duration <= 0 || u.Start.Before(tr.Start) ||
				len(u.Units) != 0 || u.Statements[0].Args == nil {
				t.Fatalf("a unit of the transaction:\n%s", u)
			}
		}
		if !slices.Equal(kinds, []string{"call", "Pipeline", "PipelineTx", "call"}) ||
			!slices.Equal(names, []string{"a.GetItem", "a.Touch", "a.Touch", "a.AddItem"}) {
			t.Fatalf("units %v %v", kinds, names)
		}
		if got := snapshot(t, db); got[3].name != "zz" || got[2].name != "n" || got[4].name != "nested" {
			t.Fatalf("the committed table: %v", got)
		}
	})
	t.Run("rolled back by an error", func(t *testing.T) {
		t.Parallel()
		q, db, rec := observed(t)
		before := snapshot(t, db)
		stop := errors.New("stop here")
		err := q.InTx(ctx, nil, func(tq *a.Queries) error {
			if _, err := tq.Touch(ctx, "n", 1); err != nil {
				return err
			}
			return stop
		})
		tr := rec.one(t)
		if err != stop || tr.Err != stop || tr.Tx != sqlgen.TxRolledBack || len(tr.Units) != 1 ||
			tr.Units[0].Err != nil {
			t.Fatalf("err %v, trace:\n%s", err, tr)
		}
		if !strings.HasSuffix(strings.TrimSpace(tr.String()), "ROLLBACK;") || !maps.Equal(snapshot(t, db), before) {
			t.Fatalf("a rolled back transaction left its mark:\n%s", tr)
		}
	})
	t.Run("rolled back by a panic", func(t *testing.T) {
		t.Parallel()
		q, db, rec := observed(t)
		before := snapshot(t, db)
		func() {
			defer func() {
				if r := recover(); r != "app panic" {
					t.Fatalf("recovered %v, want the application's panic", r)
				}
			}()
			_ = q.InTx(ctx, nil, func(tq *a.Queries) error {
				_, _ = tq.Touch(ctx, "n", 1)
				panic("app panic")
			})
			t.Fatal("InTx returned")
		}()
		tr := rec.one(t)
		if tr.Kind != sqlgen.TraceInTx || tr.Tx != sqlgen.TxRolledBack || tr.Err == nil || len(tr.Units) != 1 ||
			!strings.Contains(tr.Err.Error(), "did not return") || !maps.Equal(snapshot(t, db), before) {
			t.Fatalf("a panicking transaction:\n%s", tr)
		}
	})
	t.Run("an attempt each", func(t *testing.T) {
		t.Parallel()
		q, db, rec := observed(t)
		attempts := 0
		err := q.InTx(ctx, nil, func(tq *a.Queries) error {
			attempts++
			if _, err := tq.Touch(ctx, fmt.Sprint("attempt", attempts), 1); err != nil {
				return err
			}
			if attempts < 3 {
				return retryable{}
			}
			return nil
		}, fastRetry)
		if err != nil {
			t.Fatal(err)
		}
		got := rec.take()
		if len(got) != 3 {
			t.Fatalf("%d traces for 3 attempts:\n%s", len(got), obsText(got))
		}
		for i, tr := range got {
			wantTx, failed := sqlgen.TxRolledBack, i < 2
			if !failed {
				wantTx = sqlgen.TxCommitted
			}
			if tr.Attempt != i+1 || tr.Tx != wantTx || (tr.Err != nil) != failed || len(tr.Units) != 1 {
				t.Fatalf("attempt %d:\n%s", i+1, tr)
			}
		}
		if snapshot(t, db)[1].name != "attempt3" {
			t.Fatal("the attempts did not leave the last one's write")
		}
	})
	t.Run("a unit after its transaction ended is reported alone", func(t *testing.T) {
		t.Parallel()
		q, _, rec := observed(t)
		var kept *a.Queries
		if err := q.InTx(ctx, nil, func(tq *a.Queries) error { kept = tq; return nil }); err != nil {
			t.Fatal(err)
		}
		if tr := rec.one(t); tr.Kind != sqlgen.TraceInTx || len(tr.Units) != 0 {
			t.Fatalf("the transaction:\n%s", tr)
		}
		if _, err := kept.Touch(ctx, "late", 1); err == nil {
			t.Fatal("a statement in a finished transaction succeeded")
		}
		if tr := rec.one(t); tr.Kind != sqlgen.TraceCall || tr.Err == nil || tr.Tx != sqlgen.TxNone {
			t.Fatalf("the late call:\n%s", tr)
		}
	})
	t.Run("a view joined to the caller's transaction", func(t *testing.T) {
		t.Parallel()
		q, db, rec := observed(t)
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		view := q.WithTx(tx)
		if _, err := view.GetItem(ctx, 1); err != nil {
			t.Fatal(err)
		}
		p := view.Pipeline(ctx)
		p.Touch("n", 1)
		if err := p.Flush(); err != nil {
			t.Fatal(err)
		}
		_ = view.Close()
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		got := rec.take() // the transaction is the caller's: each unit is reported on its own, and begins none
		if len(got) != 2 || got[0].Kind != sqlgen.TraceCall || got[1].Kind != sqlgen.TracePipeline ||
			got[0].Tx != sqlgen.TxNone || got[1].Tx != sqlgen.TxNone {
			t.Fatalf("units of the caller's transaction:\n%s", obsText(got))
		}
	})
}

func TestObserveThroughTheDBHandle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	sqlDB, rec := openItems(t), new(obsRec)
	db := sqlgen.Open(sqlDB, sqlgen.WithObserver(rec.add))
	defer db.Close()
	touch := func(name string, id int64) func(p *sqlgen.Pipeline) {
		return func(p *sqlgen.Pipeline) { a.WrapPipeline(p).Touch(name, id) }
	}
	if err := db.Pipeline(ctx, func(p *sqlgen.Pipeline) error { touch("a", 1)(p); return nil }); err != nil {
		t.Fatal(err)
	}
	if tr := rec.one(t); tr.Kind != sqlgen.TracePipeline || tr.Tx != sqlgen.TxCommitted || len(tr.Statements) != 1 ||
		tr.Statements[0].Name != "a.Touch" {
		t.Fatalf("DB.Pipeline:\n%s", tr)
	}
	if err := db.PipelineTx(ctx, func(p *sqlgen.Pipeline) error { touch("b", 1)(p); return nil }); err != nil {
		t.Fatal(err)
	}
	if tr := rec.one(t); tr.Kind != sqlgen.TracePipelineTx || tr.Attempt != 1 || tr.Tx != sqlgen.TxCommitted {
		t.Fatalf("DB.PipelineTx:\n%s", tr)
	}
	err := db.InTx(ctx, func(tx *sqlgen.Tx) error {
		if err := tx.Run(ctx, touch("c", 1)); err != nil {
			return err
		}
		return tx.InTx(ctx, func(tx *sqlgen.Tx) error { return tx.Run(ctx, touch("d", 2)) })
	})
	if err != nil {
		t.Fatal(err)
	}
	tr := rec.one(t)
	if tr.Kind != sqlgen.TraceInTx || tr.Tx != sqlgen.TxCommitted || len(tr.Units) != 2 ||
		tr.Units[0].Kind != sqlgen.TracePipeline || tr.Units[1].Kind != sqlgen.TracePipeline ||
		tr.Units[1].Statements[0].Name != "a.Touch" {
		t.Fatalf("DB.InTx:\n%s", tr)
	}
	stop := errors.New("stop here")
	if err := db.InTx(ctx, func(tx *sqlgen.Tx) error { _ = tx.Run(ctx, touch("e", 1)); return stop }); err != stop {
		t.Fatal(err)
	}
	if tr := rec.one(t); tr.Tx != sqlgen.TxRolledBack || tr.Err != stop {
		t.Fatalf("a failed DB.InTx:\n%s", tr)
	}
	// a pipeline run in the caller's own transaction begins none
	sqlTx, err := sqlDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	joined := db.Join(sqlTx)
	if err := joined.Run(ctx, touch("f", 1)); err != nil {
		t.Fatal(err)
	}
	_ = joined.Close()
	_ = sqlTx.Rollback()
	if tr := rec.one(t); tr.Kind != sqlgen.TracePipeline || tr.Tx != sqlgen.TxNone || len(tr.Statements) != 1 {
		t.Fatalf("a joined transaction's Run:\n%s", tr)
	}
}

// The observer runs synchronously, after the unit ended and gave back its connection: it can run statements of its
// own (on a pool of one connection, which would block forever otherwise), and sees the committed data.
func TestObserverRunsAfterTheUnitEnded(t *testing.T) {
	t.Parallel()
	sqlDB := openItems(t)
	plain := a.New(sqlDB)
	defer plain.Close()
	var seen string // written by the observer, read after the call: no synchronization but the call's own
	q := a.New(sqlDB, sqlgen.WithObserver(func(tr *sqlgen.Trace) {
		if tr.Kind != sqlgen.TraceInTx {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		item, err := plain.GetItem(ctx, 1)
		if err != nil {
			seen = err.Error()
			return
		}
		seen = item.Name
	}))
	defer q.Close()
	ctx := context.Background()
	err := q.InTx(ctx, nil, func(tq *a.Queries) error { _, err := tq.Touch(ctx, "committed", 1); return err })
	if err != nil || seen != "committed" {
		t.Fatalf("err = %v; the observer read %q after the commit, want %q", err, seen, "committed")
	}
}

// An observer that panics changes nothing the application sees or the database holds: the same units, run on two
// databases, one observed by a panicking observer, give the same results and the same tables.
func TestObserverPanicChangesNothing(t *testing.T) {
	t.Parallel()
	for seed := uint64(1); seed <= 4; seed++ {
		units := genUnits(rand.New(rand.NewPCG(seed, 99)), 40)
		plain, panicking := newWorld(t, nil), newWorld(t, func(*sqlgen.Trace) { panic("observer bug") })
		for i, u := range units {
			want, got := plain.run(u), panicking.run(u)
			if want != got {
				t.Fatalf("seed %d unit %d (%+v): plain %q, observed by a panic %q", seed, i, u, want, got)
			}
		}
	}
}

func TestObserveWithoutAnObserver(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := openItems(t)
	q := a.New(db, sqlgen.WithObserver(nil), sqlgen.WithObservedArgs())
	defer q.Close()
	if _, err := q.Touch(ctx, "n", 1); err != nil {
		t.Fatal(err)
	}
	if err := q.InTx(ctx, nil, func(tq *a.Queries) error { _, err := tq.GetItem(ctx, 1); return err }); err != nil {
		t.Fatal(err)
	}
}

var durations = regexp.MustCompile(`\d+(\.\d+)?(µs|ms|s)\b`)

// What Trace.String renders for each kind, on SQLite: only the durations vary from run to run.
func TestObserveRendering(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	q, _, rec := observed(t, sqlgen.WithObservedArgs())
	render := func() string { return durations.ReplaceAllString(obsText(rec.take()), "D") }
	if _, err := q.GetItem(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := q.GetItem(ctx, 99); err == nil {
		t.Fatal("no error for a missing row")
	}
	p := q.Pipeline(ctx)
	p.Touch("n", 2)
	p.If(p.GetItem(99).Found(), func(p *a.Pipeline) { p.Touch("skipped", 1) })
	if err := p.Flush(); err != nil {
		t.Fatal(err)
	}
	stop := errors.New("stop here")
	_ = q.InTx(ctx, nil, func(tq *a.Queries) error {
		_, _ = tq.Touch(ctx, "m", 3)
		return stop
	})
	_ = q.PipelineTx(ctx, nil, func(p *a.Pipeline) error { p.Touch("o", 1); p.Abort(stop); return nil })
	want := `/* call a.GetItem: 1 statement, D */
  /* 1 row */
  SELECT id, name FROM items WHERE id = ?;
  /* args: $1=1 */
/* call a.GetItem: 1 statement, D, error: sql: no rows in result set */
  /* 0 rows, error: sql: no rows in result set */
  SELECT id, name FROM items WHERE id = ?;
  /* args: $1=99 */
/* Pipeline: sequential (not-wire-connection), 3 statements, committed, D */
BEGIN;
  /* a.Touch: 1 row */
  UPDATE items SET name = ? WHERE id = ?;
  /* args: $1="n", $2=2 */
  /* a.GetItem: 0 rows */
  SELECT id, name FROM items WHERE id = ?;
  /* args: $1=99 */
  /* a.Touch: If, skipped, not sent */
COMMIT;
/* InTx: 1 unit, rolled back, D, error: stop here */
BEGIN;
  /* call a.Touch: 1 statement, D */
    /* 1 row */
    UPDATE items SET name = ? WHERE id = ?;
    /* args: $1="m", $2=3 */
ROLLBACK;
/* PipelineTx: sequential (not-wire-connection), 1 statement, rolled back, D, error: stop here */
BEGIN;
  /* a.Touch: 1 row */
  UPDATE items SET name = ? WHERE id = ?;
  /* args: $1="o", $2=1 */
ROLLBACK;
`
	// whether a statement ran prepared follows the statement cache's promotion (TestObserveCallPrepared)
	if got := strings.ReplaceAll(render(), ", prepared", ""); got != want {
		t.Fatalf("rendered:\n%s\nwant:\n%s", got, want)
	}
}

// TraceTo writes whole Traces, one at a time, however many goroutines end units at once (run with -race: the
// buffer below is not safe for concurrent use), and what it writes is what Trace.String renders.
func TestTraceToSerializesWrites(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var buf bytes.Buffer
	rec := new(obsRec)
	trace := sqlgen.TraceTo(&buf)
	sqlDB := openItems(t)
	q := a.New(sqlDB, sqlgen.WithObservedArgs(), sqlgen.WithObserver(func(tr *sqlgen.Trace) { rec.add(tr); trace(tr) }))
	defer q.Close()
	const workers, each = 8, 25
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range each {
				if _, err := q.Touch(ctx, fmt.Sprintf("w%d-%d", w, i), 1+int64(i%3)); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	const perTrace = 4 // the header, the statement's comment, the statement, its arguments
	if len(lines) != perTrace*workers*each {
		t.Fatalf("%d lines written, want %d", len(lines), perTrace*workers*each)
	}
	seen := map[string]bool{}
	for i := 0; i < len(lines); i += perTrace { // a whole trace: never another trace's line between its lines
		name, _, _ := strings.Cut(strings.SplitN(lines[i+3], `args: $1="`, 2)[1], `"`)
		rowNote := lines[i+1] == "  /* 1 row */" || lines[i+1] == "  /* 1 row, prepared */"
		if !strings.HasPrefix(lines[i], "/* call a.Touch: 1 statement, ") || !rowNote ||
			!strings.HasPrefix(lines[i+2], "  UPDATE items") || seen[name] {
			t.Fatalf("lines %d-%d interleaved or repeated:\n%s", i, i+3, strings.Join(lines[i:i+perTrace], "\n"))
		}
		seen[name] = true
	}
	// every written Trace is rendered as Trace.String does, in whatever order they were written
	written := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	var rendered []string
	for _, tr := range rec.take() {
		rendered = append(rendered, strings.Split(strings.TrimSuffix(tr.String(), "\n"), "\n")...)
	}
	slices.Sort(written)
	slices.Sort(rendered)
	if !slices.Equal(written, rendered) {
		t.Fatal("TraceTo wrote something else than the Traces' own rendering")
	}
}

type failingWriter struct{ calls int }

func (w *failingWriter) Write([]byte) (int, error) { w.calls++; return 0, errors.New("disk full") }

func TestTraceToDropsFailedWrites(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	w := new(failingWriter)
	db := openItems(t)
	q := a.New(db, sqlgen.WithObserver(sqlgen.TraceTo(w)))
	defer q.Close()
	if _, err := q.Touch(ctx, "n", 1); err != nil {
		t.Fatalf("a write that failed reached the call: %v", err)
	}
	if err := q.InTx(ctx, nil, func(tq *a.Queries) error { _, err := tq.Touch(ctx, "m", 1); return err }); err != nil {
		t.Fatalf("a write that failed reached the transaction: %v", err)
	}
	if w.calls != 2 {
		t.Fatalf("%d writes, want one per unit", w.calls)
	}
}

// ---- random units: the observer against a model of the table ----

type opKind uint8

const (
	opTouch opKind = iota
	opAdd
	opGet
	opList
)

type op struct {
	kind opKind
	id   int64
	grp  int64
	name string
}

type stepKind uint8

const (
	stepCall stepKind = iota
	stepPipeline
	stepPipelineTx
	stepNested
)

// step is a unit run inside a transaction.
type step struct {
	kind  stepKind
	ops   []op
	inner []step // of stepNested: calls and pipelines
}

type endKind uint8

const (
	endCommit endKind = iota
	endError
	endPanic
)

type unitKind uint8

const (
	unitCall unitKind = iota
	unitPipeline
	unitPipelineTx
	unitInTx
)

type unit struct {
	kind  unitKind
	ops   []op // of a call, a pipeline or a PipelineTx
	abort bool // the PipelineTx aborts after its operations
	steps []step
	end   endKind
}

func genOp(r *rand.Rand, n int) op {
	name := fmt.Sprint("v", n, "-", r.IntN(100))
	return op{kind: opKind(r.IntN(4)), id: 1 + r.Int64N(6), grp: 1 + r.Int64N(3), name: name}
}

func genOps(r *rand.Rand, from, to int) []op {
	ops := make([]op, from+r.IntN(to-from+1))
	for i := range ops {
		ops[i] = genOp(r, i)
	}
	return ops
}

func genSteps(r *rand.Rand, nested bool) []step {
	steps := make([]step, r.IntN(5))
	for i := range steps {
		switch k := r.IntN(7); {
		case k < 3:
			steps[i] = step{kind: stepCall, ops: genOps(r, 1, 1)}
		case k < 5:
			steps[i] = step{kind: stepPipeline, ops: genOps(r, 1, 3)}
		case k < 6 || nested:
			steps[i] = step{kind: stepPipelineTx, ops: genOps(r, 1, 3)}
		default:
			steps[i] = step{kind: stepNested, inner: genSteps(r, true)}
		}
	}
	return steps
}

func genUnits(r *rand.Rand, n int) []unit {
	units := make([]unit, n)
	for i := range units {
		switch units[i].kind = unitKind(r.IntN(4)); units[i].kind {
		case unitCall:
			units[i].ops = genOps(r, 1, 1)
		case unitPipeline:
			units[i].ops = genOps(r, 1, 4)
		case unitPipelineTx:
			units[i].ops, units[i].abort = genOps(r, 1, 4), r.IntN(3) == 0
		default:
			units[i].steps, units[i].end = genSteps(r, false), endKind(r.IntN(3))
		}
	}
	return units
}

type model map[int64]itemRow

func (m model) clone() model { return maps.Clone(m) }

func (m model) apply(o op) {
	switch o.kind {
	case opTouch:
		if r, ok := m[o.id]; ok {
			m[o.id] = itemRow{r.grp, o.name}
		}
	case opAdd:
		m[slices.Max(slices.Collect(maps.Keys(m)))+1] = itemRow{o.grp, o.name}
	}
}

// rows is how many rows the statement of o returns or changes on m.
func (m model) rows(o op) int64 {
	switch o.kind {
	case opTouch, opGet:
		if _, ok := m[o.id]; ok {
			return 1
		}
		return 0
	case opAdd:
		return 1
	}
	n := int64(0)
	for _, r := range m {
		if r.grp == o.grp {
			n++
		}
	}
	return n
}

var errEnd = errors.New("the transaction's function failed")

// world is a database and a Queries over it, observed (or not), and the model of the table.
type world struct {
	t   *testing.T
	db  *sql.DB
	q   *a.Queries
	rec *obsRec // nil when the observer is not the test's
	m   model
}

// newWorld makes a world whose Queries has the observer (none when nil).
func newWorld(t *testing.T, observer func(*sqlgen.Trace)) *world {
	t.Helper()
	w := &world{t: t, db: openItems(t), m: model{1: {1, "x"}, 2: {2, "y"}, 3: {1, "z"}}}
	var opts []sqlgen.CacheOption
	if observer != nil {
		opts = append(opts, sqlgen.WithObserver(observer))
	}
	w.q = a.New(w.db, opts...)
	t.Cleanup(func() { _ = w.q.Close() })
	return w
}

// newWatchedWorld is a world whose Traces are checked against what its units did.
func newWatchedWorld(t *testing.T) *world {
	t.Helper()
	rec := new(obsRec)
	w := newWorld(t, rec.add)
	w.rec = rec
	return w
}

// call runs the statement of o as a call, and checks what it returns against m.
func (w *world) call(q *a.Queries, o op, m model) error {
	ctx := context.Background()
	var err error
	switch o.kind {
	case opTouch:
		_, err = q.Touch(ctx, o.name, o.id)
	case opAdd:
		_, err = q.AddItem(ctx, o.grp, o.name)
	case opGet:
		var item a.Item
		if item, err = q.GetItem(ctx, o.id); err == nil && item.Name != m[o.id].name {
			w.t.Errorf("GetItem(%d) = %+v, the model has %+v", o.id, item, m[o.id])
		}
	case opList:
		var items []a.Item
		if items, err = q.ListItems(ctx, a.PickQuery(o.grp)); err == nil && int64(len(items)) != m.rows(o) {
			w.t.Errorf("ListItems(%d) = %d items, the model has %d", o.grp, len(items), m.rows(o))
		}
	}
	return err
}

func queue(p *a.Pipeline, o op) {
	switch o.kind {
	case opTouch:
		p.Touch(o.name, o.id)
	case opAdd:
		p.AddItem(o.grp, o.name)
	case opGet:
		p.GetItem(o.id)
	case opList:
		p.ListItems(a.PickQuery(o.grp))
	}
}

// expect is what the Trace of a unit must say.
type expect struct {
	kind  sqlgen.TraceKind
	tx    sqlgen.TxOutcome
	err   error   // nil: none; otherwise matched with errors.Is
	stmts []int64 // the rows of each statement, of a unit with statements
	units []expect
}

// runStep runs s in tq, a transaction of m (which it updates), and says what the unit of s reports (nested
// transactions report their units as the enclosing one's).
func (w *world) runStep(tq *a.Queries, s step, m model) (units []expect, err error) {
	ctx := context.Background()
	switch s.kind {
	case stepCall:
		o := s.ops[0]
		e := expect{kind: sqlgen.TraceCall, stmts: []int64{m.rows(o)}}
		err = w.call(tq, o, m)
		if o.kind != opGet && o.kind != opList && err != nil {
			return nil, err
		}
		if err != nil { // a read of no row: the transaction goes on
			e.err, err = sql.ErrNoRows, nil
			e.stmts = []int64{0}
		}
		m.apply(o)
		return []expect{e}, nil
	case stepPipeline, stepPipelineTx:
		e := expect{kind: sqlgen.TracePipeline}
		rows := func() {
			for _, o := range s.ops {
				e.stmts = append(e.stmts, m.rows(o))
				m.apply(o)
			}
		}
		if s.kind == stepPipelineTx {
			e.kind = sqlgen.TracePipelineTx
			err = tq.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
				for _, o := range s.ops {
					queue(p, o)
				}
				return nil
			})
		} else {
			p := tq.Pipeline(ctx)
			for _, o := range s.ops {
				queue(p, o)
			}
			err = p.Flush()
		}
		rows()
		return []expect{e}, err
	}
	for _, in := range s.inner {
		inner, err := w.runStep(tq, in, m)
		if err != nil {
			return nil, err
		}
		units = append(units, inner...)
	}
	return units, nil
}

// run runs u, checks the table against the model (and the Traces against what ran, when the test observes), and
// returns what the application saw: errors and panics, as text.
func (w *world) run(u unit) string {
	w.t.Helper()
	ctx := context.Background()
	var seen string
	var want expect
	next := w.m.clone()
	switch u.kind {
	case unitCall:
		o := u.ops[0]
		want = expect{kind: sqlgen.TraceCall, stmts: []int64{next.rows(o)}}
		err := w.call(w.q, o, next)
		if err != nil {
			want.err = sql.ErrNoRows
			want.stmts = []int64{0}
		}
		next.apply(o)
		seen = fmt.Sprint(err)
	case unitPipeline, unitPipelineTx:
		want = expect{kind: sqlgen.TracePipeline, tx: sqlgen.TxCommitted}
		applied := next.clone() // statements see the writes queued before them
		for _, o := range u.ops {
			want.stmts = append(want.stmts, applied.rows(o))
			applied.apply(o)
		}
		var err error
		if u.kind == unitPipeline {
			p := w.q.Pipeline(ctx)
			for _, o := range u.ops {
				queue(p, o)
			}
			err = p.Flush()
		} else {
			want.kind = sqlgen.TracePipelineTx
			err = w.q.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
				for _, o := range u.ops {
					queue(p, o)
				}
				if u.abort {
					p.Abort(errEnd)
				}
				return nil
			})
		}
		if u.abort && u.kind == unitPipelineTx {
			want.tx, want.err = sqlgen.TxRolledBack, errEnd
		} else {
			next = applied
		}
		seen = fmt.Sprint(err)
	case unitInTx:
		want = expect{kind: sqlgen.TraceInTx, tx: sqlgen.TxCommitted}
		inner := next.clone() // the transaction's own view of the table
		var panicked any
		err := func() (err error) {
			defer func() { panicked = recover() }()
			return w.q.InTx(ctx, nil, func(tq *a.Queries) error {
				for _, s := range u.steps {
					units, err := w.runStep(tq, s, inner)
					if err != nil {
						return err
					}
					want.units = append(want.units, units...)
				}
				switch u.end {
				case endError:
					return errEnd
				case endPanic:
					panic("app panic")
				}
				return nil
			})
		}()
		if u.end != endCommit {
			want.tx, want.err = sqlgen.TxRolledBack, errEnd
		} else {
			next = inner
		}
		if u.end == endPanic {
			want.err = errors.New("did not return") // matched by its text below
			if panicked != "app panic" {
				w.t.Fatalf("the application's panic became %v", panicked)
			}
		} else if panicked != nil {
			w.t.Fatalf("unexpected panic %v", panicked)
		}
		seen = fmt.Sprint(err, panicked)
	}
	w.m = next
	if got := snapshot(w.t, w.db); !maps.Equal(got, w.m) {
		w.t.Fatalf("after %+v the table is %v, the model has %v", u, got, w.m)
	}
	if w.rec != nil {
		w.check(u, want)
	}
	return seen
}

func (w *world) check(u unit, want expect) {
	w.t.Helper()
	got := w.rec.take()
	if len(got) != 1 { // exactly one Trace per unit, whatever ran inside it
		w.t.Fatalf("%+v: %d traces:\n%s", u, len(got), obsText(got))
	}
	tr := got[0]
	if tr.Kind != want.kind || tr.Tx != want.tx || tr.Duration <= 0 || tr.Start.IsZero() {
		w.t.Fatalf("%+v: kind %v tx %v, want %v %v:\n%s", u, tr.Kind, tr.Tx, want.kind, want.tx, tr)
	}
	if (tr.Tx == sqlgen.TxNone) != (tr.Kind == sqlgen.TraceCall) {
		w.t.Fatalf("%+v: a transaction outcome on a call, or none on a transaction:\n%s", u, tr)
	}
	switch {
	case want.err == nil && tr.Err != nil, want.err != nil && tr.Err == nil:
		w.t.Fatalf("%+v: err %v, want %v:\n%s", u, tr.Err, want.err, tr)
	case want.err != nil && !errors.Is(tr.Err, want.err) && !strings.Contains(tr.Err.Error(), want.err.Error()):
		w.t.Fatalf("%+v: err %v, want %v:\n%s", u, tr.Err, want.err, tr)
	}
	if (tr.Kind != sqlgen.TraceInTx && len(tr.Units) != 0) || tr.Omitted != 0 {
		w.t.Fatalf("%+v: units %d, omitted %d:\n%s", u, len(tr.Units), tr.Omitted, tr)
	}
	if tr.Kind == sqlgen.TraceInTx {
		if len(tr.Units) != len(want.units) {
			w.t.Fatalf("%+v: %d units, want %d:\n%s", u, len(tr.Units), len(want.units), tr)
		}
		for i, c := range tr.Units {
			e := want.units[i]
			if c.Kind != e.kind || c.Tx != sqlgen.TxNone || len(c.Units) != 0 || !errors.Is(c.Err, e.err) ||
				(c.Err == nil) != (e.err == nil) || !slices.Equal(rowsOf(c), e.stmts) {
				w.t.Fatalf("%+v: unit %d is not %+v:\n%s", u, i, e, tr)
			}
		}
		return
	}
	if !slices.Equal(rowsOf(tr), want.stmts) {
		w.t.Fatalf("%+v: statements' rows %v, want %v:\n%s", u, rowsOf(tr), want.stmts, tr)
	}
}

func rowsOf(tr *sqlgen.Trace) []int64 {
	var rows []int64
	for _, st := range tr.Statements {
		rows = append(rows, st.Rows)
	}
	return rows
}

// Over random sequences of units on SQLite: every unit gives exactly one Trace, whose kind, outcome, error,
// statements and units are what ran; a rolled back transaction leaves the table as it was and a committed one
// applies, as the model says; and an InTx's Trace holds, flat, the units run in it.
func TestObserveRandomUnitsAgainstAModel(t *testing.T) {
	t.Parallel()
	for seed := uint64(1); seed <= 8; seed++ {
		r := rand.New(rand.NewPCG(seed, 7))
		w := newWatchedWorld(t)
		for _, u := range genUnits(r, 50) {
			w.run(u)
		}
	}
}

// ---- cost when unset ----

//sqlgen:serial testing.AllocsPerRun counts the allocations of the whole process (and panics in a parallel test)
func TestObserverCostsNothingWhenUnset(t *testing.T) {
	ctx := context.Background()
	db := openItems(t)
	plain := a.New(db)
	defer plain.Close()
	call := func(q *a.Queries) func() {
		return func() {
			if _, err := q.GetItem(ctx, 1); err != nil {
				t.Fatal(err)
			}
		}
	}
	pipeline := func(q *a.Queries) func() {
		return func() {
			p := q.Pipeline(ctx)
			p.Touch("n", 1)
			if err := p.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	// the least of a few measurements: the allocations of the runtime itself (a timer, a GC cycle) are not the call's
	measure := func(f func()) float64 {
		for range 50 { // warm: past the statement cache's promotion, pools filled
			f()
		}
		best := math.MaxFloat64
		for range 5 {
			best = min(best, testing.AllocsPerRun(100, f))
		}
		return best
	}
	baseCall, basePipeline := measure(call(plain)), measure(pipeline(plain))

	rec := new(obsRec)
	watched := a.New(db, sqlgen.WithObserver(func(tr *sqlgen.Trace) { rec.add(tr); rec.take() }))
	defer watched.Close()
	obsCall, obsPipeline := measure(call(watched)), measure(pipeline(watched))

	// observing is now on for the process (a Queries was made with an observer), and plain still has none
	afterCall, afterPipeline := measure(call(plain)), measure(pipeline(plain))
	t.Logf("allocations per run, unset: call %v, pipeline %v; observed: call %v, pipeline %v; "+
		"unset after an observer exists: call %v, pipeline %v",
		baseCall, basePipeline, obsCall, obsPipeline, afterCall, afterPipeline)
	if afterCall > baseCall || afterPipeline > basePipeline {
		t.Fatalf("a Queries without an observer allocates more once another has one: call %v > %v or pipeline %v > %v",
			afterCall, baseCall, afterPipeline, basePipeline)
	}
	if obsCall <= baseCall || obsPipeline <= basePipeline {
		t.Fatalf("an observed unit does not allocate more than an unobserved one (call %v vs %v, pipeline %v vs %v): "+
			"the measurement sees nothing", obsCall, baseCall, obsPipeline, basePipeline)
	}
}

// BenchmarkObserver puts a call, a pipeline and a transaction without an observer next to the same with one that
// does nothing: the cost of looking, and of the Trace.
func BenchmarkObserver(b *testing.B) {
	ctx := context.Background()
	for _, observed := range []bool{false, true} {
		var opts []sqlgen.CacheOption
		mode := "unset"
		if observed {
			opts, mode = []sqlgen.CacheOption{sqlgen.WithObserver(func(*sqlgen.Trace) {})}, "set"
		}
		sqlDB := openItems(b)
		q := a.New(sqlDB, opts...)
		defer q.Close()
		run := func(name string, op func() error) {
			b.Run(name+"/"+mode, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if err := op(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
		run("call", func() error { _, err := q.GetItem(ctx, 1); return err })
		run("pipeline", func() error {
			p := q.Pipeline(ctx)
			p.Touch("n", 1)
			return p.Flush()
		})
		run("InTx of two calls", func() error {
			return q.InTx(ctx, nil, func(tq *a.Queries) error {
				if _, err := tq.GetItem(ctx, 1); err != nil {
					return err
				}
				_, err := tq.Touch(ctx, "n", 1)
				return err
			})
		})
	}
}
