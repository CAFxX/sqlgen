package crosspkg_test

import (
	"context"
	"database/sql"
	"errors"
	"math"
	goruntime "runtime"
	"testing"

	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/a"
	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/b"
	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/d"
	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/e"
	"github.com/CAFxX/sqlgen/runtime"
)

func nameOf(t *testing.T, db *sql.DB, id int64) string {
	t.Helper()
	var s string
	if err := db.QueryRow("SELECT name FROM items WHERE id = ?", id).Scan(&s); err != nil {
		t.Fatal(err)
	}
	return s
}

func grpOf(t *testing.T, db *sql.DB, id int64) int64 {
	t.Helper()
	var g int64
	if err := db.QueryRow("SELECT grp FROM items WHERE id = ?", id).Scan(&g); err != nil {
		t.Fatal(err)
	}
	return g
}

// Operations of two packages in one PipelineTx: queue order, a value forwarded from b to a, an If chain
// whose arms queue b's operations, and one transaction (an Abort in b's arm, or a statement of one package
// that the database refuses, rolls back the other's writes). SQLite takes the sequential path.
func TestOperationsOfTwoPackagesInOnePipelineTx(t *testing.T) {
	t.Parallel()
	db := openDB(t)
	qa := a.New(db)
	ctx := context.Background()
	err := qa.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
		p.Touch("first", 3).AssertRows(1)
		bv := b.WrapPipeline(p.Runtime())
		n := bv.CountGrp(1).AssertFound() // 2: items 1 and 3
		p.SetGrp(n.Arg(), 1).AssertRows(1)
		grp2 := bv.CountGrp(2)
		p.If(n.RowsEq(0), func(arm *a.Pipeline) {
			b.WrapPipeline(arm.Runtime()).Touch("never", 2)
		}).ElseIf(grp2.Found(), func(arm *a.Pipeline) {
			b.WrapPipeline(arm.Runtime()).Touch("elif", 2).AssertRows(1)
		}).Else(func(arm *a.Pipeline) {
			arm.Touch("else", 2)
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if g, n1, n2, n3 := grpOf(t, db, 1), nameOf(t, db, 1), nameOf(t, db, 2), nameOf(t, db, 3); g != 2 || n1 != "x" || n2 != "y-belif" || n3 != "first" {
		t.Fatalf("grp(1)=%d names=%q %q %q", g, n1, n2, n3)
	}

	errStop := errors.New("stop")
	err = qa.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
		p.Touch("rolled-back", 1).AssertRows(1)
		bv := b.WrapPipeline(p.Runtime())
		bv.Touch("rolled-back", 2).AssertRows(1)
		bv.If(bv.CountGrp(2).Found(), func(arm *b.Pipeline) {
			arm.Abort(errStop)
		})
		return nil
	})
	if !errors.Is(err, errStop) {
		t.Fatalf("err = %v, want the Abort error", err)
	}
	if n1, n2 := nameOf(t, db, 1), nameOf(t, db, 2); n1 != "x" || n2 != "y-belif" {
		t.Fatalf("an aborted transaction committed: %q %q", n1, n2)
	}

	if _, err := db.Exec("CREATE UNIQUE INDEX items_name ON items(name)"); err != nil {
		t.Fatal(err)
	}
	err = qa.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
		p.Touch("rolled-back", 1).AssertRows(1)
		b.WrapPipeline(p.Runtime()).Touch("rolled-back", 2).AssertRows(1)
		p.AddItem(1, "first") // item 3 has the name: a duplicate key
		return nil
	})
	if err == nil || errors.Is(err, runtime.ErrAssertionFailed) {
		t.Fatalf("err = %v, want the database's duplicate key error", err)
	}
	if n1, n2 := nameOf(t, db, 1), nameOf(t, db, 2); n1 != "x" || n2 != "y-belif" {
		t.Fatalf("a transaction with a refused statement committed: %q %q", n1, n2)
	}
	if st := qa.CacheStats(); st.SequentialPipelines != 3 || st.WirePipelines != 0 {
		t.Errorf("pipelines: %d sequential and %d wire, want 3 and 0", st.SequentialPipelines, st.WirePipelines)
	}
}

func TestForwardingFromAnotherPipelineFails(t *testing.T) {
	t.Parallel()
	db := openDB(t)
	qa := a.New(db)
	ctx := context.Background()
	p1 := qa.Pipeline(ctx)
	ran := b.WrapPipeline(p1.Runtime()).CountGrp(1)
	if err := p1.Flush(); err != nil {
		t.Fatal(err)
	}
	p2 := qa.Pipeline(ctx)
	open := b.WrapPipeline(p2.Runtime()).CountGrp(1)
	for name, n := range map[string]*runtime.RowFuture[int64]{"a pipeline that ran": ran, "another open pipeline": open} {
		p := qa.Pipeline(ctx)
		p.Touch("zz", 2)
		p.SetGrp(n.Arg(), 1)
		if err := p.Flush(); !errors.Is(err, runtime.ErrInvalidArgument) {
			t.Errorf("%s: err = %v, want ErrInvalidArgument", name, err)
		}
	}
	if err := p2.Flush(); err != nil {
		t.Fatal(err)
	}
	if n, g := nameOf(t, db, 2), grpOf(t, db, 1); n != "y" || g != 1 {
		t.Errorf("a rejected pipeline ran: name=%q grp=%d", n, g)
	}
}

// A view follows the lifecycle of the pipeline it wraps, and cannot flush it.
func TestViewLifecycle(t *testing.T) {
	t.Parallel()
	db := openDB(t)
	qa := a.New(db)
	ctx := context.Background()

	p := qa.Pipeline(ctx)
	bv := b.WrapPipeline(p.Runtime())
	bv.Touch("queued", 1)
	if err := bv.Flush(); !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Errorf("Flush on a view: err = %v, want ErrInvalidArgument", err)
	}
	if nameOf(t, db, 1) != "x" {
		t.Error("Flush on a view ran the pipeline")
	}
	if err := p.Flush(); err != nil || nameOf(t, db, 1) != "x-bqueued" {
		t.Fatalf("owner Flush: %v, name %q", err, nameOf(t, db, 1))
	}
	if _, err := bv.Touch("late", 1).Result(); !errors.Is(err, runtime.ErrPipelineRan) {
		t.Errorf("view queued after Flush: err = %v, want ErrPipelineRan", err)
	}
	if _, err := b.WrapPipeline(p.Runtime()).Touch("late", 1).Result(); !errors.Is(err, runtime.ErrPipelineRan) {
		t.Errorf("view made after Flush: err = %v, want ErrPipelineRan", err)
	}

	var kept *b.Pipeline
	if err := qa.PipelineTx(ctx, nil, func(p *a.Pipeline) error { kept = b.WrapPipeline(p.Runtime()); return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := kept.Touch("escaped", 1).Result(); !errors.Is(err, runtime.ErrPipelineRan) {
		t.Errorf("view kept after PipelineTx: err = %v, want ErrPipelineRan", err)
	}

	// Branch handles: a view of an arm expires with the arm, and a view of the outer pipeline cannot queue
	// while an arm runs.
	for name, build := range map[string]func(p *a.Pipeline){
		"expired arm view": func(p *a.Pipeline) {
			var arm *b.Pipeline
			p.If(b.WrapPipeline(p.Runtime()).CountGrp(1).Found(), func(h *a.Pipeline) { arm = b.WrapPipeline(h.Runtime()) })
			arm.Touch("expired", 2)
		},
		"outer view inside an arm": func(p *a.Pipeline) {
			outer := b.WrapPipeline(p.Runtime())
			p.If(outer.CountGrp(1).Found(), func(*a.Pipeline) { outer.Touch("outer", 2) })
		},
	} {
		err := qa.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
			p.Touch("before", 3)
			build(p)
			return nil
		})
		if !errors.Is(err, runtime.ErrInvalidArgument) {
			t.Errorf("%s: err = %v, want ErrInvalidArgument", name, err)
		}
	}
	if n2, n3 := nameOf(t, db, 2), nameOf(t, db, 3); n2 != "y" || n3 != "z" {
		t.Errorf("a rejected pipeline committed: %q %q", n2, n3)
	}
}

// An operation of a package generated for another engine fails the pipeline before anything is sent,
// whether the placeholder style differs (postgres) or not (mysql).
func TestViewOfAnotherEngineFails(t *testing.T) {
	t.Parallel()
	db := openDB(t)
	qa := a.New(db)
	for name, queue := range map[string]func(p *runtime.Pipeline){
		"postgres": func(p *runtime.Pipeline) { d.WrapPipeline(p).Touch("d", 2) },
		"mysql":    func(p *runtime.Pipeline) { e.WrapPipeline(p).Touch("e", 2) },
	} {
		err := qa.PipelineTx(context.Background(), nil, func(p *a.Pipeline) error {
			p.Touch("before", 1)
			queue(p.Runtime())
			return nil
		})
		if !errors.Is(err, runtime.ErrInvalidArgument) {
			t.Errorf("%s view on a sqlite pipeline: err = %v, want ErrInvalidArgument", name, err)
		}
	}
	if n := nameOf(t, db, 1); n != "x" {
		t.Errorf("the owner's operation of a rejected pipeline committed: %q", n)
	}
}

// Operations queued through a view cost what the same operations cost on the owner's own handle: the
// same exact cache keys (no SQL is rendered to look them up) and no allocation but the view itself. The
// budgets pin both, so a regression shows here before it shows in a benchmark.
//
//sqlgen:serial testing.AllocsPerRun counts the allocations of the whole process (and panics in a parallel test)
func TestPipelineAllocationBudget(t *testing.T) {
	qa := a.New(openDB(t))
	ctx := context.Background()
	sub := a.PickQuery(1)
	measure := func(view func(*a.Pipeline) *a.Pipeline, flush bool) float64 {
		goruntime.GC() // two collections empty the argument-buffer pool, so no measurement inherits buffers
		goruntime.GC()
		return testing.AllocsPerRun(50, func() {
			p := qa.Pipeline(ctx)
			v := view(p)
			v.Touch("n", 1)
			v.ListItems(sub)
			if flush {
				if err := p.Flush(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
	own := func(p *a.Pipeline) *a.Pipeline { return p }
	viewOf := func(p *a.Pipeline) *a.Pipeline { return a.WrapPipeline(p.Runtime()) }
	for _, tc := range []struct {
		flush  bool
		budget float64 // measured
		slack  float64 // the view itself when it escapes (+1); on Flush, the driver's run-to-run drift (+1)
	}{{false, 24, 1}, {true, 76, 2}} { // Flush: with a look for a wire pipeliner (db.Conn)
		// The driver's allocations drift by one or two over many runs: alternate the two measurements and
		// keep the best of each.
		o, v := math.Inf(1), math.Inf(1)
		for range 3 {
			o, v = min(o, measure(own, tc.flush)), min(v, measure(viewOf, tc.flush))
		}
		if o > tc.budget {
			t.Errorf("flush=%v: same-package pipeline %.0f allocations, budget %.0f", tc.flush, o, tc.budget)
		}
		if v > o+tc.slack {
			t.Errorf("flush=%v: cross-package pipeline %.0f allocations, same-package %.0f", tc.flush, v, o)
		}
	}
	if st := qa.CacheStats(); st.SQLKeyed != 0 {
		t.Errorf("operations were looked up by their SQL %d times", st.SQLKeyed)
	}
}
