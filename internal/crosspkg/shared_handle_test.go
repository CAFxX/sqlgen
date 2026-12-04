package crosspkg_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/a"
	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/b"
	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/d"
	"github.com/CAFxX/sqlgen/runtime"
)

// An orchestrator that owns no generated package branches on the shared handle: If, ElseIf, Else and Abort
// are methods of *runtime.Pipeline, the conditions are the futures of either package, and the arms receive
// the same type, so a package's steps queue on them through its own WrapPipeline.
func TestSharedHandleBranchesAcrossPackages(t *testing.T) {
	t.Parallel()
	db := openDB(t)
	qa := a.New(db)
	ctx := context.Background()

	var top, nested *runtime.IfChain[*runtime.Pipeline]
	err := qa.PipelineTx(ctx, nil, func(pl *a.Pipeline) error {
		p := pl.Runtime() // the one handle the orchestrator needs
		av, bv := a.WrapPipeline(p), b.WrapPipeline(p)
		n, grp2 := bv.CountGrp(1).AssertFound(), bv.CountGrp(2) // 2: items 1 and 3
		av.SetGrp(n.Arg(), 1).AssertRows(1)
		top = p.If(n.RowsEq(0), func(arm *runtime.Pipeline) {
			b.WrapPipeline(arm).Touch("never", 2)
		}).ElseIf(grp2.Found(), func(arm *runtime.Pipeline) {
			b.WrapPipeline(arm).Touch("elif", 2).AssertRows(1)
			nested = arm.If(n.Found(), func(inner *runtime.Pipeline) {
				a.WrapPipeline(inner).Touch("deep", 3).AssertRows(1)
			}).Else(func(inner *runtime.Pipeline) {
				a.WrapPipeline(inner).Touch("never", 3)
			})
		}).Else(func(arm *runtime.Pipeline) {
			a.WrapPipeline(arm).Touch("else", 2)
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !top.Taken(1) || top.Taken(0) || top.Taken(2) || !nested.Taken(0) || nested.Taken(1) {
		t.Errorf("taken: top %v %v %v, nested %v %v", top.Taken(0), top.Taken(1), top.Taken(2), nested.Taken(0), nested.Taken(1))
	}
	if n2, n3 := nameOf(t, db, 2), nameOf(t, db, 3); n2 != "y-belif" || n3 != "deep" {
		t.Fatalf("names = %q %q", n2, n3)
	}

	// Abort on the shared handle (here inside an arm of a condition over another package's future) rolls
	// everything back and surfaces the caller's error.
	errStop := errors.New("stop")
	err = qa.PipelineTx(ctx, nil, func(pl *a.Pipeline) error {
		p := pl.Runtime()
		a.WrapPipeline(p).Touch("rolled-back", 1).AssertRows(1)
		p.If(b.WrapPipeline(p).CountGrp(2).Found(), func(arm *runtime.Pipeline) { arm.Abort(errStop) })
		return nil
	})
	if !errors.Is(err, errStop) {
		t.Fatalf("err = %v, want the Abort error", err)
	}
	if n := nameOf(t, db, 1); n != "x" {
		t.Fatalf("an aborted transaction committed: %q", n)
	}

	// An unconditional Abort, a nil error (ErrAssertionFailed, like the typed Abort) and a combined
	// condition.
	err = qa.PipelineTx(ctx, nil, func(pl *a.Pipeline) error {
		p := pl.Runtime()
		bv := b.WrapPipeline(p)
		c := bv.CountGrp(2)
		p.If(c.Found().And(bv.CountGrp(1).RowsEq(1)), func(arm *runtime.Pipeline) { arm.Abort(nil) })
		return nil
	})
	if !errors.Is(err, runtime.ErrAssertionFailed) {
		t.Fatalf("Abort(nil): err = %v, want ErrAssertionFailed", err)
	}
}

// The shared handle keeps every misuse protection of the typed one, with the same errors; the nil and zero
// handles are rejected as loudly as WrapPipeline rejects them.
func TestSharedHandleMisuse(t *testing.T) {
	t.Parallel()
	db := openDB(t)
	qa := a.New(db)
	ctx := context.Background()

	for name, tc := range map[string]struct {
		build func(p *runtime.Pipeline)
		want  string // a fragment of the error
	}{
		"an arm handle used after its closure returned": {func(p *runtime.Pipeline) {
			var arm *runtime.Pipeline
			p.If(b.WrapPipeline(p).CountGrp(1).Found(), func(h *runtime.Pipeline) { arm = h })
			arm.If(b.WrapPipeline(p).CountGrp(1).Found(), func(*runtime.Pipeline) {})
		}, "closure has returned"},
		"an arm handle queuing after its closure returned": {func(p *runtime.Pipeline) {
			var arm *runtime.Pipeline
			p.If(b.WrapPipeline(p).CountGrp(1).Found(), func(h *runtime.Pipeline) { arm = h })
			arm.Abort(errors.New("late"))
		}, "closure has returned"},
		"the outer handle while an arm runs (If)": {func(p *runtime.Pipeline) {
			p.If(b.WrapPipeline(p).CountGrp(1).Found(), func(*runtime.Pipeline) {
				p.If(b.WrapPipeline(p).CountGrp(2).Found(), func(*runtime.Pipeline) {})
			})
		}, "outer pipeline handle"},
		"the outer handle while an arm runs (Abort)": {func(p *runtime.Pipeline) {
			p.If(b.WrapPipeline(p).CountGrp(1).Found(), func(*runtime.Pipeline) { p.Abort(errors.New("outer")) })
		}, "outer pipeline handle"},
		"a sibling arm's handle": {func(p *runtime.Pipeline) {
			var first *runtime.Pipeline
			p.If(b.WrapPipeline(p).CountGrp(1).Found(), func(h *runtime.Pipeline) { first = h }).
				Else(func(h *runtime.Pipeline) { first.Abort(errors.New("sibling")) })
		}, "closure has returned"},
		"an ElseIf with something queued in between": {func(p *runtime.Pipeline) {
			c := p.If(b.WrapPipeline(p).CountGrp(1).Found(), func(*runtime.Pipeline) {})
			b.WrapPipeline(p).Touch("between", 2)
			c.ElseIf(b.WrapPipeline(p).CountGrp(2).Found(), func(*runtime.Pipeline) {})
		}, "directly follow"},
		"a zero condition": {func(p *runtime.Pipeline) {
			p.If(runtime.PipelineCond{}, func(*runtime.Pipeline) {})
		}, "invalid"},
		"a condition of another pipeline": {func(p *runtime.Pipeline) {
			other := qa.Pipeline(ctx)
			c := b.WrapPipeline(other.Runtime()).CountGrp(1)
			p.If(c.Found(), func(*runtime.Pipeline) {})
		}, "another pipeline"},
		"a statement of another engine in an arm": {func(p *runtime.Pipeline) {
			p.If(b.WrapPipeline(p).CountGrp(1).Found(), func(arm *runtime.Pipeline) { d.WrapPipeline(arm).Touch("d", 2) })
		}, "generated for"},
	} {
		err := qa.PipelineTx(ctx, nil, func(pl *a.Pipeline) error {
			a.WrapPipeline(pl.Runtime()).Touch("before", 3)
			tc.build(pl.Runtime())
			return nil
		})
		if !errors.Is(err, runtime.ErrInvalidArgument) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want ErrInvalidArgument containing %q", name, err, tc.want)
		}
	}
	if n3 := nameOf(t, db, 3); n3 != "z" {
		t.Errorf("a rejected pipeline committed: %q", n3)
	}

	// The handle of a pipeline that ran: ErrPipelineRan, as for every operation queued late.
	p := qa.Pipeline(ctx)
	h := p.Runtime()
	if err := p.Flush(); err != nil {
		t.Fatal(err)
	}
	h.If(b.WrapPipeline(h).CountGrp(1).Found(), func(*runtime.Pipeline) {})
	h.Abort(errors.New("late"))
	if err := p.Flush(); !errors.Is(err, runtime.ErrPipelineRan) {
		t.Errorf("If/Abort on the handle of a pipeline that ran: Flush = %v, want ErrPipelineRan", err)
	}
	var kept *runtime.Pipeline
	if err := qa.PipelineTx(ctx, nil, func(pl *a.Pipeline) error { kept = pl.Runtime(); return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := a.WrapPipeline(kept).Touch("late", 1).Result(); !errors.Is(err, runtime.ErrPipelineRan) {
		t.Errorf("a step on the handle of a finished PipelineTx: err = %v, want ErrPipelineRan", err)
	}
}

// A nil or zero handle has nowhere to record an error: it panics, as WrapPipeline does.
func TestSharedHandleNilAndZeroPanic(t *testing.T) {
	t.Parallel()
	cond := b.WrapPipeline(a.New(openDB(t)).Pipeline(context.Background()).Runtime()).CountGrp(1).Found()
	for name, p := range map[string]*runtime.Pipeline{"nil": nil, "zero": new(runtime.Pipeline)} {
		for what, call := range map[string]func(){
			"If":    func() { p.If(cond, func(*runtime.Pipeline) {}) },
			"Abort": func() { p.Abort(errors.New("x")) },
		} {
			func() {
				defer func() {
					if r := recover(); r == nil || !strings.Contains(r.(string), "nil or zero *runtime.Pipeline") {
						t.Errorf("%s handle, %s: recovered %v", name, what, r)
					}
				}()
				call()
			}()
		}
	}
}

// The shared If costs what the typed one costs: the handle conversion allocates nothing (the arm handle is the
// only allocation of an arm, in both), and the chain's own allocations are the same.
//
//sqlgen:serial testing.AllocsPerRun counts the allocations of the whole process (and panics in a parallel test)
func TestSharedHandleAllocationBudget(t *testing.T) {
	qa := a.New(openDB(t))
	ctx := context.Background()
	measure := func(shared bool) float64 {
		return testing.AllocsPerRun(50, func() {
			p := qa.Pipeline(ctx)
			c := b.WrapPipeline(p.Runtime()).CountGrp(1)
			if shared {
				p.Runtime().If(c.Found(), func(arm *runtime.Pipeline) { a.WrapPipeline(arm).Touch("n", 1) })
			} else {
				p.If(c.Found(), func(arm *a.Pipeline) { arm.Touch("n", 1) })
			}
		})
	}
	typed, shared := measure(false), measure(true)
	if shared > typed {
		t.Errorf("shared If %.0f allocations, typed If %.0f", shared, typed)
	}
}
