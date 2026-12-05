package runtime_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/a"
	"github.com/CAFxX/sqlgen/runtime"
)

// The shared *runtime.Pipeline branches and aborts without any generated type: its arms receive the shared
// handle again, a package queues on them through WrapPipeline, and Abort rolls everything back.
func TestSharedPipelineHandleIfAndAbort(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	q := a.New(openItems(t))
	defer q.Close()
	errStop := errors.New("stop")

	var chain *runtime.IfChain[*runtime.Pipeline]
	var picked *runtime.RowFuture[a.Item]
	err := q.PipelineTx(ctx, nil, func(pl *a.Pipeline) error {
		p := pl.Runtime()
		row := a.WrapPipeline(p).GetItem(2)
		chain = p.If(row.NotFound(), func(arm *runtime.Pipeline) { arm.Abort(errStop) }).
			ElseIf(row.Found(), func(arm *runtime.Pipeline) { picked = a.WrapPipeline(arm).GetItem(1) })
		return nil
	})
	if err != nil || !chain.Taken(1) || chain.Taken(0) {
		t.Fatalf("err = %v, taken(0)=%v taken(1)=%v", err, chain.Taken(0), chain.Taken(1))
	}
	if it, err := picked.Get(); err != nil || it.Name != "x" {
		t.Fatalf("picked = %+v, %v", it, err)
	}

	err = q.PipelineTx(ctx, nil, func(pl *a.Pipeline) error {
		p := pl.Runtime()
		a.WrapPipeline(p).Touch("rolled-back", 1).AssertRows(1)
		p.If(a.WrapPipeline(p).GetItem(2).Found(), func(arm *runtime.Pipeline) { arm.Abort(errStop) })
		return nil
	})
	if !errors.Is(err, errStop) {
		t.Fatalf("err = %v, want the Abort error", err)
	}
	if it, err := q.GetItem(ctx, 1); err != nil || it.Name != "x" {
		t.Fatalf("an aborted pipeline committed: %+v, %v", it, err)
	}

	for name, p := range map[string]*runtime.Pipeline{"nil": nil, "zero": new(runtime.Pipeline)} {
		for what, call := range map[string]func(){
			"If":    func() { p.If(runtime.PipelineCond{}, func(*runtime.Pipeline) {}) },
			"Try":   func() { p.Try(func(*runtime.Pipeline) {}) },
			"Abort": func() { p.Abort(errStop) },
		} {
			func() {
				defer func() {
					if r, _ := recover().(string); !strings.Contains(r, "on a nil or zero *runtime.Pipeline") || !strings.Contains(r, what) {
						t.Errorf("%s handle, %s: recovered %q", name, what, r)
					}
				}()
				call()
			}()
		}
	}
}

// Try blocks through the shared handle and a generated one: the block that failed is undone, its alternative
// runs, and what comes after can ask which it was.
func TestSharedPipelineHandleTry(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	q := a.New(openItems(t))
	defer q.Close()
	errStop := errors.New("stop")

	var shared *runtime.Try[*runtime.Pipeline]
	var generated *runtime.Try[*a.Pipeline]
	var onCommit, onRollback *runtime.ExecFuture
	err := q.PipelineTx(ctx, nil, func(pl *a.Pipeline) error {
		shared = pl.Runtime().Try(func(p *runtime.Pipeline) {
			a.WrapPipeline(p).Touch("undone", 1)
			p.Abort(errStop)
		}).Else(func(p *runtime.Pipeline) { a.WrapPipeline(p).Touch("instead", 2) }).Label("shared")
		generated = pl.Try(func(p *a.Pipeline) { p.Touch("kept", 1).AssertRows(1) })
		pl.If(generated.Committed().And(shared.RolledBack()), func(p *a.Pipeline) { onCommit = p.Touch("both", 3) })
		pl.If(shared.Committed().Or(generated.RolledBack()), func(p *a.Pipeline) { onRollback = p.Touch("never", 3) })
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var rb *runtime.RolledBackError
	if err := shared.Err(); !errors.As(err, &rb) || rb.Label != "shared" || !errors.Is(err, errStop) || !errors.Is(err, runtime.ErrRolledBack) {
		t.Errorf("the shared block: %v", err)
	}
	if err := generated.Err(); err != nil {
		t.Errorf("the generated block: %v", err)
	}
	if _, err := onCommit.RowsAffected(); err != nil {
		t.Errorf("on the outcomes: %v", err)
	}
	if _, err := onRollback.RowsAffected(); !errors.Is(err, runtime.ErrBranchNotTaken) {
		t.Errorf("on the other outcomes: %v", err)
	}
	for id, want := range map[int64]string{1: "kept", 2: "instead", 3: "both"} {
		if it, err := q.GetItem(ctx, id); err != nil || it.Name != want {
			t.Errorf("item %d = %+v, %v, want %q", id, it, err, want)
		}
	}
}
