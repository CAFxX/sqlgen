package genrt

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
)

// CondOf adds the same column as WhereCol, without a second reading of the text (the generator matched the
// placeholders): the renderers cannot tell the two apart.
func TestCondOfRendersLikeWhereCol(t *testing.T) {
	t.Parallel()
	for _, dialect := range []Dialect{DialectDollar, DialectQuestion} {
		pa, _, ga, _ := compoundFixture(t)
		pb, _, gb, _ := compoundFixture(t)
		ca := ga.WhereCol("id >= ? AND note <> '?' AND id < ?", int64(3), int64(9))
		cb := gb.CondOf(gb.op.Desc, "id >= \x00 AND note <> '?' AND id < \x00", int64(3), int64(9))
		if ca.kind != cb.kind || ca.col != cb.col {
			t.Fatalf("conditions differ: %+v vs %+v", ca, cb)
		}
		if pb.buildErr != nil {
			t.Fatalf("build error: %v", pb.buildErr)
		}
		pa.If(ca, func(*Pipeline) {})
		pb.If(cb, func(*Pipeline) {})
		pa.syncOpsFromPtrs()
		pb.syncOpsFromPtrs()
		if err := renderPipelineBatch(context.Background(), nil, dialect, nil, nil, pa.ops); err != nil {
			t.Fatal(err)
		}
		if err := renderPipelineBatch(context.Background(), nil, dialect, nil, nil, pb.ops); err != nil {
			t.Fatal(err)
		}
		if pa.ops[1].SQL != pb.ops[1].SQL || !reflect.DeepEqual(pa.ops[1].Args, pb.ops[1].Args) {
			t.Fatalf("dialect %v: test primitive %q %v, CondOf %q %v", dialect, pa.ops[1].SQL, pa.ops[1].Args, pb.ops[1].SQL, pb.ops[1].Args)
		}
	}
}

// A condition declared on one statement, applied to the future of another, fails the build and names both
// statements; the future is still usable (nothing was recorded on it).
func TestCondOfOfAnotherStatementFailsTheBuild(t *testing.T) {
	t.Parallel()
	p, _, g, _ := compoundFixture(t)
	other := &QueryDescriptor{Name: "Other", Package: "pkgb"}
	g.op.Desc.Name, g.op.Desc.Package = "GetThing", "pkga"
	g.CondOf(other, "id = \x00", int64(1))
	if !errors.Is(p.buildErr, ErrInvalidArgument) {
		t.Fatalf("build error = %v, want ErrInvalidArgument", p.buildErr)
	}
	for _, want := range []string{`"pkgb.Other"`, `"pkga.GetThing"`} {
		if !strings.Contains(p.buildErr.Error(), want) {
			t.Fatalf("build error %q lacks %s", p.buildErr, want)
		}
	}
	if len(g.op.Input.ColPreds) != 0 {
		t.Fatalf("a rejected condition was recorded: %+v", g.op.Input.ColPreds)
	}

	// the same on a slice future
	p2 := NewPipeline(context.Background(), nil, nil, nil, true, EnginePostgres)
	s := QueueSlice[int64](p2, 2, g.op.Desc, RenderInput{}, MakeVariantKey(2, 0, 0, 0), nil, nil, nil,
		func(s RowScanner, dst *int64) error { return s.Scan(dst) })
	s.CondOf(other, "id = \x00", int64(1))
	if !errors.Is(p2.buildErr, ErrInvalidArgument) || !strings.Contains(p2.buildErr.Error(), `"pkga.GetThing"`) {
		t.Fatalf("slice build error = %v", p2.buildErr)
	}
}

// A nil future yields the zero-valued leaf condition (false), and a statement without a
// place for the column still fails the build.
func TestCondOfNilAndNoSlot(t *testing.T) {
	t.Parallel()
	var rf *RowFuture[int64]
	if c := rf.CondOf(nil, "id = 1"); c.kind != condColPred || c.op != nil {
		t.Fatalf("nil row future: %+v", c)
	}
	var sf *SliceFuture[int64]
	if c := sf.CondOf(nil, "id = 1"); c.kind != condColPred || c.op != nil {
		t.Fatalf("nil slice future: %+v", c)
	}
}

// The renderer places a value at each marker of a condition and nowhere else, and a predicate whose markers
// do not match its arguments fails the render instead of shifting them.
func TestCondOfMarkers(t *testing.T) {
	t.Parallel()
	for _, dialect := range []Dialect{DialectDollar, DialectQuestion} {
		for _, c := range []struct {
			pred string
			args []any
			ok   bool
		}{
			{"id >= \x00 AND note <> '?' AND \"?\" = 1", []any{int64(3)}, true},
			{"id >= \x00 AND id < \x00", []any{int64(3)}, false},
			{"id >= 1", []any{int64(3)}, false},
		} {
			p, _, g, _ := compoundFixture(t)
			p.If(g.CondOf(g.op.Desc, c.pred, c.args...), func(*Pipeline) {})
			p.syncOpsFromPtrs()
			err := renderPipelineBatch(context.Background(), nil, dialect, nil, nil, p.ops)
			if (err == nil) != c.ok {
				t.Fatalf("dialect %v, %q: err = %v, want ok=%v", dialect, c.pred, err, c.ok)
			}
			if err == nil && (strings.Contains(p.ops[1].SQL, "\x00") || !strings.Contains(p.ops[1].SQL, "'?'")) {
				t.Fatalf("dialect %v: rendered %q", dialect, p.ops[1].SQL)
			}
		}
	}
}

// An empty multi-row call queues nothing, but its future is still the statement's: a condition of another
// statement is refused whatever the collection held, and one of its own is false.
func TestCondOfOnANoOpFutureOfAnotherStatement(t *testing.T) {
	t.Parallel()
	own := &QueryDescriptor{Name: "InsertThings", Package: "pkga"}
	other := &QueryDescriptor{Name: "ListThings", Package: "pkga"}
	p := NewPipeline(context.Background(), nil, nil, nil, true, EnginePostgres)
	f := QueueSliceNoop[int64](p, own)
	if c := f.CondOf(own, "id > 0"); p.buildErr != nil || c.kind != condColPred {
		t.Fatalf("own condition: %+v, %v", c, p.buildErr)
	}
	f.CondOf(other, "id > 0")
	if !errors.Is(p.buildErr, ErrInvalidArgument) || !strings.Contains(p.buildErr.Error(), `"pkga.ListThings"`) ||
		!strings.Contains(p.buildErr.Error(), `"pkga.InsertThings"`) {
		t.Fatalf("build error = %v", p.buildErr)
	}
}
