package rt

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
	for _, dialect := range []Dialect{DialectDollar, DialectQuestion} {
		pa, _, ga, _ := compoundFixture(t)
		pb, _, gb, _ := compoundFixture(t)
		ca := ga.WhereCol("id >= ? AND note <> '?' AND id < ?", int64(3), int64(9))
		cb := gb.CondOf(gb.op.Desc, "id >= ? AND note <> '?' AND id < ?", int64(3), int64(9))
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
		if err := renderPipelineBatch(context.Background(), nil, dialect, nil, pa.ops); err != nil {
			t.Fatal(err)
		}
		if err := renderPipelineBatch(context.Background(), nil, dialect, nil, pb.ops); err != nil {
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
	p, _, g, _ := compoundFixture(t)
	other := &QueryDescriptor{Name: "Other", Package: "pkgb"}
	g.op.Desc.Name, g.op.Desc.Package = "GetThing", "pkga"
	g.CondOf(other, "id = ?", int64(1))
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
	s.CondOf(other, "id = ?", int64(1))
	if !errors.Is(p2.buildErr, ErrInvalidArgument) || !strings.Contains(p2.buildErr.Error(), `"pkga.GetThing"`) {
		t.Fatalf("slice build error = %v", p2.buildErr)
	}
}

// A nil future yields the zero-valued leaf condition (false), and a statement without a
// place for the column still fails the build.
func TestCondOfNilAndNoSlot(t *testing.T) {
	var rf *RowFuture[int64]
	if c := rf.CondOf(nil, "id = 1"); c.kind != CondColPred || c.op != nil {
		t.Fatalf("nil row future: %+v", c)
	}
	var sf *SliceFuture[int64]
	if c := sf.CondOf(nil, "id = 1"); c.kind != CondColPred || c.op != nil {
		t.Fatalf("nil slice future: %+v", c)
	}
}

func TestPredPlaceholders(t *testing.T) {
	for _, c := range []struct {
		s    string
		want int // how many placeholders; each is the last '?' of a segment after the marker "|"
	}{
		{"a = |?", 1},
		{"a = '?' AND b = |?", 1},
		{`"?" = |? AND ` + "`?` = |?", 2},
		{"a = 'it''s ?' AND b = |?", 1},
		{"a = 1", 0},
	} {
		text := strings.ReplaceAll(c.s, "|", "")
		var want []int
		for i := 0; i < len(c.s); i++ {
			if c.s[i] == '|' {
				want = append(want, len(strings.ReplaceAll(c.s[:i], "|", "")))
			}
		}
		if got := PredPlaceholders(text); !reflect.DeepEqual(got, want) {
			t.Errorf("PredPlaceholders(%q) = %v, want %v", text, got, want)
		}
	}
}

// An empty multi-row call queues nothing, but its future is still the statement's: a condition of another
// statement is refused whatever the collection held, and one of its own is false.
func TestCondOfOnANoOpFutureOfAnotherStatement(t *testing.T) {
	own := &QueryDescriptor{Name: "InsertThings", Package: "pkga"}
	other := &QueryDescriptor{Name: "ListThings", Package: "pkga"}
	p := NewPipeline(context.Background(), nil, nil, nil, true, EnginePostgres)
	f := QueueSliceNoop[int64](p, own)
	if c := f.CondOf(own, "id > 0"); p.buildErr != nil || c.kind != CondColPred {
		t.Fatalf("own condition: %+v, %v", c, p.buildErr)
	}
	f.CondOf(other, "id > 0")
	if !errors.Is(p.buildErr, ErrInvalidArgument) || !strings.Contains(p.buildErr.Error(), `"pkga.ListThings"`) ||
		!strings.Contains(p.buildErr.Error(), `"pkga.InsertThings"`) {
		t.Fatalf("build error = %v", p.buildErr)
	}
}
