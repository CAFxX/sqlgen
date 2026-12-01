package runtime

import (
	"errors"
	"iter"
	"slices"
	"testing"
)

// seqOf yields the rows in order and, when failAt >= 0, an error after failAt rows.
func seqOf(rows []int, failAt int, failure error) iter.Seq2[int, error] {
	return func(yield func(int, error) bool) {
		for i, r := range rows {
			if i == failAt {
				yield(0, failure)
				return
			}
			if !yield(r, nil) {
				return
			}
		}
		if failAt >= len(rows) && failure != nil {
			yield(0, failure)
		}
	}
}

func TestAppendTo(t *testing.T) {
	boom := errors.New("boom")
	rows := []int{1, 2, 3, 4}

	// AppendTo(nil, seq) gathers every row into a new slice.
	got, err := AppendTo(nil, seqOf(rows, -1, nil))
	if err != nil || !slices.Equal(got, rows) {
		t.Fatalf("AppendTo(nil, rows) = %v, %v", got, err)
	}
	if got, err := AppendTo(nil, seqOf(nil, -1, nil)); err != nil || got != nil || len(got) != 0 {
		t.Fatalf("AppendTo(nil, no rows) = %#v, %v; want a nil slice and no error", got, err)
	}
	if got, err := AppendTo(nil, seqOf(rows, 2, boom)); !errors.Is(err, boom) || got != nil {
		t.Fatalf("AppendTo(nil, failing seq) = %v, %v; want nil and the error", got, err)
	}

	// AppendTo keeps the caller's data and appends after it.
	dst := make([]int, 2, 16)
	dst[0], dst[1] = 10, 20
	out, err := AppendTo(dst, seqOf(rows, -1, nil))
	if err != nil || !slices.Equal(out, []int{10, 20, 1, 2, 3, 4}) {
		t.Fatalf("AppendTo = %v, %v", out, err)
	}
	if &out[0] != &dst[0] {
		t.Fatal("AppendTo with enough capacity must reuse dst's array")
	}
	// ... and on error returns dst exactly as passed (same length, caller data intact), never a partial append.
	out, err = AppendTo(dst, seqOf(rows, 2, boom))
	if !errors.Is(err, boom) || len(out) != 2 || out[0] != 10 || out[1] != 20 || &out[0] != &dst[0] {
		t.Fatalf("AppendTo on error = %v, %v; want dst unchanged and the error", out, err)
	}
	if out, err := AppendTo([]int(nil), seqOf(nil, -1, nil)); err != nil || out != nil {
		t.Fatalf("AppendTo(nil, no rows) = %#v, %v; want nil", out, err)
	}
	if out, err := AppendTo(dst, nil); !errors.Is(err, ErrNilArgument) || len(out) != 2 {
		t.Fatalf("AppendTo(nil seq) = %v, %v", out, err)
	}
}

// The helpers add nothing to the allocations of the append itself (the closure handed to the sequence stays
// on the stack when the sequence is a plain function).
func TestSeqHelpersAllocations(t *testing.T) {
	rows := make([]int, 64)
	seq := FromSlice(rows)
	dst := make([]int, 0, 128)
	if n := testing.AllocsPerRun(100, func() { dst, _ = AppendTo(dst[:0], seq) }); n != 0 {
		t.Errorf("AppendTo into a slice with capacity: %v allocs/op, want 0", n)
	}
	if n := testing.AllocsPerRun(100, func() { _, _ = AppendTo(nil, seq) }); n > 7 {
		t.Errorf("AppendTo(nil, 64 rows): %v allocs/op; want only the slice growth (<=7)", n)
	}
}

// If is the generated Pipeline.If for the runtime's own tests (the handle type is *Pipeline itself).
func (p *Pipeline) If(cond PipelineCond, fn func(*Pipeline)) *IfChain[*Pipeline] {
	return If(p, cond, fn, func(b *Pipeline) *Pipeline { return b })
}
