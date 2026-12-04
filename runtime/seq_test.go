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
	t.Parallel()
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
//
//sqlgen:serial testing.AllocsPerRun counts the allocations of the whole process (and panics in a parallel test)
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

func TestSeqAdapters(t *testing.T) {
	t.Parallel()
	raw := func(yield func(int) bool) {
		for _, v := range []int{1, 2, 3} {
			if !yield(v) {
				return
			}
		}
	}
	mapped := MapSeq2(FromSeq(raw), func(v int) (int, error) { return v * 10, nil })
	if got, err := AppendTo(nil, mapped); err != nil || !slices.Equal(got, []int{10, 20, 30}) {
		t.Fatalf("MapSeq2(FromSeq) = %v, %v", got, err)
	}
	// Every adapter stops when the consumer does.
	for range FromSeq(raw) {
		break
	}
	for range FromSlice([]int{1, 2}) {
		break
	}
	for range MapSeq2(FromSlice([]int{1, 2}), func(v int) (int, error) { return v, nil }) {
		break
	}
	// An upstream error and a mapping error end the sequence with that error.
	upstream := errors.New("upstream")
	failing := func(yield func(int, error) bool) { yield(0, upstream) }
	if _, err := AppendTo(nil, MapSeq2(failing, func(v int) (int, error) { return v, nil })); !errors.Is(err, upstream) {
		t.Fatalf("upstream error = %v", err)
	}
	mapErr := errors.New("map")
	if _, err := AppendTo(nil, MapSeq2(FromSlice([]int{1}), func(int) (int, error) { return 0, mapErr })); !errors.Is(err, mapErr) {
		t.Fatalf("mapping error = %v", err)
	}
}
