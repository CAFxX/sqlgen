package runtime

import (
	"iter"

	"github.com/CAFxX/sqlgen/runtime/rt"
)

// FromSeq adapts an error-free iter.Seq[T] into an iter.Seq2[T, error].
func FromSeq[T any](seq iter.Seq[T]) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		for v := range seq {
			if !yield(v, nil) {
				return
			}
		}
	}
}

// FromSlice adapts a slice []T into an iter.Seq2[T, error].
func FromSlice[T any](items []T) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		for i := range items {
			if !yield(items[i], nil) {
				return
			}
		}
	}
}

// MapSeq2 transforms each element of seq using fn, propagating errors immediately.
func MapSeq2[In, Out any](seq iter.Seq2[In, error], fn func(In) (Out, error)) iter.Seq2[Out, error] {
	return func(yield func(Out, error) bool) {
		var zero Out
		for v, err := range seq {
			if err != nil {
				yield(zero, err)
				return
			}
			out, err := fn(v)
			if err != nil {
				yield(zero, err)
				return
			}
			if !yield(out, nil) {
				return
			}
		}
	}
}

// AppendTo appends every row of seq to dst and returns the extended slice: the usual append contract, so
// reuse a slice to avoid growing a new one per call (dst = dst[:0] keeps its capacity). It allocates
// nothing beyond what append itself grows. At the first error it returns (dst, err) with dst exactly as
// the caller passed it: the rows already read are not appended and the caller's data is never dropped
// (elements of dst past len(dst) may have been overwritten, as with any append that fits the capacity).
// A nil seq is ErrNilArgument. AppendTo(nil, seq) gathers every row into a new slice; an iteration that
// yields no rows returns a nil slice (test len(rows) == 0, not rows == nil).
func AppendTo[T any](dst []T, seq iter.Seq2[T, error]) ([]T, error) {
	if seq == nil {
		return dst, rt.ErrNilArgument
	}
	out := dst
	var failure error
	seq(func(v T, err error) bool {
		if err != nil {
			failure = err
			return false
		}
		out = append(out, v)
		return true
	})
	if failure != nil {
		return dst, failure
	}
	return out, nil
}
