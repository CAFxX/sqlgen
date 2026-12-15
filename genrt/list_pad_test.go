package genrt

import (
	"math/bits"
	"math/rand/v2"
	"slices"
	"testing"
)

// PadLen keeps a list exact below two elements and from limit on, and otherwise sends it as the next power of
// two, capped at limit: never shorter, never twice as long, and never longer than the statement takes.
func TestPadLenProperties(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(11, 13))
	for range 20000 {
		limit := 1 + rng.IntN(70000)
		n := rng.IntN(limit + 100)
		p := PadLen(n, limit)
		switch {
		case n < 2 || n >= limit:
			if p != n {
				t.Fatalf("PadLen(%d, %d) = %d, want the list as it is", n, limit, p)
			}
		case p < n || p >= 2*n || p > limit:
			t.Fatalf("PadLen(%d, %d) = %d, want n <= p < 2n, p <= limit", n, limit, p)
		case p != limit && p&(p-1) != 0:
			t.Fatalf("PadLen(%d, %d) = %d, want a power of two or the limit", n, limit, p)
		}
		if n > 0 && PadLen(n-1, limit) > p {
			t.Fatalf("PadLen(%d, %d) = %d > PadLen(%d) = %d: not monotonic", n-1, limit, PadLen(n-1, limit), n, p)
		}
	}
}

// The point of padding: every length up to a limit is one of few shapes.
func TestPadLenShapesAreLogarithmic(t *testing.T) {
	t.Parallel()
	for _, limit := range []int{1, 2, 3, 64, 1000, PadListLimit, 16383, 65535} {
		shapes := map[int]bool{}
		for n := 1; n <= limit; n++ {
			shapes[PadLen(n, limit)] = true
		}
		if want := bits.Len(uint(limit)) + 1; len(shapes) > want {
			t.Errorf("limit %d: lengths 1..%d are %d shapes, want at most %d", limit, limit, len(shapes), want)
		}
	}
	if got := PadLen(PadListLimit+1, PadListLimit); got != PadListLimit+1 {
		t.Errorf("a list past PadListLimit is padded to %d", got)
	}
}

// PadArgs appends copies of the list's last element, and leaves what precedes the list alone.
// PastParamLimit is exact at each wire's parameter limit.
func TestPastParamLimit(t *testing.T) {
	t.Parallel()
	for dialect, limit := range map[Dialect]int{DialectQuestion: 32766, DialectDollar: 65535} {
		if PastParamLimit(dialect, limit) || !PastParamLimit(dialect, limit+1) {
			t.Errorf("PastParamLimit(%v, %d|%d) = %v|%v, want false|true", dialect, limit, limit+1,
				PastParamLimit(dialect, limit), PastParamLimit(dialect, limit+1))
		}
	}
}

func TestPadArgs(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		before []any // the arguments before the list
		list   []any
		limit  int
		want   []any // the list as sent
	}{
		{before: []any{"x"}, list: []any{1}, limit: 100, want: []any{1}},
		{list: []any{1, 2}, limit: 100, want: []any{1, 2}},
		{before: []any{"x"}, list: []any{1, 2, 3}, limit: 100, want: []any{1, 2, 3, 3}},
		{list: []any{nil, 5, nil}, limit: 100, want: []any{nil, 5, nil, nil}},
		{list: []any{1, 2, 3, 4, 5}, limit: 6, want: []any{1, 2, 3, 4, 5, 5}},
		{list: []any{1, 2, 3}, limit: 3, want: []any{1, 2, 3}},
	} {
		args := slices.Concat(c.before, c.list)
		PadArgs(&args, len(c.list), c.limit)
		if want := slices.Concat(c.before, c.want); !slices.Equal(args, want) {
			t.Errorf("PadArgs(%v, %d, %d) = %v, want %v",
				slices.Concat(c.before, c.list), len(c.list), c.limit, args, want)
		}
	}
}
