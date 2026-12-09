package pgxwire

import (
	"math"
	"math/rand/v2"
	"testing"
	"time"
)

// The reuse decision, over random idle durations, bounds and socket states, against its specification (not its
// code): what a closed socket shows is never reused, a quiet one within the bound never costs a turn, pending data
// is never reused unchecked, an unknown socket is never checked less than pgx would, and the decision is monotonic
// in the idle duration.
func TestDecideReuseProperties(t *testing.T) {
	t.Parallel()
	seed := uint64(time.Now().UnixNano())
	t.Logf("seed %d", seed)
	r := rand.New(rand.NewPCG(seed, 0x1d1e))
	duration := func() time.Duration {
		switch r.IntN(4) {
		case 0:
			return 0
		case 1:
			return time.Duration(r.Int64N(int64(3 * time.Second))) // around pgx's second
		case 2:
			return time.Duration(r.Int64N(int64(3 * DefaultPingAfterIdle))) // around the default
		}
		return time.Duration(r.Int64()) // anything
	}
	states := []socketState{socketUnknown, socketQuiet, socketClosed, socketPending}
	for range 100_000 {
		st, first := states[r.IntN(len(states))], byte(r.IntN(256))
		idle, later, bound := duration(), duration(), duration()
		if later < idle {
			idle, later = later, idle
		}
		got := decideReuse(st, first, idle, bound)
		switch st {
		case socketClosed:
			if got != reuseNever {
				t.Fatalf("closed, idle %v, bound %v: %v", idle, bound, got)
			}
		case socketPending:
			if want := map[bool]reuse{true: reuseNever, false: reusePinged}[first == 'E']; got != want {
				t.Fatalf("pending %q: %v, want %v", first, got, want)
			}
		case socketQuiet:
			if want := map[bool]reuse{true: reusePinged, false: reuseAsIs}[idle > bound]; got != want {
				t.Fatalf("quiet, idle %v, bound %v: %v, want %v", idle, bound, got, want)
			}
		case socketUnknown:
			if idle > pgxPingAfterIdle && got != reusePinged {
				t.Fatalf("unknown, idle %v over pgx's second, bound %v: %v", idle, bound, got)
			}
			if idle > bound && got != reusePinged {
				t.Fatalf("unknown, idle %v over the bound %v: %v", idle, bound, got)
			}
			if got == reuseNever {
				t.Fatalf("unknown, idle %v: discarded", idle)
			}
		}
		// Waiting longer never makes a check cheaper.
		if got == reusePinged && decideReuse(st, first, later, bound) == reuseAsIs {
			t.Fatalf("%v: pinged after %v but not after %v (bound %v)", st, idle, later, bound)
		}
	}
}

// The boundaries of decideReuse, exhaustively over the socket states and the first bytes that matter.
func TestDecideReuseBoundaries(t *testing.T) {
	t.Parallel()
	const bound = DefaultPingAfterIdle
	for _, c := range []struct {
		st    socketState
		first byte
		idle  time.Duration
		want  reuse
	}{
		{socketQuiet, 0, 0, reuseAsIs},
		{socketQuiet, 0, pgxPingAfterIdle + 1, reuseAsIs}, // pgx would ping here
		{socketQuiet, 0, bound, reuseAsIs},
		{socketQuiet, 0, bound + 1, reusePinged},
		{socketQuiet, 0, math.MaxInt64, reusePinged},
		{socketUnknown, 0, pgxPingAfterIdle, reuseAsIs},
		{socketUnknown, 0, pgxPingAfterIdle + 1, reusePinged},
		{socketClosed, 0, 0, reuseNever},
		{socketPending, 'E', 0, reuseNever},
		{socketPending, 'N', 0, reusePinged},
		{socketPending, 'A', 0, reusePinged},
		{socketPending, 'S', 0, reusePinged},
	} {
		if got := decideReuse(c.st, c.first, c.idle, bound); got != c.want {
			t.Errorf("decideReuse(%v, %q, %v, %v) = %v, want %v", c.st, c.first, c.idle, bound, got, c.want)
		}
	}
	if got := decideReuse(socketUnknown, 0, 2*time.Millisecond, time.Millisecond); got != reusePinged {
		t.Errorf("unknown, over a bound under a second: %v", got)
	}
}
