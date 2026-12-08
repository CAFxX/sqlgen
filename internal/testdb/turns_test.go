package testdb

import (
	"net"
	"testing"
)

// farEnd is the server's side of a counted connection: each Read says it has reached it, then returns what the
// test sends.
type farEnd struct {
	net.Conn
	reading chan struct{}
	answers chan string
}

func (f farEnd) Read(p []byte) (int, error) {
	f.reading <- struct{}{}
	return copy(p, <-f.answers), nil
}

func (farEnd) Write(p []byte) (int, error) { return len(p), nil }

// A turn is counted by the time its answer is in the driver's hands, whenever the driver asked for it: pgx,
// when a Write takes over 15ms (a loaded machine), reads in the background, so the Read that gets an answer
// may be waiting before the request is written.
func TestCountTurns(t *testing.T) {
	t.Parallel()
	far := farEnd{reading: make(chan struct{}), answers: make(chan string)}
	turns := 0
	c := CountTurns(far, func() { turns++ })

	done := make(chan error)
	post := func() { // a Read that is waiting for the server
		go func() {
			_, err := c.Read(make([]byte, 1))
			done <- err
		}()
		<-far.reading
	}
	for i, x := range []struct {
		name    string
		posted  bool     // the Read is waiting before the request is written
		writes  int      // messages sent back to back
		answers []string // what each Read of the exchange brings
		turns   int
	}{
		{name: "request, answer", writes: 1, answers: []string{"a"}, turns: 1},
		{name: "read ahead of the request", posted: true, writes: 1, answers: []string{"a"}, turns: 1},
		{name: "answer in pieces", writes: 1, answers: []string{"a", "b", "c"}, turns: 1},
		{name: "read ahead, answer in pieces", posted: true, writes: 1, answers: []string{"a", "b"}, turns: 1},
		{name: "pipelined requests", writes: 3, answers: []string{"a"}, turns: 1},
		{name: "a read that brings nothing", writes: 1, answers: []string{"", "a"}, turns: 1},
		{name: "unasked bytes", answers: []string{"a"}},
	} {
		before := turns
		if x.posted {
			post()
		}
		for range x.writes {
			if _, err := c.Write([]byte("q")); err != nil {
				t.Fatal(err)
			}
		}
		for j, a := range x.answers {
			if j > 0 || !x.posted {
				post()
			}
			far.answers <- a
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		if got := turns - before; got != x.turns {
			t.Errorf("exchange %d (%s): %d turns, want %d", i, x.name, got, x.turns)
		}
	}
}
