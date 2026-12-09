//go:build unix

package pgxwire

import (
	"errors"
	"syscall"
)

// peekSocket looks at what is waiting to be read on the socket rc, without blocking and without consuming it. It
// takes the socket's read lock: nothing may be reading the connection (checkReuse stops pgx's background reader
// first).
func peekSocket(rc syscall.RawConn) (st socketState, first byte) {
	if rc == nil {
		return socketUnknown, 0
	}
	// The callback runs once (it returns true): no waiting for the socket to become readable.
	if err := rc.Read(func(fd uintptr) bool {
		st, first = peekFD(fd)
		return true
	}); err != nil {
		return socketClosed, 0 // the descriptor is closed
	}
	return st, first
}

// peekFD is peekSocket on the descriptor of a socket. Go keeps its sockets non-blocking: the peek returns EAGAIN
// when there is nothing to read.
func peekFD(fd uintptr) (socketState, byte) {
	var b [1]byte
	n, _, err := syscall.Recvfrom(int(fd), b[:], syscall.MSG_PEEK)
	switch {
	case n > 0:
		return socketPending, b[0]
	case err == nil:
		return socketClosed, 0 // end of stream: the server closed its side
	case errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EWOULDBLOCK):
		return socketQuiet, 0
	case errors.Is(err, syscall.EINTR):
		return socketUnknown, 0
	}
	return socketClosed, 0 // a reset, a timeout, ...: the connection failed
}
