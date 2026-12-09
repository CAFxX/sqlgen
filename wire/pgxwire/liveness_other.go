//go:build !unix

package pgxwire

import "syscall"

// peekSocket cannot look at a socket on this platform: pgx's rule applies (decideReuse).
func peekSocket(syscall.RawConn) (socketState, byte) { return socketUnknown, 0 }
