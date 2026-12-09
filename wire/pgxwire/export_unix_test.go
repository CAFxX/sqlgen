//go:build unix

package pgxwire

import (
	"net"
	"testing"
	"time"
)

// AwaitReadable waits until c's socket has something to read, an end of stream or an error.
func AwaitReadable(t *testing.T, c net.Conn) {
	t.Helper()
	rc := socketOf(c)
	if err := c.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	defer c.SetReadDeadline(time.Time{})
	if err := rc.Read(func(fd uintptr) bool { // false: wait until the socket is readable, and look again
		st, _ := peekFD(fd)
		return st != socketQuiet
	}); err != nil {
		t.Fatal(err)
	}
}
