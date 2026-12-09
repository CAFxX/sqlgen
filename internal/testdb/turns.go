package testdb

import (
	"net"
	"sync/atomic"
)

// CountTurns wraps a driver's connection to its server and calls turn once for every network turn on it: the
// client sent something and then received the server's answer. Pipelined messages written back to back are one
// turn, however many statements they carry.
//
// The turn is counted when the answer arrives, never when the Read for it starts: a driver may have that Read
// waiting before it writes (pgx's background reader, started when a Write takes over 15ms).
func CountTurns(c net.Conn, turn func()) net.Conn { return &turnConn{Conn: c, turn: turn} }

type turnConn struct {
	net.Conn
	turn  func()
	wrote atomic.Bool
}

// NetConn returns the connection c counts (pgxwire looks at its socket, see pgxwire.Connector).
func (c *turnConn) NetConn() net.Conn { return c.Conn }

func (c *turnConn) Write(p []byte) (int, error) {
	c.wrote.Store(true)
	return c.Conn.Write(p)
}

func (c *turnConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 && c.wrote.Swap(false) {
		c.turn()
	}
	return n, err
}
