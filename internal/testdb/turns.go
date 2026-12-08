package testdb

import (
	"net"
	"sync/atomic"
)

// CountTurns wraps a driver's connection to its server and calls turn once for every network turn on it: a
// Read from the socket that follows a Write, the client having sent something and then waiting for the server.
// Pipelined messages written back to back are one turn, however many statements they carry.
func CountTurns(c net.Conn, turn func()) net.Conn { return &turnConn{Conn: c, turn: turn} }

type turnConn struct {
	net.Conn
	turn  func()
	wrote atomic.Bool
}

func (c *turnConn) Write(p []byte) (int, error) {
	c.wrote.Store(true)
	return c.Conn.Write(p)
}

func (c *turnConn) Read(p []byte) (int, error) {
	if c.wrote.Swap(false) {
		c.turn()
	}
	return c.Conn.Read(p)
}
