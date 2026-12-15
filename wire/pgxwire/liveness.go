package pgxwire

// The check of a pooled connection before database/sql hands it out again.
//
// pgx's stdlib driver pings (a network round trip) a connection unused for more than a second, and on the first reuse
// of every new one: a one-turn operation then costs two. pgxwire does not ping by default. Before a reuse it looks at
// the connection's socket without blocking and without writing (a peek, MSG_PEEK): a server that closed the connection
// (restart, pg_terminate_backend, idle_session_timeout, a proxy's idle timeout) has left an end of stream, a reset, or
// the FATAL ErrorResponse it sends before closing, and the connection is discarded before a request is written on it.
// database/sql then takes another connection (driver.ErrBadConn from ResetSession is retried), so no caller sees the
// failure.
//
// What a peek cannot see is a path that went dead without telling anyone: a NAT or load balancer that dropped the
// flow silently, a server host that lost power, a partition. The first request then goes out and fails or times out
// after it was sent (for a pipeline with a COMMIT: outcome unknown). pgx's ping cannot see that either for a
// connection unused for less than its one second; for a longer idle it costs the turn on every reuse. pgxwire keeps
// the ping for connections unused for longer than WithPingAfterIdle's bound (DefaultPingAfterIdle, one minute): the
// middleboxes that drop idle flows do so after minutes (Azure load balancer and NAT gateway: 4 minutes; AWS NAT
// gateway and NLB: 350 s; Google Cloud NAT: 20 minutes), so a connection used within the minute has not been dropped
// by them, and one unused for longer pays one turn, at most once a minute. Those are defaults: where a path is
// configured with a shorter idle timeout, WithPingAfterIdle should be set below it. The time counted is since the
// connection was last handed out, which is at least its idle time: a connection held longer is pinged too.
//
// When the socket cannot be looked at (a DialFunc whose net.Conn hides it, on Windows and the other platforms without
// the check), pgx's own rule applies: ping when unused for over a second (or the bound, if lower).

import (
	"context"
	"database/sql/driver"
	"errors"
	"net"
	"syscall"
	"time"
)

// DefaultPingAfterIdle is how long a pooled connection may go unused before it is pinged (one round trip) as it is
// handed out again, unless WithPingAfterIdle says otherwise.
const DefaultPingAfterIdle = time.Minute

// pgxPingAfterIdle is pgx's stdlib driver's bound, the one kept where the socket cannot be looked at.
const pgxPingAfterIdle = time.Second

// socketState is what a peek at the socket of an idle connection shows.
type socketState int8

const (
	socketUnknown socketState = iota // nothing to look at: a wrapper hides the socket, or no peek on this platform
	socketQuiet                      // nothing to read: the connection is as the last exchange left it
	socketClosed                     // end of stream, or an error (a reset, ...): the connection is gone
	socketPending                    // bytes the server sent while the connection was idle
)

// reuse is what is done with an idle connection before it is handed out again.
type reuse int8

const (
	reuseAsIs   reuse = iota // no turn
	reusePinged              // a ping first (a turn); its failure discards the connection
	reuseNever               // discard it: the server closed it
)

// errServerClosed is why a connection the server closed is discarded.
var errServerClosed = errors.New("pgxwire: the server closed the idle connection")

// decideReuse is what to do with a connection whose socket shows st (first: the first byte pending, if any) after it
// was unused for idle, pinging those unused for longer than pingAfter.
//
// Outside a statement a server sends nothing but asynchronous messages: NoticeResponse, ParameterStatus,
// NotificationResponse, and an ErrorResponse only as it terminates the session (FATAL), which it then closes. A
// pending 'E' is that; anything else may be a live connection's notice, which the ping makes pgx consume.
func decideReuse(st socketState, first byte, idle, pingAfter time.Duration) reuse {
	switch st {
	case socketClosed:
		return reuseNever
	case socketPending:
		if first == 'E' {
			return reuseNever
		}
		return reusePinged
	case socketUnknown:
		pingAfter = min(pingAfter, pgxPingAfterIdle)
	}
	if idle > pingAfter {
		return reusePinged
	}
	return reuseAsIs
}

// netConner is a net.Conn wrapper that hands out the connection it wraps (*tls.Conn, genrt.TurnCounter's).
type netConner interface{ NetConn() net.Conn }

// maxConnWrappers bounds the wrappers socketOf looks through.
const maxConnWrappers = 8

// socketOf is the socket under nc, looking through wrappers that hand out what they wrap (netConner); nil when one
// does not, or when there is no socket (net.Pipe).
func socketOf(nc net.Conn) syscall.RawConn {
	for range maxConnWrappers {
		if sc, ok := nc.(syscall.Conn); ok {
			rc, err := sc.SyscallConn()
			if err != nil {
				return nil
			}
			return rc
		}
		w, ok := nc.(netConner)
		if !ok {
			return nil
		}
		nc = w.NetConn()
	}
	return nil
}

// ResetSession runs as database/sql hands the connection out again: it discards (driver.ErrBadConn) a connection
// the server closed, pings one as decideReuse says, and then lets pgx's stdlib driver reset it (one left in a
// transaction is discarded). The connector turned stdlib's own ping off (Connector).
func (c *conn) ResetSession(ctx context.Context) error {
	if c.tx.open { // database/sql ends a transaction before it hands the connection out again: never seen
		c.tx = txState{}
		return driver.ErrBadConn
	}
	now := time.Now()
	idle := now.Sub(c.handedOut)
	if err := c.checkReuse(ctx, idle); err != nil {
		return driver.ErrBadConn
	}
	c.handedOut = now
	return c.Conn.ResetSession(ctx)
}

// checkReuse checks the connection, unused for idle, before it is used again (decideReuse).
func (c *conn) checkReuse(ctx context.Context, idle time.Duration) error {
	pg := c.Conn.Conn().PgConn()
	if pg.IsClosed() {
		return net.ErrClosed
	}
	// What pgx already read, and its background reader (started by a write that blocked), would be invisible to the
	// peek: SyncConn returns at once when there is neither (the rule), and otherwise pings until there is.
	if err := pg.SyncConn(ctx); err != nil {
		return err
	}
	st, first := peekSocket(c.socket)
	switch decideReuse(st, first, idle, c.pingAfterIdle) {
	case reuseNever:
		return errServerClosed
	case reusePinged:
		return pg.Ping(ctx)
	}
	return nil
}
