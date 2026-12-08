package testpg

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/wire/pgxwire"
)

// Turns counts the network round trips of a pool that run statements: each is an answer to what
// was written to the server. Connecting, preparing or describing a statement and the driver's ping
// of an idle connection are not counted: they depend on what a connection did before and on how
// long it sat idle, not on the operation measured.
//
// It also keeps what each transaction sent (a statement outside one is a transaction of its own),
// so that the work of one client of a shared pool can be told apart by what it names.
type Turns struct {
	mu    sync.Mutex
	n     int64
	ended []transaction
	more  chan struct{} // closed when a transaction ends, if someone is waiting for one
}

type transaction struct {
	turns int64
	sent  []byte
}

// Count is the number of turns so far.
func (t *Turns) Count() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.n
}

// Mark is where the transactions that end from now on begin, for Naming and Await.
func (t *Turns) Mark() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.ended)
}

// Naming is the turns of the transactions ended since mark that sent any of the names.
func (t *Turns) Naming(mark int, names ...string) (turns int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, tx := range t.ended[mark:] {
		if slices.ContainsFunc(names, func(name string) bool { return tx.names(name) }) {
			turns += tx.turns
		}
	}
	return turns
}

func (tx transaction) names(words ...string) bool {
	for _, w := range words {
		if !bytes.Contains(tx.sent, []byte(w)) {
			return false
		}
	}
	return true
}

// awaited bounds Await: a failure, not a deadline a slow machine could meet.
const awaited = time.Minute

// Await returns once a transaction ended since mark has sent all of the words.
func (t *Turns) Await(tb testing.TB, mark int, words ...string) {
	tb.Helper()
	expired := time.After(awaited)
	for {
		t.mu.Lock()
		for ; mark < len(t.ended); mark++ {
			if t.ended[mark].names(words...) {
				t.mu.Unlock()
				return
			}
		}
		if t.more == nil {
			t.more = make(chan struct{})
		}
		more := t.more
		t.mu.Unlock()
		select {
		case <-more:
		case <-expired:
			tb.Fatalf("testpg: no transaction sent %q", words)
		}
	}
}

// turnConn is a connection that tells t its turns. It reads the frontend protocol, so the
// connection must not be encrypted.
type turnConn struct {
	net.Conn
	t *Turns

	mu    sync.Mutex // pgx may read while it writes
	asked []byte     // written since the last answer
	tx    transaction
	tail  []byte // the last bytes read
}

func (c *turnConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	c.asked = append(c.asked, p...)
	c.mu.Unlock()
	return c.Conn.Write(p)
}

// readyIdle is the message the server ends an answer with when no transaction is open:
// ReadyForQuery, status I.
var readyIdle = []byte{'Z', 0, 0, 0, 5, 'I'}

// Read counts the turn when the answer arrives, not when the read for it starts: pgx may be reading
// before the request is written (its background reader, when a Write takes over 15ms).
func (c *turnConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n == 0 {
		return n, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	counts := runs(c.asked)
	if counts {
		c.tx.turns++
		c.tx.sent = append(c.tx.sent, c.asked...)
	}
	c.asked = c.asked[:0]
	c.tail = append(c.tail, p[max(0, n-len(readyIdle)):n]...)
	c.tail = c.tail[max(0, len(c.tail)-len(readyIdle)):]
	ends := c.tx.turns > 0 && bytes.Equal(c.tail, readyIdle)

	c.t.mu.Lock()
	defer c.t.mu.Unlock()
	if counts {
		c.t.n++
	}
	if ends {
		c.t.ended = append(c.t.ended, c.tx)
		c.tx = transaction{}
		if c.t.more != nil {
			close(c.t.more)
			c.t.more = nil
		}
	}
	return n, err
}

// runs reports whether the messages sent run a statement: a Query other than the driver's ping, or
// an Execute.
func runs(sent []byte) bool {
	// each message is its type, its length (itself included) and its body; the messages that open
	// a connection have no type, and begin with the first byte of their length, 0
	for len(sent) >= 5 && sent[0] != 0 {
		end := min(len(sent), 1+int(binary.BigEndian.Uint32(sent[1:5])))
		switch sent[0] {
		case 'E':
			return true
		case 'Q':
			return string(sent[5:end]) != "-- ping\x00"
		}
		sent = sent[max(end, 5):]
	}
	return false
}

// count has the connections of cfg tell t their turns.
func (t *Turns) count(cfg *pgconn.Config) {
	cfg.TLSConfig, cfg.Fallbacks = nil, nil
	cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return &turnConn{Conn: c, t: t}, nil
	}
}

// OpenCounting returns a pool for role opened as a deployment opens it, whose turns are counted:
// pgxwire's connector (pgxwire.OpenDB is it, over the parsed DSN) with the defaults of
// database/sql and of pgx, the idle ping included.
func (d *DB) OpenCounting(tb testing.TB, role string) (*sql.DB, *Turns) {
	tb.Helper()
	cfg, err := pgx.ParseConfig(d.DSN(role))
	if err != nil {
		tb.Fatal(err)
	}
	turns := new(Turns)
	turns.count(&cfg.Config)
	db := sql.OpenDB(pgxwire.Connector(cfg))
	tb.Cleanup(func() { db.Close() })
	return db, turns
}

// PlatformCounting is Platform on an OpenCounting pool.
func (d *DB) PlatformCounting(tb testing.TB, role string) (*platform.DB, *Turns) {
	tb.Helper()
	db, turns := d.OpenCounting(tb, role)
	return wired(tb, db), turns
}

// PoolCounting is OpenCounting for a pool of pgx's own (DBOS's), with its defaults.
func (d *DB) PoolCounting(tb testing.TB, role string) (*pgxpool.Pool, *Turns) {
	tb.Helper()
	cfg, err := pgxpool.ParseConfig(d.DSN(role))
	if err != nil {
		tb.Fatal(err)
	}
	turns := new(Turns)
	turns.count(&cfg.ConnConfig.Config)
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(pool.Close)
	return pool, turns
}
