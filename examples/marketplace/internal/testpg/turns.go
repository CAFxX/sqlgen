package testpg

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/wire/pgxwire"
)

// Turns counts the network round trips of a pool: each is an answer to what was written to the
// server. Count is those that run statements. Two kinds are counted apart, because they depend on
// what a connection did before and on how long it sat idle, not on the operation measured: Setups,
// the turns that only prepare or describe statements, and Pings, the driver's check of a connection
// that sat idle for over a second. Repeated tells when a setup was not the first of its statement
// on its connection, which a warm pool never does. Connecting is not counted.
//
// It also keeps what each transaction sent (a statement outside one is a transaction of its own),
// so that the work of one client of a shared pool can be told apart by what it names.
type Turns struct {
	mu       sync.Mutex
	n        int64
	setups   int64
	pings    int64
	repeated []string
	ended    []transaction
	more     chan struct{} // closed when a transaction ends, if someone is waiting for one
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

// Setups is the number of turns that prepared or described statements without running any.
func (t *Turns) Setups() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.setups
}

// Pings is the number of the driver's checks of idle connections.
func (t *Turns) Pings() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.pings
}

// Repeated is the statements (as far as 60 bytes of their text tell) that were prepared or
// described again on a connection that had done so already: a cache that did not hit.
func (t *Turns) Repeated() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.repeated)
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

// Await returns, once a transaction ended since mark has sent all of the words, the turns of the
// first that did.
func (t *Turns) Await(tb testing.TB, mark int, words ...string) int64 {
	tb.Helper()
	expired := time.After(awaited)
	for {
		t.mu.Lock()
		for ; mark < len(t.ended); mark++ {
			if tx := t.ended[mark]; tx.names(words...) {
				t.mu.Unlock()
				return tx.turns // copied under the lock: a connection appends to t.ended meanwhile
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

	mu       sync.Mutex // pgx may read while it writes
	asked    []byte     // written since the last answer
	tx       transaction
	tail     []byte              // the last bytes read
	prepared map[string]struct{} // the statements set up on this connection
}

// NetConn returns the connection c counts (pgxwire looks at its socket, see pgxwire.Connector).
func (c *turnConn) NetConn() net.Conn { return c.Conn }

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
	kind, parsed := classify(c.asked)
	if kind == runs {
		c.tx.turns++
		c.tx.sent = append(c.tx.sent, c.asked...)
	}
	c.asked = c.asked[:0]
	c.tail = append(c.tail, p[max(0, n-len(readyIdle)):n]...)
	c.tail = c.tail[max(0, len(c.tail)-len(readyIdle)):]
	ends := c.tx.turns > 0 && bytes.Equal(c.tail, readyIdle)

	c.t.mu.Lock()
	defer c.t.mu.Unlock()
	switch kind {
	case runs:
		c.t.n++
	case pings:
		c.t.pings++
	case sets:
		c.t.setups++
		for _, query := range parsed {
			if _, again := c.prepared[query]; again {
				c.t.repeated = append(c.t.repeated, query[:min(len(query), 60)])
			}
			if c.prepared == nil {
				c.prepared = make(map[string]struct{})
			}
			c.prepared[query] = struct{}{}
		}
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

// kind is what a turn does.
type kind int

const (
	other kind = iota // connecting, authenticating, closing
	runs              // runs a statement
	sets              // prepares or describes statements, runs none
	pings             // the driver's check of an idle connection
)

// classify tells what the messages sent do, and the texts of the statements they parse.
func classify(sent []byte) (k kind, parsed []string) {
	// each message is its type, its length (itself included) and its body; the messages that open
	// a connection have no type, and begin with the first byte of their length, 0
	for len(sent) >= 5 && sent[0] != 0 {
		end := min(len(sent), 1+int(binary.BigEndian.Uint32(sent[1:5])))
		body := sent[5:max(end, 5)]
		switch sent[0] {
		case 'E':
			return runs, nil
		case 'Q':
			if string(body) != "-- ping\x00" {
				return runs, nil
			}
			k = pings
		case 'P': // name, query, parameter types
			_, rest, _ := bytes.Cut(body, []byte{0})
			query, _, _ := bytes.Cut(rest, []byte{0})
			parsed = append(parsed, string(query))
			k = sets
		case 'D', 'C': // describe, close
			k = sets
		}
		sent = sent[max(end, 5):]
	}
	return k, parsed
}

// noRepeats fails tb unless every statement was set up once per connection: preparing and
// describing never add a round trip to a statement that was used before on the connection.
func (t *Turns) noRepeats(tb testing.TB) {
	tb.Cleanup(func() {
		if again := t.Repeated(); len(again) > 0 {
			tb.Errorf("testpg: set up again on a connection that had set them up: %q", again)
		}
	})
}

// count has the connections of cfg tell t their turns. The connections are read in the clear: a
// configuration that may encrypt them is refused, where it would count nothing.
func (t *Turns) count(cfg *pgconn.Config) error {
	encrypted := cfg.TLSConfig != nil
	for _, fallback := range cfg.Fallbacks {
		encrypted = encrypted || fallback.TLSConfig != nil
	}
	if encrypted {
		return errors.New("testpg: turns are counted in the clear: the DSN needs sslmode=disable")
	}
	cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return &turnConn{Conn: c, t: t}, nil
	}
	return nil
}

// OpenCounting returns a pool for role opened as a deployment opens it, whose turns are counted:
// pgxwire.OpenDBConfig (pgxwire.OpenDB is it, over the parsed DSN) with its defaults: its pool
// size, and its check of a reused connection (a ping only after a minute idle).
func (d *DB) OpenCounting(tb testing.TB, role string) (*sql.DB, *Turns) {
	tb.Helper()
	cfg, err := pgx.ParseConfig(d.DSN(role))
	if err != nil {
		tb.Fatal(err)
	}
	turns := new(Turns)
	if err := turns.count(&cfg.Config); err != nil {
		tb.Fatal(err)
	}
	db := pgxwire.OpenDBConfig(cfg)
	tb.Cleanup(func() { db.Close() })
	turns.noRepeats(tb)
	return db, turns
}

// DeployCounting returns a pool of dsn opened as a deploy job opens one (bootstrap.Migrate:
// sql.Open("pgx"), pgx's own driver with its defaults), whose turns are counted.
func DeployCounting(tb testing.TB, dsn string) (*sql.DB, *Turns) {
	tb.Helper()
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		tb.Fatal(err)
	}
	turns := new(Turns)
	if err := turns.count(&cfg.Config); err != nil {
		tb.Fatal(err)
	}
	db := stdlib.OpenDB(*cfg)
	tb.Cleanup(func() { db.Close() })
	turns.noRepeats(tb)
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
	if err := turns.count(&cfg.ConnConfig.Config); err != nil {
		tb.Fatal(err)
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(pool.Close)
	turns.noRepeats(tb)
	return pool, turns
}
