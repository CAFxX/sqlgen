package integration

// What only a real engine can say about the handles of package sqlgen (sqlgen.Open: DB, Tx): the network
// round trips they cost over the wire drivers, and what the real drivers report when the answer to a COMMIT is
// lost. Their behaviour otherwise is the generated API's, which the hermetic tests of genrt compare with
// theirs on mock lanes.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/wire/mysqlwire"
	"github.com/CAFxX/sqlgen/wire/pgxwire"
)

// hFixture is a table of a test's own and the statement on it, registered as generated code registers it.
type hFixture struct {
	table string
	add   *genrt.QueryDescriptor
}

// hRows is the number of rows of the fixture: every case that writes has its own.
const hRows = 16

func newHandleFixture(t *testing.T, e engine, db *sql.DB) hFixture {
	t.Helper()
	f := hFixture{table: makeTable(t, db, "sg_handle", "CREATE TABLE %s (id BIGINT PRIMARY KEY, n BIGINT NOT NULL)")}
	kind, ph := genrt.EnginePostgres, "$1"
	switch e.family {
	case famMySQL, famTiDB:
		kind, ph = genrt.EngineMySQL, "?"
	case famMariaDB:
		kind, ph = genrt.EngineMariaDB, "?"
	case famCockroach:
		kind = genrt.EngineCockroachDB
	}
	// gated (after an assertion, on the MySQL flavor) as a generated UPDATE is: WHERE (<gates>) AND (<its condition>)
	before := "UPDATE " + f.table + " SET n = n + 1 WHERE "
	f.add = genrt.RegisterDescriptor(kind, &genrt.QueryDescriptor{
		Name: "Add", StmtVerb: genrt.VerbUpdate, StaticSQL: before + "id = " + ph,
		Segments: []string{before, "id = ", "", ""},
		Slots: []genrt.Slot{
			{Kind: genrt.SlotBranchGuardOpen}, {Kind: genrt.SlotScalar}, {Kind: genrt.SlotBranchGuardClose},
		},
	})
	rows := make([]string, hRows)
	for i := range rows {
		rows[i] = fmt.Sprintf("(%d, 0)", i+1)
	}
	mustExec(t, db, "INSERT INTO "+f.table+" (id, n) VALUES "+strings.Join(rows, ", "))
	return f
}

// queue queues "add one to row id" on p.
func (f hFixture) queue(p *sqlgen.Pipeline, id int) {
	args := genrt.AcquireArgsCap(1)
	*args = append(*args, id)
	rp := (*genrt.Pipeline)(p)
	rp.QueueExec(f.add.StmtID, f.add, genrt.RenderInput{}, genrt.MakeVariantKey(f.add.StmtID, 0, 0, 0), rp.Slot(f.add.StmtID), args, nil).AssertRows(1)
}

func (f hFixture) n(t *testing.T, db *sql.DB, id int) (n int64) {
	t.Helper()
	if err := db.QueryRow(fmt.Sprintf("SELECT n FROM %s WHERE id = %d", f.table, id)).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// hUse is one way to write rows through a handle, attempt being called once per attempt.
type hUse struct {
	name string
	run  func(ctx context.Context, d *sqlgen.DB, f hFixture, attempt func(), ids ...int) error
	// trips is the network round trips it costs on pgxwire once warm, for two rows; myTrips on mysqlwire, where it
	// differs (0: the same).
	trips, myTrips int64
}

var hUses = []hUse{
	{name: "Pipeline", trips: 1, run: func(ctx context.Context, d *sqlgen.DB, f hFixture, attempt func(), ids ...int) error {
		return d.Pipeline(ctx, func(p *sqlgen.Pipeline) error {
			attempt()
			for _, id := range ids {
				f.queue(p, id)
			}
			return nil
		})
	}},
	{name: "PipelineTx", trips: 1, run: func(ctx context.Context, d *sqlgen.DB, f hFixture, attempt func(), ids ...int) error {
		return d.PipelineTx(ctx, func(p *sqlgen.Pipeline) error {
			attempt()
			for _, id := range ids {
				f.queue(p, id)
			}
			return nil
		}, scopeRetry)
	}},
	// the batch, which carries the BEGIN on pgxwire, and the COMMIT; mysqlwire sends START TRANSACTION on its own
	{name: "InTx", trips: 2, myTrips: 3, run: func(ctx context.Context, d *sqlgen.DB, f hFixture, attempt func(), ids ...int) error {
		return d.InTx(ctx, func(tx *sqlgen.Tx) error {
			attempt()
			return tx.Run(ctx, func(p *sqlgen.Pipeline) {
				for _, id := range ids {
					f.queue(p, id)
				}
			})
		}, scopeRetry)
	}},
	// the BEGIN and the SAVEPOINT travel with the batch on pgxwire; the COMMIT covers its release
	{name: "InTx nested", trips: 2, myTrips: 3, run: func(ctx context.Context, d *sqlgen.DB, f hFixture, attempt func(), ids ...int) error {
		return d.InTx(ctx, func(tx *sqlgen.Tx) error {
			attempt()
			return tx.InTx(ctx, func(in *sqlgen.Tx) error {
				return in.Run(ctx, func(p *sqlgen.Pipeline) {
					for _, id := range ids {
						f.queue(p, id)
					}
				})
			})
		}, scopeRetry)
	}},
}

// lossyConn loses the answer to a COMMIT: once armed, the next write that carries one is delivered and the
// stream is then closed for writing, so the server executes everything it was sent before it sees the end, and
// what it answers is discarded. The driver may be reading while that write is in progress (pgconn starts a
// background reader when a write takes over 15ms, as this one does): every read that ends after the write began
// fails, so no byte of the answer reaches it, whoever wins the race for the socket.
type lossyConn struct {
	net.Conn
	armed *atomic.Bool // shared by the pool: the next COMMIT on any connection is lost
	lost  *atomic.Bool // this connection's: its COMMIT was sent
}

func newLossyConn(c net.Conn, armed *atomic.Bool) lossyConn {
	return lossyConn{c, armed, new(atomic.Bool)}
}

func (c lossyConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if c.lost.Load() {
		// The connection was idle when the COMMIT was sent: whatever arrives after it belongs to its answer.
		return 0, errors.New("lossyConn: the answer to the COMMIT is lost")
	}
	return n, err
}

// commitWord finds a COMMIT statement, not the @@autocommit that a mysqlwire batch in a transaction reads.
var commitWord = regexp.MustCompile(`(?i)\bcommit\b`)

func (c lossyConn) Write(p []byte) (int, error) {
	if !c.armed.Load() || !commitWord.Match(p) || !c.armed.CompareAndSwap(true, false) {
		return c.Conn.Write(p)
	}
	c.lost.Store(true)
	n, err := c.Conn.Write(p)
	if err != nil {
		return n, err
	}
	if err := c.Conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
		return n, err
	}
	if err := c.Conn.SetReadDeadline(time.Now().Add(30 * time.Second)); err != nil {
		return n, err
	}
	_, err = io.Copy(io.Discard, c.Conn) // returns once the server, done, closed its side
	return n, err
}

func openLossy(t *testing.T, e engine, wire bool) (*sql.DB, *atomic.Bool) {
	t.Helper()
	armed := new(atomic.Bool)
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return newLossyConn(c, armed), nil
	}
	var db *sql.DB
	if e.isPG() {
		cfg, err := pgx.ParseConfig(e.dsn)
		if err != nil {
			t.Fatal(err)
		}
		cfg.DialFunc = dial
		cfg.TLSConfig, cfg.Fallbacks = nil, nil // the COMMIT must be readable on the wire
		if wire {
			db = sql.OpenDB(pgxwire.Connector(cfg))
		} else {
			db = sql.OpenDB(stdlib.GetConnector(*cfg))
		}
	} else {
		cfg, err := mysql.ParseDSN(e.dsn)
		if err != nil {
			t.Fatal(err)
		}
		name := uniqueName("sqlgenlossy")
		mysql.RegisterDialContext(name, func(ctx context.Context, addr string) (net.Conn, error) { return dial(ctx, "tcp", addr) })
		t.Cleanup(func() { mysql.DeregisterDialContext(name) })
		cfg.Net = name
		connector, err := mysql.NewConnector(cfg)
		if wire {
			connector, err = mysqlwire.Connector(cfg)
		}
		if err != nil {
			t.Fatal(err)
		}
		db = sql.OpenDB(connector)
	}
	db.SetMaxOpenConns(2)
	t.Cleanup(func() { _ = db.Close() })
	return db, armed
}

// handleContext bounds what t does from now on: made by a parallel subtest once it runs, since it may wait a
// long time for its turn.
func handleContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func TestRealEngineHandles(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, plain *sql.DB) {
		t.Parallel() // the table and the pools are its own
		f := newHandleFixture(t, e, plain)

		t.Run("round trips", func(t *testing.T) {
			t.Parallel()
			ctx := handleContext(t)
			db, turns := crossOpen(t, e, true)
			d := sqlgen.Open(db)
			t.Cleanup(func() { _ = d.Close() })
			for _, u := range hUses {
				var err error
				var cost int64
				for range 2 { // the second time is warm
					cost = measure(t, db, turns, func() { err = u.run(ctx, d, f, func() {}, 1, 2) })
					if err != nil {
						t.Fatalf("%s: %v", u.name, err)
					}
				}
				want := u.trips
				if !e.isPG() && u.myTrips != 0 {
					want = u.myTrips
				}
				if cost != want {
					t.Errorf("%s: %d network round trips, want %d", u.name, cost, want)
				}
			}
			if st := d.CacheStats(); st.WirePipelines == 0 {
				t.Errorf("stats %+v", st)
			}
		})

		// A COMMIT whose answer is lost leaves the outcome unknown: the real driver's error is returned, marked
		// ErrCommitOutcomeUnknown, and the work is never run again, although a retry policy is set.
		for i, wire := range []bool{false, true} {
			t.Run(fmt.Sprintf("lost COMMIT, wire %v", wire), func(t *testing.T) {
				t.Parallel()
				ctx := handleContext(t)
				db, armed := openLossy(t, e, wire)
				d := sqlgen.Open(db)
				t.Cleanup(func() { _ = d.Close() })
				for j, u := range hUses {
					id := 3 + i*len(hUses) + j
					attempts := 0
					err := u.run(ctx, d, f, func() { attempts++; armed.Store(true) }, id)
					if !errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) || attempts != 1 || armed.Load() {
						t.Errorf("%s: err = %v (%T) after %d attempts, COMMIT seen: %v", u.name, err, errors.Unwrap(err), attempts, !armed.Load())
					}
					// the single-node engines had executed the COMMIT; a distributed one may have abandoned it
					singleNode := e.family == famPostgres || e.family == famMySQL || e.family == famMariaDB
					if n := f.n(t, plain, id); n != 1 && (singleNode || n != 0) {
						t.Errorf("%s: row %d = %d", u.name, id, n)
					}
				}
			})
		}
	})
}

// TestLossyConnLosesTheAnswer pins that the answer to the lost COMMIT never reaches a read that was waiting on the
// socket when the COMMIT was written, as pgconn's background reader does during a slow write: the socket serves
// one read at a time, so the waiting read, not the write's drain, is first to see the answer (CI, 2026-12-09).
func TestLossyConnLosesTheAnswer(t *testing.T) {
	t.Parallel()
	sock := &fakeSocket{reading: make(chan struct{}), answer: make(chan []byte, 1)}
	armed := new(atomic.Bool)
	armed.Store(true)
	c := newLossyConn(sock, armed)
	read := make(chan []byte)
	go func() {
		buf := make([]byte, 64)
		n, _ := c.Read(buf)
		read <- buf[:n]
	}()
	<-sock.reading
	if _, err := c.Write([]byte("COMMIT")); err != nil {
		t.Fatal(err)
	}
	if got := <-read; len(got) > 0 {
		t.Errorf("the waiting read got the answer to the lost COMMIT: %q", got)
	}
	if armed.Load() {
		t.Error("the COMMIT did not disarm the connection")
	}
}

// fakeSocket answers what is written to it, and ends its stream once closed for writing. Like a socket it
// serves one read at a time: reading is closed once a read holds the socket and waits for data.
type fakeSocket struct {
	net.Conn // the methods not overridden here are never called
	mu       sync.Mutex
	reading  chan struct{}
	once     sync.Once
	answer   chan []byte
}

func (s *fakeSocket) Read(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.once.Do(func() { close(s.reading) })
	b, ok := <-s.answer
	if !ok {
		return 0, io.EOF
	}
	return copy(p, b), nil
}

func (s *fakeSocket) Write(p []byte) (int, error) {
	s.answer <- []byte("answer to " + string(p))
	return len(p), nil
}

func (s *fakeSocket) CloseWrite() error               { close(s.answer); return nil }
func (s *fakeSocket) SetReadDeadline(time.Time) error { return nil }
