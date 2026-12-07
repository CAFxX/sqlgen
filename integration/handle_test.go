package integration

// What only a real engine can say about the handles of package runtime (runtime.Open: DB, Tx): the network
// round trips they cost over the wire drivers, and what the real drivers report when the answer to a COMMIT is
// lost. Their behaviour otherwise is the generated API's, which the hermetic tests of runtime/rt compare with
// theirs on mock lanes.

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen/mysqlwire"
	"github.com/CAFxX/sqlgen/pgxwire"
	"github.com/CAFxX/sqlgen/runtime"
	"github.com/CAFxX/sqlgen/runtime/rt"
)

// hFixture is a table of a test's own and the statement on it, registered as generated code registers it.
type hFixture struct {
	table string
	add   *rt.QueryDescriptor
}

// hRows is the number of rows of the fixture: every case that writes has its own.
const hRows = 16

func newHandleFixture(t *testing.T, e engine, db *sql.DB) hFixture {
	t.Helper()
	f := hFixture{table: makeTable(t, db, "sg_handle", "CREATE TABLE %s (id BIGINT PRIMARY KEY, n BIGINT NOT NULL)")}
	kind, ph := rt.EnginePostgres, "$1"
	switch e.family {
	case famMySQL, famTiDB:
		kind, ph = rt.EngineMySQL, "?"
	case famMariaDB:
		kind, ph = rt.EngineMariaDB, "?"
	case famCockroach:
		kind = rt.EngineCockroachDB
	}
	before := "UPDATE " + f.table + " SET n = n + 1 WHERE id = "
	f.add = rt.RegisterDescriptor(kind, &rt.QueryDescriptor{
		Name: "Add", StmtVerb: rt.VerbUpdate, StaticSQL: before + ph, Segments: []string{before, ""}, Slots: []rt.Slot{{Kind: rt.SlotScalar}},
	})
	rows := make([]string, hRows)
	for i := range rows {
		rows[i] = fmt.Sprintf("(%d, 0)", i+1)
	}
	mustExec(t, db, "INSERT INTO "+f.table+" (id, n) VALUES "+strings.Join(rows, ", "))
	return f
}

// queue queues "add one to row id" on p.
func (f hFixture) queue(p *runtime.Pipeline, id int) {
	args := rt.AcquireArgsCap(1)
	*args = append(*args, id)
	rp := (*rt.Pipeline)(p)
	rp.QueueExec(f.add.StmtID, f.add, rt.RenderInput{}, rt.MakeVariantKey(f.add.StmtID, 0, 0, 0), rp.Slot(f.add.StmtID), args, nil).AssertRows(1)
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
	run  func(ctx context.Context, d *runtime.DB, f hFixture, attempt func(), ids ...int) error
	// pgTrips and myTrips are the network round trips it costs on pgxwire and on mysqlwire once warm, for
	// two rows.
	pgTrips, myTrips int64
}

var hUses = []hUse{
	{name: "Pipeline", pgTrips: 1, myTrips: 1, run: func(ctx context.Context, d *runtime.DB, f hFixture, attempt func(), ids ...int) error {
		return d.Pipeline(ctx, func(p *runtime.Pipeline) error {
			attempt()
			for _, id := range ids {
				f.queue(p, id)
			}
			return nil
		})
	}},
	{name: "PipelineTx", pgTrips: 1, myTrips: 1, run: func(ctx context.Context, d *runtime.DB, f hFixture, attempt func(), ids ...int) error {
		return d.PipelineTx(ctx, func(p *runtime.Pipeline) error {
			attempt()
			for _, id := range ids {
				f.queue(p, id)
			}
			return nil
		}, scopeRetry)
	}},
	// BEGIN, the batch, COMMIT; mysqlwire runs a batch inside a transaction statement by statement
	{name: "InTx", pgTrips: 3, myTrips: 4, run: func(ctx context.Context, d *runtime.DB, f hFixture, attempt func(), ids ...int) error {
		return d.InTx(ctx, func(tx *runtime.Tx) error {
			attempt()
			return tx.Run(ctx, func(p *runtime.Pipeline) {
				for _, id := range ids {
					f.queue(p, id)
				}
			})
		}, scopeRetry)
	}},
	// the SAVEPOINT travels with the batch on pgxwire; the COMMIT covers its release
	{name: "InTx nested", pgTrips: 3, myTrips: 5, run: func(ctx context.Context, d *runtime.DB, f hFixture, attempt func(), ids ...int) error {
		return d.InTx(ctx, func(tx *runtime.Tx) error {
			attempt()
			return tx.InTx(ctx, func(in *runtime.Tx) error {
				return in.Run(ctx, func(p *runtime.Pipeline) {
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
// what it answers is discarded.
type lossyConn struct {
	net.Conn
	armed *atomic.Bool
}

func (c lossyConn) Write(p []byte) (int, error) {
	if !c.armed.Load() || !bytes.Contains(bytes.ToLower(p), []byte("commit")) || !c.armed.CompareAndSwap(true, false) {
		return c.Conn.Write(p)
	}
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
		return lossyConn{c, armed}, nil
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
			d := runtime.Open(db)
			t.Cleanup(func() { _ = d.Close() })
			for _, u := range hUses {
				var err error
				var cost int64
				// warm the third time: a statement promoted in a transaction is prepared once it ended, on a
				// connection of the pool, and on the other one by the next transaction that runs there
				for range 3 {
					cost = measure(t, db, turns, func() { err = u.run(ctx, d, f, func() {}, 1, 2) })
					if err != nil {
						t.Fatalf("%s: %v", u.name, err)
					}
				}
				want := u.myTrips
				if e.isPG() {
					want = u.pgTrips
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
				d := runtime.Open(db)
				t.Cleanup(func() { _ = d.Close() })
				for j, u := range hUses {
					id := 3 + i*len(hUses) + j
					attempts := 0
					err := u.run(ctx, d, f, func() { attempts++; armed.Store(true) }, id)
					if !errors.Is(err, runtime.ErrCommitOutcomeUnknown) || attempts != 1 || armed.Load() {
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
