package integration

// Measures real network turns (testdb.CountTurns). The counter wraps the pgx connection's dial function, so it
// sees every byte the driver exchanges with the server and nothing else.

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/internal/integration/pgq"
	"github.com/CAFxX/sqlgen/internal/testdb"
	"github.com/CAFxX/sqlgen/wire/pgxwire"
)

// snoop counts the Writes carrying needle on the connections of the pools it is given to: tests use it to
// assert that a statement's text never went over the wire.
type snoop struct {
	needle []byte
	hits   atomic.Int64
}

func newSnoop(needle string) *snoop { return &snoop{needle: []byte(needle)} }

type snoopConn struct {
	net.Conn
	snoops []*snoop
}

// NetConn returns the connection c snoops on (pgxwire looks at its socket, see pgxwire.Connector).
func (c snoopConn) NetConn() net.Conn { return c.Conn }

func (c snoopConn) Write(p []byte) (int, error) {
	for _, s := range c.snoops {
		if bytes.Contains(p, s.needle) {
			s.hits.Add(1)
		}
	}
	return c.Conn.Write(p)
}

// countedConn counts c's turns in turns, each paying rtt, a simulated network round-trip time, and shows its
// Writes to snoops.
func countedConn(c net.Conn, turns *atomic.Int64, rtt time.Duration, snoops []*snoop) net.Conn {
	return snoopConn{snoops: snoops, Conn: testdb.CountTurns(c, func() {
		turns.Add(1)
		if rtt > 0 {
			time.Sleep(rtt)
		}
	})}
}

// countingDB opens dsn with a dialer that counts turns. wire selects pgxwire (single round-trip
// pipelines) or the plain pgx stdlib driver (the sequential baseline).
func countingDB(t testing.TB, dsn string, wire bool, snoops ...*snoop) (db *sql.DB, turns *atomic.Int64) {
	t.Helper()
	return countingDBWithRTT(t, dsn, wire, 0, snoops...)
}

// countingDBWithRTT is countingDB with a simulated network round-trip time added to every turn.
func countingDBWithRTT(t testing.TB, dsn string, wire bool, rtt time.Duration, snoops ...*snoop) (db *sql.DB, turns *atomic.Int64) {
	t.Helper()
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	turns = new(atomic.Int64)
	cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return countedConn(c, turns, rtt, snoops), nil
	}
	if wire {
		db = sql.OpenDB(pgxwire.Connector(cfg)) // as deployed: it pings only connections idle for a minute
	} else {
		// pgx's stdlib driver pings a pooled connection that was idle for more than a second before handing it
		// out again. That health check is a turn that has nothing to do with sqlgen; keep it out of the numbers.
		db = sql.OpenDB(stdlib.GetConnector(*cfg, stdlib.OptionShouldPing(
			func(context.Context, stdlib.ShouldPingParams) bool { return false })))
	}
	// Two connections kept idle, which measure warms. No limit on open ones: a statement run in a transaction is
	// then prepared before the run returns, never in the background, where it could add its turn to a later
	// measurement.
	db.SetMaxIdleConns(2)
	t.Cleanup(func() { _ = db.Close() })
	return db, turns
}

// measure returns the number of turns fn costs on established connections. It first runs a statement on each of
// the two a call may hold at once (its transaction's, and the one a statement is prepared on), counting what the
// test holds already, so that no measurement includes connection establishment (startup, authentication).
//
// It then takes those connections again without using them, until that costs no turn: when the last write was slow
// (a stalled CPU), pgx left its background reader blocked on the socket, and pgxwire's check of a reused connection
// pings to end it (pgconn.SyncConn, liveness.go). That check returns only once the reader stopped, so the ping, which
// belongs to whatever wrote last, is paid here rather than by fn.
func measure(t testing.TB, db *sql.DB, turns *atomic.Int64, fn func()) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	st := db.Stats()
	warm := max(1, 2-st.InUse)
	if st.MaxOpenConnections == 1 {
		warm = 1
	}
	conns := make([]*sql.Conn, warm)
	cycle := func(use func(c *sql.Conn)) {
		for i := range conns {
			var err error
			if conns[i], err = db.Conn(ctx); err != nil {
				t.Fatal(err)
			}
			use(conns[i])
		}
		// Returned in reverse: the next cycle, and then fn, get the connections the pool would have handed out anyway.
		for _, c := range slices.Backward(conns) {
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
	cycle(func(c *sql.Conn) {
		var one int
		if err := c.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil {
			t.Fatal(err)
		}
	})
	for settled := 0; ; settled++ { // until a cycle costs nothing: the ping that ends a reader may be slow too
		if settled == 4 {
			t.Fatal("measure: every hand-out of the warmed connections costs a turn")
		}
		before := turns.Load()
		if cycle(func(*sql.Conn) {}); turns.Load() == before {
			break
		}
	}
	if db.Stats().MaxIdleClosed != st.MaxIdleClosed {
		t.Fatal("measure: the pool does not keep the connections it warmed: SetMaxIdleConns(2)")
	}
	before := turns.Load()
	fn()
	return turns.Load() - before
}

// traces records what an observer (sqlgen.WithObserver) is handed.
type traces struct {
	mu   sync.Mutex
	list []*sqlgen.Trace
}

func (r *traces) add(t *sqlgen.Trace) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.list = append(r.list, t)
}

// take returns the traces recorded since the last take.
func (r *traces) take() []*sqlgen.Trace {
	r.mu.Lock()
	defer r.mu.Unlock()
	l := r.list
	r.list = nil
	return l
}

// A pipeline workload: n guarded updates, optionally with a read, an If/Else and an assertion, so that
// every kind of operation the wire path knows is represented.
type workload struct {
	name   string
	seqMin int64 // fewest turns the sequential path can take: BEGIN + one per executed statement + COMMIT
	fn     func(ctx context.Context, q *pgq.Queries) error
	// describes is the extra turn the single-round-trip path takes first-seen to describe the statements
	// whose parameter types it needs (a forwarded value; CacheStats.WireDescribes), 0 or 1.
	describes int64
}

func transferN(n int) workload {
	return workload{name: fmt.Sprintf("%d guarded updates", n), seqMin: int64(n) + 2, fn: func(ctx context.Context, q *pgq.Queries) error {
		return q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error {
			for i := 0; i < n; i++ {
				p.AddScoreOne(1, int64(i%4)+1).AssertRows(1)
			}
			return nil
		})
	}}
}

var mixedWorkload = workload{name: "read + If/Else + assertions", seqMin: 6, fn: func(ctx context.Context, q *pgq.Queries) error {
	return q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error {
		get := p.GetItem(1).AssertFound()
		p.If(get.Found(),
			func(p *pgq.Pipeline) {
				p.AddScoreOne(-1, 1).AssertRows(1)
				p.AddScoreOne(1, 2).AssertRows(1)
			}).Else(func(p *pgq.Pipeline) { p.AddScoreOne(7, 3).AssertRows(1) })
		p.ItemsByIDs([]int64{1, 2, 3})
		return nil
	})
}}

func seedItems(t *testing.T, db *sql.DB) {
	t.Helper()
	setupItems(t, db)
	for i := 1; i <= 4; i++ {
		mustExec(t, db, fmt.Sprintf("INSERT INTO sg_items VALUES (%d, 1, 'n%d', %d, 'new')", i, i, i*10))
	}
}

// The headline claim: a PipelineTx is ONE network round-trip on the single-round-trip path, however many
// operations it carries, versus BEGIN + one turn per statement + COMMIT on the sequential path.
func TestRealEngineWirePipelineTxIsOneRoundTrip(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("PostgreSQL protocol only")
		}
		dsn := e.dsn
		seedItems(t, db)
		ctx := ctxT(t)

		loads := []workload{transferN(1), transferN(3), transferN(10), mixedWorkload, forwardWorkload}
		type result struct{ firstSeen, warmed int64 }
		results := map[string][2]result{} // [sequential, wire]

		for wi, wire := range []bool{false, true} {
			// A fresh database handle per path: the first run of each workload is "first-seen" (no statement
			// text has been seen by this connection), the second is "warmed".
			wdb, turns := countingDB(t, dsn, wire)
			var seen traces
			q := pgq.New(wdb, sqlgen.WithObserver(seen.add))
			// run measures w and checks its trace: one committed PipelineTx, on the path taken, whose turns (counted
			// by pgxwire's connection, unknown on the plain driver) are the ones the independent counter saw.
			run := func(w workload) int64 {
				n := measure(t, wdb, turns, func() {
					if err := w.fn(ctx, q); err != nil {
						t.Fatalf("%s: %v", w.name, err)
					}
				})
				got := seen.take()
				if len(got) != 1 {
					t.Fatalf("%s: %d traces, want 1", w.name, len(got))
				}
				tr, want := got[0], int64(-1)
				if wire {
					want = n
				}
				if tr.Kind != sqlgen.TracePipelineTx || tr.Tx != sqlgen.TxCommitted || tr.Wire != wire ||
					tr.Err != nil || int64(tr.Turns) != want || len(tr.Statements) == 0 {
					t.Fatalf("%s: want a committed PipelineTx, wire %v, %d turns; got:\n%s", w.name, wire, want, tr)
				}
				return n
			}
			for _, w := range loads {
				var r result
				r.firstSeen = run(w)
				r.warmed = run(w)
				pair := results[w.name]
				pair[wi] = r
				results[w.name] = pair
			}
			st := q.CacheStats()
			var describes uint64
			for _, w := range loads {
				describes += uint64(w.describes)
			}
			if wire && (st.SequentialPipelines != 0 || st.WirePipelines != uint64(2*len(loads)) || st.WireDescribes != describes) {
				t.Fatalf("wire stats: %+v", st)
			}
			if !wire && (st.WirePipelines != 0 || st.SequentialPipelines != uint64(2*len(loads))) {
				t.Fatalf("sequential stats: %+v", st)
			}
			q.Close()
		}

		for _, w := range loads {
			r := results[w.name]
			t.Logf("%-12s %-32s turns: sequential first-seen=%d warmed=%d | wire first-seen=%d warmed=%d",
				e.name, w.name, r[0].firstSeen, r[0].warmed, r[1].firstSeen, r[1].warmed)
		}
		for _, w := range loads {
			r := results[w.name]
			if r[1].firstSeen != 1+w.describes || r[1].warmed != 1 {
				t.Errorf("%s: a PipelineTx must cost exactly one network turn (first-seen: plus %d describe), got %d / %d", w.name, w.describes, r[1].firstSeen, r[1].warmed)
			}
			if r[0].warmed < w.seqMin || r[0].firstSeen < w.seqMin {
				t.Errorf("%s: the sequential baseline should cost at least %d turns, got first-seen=%d warmed=%d", w.name, w.seqMin, r[0].firstSeen, r[0].warmed)
			}
		}
	})
}

// stallConn holds the first Write after each arming (armed bumped) until a Read of the connection returned the
// server's answer, as when the CPU stalls a write under load. pgx starts its background reader on a write that has
// not returned within 15 ms. That reader therefore reads the answer before pgx stops it, then stays blocked on the
// socket.
type stallConn struct {
	net.Conn
	armed    *atomic.Int64
	stalled  atomic.Int64  // the arming whose Write was held
	answered chan struct{} // a Read returned bytes; capacity 1
}

func newStallConn(c net.Conn, armed *atomic.Int64) *stallConn {
	return &stallConn{Conn: c, armed: armed, answered: make(chan struct{}, 1)}
}

// NetConn returns the connection c stalls (pgxwire looks at its socket, see pgxwire.Connector).
func (c *stallConn) NetConn() net.Conn { return c.Conn }

func (c *stallConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		select {
		case c.answered <- struct{}{}:
		default:
		}
	}
	return n, err
}

func (c *stallConn) Write(p []byte) (int, error) {
	g := c.armed.Load()
	if c.stalled.Swap(g) == g {
		return c.Conn.Write(p)
	}
	select { // an answer read before this write is not its answer
	case <-c.answered:
	default:
	}
	n, err := c.Conn.Write(p)
	if err == nil {
		select { // bounded: should pgx not read meanwhile, the write is merely late
		case <-c.answered:
		case <-time.After(10 * time.Second):
		}
	}
	return n, err
}

// A write that pgx found slow leaves its background reader blocked on the socket, which pgxwire's check of a
// reused connection ends with a ping (liveness.go). When that write is measure's warm-up, the ping is not the
// measured unit's: measure leaves it out.
func TestRealEngineMeasureExcludesTheSyncAfterASlowWarmUp(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("PostgreSQL protocol only")
		}
		seedItems(t, db)
		ctx := ctxT(t)
		cfg, err := pgx.ParseConfig(e.dsn)
		if err != nil {
			t.Fatal(err)
		}
		turns, armed := new(atomic.Int64), new(atomic.Int64)
		cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
			c, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return testdb.CountTurns(newStallConn(c, armed), func() { turns.Add(1) }), nil
		}
		wdb := sql.OpenDB(pgxwire.Connector(cfg))
		wdb.SetMaxIdleConns(2)
		t.Cleanup(func() { _ = wdb.Close() })
		q := pgq.New(wdb)
		defer q.Close()
		run := func() {
			if err := transferN(3).fn(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		measure(t, wdb, turns, run) // first-seen: the connections are made
		armed.Add(1)                // the warm-up's write on each of them is held
		if n := measure(t, wdb, turns, run); n != 1 {
			t.Fatalf("a PipelineTx measured after a slow warm-up: %d turns, want 1", n)
		}
	})
}

// A standalone Flush and a Flush inside a user-managed transaction are one turn too (the latter for the
// operations only: BEGIN and COMMIT belong to the caller).
func TestRealEngineWireFlushVariantsRoundTrips(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("PostgreSQL protocol only")
		}
		seedItems(t, db)
		ctx := ctxT(t)
		wdb, turns := countingDB(t, e.dsn, true)
		q := pgq.New(wdb)
		defer q.Close()
		build := func(p *pgq.Pipeline) {
			get := p.GetItem(1)
			p.If(get.Found(), func(p *pgq.Pipeline) { p.AddScoreOne(1, 2).AssertRows(1) })
		}

		standalone := measure(t, wdb, turns, func() {
			p := q.Pipeline(ctx)
			build(p)
			if err := p.Flush(); err != nil {
				t.Fatal(err)
			}
		})
		var userTx int64
		tx, err := wdb.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		userTx = measure(t, wdb, turns, func() { // BEGIN was sent before the measurement window
			p := q.WithTx(tx).Pipeline(ctx)
			build(p)
			if err := p.Flush(); err != nil {
				t.Fatal(err)
			}
		})
		commit := measure(t, wdb, turns, func() {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		})
		t.Logf("%s: standalone Flush = %d turn(s); Flush in a user-managed tx = %d turn(s) (+%d for the caller's COMMIT)", e.name, standalone, userTx, commit)
		if standalone != 1 || userTx != 1 {
			t.Fatalf("standalone=%d userTx=%d, want 1 and 1", standalone, userTx)
		}
		st := q.CacheStats()
		if st.WirePipelines != 2 || st.SequentialPipelines != 0 {
			t.Fatalf("stats = %+v", st)
		}
	})
}

// With a single-connection pool a PipelineTx or a standalone Flush takes the only connection for its batch,
// BEGIN and COMMIT included: one turn, as on a larger pool, and no deadlock (nothing else is asked of the pool
// meanwhile).
func TestRealEngineWireSingleConnectionPool(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("PostgreSQL protocol only")
		}
		seedItems(t, db)
		ctx, cancel := context.WithTimeout(ctxT(t), 20*time.Second)
		defer cancel()
		wdb, turns := countingDB(t, e.dsn, true)
		wdb.SetMaxOpenConns(1)
		q := pgq.New(wdb)
		defer q.Close()

		ptx := measure(t, wdb, turns, func() {
			if err := transferN(3).fn(ctx, q); err != nil {
				t.Fatal(err)
			}
		})
		flush := measure(t, wdb, turns, func() {
			p := q.Pipeline(ctx)
			p.AddScoreOne(1, 1).AssertRows(1)
			p.AddScoreOne(1, 2).AssertRows(1)
			if err := p.Flush(); err != nil {
				t.Fatal(err)
			}
		})
		t.Logf("%s: SetMaxOpenConns(1): PipelineTx = %d turn(s), standalone Flush = %d turn(s)", e.name, ptx, flush)
		if ptx != 1 || flush != 1 {
			t.Errorf("single-connection pool: PipelineTx=%d Flush=%d turns, want 1", ptx, flush)
		}
		if st := q.CacheStats(); st.WirePipelines != 2 || st.SequentialPipelines != 0 {
			t.Errorf("stats = %+v, want 2 wire / 0 sequential pipelines", st)
		}
		var score int64
		if err := wdb.QueryRow("SELECT score FROM sg_items WHERE id = 1").Scan(&score); err != nil || score != 10+1+1 {
			t.Errorf("score of item 1 = %d (%v), want 12", score, err)
		}
	})
}
