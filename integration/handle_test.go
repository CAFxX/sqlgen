package integration

// The handles of package runtime (runtime.Open: DB, Tx) on real engines. Every scenario runs on the lane of a
// generated Queries (the Pipeline, PipelineTx, InTx and WithTx of generated code) and on a runtime.DB, over the
// plain driver and over the wire driver. The two lanes must observe the same: errors, attempts, rows left in
// the database and network round trips.

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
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

// hFixture is a table of a test's own and the statements on it, registered as generated code registers them.
type hFixture struct {
	table    string
	engine   rt.Engine
	add, ins *rt.QueryDescriptor
}

func newHandleFixture(t *testing.T, e engine, db *sql.DB) hFixture {
	t.Helper()
	f := hFixture{table: makeTable(t, db, "sg_handle", "CREATE TABLE %s (id BIGINT PRIMARY KEY, n BIGINT NOT NULL)")}
	switch e.family {
	case famMySQL, famTiDB:
		f.engine = rt.EngineMySQL
	case famMariaDB:
		f.engine = rt.EngineMariaDB
	case famCockroach:
		f.engine = rt.EngineCockroachDB
	default:
		f.engine = rt.EnginePostgres
	}
	ph := "?"
	if e.isPG() {
		ph = "$1"
	}
	register := func(name string, verb rt.StmtVerb, before, after string) *rt.QueryDescriptor {
		return rt.RegisterDescriptor(f.engine, &rt.QueryDescriptor{
			Name: name, StmtVerb: verb, StaticSQL: before + ph + after, Segments: []string{before, after}, Slots: []rt.Slot{{Kind: rt.SlotScalar}},
		})
	}
	f.add = register("Add", rt.VerbUpdate, "UPDATE "+f.table+" SET n = n + 1 WHERE id = ", "")
	f.ins = register("Insert", rt.VerbInsert, "INSERT INTO "+f.table+" (id, n) VALUES (", ", 0)")
	mustExec(t, db, "INSERT INTO "+f.table+" (id, n) VALUES (1, 0), (2, 0)")
	return f
}

func queueHandle(p *rt.Pipeline, desc *rt.QueryDescriptor, id int64) *rt.ExecFuture {
	args := rt.AcquireArgsCap(1)
	*args = append(*args, id)
	return p.QueueExec(desc.StmtID, desc, rt.RenderInput{}, rt.MakeVariantKey(desc.StmtID, 0, 0, 0), p.Slot(desc.StmtID), args, nil)
}

func (f hFixture) reset(t *testing.T, db *sql.DB) {
	t.Helper()
	mustExec(t, db, "DELETE FROM "+f.table+" WHERE id > 2")
	mustExec(t, db, "UPDATE "+f.table+" SET n = 0")
}

func (f hFixture) state(t *testing.T, db *sql.DB) string {
	t.Helper()
	var one, two, rows int64
	if err := db.QueryRow(fmt.Sprintf("SELECT (SELECT n FROM %[1]s WHERE id = 1), (SELECT n FROM %[1]s WHERE id = 2), (SELECT COUNT(*) FROM %[1]s)", f.table)).Scan(&one, &two, &rows); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("n1=%d n2=%d rows=%d", one, two, rows)
}

type hRun = func(queue func(p *rt.Pipeline)) error

// hTx is what a transaction scope offers, on either lane.
type hTx struct {
	run  hRun
	exec func(desc *rt.QueryDescriptor, id int64) error // a statement outside any pipeline
	tx   *sql.Tx
}

type hLane struct {
	name       string
	db         *sql.DB
	pipeline   func(ctx context.Context, build func(p *rt.Pipeline) error) error
	pipelineTx func(ctx context.Context, build func(p *rt.Pipeline) error, opts ...runtime.TxOption) error
	inTx       func(ctx context.Context, level sql.IsolationLevel, readOnly bool, body func(s hTx) error, opts ...runtime.TxOption) error
	join       func(ctx context.Context, tx *sql.Tx) (s hTx, done func() error)
	stats      func() runtime.CacheStats
}

func hExec(ctx context.Context, f hFixture, cache *rt.StmtCache, db *sql.DB, tc *rt.TxStmtCache, desc *rt.QueryDescriptor, id int64) error {
	_, err := cache.Exec(ctx, db, tc, true, rt.MakeVariantKey(desc.StmtID, 0, 0, 0), desc.StmtID, 0, 0, cache.Slot(desc.StmtID), f.engine.Dialect(), desc, &rt.RenderInput{}, id)
	return err
}

// generatedLane does what the methods of a generated Queries do.
func generatedLane(t *testing.T, f hFixture, db *sql.DB, opts ...runtime.CacheOption) hLane {
	cache := rt.NewStmtCache(opts...)
	t.Cleanup(func() { _ = cache.Close() })
	scope := func(ctx context.Context, tc *rt.TxStmtCache) hTx {
		return hTx{
			run: func(queue func(*rt.Pipeline)) error {
				p := rt.NewPipeline(ctx, db, cache, tc, true, f.engine)
				queue(p)
				return p.Flush()
			},
			exec: func(desc *rt.QueryDescriptor, id int64) error { return hExec(ctx, f, cache, db, tc, desc, id) },
			tx:   tc.Tx(),
		}
	}
	return hLane{
		name: "generated",
		db:   db,
		pipeline: func(ctx context.Context, build func(*rt.Pipeline) error) error {
			p := rt.NewPipeline(ctx, db, cache, nil, true, f.engine)
			if err := build(p); err != nil {
				return err
			}
			return p.Flush()
		},
		pipelineTx: func(ctx context.Context, build func(*rt.Pipeline) error, opts ...runtime.TxOption) error {
			return rt.RunPipelineTx(ctx, db, cache, nil, true, f.engine, nil, opts, build)
		},
		inTx: func(ctx context.Context, level sql.IsolationLevel, readOnly bool, body func(hTx) error, opts ...runtime.TxOption) error {
			var txOpts *sql.TxOptions
			if level != sql.LevelDefault || readOnly {
				txOpts = &sql.TxOptions{Isolation: level, ReadOnly: readOnly}
			}
			return rt.RunTxWithRetry(ctx, db, nil, txOpts, opts, func(tc *rt.TxStmtCache) error { return body(scope(ctx, tc)) })
		},
		join: func(ctx context.Context, tx *sql.Tx) (hTx, func() error) {
			tc := rt.NewTxStmtCache(tx)
			return scope(ctx, tc), tc.Close
		},
		stats: cache.Stats,
	}
}

// handleLane does the same on a runtime.DB.
func handleLane(t *testing.T, f hFixture, db *sql.DB, opts ...runtime.CacheOption) hLane {
	d := runtime.Open(db, opts...)
	t.Cleanup(func() { _ = d.Close() })
	spi := func(build func(*rt.Pipeline) error) func(*runtime.Pipeline) error {
		return func(p *runtime.Pipeline) error { return build((*rt.Pipeline)(p)) }
	}
	scope := func(ctx context.Context, tx *runtime.Tx) hTx {
		return hTx{
			run: func(queue func(*rt.Pipeline)) error {
				return tx.Run(ctx, func(p *runtime.Pipeline) { queue((*rt.Pipeline)(p)) })
			},
			exec: func(desc *rt.QueryDescriptor, id int64) error {
				target := rt.TargetOf(tx)
				return hExec(ctx, f, target.Cache, target.DB, target.TxCache, desc, id)
			},
			tx: tx.SQL(),
		}
	}
	return hLane{
		name: "handle",
		db:   db,
		pipeline: func(ctx context.Context, build func(*rt.Pipeline) error) error {
			return d.Pipeline(ctx, spi(build))
		},
		pipelineTx: func(ctx context.Context, build func(*rt.Pipeline) error, opts ...runtime.TxOption) error {
			return d.PipelineTx(ctx, spi(build), opts...)
		},
		inTx: func(ctx context.Context, level sql.IsolationLevel, readOnly bool, body func(hTx) error, opts ...runtime.TxOption) error {
			if level != sql.LevelDefault {
				opts = append(opts, runtime.Isolation(level))
			}
			if readOnly {
				opts = append(opts, runtime.ReadOnly())
			}
			return d.InTx(ctx, func(tx *runtime.Tx) error { return body(scope(ctx, tx)) }, opts...)
		},
		join: func(ctx context.Context, tx *sql.Tx) (hTx, func() error) {
			joined := d.Join(tx)
			return scope(ctx, joined), joined.Close
		},
		stats: d.CacheStats,
	}
}

var handleLanes = []func(*testing.T, hFixture, *sql.DB, ...runtime.CacheOption) hLane{generatedLane, handleLane}

// hScenario runs one use of a lane and describes what the application saw.
type hScenario struct {
	name string
	run  func(ctx context.Context, t *testing.T, e engine, f hFixture, plain *sql.DB, l hLane) string
	// pgTrips and myTrips are the network round trips the scenario costs on pgxwire and on mysqlwire once warm;
	// 0: only compared between the lanes.
	pgTrips, myTrips int64
}

func hOutcome(err error, extra ...any) string {
	return fmt.Sprintf("err=%v rollbackOnly=%v aborted=%v %v", err,
		errors.Is(err, runtime.ErrTxRollbackOnly), errors.Is(err, runtime.ErrTxAborted), fmt.Sprint(extra...))
}

var handleScenarios = []hScenario{
	{name: "pipeline", pgTrips: 1, myTrips: 1, run: func(ctx context.Context, _ *testing.T, _ engine, f hFixture, _ *sql.DB, l hLane) string {
		return hOutcome(l.pipeline(ctx, func(p *rt.Pipeline) error {
			queueHandle(p, f.add, 1).AssertRows(1)
			queueHandle(p, f.add, 2).AssertRows(1)
			return nil
		}))
	}},
	{name: "pipelineTx", pgTrips: 1, myTrips: 1, run: func(ctx context.Context, _ *testing.T, _ engine, f hFixture, _ *sql.DB, l hLane) string {
		return hOutcome(l.pipelineTx(ctx, func(p *rt.Pipeline) error {
			queueHandle(p, f.add, 1).AssertRows(1)
			queueHandle(p, f.add, 2).AssertRows(1)
			return nil
		}, runtime.WithTxRetry(runtime.DefaultRetryPolicy())))
	}},
	{name: "pipeline guard fails", run: func(ctx context.Context, _ *testing.T, _ engine, f hFixture, _ *sql.DB, l hLane) string {
		return hOutcome(l.pipeline(ctx, func(p *rt.Pipeline) error {
			queueHandle(p, f.add, 1)
			queueHandle(p, f.add, 99).AssertRows(1)
			return nil
		}))
	}},
	// BEGIN, the whole batch in one round trip, COMMIT (mysqlwire runs a batch statement by statement there)
	{name: "inTx of one batch", pgTrips: 3, run: func(ctx context.Context, _ *testing.T, _ engine, f hFixture, _ *sql.DB, l hLane) string {
		return hOutcome(l.inTx(ctx, sql.LevelDefault, false, func(s hTx) error {
			return s.run(func(p *rt.Pipeline) {
				queueHandle(p, f.add, 1).AssertRows(1)
				queueHandle(p, f.add, 2).AssertRows(1)
				queueHandle(p, f.add, 1).AssertRows(1)
			})
		}))
	}},
	{name: "inTx of two batches and a statement", run: func(ctx context.Context, _ *testing.T, _ engine, f hFixture, _ *sql.DB, l hLane) string {
		return hOutcome(l.inTx(ctx, sql.LevelDefault, false, func(s hTx) error {
			return errors.Join(
				s.run(func(p *rt.Pipeline) { queueHandle(p, f.add, 1).AssertRows(1); queueHandle(p, f.ins, 3) }),
				s.exec(f.add, 2),
				s.run(func(p *rt.Pipeline) { queueHandle(p, f.add, 3).AssertRows(1) }))
		}))
	}},
	{name: "swallowed batch failure", run: func(ctx context.Context, _ *testing.T, _ engine, f hFixture, _ *sql.DB, l hLane) string {
		var inner, after error
		err := l.inTx(ctx, sql.LevelDefault, false, func(s hTx) error {
			if err := s.run(func(p *rt.Pipeline) { queueHandle(p, f.add, 1) }); err != nil {
				return err
			}
			inner = s.run(func(p *rt.Pipeline) { queueHandle(p, f.add, 2); queueHandle(p, f.ins, 1) }) // duplicate key
			after = s.exec(f.add, 2)
			return nil
		}, scopeRetry)
		return hOutcome(err, "inner=", inner, " after=", after)
	}},
	{name: "swallowed statement failure", run: func(ctx context.Context, _ *testing.T, _ engine, f hFixture, _ *sql.DB, l hLane) string {
		var inner, after error
		err := l.inTx(ctx, sql.LevelDefault, false, func(s hTx) error {
			inner = s.exec(f.ins, 1) // duplicate key: aborts the transaction on some engines only
			after = s.run(func(p *rt.Pipeline) { queueHandle(p, f.add, 2) })
			return nil
		}, scopeRetry)
		return hOutcome(err, "inner=", inner, " after=", after)
	}},
	{name: "panic", run: func(ctx context.Context, _ *testing.T, _ engine, f hFixture, _ *sql.DB, l hLane) (out string) {
		defer func() { out = fmt.Sprint("recovered ", recover()) }()
		_ = l.inTx(ctx, sql.LevelDefault, false, func(s hTx) error {
			if err := s.run(func(p *rt.Pipeline) { queueHandle(p, f.add, 1) }); err != nil {
				return err
			}
			panic("boom")
		})
		return "returned"
	}},
	{name: "read only", run: func(ctx context.Context, t *testing.T, _ engine, f hFixture, plain *sql.DB, l hLane) string {
		err := l.inTx(ctx, sql.LevelDefault, true, func(s hTx) error {
			return s.run(func(p *rt.Pipeline) { queueHandle(p, f.add, 1) })
		})
		if got := f.state(t, plain); err == nil || got != "n1=0 n2=0 rows=2" {
			t.Errorf("a read-only transaction wrote: %v, %s", err, got)
		}
		return hOutcome(err)
	}},
	{name: "join", run: func(ctx context.Context, t *testing.T, _ engine, f hFixture, _ *sql.DB, l hLane) string {
		tx, err := l.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		s, done := l.join(ctx, tx)
		first := s.run(func(p *rt.Pipeline) { queueHandle(p, f.add, 1).AssertRows(1) })
		failed := s.run(func(p *rt.Pipeline) { queueHandle(p, f.add, 99).AssertRows(1) }) // the transaction stays the caller's
		after := s.exec(f.add, 2)
		closed := done()
		return hOutcome(tx.Commit(), "first=", first, " failed=", failed, " after=", after, " close=", closed)
	}},
}

// The conflict scenario: another session commits a write of the row between the transaction's first read and
// its own write of it. Whatever the engine does about it (a serialization failure and a retry, or a current
// read), the transaction's write is applied exactly once.
func hConflict(ctx context.Context, t *testing.T, e engine, f hFixture, plain *sql.DB, l hLane) (attempts int) {
	t.Helper()
	level := sql.LevelRepeatableRead
	if e.family == famCockroach {
		level = sql.LevelSerializable
	}
	err := l.inTx(ctx, level, false, func(s hTx) error {
		attempts++
		var n int64
		if err := s.tx.QueryRowContext(ctx, "SELECT n FROM "+f.table+" WHERE id = 1").Scan(&n); err != nil {
			return err
		}
		if attempts == 1 {
			if _, err := plain.ExecContext(ctx, "UPDATE "+f.table+" SET n = n + 100 WHERE id = 1"); err != nil {
				return err
			}
		}
		return s.run(func(p *rt.Pipeline) { queueHandle(p, f.add, 1).AssertRows(1) })
	}, scopeRetry)
	if got := f.state(t, plain); err != nil || got != "n1=101 n2=0 rows=2" {
		t.Errorf("%s: conflict: %v after %d attempts, %s", l.name, err, attempts, got)
	}
	if e.family == famPostgres && attempts != 2 {
		t.Errorf("%s: PostgreSQL refuses to update a row changed since the snapshot: %d attempts, want 2", l.name, attempts)
	}
	return attempts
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
		cfg, err := pgx.ParseConfig(os.Getenv(e.env))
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
		cfg, err := mysql.ParseDSN(os.Getenv(e.env))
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

// A COMMIT whose answer is lost leaves the outcome unknown: the driver's error is returned and the transaction
// is never run again, although a retry policy is set.
func hCommitUnknown(ctx context.Context, t *testing.T, e engine, f hFixture, plain *sql.DB, wire bool) {
	t.Helper()
	for _, lane := range handleLanes {
		db, armed := openLossy(t, e, wire)
		l := lane(t, f, db)
		for name, run := range map[string]func(attempt func()) error{
			"pipelineTx": func(attempt func()) error {
				return l.pipelineTx(ctx, func(p *rt.Pipeline) error {
					attempt()
					queueHandle(p, f.add, 1).AssertRows(1)
					return nil
				}, scopeRetry)
			},
			"inTx": func(attempt func()) error {
				return l.inTx(ctx, sql.LevelDefault, false, func(s hTx) error {
					err := s.run(func(p *rt.Pipeline) { queueHandle(p, f.add, 1).AssertRows(1) })
					attempt()
					return err
				}, scopeRetry)
			},
		} {
			f.reset(t, plain)
			attempts := 0
			err := run(func() { attempts++; armed.Store(true) })
			var ce *runtime.CommitError // the runtime's own marker: it never reaches the caller
			if err == nil || errors.As(err, &ce) || attempts != 1 || armed.Load() {
				t.Errorf("%s %s, wire %v: err = %v (%T) after %d attempts, COMMIT seen: %v", l.name, name, wire, err, err, attempts, !armed.Load())
			}
			state := f.state(t, plain)
			// the single-node engines had executed the COMMIT; a distributed one may have abandoned it
			if applied := "n1=1 n2=0 rows=2"; state != applied && (e.family == famPostgres || e.family == famMySQL || e.family == famMariaDB || state != "n1=0 n2=0 rows=2") {
				t.Errorf("%s %s, wire %v: state = %s", l.name, name, wire, state)
			}
		}
	}
}

func TestRealEngineHandles(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, plain *sql.DB) {
		t.Parallel() // the table and the pools are its own
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		t.Cleanup(cancel)
		f := newHandleFixture(t, e, plain)

		type run struct { // everything the scenarios showed on one lane
			seen  []string
			turns map[string]int64
		}
		modes := []struct {
			name string
			wire bool
			opts []runtime.CacheOption
		}{
			{name: "plain driver"},
			{name: "wire driver", wire: true},
			{name: "wire driver, WireOff", wire: true, opts: []runtime.CacheOption{runtime.WithWire(runtime.WireOff)}},
		}
		results := map[string]run{}
		for _, mode := range modes {
			var lanes []run
			for _, lane := range handleLanes {
				db, turns := crossOpen(t, e, mode.wire)
				l := lane(t, f, db, mode.opts...)
				r := run{turns: map[string]int64{}}
				for _, s := range handleScenarios {
					var outcome string
					for warm := range 2 {
						f.reset(t, plain)
						n := measure(t, db, turns, func() { outcome = s.run(ctx, t, e, f, plain, l) })
						if warm == 1 {
							r.turns[s.name] = n
						}
					}
					r.seen = append(r.seen, fmt.Sprintf("%s: %s; %s", s.name, outcome, f.state(t, plain)))
					want := s.myTrips
					if e.isPG() {
						want = s.pgTrips
					}
					if mode.wire && mode.opts == nil && want != 0 && r.turns[s.name] != want {
						t.Errorf("%s, %s, %s: %d network round trips, want %d", mode.name, l.name, s.name, r.turns[s.name], want)
					}
				}
				f.reset(t, plain)
				r.seen = append(r.seen, fmt.Sprintf("conflict: %d attempts", hConflict(ctx, t, e, f, plain, l)))
				st := l.stats()
				if wireUsed := mode.wire && mode.opts == nil; wireUsed != (st.WirePipelines > 0) || (mode.opts != nil) != (st.FallbackReasons[runtime.FallbackWireOff] > 0) {
					t.Errorf("%s, %s: stats %+v", mode.name, l.name, st)
				}
				lanes = append(lanes, r)
			}
			old, handle := lanes[0], lanes[1]
			if e.family == famCockroach || e.family == famYugabyte { // how often a distributed engine retries is its business
				old.seen, handle.seen = old.seen[:len(old.seen)-1], handle.seen[:len(handle.seen)-1]
			}
			if !slices.Equal(old.seen, handle.seen) {
				t.Errorf("%s: the lanes disagree\n--- generated\n%s\n--- handle\n%s", mode.name, strings.Join(old.seen, "\n"), strings.Join(handle.seen, "\n"))
			}
			for _, s := range handleScenarios {
				if handle.turns[s.name] > old.turns[s.name] {
					t.Errorf("%s, %s: %d network round trips on the handle, %d on the generated lane", mode.name, s.name, handle.turns[s.name], old.turns[s.name])
				}
				t.Logf("TURNS %s %-22s %-36s generated=%d handle=%d", e.name, mode.name, s.name, old.turns[s.name], handle.turns[s.name])
			}
			results[mode.name] = handle
		}
		if off, plainDriver := results["wire driver, WireOff"], results["plain driver"]; off.turns["pipelineTx"] != plainDriver.turns["pipelineTx"] {
			t.Errorf("WireOff: pipelineTx costs %d round trips, %d on the plain driver", off.turns["pipelineTx"], plainDriver.turns["pipelineTx"])
		}
		for _, wire := range []bool{false, true} {
			hCommitUnknown(ctx, t, e, f, plain, wire)
		}
	})
}
