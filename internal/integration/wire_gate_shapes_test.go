package integration

// Write shapes inside an If arm (taken and not) and after a failed assertion: the single-round-trip path must
// give the outcome of the sequential one (error, table, futures), and a write whose gate is false must change
// nothing. A shape whose gates have a sound place in the statement runs gated in the batch; any other runs
// sequentially, counted as FallbackStatement (gatemy / gatepg sqlgen.yaml list the shapes).

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/internal/integration/gatemy"
	"github.com/CAFxX/sqlgen/internal/integration/gatepg"
)

// gateShape is one statement of the corpus: queue queues it with its arguments and returns the report of its
// future; fallback says that the statement has no sound place for gates, so that, gated, it runs sequentially.
type gateShape struct {
	name     string
	fallback bool
	queue    func(p *sqlgen.Pipeline) func() string
}

// gateMode is how a shape is queued: in an If arm whose condition holds or not, or after an operation whose
// assertion fails (the MySQL flavor gates every later statement on the batch's failure flag), in the pipeline's
// own transaction or in one the caller began and commits afterwards.
type gateMode struct {
	name     string
	assert   bool
	inTx     bool
	taken    bool
	pgGated  bool // the shape is gated on the PostgreSQL flavor (always on the MySQL one)
	unchange bool // the table must be left as it was
}

var gateModes = []gateMode{
	{name: "taken", taken: true, pgGated: true},
	{name: "not taken", pgGated: true, unchange: true},
	{name: "after failed assertion", assert: true, unchange: true},
	{name: "after failed assertion in caller tx", assert: true, inTx: true, unchange: true},
}

func execReport(f *sqlgen.ExecFuture) func() string {
	return func() string { n, err := f.RowsAffected(); return fmt.Sprintf("%d|%v", n, err != nil) }
}

func sliceReport[T any](f *sqlgen.SliceFuture[T]) func() string {
	return func() string { v, err := f.Get(); return fmt.Sprintf("%v|%v", v, err != nil) }
}

func rowReport[T any](f *sqlgen.RowFuture[T]) func() string {
	return func() string { v, err := f.Get(); return fmt.Sprintf("%v|%v", v, err != nil) }
}

func my(p *sqlgen.Pipeline) *gatemy.Pipeline { return gatemy.WrapPipeline(p) }
func pg(p *sqlgen.Pipeline) *gatepg.Pipeline { return gatepg.WrapPipeline(p) }

var gateShapesMy = []gateShape{
	{"insert values", false, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).InsValues(4)) }},
	{"insert ignore", false, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).InsIgnore(1)) }},
	{"insert rows", false, func(p *sqlgen.Pipeline) func() string {
		return execReport(my(p).InsRows([]gatemy.GateRow{{ID: 4, N: 1}, {ID: 5, N: 2}}))
	}},
	{"upsert", false, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).UpsertPlain(1)) }},
	{"upsert VALUES()", false, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).UpsertValuesFn(1)) }},
	{"upsert row alias", true, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).UpsertRowAlias(1)) }},
	{"upsert rows", false, func(p *sqlgen.Pipeline) func() string {
		return execReport(my(p).UpsertRows([]gatemy.GateRow{{ID: 1, N: 1}, {ID: 5, N: 2}}))
	}},
	{"insert select", true, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).InsSelect(1)) }},
	{"insert set", true, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).InsSet(4)) }},
	{"replace values", true, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).RepValues(1)) }},
	{"replace set", true, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).RepSet(1)) }},
	{"replace select", true, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).RepSelect(1)) }},
	{"update where", false, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).UpdWhere(1)) }},
	{"update all", false, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).UpdAll()) }},
	{"update limit", false, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).UpdLimit()) }},
	{"update where order limit", false, func(p *sqlgen.Pipeline) func() string {
		return execReport(my(p).UpdWhereOrderLimit(2))
	}},
	{"delete order limit", false, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).DelOrderLimit()) }},
	{"delete where limit", false, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).DelWhereLimit(2)) }},
	{"update join", false, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).UpdJoin(1)) }},
	{"delete join", false, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).DelJoin(2)) }},
	{"update with cte", false, func(p *sqlgen.Pipeline) func() string { return execReport(my(p).UpdCTE(2)) }},
}

var gateShapesPg = []gateShape{
	{"insert values", false, func(p *sqlgen.Pipeline) func() string { return execReport(pg(p).InsValues(4)) }},
	{"insert rows", false, func(p *sqlgen.Pipeline) func() string {
		return execReport(pg(p).InsRows([]gatepg.GateRow{{ID: 4, N: 1}, {ID: 5, N: 2}}))
	}},
	{"upsert update", false, func(p *sqlgen.Pipeline) func() string { return execReport(pg(p).UpsertUpdate(1)) }},
	{"upsert update where", false, func(p *sqlgen.Pipeline) func() string {
		return execReport(pg(p).UpsertUpdateWhere(1))
	}},
	{"upsert nothing", false, func(p *sqlgen.Pipeline) func() string { return execReport(pg(p).UpsertNothing(1)) }},
	{"upsert rows", false, func(p *sqlgen.Pipeline) func() string {
		return execReport(pg(p).UpsertRows([]gatepg.GateRow{{ID: 1, N: 1}, {ID: 5, N: 2}}))
	}},
	{"insert returning", false, func(p *sqlgen.Pipeline) func() string { return rowReport(pg(p).InsReturning(4)) }},
	{"insert select", true, func(p *sqlgen.Pipeline) func() string { return execReport(pg(p).InsSelect(1)) }},
	{"update where", false, func(p *sqlgen.Pipeline) func() string { return execReport(pg(p).UpdWhere(1)) }},
	{"update all", false, func(p *sqlgen.Pipeline) func() string { return execReport(pg(p).UpdAll()) }},
	{"update returning", false, func(p *sqlgen.Pipeline) func() string { return sliceReport(pg(p).UpdReturning(2)) }},
	{"update from", false, func(p *sqlgen.Pipeline) func() string { return execReport(pg(p).UpdFrom(1)) }},
	{"delete using", false, func(p *sqlgen.Pipeline) func() string { return execReport(pg(p).DelUsing(2)) }},
	{"update with cte", false, func(p *sqlgen.Pipeline) func() string { return execReport(pg(p).UpdCTE(2)) }},
	{"data-modifying cte", true, func(p *sqlgen.Pipeline) func() string { return execReport(pg(p).DataModCTE(1)) }},
	{"merge", true, func(p *sqlgen.Pipeline) func() string { return execReport(pg(p).Mrg(1)) }},
}

const gateTableInit = "1:0,2:0,3:0,"

// gateDDL is the table of the gatemy / gatepg corpora.
const gateDDL = "CREATE TABLE sg_gate (id BIGINT PRIMARY KEY, n BIGINT NOT NULL)"

func gateSnapshot(t *testing.T, db *sql.DB) string {
	t.Helper()
	rows, err := db.Query("SELECT id, n FROM sg_gate ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var sb strings.Builder
	for rows.Next() {
		var id, n int64
		if err := rows.Scan(&id, &n); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&sb, "%d:%d,", id, n)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return sb.String()
}

// gateQueries is a generated package's Queries as the test drives it.
type gateQueries struct {
	pipeline   func(tx *sql.Tx) (rt *sqlgen.Pipeline, flush func() error)
	cacheStats func() sqlgen.CacheStats
}

func newGateQueries(e engine, db *sql.DB) gateQueries {
	if e.isPG() {
		q := gatepg.New(db)
		return gateQueries{func(tx *sql.Tx) (*sqlgen.Pipeline, func() error) {
			qq := q
			if tx != nil {
				qq = q.WithTx(tx)
			}
			p := qq.Pipeline(context.Background())
			return p.Runtime(), p.Flush
		}, q.CacheStats}
	}
	q := gatemy.New(db)
	return gateQueries{func(tx *sql.Tx) (*sqlgen.Pipeline, func() error) {
		qq := q
		if tx != nil {
			qq = q.WithTx(tx)
		}
		p := qq.Pipeline(context.Background())
		return p.Runtime(), p.Flush
	}, q.CacheStats}
}

func TestRealEngineGatedWriteShapes(t *testing.T) {
	t.Parallel()
	forEachServer(t, func(t *testing.T, e engine) {
		shapes, errOf := gateShapesPg, errKind
		switch {
		case e.isMySQL():
			shapes, errOf = gateShapesMy, myErrKind
		case !e.isPG():
			t.Skip("no single-round-trip path")
		}
		type job struct {
			sh   gateShape
			mode gateMode
		}
		// refused: the server's error for a shape it does not run (MySQL 8's row alias on MariaDB and TiDB, WITH ...
		// UPDATE on MariaDB 10.11, MERGE on CockroachDB), decided once per shape by its sequential run with the arm
		// taken. A batch holds the statement even where it does not run, so the paths cannot agree on such a shape.
		var refusedOnce sync.Map // shape name -> func() string
		var jobs []job           // mode-major, so that the lanes share the modes (the transactional ones are slower)
		for _, mode := range gateModes {
			for _, sh := range shapes {
				jobs = append(jobs, job{sh, mode})
			}
		}
		inLanes(t, e, func(t *testing.T, e engine, db *sql.DB, lane int) {
			mustExec(t, db, gateDDL)
			open := openWire
			if e.isMySQL() {
				open = openMyWire
			}
			seqDB, wireDB := open(t, e.dsn, false), open(t, e.dsn, true)
			seqQ, wireQ := newGateQueries(e, seqDB), newGateQueries(e, wireDB)
			type outcome struct {
				Err, State, Report string
				wire, seq          uint64
				reasons            [sqlgen.NumFallbackReasons]uint64
			}
			run := func(t *testing.T, d *sql.DB, q gateQueries, mode gateMode, sh gateShape) (o outcome) {
				mustExec(t, db, "DELETE FROM sg_gate")
				mustExec(t, db, "INSERT INTO sg_gate VALUES (1, 0), (2, 0), (3, 0)")
				before := q.cacheStats()
				defer func() {
					after := q.cacheStats()
					o.wire = after.WirePipelines - before.WirePipelines
					o.seq = after.SequentialPipelines - before.SequentialPipelines
					for i := range o.reasons {
						o.reasons[i] = after.FallbackReasons[i] - before.FallbackReasons[i]
					}
				}()
				var tx *sql.Tx
				if mode.inTx {
					var err error
					if tx, err = d.BeginTx(ctxT(t), nil); err != nil {
						t.Fatal(err)
					}
				}
				rt, flush := q.pipeline(tx)
				var report func() string
				if mode.assert {
					if e.isPG() {
						pg(rt).UpdWhere(99).AssertRows(1)
					} else {
						my(rt).UpdWhere(99).AssertRows(1)
					}
					report = sh.queue(rt)
				} else {
					var found, notFound sqlgen.PipelineCond
					if e.isPG() {
						f := pg(rt).GetN(1)
						found, notFound = f.Found(), f.NotFound()
					} else {
						f := my(rt).GetN(1)
						found, notFound = f.Found(), f.NotFound()
					}
					cond := notFound
					if mode.taken {
						cond = found
					}
					rt.If(cond, func(p *sqlgen.Pipeline) { report = sh.queue(p) })
				}
				o.Err = errOf(flush())
				if tx != nil {
					o.Err += " / commit: " + errOf(tx.Commit())
				}
				o.State, o.Report = gateSnapshot(t, db), report()
				return o
			}
			for i := lane; i < len(jobs); i += testLanes {
				sh, mode := jobs[i].sh, jobs[i].mode
				t.Run(strings.ReplaceAll(sh.name+"/"+mode.name, " ", "_"), func(t *testing.T) {
					refused, _ := refusedOnce.LoadOrStore(sh.name, sync.OnceValue(func() string {
						return run(t, seqDB, seqQ, gateModes[0], sh).Err
					}))
					if err := refused.(func() string)(); err != "" {
						t.Skipf("the server refuses the statement: %s", err)
					}
					seq, wire := run(t, seqDB, seqQ, mode, sh), run(t, wireDB, wireQ, mode, sh)
					if seq.Err != wire.Err || seq.State != wire.State || seq.Report != wire.Report {
						t.Fatalf("wire diverges from sequential:\n  sequential %+v\n  wire       %+v", seq, wire)
					}
					if mode.unchange && wire.State != gateTableInit {
						t.Fatalf("a write whose gate is false changed the table: %s (err %q)", wire.State, wire.Err)
					}
					// A gated statement without a sound place for its gates runs sequentially, counted.
					wantSeq := (e.isMySQL() || mode.pgGated) && sh.fallback
					var fallbacks uint64
					if wantSeq {
						fallbacks = 1
					}
					counted := wire.reasons[sqlgen.FallbackStatement]
					if wire.seq != fallbacks || wire.wire != 1-fallbacks || counted != fallbacks {
						t.Fatalf("want %d sequential pipelines (FallbackStatement), got wire=%d sequential=%d "+
							"reasons=%v", fallbacks, wire.wire, wire.seq, wire.reasons)
					}
				})
			}
		})
	})
}
