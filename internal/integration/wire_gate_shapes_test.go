package integration

// Write shapes inside an If arm (taken and not) and after a failed assertion: the single-round-trip path must
// give the outcome of the sequential one (error, table, futures), and a write whose gate is false must change
// nothing. A shape whose gates have a sound place in the statement runs gated in the batch; any other runs
// sequentially, counted as FallbackStatement (gatemy / gatepg sqlgen.yaml list the shapes and which they are).

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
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

func my(p *sqlgen.Pipeline) *gatemy.Pipeline { return gatemy.WrapPipeline(p) }
func pg(p *sqlgen.Pipeline) *gatepg.Pipeline { return gatepg.WrapPipeline(p) }

// gateCorpus reads the shapes of a corpus (gatemy / gatepg sqlgen.yaml): every statement but GetN, queued through
// its generated method on wrap(p), an int64 parameter given arg and a []GateRow the rows {arg, 1}, {5, 2} (ID only
// for a row type without N). Its doc
// says "gated" or "sequential" (fallback), and "arg=N" (default 1).
func gateCorpus(t *testing.T, file string, wrap func(*sqlgen.Pipeline) any) []gateShape {
	t.Helper()
	var shapes []gateShape
	for _, st := range parseConfig(t, file).Statements {
		if st.Name == "GetN" {
			continue
		}
		words := strings.Fields(st.Doc)
		if len(words) == 0 || words[0] != "gated" && words[0] != "sequential" {
			t.Fatalf("%s: %s: doc %q does not start with gated or sequential", file, st.Name, st.Doc)
		}
		arg := int64(1)
		for _, w := range words[1:] {
			if _, err := fmt.Sscanf(w, "arg=%d", &arg); err != nil {
				t.Fatalf("%s: %s: doc %q: %v", file, st.Name, st.Doc, err)
			}
		}
		name := st.Name
		shapes = append(shapes, gateShape{name, words[0] == "sequential", func(p *sqlgen.Pipeline) func() string {
			m := reflect.ValueOf(wrap(p)).MethodByName(name)
			nIn := m.Type().NumIn()
			if m.Type().IsVariadic() {
				nIn-- // the optional columns of a RETURNING: all of them
			}
			in := make([]reflect.Value, nIn)
			for i := range in {
				switch typ := m.Type().In(i); typ.Kind() {
				case reflect.Int64:
					in[i] = reflect.ValueOf(arg)
				case reflect.Slice:
					in[i] = reflect.MakeSlice(typ, 2, 2)
					for j, row := range [][2]int64{{arg, 1}, {5, 2}} {
						in[i].Index(j).FieldByName("ID").SetInt(row[0])
						if n := in[i].Index(j).FieldByName("N"); n.IsValid() {
							n.SetInt(row[1])
						}
					}
				default:
					panic(fmt.Sprintf("%s: parameter of type %v", name, typ))
				}
			}
			future := m.Call(in)[0]
			return func() string {
				get := future.MethodByName("RowsAffected")
				if !get.IsValid() {
					get = future.MethodByName("Get")
				}
				out := get.Call(nil)
				return fmt.Sprintf("%v|%v", out[0].Interface(), !out[1].IsNil())
			}
		}})
	}
	return shapes
}

// gateUnslotted is a hand-written UPDATE whose descriptor has no place for gates but is not classified so (the
// generator never builds one): the renderer's backstop must send it sequentially rather than ungated.
func gateUnslotted(e engine) gateShape {
	kind, ph := genrt.EnginePostgres, "$1"
	if e.isMySQL() {
		kind, ph = genrt.EngineMySQL, "?"
	}
	before := "UPDATE sg_gate SET n = n + 1 WHERE id = "
	desc := genrt.RegisterDescriptor(kind, &genrt.QueryDescriptor{
		Name: "Unslotted", StmtVerb: genrt.VerbUpdate, StaticSQL: before + ph,
		Segments: []string{before, ""}, Slots: []genrt.Slot{{Kind: genrt.SlotScalar}},
	})
	return gateShape{"hand-written without gate slots", true, func(h *sqlgen.Pipeline) func() string {
		p := (*genrt.Pipeline)(h)
		args := genrt.AcquireArgsCap(1)
		*args = append(*args, int64(1))
		f := p.QueueExec(desc.StmtID, desc, genrt.RenderInput{}, genrt.MakeVariantKey(desc.StmtID, 0, 0, 0),
			p.Slot(desc.StmtID), args, nil)
		return func() string { n, err := f.RowsAffected(); return fmt.Sprintf("%d|%v", n, err != nil) }
	}}
}

const gateTableInit = "1:0,2:0,3:0,"

// gateDDL is the table of the gatemy / gatepg corpora.
const gateDDL = "CREATE TABLE sg_gate (id BIGINT PRIMARY KEY, n BIGINT NOT NULL DEFAULT 6)"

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
		var shapes []gateShape
		errOf := errKind
		switch {
		case e.isMySQL():
			shapes = gateCorpus(t, "gatemy/sqlgen.yaml", func(p *sqlgen.Pipeline) any { return my(p) })
			errOf = myErrKind
		case e.isPG():
			shapes = gateCorpus(t, "gatepg/sqlgen.yaml", func(p *sqlgen.Pipeline) any { return pg(p) })
		default:
			t.Skip("no single-round-trip path")
		}
		shapes = append(shapes, gateUnslotted(e))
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
