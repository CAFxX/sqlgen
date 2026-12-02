package integration

// Statements whose top-level WITH holds a data-modifying CTE (WITH ins AS (INSERT ... RETURNING ...) SELECT ...):
// PostgreSQL, CockroachDB and YugabyteDB accept such a WITH only at the top level of a statement, so the
// single-round-trip wrapper (an assertion, a condition, a forwarded value) hoists the CTE list into its own WITH
// instead of nesting the statement in a CTE. The wire path must give the rows, the state, the errors and the
// condition outcomes of the sequential one, in one round trip; an operation that cannot be gated (a data-modifying
// CTE runs whether or not anything reads it) runs sequentially and says so in CacheStats, never differently.

import (
	"database/sql"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/integration/ctepg"
	"github.com/CAFxX/sqlgen/runtime"
)

// cteOp is one queued operation: what a mode may do with it.
type cteOp struct {
	rows   int64                       // rows the operation yields (affects), from the fixture
	assert func(n int64)               // queue AssertRows(n)
	cond   func() runtime.PipelineCond // Found()
	arg    func() runtime.Arg[int64]   // the forwarded value, nil when the statement has no single column
	report func() string               // the futures' values
}

type cteBase struct {
	name    string
	dataMod bool // a CTE of the statement modifies data
	queue   func(p *ctepg.Pipeline) cteOp
}

func sliceOp[T any](f *runtime.SliceFuture[T], rows int64) cteOp {
	return cteOp{rows: rows, assert: func(n int64) { f.AssertRows(n) }, cond: f.Found,
		report: func() string { v, err := f.Get(); return fmt.Sprintf("%v|%v", v, err) }}
}

func rowOp(f *runtime.RowFuture[int64]) cteOp {
	return cteOp{rows: 1, assert: func(n int64) { f.AssertRows(n) }, cond: f.Found, arg: f.Arg,
		report: func() string { v, err := f.Get(); return fmt.Sprintf("%v|%v", v, err) }}
}

func execOp(f *runtime.ExecFuture, rows int64) cteOp {
	return cteOp{rows: rows, assert: func(n int64) { f.AssertRows(n) }, cond: f.Found,
		report: func() string { n, err := f.RowsAffected(); return fmt.Sprintf("%d|%v", n, err) }}
}

var cteBases = []cteBase{
	{"insert returning (the reporter's repro)", true, func(p *ctepg.Pipeline) cteOp { return sliceOp(p.InsReturning(10, "k10"), 1) }},
	{"insert then insert returning", true, func(p *ctepg.Pipeline) cteOp { return rowOp(p.InsThenLog(11, "k11", "n")) }},
	{"delete then insert (exec)", true, func(p *ctepg.Pipeline) cteOp { return execOp(p.MoveRows(103), 2) }},
	{"recursive", true, func(p *ctepg.Pipeline) cteOp { return sliceOp(p.RecursiveIns(20, 22), 3) }},
	{"column list and MATERIALIZED", true, func(p *ctepg.Pipeline) cteOp { return sliceOp(p.MatIns(30, "m"), 1) }},
	{"slice parameter in the CTE", true, func(p *ctepg.Pipeline) cteOp { return execOp(p.DeleteIDs([]int64{101, 102}), 1) }},
	{"tuple parameter in the CTE", true, func(p *ctepg.Pipeline) cteOp {
		return sliceOp(p.InsRows([]ctepg.NewA{{ID: 40, K: "p"}, {ID: 41, K: "q"}}), 2)
	}},
	{"comments and literals", true, func(p *ctepg.Pipeline) cteOp { return sliceOp(p.Lexing(50, "lex"), 1) }},
	{"ordered", true, func(p *ctepg.Pipeline) cteOp {
		return sliceOp(p.InsOrdered([]ctepg.NewA{{ID: 60, K: "b"}, {ID: 61, K: "z"}, {ID: 62, K: "a"}}), 3)
	}},
	{"optional block", true, func(p *ctepg.Pipeline) cteOp {
		return sliceOp(p.InsFiltered(ctepg.InsFilteredParams{Rows: []ctepg.NewA{{ID: 70, K: "a"}, {ID: 71, K: "b"}, {ID: 72, K: "c"}}, MinID: 70, Big: true}), 2)
	}},
	{"one row (a SELECT)", true, func(p *ctepg.Pipeline) cteOp { return rowOp(p.InsOne(80, "o")) }},
	{"duplicate key", true, func(p *ctepg.Pipeline) cteOp { return sliceOp(p.InsReturning(101, "dup"), 1) }},
	{"read-only WITH (control)", false, func(p *ctepg.Pipeline) cteOp { return sliceOp(p.ReadOnly(102), 2) }},
	{"WITH in a subquery (control)", false, func(p *ctepg.Pipeline) cteOp { return sliceOp(p.Subquery(), 1) }},
}

// cteMode decorates the operation: how it is asserted, conditioned, forwarded or gated.
type cteMode struct {
	name string
	// gated: the operation is queued inside an If arm, which a data-modifying CTE cannot be.
	gated bool
	run   func(p *ctepg.Pipeline, queue func(p *ctepg.Pipeline) cteOp) (report func() string, ifs []ifRes, ok bool)
}

var cteModes = []cteMode{
	{"plain", false, func(p *ctepg.Pipeline, queue func(*ctepg.Pipeline) cteOp) (func() string, []ifRes, bool) {
		return queue(p).report, nil, true
	}},
	{"assert", false, func(p *ctepg.Pipeline, queue func(*ctepg.Pipeline) cteOp) (func() string, []ifRes, bool) {
		op := queue(p)
		op.assert(op.rows)
		return op.report, nil, true
	}},
	{"assert fails", false, func(p *ctepg.Pipeline, queue func(*ctepg.Pipeline) cteOp) (func() string, []ifRes, bool) {
		op := queue(p)
		op.assert(op.rows + 1)
		return op.report, nil, true
	}},
	{"condition", false, func(p *ctepg.Pipeline, queue func(*ctepg.Pipeline) cteOp) (func() string, []ifRes, bool) {
		op := queue(p)
		r := p.If(op.cond(), func(p *ctepg.Pipeline) { p.UseID(runtime.Val(int64(900)), "then") }).
			Else(func(p *ctepg.Pipeline) { p.UseID(runtime.Val(int64(901)), "else") })
		return op.report, []ifRes{r}, true
	}},
	{"forwarded value", false, func(p *ctepg.Pipeline, queue func(*ctepg.Pipeline) cteOp) (func() string, []ifRes, bool) {
		op := queue(p)
		if op.arg == nil {
			return nil, nil, false
		}
		p.UseID(op.arg(), "fwd").AssertRows(1)
		return op.report, nil, true
	}},
	{"assert and condition and forwarded value", false, func(p *ctepg.Pipeline, queue func(*ctepg.Pipeline) cteOp) (func() string, []ifRes, bool) {
		op := queue(p)
		if op.arg == nil {
			return nil, nil, false
		}
		op.assert(op.rows)
		r := p.If(op.cond(), func(p *ctepg.Pipeline) { p.UseID(op.arg(), "arm") })
		return op.report, []ifRes{r}, true
	}},
	{"in an If arm that runs", true, func(p *ctepg.Pipeline, queue func(*ctepg.Pipeline) cteOp) (func() string, []ifRes, bool) {
		var rep func() string
		r := p.If(p.ListA().Found(), func(p *ctepg.Pipeline) { rep = queue(p).report })
		return func() string {
			if rep == nil {
				return ""
			}
			return rep()
		}, []ifRes{r}, true
	}},
	{"in an If arm that does not run", true, func(p *ctepg.Pipeline, queue func(*ctepg.Pipeline) cteOp) (func() string, []ifRes, bool) {
		var rep func() string
		r := p.If(p.ListA().NotFound(), func(p *ctepg.Pipeline) { rep = queue(p).report })
		return func() string {
			if rep == nil {
				return ""
			}
			return rep()
		}, []ifRes{r}, true
	}},
}

var cteDDL = []string{
	"CREATE TABLE sg_cte_a (id BIGINT PRIMARY KEY, k TEXT NOT NULL)",
	"CREATE TABLE sg_cte_b (id BIGINT PRIMARY KEY, note TEXT NOT NULL)",
}

func setupCTE(t *testing.T, db *sql.DB) {
	t.Helper()
	mustExec(t, db, "DROP TABLE IF EXISTS sg_cte_a")
	mustExec(t, db, "DROP TABLE IF EXISTS sg_cte_b")
	for _, ddl := range cteDDL {
		mustExec(t, db, ddl)
	}
	t.Cleanup(func() {
		_, _ = db.Exec("DROP TABLE IF EXISTS sg_cte_a")
		_, _ = db.Exec("DROP TABLE IF EXISTS sg_cte_b")
	})
}

func resetCTE(t *testing.T, db *sql.DB) {
	t.Helper()
	// one statement, so one turn (a turn costs milliseconds on the distributed engines)
	mustExec(t, db, "DELETE FROM sg_cte_a; DELETE FROM sg_cte_b; INSERT INTO sg_cte_a VALUES (101, 'a'), (102, 'b'), (103, 'c'); INSERT INTO sg_cte_b VALUES (1, 'x'), (2, 'y'), (101, 'z')")
}

func cteSnapshot(t *testing.T, db *sql.DB) string {
	t.Helper()
	rows, err := db.Query("SELECT 'a', id, k FROM sg_cte_a UNION ALL SELECT 'b', id, note FROM sg_cte_b ORDER BY 1, 2")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var sb strings.Builder
	for rows.Next() {
		var tbl, s string
		var id int64
		if err := rows.Scan(&tbl, &id, &s); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&sb, "%s%d/%s;", tbl, id, s)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return sb.String()
}

func TestRealEnginePipelineDataModifyingCTE(t *testing.T) {
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("data-modifying CTEs and the hoisting wrapper exist for the $N (PostgreSQL-protocol) dialect")
		}
		dsn := os.Getenv(e.env)
		setupCTE(t, db)
		seqDB, wireDB := openWire(t, dsn, false), openWire(t, dsn, true)
		for _, base := range cteBases {
			for _, mode := range cteModes {
				t.Run(base.name+"/"+mode.name, func(t *testing.T) {
					if e.family == famYugabyte && base.name == "duplicate key" && mode.name == "assert fails" {
						// YugabyteDB checks a unique key after the statement's other CTEs ran, so the failed
						// assertion is reported instead of the violation of the same statement, which the
						// sequential path reports ("Known divergences", row 13). Every other mode is compared.
						t.Skip("Known divergences, row 13")
					}
					type outcome struct {
						Err, State, Report string
						Taken              []bool
						Stats              runtime.CacheStats
					}
					run := func(wire bool) (o outcome, applicable bool) {
						resetCTE(t, db)
						d := seqDB
						opts := []runtime.CacheOption{}
						if wire {
							d = wireDB
							if !mode.gated {
								opts = append(opts, runtime.WithWire(runtime.WireRequired)) // a fallback is an error
							}
						}
						q := ctepg.New(d, opts...)
						var report func() string
						var ifs []ifRes
						applicable = true
						err := q.PipelineTx(ctxT(t), nil, func(p *ctepg.Pipeline) error {
							report, ifs, applicable = mode.run(p, base.queue)
							return nil
						})
						if !applicable {
							return o, false
						}
						o.Err, o.State = errKind(err), cteSnapshot(t, db)
						for _, r := range ifs {
							o.Taken = append(o.Taken, takenArms(r)...)
						}
						if report != nil {
							o.Report = report()
						}
						o.Stats = q.CacheStats()
						return o, true
					}
					seq, ok := run(false)
					if !ok {
						t.Skip("the statement has no single output column to forward")
					}
					wire, _ := run(true)
					t.Logf("sequential: %+v", seq)
					t.Logf("wire:       %+v", wire)
					if seq.Err != wire.Err || seq.State != wire.State || seq.Report != wire.Report || !slices.Equal(seq.Taken, wire.Taken) {
						t.Fatalf("wire pipeline diverges from sequential fallback:\n  sequential %+v\n  wire       %+v", seq, wire)
					}
					switch {
					case mode.gated && base.dataMod:
						// declined, observably: one sequential pipeline, counted as a statement fallback
						if wire.Stats.WirePipelines != 0 || wire.Stats.SequentialPipelines != 1 || wire.Stats.FallbackReasons[runtime.FallbackStatement] != 1 {
							t.Fatalf("a gated data-modifying CTE must run sequentially and be counted: wire=%d sequential=%d reasons=%v",
								wire.Stats.WirePipelines, wire.Stats.SequentialPipelines, wire.Stats.FallbackReasons)
						}
					case wire.Stats.WirePipelines != 1 || wire.Stats.SequentialPipelines != 0:
						t.Fatalf("expected one single-round-trip pipeline, got wire=%d sequential=%d reasons=%v",
							wire.Stats.WirePipelines, wire.Stats.SequentialPipelines, wire.Stats.FallbackReasons)
					}
				})
			}
		}
	})
}

// A placeholder inside ARRAY[...] is a placeholder: the brackets are the array constructor, not an identifier quote.
func TestRealEnginePlaceholdersInArrayConstructors(t *testing.T) {
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("array constructors are PostgreSQL syntax")
		}
		setupCTE(t, db)
		resetCTE(t, db)
		q := ctepg.New(db)
		defer q.Close()
		rows, err := q.ArrayIDs(ctxT(t), 101, 103, 20)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != 2 || rows[0].ID != 101 || rows[1].ID != 103 {
			t.Fatalf("rows = %+v, want ids 101 and 103", rows)
		}
	})
}
