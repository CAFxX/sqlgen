package integration

// A kind: one operation whose statement matches several rows reports one row on every path: the row its
// future holds. Conditions, assertions and forwarded values see the same on the sequential and on the
// single-round-trip paths.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/integration/myq"
	"github.com/CAFxX/sqlgen/integration/pgq"
	"github.com/CAFxX/sqlgen/runtime"
)

// multiRowOutcome describes how a pipeline ended.
func multiRowOutcome(err error) string {
	var assert *runtime.AssertionError
	var arg *runtime.ArgError
	switch {
	case err == nil:
		return "ok"
	case errors.As(err, &assert):
		return fmt.Sprintf("assertion: want %d, got %d", assert.Want, assert.Got)
	case errors.As(err, &arg):
		return fmt.Sprintf("unresolved: the producer returned %d rows", arg.Got)
	}
	return "error: " + err.Error()
}

// oneRowCase queues operations over a statement that matches several rows and returns how to report the
// futures; want is the report followed by the outcome of the flush.
type oneRowCase[P any] struct {
	name  string
	build func(p P) (report func() string)
	want  string
}

func pgOneRowCases() []oneRowCase[*pgq.Pipeline] {
	taken := func(chains ...*runtime.IfChain[*pgq.Pipeline]) string {
		var sb strings.Builder
		for _, c := range chains {
			fmt.Fprintf(&sb, "%t,", c.Taken(0))
		}
		return sb.String()
	}
	return []oneRowCase[*pgq.Pipeline]{
		{"row count conditions", func(p *pgq.Pipeline) func() string {
			f := p.FwdIDsByStatus("new") // matches rows 1, 2 and 3
			f.AssertFound()
			noop := func(p *pgq.Pipeline) { p.CountOrgItems(1) }
			a := p.If(f.RowsGt(1), noop)
			b := p.If(f.RowsEq(1), noop)
			c := p.If(f.Found().And(f.RowsLt(2)), noop)
			d := p.If(f.RowsGe(2).Or(f.NotFound()), noop)
			g := p.FwdIDsByStatus("none")
			e := p.If(g.RowsEq(0), noop)
			return func() string {
				v, err := f.Get()
				return fmt.Sprint(v, err, " ", taken(a, b, c, d, e))
			}
		}, "1 <nil> false,true,true,false,true, ok"},
		{"AssertRows(1) holds", func(p *pgq.Pipeline) func() string {
			f := p.FwdIDsByStatus("new").AssertRows(1)
			return func() string { v, err := f.Get(); return fmt.Sprint(v, err) }
		}, "1 <nil> ok"},
		{"AssertRows(3) fails", func(p *pgq.Pipeline) func() string {
			p.FwdIDsByStatus("new").AssertRows(3)
			return nil
		}, " assertion: want 3, got 1"},
		{"AssertRows(3) fails next to a condition", func(p *pgq.Pipeline) func() string {
			f := p.FwdIDsByStatus("new").AssertRows(3)
			p.If(f.RowsGt(2), func(p *pgq.Pipeline) { p.CountOrgItems(1) })
			return nil
		}, " assertion: want 3, got 1"},
		{"column conditions hold of every matched row", func(p *pgq.Pipeline) func() string {
			f := p.GetItem(7).AssertRows(1)
			noop := func(p *pgq.Pipeline) { p.CountOrgItems(1) }
			a := p.If(pgq.GetItemWhere(f).ScoreAtLeast(10), noop)
			b := p.If(pgq.GetItemWhere(f).ScoreAtLeast(20), noop)
			c := p.If(f.RowsEq(1), noop)
			return func() string { return taken(a, b, c) }
		}, "true,false,true, ok"},
		{"a forwarded value needs a single row", func(p *pgq.Pipeline) func() string {
			f := p.FwdIDsByStatus("new")
			p.FwdSetScore(f.Arg(), f.Arg())
			return nil
		}, " unresolved: the producer returned 3 rows"},
		{"a producer of an untaken consumer", func(p *pgq.Pipeline) func() string {
			f := p.FwdIDsByStatus("new").AssertRows(1)
			a := p.If(f.RowsGt(1), func(p *pgq.Pipeline) { p.FwdSetScore(f.Arg(), f.Arg()) })
			return func() string { v, err := f.Get(); return fmt.Sprint(v, err, " ", taken(a)) }
		}, "1 <nil> false, ok"},
	}
}

func myOneRowCases() []oneRowCase[*myq.Pipeline] {
	taken := func(chains ...*runtime.IfChain[*myq.Pipeline]) string {
		var sb strings.Builder
		for _, c := range chains {
			fmt.Fprintf(&sb, "%t,", c.Taken(0))
		}
		return sb.String()
	}
	return []oneRowCase[*myq.Pipeline]{
		{"row count conditions", func(p *myq.Pipeline) func() string {
			f := p.FwdIDsByStatus("new")
			f.AssertFound()
			noop := func(p *myq.Pipeline) { p.CountOrgItems(1) }
			a := p.If(f.RowsGt(1), noop)
			b := p.If(f.RowsEq(1), noop)
			c := p.If(f.Found().And(f.RowsLt(2)), noop)
			d := p.If(f.RowsGe(2).Or(f.NotFound()), noop)
			g := p.FwdIDsByStatus("none")
			e := p.If(g.RowsEq(0), noop)
			return func() string {
				v, err := f.Get()
				return fmt.Sprint(v, err, " ", taken(a, b, c, d, e))
			}
		}, "1 <nil> false,true,true,false,true, ok"},
		{"AssertRows(1) holds", func(p *myq.Pipeline) func() string {
			f := p.FwdIDsByStatus("new").AssertRows(1)
			return func() string { v, err := f.Get(); return fmt.Sprint(v, err) }
		}, "1 <nil> ok"},
		{"AssertRows(3) fails", func(p *myq.Pipeline) func() string {
			p.FwdIDsByStatus("new").AssertRows(3)
			return nil
		}, " assertion: want 3, got 1"},
		{"AssertRows(3) fails next to a condition", func(p *myq.Pipeline) func() string {
			f := p.FwdIDsByStatus("new").AssertRows(3)
			p.If(f.RowsGt(2), func(p *myq.Pipeline) { p.CountOrgItems(1) })
			return nil
		}, " assertion: want 3, got 1"},
		{"column conditions hold of every matched row", func(p *myq.Pipeline) func() string {
			f := p.GetItem(7).AssertRows(1)
			noop := func(p *myq.Pipeline) { p.CountOrgItems(1) }
			a := p.If(myq.GetItemWhere(f).ScoreAtLeast(10), noop)
			b := p.If(myq.GetItemWhere(f).ScoreAtLeast(20), noop)
			c := p.If(f.RowsEq(1), noop)
			return func() string { return taken(a, b, c) }
		}, "true,false,true, ok"},
		{"a forwarded value needs a single row", func(p *myq.Pipeline) func() string {
			f := p.FwdIDsByStatus("new")
			p.FwdSetScore(f.Arg(), f.Arg())
			return nil
		}, " unresolved: the producer returned 3 rows"},
		{"a producer of an untaken consumer", func(p *myq.Pipeline) func() string {
			f := p.FwdIDsByStatus("new").AssertRows(1)
			a := p.If(f.RowsGt(1), func(p *myq.Pipeline) { p.FwdSetScore(f.Arg(), f.Arg()) })
			return func() string { v, err := f.Get(); return fmt.Sprint(v, err, " ", taken(a)) }
		}, "1 <nil> false, ok"},
	}
}

// runOneRowCases runs every case through run, which flushes what build queues in one of the ways a
// pipeline runs, on the sequential and on the wire connection.
func runOneRowCases[P any](t *testing.T, cases []oneRowCase[P], modes []string,
	run func(ctx context.Context, wire bool, mode string, build func(P)) error, stats func(wire bool) runtime.CacheStats) {
	t.Helper()
	ctx := ctxT(t)
	for _, mode := range modes {
		for _, c := range cases {
			for _, wire := range []bool{false, true} {
				var report func() string
				before := stats(wire).WirePipelines
				err := run(ctx, wire, mode, func(p P) { report = c.build(p) })
				got := ""
				if report != nil && err == nil {
					got = report()
				}
				if got += " " + multiRowOutcome(err); got != c.want {
					t.Errorf("%s, %s, wire=%v:\n got %q\nwant %q", mode, c.name, wire, got, c.want)
				}
				if wire && mode != "user transaction" && stats(wire).WirePipelines == before {
					t.Errorf("%s, %s: not run in a single round trip", mode, c.name)
				}
			}
		}
	}
}

func TestRealEnginePipelineOneRowOfMany(t *testing.T) {
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		// no primary key: the three rows of id 7 let a statement with declared conditions match several
		mustExec(t, db, "DROP TABLE IF EXISTS sg_items")
		mustExec(t, db, strings.Replace(itemsDDL, "PRIMARY KEY", "NOT NULL", 1))
		t.Cleanup(func() { _, _ = db.Exec("DROP TABLE IF EXISTS sg_items") })
		mustExec(t, db, "INSERT INTO sg_items VALUES (1, 1, 'a', 30, 'new'), (2, 1, 'b', 10, 'new'), (3, 1, 'c', 20, 'new'), "+
			"(7, 1, 'dup', 30, 'dup'), (7, 1, 'dup', 10, 'dup'), (7, 1, 'dup', 20, 'dup')")
		dsn := os.Getenv(e.env)
		modes := []string{"PipelineTx", "Flush"}
		if e.isPG() {
			dbs := map[bool]*sql.DB{false: db, true: openWire(t, dsn, true)}
			qs := map[bool]*pgq.Queries{false: pgq.New(dbs[false]), true: pgq.New(dbs[true])}
			run := func(ctx context.Context, wire bool, mode string, build func(*pgq.Pipeline)) error {
				if mode == "PipelineTx" {
					return qs[wire].PipelineTx(ctx, nil, func(p *pgq.Pipeline) error { build(p); return nil })
				}
				p := qs[wire].Pipeline(ctx)
				build(p)
				return p.Flush()
			}
			runOneRowCases(t, pgOneRowCases(), modes, run, func(wire bool) runtime.CacheStats { return qs[wire].CacheStats() })
			for _, q := range qs {
				_ = q.Close()
			}
			return
		}
		dbs := map[bool]*sql.DB{false: db, true: openMyWire(t, dsn, true)}
		qs := map[bool]*myq.Queries{false: myq.New(dbs[false]), true: myq.New(dbs[true])}
		run := func(ctx context.Context, wire bool, mode string, build func(*myq.Pipeline)) error {
			if mode == "PipelineTx" {
				return qs[wire].PipelineTx(ctx, nil, func(p *myq.Pipeline) error { build(p); return nil })
			}
			p := qs[wire].Pipeline(ctx)
			build(p)
			return p.Flush()
		}
		runOneRowCases(t, myOneRowCases(), modes, run, func(wire bool) runtime.CacheStats { return qs[wire].CacheStats() })
		for _, q := range qs {
			_ = q.Close()
		}
	})
}
