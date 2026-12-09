package integration

// A seeded, bounded differential fuzz for the MySQL / MariaDB single-round-trip path: random pipelines
// (reads, writes, assertions, nested If/Else on simple and compound conditions over any earlier
// operation, Abort; on MariaDB also INSERT / DELETE ... RETURNING) must behave identically on mysqlwire
// and on the sequential fallback -- same error kind, same final table state, same IfResult / future
// values -- in a PipelineTx, in a standalone Flush and in a user-managed transaction. Counterpart of
// wire_fuzz_test.go (same seeds), plus the compound-condition matrix of wire_cond_test.go.

import (
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen"
)

type myFuzzGen struct {
	rnd       *rand.Rand
	returning bool
	futs      []myFut
	kinds     []string
	ifs       []fuzzIf
	tries     []myTry
	trace     []string
	// conds are the futures and blocks whose conditions code queued here may use (see fuzzGen.conds)
	conds []myCondOf
	// avail are the forwarded values a consumer queued here may use (see fuzzGen.avail)
	avail []sqlgen.Arg[int64]
	// inserted counts the rows inserts added: each has an id of its own, so that the INSERT succeeds
	inserted int64
}

// inserts queues one to four INSERTs of new rows, which succeed: each records the key it generated in the batch,
// between the operations whose condition leaves a later If records and reads.
func (g *myFuzzGen) inserts(p myPipe, depth int) {
	for n := 1 + g.rnd.IntN(4); n > 0; n-- {
		g.inserted++
		id := 200 + g.inserted // disjoint from the ids the other operations touch
		g.tr(depth, "insert new %d", id)
		g.add("ins", p.InsertItem(id, 1, "n", int64(g.rnd.IntN(100)), "new"))
	}
}

// myCondOf is what a condition leaf can be over: a future, or (try set) the outcome of a Try block.
type myCondOf struct {
	f   myFut
	try myTry
}

// fwdArg returns a forwarded value in scope, or (sometimes, or when there is none) a plain one.
func (g *myFuzzGen) fwdArg() (sqlgen.Arg[int64], string) {
	if len(g.avail) == 0 || g.rnd.IntN(4) == 0 {
		v := int64(g.rnd.IntN(70))
		return sqlgen.Val(v), fmt.Sprint(v)
	}
	k := g.rnd.IntN(len(g.avail))
	return g.avail[k], fmt.Sprintf("v%d", k)
}

func (g *myFuzzGen) tr(depth int, f string, a ...any) {
	g.trace = append(g.trace, strings.Repeat("  ", depth)+fmt.Sprintf(f, a...))
}

func (g *myFuzzGen) add(kind string, f myFut) {
	g.kinds = append(g.kinds, kind)
	g.futs = append(g.futs, f)
	g.conds = append(g.conds, myCondOf{f: f})
}

// leaf returns a random condition over o.
func (g *myFuzzGen) leaf(o myCondOf) sqlgen.PipelineCond {
	if o.try != nil {
		if g.rnd.IntN(2) == 0 {
			return o.try.Committed()
		}
		return o.try.RolledBack()
	}
	f := o.f
	n := int64(g.rnd.IntN(3))
	if f.colPred != nil && g.rnd.IntN(5) == 0 {
		return f.colPred([]int64{20, 50}[g.rnd.IntN(2)])
	}
	c := f.src
	switch g.rnd.IntN(7) {
	case 0:
		return c.Found()
	case 1:
		return c.NotFound()
	case 2:
		return c.RowsEq(n)
	case 3:
		return c.RowsGt(n)
	case 4:
		return c.RowsGe(n)
	case 5:
		return c.RowsLt(n)
	default:
		return c.RowsLe(n)
	}
}

// cond returns a random condition: one leaf, or two to four leaves over any earlier operations combined
// with And / Or and optionally negated.
func (g *myFuzzGen) cond() sqlgen.PipelineCond {
	c := g.leaf(g.conds[g.rnd.IntN(len(g.conds))])
	for extra := g.rnd.IntN(3); extra > 0; extra-- {
		o := g.leaf(g.conds[g.rnd.IntN(len(g.conds))])
		switch g.rnd.IntN(3) {
		case 0:
			c = c.And(o)
		case 1:
			c = c.Or(o)
		default:
			c = o.And(c)
		}
		if g.rnd.IntN(4) == 0 {
			c = c.Not()
		}
	}
	if g.rnd.IntN(5) == 0 {
		c = c.Not()
	}
	return c
}

func (g *myFuzzGen) maybeAssertRows(depth int, f myFut, mod int) {
	if g.rnd.IntN(4) == 0 {
		x := int64(g.rnd.IntN(mod))
		f.assertRows(x)
		g.tr(depth, " assertRows %d", x)
	}
}

func (g *myFuzzGen) gen(p myPipe, depth, n int) {
	for i := 0; i < n; i++ {
		id := int64(g.rnd.IntN(5) + 1)
		k := g.rnd.IntN(20)
		if !g.returning && (k == 11 || k == 12) {
			k -= 11 // no RETURNING on MySQL: more plain writes instead
		}
		switch {
		case k == 0:
			f := p.InsertItem(id, 1, "n", int64(g.rnd.IntN(100)), "new")
			g.tr(depth, "insert %d", id)
			if g.rnd.IntN(3) == 0 {
				f.assertRows(1)
				g.tr(depth, " assert 1")
			}
			g.add("ins", f)
		case k == 1 || k == 2:
			f := p.AddScoreOne(int64(g.rnd.IntN(10)), id)
			g.tr(depth, "update %d", id)
			switch g.rnd.IntN(4) {
			case 0:
				f.assertRows(1)
				g.tr(depth, " assert 1")
			case 1:
				f.assertRows(0)
				g.tr(depth, " assert 0")
			}
			g.add("upd", f)
		case k == 3:
			f := p.DeleteItems([]int64{id, id + 1})
			g.tr(depth, "delete %d,%d", id, id+1)
			g.maybeAssertRows(depth, f, 3)
			g.add("del", f)
		case k == 4 || k == 5:
			f := p.GetItem(id)
			g.tr(depth, "get#%d %d", len(g.futs), id)
			if g.rnd.IntN(5) == 0 {
				f.assertFound()
				g.tr(depth, " assertFound")
			}
			g.add("get", f)
		case k == 6:
			f := p.ItemsByIDs([]int64{id, id + 1, id + 2})
			g.tr(depth, "many#%d %d..", len(g.futs), id)
			g.maybeAssertRows(depth, f, 4)
			g.add("many", f)
		case k == 7 || k == 8:
			if depth >= 3 || len(g.conds) == 0 {
				continue
			}
			cond := g.cond()
			if g.rnd.IntN(2) == 0 {
				// INSERTs between the leaves the condition records and where it is read: the If (a condition over
				// blocks only), or a leaf over a read queued behind them (which then binds it)
				g.inserts(p, depth)
				if g.rnd.IntN(2) == 0 {
					f := p.GetItem(id)
					g.tr(depth, "get#%d %d", len(g.futs), id)
					g.add("get", f)
					if l := g.leaf(myCondOf{f: f}); g.rnd.IntN(2) == 0 {
						cond = cond.And(l)
					} else {
						cond = cond.Or(l)
					}
				}
			}
			g.tr(depth, "if (%d futures so far)", len(g.futs))
			mark := len(g.avail)
			arm := func(label string, n int) func(myPipe) {
				return func(p myPipe) {
					if label != "" {
						g.tr(depth, "%s", label)
					}
					g.gen(p, depth+1, n)
					g.avail = g.avail[:mark]
				}
			}
			// a chain: If, up to two ElseIf (whose conditions may read the earlier arms' operations), an
			// optional Else
			c := p.If(cond, arm("", 1+g.rnd.IntN(3)))
			arms := 1
			for e := g.rnd.IntN(3); e > 0; e-- {
				c.ElseIf(g.cond(), arm("elseif", 1+g.rnd.IntN(2)))
				arms++
			}
			if g.rnd.IntN(2) == 0 {
				c.Else(arm("else", 1+g.rnd.IntN(2)))
				arms++
			}
			g.ifs = append(g.ifs, fuzzIf{c, arms})
		case k == 9 && depth > 0:
			g.tr(depth, "ABORT")
			p.Abort(errFuzzAbort)
		case k == 10:
			g.tr(depth, "setall")
			g.add("set", p.SetAllStatus([]string{"new", "active"}[g.rnd.IntN(2)]))
		case k == 11:
			var f myFut
			if g.rnd.IntN(2) == 0 {
				g.tr(depth, "insert returning %d", id)
				f = p.InsertItemReturning(id, 1, "r", int64(g.rnd.IntN(100)), "new")
			} else {
				g.tr(depth, "insert multi returning %d,%d", id, id+10)
				f = p.InsertItemsReturning([]myNew{
					{ID: id, Org: 1, Name: "r", Score: 5, Status: "new"},
					{ID: id + 10, Org: 1, Name: "r", Score: 6, Status: "new"},
				})
			}
			g.maybeAssertRows(depth, f, 3)
			g.add("insret", f)
		case k == 12:
			var f myFut
			if g.rnd.IntN(2) == 0 {
				g.tr(depth, "delete returning %d,%d", id, id+1)
				f = p.DeleteReturning([]int64{id, id + 1})
			} else {
				g.tr(depth, "delete one returning %d", id)
				f = p.DeleteOneReturning(id)
			}
			g.maybeAssertRows(depth, f, 3)
			g.add("delret", f)
		case k == 13 || k == 14:
			// a producer of a forwarded value: 0 or 1 rows, several rows, exactly one row, a RETURNING id
			// (MariaDB). Generated ids (LastInsertIDArg) are TestRealEngineForwardLastInsertID's: their values
			// depend on the AUTO_INCREMENT counter, which only a (slow) TRUNCATE per run would make repeatable.
			var f myFut
			var a sqlgen.Arg[int64]
			switch x := g.rnd.IntN(4); {
			case x == 0:
				f, a = p.FwdScoreOf(id)
				g.tr(depth, "v%d = score of %d", len(g.avail), id)
			case x == 1:
				st := []string{"new", "active"}[g.rnd.IntN(2)]
				f, a = p.FwdIDsByStatus(st)
				g.tr(depth, "v%d = ids with status %s", len(g.avail), st)
			case x == 2 || !g.returning:
				f, a = p.CountOrgItems(1)
				g.tr(depth, "v%d = count", len(g.avail))
			default:
				f, a = p.FwdInsertReturningID(id + int64(g.rnd.IntN(2))*30)
				g.tr(depth, "v%d = insert returning", len(g.avail))
			}
			if g.rnd.IntN(6) == 0 {
				f.assertFound()
				g.tr(depth, " assertFound")
			}
			g.avail = append(g.avail, a)
			g.add("fwd", f)
		case k == 15 || k == 16:
			// a consumer
			a, as := g.fwdArg()
			switch g.rnd.IntN(3) {
			case 0:
				b, bs := g.fwdArg()
				f := p.FwdSetScore(a, b)
				g.tr(depth, "set score=%s where id=%s", as, bs)
				if g.rnd.IntN(3) == 0 {
					f.assertRows(1)
					g.tr(depth, " assert 1")
				}
				g.add("fwdset", f)
			case 1:
				g.tr(depth, "items above %s", as)
				g.add("fwdabove", p.FwdItemsAbove(a))
			default:
				g.tr(depth, "insert %d score %s", id+40, as)
				g.add("fwdins", p.FwdInsertItem(id+40, a))
			}
		case k == 19:
			g.inserts(p, depth)
		case k >= 17:
			if depth >= 3 {
				continue
			}
			// a Try block, with an Else half of the time: what is queued in either is out of scope after it, but
			// for the forwarded values, which an If arm on the block's outcome may use
			marks, mark, num := len(g.conds), len(g.avail), len(g.tries)
			var made [2][]sqlgen.Arg[int64] // by the body, by the Else
			part := func(label string, n int, made *[]sqlgen.Arg[int64]) func(myPipe) {
				return func(p myPipe) {
					g.tr(depth, "%s#%d", label, num)
					g.gen(p, depth+1, n)
					*made = slices.Clone(g.avail[mark:])
					g.conds, g.avail = g.conds[:marks], g.avail[:mark]
				}
			}
			b := p.Try(part("try", 1+g.rnd.IntN(4), &made[0]))
			if g.rnd.IntN(2) == 0 {
				b.Else(part("else", 1+g.rnd.IntN(2), &made[1]))
			}
			g.tries = append(g.tries, b)
			g.conds = append(g.conds, myCondOf{try: b})
			for i, outcome := range []sqlgen.PipelineCond{b.Committed(), b.RolledBack()} {
				if len(made[i]) == 0 || g.rnd.IntN(2) == 0 {
					continue
				}
				g.tr(depth, "if try#%d %s, with its values", num, []string{"committed", "rolled back"}[i])
				c := p.If(outcome, func(p myPipe) {
					g.avail = append(g.avail, made[i]...)
					g.gen(p, depth+1, 1+g.rnd.IntN(2))
					g.avail = g.avail[:mark]
				})
				g.ifs = append(g.ifs, fuzzIf{c, 1})
			}
		}
	}
}

func myFuzzClassify(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, errFuzzAbort):
		return "abort"
	}
	return myErrKind(err)
}

// describe renders what a caller can observe after a successful flush; after a failed one the state of
// the individual futures is unspecified (which operations ran differs by design) and is not compared.
func (g *myFuzzGen) describe(err error) string {
	if err != nil {
		return ""
	}
	var sb strings.Builder
	for _, r := range g.ifs {
		fmt.Fprintf(&sb, "if(")
		for i := range r.arms {
			fmt.Fprintf(&sb, "%v,", r.c.Taken(i))
		}
		fmt.Fprintf(&sb, "%v)", r.c.Skipped())
	}
	for _, b := range g.tries {
		e := b.Err()
		fmt.Fprintf(&sb, " try[%s,rb=%v,sk=%v]", myFuzzClassify(e),
			errors.Is(e, sqlgen.ErrRolledBack), errors.Is(e, sqlgen.ErrBranchNotTaken))
	}
	for i, f := range g.futs {
		fmt.Fprintf(&sb, " %s[%s]", g.kinds[i], f.desc())
	}
	return sb.String()
}

// myFuzzRun executes the pipeline generated from seed in the given mode and returns everything an
// observer can see plus the generator trace.
func myFuzzRun(
	t *testing.T, e engine, pr myPair, wire bool, seed uint64, mode string,
) (outcome, trace string, wired bool) {
	t.Helper()
	mustExec(t, pr.admin, "DELETE FROM sg_items")
	mustExec(t, pr.admin, "INSERT INTO sg_items VALUES (1,1,'a',10,'new'),(2,1,'b',60,'new'),(3,1,'c',20,'new')")
	db := pr.seq
	if wire {
		db = pr.wire
	}
	q := myNewQueries(e, db)
	defer q.Close()
	defer func() { wired = q.CacheStats().WirePipelines > 0 }()
	var g *myFuzzGen
	build := func(p myPipe) error {
		g = &myFuzzGen{rnd: rand.New(rand.NewPCG(seed, 99)), returning: p.Returning()}
		g.gen(p, 0, 2+g.rnd.IntN(7))
		return nil
	}
	ctx := ctxT(t)
	var err error
	switch mode {
	case "PipelineTx":
		err = q.PipelineTx(ctx, build)
	case "standalone Flush":
		p, flush := q.Pipeline(ctx)
		_ = build(p)
		err = flush()
	case "user-managed tx":
		tx, berr := db.BeginTx(ctx, nil)
		if berr != nil {
			t.Fatal(berr)
		}
		p, flush := q.WithTx(tx).Pipeline(ctx)
		_ = build(p)
		err = flush()
		// A failed assertion, an Abort or a database error leaves the transaction usable (MySQL does not
		// abort a transaction on a statement error): both pools must agree, on what the caller's COMMIT keeps
		// as well, except behind a failed assertion on an operation that changed rows, whose effect the
		// sequential path keeps and the wire path undoes (myUndoneOnWire).
		_, lerr := tx.ExecContext(ctx, "SELECT 1")
		cerr := tx.Commit()
		state := mySnapshot(t, pr.admin)
		if myUndoneOnWire(err) {
			state = "not compared"
		}
		return myFuzzClassify(err) + "|later=" + myFuzzClassify(lerr) + "|commit=" + myFuzzClassify(cerr) +
			"|" + state + "|" + g.describe(err), strings.Join(g.trace, "\n"), false
	}
	return myFuzzClassify(err) + "|" + mySnapshot(t, pr.admin) + "|" + g.describe(err),
		strings.Join(g.trace, "\n"), false
}

func TestRealEngineMySQLPipelineDifferentialFuzz(t *testing.T) {
	t.Parallel()
	perMode := 100 * envFuzzScale()
	forEachServer(t, func(t *testing.T, e engine) {
		if !e.isMySQL() {
			t.Skip("MySQL-protocol engines only")
		}
		inLanes(t, e, func(t *testing.T, e engine, db *sql.DB, lane int) {
			dsn := e.dsn
			setupItems(t, db)
			pr := openMyPair(t, db, dsn)
			bad, fwd, unresolved, ran, tried, triedWire, rolledBack := 0, 0, 0, 0, 0, 0, 0
			for mi, mode := range []string{"PipelineTx", "standalone Flush", "user-managed tx"} {
				for i := lane; i < perMode; i += testLanes {
					ran++
					seed := uint64(1000*(mi+1) + i) // fixed seeds: a failure names the seed and is reproducible
					w, wtrace, wired := myFuzzRun(t, e, pr, true, seed, mode)
					s, _, _ := myFuzzRun(t, e, pr, false, seed, mode)
					if strings.Contains(wtrace, " = ") {
						fwd++
					}
					if strings.Contains(wtrace, "try#") {
						tried++
						rolledBack += strings.Count(w, "rb=true")
						if wired {
							triedWire++
						}
					}
					if strings.Contains(w, "ErrArgUnresolved") {
						unresolved++
					}
					if w != s {
						bad++
						if bad <= 5 {
							t.Errorf("[%s seed=%d] wire diverges from sequential\n wire : %s\n "+
								"plain: %s\n generated:\n%s",
								mode, seed, w, s, wtrace)
						}
					}
				}
			}
			t.Logf("%d of %d pipelines forwarded values, %d failed with ErrArgUnresolved; "+
				"%d had Try blocks, %d of them ran in one batch, %d blocks were rolled back",
				fwd, ran, unresolved, tried, triedWire, rolledBack)
			// the blocks must not keep the fuzzed pipelines off the single-round-trip path (some are, for their
			// statements, as without blocks; and those in a transaction the caller began, where blocks run
			// sequentially)
			if tried > 0 && triedWire*3 < tried {
				t.Errorf("only %d of %d pipelines with Try blocks ran in one batch", triedWire, tried)
			}
			if bad > 0 {
				t.Errorf("%d of %d pipelines diverged", bad, ran)
			}
		})
	})
}

// --- compound conditions ----------------------------------------------------------------------------

// myCondOps are the operations a compound condition is built from. Over the fixture rows (ids 1..4):
// d deletes nothing (0 rows), u updates one row, g finds id 3, m finds nothing, s finds two rows, r
// returns two rows (a RETURNING insert on MariaDB, a read of two rows on MySQL, which has no RETURNING).
// skipped sits in a branch that is never taken.
type myCondOps struct {
	d, u, g, m, s, r, skipped myFut
}

type myCondVariant struct {
	name string
	mk   func(o myCondOps) sqlgen.PipelineCond
}

// myScoreLiteral is ScoreAtLeast<n> of the future (n is 0, 10, 20, 30 or 31): the threshold is a constant of the SQL,
// not a bound parameter like f.colPred(n).
func myScoreLiteral(f myFut, n int64) sqlgen.PipelineCond {
	switch n {
	case 0:
		return f.items.ScoreNonNegative()
	case 10:
		return f.items.ScoreAtLeast10()
	case 20:
		return f.items.ScoreAtLeast20()
	case 30:
		return f.items.ScoreAtLeast30()
	case 31:
		return f.items.ScoreAtLeast31()
	}
	panic("no literal ScoreAtLeast declared for this threshold")
}

var myCondVariants = []myCondVariant{
	// single leaves
	{"d.Found", func(o myCondOps) sqlgen.PipelineCond { return o.d.src.Found() }},
	{"d.NotFound", func(o myCondOps) sqlgen.PipelineCond { return o.d.src.NotFound() }},
	{"d.Eq0", func(o myCondOps) sqlgen.PipelineCond { return o.d.src.RowsEq(0) }},
	{"d.Gt0", func(o myCondOps) sqlgen.PipelineCond { return o.d.src.RowsGt(0) }},
	{"d.Ge0", func(o myCondOps) sqlgen.PipelineCond { return o.d.src.RowsGe(0) }},
	{"d.Lt1", func(o myCondOps) sqlgen.PipelineCond { return o.d.src.RowsLt(1) }},
	{"d.Le0", func(o myCondOps) sqlgen.PipelineCond { return o.d.src.RowsLe(0) }},
	{"!d.Found", func(o myCondOps) sqlgen.PipelineCond { return o.d.src.Found().Not() }},
	// two operations, both orders
	{"d.NotFound&g.Found", func(o myCondOps) sqlgen.PipelineCond { return o.d.src.NotFound().And(o.g.src.Found()) }},
	{"g.Found&d.NotFound", func(o myCondOps) sqlgen.PipelineCond { return o.g.src.Found().And(o.d.src.NotFound()) }},
	{"get.Found&del.Eq0", func(o myCondOps) sqlgen.PipelineCond { return o.g.src.Found().And(o.d.src.RowsEq(0)) }},
	{"!(d.NotFound&g.Found)", func(o myCondOps) sqlgen.PipelineCond {
		return o.d.src.NotFound().And(o.g.src.Found()).Not()
	}},
	{"d.Found|g.Found", func(o myCondOps) sqlgen.PipelineCond { return o.d.src.Found().Or(o.g.src.Found()) }},
	{"d.Found|m.Found", func(o myCondOps) sqlgen.PipelineCond { return o.d.src.Found().Or(o.m.src.Found()) }},
	{"g.Found&m.NotFound", func(o myCondOps) sqlgen.PipelineCond { return o.g.src.Found().And(o.m.src.NotFound()) }},
	{"m.Found|g.NotFound", func(o myCondOps) sqlgen.PipelineCond { return o.m.src.Found().Or(o.g.src.NotFound()) }},
	{"u.Eq1&s.Ge2", func(o myCondOps) sqlgen.PipelineCond {
		return o.u.src.RowsEq(1).And(o.s.src.RowsGe(2))
	}},
	{"s.Gt1&u.Lt1", func(o myCondOps) sqlgen.PipelineCond {
		return o.s.src.RowsGt(1).And(o.u.src.RowsLt(1))
	}},
	{"s.Le1|u.Le1", func(o myCondOps) sqlgen.PipelineCond { return o.s.src.RowsLe(1).Or(o.u.src.RowsLe(1)) }},
	{"r.Eq2&d.Eq0", func(o myCondOps) sqlgen.PipelineCond {
		return o.r.src.RowsEq(2).And(o.d.src.RowsEq(0))
	}},
	{"r.Found&!d.Found", func(o myCondOps) sqlgen.PipelineCond { return o.r.src.Found().And(o.d.src.Found().Not()) }},
	// column predicates
	{"g.cond(true)", func(o myCondOps) sqlgen.PipelineCond { return myScoreLiteral(o.g, 30) }},
	{"g.cond(false)&d.NotFound", func(o myCondOps) sqlgen.PipelineCond {
		return myScoreLiteral(o.g, 31).And(o.d.src.NotFound())
	}},
	{"d.NotFound&g.cond(true)", func(o myCondOps) sqlgen.PipelineCond {
		return o.d.src.NotFound().And(myScoreLiteral(o.g, 30))
	}},
	{"s.cond(all)&u.Found", func(o myCondOps) sqlgen.PipelineCond {
		return myScoreLiteral(o.s, 10).And(o.u.src.Found())
	}},
	{"!s.cond(some)|d.Found", func(o myCondOps) sqlgen.PipelineCond {
		return myScoreLiteral(o.s, 20).Not().Or(o.d.src.Found())
	}},
	{"m.cond&g.Found", func(o myCondOps) sqlgen.PipelineCond {
		return myScoreLiteral(o.m, 0).And(o.g.src.Found())
	}},
	// the server evaluates the predicate on every path: NULL is not TRUE (and its negation is), bound
	// arguments, SQL-only functions, several columns on one future
	{"g.cond(NULL)", func(o myCondOps) sqlgen.PipelineCond {
		return o.g.items.NullScore()
	}},
	{"!g.cond(NULL)&d.NotFound", func(o myCondOps) sqlgen.PipelineCond {
		return o.g.items.NullScore().Not().And(o.d.src.NotFound())
	}},
	{"g.cond&!g.cond(args)", func(o myCondOps) sqlgen.PipelineCond {
		return o.g.items.ScoreNameOther(30, "n3", "zz").And(o.g.colPred(31).Not())
	}},
	{"s.cond(fn)&g.Found", func(o myCondOps) sqlgen.PipelineCond {
		return o.s.items.NameLength(2).And(o.g.src.Found())
	}},
	// three operations, nested
	{"(d.NotFound&g.Found)&s.Eq2", func(o myCondOps) sqlgen.PipelineCond {
		return o.d.src.NotFound().And(o.g.src.Found()).And(o.s.src.RowsEq(2))
	}},
	{"d.NotFound&(g.Found|m.Found)", func(o myCondOps) sqlgen.PipelineCond {
		return o.d.src.NotFound().And(o.g.src.Found().Or(o.m.src.Found()))
	}},
	{"!(m.Found|d.Found)&u.Found", func(o myCondOps) sqlgen.PipelineCond {
		return o.m.src.Found().Or(o.d.src.Found()).Not().And(o.u.src.Found())
	}},
	{"(g.Found&m.Found)|(d.NotFound&s.Gt1)", func(o myCondOps) sqlgen.PipelineCond {
		return o.g.src.Found().And(o.m.src.Found()).Or(o.d.src.NotFound().And(o.s.src.RowsGt(1)))
	}},
	{"!(d.Found|(g.Found&!m.Found))", func(o myCondOps) sqlgen.PipelineCond {
		return o.d.src.Found().Or(o.g.src.Found().And(o.m.src.Found().Not())).Not()
	}},
	{"same op twice", func(o myCondOps) sqlgen.PipelineCond {
		return o.g.src.Found().And(o.g.src.RowsEq(1)).And(o.d.src.NotFound())
	}},
	// operations that never ran (their branch was not taken) count as false, also under Not
	{"skipped.Found|d.NotFound", func(o myCondOps) sqlgen.PipelineCond {
		return o.skipped.src.Found().Or(o.d.src.NotFound())
	}},
	{"skipped.NotFound&g.Found", func(o myCondOps) sqlgen.PipelineCond {
		return o.skipped.src.NotFound().And(o.g.src.Found())
	}},
	{"!skipped.Found&g.Found", func(o myCondOps) sqlgen.PipelineCond {
		return o.skipped.src.Found().Not().And(o.g.src.Found())
	}},
	{"skipped.NotFound", func(o myCondOps) sqlgen.PipelineCond { return o.skipped.src.NotFound() }},
	{"!skipped.Found", func(o myCondOps) sqlgen.PipelineCond { return o.skipped.src.Found().Not() }},
}

// myCondScenarios builds one scenario per variant: the operations run, then an If on the variant picks
// between two writes; a second If over the negated condition checks that binding never mutates it.
func myCondScenarios() []myScn {
	var out []myScn
	for _, v := range myCondVariants {
		out = append(out, myScn{
			name: "cond " + v.name,
			build: func(p myPipe) ([]ifRes, func() string) {
				var o myCondOps
				o.d = p.DeleteItems([]int64{98, 99})
				o.u = p.AddScoreOne(1, 1)
				o.g = p.GetItem(3)
				o.m = p.GetItem(999)
				o.s = p.ItemsByIDs([]int64{1, 2})
				if p.Returning() {
					o.r = p.InsertItemsReturning([]myNew{
						{ID: 70, Org: 7, Name: "r1", Status: "x"},
						{ID: 71, Org: 7, Name: "r2", Status: "x"},
					})
				} else {
					o.r = p.ItemsByIDs([]int64{3, 4})
				}
				// never taken: m finds nothing
				p.If(o.m.src.Found(), func(p myPipe) { o.skipped = p.GetItem(2) })
				cond := v.mk(o)
				r1 := p.If(cond,
					func(p myPipe) { p.AddScoreOne(1000, 2) }).Else(func(p myPipe) { p.AddScoreOne(7, 4) })
				// the same condition value again, and its negation: both must still be intact
				r2 := p.If(cond.Not(), func(p myPipe) { p.AddScoreOne(100000, 3) })
				return []ifRes{r1, r2}, nil
			},
		})
	}
	return out
}

func TestRealEngineMySQLPipelineCompoundConditions(t *testing.T) {
	t.Parallel()
	forEachServer(t, func(t *testing.T, e engine) {
		if !e.isMySQL() {
			t.Skip("MySQL-protocol engines only")
		}
		var cases []myCase
		for _, mode := range myModes {
			for _, sc := range myCondScenarios() {
				cases = append(cases, myCase{mode, sc})
			}
		}
		runMyMatrix(t, e, cases)
	})
}
