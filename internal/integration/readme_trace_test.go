package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/internal/integration/myq"
	"github.com/CAFxX/sqlgen/internal/integration/pgq"
)

// sell is the use case of the README's "See what runs", in one PipelineTx: take qty of the stock (the score) of an
// item, or backorder it when it is short, and flag what is left. The README shows this code with store for pgq.
func sell(ctx context.Context, q *pgq.Queries, id, qty int64) error {
	return q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error {
		p.Try(func(p *pgq.Pipeline) {
			p.TakeStock(qty, id).AssertRows(1) // short of stock: no row changes, and the block is rolled back
			left := pgq.GetItemWhere(p.GetItem(id).AssertFound())
			p.If(left.SoldOut(), func(p *pgq.Pipeline) { p.SetStatus("soldout", id) }).
				ElseIf(left.LowStock(10), func(p *pgq.Pipeline) { p.SetStatus("restock", id) }).
				Else(func(p *pgq.Pipeline) { p.SetStatus("ok", id) })
		}).Else(func(p *pgq.Pipeline) { p.SetStatus("backordered", id) })
		return nil
	})
}

// sellMy is sell for the MySQL flavor.
func sellMy(ctx context.Context, q *myq.Queries, id, qty int64) error {
	return q.PipelineTx(ctx, nil, func(p *myq.Pipeline) error {
		p.Try(func(p *myq.Pipeline) {
			p.TakeStock(qty, id).AssertRows(1)
			left := myq.GetItemWhere(p.GetItem(id).AssertFound())
			p.If(left.SoldOut(), func(p *myq.Pipeline) { p.SetStatus("soldout", id) }).
				ElseIf(left.LowStock(10), func(p *myq.Pipeline) { p.SetStatus("restock", id) }).
				Else(func(p *myq.Pipeline) { p.SetStatus("ok", id) })
		}).Else(func(p *myq.Pipeline) { p.SetStatus("backordered", id) })
		return nil
	})
}

// The turns a trace reports are the turns an independent counter (testdb.CountTurns) sees, for random units of
// work through pgxwire: calls (chunked ones included), pipelines, PipelineTx, and InTx transactions (whose trace
// holds, and counts, the units run in them) that commit or roll back, on the single round trip or not. Every
// transaction trace has one outcome, the one the database shows.
func TestRealEngineTraceTurnsAreCounted(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() || e.name == "cockroach" || e.name == "yugabyte" {
			t.Skip("PostgreSQL only: the others add turns of their own (retries, ping)")
		}
		seedItems(t, db)
		ctx := ctxT(t)
		seed := uint64(time.Now().UnixNano())
		t.Logf("seed %d", seed)
		r := rand.New(rand.NewPCG(seed, 9))
		for _, mode := range []sqlgen.WireMode{sqlgen.WirePreferred, sqlgen.WireOff} {
			wdb, turns := countingDB(t, e.dsn, true)
			var seen traces
			// Two rows of ApplyDeltas per chunk: a call of three or four is chunked, its chunks one batch on the wire.
			q := pgq.New(wdb, sqlgen.WithWire(mode), sqlgen.WithObserver(seen.add), sqlgen.WithMaxBatchParams(4))
			step := func(q *pgq.Queries) error { // one unit, which may be a transaction's
				switch r.IntN(4) {
				case 3:
					ids := r.Perm(4)[:1+r.IntN(4)]
					rows := make([]pgq.ScoreDelta, len(ids))
					for i, id := range ids {
						rows[i] = pgq.ScoreDelta{ID: int64(id) + 1, Delta: 1}
					}
					_, err := q.ApplyDeltas(ctx, rows)
					return err
				case 0:
					_, err := q.GetItem(ctx, 1+r.Int64N(4))
					return err
				case 1:
					_, err := q.AddScoreOne(ctx, 1, 1+r.Int64N(4))
					return err
				}
				p := q.Pipeline(ctx)
				for range 1 + r.IntN(3) {
					p.AddScoreOne(1, 1+r.Int64N(4))
				}
				return p.Flush()
			}
			score := func() (n int64) {
				if err := db.QueryRowContext(ctx, "SELECT SUM(score) FROM sg_items").Scan(&n); err != nil {
					t.Fatal(err)
				}
				return n
			}
			for i := range 30 {
				before, kind := score(), r.IntN(3)
				rollback := r.IntN(2) == 0
				n := measure(t, wdb, turns, func() {
					var err error
					switch kind {
					case 0:
						err = step(q)
					case 1:
						err = q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error {
							p.AddScoreOne(1, 1)
							return nil
						})
					default:
						errRollback := errors.New("roll back")
						err = q.InTx(ctx, nil, func(q *pgq.Queries) error {
							for range 1 + r.IntN(3) {
								if err := step(q); err != nil {
									return err
								}
							}
							if rollback {
								return errRollback
							}
							return nil
						})
						if errors.Is(err, errRollback) {
							err = nil
						}
					}
					if err != nil {
						t.Fatal(err)
					}
				})
				got := seen.take()
				if len(got) != 1 || int64(got[0].Turns) != n {
					t.Fatalf("unit %d (%v): %d traces, want 1 of the %d turns counted: %v", i, mode, len(got), n, got)
				}
				tr, changed := got[0], score() != before
				switch {
				case tr.Kind == sqlgen.TraceInTx && rollback:
					if tr.Tx != sqlgen.TxRolledBack || changed {
						t.Fatalf("unit %d: a rolled back InTx, changed %v:\n%s", i, changed, tr)
					}
				case tr.Kind == sqlgen.TraceCall:
					// Only a chunked call begins a transaction (around its chunks), and commits it.
					want := sqlgen.TxNone
					if len(tr.Statements) > 1 {
						want = sqlgen.TxCommitted
					}
					if tr.Tx != want {
						t.Fatalf("unit %d: a call's transaction:\n%s", i, tr)
					}
				case tr.Tx != sqlgen.TxCommitted: // a pipeline runs in a transaction of its own
					t.Fatalf("unit %d: want committed:\n%s", i, tr)
				}
				for _, u := range tr.Units {
					if u.Tx != sqlgen.TxNone || u.Turns < 0 {
						t.Fatalf("unit %d: a unit of a transaction began one, or has no turns:\n%s", i, tr)
					}
				}
			}
			q.Close()
		}
	})
}

// No argument value is in any text of a trace unless WithObservedArgs, through pgxwire and mysqlwire (whose batch
// inlines the arguments as literals): calls, a guarded pipeline with a condition, an InTx, on both paths.
func TestRealEngineTracesCarryNoArguments(t *testing.T) {
	t.Parallel()
	const delta, min = -987654, -424242 // values found nowhere else in the statements
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if e.name != "postgres18" && !e.isMySQL() {
			t.Skip("pgxwire on PostgreSQL 18, and mysqlwire")
		}
		seedItems(t, db)
		ctx := ctxT(t)
		for _, wire := range []sqlgen.WireMode{sqlgen.WirePreferred, sqlgen.WireOff} {
			var seen traces
			opts := []sqlgen.CacheOption{sqlgen.WithWire(wire), sqlgen.WithObserver(seen.add)}
			var err error
			if e.isPG() {
				wdb, _ := countingDB(t, e.dsn, true)
				q := pgq.New(wdb, opts...)
				_, err = q.AddScoreOne(ctx, delta, 1)
				if err == nil {
					err = q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error {
						f := p.GetItem(1).AssertFound()
						p.If(pgq.GetItemWhere(f).ScoreAtLeast(min), func(p *pgq.Pipeline) { p.AddScoreOne(delta, 2) })
						return nil
					})
				}
				if err == nil {
					err = q.InTx(ctx, nil, func(q *pgq.Queries) error {
						_, err := q.AddScoreOne(ctx, delta, 3)
						return err
					})
				}
				q.Close()
			} else {
				wdb, _ := myOpenCounted(t, e.dsn, true, nil)
				q := myq.New(wdb, opts...)
				_, err = q.AddScoreOne(ctx, delta, 1)
				if err == nil {
					err = q.PipelineTx(ctx, nil, func(p *myq.Pipeline) error {
						f := p.GetItem(1).AssertFound()
						p.If(myq.GetItemWhere(f).ScoreAtLeast(min), func(p *myq.Pipeline) { p.AddScoreOne(delta, 2) })
						return nil
					})
				}
				if err == nil {
					err = q.InTx(ctx, nil, func(q *myq.Queries) error {
						_, err := q.AddScoreOne(ctx, delta, 3)
						return err
					})
				}
				q.Close()
			}
			if err != nil {
				t.Fatal(err)
			}
			got := seen.take()
			if len(got) != 3 {
				t.Fatalf("%v: %d traces, want 3", wire, len(got))
			}
			for _, tr := range got {
				texts := []string{tr.String()} // which shortens the statements: their whole texts too
				for _, u := range append([]*sqlgen.Trace{tr}, tr.Units...) {
					for _, st := range u.Statements {
						texts = append(texts, st.SQL)
					}
				}
				for _, s := range texts {
					if strings.Contains(s, "987654") || strings.Contains(s, "424242") {
						t.Fatalf("%v: an argument value in a trace:\n%s\n%s", wire, s, tr)
					}
				}
			}
			if wire == sqlgen.WirePreferred && !got[1].Wire {
				t.Fatalf("the pipeline did not take the single round trip:\n%s", got[1])
			}
		}
	})
}

// With WithObservedArgs, the arguments of every statement of a trace are those of its placeholders, in order, whether
// they went on the wire path or not: those of a condition's column too, which the mysqlwire batch inlines (H14).
func TestRealEngineTraceArgumentsMatchPlaceholders(t *testing.T) {
	t.Parallel()
	const min = 3
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if e.name != "postgres18" && !e.isMySQL() {
			t.Skip("pgxwire on PostgreSQL 18, and mysqlwire")
		}
		seedItems(t, db)
		ctx := ctxT(t)
		for _, wire := range []sqlgen.WireMode{sqlgen.WirePreferred, sqlgen.WireOff} {
			var seen traces
			opts := []sqlgen.CacheOption{
				sqlgen.WithWire(wire), sqlgen.WithObserver(seen.add), sqlgen.WithObservedArgs()}
			var err error
			if e.isPG() {
				wdb, _ := countingDB(t, e.dsn, true)
				q := pgq.New(wdb, opts...)
				err = q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error {
					f := p.GetItem(1).AssertFound()
					p.If(pgq.GetItemWhere(f).ScoreAtLeast(min), func(p *pgq.Pipeline) { p.AddScoreOne(1, 2) })
					return nil
				})
				q.Close()
			} else {
				wdb, _ := myOpenCounted(t, e.dsn, true, nil)
				q := myq.New(wdb, opts...)
				err = q.PipelineTx(ctx, nil, func(p *myq.Pipeline) error {
					f := p.GetItem(1).AssertFound()
					p.If(myq.GetItemWhere(f).ScoreAtLeast(min), func(p *myq.Pipeline) { p.AddScoreOne(1, 2) })
					return nil
				})
				q.Close()
			}
			if err != nil {
				t.Fatalf("%v: %v", wire, err)
			}
			got := seen.take()
			if len(got) != 1 || len(got[0].Statements) != 2 {
				t.Fatalf("%v: %d traces: %v", wire, len(got), got)
			}
			tr := got[0]
			if wire == sqlgen.WirePreferred && !tr.Wire {
				t.Fatalf("the pipeline did not take the single round trip:\n%s", tr)
			}
			for _, st := range tr.Statements {
				if n := placeholderCount(st.SQL); n != len(st.Args) {
					t.Fatalf("%v: %d placeholders, arguments %v:\n%s", wire, n, st.Args, tr)
				}
			}
			// the condition's own value is where its placeholder is: before the WHERE's (MySQL), or after it ($2)
			args := fmt.Sprint(tr.Statements[0].Args)
			if want := map[bool]string{true: "[1 3]", false: "[3 1]"}[e.isPG()]; args != want {
				t.Fatalf("%v: arguments %s, want %s:\n%s", wire, args, want, tr)
			}
		}
	})
}

// With WithObservedArgs, a forwarded value is shown as the value its producer produced, never as the runtime's own
// marker of it: mysqlwire sends the consumer the producer's session variable, and the trace has what the sequential
// path has; pgxwire reads the value from a setting, and its statement has no placeholder for it (H15).
func TestRealEngineTraceForwardedArgumentIsItsValue(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if e.name != "postgres18" && !e.isMySQL() {
			t.Skip("pgxwire on PostgreSQL 18, and mysqlwire")
		}
		seedItems(t, db)
		ctx := ctxT(t)
		run := func(wire sqlgen.WireMode) *sqlgen.Trace {
			var seen traces
			opts := []sqlgen.CacheOption{
				sqlgen.WithWire(wire), sqlgen.WithObserver(seen.add), sqlgen.WithObservedArgs()}
			var err error
			if e.isPG() {
				wdb, _ := countingDB(t, e.dsn, true)
				q := pgq.New(wdb, opts...)
				err = q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error {
					p.FwdSetScore(p.FwdScoreOf(2).Arg(), sqlgen.Val(int64(1)))
					return nil
				})
				q.Close()
			} else {
				wdb, _ := myOpenCounted(t, e.dsn, true, nil)
				q := myq.New(wdb, opts...)
				err = q.PipelineTx(ctx, nil, func(p *myq.Pipeline) error {
					p.FwdSetScore(p.FwdScoreOf(2).Arg(), sqlgen.Val(int64(1)))
					return nil
				})
				q.Close()
			}
			if err != nil {
				t.Fatalf("%v: %v", wire, err)
			}
			got := seen.take()
			if len(got) != 1 || len(got[0].Statements) != 2 {
				t.Fatalf("%v: %d traces: %v", wire, len(got), got)
			}
			return got[0]
		}
		seq, wired := run(sqlgen.WireOff), run(sqlgen.WireRequired)
		if !wired.Wire {
			t.Fatalf("the pipeline did not take the single round trip:\n%s", wired)
		}
		for _, tr := range []*sqlgen.Trace{seq, wired} {
			for _, st := range tr.Statements {
				for _, a := range st.Args {
					if _, ok := a.(int64); !ok { // every argument of this pipeline is an integer
						t.Fatalf("argument %#v (%T) is not a value:\n%s", a, a, tr)
					}
				}
				if n := placeholderCount(st.SQL); n != len(st.Args) {
					t.Fatalf("%d placeholders, arguments %v:\n%s", n, st.Args, tr)
				}
			}
		}
		if len(seq.Statements[1].Args) != 2 {
			t.Fatalf("the sequential path has the produced value and the id:\n%s", seq)
		}
		if e.isMySQL() && fmt.Sprint(wired.Statements[1].Args) != fmt.Sprint(seq.Statements[1].Args) {
			t.Fatalf("arguments %v, the sequential path's %v:\n%s",
				wired.Statements[1].Args, seq.Statements[1].Args, wired)
		}
	})
}

// placeholderCount is the number of parameters a statement's text has: its '?' (MySQL) or its highest $N (PostgreSQL).
func placeholderCount(sql string) int {
	n := strings.Count(sql, "?")
	for _, m := range dollarParam.FindAllStringSubmatch(sql, -1) {
		k, _ := strconv.Atoi(m[1])
		n = max(n, k)
	}
	return n
}

// dollarParam matches a numbered placeholder of PostgreSQL.
var dollarParam = regexp.MustCompile(`\$(\d+)`)

// durations matches the durations of a rendered Trace, the one part of it that varies from run to run.
var durations = regexp.MustCompile(`\d+(\.\d+)?(µs|ms|s)\b`)

// readmeBlock matches the code block after the marker <!-- trace:name --> of the README.
func readmeBlock(name string) *regexp.Regexp {
	return regexp.MustCompile("(?s)<!-- trace:" + name + " -->\n```[a-z]+\n(.*?)```")
}

// annotationDiff is how the README shows the trace of another outcome of the same transaction without repeating it:
// the lines of its comments that differ from those of the trace of base, as a diff. Every statement is sent whatever
// its outcome, so the SQL is the same and only the comments differ; that is checked here, so that the diff cannot
// hide a change of the SQL.
func annotationDiff(t *testing.T, base, other string) string {
	t.Helper()
	baseLines := strings.Split(strings.TrimSuffix(durations.ReplaceAllString(base, "D"), "\n"), "\n")
	otherLines := strings.Split(strings.TrimSuffix(durations.ReplaceAllString(other, "D"), "\n"), "\n")
	if len(baseLines) != len(otherLines) {
		t.Fatalf("%d and %d lines: not the same statements:\n%s\n%s", len(baseLines), len(otherLines), base, other)
	}
	var diff strings.Builder
	for i, b := range baseLines {
		o := otherLines[i]
		switch {
		case b == o:
		case strings.HasPrefix(strings.TrimSpace(b), "/*") && strings.HasPrefix(strings.TrimSpace(o), "/*"):
			diff.WriteString("-" + b + "\n+" + o + "\n")
		default:
			t.Fatalf("line %d is not the same SQL in both traces:\n%s\n%s", i+1, b, o)
		}
	}
	return diff.String()
}

// checkReadme fails when the block <!-- trace:name --> of the README differs from text (but for durations);
// SQLGEN_UPDATE_README=1 rewrites it instead.
func checkReadme(t *testing.T, name, text string) {
	t.Helper()
	const path = "../../README.md"
	readme, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	m := readmeBlock(name).FindSubmatchIndex(readme)
	if m == nil {
		t.Fatalf("README.md has no <!-- trace:%s --> block", name)
	}
	shown := string(readme[m[2]:m[3]])
	if durations.ReplaceAllString(shown, "D") == durations.ReplaceAllString(text, "D") {
		return
	}
	if os.Getenv("SQLGEN_UPDATE_README") == "" {
		t.Errorf("README.md's %s block is stale (SQLGEN_UPDATE_README=1 rewrites it); it is now:\n%s", name, text)
		return
	}
	updated := string(readme[:m[2]]) + text + string(readme[m[3]:])
	if err := os.WriteFile(path, []byte(updated), 0o644); err != nil {
		t.Fatal(err)
	}
}

// sale is one outcome of sell on the seeded items (the stock of item i is 10i): the item and quantity sold, what the
// item holds afterwards, and which of the six statements of sell ran (in the order it queues them).
type sale struct {
	name    string
	id, qty int64
	stock   int64  // the item's score afterwards
	status  string // the item's status afterwards
	ran     [6]bool
}

var (
	// The branch of each statement of sell, in queue order.
	saleBranches = [6]string{"Try", "Try", "Try > If", "Try > ElseIf", "Try > Else", "Try Else"}
	sales        = []sale{
		{name: "short", id: 1, qty: 20, stock: 10, status: "backordered",
			ran: [6]bool{true, false, false, false, false, true}},
		{name: "soldout", id: 1, qty: 10, stock: 0, status: "soldout", ran: [6]bool{true, true, true}},
		{name: "low", id: 1, qty: 4, stock: 6, status: "restock", ran: [6]bool{true, true, false, true}},
		{name: "ok", id: 2, qty: 5, stock: 15, status: "ok", ran: [6]bool{true, true, false, false, true}},
	}
)

// checkSale checks the Trace of sell for sc: what each statement is, where it sits, and whether it ran or was skipped,
// with the rows it changed, and that the Try block's failure is marked on the statement it rolled back.
func checkSale(t *testing.T, tr *sqlgen.Trace, sc sale) {
	t.Helper()
	if tr.Kind != sqlgen.TracePipelineTx || tr.Tx != sqlgen.TxCommitted || tr.Err != nil || len(tr.Statements) != 6 {
		t.Fatalf("%s: want a committed PipelineTx of 6 statements:\n%s", sc.name, tr)
	}
	note, skipped := "skipped, not sent", 0 // how the rendering says a statement was skipped
	if tr.Wire {
		note = "skipped (gate false)"
	}
	for i, st := range tr.Statements {
		if st.Skipped {
			skipped++
		}
		failed := sc.name == "short" && i == 0 // the assertion the Try block catches
		switch {
		case st.Branch != saleBranches[i], st.Skipped == sc.ran[i]:
			t.Fatalf("%s: statement %d is in %q and skipped %v, want %q and %v:\n%s",
				sc.name, i, st.Branch, st.Skipped, saleBranches[i], !sc.ran[i], tr)
		case st.RolledBack != failed, (st.Err != nil) != failed:
			t.Fatalf("%s: statement %d: rolled back %v, error %v:\n%s", sc.name, i, st.RolledBack, st.Err, tr)
		case sc.ran[i] && !failed && st.Rows != 1, !sc.ran[i] && st.Rows != -1:
			t.Fatalf("%s: statement %d: %d rows:\n%s", sc.name, i, st.Rows, tr)
		case strings.HasPrefix(st.Name, "myq.") && strings.Contains(st.SQL, "current_setting"):
			t.Fatalf("%s: statement %d shows another engine's gate:\n%s", sc.name, i, tr)
		}
	}
	if got := strings.Count(tr.String(), note); got != skipped {
		t.Fatalf("%s: %d statements say %q, want %d:\n%s", sc.name, got, note, skipped, tr)
	}
}

// The README's "See what runs": the traces and turn counts it shows are those of sell, on PostgreSQL 18 through pgxwire
// (the single round trip, and WireOff) and on MySQL 8.4 through mysqlwire, warmed, as the single-database tests run
// it. Only the durations may differ, and the table and package take the README's names. Beyond what the README
// shows, every outcome of sell (the Try block rolled back, and each arm of its If chain) is checked: what it left in
// the database, which statements ran, and the same turns for all the outcomes that keep the block.
// SQLGEN_UPDATE_README=1 rewrites the blocks.
func TestReadmeTraces(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if e.name != "postgres18" && e.name != "mysql84" {
			t.Skip("the README shows PostgreSQL 18 and MySQL 8.4")
		}
		seedItems(t, db)
		ctx := ctxT(t)
		readItem := func(id int64) (score int64, status string) {
			row := db.QueryRowContext(ctx, "SELECT score, status FROM sg_items WHERE id = "+strconv.FormatInt(id, 10))
			if err := row.Scan(&score, &status); err != nil {
				t.Fatal(err)
			}
			return score, status
		}
		reset := func() { mustExec(t, db, "UPDATE sg_items SET score = id * 10, status = 'new'") }
		// run is the unit under test for one path: it sells and gives back the turns it took and its Trace.
		// afterIdle, when set, sells after the pool sat idle for over a second, and gives back the turns.
		type path struct {
			name      string
			run       func(sc sale) (turns int64, tr *sqlgen.Trace)
			afterIdle func(sc sale) int64
		}
		var paths []path
		openPG := func(name string, wire sqlgen.WireMode) path {
			wdb, turns := countingDB(t, e.dsn, true)
			var seen traces
			q := pgq.New(wdb, sqlgen.WithWire(wire), sqlgen.WithObserver(seen.add))
			t.Cleanup(func() { _ = q.Close() })
			return path{name: name, run: func(sc sale) (int64, *sqlgen.Trace) {
				reset()
				n := measure(t, wdb, turns, func() {
					if err := sell(ctx, q, sc.id, sc.qty); err != nil {
						t.Fatal(sc.name, err)
					}
				})
				got := seen.take()
				if len(got) != 1 || int64(got[0].Turns) != n {
					t.Fatalf("%s: %d traces, want 1 of the %d turns counted: %v", sc.name, len(got), n, got)
				}
				return n, got[0]
			}, afterIdle: func(sc sale) int64 {
				reset()
				measure(t, wdb, turns, func() {}) // settled: the idle is all the sale may pay for
				// Over pgx's one second, after which its stdlib driver pings a connection before reusing it.
				time.Sleep(1100 * time.Millisecond)
				before := turns.Load()
				if err := sell(ctx, q, sc.id, sc.qty); err != nil {
					t.Fatal(sc.name, err)
				}
				seen.take()
				return turns.Load() - before
			}}
		}
		if e.isPG() {
			paths = []path{openPG("wire", sqlgen.WirePreferred), openPG("sequential", sqlgen.WireOff)}
		} else {
			wdb, turns := myOpenCounted(t, e.dsn, true, nil)
			var seen traces
			q := myq.New(wdb, sqlgen.WithObserver(seen.add))
			t.Cleanup(func() { _ = q.Close() })
			paths = []path{{name: "wire", run: func(sc sale) (int64, *sqlgen.Trace) {
				reset()
				n := measure(t, wdb, turns, func() {
					if err := sellMy(ctx, q, sc.id, sc.qty); err != nil {
						t.Fatal(sc.name, err)
					}
				})
				got := seen.take()
				if len(got) != 1 {
					t.Fatalf("%s: %d traces, want 1: %v", sc.name, len(got), got)
				}
				return n, got[0]
			}}}
		}
		table := ""
		shown := map[string]string{} // the renderings the README shows, by sale
		for _, pth := range paths {
			for range 4 { // until its statements are prepared
				for _, sc := range sales {
					pth.run(sc)
				}
			}
			var fits, short int64 = -1, 0
			for _, sc := range sales {
				n, tr := pth.run(sc)
				checkSale(t, tr, sc)
				if score, status := readItem(sc.id); score != sc.stock || status != sc.status {
					t.Fatalf("%s %s: the item holds score %d, status %q", pth.name, sc.name, score, status)
				}
				switch {
				case sc.name == "short":
					short = n
				case fits < 0:
					fits = n
				case fits != n:
					t.Fatalf("%s: the outcomes that keep the Try block take %d and %d turns", pth.name, fits, n)
				}
				if e.isPG() && pth.name == "wire" && (sc.name == "short" || sc.name == "low") {
					shown[sc.name] = strings.NewReplacer("sg_items", "items", "pgq.", "store.").Replace(tr.String())
				}
			}
			if e.isPG() && pth.name == "wire" {
				checkReadme(t, "wire-short", shown["short"])
				checkReadme(t, "wire-low", annotationDiff(t, shown["short"], shown["low"]))
			}
			if pth.afterIdle != nil && pth.name == "wire" {
				if n := pth.afterIdle(sales[3]); n != fits {
					t.Fatalf("%s after an idle second: %d turns, %d otherwise", sales[3].name, n, fits)
				}
			}
			label := map[string]string{"wire": "one batch (pgxwire)", "sequential": "WireOff"}[pth.name]
			if !e.isPG() {
				label = "mysqlwire, MySQL 8.4"
			}
			table += fmt.Sprintf("%-22s %-12d %d\n", label, fits, short)
		}
		table = "network turns          stock fits   stock short\n" + table
		if e.isPG() {
			checkReadme(t, "turns", table)
		} else {
			checkReadme(t, "turns-mysql", table)
		}
	})
}
