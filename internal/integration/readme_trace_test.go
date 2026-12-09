package integration

import (
	"context"
	"database/sql"
	"errors"
	"math/rand/v2"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/internal/integration/myq"
	"github.com/CAFxX/sqlgen/internal/integration/pgq"
)

// transfer is the use case of the README's "See what runs": move 10 points from item 1 to item 2 and read both
// back, atomically.
func transfer(ctx context.Context, q *pgq.Queries) ([]pgq.Item, error) {
	var items *sqlgen.SliceFuture[pgq.Item]
	err := q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error {
		p.AddScoreOne(-10, 1)
		p.AddScoreOne(10, 2)
		items = p.ItemsByIDs([]int64{1, 2})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return items.Get()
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

// durations matches the durations of a rendered Trace, the one part of it that varies from run to run.
var durations = regexp.MustCompile(`\d+(\.\d+)?(µs|ms|s)\b`)

// readmeBlock matches the code block after the marker <!-- trace:name --> of the README.
func readmeBlock(name string) *regexp.Regexp {
	return regexp.MustCompile("(?s)<!-- trace:" + name + " -->\n```text\n(.*?)```")
}

// The traces the README shows are what Trace.String renders for transfer on PostgreSQL 18 through pgxwire, warmed,
// on the single round trip and with WireOff (statement by statement, as database/sql alone runs them). Only the
// durations may differ, and the table and package take the README's names. SQLGEN_UPDATE_README=1 rewrites them.
func TestReadmeTraces(t *testing.T) {
	t.Parallel()
	const path = "../../README.md"
	readme, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if e.name != "postgres18" {
			t.Skip("the README shows PostgreSQL 18")
		}
		seedItems(t, db)
		ctx := ctxT(t)
		updated := string(readme)
		for _, mode := range []struct {
			name string
			wire sqlgen.WireMode
		}{{"wire", sqlgen.WirePreferred}, {"sequential", sqlgen.WireOff}} {
			wdb, turns := countingDB(t, e.dsn, true)
			var seen traces
			q := pgq.New(wdb, sqlgen.WithWire(mode.wire), sqlgen.WithObserver(seen.add))
			run := func() int64 {
				return measure(t, wdb, turns, func() {
					if items, err := transfer(ctx, q); err != nil || len(items) != 2 {
						t.Fatal(items, err)
					}
				})
			}
			for range 4 { // until its statements are prepared
				run()
			}
			seen.take()
			n := run()
			q.Close()
			got := seen.take()
			if len(got) != 1 || int64(got[0].Turns) != n {
				t.Fatalf("%s: %d traces, want 1 of the %d turns counted", mode.name, len(got), n)
			}
			text := strings.NewReplacer("sg_items", "items", "pgq.", "store.").Replace(got[0].String())
			m := readmeBlock(mode.name).FindStringSubmatchIndex(updated)
			if m == nil {
				t.Fatalf("README.md has no <!-- trace:%s --> block", mode.name)
			}
			shown := updated[m[2]:m[3]]
			if durations.ReplaceAllString(shown, "D") == durations.ReplaceAllString(text, "D") {
				continue
			}
			if os.Getenv("SQLGEN_UPDATE_README") == "" {
				t.Errorf("README.md's %s trace is stale (SQLGEN_UPDATE_README=1 rewrites it); it is now:\n%s",
					mode.name, text)
				continue
			}
			updated = updated[:m[2]] + text + updated[m[3]:]
		}
		if updated != string(readme) {
			if err := os.WriteFile(path, []byte(updated), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	})
}
