package integration

// A declared condition (ItemsByIDs / PageItems conds:) over many rows on the MySQL family: the SELECT runs once and the condition comes from
// the rows it returned (every row satisfies the predicate, and there is at least one), exactly like the
// sequential path, whatever the ORDER BY / LIMIT / row count.

import (
	"database/sql"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/integration/myq"
	"github.com/CAFxX/sqlgen/runtime"
)

func TestRealEngineMySQLCondManyRows(t *testing.T) {
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isMySQL() {
			t.Skip("MySQL family; the PostgreSQL flavor is TestRealEnginePipelineWireMatchesSequential")
		}
		dsn := os.Getenv(e.env)
		setupItems(t, db)
		seed := func() {
			var sb strings.Builder
			sb.WriteString("INSERT INTO sg_items VALUES ")
			for i := 0; i < 300; i++ { // org 1: score = i, id = i+1
				if i > 0 {
					sb.WriteByte(',')
				}
				fmt.Fprintf(&sb, "(%d, 1, 'n%d', %d, 'new')", i+1, i, i)
			}
			mustExec(t, db, sb.String())
			sb.Reset() // org 2: 3000 rows, more than one chunk of the server's executor
			sb.WriteString("INSERT INTO sg_items VALUES ")
			for i := 0; i < 3000; i++ {
				if i > 0 {
					sb.WriteByte(',')
				}
				fmt.Fprintf(&sb, "(%d, 2, 'm%d', %d, 'new')", 1000+i, i, i)
			}
			mustExec(t, db, sb.String())
		}
		page := func(p *myq.Pipeline, org, limit int64, desc bool) *runtime.SliceFuture[myq.PagedItem] {
			term := myq.PageItemsOrderByScore.Asc()
			if desc {
				term = myq.PageItemsOrderByScore.Desc()
			}
			return p.PageItems(myq.PageItemsParams{OrgID: org, Sort: myq.PageItemsOrderOf(term), Limit: limit})
		}
		seed() // once: every scenario only changes the score of row 1, which reset puts back
		reset := func() { mustExec(t, db, "UPDATE sg_items SET score = 0 WHERE id = 1") }
		var all []int64
		for i := int64(1); i <= 200; i++ {
			all = append(all, i)
		}
		// the branch taken, then the else: a marker row's score tells which ran
		branch := func(p *myq.Pipeline, c runtime.PipelineCond) ifRes {
			return p.If(c, func(p *myq.Pipeline) { p.AddScoreOne(1000, 1).AssertRows(1) }).Else(func(p *myq.Pipeline) { p.AddScoreOne(2000, 1).AssertRows(1) })
		}
		for _, sc := range []struct {
			name string
			want bool
			run  func(p *myq.Pipeline) ifRes
		}{
			{"all 50 rows pass", true, func(p *myq.Pipeline) ifRes {
				return branch(p, myq.PageItemsWhere(page(p, 1, 50, false)).ScoreBelow(50))
			}},
			{"the last of 51 rows fails", false, func(p *myq.Pipeline) ifRes {
				return branch(p, myq.PageItemsWhere(page(p, 1, 51, false)).ScoreBelow(50))
			}},
			{"the first row fails", false, func(p *myq.Pipeline) ifRes { return branch(p, myq.PageItemsWhere(page(p, 1, 50, false)).ScoreAbove(0)) }},
			{"a row in the middle fails", false, func(p *myq.Pipeline) ifRes { return branch(p, myq.PageItemsWhere(page(p, 1, 50, false)).ScoreNot(25)) }},
			{"the failing row is beyond the LIMIT", true, func(p *myq.Pipeline) ifRes { return branch(p, myq.PageItemsWhere(page(p, 1, 50, false)).ScoreNot(77)) }},
			{"descending, all pass", true, func(p *myq.Pipeline) ifRes {
				return branch(p, myq.PageItemsWhere(page(p, 1, 50, true)).ScoreAtLeast(250))
			}},
			{"descending, the last fails", false, func(p *myq.Pipeline) ifRes {
				return branch(p, myq.PageItemsWhere(page(p, 1, 51, true)).ScoreAtLeast(250))
			}},
			{"3000 rows, all pass", true, func(p *myq.Pipeline) ifRes {
				return branch(p, myq.PageItemsWhere(page(p, 2, 3000, false)).ScoreBelow(3000))
			}},
			{"3000 rows, the last fails", false, func(p *myq.Pipeline) ifRes {
				return branch(p, myq.PageItemsWhere(page(p, 2, 3000, false)).ScoreNot(2999))
			}},
			{"3000 rows, one in the second chunk fails", false, func(p *myq.Pipeline) ifRes {
				return branch(p, myq.PageItemsWhere(page(p, 2, 3000, false)).ScoreNot(1500))
			}},
			{"no rows", false, func(p *myq.Pipeline) ifRes {
				return branch(p, myq.PageItemsWhere(page(p, 9, 50, false)).ScoreAtLeast(0))
			}},
			{"200 ids, all pass", true, func(p *myq.Pipeline) ifRes { return branch(p, myq.ItemsByIDsWhere(p.ItemsByIDs(all)).ScoreBelow(200)) }},
			{"200 ids, the last fails", false, func(p *myq.Pipeline) ifRes { return branch(p, myq.ItemsByIDsWhere(p.ItemsByIDs(all)).ScoreBelow(199)) }},
			{"a NULL predicate is not true", false, func(p *myq.Pipeline) ifRes { return branch(p, myq.PageItemsWhere(page(p, 1, 50, false)).NullIfSeven()) }},
			{"two columns of the same rows", false, func(p *myq.Pipeline) ifRes {
				w := myq.PageItemsWhere(page(p, 1, 50, false))
				return branch(p, w.ScoreBelow(50).And(w.ScoreNot(3)))
			}},
			{"two columns, one decides", true, func(p *myq.Pipeline) ifRes {
				w := myq.PageItemsWhere(page(p, 1, 50, false))
				return branch(p, w.ScoreBelow(40).Or(w.ScoreBelow(50)))
			}},
			{"inside an If arm that is not taken", false, func(p *myq.Pipeline) ifRes {
				none := p.GetItem(99999)
				var inner ifRes
				p.If(none.Found(), func(p *myq.Pipeline) { inner = branch(p, myq.PageItemsWhere(page(p, 1, 50, false)).ScoreBelow(50)) }).Else(func(p *myq.Pipeline) {})
				return inner
			}},
		} {
			t.Run(strings.ReplaceAll(sc.name, " ", "_"), func(t *testing.T) {
				type result struct {
					taken []bool
					state string
					stats [2]uint64
				}
				var got [2]result
				for i, wire := range []bool{false, true} {
					reset()
					q := myq.New(openMyWire(t, dsn, wire))
					var chain ifRes
					err := q.PipelineTx(ctxT(t), nil, func(p *myq.Pipeline) error { chain = sc.run(p); return nil })
					if err != nil {
						t.Fatalf("wire=%v: %v", wire, err)
					}
					var taken []bool
					if chain != nil {
						taken = takenArms(chain)
					}
					var s0 int64
					if err := db.QueryRow("SELECT score FROM sg_items WHERE id = 1").Scan(&s0); err != nil {
						t.Fatal(err)
					}
					st := q.CacheStats()
					got[i] = result{taken, fmt.Sprint(s0), [2]uint64{st.WirePipelines, st.SequentialPipelines}}
					q.Close()
				}
				if got[0].state != got[1].state || !slices.Equal(got[0].taken, got[1].taken) {
					t.Fatalf("wire diverges from sequential:\n  sequential %+v\n  wire       %+v", got[0], got[1])
				}
				wantScore := "2000" // the else arm added 2000 to row 1 (score 0)
				if sc.want {
					wantScore = "1000"
				}
				if strings.HasPrefix(sc.name, "inside an If arm") {
					wantScore = "0"
				}
				if got[1].state != wantScore {
					t.Fatalf("row 1 score %s, want %s (condition %v)", got[1].state, wantScore, sc.want)
				}
				if got[0].stats != [2]uint64{0, 1} || got[1].stats != [2]uint64{1, 0} {
					t.Fatalf("paths: sequential run %v, wire run %v", got[0].stats, got[1].stats)
				}
			})
		}
	})
}
