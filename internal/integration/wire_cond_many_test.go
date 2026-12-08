package integration

// A condition declared on a many statement is true only when there is at least one row and every row satisfies
// it: no rows is false (even for a condition every row would satisfy), all rows passing is true, one failing
// row is false. The truth is checked, not only that the two paths agree, on both paths and both protocols.

import (
	"database/sql"
	"slices"
	"testing"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/internal/integration/myq"
	"github.com/CAFxX/sqlgen/internal/integration/pgq"
)

func TestRealEngineManyCondNeedsEveryRow(t *testing.T) {
	t.Parallel()
	// rows 1..3 have the scores 10, 20, 30
	want := []bool{false, true, false} // no rows, all rows pass, one row fails
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		dsn := e.dsn
		seedItems(t, db)
		for _, wire := range []bool{false, true} {
			var ifs []ifRes
			switch {
			case e.isPG():
				q := pgq.New(openWire(t, dsn, wire))
				err := q.PipelineTx(ctxT(t), nil, func(p *pgq.Pipeline) error {
					for _, c := range []sqlgen.PipelineCond{
						pgq.ItemsByIDsWhere(p.ItemsByIDs([]int64{98, 99})).ScoreNonNegative(),
						pgq.ItemsByIDsWhere(p.ItemsByIDs([]int64{1, 2, 3})).ScoreAtLeast(10),
						pgq.ItemsByIDsWhere(p.ItemsByIDs([]int64{1, 2, 3})).ScoreNot(20),
					} {
						ifs = append(ifs, p.If(c, func(p *pgq.Pipeline) {}))
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				q.Close()
			case e.isMySQL():
				q := myq.New(openMyWire(t, dsn, wire))
				err := q.PipelineTx(ctxT(t), nil, func(p *myq.Pipeline) error {
					for _, c := range []sqlgen.PipelineCond{
						myq.ItemsByIDsWhere(p.ItemsByIDs([]int64{98, 99})).ScoreNonNegative(),
						myq.ItemsByIDsWhere(p.ItemsByIDs([]int64{1, 2, 3})).ScoreAtLeast(10),
						myq.ItemsByIDsWhere(p.ItemsByIDs([]int64{1, 2, 3})).ScoreNot(20),
					} {
						ifs = append(ifs, p.If(c, func(p *myq.Pipeline) {}))
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				q.Close()
			}
			var taken []bool // read once the pipeline ran
			for _, r := range ifs {
				taken = append(taken, takenArms(r)...)
			}
			if !slices.Equal(taken, want) {
				t.Fatalf("wire=%v: then-arm taken for [no rows, all rows pass, one row fails] = %v, want %v", wire, taken, want)
			}
		}
	})
}
