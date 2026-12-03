package integration

// A condition is declared on one statement (conds: of its YAML) and is only valid on the futures of that
// statement. Applied to the future of another statement that happens to return the same row type, it must fail
// the pipeline build with ErrInvalidArgument naming both statements, before anything is sent: the earlier,
// valid operations of the pipeline do not run either, on either path.

import (
	"database/sql"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/integration/myq"
	"github.com/CAFxX/sqlgen/integration/pgq"
	"github.com/CAFxX/sqlgen/runtime"
)

// checkWrongStatement checks the error of a pipeline whose condition belongs to declared and was applied to a
// future of applied, and that the write queued before it did not run (row 1 keeps its score 10).
func checkWrongStatement(t *testing.T, db *sql.DB, err error, declared, applied string) {
	t.Helper()
	if !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Fatalf("error = %v, want ErrInvalidArgument", err)
	}
	for _, name := range []string{`"` + declared + `"`, `"` + applied + `"`} {
		if !strings.Contains(err.Error(), name) {
			t.Fatalf("error %q does not name %s", err, name)
		}
	}
	var score int64
	if err := db.QueryRow("SELECT score FROM sg_items WHERE id = 1").Scan(&score); err != nil {
		t.Fatal(err)
	}
	if score != 10 {
		t.Fatalf("row 1 has score %d: the pipeline ran although its build failed", score)
	}
}

func TestRealEngineCondOfAnotherStatement(t *testing.T) {
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		dsn := os.Getenv(e.env)
		seedItems(t, db)
		for _, wire := range []bool{false, true} {
			switch {
			case e.isPG():
				q := pgq.New(openWire(t, dsn, wire))
				err := q.PipelineTx(ctxT(t), nil, func(p *pgq.Pipeline) error {
					p.AddScoreOne(1, 1).AssertRows(1)
					other := p.GetItemByName("n3") // same row type as GetItem, another statement
					p.If(pgq.GetItemWhere(other).ScoreAtLeast(1), func(p *pgq.Pipeline) { p.AddScoreOne(1000, 1) })
					return nil
				})
				checkWrongStatement(t, db, err, "pgq.GetItem", "pgq.GetItemByName")
				// a many statement: SearchItems returns []Item like ItemsByIDs
				err = q.PipelineTx(ctxT(t), nil, func(p *pgq.Pipeline) error {
					p.AddScoreOne(1, 1).AssertRows(1)
					other := p.SearchItems(pgq.SearchItemsParams{MinScore: 0})
					p.If(pgq.ItemsByIDsWhere(other).ScoreAtLeast(1), func(p *pgq.Pipeline) { p.AddScoreOne(1000, 1) })
					return nil
				})
				checkWrongStatement(t, db, err, "pgq.ItemsByIDs", "pgq.SearchItems")
				q.Close()
			case e.isMySQL():
				q := myq.New(openMyWire(t, dsn, wire))
				err := q.PipelineTx(ctxT(t), nil, func(p *myq.Pipeline) error {
					p.AddScoreOne(1, 1).AssertRows(1)
					other := p.GetItemByName("n3")
					p.If(myq.GetItemWhere(other).ScoreAtLeast(1), func(p *myq.Pipeline) { p.AddScoreOne(1000, 1) })
					return nil
				})
				checkWrongStatement(t, db, err, "myq.GetItem", "myq.GetItemByName")
				err = q.PipelineTx(ctxT(t), nil, func(p *myq.Pipeline) error {
					p.AddScoreOne(1, 1).AssertRows(1)
					other := p.SearchItems(myq.SearchItemsParams{MinScore: 0})
					p.If(myq.ItemsByIDsWhere(other).ScoreAtLeast(1), func(p *myq.Pipeline) { p.AddScoreOne(1000, 1) })
					return nil
				})
				checkWrongStatement(t, db, err, "myq.ItemsByIDs", "myq.SearchItems")
				q.Close()
			}
		}
	})
}
