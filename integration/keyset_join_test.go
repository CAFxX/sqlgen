package integration

// Keyset pages over a JOIN of two tables that share the column names id and grp. A sqlgen.Order column may be
// an alias of a qualified column (b.id AS b_id), an alias that is also a real column name (b.id AS id), an alias
// of an expression, or a bare name that both tables have: the seek predicate is a WHERE condition, which cannot
// read an output alias and cannot tell two columns of one name apart, so it is written with the column's own
// expression. For every statement shape and every direction pattern the pages, concatenated, must be what one
// big page in the same order is, on every engine.

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
)

type ksTerm struct {
	col  int
	desc bool
}

type ksCase struct {
	name string
	cols []string
	// open starts a paged read in the order of terms (none: the statement's zero order) with that page size; each
	// call of the result returns the next page, rendered row by row, and nil after the last.
	open func(ctx context.Context, terms []ksTerm, limit int64) func() ([]string, error)
}

// ksPage is the paging loop shared by every statement: read the page after the cursor, build the cursor of the
// next page from the last row and the order the page was read in.
func ksPage[Row, Order, Seek any](read func(after Seek, order Order, limit int64) ([]Row, error), order Order, next func(Row, Order) Seek, limit int64) func() ([]string, error) {
	var after Seek
	done := false
	return func() ([]string, error) {
		if done {
			return nil, nil
		}
		rows, err := read(after, order, limit)
		if err != nil {
			return nil, err
		}
		if int64(len(rows)) < limit {
			done = true
		} else {
			after = next(rows[len(rows)-1], order)
		}
		out := make([]string, len(rows))
		for i, r := range rows {
			out[i] = fmt.Sprintf("%+v", r)
		}
		return out, nil
	}
}

// ksSchema: 6 parents (grp 1..3, labels with duplicates) and 14 children (scores 0..4, so ties on every
// non-key column). Both tables have id and grp.
var ksDDL = []string{
	"CREATE TABLE sg_ks_a (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, label VARCHAR(20) NOT NULL)",
	"CREATE TABLE sg_ks_b (id BIGINT PRIMARY KEY, a_id BIGINT NOT NULL, grp BIGINT NOT NULL, score BIGINT NOT NULL)",
}

func ksSchema(t *testing.T, db *sql.DB) {
	t.Helper()
	for _, tbl := range []string{"sg_ks_b", "sg_ks_a"} {
		mustExec(t, db, "DROP TABLE IF EXISTS "+tbl)
	}
	for _, ddl := range ksDDL {
		mustExec(t, db, ddl)
	}
	t.Cleanup(func() {
		_, _ = db.Exec("DROP TABLE IF EXISTS sg_ks_b")
		_, _ = db.Exec("DROP TABLE IF EXISTS sg_ks_a")
	})
	labels := []string{"x", "y", "x", "z", "y", "x"}
	for i := int64(1); i <= 6; i++ {
		mustExec(t, db, fmt.Sprintf("INSERT INTO sg_ks_a VALUES (%d, %d, '%s')", i, (i-1)%3+1, labels[i-1]))
	}
	for i := int64(1); i <= 14; i++ {
		mustExec(t, db, fmt.Sprintf("INSERT INTO sg_ks_b VALUES (%d, %d, %d, %d)", 100+i, (i*5)%6+1, i%4, (i*7)%5))
	}
}

// ksOrders returns the term lists tried for a statement of n sort columns: every direction pattern of the full
// list in its own order, the lists with one term left out at the front or the back (the tie-breaker is appended),
// a single term, and the zero order.
func ksOrders(n int) [][]ksTerm {
	var out [][]ksTerm
	for mask := 0; mask < 1<<n; mask++ {
		var ts []ksTerm
		for c := 0; c < n; c++ {
			ts = append(ts, ksTerm{c, mask>>c&1 == 1})
		}
		out = append(out, ts)
	}
	for _, desc := range []bool{false, true} {
		out = append(out, []ksTerm{{0, desc}}, []ksTerm{{n - 1, desc}}, []ksTerm{{0, desc}, {n - 1, !desc}})
	}
	return append(out, nil)
}

func ksTermsLabel(cols []string, terms []ksTerm) string {
	if terms == nil {
		return "zero"
	}
	s := ""
	for i, t := range terms {
		if i > 0 {
			s += ","
		}
		dir := "asc"
		if t.desc {
			dir = "desc"
		}
		s += cols[t.col] + "_" + dir
	}
	return s
}

func ksCheck(t *testing.T, cases []ksCase) {
	t.Helper()
	ctx := ctxT(t)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for _, terms := range ksOrders(len(c.cols)) {
				t.Run(ksTermsLabel(c.cols, terms), func(t *testing.T) {
					whole, err := c.open(ctx, terms, 1000)()
					if err != nil {
						t.Fatal(err)
					}
					if len(whole) != 14 {
						t.Fatalf("the unpaged read has %d rows, want 14: %v", len(whole), whole)
					}
					if terms == nil { // the zero order is the declared list, every column ascending
						declared, err := c.open(ctx, ksOrders(len(c.cols))[0], 1000)()
						if err != nil {
							t.Fatal(err)
						}
						if !slices.Equal(whole, declared) {
							t.Fatalf("the zero order is not every sort column ascending:\n zero     %v\n declared %v", whole, declared)
						}
					}
					var paged []string
					next := c.open(ctx, terms, 4)
					for pages := 0; ; pages++ {
						page, err := next()
						if err != nil {
							t.Fatalf("page %d: %v", pages+1, err)
						}
						if len(page) == 0 {
							break
						}
						paged = append(paged, page...)
						if pages > 6 {
							t.Fatalf("more pages than rows allow: %v", paged)
						}
					}
					if !slices.Equal(paged, whole) {
						t.Fatalf("the pages do not add up to the unpaged read:\n paged %v\n whole %v", paged, whole)
					}
				})
			}
		})
	}
}

func TestRealEngineKeysetOverJoins(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		ksSchema(t, db)
		switch e.family {
		case famPostgres, famCockroach, famYugabyte:
			ksCheck(t, ksCasesKspg(db))
		case famMariaDB:
			ksCheck(t, ksCasesKsmd(db))
		default:
			ksCheck(t, ksCasesKsmy(db))
		}
	})
	if sel := selectedEngines(); sel != nil && !sel["sqlite"] {
		return
	}
	t.Run("sqlite", func(t *testing.T) {
		db, err := sql.Open("sqlite", "file:"+filepath.Join(t.TempDir(), "keyset.db")+"?_pragma=busy_timeout(20000)")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		db.SetMaxOpenConns(1)
		ksSchema(t, db)
		ksCheck(t, ksCasesKssl(db))
	})
}
