package sqlgen

import (
	"slices"
	"testing"

	"github.com/CAFxX/sqlgen/runtime"
)

// The window that numbers the rows of a wrapped ordered SELECT (runtime.QueryDescriptor.OrdinalOrder)
// sorts exactly like the statement's own ORDER BY, or is absent (the wire path then runs the statement
// sequentially whenever it would wrap it).
func TestOrdinalOrder(t *testing.T) {
	cases := []struct {
		sql    string
		static string
		dyn    []string // nil: none
	}{
		{"SELECT id:int64 FROM t ORDER BY id", "id", nil},
		{"SELECT id:int64 FROM t WHERE a = :A:int64 ORDER BY score DESC, id DESC LIMIT :N:int64", "score DESC, id DESC", nil},
		{"SELECT id:int64 FROM t ORDER BY lower(name) NULLS FIRST, t.id USING < FETCH FIRST 3 ROWS ONLY", "lower(name) NULLS FIRST, t.id USING <", nil},
		// an output alias resolves to its expression inside OVER (...)
		{"SELECT k AS kk:int64, SUM(s) AS total:int64 FROM t GROUP BY k ORDER BY total DESC, kk", "(SUM(s)) DESC, k", nil},
		{"SELECT a.score AS id:int64, a.id AS score:int64 FROM t a ORDER BY id, score", "(a.score), (a.id)", nil},
		{"SELECT p.id:int64 FROM t p JOIN u ON u.id = p.id ORDER BY id", "(p.id)", nil},
		{`SELECT SUM(s) AS total:int64 FROM t ORDER BY "total"`, "(SUM(s))", nil},
		{`SELECT SUM(s) AS total:int64 FROM t ORDER BY "Total"`, `"Total"`, nil},
		// parentheses around a slot, a subquery, a WITHIN GROUP's ORDER BY: depth is tracked
		{"SELECT id:int64 FROM t WHERE id IN (:IDs:[]int64) AND x = (SELECT max(y) FROM u ORDER BY 1 LIMIT 1) ORDER BY id", "id", nil},
		{"SELECT id:int64 FROM t ORDER BY id {?lim: LIMIT :N:int64}", "id", nil},
		{"SELECT id:int64 FROM t ORDER BY id;", "id", nil},
		{"SELECT id:int64 FROM t ORDER BY `id` DESC", "id DESC", nil},
		{"SELECT id:int64, score:int64 FROM t ORDER BY :Sort:sqlgen.Order(score, id) {?lim: LIMIT :N:int64}", "", []string{"score", "id"}},
		{"SELECT id:int64, score:int64 FROM t ORDER BY :Sort:sqlgen.Order(score, id) LIMIT :N:int64", "", []string{"score", "id"}},
		{"SELECT id:int64, a.v AS score:int64 FROM t a WHERE :After:sqlgen.Seek ORDER BY :Sort:sqlgen.Order(score, id)", "", []string{"(a.v)", "id"}},
		// cannot be proven: none
		{"SELECT id:int64 FROM t ORDER BY 1", "", nil},
		{"SELECT id:int64 FROM t ORDER BY id, 2 DESC", "", nil},
		{"SELECT id:int64 FROM t ORDER BY abs(id - :P:int64)", "", nil},
		{"SELECT id:int64 FROM t ORDER BY id {?desc: DESC}", "", nil},
		{"SELECT id:int64 FROM t {?o: ORDER BY id}", "", nil},
		{"SELECT id:int64 FROM t ORDER BY row_number() OVER (ORDER BY id)", "", nil},
		{"SELECT row_number() OVER (ORDER BY id) AS n:int64 FROM t ORDER BY n", "", nil},
		{"SELECT id:int64 FROM t ORDER BY id FOR UPDATE", "", nil},
		{"SELECT id:int64 FROM t ORDER BY id LIMIT 3 FOR SHARE", "", nil},
		{"SELECT id:int64 FROM t ORDER BY id {?lock: FOR UPDATE}", "", nil},
		{"SELECT id:int64 FROM t ORDER BY id -- c\n", "", nil},
		{"SELECT DISTINCT id:int64 FROM t ORDER BY id", "", nil},
		{"SELECT id:int64 FROM t UNION SELECT id FROM u ORDER BY id", "", nil},
		{"SELECT id:int64, score:int64 FROM t ORDER BY id, :Sort:sqlgen.Order(score)", "", nil},
		{"SELECT id:int64 {?x: , x:int64} FROM t ORDER BY x", "", nil},
		{"SELECT COALESCE(a, :D:int64) AS v:int64 FROM t ORDER BY v", "", nil},
		{"SELECT id:int64, COALESCE(a, :D:int64) AS v:int64 FROM t ORDER BY :Sort:sqlgen.Order(v, id)", "", nil},
		{"SELECT id:int64 FROM t ORDER BY id {?x: } , name", "", nil},
		{"SELECT id:int64, score:int64 FROM t ORDER BY :Sort:sqlgen.Order(score, id) {?x: }", "", nil},
		{"SELECT id:int64 FROM t ORDER BY name = E'x'", "", nil},
		{"SELECT id:int64 FROM t ORDER BY name || $$x$$", "", nil},
		{"SELECT id:int64 FROM t WHERE a = E'x' ORDER BY id", "", nil},
		{"SELECT id:int64 FROM t ORDER BY name /* c */", "", nil},
		{"SELECT id:int64 FROM t ORDER BY id LIMIT 1 FOR UPDATE OF t", "", nil},
		{"SELECT id:int64 FROM t WHERE id = :ID:int64", "", nil},
		{"UPDATE t SET a = 1 RETURNING id:int64", "", nil},
	}
	for _, c := range cases {
		cs, err := compileStatement(1, StatementSpec{Name: "S", Kind: KindMany, SQL: c.sql}, stmtDialect{known: true, style: runtime.DialectDollar, family: "postgres"})
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if cs.OrdinalOrder != c.static || !slices.Equal(cs.OrdinalOrderCols, c.dyn) {
			t.Errorf("%s:\n  got  %q %q\n  want %q %q", c.sql, cs.OrdinalOrder, cs.OrdinalOrderCols, c.static, c.dyn)
		}
	}
}
