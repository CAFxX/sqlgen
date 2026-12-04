package sqlgen

import (
	"slices"
	"testing"

	"github.com/CAFxX/sqlgen/runtime/rt"
)

// The sort keys a wrapped ordered SELECT carries out of the wrapper (rt.QueryDescriptor.SortKeys) sort
// exactly like the statement's own ORDER BY, or are absent (the wire path then runs the statement
// sequentially whenever it would wrap it).
func TestSortKeys(t *testing.T) {
	t.Parallel()
	none := []string(nil)
	l := func(s ...string) []string { return s }
	cases := []struct {
		sql        string
		keys, mods []string // mods nil: a sqlgen.Order directive
	}{
		{"SELECT id:int64 FROM t ORDER BY id", l("id"), l("")},
		{"SELECT id:int64 FROM t WHERE a = :A:int64 ORDER BY score DESC, id  desc LIMIT :N:int64", l("score", "id"), l("DESC", "desc")},
		{"SELECT id:int64 FROM t ORDER BY lower(name) NULLS FIRST, t.id USING < FETCH FIRST 3 ROWS ONLY", l("lower(name)", "t.id"), l("NULLS FIRST", "USING <")},
		{`SELECT id:int64 FROM t ORDER BY name COLLATE "C" DESC NULLS LAST`, l(`name COLLATE "C"`), l("DESC NULLS LAST")},
		// an output alias resolves to its expression in the select list
		{"SELECT k AS kk:int64, SUM(s) AS total:int64 FROM t GROUP BY k ORDER BY total DESC, kk", l("(SUM(s))", "k"), l("DESC", "")},
		{"SELECT a.score AS id:int64, a.id AS score:int64 FROM t a ORDER BY id, score", l("(a.score)", "(a.id)"), l("", "")},
		{"SELECT p.id:int64 FROM t p JOIN u ON u.id = p.id ORDER BY id", l("(p.id)"), l("")},
		{`SELECT SUM(s) AS total:int64 FROM t ORDER BY "total"`, l("(SUM(s))"), l("")},
		{`SELECT SUM(s) AS total:int64 FROM t ORDER BY "Total"`, l(`"Total"`), l("")},
		// window functions and locking clauses are fine in the select list
		{"SELECT id:int64 FROM t ORDER BY row_number() OVER (ORDER BY id)", l("row_number() OVER (ORDER BY id)"), l("")},
		{"SELECT row_number() OVER (ORDER BY id) AS n:int64 FROM t ORDER BY n", l("(row_number() OVER (ORDER BY id))"), l("")},
		{"SELECT id:int64 FROM t ORDER BY id FOR UPDATE", l("id"), l("")},
		{"SELECT id:int64 FROM t ORDER BY id LIMIT 3 FOR SHARE", l("id"), l("")},
		{"SELECT id:int64 FROM t ORDER BY id {?Lock: FOR UPDATE}", l("id"), l("")},
		{"SELECT id:int64 FROM t ORDER BY id LIMIT 1 FOR UPDATE OF t", l("id"), l("")},
		// parentheses around a slot, a subquery, a WITHIN GROUP's ORDER BY: depth is tracked
		{"SELECT id:int64 FROM t WHERE id IN (:IDs:[]int64) AND x = (SELECT max(y) FROM u ORDER BY 1 LIMIT 1) ORDER BY id", l("id"), l("")},
		{"SELECT id:int64 FROM t ORDER BY id {?Lim: LIMIT :N:int64}", l("id"), l("")},
		{"SELECT id:int64 FROM t ORDER BY id;", l("id"), l("")},
		{"SELECT id:int64 FROM t ORDER BY `id` DESC", l("id"), l("DESC")},
		{"SELECT id:int64, score:int64 FROM t ORDER BY :Sort:sqlgen.Order(score, id) {?Lim: LIMIT :N:int64}", l("score", "id"), none},
		{"SELECT id:int64, score:int64 FROM t ORDER BY :Sort:sqlgen.Order(score, id) LIMIT :N:int64", l("score", "id"), none},
		{"SELECT id:int64, a.v AS score:int64 FROM t a WHERE :After:sqlgen.Seek ORDER BY :Sort:sqlgen.Order(score, id)", l("(a.v)", "id"), none},
		// cannot be proven: none
		{"SELECT id:int64 FROM t ORDER BY 1", none, none},
		{"SELECT id:int64 FROM t ORDER BY id, 2 DESC", none, none},
		{"SELECT id:int64 FROM t ORDER BY abs(id - :P:int64)", none, none},
		{"SELECT id:int64 FROM t ORDER BY id {?Desc: DESC}", none, none},
		{"SELECT id:int64 FROM t {?O: ORDER BY id}", none, none},
		{"SELECT id:int64 FROM t ORDER BY id -- c\n", none, none},
		{"SELECT DISTINCT id:int64 FROM t ORDER BY id", none, none},
		{"SELECT id:int64 FROM t UNION SELECT id FROM u ORDER BY id", none, none},
		{"SELECT id:int64, score:int64 FROM t ORDER BY id, :Sort:sqlgen.Order(score)", none, none},
		{"SELECT id:int64 {?X: , x:int64} FROM t ORDER BY x", none, none},
		{"SELECT COALESCE(a, :D:int64) AS v:int64 FROM t ORDER BY v", none, none},
		{"SELECT id:int64, COALESCE(a, :D:int64) AS v:int64 FROM t ORDER BY :Sort:sqlgen.Order(v, id)", none, none},
		{"SELECT id:int64 FROM t ORDER BY id {?X: } , name", none, none},
		{"SELECT id:int64, score:int64 FROM t ORDER BY :Sort:sqlgen.Order(score, id) {?X: }", none, none},
		{"SELECT id:int64 FROM t ORDER BY name = E'x'", none, none},
		{"SELECT id:int64 FROM t ORDER BY name || $$x$$", none, none},
		{"SELECT id:int64 FROM t WHERE a = E'x' ORDER BY id", none, none},
		{"SELECT id:int64 FROM t ORDER BY name /* c */", none, none},
		{"SELECT id:int64 FROM t WHERE id = :ID:int64", none, none},
		{"UPDATE t SET a = 1 RETURNING id:int64", none, none},
	}
	for _, c := range cases {
		cs, err := compileStatement(1, StatementSpec{Name: "S", Kind: KindMany, SQL: c.sql}, stmtDialect{known: true, style: rt.DialectDollar, family: "postgres"})
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if !slices.Equal(cs.SortKeys, c.keys) || !slices.Equal(cs.SortKeyMods, c.mods) {
			t.Errorf("%s:\n  got  %q %q\n  want %q %q", c.sql, cs.SortKeys, cs.SortKeyMods, c.keys, c.mods)
		}
	}
}
