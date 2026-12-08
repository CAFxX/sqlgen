package gen

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/genrt"
)

// What the FROM clauses of a statement and of its scalar sub-queries introduce, at the edges: a statement
// without a FROM of its own has no outer names, and a sub-query in a FROM (it starts with SELECT, WITH or
// VALUES) is no parenthesized join, so the names inside it introduce nothing outside it.
func TestChunkingFromClauseEdges(t *testing.T) {
	t.Parallel()
	const hidden = "which its FROM does not name so spelled"
	for _, tc := range []struct{ sql, want string }{
		{"SELECT (SELECT sum(t.n) FROM u t) AS s:int64 WHERE 1 IN (:ids:[]int64)", ""},
		{"SELECT (SELECT sum(u.n) FROM (SELECT 1 AS n FROM w, u)) AS s:int64 FROM t WHERE id IN (:ids:[]int64)", hidden},
		{"SELECT (SELECT sum(u.n) FROM (WITH c AS (SELECT 1) SELECT 1 AS n FROM c, u)) AS s:int64 FROM t WHERE id IN (:ids:[]int64)", hidden},
		{"SELECT (SELECT sum(u.n) FROM (VALUES (1), u)) AS s:int64 FROM t WHERE id IN (:ids:[]int64)", hidden},
		{"SELECT (SELECT sum(u.n) FROM (w CROSS JOIN u)) AS s:int64 FROM t WHERE id IN (:ids:[]int64)", ""},
	} {
		cs, err := compileCalls(t, "postgres", tc.sql)
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if !cs.CanBatch || cs.Decomposable != (tc.want == "") || !strings.Contains(cs.NotDecomposableWhy, tc.want) {
			t.Errorf("%s: chunkable %v (%q), want %q", tc.sql, cs.Decomposable, cs.NotDecomposableWhy, tc.want)
		}
	}
}

// A VALUES source is joined by an equality that is a whole conjunct: what follows it ends the conjunct (AND,
// a clause, ";" or the end of the statement). Anything else makes it part of a larger expression. When
// unsure, including on text no server accepts, the statement is not chunked.
func TestValuesJoinConjunctEnds(t *testing.T) {
	t.Parallel()
	const update = "UPDATE t SET n = v.d FROM (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d) WHERE "
	cases := []struct {
		sql  string
		want bool
	}{
		{"DELETE FROM t AND t.id IN (:ids:[]int64)", false},
		{"DELETE FROM t WHERE t.a = 1 FROM u AND t.id IN (:ids:[]int64)", false},
		{update + "v.id = t.", false},
		{update + "t. = v.id", false},
		{update + "x + id = v.id", false},
		{update + "t.x IS TRUE AND id = v.id", true},
		{"DELETE FROM t WHERE IN (:ids:[]int64)", false},
	}
	for _, eq := range []string{"t.id = v.id", "v.id = t.id", "v.id = id"} {
		for _, end := range []string{"", " AND t.x = 1", " RETURNING t.id", ";"} {
			cases = append(cases, struct {
				sql  string
				want bool
			}{update + eq + end, true})
		}
		for _, end := range []string{" OR t.x = 1", " + 1", " <> 0", " IS TRUE", " COLLATE nocase", " = 1"} {
			cases = append(cases, struct {
				sql  string
				want bool
			}{update + eq + end, false})
		}
	}
	for _, tc := range cases {
		cs, err := compileStatement(1, StatementSpec{Name: "S", Kind: KindExec, SQL: tc.sql}, stmtDialect{known: true, style: genrt.DialectDollar, family: "postgres"})
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if !cs.CanBatch || cs.Decomposable != tc.want {
			t.Errorf("%s: decomposable = %v (%s), want %v", tc.sql, cs.Decomposable, cs.NotDecomposableWhy, tc.want)
		}
	}
}

// An output column's expression is its whole SQL exactly when it is one of the spliced projection columns or
// stands in one segment of the statement ahead of the column predicates.
func TestPropertyVerbatimColumnExpression(t *testing.T) {
	t.Parallel()
	words := []string{"a", "b", "c", "a + b", "lower(c)"}
	kinds := []genrt.SlotKind{genrt.SlotSelectCols, genrt.SlotColPreds, genrt.SlotScalar}
	rng := rand.New(rand.NewPCG(73, 79))
	outcomes := map[bool]int{}
	for range 3000 {
		cs := &compiledStmt{}
		n := 1 + rng.IntN(4)
		for i := range n {
			cs.Root.Segments = append(cs.Root.Segments, " "+words[rng.IntN(len(words))]+" ")
			if i < n-1 {
				cs.Root.Slots = append(cs.Root.Slots, slotRef{Kind: kinds[rng.IntN(len(kinds))]})
			}
		}
		if rng.IntN(3) == 0 {
			cs.SelectColExprs = []string{words[rng.IntN(len(words))]}
		}
		expr := ""
		if rng.IntN(8) != 0 {
			expr = words[rng.IntN(len(words))]
		}
		ahead := slices.IndexFunc(cs.Root.Slots, func(s slotRef) bool { return s.Kind == genrt.SlotColPreds }) + 1
		if ahead == 0 {
			ahead = len(cs.Root.Segments)
		}
		want := expr != "" && (slices.Contains(cs.SelectColExprs, expr) ||
			slices.ContainsFunc(cs.Root.Segments[:ahead], func(s string) bool { return strings.Contains(s, expr) }))
		if got := (&stmtParser{cs: cs}).verbatimColExpr(expr); got != want {
			t.Fatalf("segments %q, slots %v, projection %q: verbatimColExpr(%q) = %v, want %v", cs.Root.Segments, cs.Root.Slots, cs.SelectColExprs, expr, got, want)
		}
		outcomes[want]++
	}
	if outcomes[true] < 300 || outcomes[false] < 300 {
		t.Fatalf("outcomes %v: too few of one kind", outcomes)
	}
}
