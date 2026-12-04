package sqlgen

import (
	"slices"
	"strings"
	"testing"
)

// forcedColNames compiles one statement for a dialect and returns the names of the columns that every
// non-zero SelectCols mask selects (nil when the statement has no projection).
func forcedColNames(t *testing.T, family, sqlText string) (names []string, hasProjection bool) {
	t.Helper()
	cs, err := compileStatement(1, StatementSpec{Name: "S", Kind: KindMany, SQL: sqlText}, stmtDialect{known: true, style: engineStyle[family], family: family})
	if err != nil {
		t.Fatalf("%s: %v", sqlText, err)
	}
	for _, c := range cs.UncondCols {
		if cs.ForcedCols&(1<<uint(c.UncondIdx)) != 0 {
			names = append(names, c.RawName)
		}
	}
	return names, cs.SelectCols
}

// A SelectCols mask always selects the output columns that the SQL outside the select list names: dropping
// one would leave that reference dangling (or silently rebind it to a table column).
func TestSelectColsForcesColumnsReferencedByName(t *testing.T) {
	t.Parallel()
	const grouped = "SELECT MOD(id, 2) AS k:int64, SUM(score) AS total:int64, COUNT(*) AS n:int64 FROM t GROUP BY MOD(id, 2) "
	cases := []struct {
		name, family, sql string
		forced            []string
	}{
		{"order by alias", "postgres", grouped + "ORDER BY total DESC", []string{"total"}},
		{"order by alias, several", "sqlite", grouped + "ORDER BY total DESC, n", []string{"total", "n"}},
		{"group by alias", "mysql", "SELECT MOD(id, 2) AS k:int64, SUM(score) AS total:int64, MAX(id) AS hi:int64 FROM t GROUP BY k", []string{"k"}},
		{"having alias", "mariadb", grouped + "HAVING total > :min:int64", []string{"total"}},
		{"alias without AS", "postgres", "SELECT a + 1 inc:int64, b:int64, c:int64 FROM t ORDER BY inc", []string{"inc"}},
		{"only in an optional block", "postgres", grouped + "{?Sorted: ORDER BY n DESC}", []string{"n"}},
		{"only in a later optional block", "sqlite", grouped + "{?H: HAVING COUNT(*) > 1} {?Sorted: ORDER BY total}", []string{"total"}},
		{"qualified table column is not the alias", "postgres", "SELECT SUM(t.x) AS total:int64, MAX(t.y) AS hi:int64, MIN(t.y) AS lo:int64 FROM t WHERE t.total > 0 GROUP BY t.g ORDER BY t.total", nil},
		{"quoted qualified table column is not the alias", "postgres", `SELECT SUM(x) AS total:int64, MAX(y) AS hi:int64, MIN(y) AS lo:int64 FROM t WHERE t."total" > 0`, nil},
		{"function of the same name is not the alias", "mysql", "SELECT g:int64, MAX(x) AS max:int64, MIN(x) AS min:int64 FROM t GROUP BY g HAVING MAX(x) > 1 AND MIN (x) < 9", nil},
		{"bare column selected as itself", "postgres", "SELECT id:int64, name:string, score:int64 FROM t WHERE score > 0 ORDER BY id", nil},
		// MySQL / MariaDB resolve a HAVING name against the select list only: there even a bare column counts.
		{"bare column in HAVING", "mysql", "SELECT id:int64, status:string, n:int64 FROM orders HAVING status <> :s:string", []string{"status"}},
		{"bare column in ORDER BY after a HAVING", "mariadb", "SELECT g:int64, COUNT(*) AS c:int64, MAX(x) AS hi:int64 FROM t GROUP BY g HAVING COUNT(*) > 1 ORDER BY g", []string{"g"}},
		{"qualified column without alias", "postgres", "SELECT u.id:int64, u.name:string, o.name AS org:string FROM u JOIN o ON o.id = u.org_id ORDER BY id", []string{"id"}},
		{"renamed column", "mysql", "SELECT u.name AS label:string, u.id:int64, u.email:string FROM u WHERE label <> ''", []string{"label"}},
		// Quoted identifiers: PostgreSQL and SQLite "...", MySQL / MariaDB / SQLite `...`, SQLite [...]. Matching
		// ignores case even where the engine would not (PostgreSQL "Total"): over-selecting is harmless.
		{"postgres quoted", "postgres", grouped + `ORDER BY "total" DESC`, []string{"total"}},
		{"postgres quoted, other case", "postgres", grouped + `ORDER BY "Total" DESC`, []string{"total"}},
		{"mysql backquoted", "mysql", grouped + "ORDER BY `total` DESC", []string{"total"}},
		{"mariadb backquoted, other case", "mariadb", grouped + "HAVING `N` > 1", []string{"n"}},
		{"sqlite bracketed", "sqlite", grouped + "ORDER BY [total]", []string{"total"}},
		{"sqlite double-quoted", "sqlite", grouped + `ORDER BY "n"`, []string{"n"}},
		{"unquoted, other case", "postgres", grouped + "ORDER BY TOTAL", []string{"total"}},
		// Conservative: a name in a string literal or a comment still counts.
		{"name in a string literal", "postgres", grouped + "HAVING MAX(tag) <> 'total'", []string{"total"}},
		// The sqlgen.Order columns are forced as before, and combine with the named ones.
		{"order directive and alias", "postgres", "SELECT id:int64, score + 1 AS s:int64, name:string FROM t GROUP BY id, s ORDER BY :sort:sqlgen.Order(name, id)", []string{"id", "s", "name"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ok := forcedColNames(t, tc.family, tc.sql)
			if !ok {
				t.Fatalf("no projection")
			}
			if !slices.Equal(got, tc.forced) {
				t.Errorf("forced columns = %v, want %v", got, tc.forced)
			}
		})
	}
}

// The repro of the sqlgen-verify finding: q.ScoreByParity(ctx, min, ScoreByParityColK) rendered
// "SELECT MOD(id, 2) AS k FROM sg_items ... ORDER BY total DESC". Every rendered projection keeps total.
func TestSelectColsKeepsOrderByAliasInRenderedSQL(t *testing.T) {
	t.Parallel()
	const cfg = `package: q
out: q_gen.go
dialect: postgres
statements:
  - name: ScoreByParity
    kind: many
    sql: |
      SELECT MOD(id, 2) AS k:int64, SUM(score)::bigint AS total:int64, COUNT(*) AS n:int64
      FROM sg_items
      GROUP BY MOD(id, 2)
      HAVING SUM(score) > :min:int64
      ORDER BY total DESC
`
	p, err := planFromYAML("", []byte(cfg))
	if err != nil {
		t.Fatal(err)
	}
	projected := 0
	for _, v := range p.Statements[0].Variants {
		for _, r := range v.Renders {
			if !strings.Contains(r.SQL, "AS total") {
				t.Errorf("%s: %s", v.Label, r.SQL)
			}
		}
		if strings.HasPrefix(v.Label, "columns ") {
			projected++
		}
	}
	if projected == 0 {
		t.Fatalf("no projected variant:\n%s", planDump(p))
	}
}

// A projection must keep the statement's rows: a plain DISTINCT would keep other rows without a column, and
// only the first SELECT of a UNION / INTERSECT / EXCEPT would lose it (invalid SQL). Neither gets one; DISTINCT
// ON and a compound subquery do.
func TestSelectColsProjectionOnlyWhereItKeepsTheRows(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, family, sql string
		projection        bool
	}{
		{"plain", "postgres", "SELECT id:int64, name:string FROM t", true},
		{"distinct", "postgres", "SELECT DISTINCT org_id:int64, name:string FROM t", false},
		{"distinct, lower case", "mysql", "select distinct org_id:int64, name:string from t", false},
		{"distinct on", "postgres", "SELECT DISTINCT ON (org_id) org_id:int64, name:string FROM t ORDER BY org_id, name", true},
		{"union all", "postgres", "SELECT id:int64, name:string FROM t UNION ALL SELECT id, name FROM u", false},
		{"intersect", "sqlite", "SELECT id:int64, name:string FROM t INTERSECT SELECT id, name FROM u", false},
		{"except in an optional block", "mariadb", "SELECT id:int64, name:string FROM t {?NotU: EXCEPT SELECT id, name FROM u}", false},
		{"union in a subquery", "postgres", "SELECT id:int64, name:string FROM t WHERE id IN (SELECT a FROM x UNION SELECT b FROM y)", true},
		{"union in a derived table", "mysql", "SELECT id:int64, name:string FROM (SELECT id, name FROM t UNION ALL SELECT id, name FROM u) AS w", true},
		{"distinct in a subquery", "postgres", "SELECT id:int64, name:string FROM t WHERE id IN (SELECT DISTINCT a FROM x)", true},
		{"count distinct", "postgres", "SELECT org_id:int64, COUNT(DISTINCT name) AS n:int64 FROM t GROUP BY org_id", true},
		// An ordinal position names an output column by its place, which a projection moves.
		{"order by position", "postgres", "SELECT id:int64, name:string, score:int64 FROM t ORDER BY 3 DESC", false},
		{"order by position after a name", "sqlite", "SELECT id:int64, name:string FROM t ORDER BY name, 1", false},
		{"group by position", "mysql", "SELECT org_id:int64, COUNT(*) AS n:int64 FROM t GROUP BY 1", false},
		{"position in an optional block", "mariadb", "SELECT id:int64, name:string FROM t {?Sorted: ORDER BY 2}", false},
		{"order by position, lower case, no space", "postgres", "select id:int64, name:string from t order by 2,1", false},
		{"numbers that are not positions", "mysql", "SELECT id:int64, name:string FROM t WHERE id IN (1, 2) ORDER BY FIELD(id, 3, 1), id + 1 LIMIT 5, 10", true},
		{"a decimal is not a position", "postgres", "SELECT id:int64, name:string FROM t ORDER BY 1.5, id", true},
		{"position after a quoted parenthesis", "postgres", "SELECT id:int64, name:string FROM t ORDER BY COALESCE(name, ')'), 2", false},
		{"position after an optional item", "postgres", "SELECT id:int64, name:string FROM t ORDER BY {?ByName: name,} 2", false},
		{"position after a dash comment without a blank", "postgres", "SELECT id:int64, name:string FROM t ORDER BY name --)\n, 2", false},
		{"quoted integer is not a position", "postgres", "SELECT id:int64, name:string FROM t ORDER BY '2', id", true},
		{"signed position", "sqlite", "SELECT id:int64, name:string FROM t ORDER BY id, +2", false},
		{"sum with an integer is not a position", "sqlite", "SELECT id:int64, name:string FROM t ORDER BY 2+0, id - 1", true},
		{"position after a comment", "postgres", "SELECT id:int64, name:string FROM t ORDER BY /* the name */ 2", false},
		{"position before a comment", "mysql", "SELECT id:int64, name:string FROM t ORDER BY 2 -- the name", false},
		{"distinct on position", "postgres", "SELECT DISTINCT ON (1) org_id:int64, name:string FROM t ORDER BY org_id", false},
		{"rollup position", "postgres", "SELECT a:string, b:string, COUNT(*) AS n:int64 FROM t GROUP BY ROLLUP (1, 2)", false},
		{"grouping sets position", "postgres", "SELECT a:string, b:string, COUNT(*) AS n:int64 FROM t GROUP BY GROUPING SETS ((a), (2))", false},
		{"rollup of names", "mysql", "SELECT a:string, b:string, COUNT(*) AS n:int64 FROM t GROUP BY a, b WITH ROLLUP", true},
		// A modifier or a comment before the first column sits in that column's text, which a projection drops.
		{"distinct after a hint", "mysql", "SELECT /*+ MAX_EXECUTION_TIME(500) */ DISTINCT city:string, country:string FROM addr", false},
		{"distinctrow", "mariadb", "SELECT DISTINCTROW city:string, country:string FROM addr", false},
		{"distinct after a dash comment", "postgres", "SELECT --note\nDISTINCT city:string, country:string FROM addr", false},
		{"calc found rows", "mysql", "SELECT SQL_CALC_FOUND_ROWS id:int64, name:string FROM t LIMIT 10", false},
		{"column named like a modifier", "postgres", "SELECT all_items:int64, name:string FROM t", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, got := forcedColNames(t, tc.family, tc.sql); got != tc.projection {
				t.Errorf("projection = %v, want %v", got, tc.projection)
			}
		})
	}
}
