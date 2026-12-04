package sqlgen

import (
	"slices"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/internal/plan"
)

func compileCalls(t *testing.T, dialect, sql string, scalar ...string) (*compiledStmt, error) {
	t.Helper()
	style, err := parseDialect(dialect)
	if err != nil {
		t.Fatal(err)
	}
	return compileStatement(1, StatementSpec{Name: "S", Kind: KindMany, SQL: sql, ScalarFunctions: scalar},
		stmtDialect{known: true, style: style, family: dialect})
}

// TestChunkingCallsFailClosed: a SELECT is chunked only when every call of its select list is known not to
// be an aggregate. want "" means chunkable, otherwise a part of the reason.
func TestChunkingCallsFailClosed(t *testing.T) {
	t.Parallel()
	const tail = " FROM t WHERE id IN (:ids:[]int64)"
	cases := []struct {
		dialect, list, want string
	}{
		// aggregates, however they are written
		{"postgres", "regr_slope(y, x) AS s:float64", "aggregate function regr_slope()"},
		{"postgres", "coalesce(sum(n), 0) AS s:int64", "aggregate function sum()"},
		{"postgres", "1 + (2 * (COUNT (*))) AS s:int64", "aggregate function count()"},
		{"postgres", "pg_catalog.sum(n) AS s:int64", "aggregate function pg_catalog.sum()"},
		{"postgres", `"sum"(n) AS s:int64`, `aggregate function "sum"()`},
		{"postgres", "CAST(max(n) AS bigint) AS s:int64", "aggregate function max()"},
		{"postgres", "xmlagg(n)::text AS s:string", "aggregate function xmlagg()"},
		{"cockroachdb", "concat_agg(n) AS s:string", "aggregate function concat_agg()"},
		{"mysql", "ST_Collect(g) AS s:string", "aggregate function st_collect()"},
		{"mysql", "`SUM`(n) AS s:int64", "aggregate function `SUM`()"},
		{"mariadb", "if(sum(n) > 0, 1, 0) AS s:int64", "aggregate function sum()"},
		{"sqlite", "jsonb_group_array(n) AS s:string", "aggregate function jsonb_group_array()"},
		{"sqlite", "max(a, b) AS s:int64", "aggregate function max()"},
		{"postgres", "any_value(n) AS s:int64", "aggregate function any_value()"},
		// anything sqlgen cannot know
		{"postgres", "zz_total(n) AS s:int64", "calls zz_total(), which sqlgen does not know to be scalar"},
		{"postgres", "lower(zz_total(n)) AS s:string", "calls zz_total()"},
		{"postgres", "app.lower(n) AS s:string", "calls app.lower()"},
		{"postgres", `"MyFn"(n) AS s:string`, `calls "MyFn"()`},
		{"postgres", `app . "fn" (n) AS s:string`, `calls app."fn"()`},
		{"postgres", `"Lower"(n) AS s:string`, `calls "Lower"()`},
		{"postgres", "somme_é(n) AS s:int64", "calls somme_é()"},
		{"postgres", "zone(n) AS s:int64", "calls zone()"},
		{"postgres", "(x).fn(n) AS s:int64", "calls .fn()"},
		{"postgres", "zz_total/* c */(n) AS s:int64", "calls zz_total()"},
		{"postgres", "zz_total(n)::int AS s:int64", "calls zz_total()"},
		{"postgres", "a IS DISTINCT FROM b AS d:bool, zz_total(c) AS s:int64", "calls zz_total()"},
		{"mysql", "`zz`(n) AS s:int64", "calls `zz`()"},
		{"mysql", `"zz"(n) AS s:int64`, `calls "zz"()`},
		{"mysql", "2sum(n) AS s:int64", "calls 2sum()"},
		{"sqlite", "[zz](n) AS s:int64", "calls [zz]()"},
		// syntax only an aggregate or a window takes, nested
		{"postgres", "coalesce(row_number() OVER (), 0) AS s:int64", "window function"},
		{"postgres", "lower(name) FILTER (WHERE a) AS s:string", "FILTER"},
		// aggregates of a sub-query that may belong to the statement
		{"postgres", "(SELECT sum(t.n)) AS s:int64", "has no FROM"},
		{"sqlite", "(SELECT sum(n)) AS s:int64", "has no FROM"},
		{"postgres", "(SELECT count(*)) AS s:int64", "has no FROM"},
		{"postgres", "(SELECT max(t.n) FROM u) AS s:int64", "takes a column of t, which its FROM does not name"},
		{"mysql", "(SELECT max(t.n) FROM u WHERE u.t = 1) AS s:int64", "takes a column of t"},
		{"postgres", "(SELECT zz_total(t.n) FROM u) AS s:int64", "calls zz_total() in a sub-query"},
		{"postgres", "(SELECT count(*) FILTER (WHERE t.n > 0)) AS s:int64", "has no FROM"},
		{"postgres", "(SELECT count(*) FILTER (WHERE t.n > 0) FROM u) AS s:int64", "takes a column of t"},
		{"postgres", "(SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY t.n)) AS s:float64", "has no FROM"},
		{"postgres", "(SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY t.n) FROM u) AS s:float64", "takes a column of t"},
		{"postgres", "(SELECT sum(t.n) FROM u WHERE t = 1) AS s:int64", "takes a column of t"},
		{"postgres", "(SELECT sum(t.n) FROM u JOIN w ON w.a = t) AS s:int64", "takes a column of t"},
		{"postgres", "(SELECT sum(t.n) FROM t t2) AS s:int64", "takes a column of t"},
		{"postgres", "(SELECT sum(t.n) FROM u AS v WHERE v.a = 1) AS s:int64", "takes a column of t"},
		{"postgres", "(SELECT sum(t.n) UNION SELECT 1 FROM t) AS s:int64", "has no FROM"},
		{"postgres", "(SELECT 1 FROM t UNION SELECT sum(t.n)) AS s:int64", "has no FROM"},
		{"postgres", "(SELECT max(u.v) FROM u UNION SELECT max(u.v) FROM w) AS s:int64", "takes a column of u"},
		{"postgres", "(SELECT sum(t.n + (SELECT max(u.v) FROM u)) FROM u) AS s:int64", "takes a column of t"},
		{"postgres", "(SELECT sum(u.v + (SELECT max(w.v) FROM w)) FROM u) AS s:int64", "takes a sub-query"},
		{"postgres", "(SELECT (SELECT max(t.n) FROM w) FROM u) AS s:int64", "takes a column of t"},
		{"postgres", "(SELECT (SELECT sum(u.v) FROM w) FROM u) AS s:int64", "takes a column of u"},
		{"postgres", "(SELECT l.v FROM u, LATERAL (SELECT sum(t.n) AS v) l) AS s:int64", "has no FROM"},
		{"postgres", "(WITH t AS (SELECT 1 AS n) SELECT sum(t.n) FROM u) AS s:int64", "takes a column of t"},
		// an unqualified column may be the statement's, even in a sub-query with a FROM
		{"postgres", "(SELECT sum(amount) FROM u WHERE u.t = t.id) AS s:int64", "takes amount, which is not qualified by a table of its FROM (qualify the column)"},
		{"mysql", "(SELECT sum(`amount`) FROM u) AS s:int64", "takes `amount`, which is not qualified"},
		{"sqlite", "(SELECT count(u) FROM u) AS s:int64", "takes u, which is not qualified"},
		{"postgres", "(SELECT sum(u.v * t.rate) FROM app.u WHERE u.t = t.id) AS s:int64", "takes a column of t"},
		{"postgres", "(SELECT sum(u.v + amount) FROM u) AS s:int64", "takes amount"},
		{"postgres", "(SELECT count(*) FILTER (WHERE u.v > t.n) FROM u) AS s:int64", "takes a column of t"},
		{"postgres", "(SELECT count(*) FILTER (WHERE active) FROM u) AS s:int64", "takes active"},
		{"postgres", "(SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY n) FROM u) AS s:float64", "takes n"},
		{"postgres", "(SELECT string_agg(u.name, ', ' ORDER BY name) FROM u) AS s:string", "takes name"},
		// words that name a column in some engine are not read as syntax
		{"postgres", "(SELECT sum(values) FROM u) AS s:int64", "takes values"},
		{"postgres", "(SELECT sum(row) FROM u) AS s:int64", "takes row"},
		{"mysql", "(SELECT max(end) FROM u) AS s:int64", "takes end"},
		{"mysql", "(SELECT max(u.v + offset) FROM u) AS s:int64", "takes offset"},
		{"sqlite", "(SELECT max(asc) FROM u) AS s:int64", "takes asc"},
		{"sqlite", "(SELECT max(localtime) FROM u) AS s:int64", "takes localtime"},
		{"postgres", "(SELECT max(CASE WHEN u.v > 0 THEN first END) FROM u) AS s:int64", "takes first"},
		{"mysql", "(SELECT sum(2t.n) FROM u) AS s:int64", "takes a column of 2t"},
		{"mysql", "(SELECT sum(1e.n + 1) FROM u) AS s:int64", "takes a column of 1e"},
		{"mysql", "(SELECT sum(2t) FROM u) AS s:int64", "takes 2t, which is not qualified"},
		{"mysql", "(SELECT sum(x.2t.n) FROM x) AS s:int64", "takes a column of x.2t"},
		// the qualifier is matched as written, schema included
		{"postgres", "(SELECT sum(a.t.n) FROM b.t) AS s:int64", "takes a column of a.t"},
		{"mysql", "(SELECT sum(a.t.n) FROM b.t) AS s:int64", "takes a column of a.t"},
		{"postgres", "(SELECT sum(a.u.n) FROM u) AS s:int64", "takes a column of a.u"},
		{"postgres", "(SELECT sum(app.x.n) FROM app.u AS x) AS s:int64", "takes a column of app.x"},
		{"postgres", "(SELECT sum(app.generate_series.n) FROM app.generate_series(1, 2)) AS s:int64", "takes a column of app.generate_series"},
		{"postgres", "(SELECT sum(db.app.u.n) FROM app.u) AS s:int64", "takes a column of db.app.u"},
		{"mysql", "(SELECT sum(x.n) FROM u AS X) AS s:int64", "takes a column of x"},
		{"postgres", `(SELECT sum(x.n) FROM u AS "X") AS s:int64`, "takes a column of x"},
		{"postgres", `(SELECT sum("X".n) FROM u AS X) AS s:int64`, `takes a column of "X"`},
		{"postgres", "(SELECT sum(é.n) FROM u É) AS s:int64", "takes a column of é"},
		// an alias on a parenthesized join hides the names inside it
		{"postgres", "(SELECT sum(u.n) FROM (u CROSS JOIN w) AS j WHERE j.id = 1) AS s:int64", "takes a column of u, which its FROM does not name"},
		{"sqlite", "(SELECT sum(u.n) FROM (u CROSS JOIN w) j) AS s:int64", "takes a column of u"},
		{"postgres", "(SELECT sum(u.n) FROM ((u CROSS JOIN w) AS k CROSS JOIN v) AS j) AS s:int64", "takes a column of u"},
		{"postgres", "(SELECT sum(t.n) FROM (t CROSS JOIN u) AS j WHERE j.id = 1) AS s:int64", "takes a column of t"},
		// the statement's t, in sub-queries whose FROM seems to name a t of their own
		{"postgres", "(SELECT sum(t.n) FROM t use) AS s:int64", "a name the FROM of the statement uses too"},
		{"postgres", "(SELECT sum(t.n) FROM u t partition) AS s:int64", "a name the FROM of the statement uses too"},
		{"mysql", "(SELECT sum(t.n) FROM t offset) AS s:int64", "a name the FROM of the statement uses too"},
		{"sqlite", "(SELECT sum(t.n) FROM t window) AS s:int64", "a name the FROM of the statement uses too"},
		{"sqlite", "(SELECT sum(t.n) FROM t 'x') AS s:int64", "a name the FROM of the statement uses too"},
		{"mariadb", "(SELECT sum(t.n) FROM t FOR SYSTEM_TIME ALL x) AS s:int64", "a name the FROM of the statement uses too"},
		{"cockroachdb", "(SELECT sum(t.n) FROM t@i x) AS s:int64", "a name the FROM of the statement uses too"},
		{"postgres", "(SELECT 1 FROM generate_series(1, max(t.n)) g, t) AS s:int64", "a name the FROM of the statement uses too"},
		{"postgres", "(SELECT 1 FROM w JOIN v ON max(t.n) > 0, t) AS s:int64", "a name the FROM of the statement uses too"},
		{"postgres", "EXISTS (SELECT w.from, max(t.n) FROM u, w) AS s:bool", "takes a column of t"},
		// MySQL, MariaDB and SQLite take a column the inner table lacks from the statement's table of that name
		{"mysql", "(SELECT sum(t.n) FROM u AS t) AS s:int64", "takes a column of t, a name the FROM of the statement uses too"},
		{"sqlite", "(SELECT sum(t.n) FROM t) AS s:int64", "a name the FROM of the statement uses too"},
		{"mariadb", "(SELECT sum(T.n) FROM u AS T) AS s:int64", "a name the FROM of the statement uses too"},
		{"postgres", `(SELECT sum("t".n) FROM u AS "t") AS s:int64`, "a name the FROM of the statement uses too"},

		// spellings that once hid an aggregate (each returned one row for two on its engine)
		{"postgres", "sum(n) AS materialized:int64", "aggregate function sum()"},
		{"sqlite", "zz(n) AS materialized:int64", "calls zz()"},
		{"postgres", "sum\f(n) AS s:int64", "aggregate function sum()"},
		{"postgres", "sum\v(n) AS s:int64", "aggregate function sum()"},
		{"sqlite", "sum\f(n) AS s:int64", "aggregate function sum()"},
		{"mysql", "sum\x01(n) AS s:int64", "aggregate function sum()"},
		{"sqlite", "\ufeffsum(n) AS s:int64", "aggregate function sum()"},
		{"mysql", "1 AS a:int64, @from, sum(n) AS s:int64", "aggregate function sum()"},
		{"mariadb", "1 AS a:int64, 1=@where, sum(n) AS s:int64", "aggregate function sum()"},
		{"mariadb", "1 AS a:int64, 2 AS b:int64, $from, sum(n) AS s:int64", "aggregate function sum()"},
		{"mariadb", "$abs(n) AS s:int64", "calls $abs()"},
		{"mariadb", "1$abs(n) AS s:int64", "calls 1$abs()"},
		{"sqlite", "1 AS a:int64, -[from], sum(n) AS s:int64", "aggregate function sum()"},
		{"sqlite", "1 AS a:int64, 1||[where], sum(n) AS s:int64", "aggregate function sum()"},
		{"mariadb", "(SELECT sum($1) FROM u) AS s:int64", "takes $1, which is not qualified"},
		{"mariadb", "(SELECT sum($n) FROM u) AS s:int64", "takes $n, which is not qualified"},
		{"mysql", "(SELECT sum(1e) FROM u) AS s:int64", "takes 1e, which is not qualified"},
		{"mysql", "(SELECT sum(1_000) FROM u) AS s:int64", "takes 1_000, which is not qualified"},
		{"mysql", "(SELECT sum(0X1) FROM u) AS s:int64", "takes 0X1, which is not qualified"},
		{"mariadb", "(SELECT sum(0o1) FROM u) AS s:int64", "takes 0o1, which is not qualified"},
		{"mariadb", "(SELECT sum(0b12) FROM u) AS s:int64", "takes 0b12, which is not qualified"},
		{"sqlite", "(SELECT sum(true) FROM u) AS s:int64", "takes true, which is not qualified"},
		{"sqlite", "(SELECT count(*) FILTER (WHERE FALSE) FROM u) AS s:int64", "takes FALSE, which is not qualified"},
		// PostgreSQL's attribute notation: t.count is count(t) when t has no column count
		{"postgres", "t.count AS s:int64", "calls count(t) if t has no column count"},
		{"postgres", "(t).max AS s:string", "calls max() on what stands before .max"},
		{"cockroachdb", `public.t."array_agg" AS s:string`, "calls array_agg(public.t) if public.t has no column array_agg"},
		{"postgres", "coalesce(t.json_agg, '') AS s:string", "calls json_agg(t)"},
		{"postgres", "(SELECT t.count FROM u) AS s:int64", "takes a column of t"},
		{"postgres", "(SELECT (t).min FROM u) AS s:int64", "calls min() on what stands before .min"},
		{"postgres", "(SELECT u.count FROM u) AS s:int64, t.counter AS c:int64, t.id.x AS x:int64, t.\"COUNT\" AS d:int64", ""},
		{"mysql", "t.count AS s:int64, t.max AS m:int64", ""},
		{"mariadb", "@x AS a:int64, @@global.sql_mode AS m:string, 1.5e+3 + .5 + 2. + 1E-3 + 0x1F + 0b01 AS s:float64", ""},
		{"mysql", "(SELECT sum(u.v * 1.5e+3 + .5 - 2. + 1e5 + 7 + 0b01 + @x) FROM u) AS s:float64", ""},

		// keywords that an engine lets a user aggregate be named after
		{"mariadb", "array(n) AS s:int64", "calls array()"},
		{"mariadb", "asymmetric(n) AS s:int64", "calls asymmetric()"},
		{"mariadb", "ilike(n) AS s:int64", "calls ilike()"},
		{"mariadb", "lateral(n) AS s:int64", "calls lateral()"},
		{"mariadb", "placing(n) AS s:int64", "calls placing()"},
		{"mariadb", "similar(n) AS s:int64", "calls similar()"},
		{"mariadb", "symmetric(n) AS s:int64", "calls symmetric()"},
		{"postgres", "ilike(n) AS s:int64", "calls ilike()"},
		{"postgres", "is(n) AS s:int64", "calls is()"},
		{"postgres", "join(n) AS s:int64", "calls join()"},
		{"postgres", "like(n) AS s:int64", "calls like()"},
		{"postgres", "similar(n) AS s:int64", "calls similar()"},
		{"postgres", "1 + join(n) AS s:int64", "calls join()"},
		{"postgres", "CASE WHEN NOT ilike(n) THEN 1 END AS s:int64", "calls ilike()"},
		{"postgres", "a ILIKE ('x') AS a:bool, b NOT LIKE ('y') AS b:bool, c IS NOT DISTINCT FROM (d) AS c:bool, n BETWEEN SYMMETRIC (1) AND (2) AS d:bool", ""},
		{"mysql", "(SELECT max(b.v) FROM u JOIN LATERAL (SELECT 1 AS v) b) AS s:int64", ""},
		{"postgres", `(SELECT t.U&"\0063ount") AS s:int64`, `it has a U&"..." identifier`},

		// an operand follows a multi-word operator or a clause keyword: like( there is a call
		{"postgres", "0 IS DISTINCT FROM like(n) AS s:bool", "calls like()"},
		{"postgres", "0 IS NOT DISTINCT FROM like(n) AS s:bool", "calls like()"},
		{"postgres", "n LIKE like(n) AS s:bool", "calls like()"},
		{"postgres", "n NOT ILIKE like(n) AS s:bool", "calls like()"},
		{"postgres", "n SIMILAR TO like(n) AS s:bool", "calls like()"},
		{"postgres", "n NOT SIMILAR TO 'a' ESCAPE like(n) AS s:bool", "calls like()"},
		{"postgres", "n BETWEEN like(n) AND 2 AS s:bool", "calls like()"},
		{"postgres", "n NOT BETWEEN SYMMETRIC like(n) AND 2 AS s:bool", "calls like()"},
		{"postgres", "n BETWEEN ASYMMETRIC like(n) AND 2 AS s:bool", "calls like()"},
		{"postgres", "at AT TIME ZONE like(n) AS s:string", "calls like()"},
		{"postgres", "substring(a FROM like(n)) AS s:string", "calls like()"},
		{"postgres", "substring(a FROM 1 FOR like(n)) AS s:string", "calls like()"},
		{"postgres", "substring(a SIMILAR like(n) ESCAPE '#') AS s:string", "calls like()"},
		{"postgres", "overlay(a PLACING like(n) FROM 1) AS s:string", "calls like()"},
		{"postgres", "position(a IN like(n)) AS s:int64", "calls like()"},
		{"postgres", "trim(BOTH like(n) FROM a) AS s:string", "calls like()"},
		{"postgres", "(SELECT DISTINCT like(t.n) FROM u) AS s:int64", "calls like()"},
		{"postgres", "(SELECT DISTINCT ON (u.a) like(t.n) FROM u) AS s:int64", "calls like()"},
		{"postgres", "(SELECT DISTINCT ON (u.a) sum(t.n) FROM u) AS s:int64", "aggregate function sum()"},
		{"postgres", "(SELECT 1 FROM u WHERE like(t.n) > 0) AS s:int64", "calls like()"},
		{"postgres", "(SELECT 1 FROM u JOIN w ON like(t.n) > 0) AS s:int64", "calls like()"},
		{"postgres", "(SELECT 1 FROM u GROUP BY u.a HAVING like(t.n) > 0) AS s:int64", "calls like()"},
		{"postgres", "(SELECT 1 FROM u ORDER BY like(t.n)) AS s:int64", "calls like()"},
		{"postgres", "(SELECT 1 FROM u LIMIT like(t.n)) AS s:int64", "calls like()"},
		{"postgres", "(SELECT 1 FROM u OFFSET like(t.n)) AS s:int64", "calls like()"},
		// and where an operand precedes it, like stays the operator
		{"postgres", "0 IS DISTINCT FROM n AND n LIKE ('x') AS s:bool", ""},
		{"postgres", "t.from LIKE ('x') AS a:bool, u.zone LIKE ('x') AS b:bool, escape LIKE ('x') AS c:bool, between NOT LIKE ('x') AS d:bool", ""},
		{"postgres", "(SELECT 1 FROM u WHERE u.a LIKE ('x') AND u.b NOT ILIKE ('y') ORDER BY u.a LIKE ('z')) AS s:int64", ""},

		// legitimate select lists stay chunkable
		{"postgres", "id:int64", ""},
		{"postgres", "lower(coalesce(name, '')) AS s:string", ""},
		{"postgres", "pg_catalog.lower(name) AS s:string", ""},
		{"postgres", `"lower"(name) AS s:string`, `calls "lower"()`},
		{"postgres", `pg_catalog."lower"(name) AS s:string`, `calls pg_catalog."lower"()`},
		{"mysql", "`lower`(name) AS s:string", "calls `lower`()"},
		{"postgres", `"pg_catalog".lower(name) AS s:string`, ""},
		{"postgres", "CAST(n AS numeric(10, 2)) AS a:string, n::varchar(3) AS b:string, n::character varying(3) AS c:string, n::pg_catalog.varchar(3) AS d:string", ""},
		{"postgres", "CASE WHEN n IN (1, 2) THEN (a) ELSE (b) END AS s:int64", ""},
		{"postgres", "a AND (b OR NOT (c)) AS s:bool, n = ANY (arr) AS t:bool, at AT TIME ZONE ('UTC') AS u:string", ""},
		{"postgres", "EXISTS (SELECT 1 FROM u WHERE u.t = t.id) AS e:bool", ""},
		{"postgres", "ARRAY(SELECT u.v FROM u WHERE u.t = t.id) AS s:string", ""},
		{"postgres", "(SELECT count(*) FROM u WHERE u.t = t.id) AS s:int64", ""},
		{"postgres", "(SELECT max(u.v) FROM u WHERE u.t = t.id) AS s:int64", ""},
		{"postgres", "(SELECT max(x.v) FROM app.u AS x WHERE x.t = t.id) AS s:int64", ""},
		{"postgres", "(SELECT max(y.v) FROM u y, w WHERE y.t = t.id) AS s:int64", ""},
		{"postgres", "(WITH w(v) AS (SELECT 1) SELECT max(w.v) FROM w) AS s:int64", ""},
		{"mysql", "IF(a, 1, 2) AS s:int64, any_value(b) AS t:int64, a DIV (2) AS u:int64, 1 MEMBER OF (j) AS v:bool", ""},
		{"sqlite", "ifnull(json_extract(j, '$.a'), '') AS s:string", ""},
		{"postgres", "n SIMILAR TO (p) AS a:bool, CAST(n AS bit varying(3)) AS b:string", ""},
		{"postgres", "(WITH w AS MATERIALIZED (SELECT 1 AS v), x AS NOT MATERIALIZED (SELECT 2) SELECT v FROM w) AS s:int64", ""},
		{"postgres", "(SELECT v FROM (SELECT 1) w(v)) AS s:int64", ""},
		{"postgres", "(SELECT sum(y.v) FROM u AS y JOIN w ON w.a = y.a, z) AS s:int64", ""},
		{"postgres", "(SELECT max(w.v) FROM a, LATERAL (SELECT 1) b, ONLY w) AS s:int64", ""},
		{"postgres", "(SELECT max(x.v) FROM (u x JOIN w ON w.a = x.a)) AS s:int64", ""},
		{"postgres", "(SELECT max(g.v) FROM generate_series(1, 2) WITH ORDINALITY AS g(v, o)) AS s:int64", ""},
		{"postgres", "(SELECT max(generate_series.v) FROM pg_catalog.generate_series(1, 2) WHERE 1 = 1) AS s:int64", ""},
		{"postgres", "(SELECT max(u.v) FROM app.u UNION SELECT 1) AS s:int64", ""},
		{"postgres", "(SELECT count(1) FROM u WHERE u.v > t.n) AS s:int64", ""},
		{"postgres", `(SELECT string_agg(u.name, E'\n') FILTER (WHERE u.at > date '2020-01-01' AND u.a IS DISTINCT FROM u.b) FROM u) AS s:string`, ""},
		{"postgres", "(SELECT sum(u.v * 1.5e+3 + .5 - 2.) FROM u WHERE u.n SIMILAR TO 'a') AS s:float64", ""},
		{"mysql", "(SELECT sum(u.v + 0x1f) FROM u) AS s:int64", ""},
		{"postgres", "(SELECT count(DISTINCT u.v) FILTER (WHERE u.a IS NOT NULL AND u.b NOT LIKE 'x%' AND u.c) FROM u) AS s:int64", ""},
		{"postgres", "(SELECT string_agg(u.name::text, ', ' ORDER BY u.name COLLATE \"C\" DESC NULLS LAST) FROM u) AS s:string", ""},
		{"postgres", "(SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY u.v) FROM u) AS s:float64", ""},
		{"postgres", "(SELECT sum(CASE WHEN u.a BETWEEN 1 AND :hi:int64 THEN CAST(u.v AS double precision) ELSE 0 END) FROM u) AS s:float64", ""},
		{"postgres", "(SELECT coalesce(sum(u.v * u.w), 0) + count(u.*) FROM u) AS s:int64", ""},
		{"postgres", "(SELECT sum(app.u.v) FROM app.u) AS s:int64", ""},
		{"postgres", "(SELECT sum(u.v) FROM app.u HAVING max(u.v) > t.n) AS s:int64", ""},
		{"mysql", "(SELECT group_concat(DISTINCT u.name ORDER BY u.name DESC SEPARATOR ';') FROM u USE INDEX (i)) AS s:string", ""},
		{"mysql", "(SELECT sum(u.v DIV 2 MOD 3) FROM u FORCE INDEX FOR JOIN (i)) AS s:int64", ""},
		{"postgres", "(SELECT sum(u.v) OVER (PARTITION BY (g) ORDER BY (h)) FROM u LIMIT 1) AS s:int64", ""},
		{"postgres", "(SELECT max(u.v) FROM u GROUP BY (g) ORDER BY (1) LIMIT 1) AS s:int64", ""},
	}
	for _, tc := range cases {
		cs, err := compileCalls(t, tc.dialect, "SELECT "+tc.list+tail)
		if err != nil {
			t.Errorf("%s %s: %v", tc.dialect, tc.list, err)
			continue
		}
		if !cs.CanBatch || cs.Decomposable != (tc.want == "") || !strings.Contains(cs.NotDecomposableWhy, tc.want) {
			t.Errorf("%s %s: chunkable %v (%q), want %q", tc.dialect, tc.list, cs.Decomposable, cs.NotDecomposableWhy, tc.want)
		}
	}
}

// TestChunkingWholeStatements: a SELECT whose select list is not the same text on every call and server is not
// chunked (with the block off, the first two return one aggregated row); the statement's tables are found
// however its FROM is written.
func TestChunkingWholeStatements(t *testing.T) {
	t.Parallel()
	const tail = " FROM t WHERE id IN (:ids:[]int64)"
	for _, tc := range []struct{ dialect, sql, want string }{
		{"postgres", "SELECT {?W: (SELECT} count(*) {?W: FROM u)} AS s:int64" + tail, "an optional block stands in its select list"},
		{"postgres", "SELECT abs {?W: + zz} (n) AS s:int64" + tail, "optional block"},
		{"postgres", "SELECT n AS s:int64 {?W: FROM t}" + tail, "optional block"},
		{"postgres", "SELECT (SELECT count(*) FROM u WHERE u.t = t.id {?W: AND u.a}) AS s:int64" + tail, "optional block"},
		{"mysql", "SELECT /*!sum*/(n) AS s:int64" + tail, "executable comment"},
		{"mysql", "SELECT (SELECT sum(t.n) FROM u t) AS s:int64 FROM 1db.t WHERE id IN (:ids:[]int64)", "a name the FROM of the statement uses too"},
		{"mysql", "SELECT (SELECT sum(t.n) FROM u t) AS s:int64 FROM v JOIN w ON w.where = v.a, t WHERE id IN (:ids:[]int64)", "a name the FROM of the statement uses too"},
		{"sqlite", "SELECT (SELECT sum(x.n) FROM u x) AS s:int64 FROM t AS 'x' WHERE id IN (:ids:[]int64)", "a name the FROM of the statement uses too"},
		{"postgres", "SELECT (SELECT sum(t.n) FROM u t) AS s:int64 FROM v {?W: , t} WHERE id IN (:ids:[]int64)", "a name the FROM of the statement uses too"},
		{"mariadb", "SELECT n /*M! + count(*) */ AS s:int64" + tail, "executable comment"},
		{"mysql", "SELECT n AS s:int64" + tail + " {?W: AND /*T! 1 */ a = 1}", "executable comment"},
		{"mysql", "SELECT a AS a:int64, /*!sum*/(n) AS s:int64" + tail, "executable comment"},
		{"mysql", "SELECT /*+ NO_ICP(t) */ n /* sum(n) */ AS s:int64" + tail, ""},
		{"postgres", "SELECT /*! sum(n) */ n AS s:int64" + tail, ""},
		{"postgres", "SELECT n AS s:int64" + tail + " {?W: AND n > 0}", ""},
		{"mysql", "SELECT (SELECT sum(t.n) FROM u t) AS s:int64, 1.from t WHERE id IN (:ids:[]int64)", "a name the FROM of the statement uses too"},
		{"mysql", "SELECT n AS s:int64" + tail + " AND 1=1.limit 1", "it uses LIMIT"},
		{"mariadb", "SELECT n AS s:int64" + tail + " AND 1>.5limit 1", "it uses LIMIT"},
		{"mariadb", "SELECT n AS s:int64" + tail + " AND 1<1e1limit 1", "it uses LIMIT"},
		{"sqlite", `SELECT (SELECT sum([a"b].n) FROM u AS [a"b]) AS s:int64 FROM t AS "a""b" WHERE id IN (:ids:[]int64)`, "a name the FROM of the statement uses too"},
		{"mysql", "SELECT (SELECT sum(`a\"b`.n) FROM u AS `a\"b`) AS s:int64 FROM t AS \"a\"\"b\" WHERE id IN (:ids:[]int64)", "a name the FROM of the statement uses too"},
		{"sqlite", "SELECT (SELECT sum(t.n) FROM u t) AS s:int64 FROM \ufefft WHERE id IN (:ids:[]int64)", "a name the FROM of the statement uses too"},
	} {
		cs, err := compileCalls(t, tc.dialect, tc.sql)
		if err != nil {
			t.Errorf("%s: %v", tc.sql, err)
		} else if cs.Decomposable != (tc.want == "") || !strings.Contains(cs.NotDecomposableWhy, tc.want) {
			t.Errorf("%s: chunkable %v (%q), want %q", tc.sql, cs.Decomposable, cs.NotDecomposableWhy, tc.want)
		}
	}
}

// TestChunkingCallsOutsideSelectList: no engine accepts an aggregate of the statement there, so the calls
// need no declaration.
func TestChunkingCallsOutsideSelectList(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ dialect, sql string }{
		{"postgres", "SELECT id:int64 FROM zz_rows(1) r WHERE zz(name) = 'a' AND id IN (:ids:[]int64)"},
		{"postgres", "UPDATE t SET n = zz(n) WHERE id IN (:ids:[]int64) RETURNING zz(n) AS n:int64"},
		{"postgres", "DELETE FROM t WHERE zz(id) IN (:ids:[]int64) RETURNING id:int64"},
		{"postgres", "INSERT INTO t (a) VALUES :rows:[]R(A:int64) ON CONFLICT (a) DO UPDATE SET a = zz(excluded.a) RETURNING zz(a) AS a:int64"},
		{"sqlite", "UPDATE t SET n = max(n, 0) WHERE id IN (:ids:[]int64) RETURNING n:int64"},
		{"postgres", "WITH w AS (SELECT zz(1) AS z) SELECT id:int64 FROM t, w WHERE id IN (:ids:[]int64)"},
	} {
		cs, err := compileCalls(t, tc.dialect, tc.sql)
		if err != nil {
			t.Errorf("%s: %v", tc.sql, err)
		} else if !cs.Decomposable {
			t.Errorf("%s: not chunkable: %s", tc.sql, cs.NotDecomposableWhy)
		}
	}
}

// TestRecordedCalls: what sqlgen-verify looks up includes the known scalar calls of a sub-query that may be
// the statement's (the database may overload their names with aggregates) and PostgreSQL's x.name, which may
// call name(x), and keeps a quoted schema whole.
func TestRecordedCalls(t *testing.T) {
	t.Parallel()
	cs, err := compileCalls(t, "postgres", `SELECT (SELECT lower(t.name)) AS a:string, (SELECT upper(u.name) FROM u) AS b:string, "app.v1".fn(n) AS c:int64, db.app.fn2(n) AS d:int64 FROM t WHERE id IN (:ids:[]int64)`, `"app.v1".fn`, "db.app.fn2")
	want := []plan.Call{
		{Name: "lower", Written: "lower"},
		{Name: "name", Written: "t.name", Attribute: true}, // not u.name, which is the sub-query's own
		{Schema: "app.v1", Name: "fn", Written: `"app.v1".fn`, Declared: true},
		{Schema: "app", Name: "fn2", Written: "db.app.fn2", Declared: true},
	}
	if err != nil || !slices.Equal(cs.ChunkCalls, want) {
		t.Fatalf("%v %+v", err, cs)
	}
}

// TestCallNamesFoldAsTheEngine: the names sqlgen-verify looks up are the catalog's. PostgreSQL folds only the
// ASCII letters of an unquoted name, CockroachDB every letter.
func TestCallNamesFoldAsTheEngine(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ dialect, schema, fn, column string }{
		{"postgres", "Éapp", "Étotal", "Érow"},
		{"cockroachdb", "éapp", "étotal", "érow"},
	} {
		cs, err := compileCalls(t, tc.dialect, "SELECT ÉAPP.ÉTotal(n) AS a:int64, t.ÉRow AS b:int64 FROM t WHERE id IN (:ids:[]int64)", "Éapp.Étotal")
		if err != nil || !cs.Decomposable {
			t.Fatalf("%s: %v %+v", tc.dialect, err, cs)
		}
		want := []plan.Call{{Schema: tc.schema, Name: tc.fn, Written: "éapp.étotal", Declared: true}, {Name: tc.column, Written: "t.ÉRow", Attribute: true}}
		if !slices.Equal(cs.ChunkCalls, want) {
			t.Errorf("%s:\n got %+v\nwant %+v", tc.dialect, cs.ChunkCalls, want)
		}
	}
	// U+212A (the Kelvin sign) is a letter of its own to PostgreSQL, not a k: this is not make_date
	cs, err := compileCalls(t, "postgres", "SELECT ma\u212ae_date(n, 1, 1) AS d:string FROM t WHERE id IN (:ids:[]int64)")
	if err != nil || cs.Decomposable {
		t.Errorf("a name that only Unicode folding makes built-in: %v %+v", err, cs)
	}
}

func TestScalarFunctionsDeclaration(t *testing.T) {
	t.Parallel()
	const sql = `SELECT app.slug(name) AS a:string, "MyFn"(n) AS b:int64, lower(zz(n)) AS c:string, (SELECT zz2(t.n)) AS d:int64 FROM t WHERE id IN (:ids:[]int64)`
	cs, err := compileCalls(t, "postgres", sql, "App.Slug", `"MyFn"`, "zz", "zz2")
	if err != nil || !cs.Decomposable || !cs.CanStream {
		t.Fatalf("declared: %v %+v", err, cs)
	}
	want := []plan.Call{
		{Schema: "app", Name: "slug", Written: "app.slug", Declared: true},
		{Name: "MyFn", Written: `"MyFn"`, Declared: true},
		{Name: "lower", Written: "lower"},
		{Name: "zz", Written: "zz", Declared: true},
		{Name: "zz2", Written: "zz2", Declared: true},
		{Name: "n", Written: "t.n", Attribute: true},
	}
	if !slices.Equal(cs.ChunkCalls, want) {
		t.Errorf("calls for sqlgen-verify:\n got %+v\nwant %+v", cs.ChunkCalls, want)
	}

	const tail = " FROM t WHERE id IN (:ids:[]int64)"
	if cs, err := compileCalls(t, "postgres", `SELECT "lower"(n) AS s:string`+tail, `"lower"`); err != nil || !cs.Decomposable {
		t.Errorf("a quoted name of a built-in can be declared: %v %+v", err, cs)
	}
	for _, tc := range []struct {
		sql     string
		entries []string
		want    string
	}{
		{"SELECT sum(n) AS s:int64" + tail, []string{"sum"}, "sum is a built-in aggregate"},
		{"SELECT sum(n) AS s:int64" + tail, []string{"pg_catalog.sum"}, "built-in aggregate"},
		{"SELECT sum(n) AS s:int64" + tail, []string{`"sum"`}, "built-in aggregate"},
		{"SELECT lower(n) AS s:string" + tail, []string{"lower"}, "already knows lower to be scalar"},
		{"SELECT zz(n) AS s:int64" + tail, []string{"zz", "ZZ"}, "zz is listed twice"},
		{"SELECT zz(n) AS s:int64" + tail, []string{"zz()"}, "is not a function name"},
		{"SELECT zz(n) AS s:int64" + tail, []string{"a b"}, "is not a function name"},
		{"SELECT zz(n) AS s:int64" + tail, []string{""}, "is not a function name"},
		{"SELECT zz(n) AS s:int64" + tail, []string{"zz", "other"}, "other is not needed"},
		{"SELECT id:int64 FROM t WHERE zz(n) = 1 AND id IN (:ids:[]int64)", []string{"zz"}, "zz is not needed"},
		{"SELECT zz(n) AS s:int64" + tail + " ORDER BY 1", []string{"zz"}, "does not make the statement chunkable: it uses ORDER BY"},
		{"SELECT zz(n) AS s:int64, yy(n) AS t:int64" + tail, []string{"zz"}, "calls yy()"},
		{"SELECT zz(DISTINCT n) AS s:int64" + tail, []string{"zz"}, "passes DISTINCT to zz()"},
		{"SELECT zz(n ORDER BY n) AS s:int64" + tail, []string{"zz"}, "passes ORDER BY to zz()"},
		{"SELECT zz(*) AS s:int64" + tail, []string{"zz"}, "passes * to zz()"},
		{"SELECT zz(n) FILTER (WHERE n > 0) AS s:int64" + tail, []string{"zz"}, "FILTER"},
		{"SELECT zz(n) AS s:int64 FROM t WHERE id = :id:int64", []string{"zz"}, "scalar_functions has no effect"},
	} {
		if _, err := compileCalls(t, "postgres", tc.sql, tc.entries...); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s %q: %v, want %q", tc.sql, tc.entries, err, tc.want)
		}
	}
}

// TestCondsRefuseEveryBuiltinAggregate: conditions use the same sets as chunking.
func TestCondsRefuseEveryBuiltinAggregate(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ family, sql, want string }{
		{"postgres", "regr_slope(a, b) > 0", "regr_slope"},
		{"postgres", "any_value(a) = 1", "any_value"},
		{"mysql", "st_collect(g) IS NULL", "st_collect"},
		{"mysql", "any_value(a) = 1", ""},
		{"sqlite", "jsonb_group_array(a) IS NULL", "jsonb_group_array"},
		{"sqlite", "total(a) > 0", "total"},
		{"postgres", "total(a) > 0", ""},
	} {
		got, ok := aggregateCall(tc.sql, tc.family)
		if got != tc.want || ok != (tc.want != "") {
			t.Errorf("%s %s: %q %v, want %q", tc.family, tc.sql, got, ok, tc.want)
		}
	}
}
