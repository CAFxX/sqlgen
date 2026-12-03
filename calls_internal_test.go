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
		{"postgres", "(SELECT max(t.n) FROM u) AS s:int64", "does not select from t"},
		{"mysql", "(SELECT max(t.n) FROM u WHERE u.t = 1) AS s:int64", "does not select from t"},
		{"postgres", "(SELECT zz_total(t.n) FROM u) AS s:int64", "calls zz_total() in a sub-query"},
		{"postgres", "(SELECT count(*) FILTER (WHERE t.n > 0)) AS s:int64", "has no FROM"},
		{"postgres", "(SELECT count(*) FILTER (WHERE t.n > 0) FROM u) AS s:int64", "does not select from t"},
		{"postgres", "(SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY t.n)) AS s:float64", "has no FROM"},
		{"postgres", "(SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY t.n) FROM u) AS s:float64", "does not select from t"},
		{"postgres", "(SELECT sum(t.n) FROM u WHERE t = 1) AS s:int64", "does not select from t"},
		{"postgres", "(SELECT sum(t.n) FROM u JOIN w ON w.a = t) AS s:int64", "does not select from t"},
		{"postgres", "(SELECT sum(t.n) FROM t t2) AS s:int64", "does not select from t"},
		{"postgres", "(SELECT sum(t.n) FROM u AS v WHERE v.a = 1) AS s:int64", "does not select from t"},
		{"postgres", "(SELECT sum(t.n) UNION SELECT 1 FROM t) AS s:int64", "has no FROM"},
		{"postgres", "(SELECT 1 FROM t UNION SELECT sum(t.n)) AS s:int64", "has no FROM"},
		{"postgres", "(SELECT sum(t.n + (SELECT max(u.v) FROM u)) FROM u) AS s:int64", "does not select from t"},

		// legitimate select lists stay chunkable
		{"postgres", "id:int64", ""},
		{"postgres", "lower(coalesce(name, '')) AS s:string", ""},
		{"postgres", "pg_catalog.lower(name) AS s:string", ""},
		{"postgres", `"lower"(name) AS s:string`, ""},
		{"postgres", "CAST(n AS numeric(10, 2)) AS a:string, n::varchar(3) AS b:string, n::character varying(3) AS c:string, n::pg_catalog.varchar(3) AS d:string", ""},
		{"postgres", "CASE WHEN n IN (1, 2) THEN (a) ELSE (b) END AS s:int64", ""},
		{"postgres", "a AND (b OR NOT (c)) AS s:bool, n = ANY (arr) AS t:bool, at AT TIME ZONE ('UTC') AS u:string", ""},
		{"postgres", "EXISTS (SELECT 1 FROM u WHERE u.t = t.id) AS e:bool", ""},
		{"postgres", "ARRAY(SELECT u.v FROM u WHERE u.t = t.id) AS s:string", ""},
		{"postgres", "(SELECT count(*) FROM u WHERE u.t = t.id) AS s:int64", ""},
		{"postgres", "(SELECT count(*)) AS s:int64", ""},
		{"postgres", "(SELECT sum(1)) AS s:int64", ""},
		{"postgres", "(SELECT max(u.v) FROM u WHERE u.t = t.id) AS s:int64", ""},
		{"postgres", "(SELECT max(x.v) FROM app.u AS x WHERE x.t = t.id) AS s:int64", ""},
		{"postgres", "(SELECT max(y.v) FROM u y, w WHERE y.t = t.id) AS s:int64", ""},
		{"postgres", "(SELECT sum(u.v * t.rate) FROM app.u WHERE u.t = t.id) AS s:int64", ""},
		{"postgres", "(SELECT sum(amount) FROM u WHERE u.t = t.id) AS s:int64", ""},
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
		{"postgres", "(SELECT count(*) FILTER (WHERE u.v > t.n) FROM u) AS s:int64", ""},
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

// TestChunkingCallsOutsideSelectList: no engine accepts an aggregate of the statement there, so the calls
// need no declaration.
func TestChunkingCallsOutsideSelectList(t *testing.T) {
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
// the statement's (the database may overload their names with aggregates), and keeps a quoted schema whole.
func TestRecordedCalls(t *testing.T) {
	cs, err := compileCalls(t, "postgres", `SELECT (SELECT lower(t.name)) AS a:string, (SELECT upper(u.name) FROM u) AS b:string, "app.v1".fn(n) AS c:int64, db.app.fn2(n) AS d:int64 FROM t WHERE id IN (:ids:[]int64)`, `"app.v1".fn`, "db.app.fn2")
	want := []plan.Call{
		{Name: "lower", Written: "lower"},
		{Schema: "app.v1", Name: "fn", Written: `"app.v1".fn`, Declared: true},
		{Schema: "app", Name: "fn2", Written: "db.app.fn2", Declared: true},
	}
	if err != nil || !slices.Equal(cs.ChunkCalls, want) {
		t.Fatalf("%v %+v", err, cs)
	}
}

func TestScalarFunctionsDeclaration(t *testing.T) {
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
	}
	if !slices.Equal(cs.ChunkCalls, want) {
		t.Errorf("calls for sqlgen-verify:\n got %+v\nwant %+v", cs.ChunkCalls, want)
	}

	const tail = " FROM t WHERE id IN (:ids:[]int64)"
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
