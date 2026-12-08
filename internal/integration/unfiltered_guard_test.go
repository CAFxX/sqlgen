package integration

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	_ "github.com/CAFxX/sqlgen/internal/gen" // sets plan.FromYAML
	"github.com/CAFxX/sqlgen/internal/plan"
	"github.com/CAFxX/sqlgen/internal/sqlfunc"
)

// The unfiltered-write guard (internal/gen/unfiltered.go) on the engines whose syntax it reads beyond SQLite's:
// PostgreSQL's data-modifying WITH queries, USING, whole-row and function-notation references, U&"..." names,
// truncation to 63 bytes, MERGE, set-returning functions and the names of SEARCH and CYCLE clauses; MySQL's
// multi-table writes and keyword aliases; upserts and REPLACE. Each statement either generates, and then changes
// no row when sent with every optional block off and every parameter NULL (the guard's invariant), or is a hole:
// refused, and, generated anyway with allow_unfiltered, it changes rows on the engine, which shows that the
// refusal is needed.
func TestUnfilteredWriteGuardEngines(t *testing.T) {
	t.Parallel()
	const opt = " {?A: AND k = :x:int64}"
	with := "WITH c AS (SELECT id, k FROM u WHERE TRUE" + opt + ")\n"
	long := strings.Repeat("a", 63) // PostgreSQL keeps 63 bytes of a name
	const upsert = " ON CONFLICT (id) DO UPDATE SET n = 7 {?A: , k = :x:int64}"
	const searched = "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 2) " +
		"SEARCH DEPTH FIRST BY n "
	type guardCase struct {
		sql    string
		accept bool // else a hole
	}
	cases := map[string][]guardCase{
		"postgres18": {
			{"DELETE FROM t AS a USING u WHERE a.org = :org:int64 AND a.c_id = u.id" + opt, true},
			{`UPDATE t AS a SET n = 7 FROM u WHERE "a".org = :org:int64` + opt, true},
			{"WITH d AS (DELETE FROM t WHERE org = ANY(:orgs:string::bigint[]) RETURNING id)\n" +
				"UPDATE u SET n = 7 WHERE id IN (SELECT id FROM d) AND org = :org:int64" + opt, true},
			{"UPDATE t * SET n = 7 WHERE org BETWEEN SYMMETRIC :a:int64 AND :b:int64" + opt, true},
			{"DELETE FROM t AS " + long + "x WHERE " + long + "x.org = :org:int64" + opt, true},
			{"DELETE FROM t AS match WHERE match.org = :org:int64" + opt, true},
			{"UPDATE t SET n = 7 FROM (:q:sqlgen.Query) AS s WHERE t.org = :org:int64 AND t.id = s.org", true},

			{with + "UPDATE t SET n = 7 FROM c of, w WHERE w.k = 1 AND t.c_id = of.id", false},
			{with + "UPDATE t SET n = 7 FROM c AS of WHERE t.id = id(of)", false},
			{with + "UPDATE t SET n = 7 FROM c AS of WHERE t.id = (row_to_json(of)->>'id')::int", false},
			{`DELETE FROM t AS a USING u WHERE U&"a".org = u.org` + opt, false},
			{"WITH " + long + "x AS (SELECT id, k FROM u WHERE TRUE" + opt + ")\n" +
				"DELETE FROM t USING " + long + "y WHERE t.id = " + long + "y.id AND " + long + "y.k >= 1", false},
			{`UPDATE t AS a SET n = 7 FROM u AS "A" WHERE "A".org = 1` + opt, false},
			{"DELETE FROM t WHERE org = coalesce(:org:int64, org)" + opt, false},
			// Writes that change rows already there other than UPDATE and DELETE.
			{"INSERT INTO t (id, org, n) SELECT id, org, 7 FROM u AS s WHERE s.org = :org:int64" + opt +
				" ON CONFLICT (id) DO UPDATE SET n = excluded.n", true},
			{"INSERT INTO t (id, n) SELECT :id:int64, 7 FROM u WHERE TRUE" + opt +
				" ON CONFLICT (id) DO UPDATE SET n = 7", true},
			{"INSERT INTO t (id, org, n) SELECT id, org, 7 FROM u WHERE TRUE" + opt +
				" ON CONFLICT (id) DO UPDATE SET n = excluded.n", false},
			{"WITH m AS (MERGE INTO t USING u ON t.id = u.id {?A: AND u.k = :x:int64} " +
				"WHEN MATCHED THEN UPDATE SET n = 7 RETURNING t.id)\nSELECT count(*) FROM m", false},
			{"EXPLAIN ANALYZE MERGE INTO t USING u ON t.id = u.id {?A: AND u.k = :x:int64} " +
				"WHEN MATCHED THEN UPDATE SET n = 7", false},
			{"INSERT INTO t (id, n) SELECT generate_series(1, 3), 7 FROM (SELECT 1) s" + upsert, false},
			{"INSERT INTO t (id, n) SELECT generate_series(1, 3), 7 FROM u WHERE id = 1" + upsert, false},
			{"INSERT INTO t (id, n) SELECT unnest(ARRAY(SELECT id FROM t)), 7" + upsert, false},
			{"INSERT INTO t (id, n) VALUES (generate_series(1, 3), 7)" + upsert, false},
			{searched + "SET key UPDATE t SET n = 7 WHERE TRUE" + opt, false},
			{searched + "SET key DELETE FROM t WHERE TRUE" + opt, false},
			{searched + `SET s CYCLE n SET c USING "do" UPDATE t SET n = 7 WHERE TRUE` + opt, false},
			{searched + `SET s CYCLE n SET c USING "for" DELETE FROM t WHERE TRUE` + opt, false},
		},
		"mysql84": {
			{"UPDATE t JOIN u ON u.id = t.c_id SET t.n = 7, u.n = 7 WHERE t.org = :org:int64 AND u.org = :org" +
				opt, true},
			{"DELETE t, u FROM t JOIN u ON TRUE WHERE t.id = :id:int64 AND u.id = :id" + opt, true},
			{"DELETE FROM t USING t JOIN u ON u.id = t.c_id WHERE t.org = :org:int64" + opt, true},
			{"UPDATE t AS user JOIN w ON TRUE SET user.n = 7 WHERE user.org = :org:int64" + opt, true},
			{"DELETE FROM t WHERE org <=> :org:int64" + opt, true},
			{"UPDATE LOW_PRIORITY IGNORE t SET n = 7 WHERE `org` IN (:orgs:[]int64)" + opt, true},
			{"DELETE FROM t WHERE org = :org:int64" + opt + " ORDER BY id LIMIT 10", true},

			{with + "UPDATE t JOIN c AS user ON t.id = user.id SET t.n = 7 WHERE user.k >= 1", false},
			{with + "UPDATE t JOIN c offset ON t.id = offset.id SET t.n = 7 WHERE offset.k >= 1", false},
			{"UPDATE t JOIN (SELECT id, k FROM u WHERE TRUE" + opt +
				") only ON t.id = only.id SET t.n = 7 WHERE only.k >= 1", false},
			{"UPDATE t user, w t SET user.n = 7 WHERE t.k = 1" + opt, false},
			{"UPDATE t AS a JOIN u AS A ON TRUE SET a.n = 7 WHERE A.org = 1" + opt, false},
			// Writes that change rows already there other than UPDATE and DELETE.
			{"INSERT INTO t (id, org, n) SELECT id, org, 7 FROM u WHERE u.org = :org:int64" + opt +
				" ON DUPLICATE KEY UPDATE n = 7",
				true},
			{"REPLACE INTO t (id, org, n) SELECT id, org, 7 FROM u WHERE id IN (:ids:[]int64)" + opt, true},
			{"INSERT INTO t (id, org, n) SELECT id, org, 7 FROM u WHERE TRUE" + opt + " ON DUPLICATE KEY UPDATE n = 7",
				false},
			{"REPLACE INTO t (id, org, n) SELECT id, org, 7 FROM u WHERE TRUE" + opt, false},
		},
	}
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		list, ok := cases[e.name]
		if !ok {
			t.Skip("the guard's engine shapes are checked on postgres18 and mysql84")
		}
		dialect := "mysql"
		if e.isPG() {
			dialect = "postgres"
		}
		ctx := context.Background()
		if e.isPG() {
			checkSetReturning(t, db)
		}
		for _, table := range []string{"t", "u", "w", "src"} {
			create := "CREATE TABLE " + table + " (id int, org int, k int, n int, c_id int, name varchar(20))"
			if _, err := db.ExecContext(ctx, create); err != nil {
				t.Fatal(err)
			}
			seed := "INSERT INTO " + table + " VALUES (1, 1, 1, 0, 1, 'r1'), (2, 2, 2, 0, 2, 'r2'), " +
				"(3, 3, 3, 0, 3, 'r3')"
			if _, err := db.ExecContext(ctx, seed); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := db.ExecContext(ctx, "CREATE UNIQUE INDEX t_id ON t (id)"); err != nil { // the upserts' key
			t.Fatal(err)
		}
		for _, tc := range list {
			render, err := guardRender(dialect, tc.sql, false)
			if accepted := err == nil; accepted != tc.accept {
				t.Errorf("generates: %v, want %v (%v):\n%s", accepted, tc.accept, err, tc.sql)
				continue
			}
			if !tc.accept {
				if render, err = guardRender(dialect, tc.sql, true); err != nil {
					t.Errorf("with allow_unfiltered: %v\n%s", err, tc.sql)
					continue
				}
			}
			if changed := unchangedRows(t, db, render) < 6; changed == tc.accept {
				t.Errorf("changes rows: %v, want %v:\n%s\nsent as:\n%s", changed, !tc.accept, tc.sql, render.SQL)
			}
		}
	})
}

// checkSetReturning fails for a built-in that the engine says returns a set, that sqlfunc counts as scalar and
// that it does not know to return one: the guard would let it multiply the rows of an upsert.
func checkSetReturning(t *testing.T, db *sql.DB) {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		"SELECT DISTINCT proname FROM pg_proc WHERE proretset AND pronamespace = 'pg_catalog'::regnamespace")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	known := 0
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		switch {
		case !sqlfunc.IsScalar("postgres", name):
		case sqlfunc.ReturnsSet(name):
			known++
		default:
			t.Errorf("sqlfunc counts %s as scalar, and it returns a set: add it to pgSetReturning", name)
		}
	}
	if err := rows.Err(); err != nil || known == 0 {
		t.Fatalf("%d set-returning functions found: %v", known, err)
	}
}

// unchangedRows runs render in a transaction that it rolls back, with NULL for every parameter, and returns how
// many of the six seeded rows of t and u still hold n = 0 before the rollback.
func unchangedRows(t *testing.T, db *sql.DB, render plan.Render) int {
	t.Helper()
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
	}()
	if _, err := tx.ExecContext(ctx, render.SQL, make([]any, len(render.Args))...); err != nil {
		t.Fatalf("%v\n%s", err, render.SQL)
	}
	var n int
	const count = "SELECT (SELECT count(*) FROM t WHERE n = 0) + (SELECT count(*) FROM u WHERE n = 0)"
	if err := tx.QueryRowContext(ctx, count).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// guardRender generates stmt (kind exec, with a subquery statement whose query fills its sqlgen.Query slots) and
// returns its SQL with every optional block off.
func guardRender(dialect, stmt string, allow bool) (plan.Render, error) {
	cfg := "package: p\nout: p_gen.go\ndialect: " + dialect + "\nstatements:\n  - name: Q\n    kind: exec\n"
	if allow {
		cfg += "    allow_unfiltered: true\n"
	}
	cfg += "    sql: |\n      " + strings.ReplaceAll(stmt, "\n", "\n      ") + "\n" +
		"  - name: S\n    kind: subquery\n    sql: SELECT org FROM src\n"
	p, err := plan.FromYAML("sqlgen.yaml", []byte(cfg))
	if err != nil {
		return plan.Render{}, err
	}
	if v := p.Statements[0].Variants[0]; v.Label == "base" {
		return v.Renders[0], nil
	}
	return plan.Render{}, errors.New("statement Q has no base variant first")
}
