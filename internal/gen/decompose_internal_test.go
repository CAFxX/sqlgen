package gen

import (
	"testing"

	"github.com/CAFxX/sqlgen/genrt"
)

// TestDecomposabilityClassification pins the lexical rule that decides whether a statement with one
// collection may be chunked (DOCS section 3.2): only when its result is the concatenation of the per-chunk
// results. When unsure the answer is "no".
func TestDecomposabilityClassification(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		kind QueryKind
		sql  string
		want bool
	}{
		// Decomposable.
		{KindMany, `SELECT id:int64 FROM t WHERE id IN (:ids:[]int64)`, true},
		{KindMany, `SELECT id:int64, name:string FROM t WHERE org = :org:int64 AND id IN (:ids:[]int64 ASC) AND x > 1`, true},
		{KindMany, `SELECT id:int64 FROM t WHERE (org = :org:int64 AND id IN (:ids:[]int64))`, true},
		{KindMany, `SELECT id:int64 FROM t WHERE (a = 1 OR b = 2) AND t.id IN (:ids:[]int64)`, true},                                // OR in a sibling group
		{KindMany, `SELECT id:int64 FROM t WHERE x BETWEEN 1 AND 5 AND id IN (:ids:[]int64)`, true},                                 // BETWEEN's AND
		{KindMany, `SELECT id:int64, (SELECT count(*) FROM u WHERE u.t = t.id) AS n:int64 FROM t WHERE id IN (:ids:[]int64)`, true}, // per-row scalar sub-query
		{KindMany, `SELECT id:int64 FROM t WHERE EXISTS (SELECT 1 FROM u ORDER BY 1 LIMIT 1) AND id IN (:ids:[]int64)`, true},       // ORDER BY inside a sibling sub-query
		{KindMany, `WITH c AS (SELECT max(id) AS m FROM u) SELECT id:int64 FROM t, c WHERE id IN (:ids:[]int64)`, true},             // aggregate in a CTE that does not see the collection
		{KindMany, `SELECT t.id:int64 FROM t LEFT JOIN u ON u.t = t.id WHERE (t.a, t.b) IN (:rows:[]P(A:int64, B:int64))`, true},
		{KindMany, `SELECT id:int64 FROM t WHERE lower(name) IN (:names:[]string) FOR UPDATE`, true},
		{KindMany, `SELECT id:int64 FROM t WHERE name::text IN (:names:[]string)`, true},
		{KindMany, `SELECT id:int64 FROM t WHERE id IN (:ids:[]int64) -- ORDER BY id`, true}, // comment
		{KindMany, `SELECT id:int64 FROM t WHERE note = 'GROUP BY' AND id IN (:ids:[]int64)`, true},
		{KindMany, `SELECT id:int64 FROM t WHERE a IS DISTINCT FROM b AND id IN (:ids:[]int64)`, true},
		{KindMany, `SELECT id:int64 FROM t WHERE a IS NOT DISTINCT FROM :b:int64 AND id IN (:ids:[]int64)`, true},
		{KindExec, `DELETE FROM t WHERE id IN (:ids:[]int64)`, true},
		{KindMany, `DELETE FROM t WHERE id IN (:ids:[]int64) RETURNING id:int64`, true},
		{KindExec, `UPDATE t SET n = n + 1 WHERE id IN (:ids:[]int64)`, true},
		{KindExec, `INSERT INTO t (a, b) VALUES :rows:[]R(A:int64, B:int64)`, true},
		{KindMany, `INSERT INTO t (a, b) VALUES :rows:[]R(A:int64, B:int64) ON CONFLICT (a) DO UPDATE SET b = excluded.b RETURNING a:int64`, true},
		// A VALUES list joined into a top-level UPDATE / DELETE is row-wise.
		{KindExec, `WITH v(id, d) AS (VALUES :rows:[]D(ID:int64, D:int64)) UPDATE t SET n = n + v.d FROM v WHERE t.id = v.id`, true},
		{KindExec, `UPDATE t SET n = v.d FROM (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d) WHERE t.id = v.id`, true},
		{KindMany, `UPDATE t SET n = v.d FROM (VALUES :rows:[]D(ID:int64, D:int64)) v(id, d) WHERE v.id = t.id AND t.org = :org:int64 RETURNING t.id:int64`, true},
		{KindExec, `DELETE FROM t USING (VALUES :rows:[]K(ID:int64)) AS v(id) WHERE t.id = v.id`, true},
		{KindMany, `WITH v(id) AS (VALUES :rows:[]K(ID:int64)) DELETE FROM t USING v WHERE t.id = v.id RETURNING t.id:int64`, true},
		{KindExec, `UPDATE t SET k.f = 0 WHERE k IN (:ks:[]int64)`, false}, // the field f of the composite k
		// A write reads only the rows it writes (and its own chunk of the collection).
		{KindExec, `INSERT INTO t (a, b) VALUES :rows:[]R(A:int64, B:int64)
			ON CONFLICT (a) DO UPDATE SET b = t.b + excluded.b WHERE t.b < 5`, true},
		{KindExec, `UPDATE t SET n = extract(year FROM ts), m = substring(s FROM 2)
			WHERE x IS DISTINCT FROM y AND id IN (:ids:[]int64)`, true},
		{KindExec, `UPDATE ONLY t AS a SET n = a.n + 1 WHERE a.id IN (:ids:[]int64)`, true},
		{KindExec, `DELETE FROM ONLY t WHERE id IN (:ids:[]int64)`, true},
		{KindExec, `INSERT INTO t (a, b) VALUES :rows:[]R(A:int64, B:int64) AS new
			ON DUPLICATE KEY UPDATE b = t.b + new.b`, true},

		// Not decomposable: the result depends on rows outside one chunk.
		{KindMany, `SELECT status:string, COUNT(*) AS n:int64 FROM t WHERE id IN (:ids:[]int64) GROUP BY status`, false},
		{KindMany, `SELECT COUNT(*) AS n:int64, max(id) AS m:int64 FROM t WHERE id IN (:ids:[]int64)`, false},
		{KindMany, `SELECT id:int64 FROM t WHERE id IN (:ids:[]int64) ORDER BY id`, false},
		{KindMany, `SELECT id:int64 FROM t WHERE id IN (:ids:[]int64) LIMIT 3`, false},
		{KindMany, `SELECT id:int64 FROM t WHERE id IN (:ids:[]int64) OFFSET 3`, false},
		{KindMany, `SELECT id:int64 FROM t WHERE id IN (:ids:[]int64) FETCH FIRST 3 ROWS ONLY`, false},
		{KindMany, `SELECT DISTINCT a:int64 FROM t WHERE id IN (:ids:[]int64)`, false},
		{KindMany, `SELECT DISTINCT ON (a) a:int64 FROM t WHERE id IN (:ids:[]int64)`, false},
		{KindMany, `SELECT a:int64 FROM t WHERE id IN (:ids:[]int64) GROUP BY a HAVING a > 1`, false},
		{KindMany, `SELECT id:int64, row_number() OVER (ORDER BY id) AS rn:int64 FROM t WHERE id IN (:ids:[]int64)`, false},
		{KindMany, `SELECT id:int64 FROM t WHERE id IN (:ids:[]int64) UNION SELECT id FROM u`, false},
		{KindMany, `SELECT id:int64 FROM t WHERE id IN (:ids:[]int64) {?Sorted: ORDER BY id }`, false}, // optional blocks count
		{KindMany, `SELECT id:int64 FROM t WHERE id NOT IN (:ids:[]int64)`, false},
		{KindMany, `SELECT id:int64 FROM t WHERE NOT id IN (:ids:[]int64)`, false},
		{KindMany, `SELECT id:int64 FROM t WHERE a = 1 OR id IN (:ids:[]int64)`, false},
		{KindMany, `SELECT id:int64 FROM t WHERE (a = 1 OR id IN (:ids:[]int64))`, false},
		{KindMany, `SELECT id:int64 FROM t WHERE NOT (a = 1 AND id IN (:ids:[]int64))`, false},
		{KindMany, `SELECT id:int64 FROM t WHERE flag = id IN (:ids:[]int64)`, false},
		{KindMany, `SELECT id:int64 FROM t WHERE id IN (:ids:[]int64) IS NOT TRUE`, false},
		{KindMany, `SELECT t.id:int64 FROM t LEFT JOIN u ON u.t = t.id AND u.id IN (:ids:[]int64)`, false}, // ON clause of an outer join
		{KindMany, `SELECT id:int64, CASE WHEN id IN (:ids:[]int64) THEN 1 ELSE 0 END AS hit:int64 FROM t`, false},
		{KindMany, `SELECT id:int64 FROM t WHERE id IN (SELECT tid FROM u WHERE u.id IN (:ids:[]int64))`, false}, // sub-query
		{KindMany, `SELECT n:int64 FROM (SELECT count(*) AS n FROM t WHERE id IN (:ids:[]int64)) s`, false},      // derived table
		{KindMany, `WITH s AS (SELECT id FROM t WHERE id IN (:ids:[]int64)) SELECT count(*) AS n:int64 FROM s`, false},
		{KindExec, `INSERT INTO t (a) SELECT d FROM (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d)`, false},
		{KindMany, `SELECT t.id:int64 FROM t JOIN (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d) ON t.id = v.id`, false}, // only UPDATE / DELETE
		// VALUES joined into UPDATE / DELETE: only with an equality join conjunct, inner joins, no OR
		{KindExec, `UPDATE t SET n = v.d FROM (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d)`, false},                                            // no join predicate
		{KindExec, `UPDATE t SET n = v.d FROM (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d) WHERE t.x = 1`, false},                              // v only in SET
		{KindExec, `UPDATE t SET n = v.d FROM (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d) WHERE v.id = :x:int64`, false},                      // a filter, not a join
		{KindExec, `UPDATE t SET n = v.d FROM (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d) WHERE v.id = v.d`, false},                           // v with itself
		{KindExec, `UPDATE t SET n = v.d FROM (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d) WHERE t.id = v.id OR t.x = 1`, false},               // OR around the join
		{KindExec, `UPDATE t SET n = v.d FROM (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d) WHERE (t.id = v.id OR t.x = 1)`, false},             // OR in its group
		{KindExec, `UPDATE t SET n = v.d FROM (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d) WHERE NOT t.id = v.id`, false},                      // negated
		{KindExec, `UPDATE t SET n = v.d FROM (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d) WHERE t.id = v.id = TRUE`, false},                   // part of a larger expression
		{KindExec, `UPDATE t SET n = 1 FROM u LEFT JOIN (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d) ON u.id = v.id WHERE t.id = u.id`, false}, // outer join
		{KindExec, `UPDATE t JOIN (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d) ON t.id = v.id SET t.n = v.d ORDER BY t.id LIMIT 5`, false},
		{KindExec, `UPDATE t SET n = v.d FROM (VALUES :rows:[]D(ID:int64, D:int64)) WHERE t.id = 1`, false},                                          // no alias
		{KindExec, `WITH v(id, d) AS (VALUES :rows:[]D(ID:int64, D:int64)) UPDATE t SET n = (SELECT sum(d) FROM v) FROM v WHERE t.id = v.id`, false}, // aggregate over v
		{KindExec, `WITH v(id, d) AS (VALUES :rows:[]D(ID:int64, D:int64)) UPDATE t SET n = 1 FROM v WHERE t.id = v.id AND EXISTS (SELECT 1 FROM v WHERE v.d > 5)`, false},
		{KindExec, `WITH v(id, d) AS (VALUES :rows:[]D(ID:int64, D:int64)), w AS (SELECT 1) UPDATE t SET n = v.d FROM v WHERE t.id = v.id`, false}, // not the only CTE
		{KindExec, `WITH RECURSIVE v(id, d) AS (VALUES :rows:[]D(ID:int64, D:int64)) UPDATE t SET n = v.d FROM v WHERE t.id = v.id`, false},
		{KindExec, `WITH v(id, d) AS (VALUES :rows:[]D(ID:int64, D:int64)) UPDATE t SET n = v.d WHERE t.id IN (SELECT id FROM v)`, false},
		{KindExec, `WITH updates(id, bonus) AS (VALUES :rows:[]D(ID:int64, D:int64)) UPDATE t SET p = t.p + (SELECT u.bonus FROM updates u WHERE u.id = t.id) WHERE t.id IN (SELECT u.id FROM updates u)`, false},
		{KindExec, `WITH v(id, d) AS (VALUES :rows:[]D(ID:int64, D:int64)) UPDATE t SET n = v.d FROM v WHERE t.id = v.id GROUP BY t.id`, false},
		{KindExec, `DELETE FROM t WHERE id NOT IN (:keep:[]int64)`, false},
		{KindExec, `UPDATE t SET n = 0 WHERE a = 1 OR id IN (:ids:[]int64)`, false},
		{KindExec, `DELETE FROM t WHERE id IN (:ids:[]int64) ORDER BY id LIMIT 10`, false}, // MySQL
		{KindExec, `UPDATE t SET n = CASE WHEN id IN (:ids:[]int64) THEN 1 ELSE 0 END`, false},
		{KindExec, `INSERT INTO t (a) SELECT a FROM u WHERE id IN (:ids:[]int64)`, false}, // only INSERT ... VALUES
		// A write that reads any table besides the rows it writes: a later chunk would see the earlier chunks'
		// writes (the table read may be the one written, under another name or through a view).
		{KindExec, `UPDATE t SET n = (SELECT max(n) FROM t) + 1 WHERE id IN (:ids:[]int64)`, false},
		{KindExec, `INSERT INTO t (id, n) VALUES :rows:[]R2(ID:int64, (SELECT count(*) FROM t))`, false},
		{KindExec, `DELETE FROM t WHERE id IN (:ids:[]int64) AND n < (SELECT avg(n) FROM t)`, false},
		{KindExec, `UPDATE t SET n = 1 WHERE id IN (:ids:[]int64)
			AND EXISTS (SELECT 1 FROM u WHERE u.id = t.id)`, false},
		{KindExec, `INSERT INTO t (a, b) VALUES :rows:[]R(A:int64, B:int64)
			ON CONFLICT (a) DO UPDATE SET b = (SELECT max(b) FROM t)`, false},
		{KindMany, `DELETE FROM t WHERE id IN (:ids:[]int64) RETURNING (SELECT count(*) FROM t) AS n:int64`, false},
		{KindExec, `UPDATE t SET n = t2.n FROM t AS t2 WHERE t.id IN (:ids:[]int64) AND t2.id = t.id + 1`, false},
		{KindExec, `DELETE FROM t USING t AS t2 WHERE t.id IN (:ids:[]int64) AND t2.p = t.id`, false},
		{KindExec, `UPDATE t JOIN u ON u.id = t.uid SET t.n = u.n WHERE t.id IN (:ids:[]int64)`, false},
		{KindExec, `UPDATE t, u SET t.n = u.n WHERE t.id IN (:ids:[]int64) AND u.id = t.uid`, false},
		{KindExec, `DELETE t FROM t JOIN u ON u.id = t.uid WHERE t.id IN (:ids:[]int64)`, false},
		{KindExec, `DELETE FROM t, u USING t JOIN u ON u.id = t.uid WHERE t.id IN (:ids:[]int64)`, false},
		{KindExec, `WITH c AS (SELECT max(id) AS m FROM u)
			UPDATE t SET n = c.m FROM c WHERE t.id IN (:ids:[]int64)`, false},
		{KindExec, `UPDATE t SET n = v.d FROM u, (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d)
			WHERE u.id = t.uid AND t.id = v.id`, false},
		{KindExec, `UPDATE t SET n = v.d FROM (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d), u
			WHERE u.id = t.uid AND t.id = v.id`, false},
		{KindExec, `UPDATE t SET n = (SELECT max(u.x) FROM u WHERE u.k = v.d)
			FROM (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d) WHERE t.id = v.id`, false},
		{KindExec, `UPDATE t JOIN (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d) ON t.id = v.id
			JOIN u ON u.id = v.d SET t.n = u.n`, false},
		{KindExec, `UPDATE t SET n = n + 1 WHERE id IN (:ids:[]int64) AND k IN (TABLE u)`, false},
		// An UPDATE that changes what its collection matches on: a later chunk matches the rows an earlier one moved.
		{KindExec, `UPDATE t SET k = k + 1 WHERE k IN (:ks:[]int64)`, false},
		{KindExec, `UPDATE t AS a SET n = 1, (m, K) = (1, 2)
			WHERE org = 1 AND lower(a.k) IN (:ks:[]string)`, false},
		{KindExec, `UPDATE t SET k = v.nk FROM (VALUES :rows:[]D(K:int64, NK:int64)) AS v(k, nk)
			WHERE t.k = v.k`, false},
		{KindExec, `WITH v(k, nk) AS (VALUES :rows:[]D(K:int64, NK:int64))
			UPDATE t SET "k" = v.nk FROM v WHERE t.k = v.k`, false},
		{KindExec, `UPDATE t JOIN (VALUES :rows:[]D(K:int64, NK:int64)) v(k, nk) ON t.k = v.k SET t.k = v.nk`, false},
		{KindExec, `MERGE INTO t USING (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d) ON t.id = v.id
			WHEN MATCHED THEN UPDATE SET n = v.d WHEN NOT MATCHED THEN INSERT (id, n) VALUES (v.id, v.d)`, false},
		// IS [NOT] DISTINCT FROM is a comparison, not a FROM clause: the SET list, the conjuncts and the WHERE go on.
		{KindExec, `UPDATE t SET f = a IS DISTINCT FROM b, k = k + 1 WHERE k IN (:ks:[]int64)`, false},
		{KindExec, `UPDATE t SET s = x IS DISTINCT FROM y, k = 0
			FROM (VALUES :rows:[]D(OK:int64, NK:int64)) AS v(ok, nk) WHERE t.k = v.ok`, false},
		{KindExec, `UPDATE t SET k = 0 FROM (VALUES :rows:[]D(OK:int64, NK:int64)) AS v(ok, nk)
			WHERE t.k IS NOT DISTINCT FROM v.ok`, false},
		{KindExec, `UPDATE t SET k = 0 FROM (VALUES :rows:[]D(OK:int64, NK:int64)) AS v(ok, nk)
			WHERE t.x IS DISTINCT FROM 1 AND t.k = v.ok`, false},
		{KindMany, `SELECT a IS DISTINCT FROM b AS d:bool FROM t WHERE id IN (:ids:[]int64)`, true},
		{KindMany, `SELECT DISTINCT a IS NOT DISTINCT FROM b AS d:bool FROM t WHERE id IN (:ids:[]int64)`, false},
		// ... as are the FROM and IN of a call's arguments.
		{KindExec, `UPDATE t SET y = EXTRACT(year FROM d), k = k + 1 WHERE k IN (:ks:[]int64)`, false},
		{KindExec, `UPDATE t SET s = SUBSTRING(s FROM 2), k = 1 WHERE k IN (:ks:[]int64)`, false},
		{KindExec, `UPDATE t SET s = TRIM(BOTH 'x' FROM s), k = 1 WHERE k IN (:ks:[]int64)`, false},
		{KindExec, `UPDATE t SET s = OVERLAY(s PLACING 'a' FROM 2), k = 1 WHERE k IN (:ks:[]int64)`, false},
		{KindExec, `UPDATE t SET p = POSITION('a' IN s), k = 2 WHERE k IN (:ks:[]int64)`, false},
		{KindExec, `UPDATE t SET f = a IS DISTINCT FROM b, n = 1 WHERE k IN (:ks:[]int64)`, true},
		{KindExec, `UPDATE t SET y = EXTRACT(year FROM d), s = TRIM(BOTH 'x' FROM s) WHERE k IN (:ks:[]int64)`, true},
		// An upsert that changes its conflict target: on PostgreSQL one statement fails when a row it changed
		// conflicts again ("cannot affect row a second time"), where a later chunk would change it again.
		{KindExec, `INSERT INTO t (a, b) VALUES :rows:[]R(A:int64, B:int64)
			ON CONFLICT (a) DO UPDATE SET a = excluded.a + 1`, false},
		{KindExec, `INSERT INTO t (a, b) VALUES :rows:[]R(A:int64, B:int64)
			ON CONFLICT (b, lower(a)) WHERE b > 0 DO UPDATE SET n = 1, "b" = 2`, false},
		{KindExec, `INSERT INTO t (a, b) VALUES :rows:[]R(A:int64, B:int64)
			ON CONFLICT ON CONSTRAINT t_pkey DO UPDATE SET b = excluded.b`, false},
		{KindExec, `INSERT INTO t (a, b) VALUES :rows:[]R(A:int64, B:int64)
			ON CONFLICT (a) DO UPDATE SET b = excluded.b + t.b`, true},
		{KindExec, `INSERT INTO t (a, b) VALUES :rows:[]R(A:int64, B:int64)
			ON CONFLICT (a) WHERE b IS DISTINCT FROM 0 DO UPDATE SET b = 1`, true},
		{KindExec, `INSERT INTO t (a, b) VALUES :rows:[]R(A:int64, B:int64)
			ON CONFLICT ON CONSTRAINT t_pkey DO NOTHING`, true},
		// A name sqlgen does not decode, and a field of a composite column, may be the target's.
		{KindExec, `INSERT INTO t (a, b) VALUES :rows:[]R(A:int64, B:int64)
			ON CONFLICT (a) DO UPDATE SET U&"\0061" = excluded.a + 1`, false},
		{KindExec, `INSERT INTO t (a, b) VALUES :rows:[]R(A:int64, B:int64)
			ON CONFLICT (U&"\0061") DO UPDATE SET a = excluded.a + 1`, false},
		{KindExec, `INSERT INTO t (c, b) VALUES :rows:[]R(A:int64, B:int64)
			ON CONFLICT (c) DO UPDATE SET c.f = 1`, false},
		{KindExec, `UPDATE t SET U&"\006b" = k + 1 WHERE k IN (:ks:[]int64)`, false},
		{KindExec, `INSERT INTO t (id, b) VALUES :rows:[]R(A:int64, B:int64)
			ON CONFLICT (id) DO UPDATE SET id = excluded.id + 0`, false},
		{KindExec, `INSERT INTO t (id, b) VALUES :rows:[]R(A:int64, B:int64)
			ON CONFLICT (id) DO UPDATE SET id = excluded.b`, false},
		// Setting the key to the conflicting row's own key keeps it: the "set every column" upsert.
		{KindExec, `INSERT INTO t (id, b) VALUES :rows:[]R(A:int64, B:int64)
			ON CONFLICT (id) DO UPDATE SET id = excluded.id, b = excluded.b`, true},
		{KindExec, `INSERT INTO t (conflict, b) VALUES :rows:[]R(A:int64, B:int64)
			ON CONFLICT (conflict) DO UPDATE SET b = excluded.b`, true},
		{KindExec, `UPDATE t SET n = 0 FROM (VALUES :rows:[]D(OK:int64, NK:int64)) AS v(ok, nk)
			WHERE t.x IS DISTINCT FROM 1 AND t.k = v.ok`, true},
		// ... and one that changes only other columns.
		{KindExec, `UPDATE t SET status = 'done' WHERE status = 'new' AND id IN (:ids:[]int64)`, true},
		{KindExec, `UPDATE t SET n = CASE WHEN k = 1 THEN 2 ELSE n END, m = 0
			WHERE id IN (:ids:[]int64)`, true},
		{KindExec, `UPDATE t SET k = v.d FROM (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d)
			WHERE t.id = v.id`, true},
		// A data-modifying CTE runs once per chunk.
		{KindMany, `WITH d AS (UPDATE u SET n = n + 1 RETURNING id)
			SELECT id:int64 FROM t WHERE id IN (:ids:[]int64)`, false},
		{KindMany, `WITH d AS (DELETE FROM u RETURNING id)
			SELECT t.id:int64 FROM t, d WHERE t.id IN (:ids:[]int64)`, false},
	} {
		cs, err := compileStatement(1, StatementSpec{Name: "S", Kind: tc.kind, SQL: tc.sql}, stmtDialect{known: true, style: genrt.DialectDollar, family: "postgres"})
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if !cs.CanBatch {
			t.Fatalf("%s: not a one-collection statement", tc.sql)
		}
		if cs.Decomposable != tc.want {
			t.Errorf("%s: decomposable = %v (%s), want %v", tc.sql, cs.Decomposable, cs.NotDecomposableWhy, tc.want)
		}
		if cs.CanStream && !cs.Decomposable {
			t.Errorf("%s: a non-decomposable statement must not have a Stream form", tc.sql)
		}
	}
	// MySQL, MariaDB and SQLite apply an upsert's rows one after the other, each seeing the rows before it, as
	// chunks do: one that changes its key is chunked there, and on CockroachDB (which fails as PostgreSQL) it is not.
	for _, tc := range []struct {
		dialect, sql string
		want         bool
	}{
		{"sqlite", `INSERT INTO t (a) VALUES :rows:[]R(A:int64)
			ON CONFLICT (a) DO UPDATE SET a = excluded.a + 1`, true},
		{"mysql", `INSERT INTO t (a) VALUES :rows:[]R(A:int64) ON DUPLICATE KEY UPDATE a = a + 1`, true},
		{"mariadb", `INSERT INTO t (a) VALUES :rows:[]R(A:int64) ON DUPLICATE KEY UPDATE a = VALUES(a) + 1`, true},
		// t.n is the column n of t (on PostgreSQL, the field n of the column t).
		{"mysql", `UPDATE t JOIN (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d) ON t.id = v.id
			SET t.n = t.n + v.d`, true},
		{"mysql", `UPDATE t SET t.k = t.k + 1 WHERE t.k IN (:ks:[]int64)`, false},
		{"cockroachdb", `INSERT INTO t (a) VALUES :rows:[]R(A:int64) ON CONFLICT (a) DO UPDATE SET a = 0`, false},
	} {
		sd := stmtDialect{known: true, style: engineStyle[tc.dialect], family: tc.dialect}
		cs, err := compileStatement(1, StatementSpec{Name: "S", Kind: KindExec, SQL: tc.sql}, sd)
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if cs.Decomposable != tc.want {
			t.Errorf("%s %s: decomposable = %v (%s), want %v", tc.dialect, tc.sql, cs.Decomposable,
				cs.NotDecomposableWhy, tc.want)
		}
	}
}
