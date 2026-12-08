package gen_test

import (
	"strings"
	"testing"
)

// guardStmt is a one-statement configuration; extra is further statement keys (each line "    key: value\n").
func guardStmt(kind, extra, sql string) string {
	return "  - name: Q\n    kind: " + kind + "\n" + extra + "    sql: |\n      " + strings.ReplaceAll(sql, "\n", "\n      ") + "\n"
}

const (
	lostFilter  = "so a call without options could affect every row"
	badSetList  = "the SET list is not valid SQL with every combination of options"
	notAnalyzed = "cannot analyze its writes"
	refused     = "refused before the guard: " // by the statement parser or its rendering check
)

// An UPDATE or DELETE of a statement with optional blocks or composed queries is generated only when a
// restricting condition stays however the options fall.
func TestUnfilteredWriteGuard(t *testing.T) {
	t.Parallel()
	const pg, my, lite = "postgres", "mysql", "sqlite"
	opt := " {?A: AND x = :x:int64}"
	with := "WITH c AS (SELECT id, ok FROM u WHERE 1=1" + opt + ")\n"
	long := strings.Repeat("a", 63) // PostgreSQL keeps 63 bytes of a name
	const untold = "changes a table that cannot be told"
	const searched = "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 2) " +
		"SEARCH DEPTH FIRST BY n "
	for _, tc := range []struct {
		name, dialect, kind, sql string
		want                     string // "" when it must generate
	}{
		{"filter in the block only", pg, "exec", "DELETE FROM t WHERE 1=1 {?A: AND id = :id:int64}", lostFilter},
		{"WHERE in the block", pg, "exec", "DELETE FROM t {?A: WHERE id = :id:int64}", "has no WHERE clause outside the optional blocks"},
		{"update, filter in the block only", pg, "exec", "UPDATE t SET n = 0 WHERE TRUE" + opt, lostFilter},
		{"WHERE TRUE", pg, "exec", "DELETE FROM t WHERE TRUE" + opt, lostFilter},
		{"WHERE 1 = 1", pg, "exec", "DELETE FROM t WHERE 1 = 1" + opt, lostFilter},
		{"equal strings", pg, "exec", "DELETE FROM t WHERE 'a' = 'a'" + opt, lostFilter},
		{"NOT FALSE", pg, "exec", "DELETE FROM t WHERE NOT FALSE" + opt, lostFilter},
		{"column equal to itself", pg, "exec", "DELETE FROM t WHERE id = id" + opt, lostFilter},
		{"parenthesised constant", pg, "exec", "DELETE FROM t WHERE ((1 = 1))" + opt, lostFilter},
		{"constant nested in a test", pg, "exec", "DELETE FROM t WHERE (id = 1 OR TRUE) IS TRUE" + opt, lostFilter},
		{"OR with a constant", pg, "exec", "DELETE FROM t WHERE org = :org:int64 OR TRUE" + opt, lostFilter},
		{"block adds OR", pg, "exec", "DELETE FROM t WHERE org = :org:int64 {?A: OR 1 = 1}", lostFilter},
		{"block adds OR inside parentheses", pg, "exec", "DELETE FROM t WHERE (org = :org:int64 {?A: OR 1 = 1})", lostFilter},
		{"block ends with OR", pg, "exec", "DELETE FROM t WHERE {?A: x = :x:int64 OR} org = :org:int64", lostFilter},
		{"block joins without AND", pg, "exec", "DELETE FROM t WHERE org {?A: + :x:int64} = 1", lostFilter},
		{"negated block", pg, "exec", "DELETE FROM t WHERE NOT (org = :org:int64 {?A: AND x = :x:int64})", lostFilter},
		{"filter only in a line comment", pg, "exec", "DELETE FROM t WHERE 1=1 -- AND org = 1\n" + opt, lostFilter},
		{"filter only in a block comment", pg, "exec", "DELETE FROM t WHERE 1=1 /* AND org = 1 */" + opt, lostFilter},
		{"filter only in a nested comment", pg, "exec", "DELETE FROM t WHERE 1=1 /* /* */ AND org = 1 */" + opt, lostFilter},
		{"filter only in a MySQL # comment", my, "exec", "DELETE FROM t WHERE 1=1 # AND org = 1\n" + opt, lostFilter},
		{"MySQL executable comment", my, "exec", "DELETE FROM t WHERE org = 1 /*! OR 1 */" + opt, notAnalyzed},
		{"comment swallows the filter", my, "exec", "DELETE FROM t WHERE TRUE {?A: #} AND org = :org:int64", refused + "unclosed conditional"},
		{"filter only in a string", pg, "exec", "DELETE FROM t WHERE 'org = 1' <> ''" + opt, lostFilter},
		{"MySQL double-quoted string", my, "exec", `DELETE FROM t WHERE "org" <> ''` + opt, lostFilter},
		{"SQLite double-quoted maybe-string", lite, "exec", `DELETE FROM t WHERE "org" <> ''` + opt, lostFilter},
		{"WHERE of a subquery only", pg, "exec", "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = 1)" + opt, lostFilter},
		{"composed query", pg, "exec", "DELETE FROM t WHERE id IN (:sub:sqlgen.Query)", lostFilter},
		{"WITH query with a block", pg, "exec", "WITH c AS (SELECT id FROM u WHERE 1=1" + opt + ")\nDELETE FROM t WHERE id IN (SELECT id FROM c)", lostFilter},
		{"data-modifying CTE", pg, "many", "WITH d AS (DELETE FROM t WHERE 1=1 {?A: AND id = :id:int64} RETURNING id)\nSELECT id:int64 FROM d", lostFilter},
		{"second write of the statement", pg, "exec", "WITH d AS (DELETE FROM u WHERE id = :id:int64 RETURNING id)\nUPDATE t SET n = 0 WHERE TRUE" + opt, lostFilter},
		{"join condition only", pg, "exec", "UPDATE t SET n = 0 FROM u WHERE t.id = u.id" + opt, lostFilter},
		// IGNORE and LOW_PRIORITY are not a table that c, a WITH query with a block, would be the alias of.
		{"UPDATE IGNORE of a WITH query", my, "exec", "WITH c AS (SELECT id FROM s WHERE 1=1" + opt + ")\n" +
			"UPDATE IGNORE c z JOIN t ON t.id = z.id SET t.x = 1 WHERE z.id IS NOT NULL", lostFilter},
		{"UPDATE LOW_PRIORITY of a WITH query", my, "exec", "WITH c AS (SELECT id FROM s WHERE 1=1" + opt + ")\n" +
			"UPDATE LOW_PRIORITY c AS z JOIN t ON t.id = z.id SET t.x = 1 WHERE z.id IS NOT NULL", lostFilter},
		{"MySQL multi-table delete", my, "exec", "DELETE t FROM t JOIN u ON u.id = t.id WHERE t.id = u.id" + opt, lostFilter},
		{"MERGE", pg, "exec", "MERGE INTO t USING u ON t.id = u.id WHEN MATCHED THEN DELETE" + opt, "the MERGE cannot be analyzed"},
		{"SQLite upper-case keywords and comment", lite, "exec", "delete from t WHERE/*org = 1*/true" + opt, lostFilter},

		{"CAST of a constant", pg, "exec", "DELETE FROM t WHERE CAST('1' AS int) = 1" + opt, lostFilter},
		{"CONVERT of a constant", my, "exec", "DELETE FROM t WHERE CONVERT('a', char) = 'a'" + opt, lostFilter},
		{"EXTRACT from a function", pg, "exec", "DELETE FROM t WHERE EXTRACT(epoch FROM now()) > 0" + opt, lostFilter},
		{"interval literal", my, "exec", "DELETE FROM t WHERE now() - INTERVAL 1 day > 0" + opt, lostFilter},
		{"typed literal", pg, "exec", "DELETE FROM t WHERE date '2020-01-01' < now()" + opt, lostFilter},
		{"cast operator on a constant", pg, "exec", "DELETE FROM t WHERE '1'::pg_catalog.int4 = 1" + opt, lostFilter},
		{"cast to a two-word type", pg, "exec", "DELETE FROM t WHERE '1'::double precision = 1" + opt, lostFilter},
		{"dollar-quoted strings", pg, "exec", "DELETE FROM t WHERE $$org$$ <> $q$ id $q$" + opt, lostFilter},
		{"escape string", pg, "exec", `DELETE FROM t WHERE E'a\\' <> ''` + opt, lostFilter},
		{"MySQL backslash in a string", my, "exec", `DELETE FROM t WHERE 'a\\' <> ''` + opt, lostFilter},
		{"exponent", pg, "exec", "DELETE FROM t WHERE 1e+5 > .5" + opt, lostFilter},
		{"nested comment left open", pg, "exec", "DELETE FROM t WHERE org = 1 /* /* */" + opt, refused + "unclosed block comment"},
		{"MySQL string that depends on sql_mode", my, "exec", `DELETE FROM t WHERE 'a\' <> org'` + opt, refused + "sql_mode"},
		{"string that depends on standard_conforming_strings", pg, "exec", `DELETE FROM t WHERE 'a\' <> org'` + opt, refused + "standard_conforming_strings"},
		{"filter inside an escape string", pg, "exec", `DELETE FROM t WHERE E'x\' AND org = 1 --' <> ''` + opt, lostFilter},
		{"dollar quote after a number", pg, "exec", "DELETE FROM t WHERE 1$q$ AND org $q$ = 1" + opt, refused + "dollar-quoted"},
		{"MariaDB executable comment", "mariadb", "exec", "DELETE FROM t WHERE org = 1 /*M! OR 1 */" + opt, notAnalyzed},
		{"TiDB executable comment", my, "exec", "DELETE FROM t WHERE org = 1 /*T! OR 1 */" + opt, notAnalyzed},
		{"parenthesis across a block", pg, "exec", "DELETE FROM t WHERE org = 1 {?A: AND (x = 1} OR 1 = 1)", notAnalyzed},
		{"CASE across a block", pg, "exec", "DELETE FROM t WHERE org = 1 {?A: AND x = CASE WHEN true THEN 1} END", notAnalyzed},
		{"MySQL XOR", my, "exec", "DELETE FROM t WHERE org = :org:int64 XOR 1" + opt, lostFilter},
		{"MySQL ! before a comparison", my, "exec", "DELETE FROM t WHERE !org = org" + opt, lostFilter},
		{"block continues the condition after it", pg, "exec", "DELETE FROM t WHERE org = :org:int64 {?A: + :x:int64}", lostFilter},
		{"block continues the condition before it", pg, "exec", "DELETE FROM t WHERE {?A: :x:int64 +} org = 1", lostFilter},
		{"two tests of one column", pg, "exec", "DELETE FROM t WHERE org IS NULL IS NOT NULL" + opt, lostFilter},
		{"constant distinct from itself", pg, "exec", "DELETE FROM t WHERE 1 IS DISTINCT FROM 1" + opt, lostFilter},
		{"derived table with a block", pg, "exec", "DELETE FROM t WHERE id IN (SELECT s.id FROM (SELECT id FROM u WHERE 1=1" + opt + ") AS s)", lostFilter},
		{"materialized WITH query with columns", pg, "exec", "WITH c (id) AS NOT MATERIALIZED (SELECT id FROM u WHERE 1=1" + opt + ")\nDELETE FROM t WHERE id IN (SELECT id FROM c)", lostFilter},

		{"line comment at the end", pg, "exec", "DELETE FROM t WHERE org = :org:int64" + opt + " -- done", ""},
		{"line comment on the last line", pg, "exec", "UPDATE t SET n = 1 WHERE org = :org:int64" + opt + "\n-- done\n", ""},
		{"SELECT with a line comment at the end", pg, "many", "SELECT id:int64 FROM t WHERE 1=1" + opt + " -- done", ""},
		{"block joins two dashes into a comment", pg, "exec", "DELETE FROM t WHERE 1 = 1 -{?A: 0 }- 0 AND id = 42", refused + "does not read as sqlgen wrote it"},
		{"block joins two dashes, comment ended", pg, "exec", "DELETE FROM t WHERE 1 = 1 -{?A: 0 }- 0 AND id = 42\nAND org = 1", notAnalyzed},
		{"block joins digits", pg, "exec", "DELETE FROM t WHERE id = 1{?A:0} AND org = 1", notAnalyzed},
		{"block joins quotes", pg, "exec", "DELETE FROM t WHERE org = 'a'{?A:'b'}", notAnalyzed},
		{"adjacent blocks join around a third", pg, "exec", "DELETE FROM t WHERE org = 1 -{?A:1}{?B:2}-1\nAND org = 2", notAnalyzed},
		{"SQLite double-quoted WITH reference", lite, "exec", "WITH c AS (SELECT id FROM u WHERE 1=1" + opt + ")\nDELETE FROM t WHERE id IN (SELECT id FROM \"c\")", lostFilter},
		{"column equal to itself, qualified", pg, "exec", "DELETE FROM t WHERE id IS NOT DISTINCT FROM t.id" + opt, lostFilter},
		{"join filtered on the other table only", pg, "exec", "UPDATE t SET n = 0 FROM u WHERE u.enabled = 1 {?A: AND t.id = :id:int64}", lostFilter},
		{"join filtered on the other table in one branch", pg, "exec", "UPDATE t AS a SET n = 0 FROM u WHERE a.u = u.id AND u.n = 1 OR u.n = 2" + opt, lostFilter},
		{"delete using, other table only", pg, "exec", "DELETE FROM s.t USING u WHERE u.enabled = 1" + opt, lostFilter},

		{"join tied by a column compared with itself", pg, "exec", "UPDATE t SET n = 0 FROM u WHERE t.id = t.id AND u.n = 1" + opt, lostFilter},
		{"multi-table delete tied to one target", my, "exec", "DELETE t, u FROM t JOIN u ON TRUE WHERE t.id = :id:int64" + opt, lostFilter},
		{"outer join", my, "exec", "UPDATE t LEFT JOIN u ON t.id = u.id SET t.n = 0 WHERE u.id IS NULL" + opt, lostFilter},
		{"STRAIGHT_JOIN", my, "exec", "UPDATE t STRAIGHT_JOIN u ON TRUE SET t.n = 0 WHERE u.n = 1" + opt, lostFilter},
		{"WITH query named by a keyword", pg, "exec", "WITH zone AS (SELECT id FROM u WHERE 1=1" + opt + ")\nDELETE FROM t WHERE id IN (SELECT id FROM zone)", lostFilter},

		// Restrictions the rule does not prove: not a comparison of the column with a value (a join, a negation,
		// a column inside an expression), or one under an OR.
		{"CASE over a column", pg, "exec",
			"DELETE FROM t WHERE org = CASE WHEN true THEN :org:int64 END" + opt, lostFilter},
		{"CAST of a column", pg, "exec", "DELETE FROM t WHERE CAST(org AS text) = 'a'" + opt, lostFilter},
		{"EXTRACT from a column", pg, "exec", "DELETE FROM t WHERE EXTRACT(epoch FROM seen_at) > 0" + opt, lostFilter},
		{"column in an array", pg, "exec", "DELETE FROM t WHERE ARRAY[org] @> ARRAY[1]" + opt, lostFilter},
		{"SQLite bracketed column", lite, "exec", "DELETE FROM t WHERE [org] IS NOT NULL" + opt, lostFilter},
		{"NOT IN", pg, "exec", "DELETE FROM t WHERE org NOT IN (1, 2)" + opt, lostFilter},
		{"IS NOT DISTINCT FROM", pg, "exec",
			"DELETE FROM t WHERE org IS NOT DISTINCT FROM :org:int64" + opt, lostFilter},
		{"MySQL ! of a parenthesised test", my, "exec", "DELETE FROM t WHERE !(org <> :org:int64)" + opt, lostFilter},
		{"join tied by an alias", pg, "exec",
			"UPDATE ONLY s.t AS a SET n = 0 FROM u WHERE (a.u = u.id) AND u.n = 1" + opt, lostFilter},
		{"delete using, tied", pg, "exec", "DELETE FROM s.t x USING u WHERE x.u = u.id AND u.n = 1" + opt, lostFilter},
		{"MySQL join tied by ON", my, "exec",
			"UPDATE LOW_PRIORITY t JOIN u ON u.id = t.u SET t.n = 0 WHERE u.n = 1" + opt, lostFilter},
		{"MySQL multi-table delete, tied", my, "exec",
			"DELETE t.* FROM t JOIN u ON u.id = t.u WHERE u.n = 1" + opt, lostFilter},
		{"ON with the target in every branch", my, "exec",
			"UPDATE t JOIN u ON (t.id = u.a OR t.id = u.b) AND u.g = 1 SET t.n = 0 WHERE u.e = 1" + opt, lostFilter},
		{"a later ON ties the target", my, "exec",
			"DELETE t FROM u JOIN v ON v.u = u.id JOIN t ON t.id = v.t WHERE u.e = 1" + opt, lostFilter},
		{"correlated subquery ties the target", pg, "exec",
			"UPDATE t SET n = 0 FROM u WHERE u.id = (SELECT v.u FROM v WHERE v.t = t.id)" + opt, lostFilter},
		{"every OR branch restricts", pg, "exec",
			"DELETE FROM t WHERE (org = :org:int64 OR owner = :org)" + opt, lostFilter},
		{"IS NOT NULL", pg, "exec", "DELETE FROM t WHERE dead_at IS NOT NULL" + opt, lostFilter},
		{"SQLite qualified double-quoted column", lite, "exec", `DELETE FROM t WHERE t."org" <> ''` + opt, lostFilter},

		// Holes of the name-tracking analysis this rule replaced: each is refused because nothing compares a
		// column of the written table with a value, whatever the other names stand for.
		{"keyword alias after AS", my, "exec",
			with + "UPDATE t JOIN c AS user ON t.id = user.id SET t.n = 0 WHERE user.ok = 1", lostFilter},
		{"keyword alias without AS", my, "exec",
			with + "UPDATE t JOIN c offset ON t.id = offset.id SET t.n = 0 WHERE offset.ok = 1", lostFilter},
		{"keyword alias of a derived table", my, "exec",
			"UPDATE t JOIN (SELECT id, ok FROM u WHERE 1=1" + opt +
				") only ON t.id = only.id SET t.n = 0 WHERE only.ok = 1", lostFilter},
		{"PostgreSQL keyword alias", pg, "exec",
			with + "UPDATE t SET n = 0 FROM c of, w WHERE w.k = 1 AND t.c_id = of.id", lostFilter},
		{"SQLite join keyword as alias", lite, "exec",
			with + "UPDATE t SET n = 0 FROM c AS left, w WHERE w.k = 1 AND t.c_id = left.id", lostFilter},
		{"whole row of a keyword alias", pg, "exec",
			with + "UPDATE t SET n = 0 FROM c AS of WHERE t.name = row_to_json(of)::text", lostFilter},
		{"column of a keyword alias in function notation", pg, "exec",
			with + "UPDATE t SET n = 0 FROM c AS of WHERE t.id = id(of)", lostFilter},
		{"cast of a keyword alias", pg, "exec",
			with + "UPDATE t SET n = 0 FROM c AS of WHERE t.name = of::text", lostFilter},
		{"alias end inside CASE", my, "exec",
			with + "UPDATE t JOIN c AS end ON TRUE SET t.n = 0 " +
				"WHERE t.k = CASE WHEN end.ok = 1 THEN t.k ELSE 0 END", lostFilter},
		{"table name hidden by a keyword alias", my, "exec",
			"UPDATE t user, w t SET user.n = 0 WHERE t.k = 1" + opt, lostFilter},
		{"Unicode-escaped qualifier", pg, "exec",
			"DELETE FROM t AS a USING u WHERE U&\"a\".org = :org:int64" + opt, lostFilter},
		{"qualifier that differs past 63 bytes", pg, "exec",
			"UPDATE t AS " + long + "x SET n = 0 FROM u AS " + long + "y " +
				"WHERE " + long + "y.org = :org:int64" + opt, lostFilter},
		{"truncated WITH query name", pg, "exec",
			"WITH " + long + "x AS (SELECT id, k FROM u WHERE 1=1" + opt + ")\nDELETE FROM t USING " + long +
				"y WHERE t.id = " + long + "y.id AND " + long + "y.k = 1", lostFilter},
		{"quoted qualifier of another case", pg, "exec",
			`UPDATE t AS a SET n = 0 FROM u AS "A" WHERE "A".org = :org:int64` + opt, lostFilter},
		{"MySQL qualifier of another case", my, "exec",
			"UPDATE t AS a JOIN u AS A ON TRUE SET a.n = 0 WHERE A.org = :org:int64" + opt, lostFilter},
		{"ANSI_QUOTES reference to a WITH query", my, "exec",
			with + `DELETE FROM t WHERE id IN (SELECT id FROM "c")`, lostFilter},
		{"ANSI_QUOTES column as the value", my, "exec",
			`UPDATE t JOIN w ON TRUE SET t.n = 0 WHERE t.w_id = "w"."id"` + opt, lostFilter},
		{"MySQL double-quoted value", my, "exec", `DELETE FROM t WHERE t.name = "x"` + opt, lostFilter},
		{"SQLite double-quoted column as the value", lite, "exec",
			`DELETE FROM t WHERE kind = "kind"` + opt, lostFilter},
		{"SQLite string as a table", lite, "exec", with + "DELETE FROM t WHERE id IN (SELECT id FROM 'c')", lostFilter},
		{"MySQL number that runs into BETWEEN", my, "exec",
			"DELETE FROM t WHERE k = 1e1between 0 AND org = :org:int64" + opt, notAnalyzed},
		{"MySQL number that runs into OR", my, "exec",
			"DELETE FROM t WHERE k = 1e1or 1 = 1 AND org = :org:int64" + opt, notAnalyzed},
		{"WITH query named like a number", my, "exec",
			"WITH 1c AS (SELECT id FROM u WHERE 1=1" + opt + ")\n" +
				"DELETE FROM t WHERE id IN (SELECT id FROM 1c)", notAnalyzed},
		{"number literals", my, "exec",
			"DELETE FROM t WHERE 1e+5 <> 0x1F AND 2 > 0b01 AND 1.5 < 2E3" + opt, lostFilter},
		{"block that ends inside a BETWEEN", pg, "exec",
			"DELETE FROM t WHERE x = 1 AND {?A: k BETWEEN 0 AND} org = :org:int64", lostFilter},
		{"OR after an optional LIMIT", my, "exec",
			"DELETE FROM t WHERE org = :org:int64 {?A: LIMIT 1} OR TRUE", lostFilter},
		{"filter on the written table, joined, unqualified", pg, "exec",
			"UPDATE t SET n = 0 FROM u WHERE org = :org:int64" + opt, lostFilter},
		{"multi-table UPDATE filtering one written table", my, "exec",
			"UPDATE t JOIN u ON u.id = t.u SET t.n = 0, u.m = 1 WHERE t.org = :org:int64" + opt, lostFilter},
		{"multi-table UPDATE with an unqualified assignment", my, "exec",
			"UPDATE t JOIN u ON u.id = t.u SET n = 0 WHERE t.org = :org:int64" + opt, untold},
		{"value that names the column", pg, "exec",
			"DELETE FROM t WHERE org = coalesce(:org:int64, org)" + opt, lostFilter},
		{"comparison with ALL", pg, "exec", "DELETE FROM t WHERE org = ALL(:orgs:string::bigint[])" + opt, lostFilter},
		{"parentheses that may hold a query", pg, "exec",
			"DELETE FROM t AS values WHERE (values.org = :org:int64)" + opt, lostFilter},
		{"IN a subquery", pg, "exec",
			"DELETE FROM t WHERE id IN (SELECT id FROM u WHERE u.org = :org:int64)" + opt, lostFilter},

		{"keyword alias that is also an operator", pg, "exec",
			"DELETE FROM t AS match WHERE match.org = :org:int64" + opt, ""},
		{"parenthesised filter", pg, "exec", "DELETE FROM t AS a WHERE (a.org = :org:int64 AND x = 1)" + opt, ""},
		{"filter on the table's keyword alias", my, "exec",
			"UPDATE t AS user JOIN w ON TRUE SET user.n = 0 WHERE user.org = :org:int64" + opt, ""},
		{"SQLite string compared with the column of its name", lite, "exec",
			"DELETE FROM t WHERE kind = 'kind'" + opt, ""},
		{"long alias", pg, "exec", "DELETE FROM t AS " + long + "x WHERE " + long + "x.org = :org:int64" + opt, ""},
		{"quoted qualifier of the same name", pg, "exec",
			`UPDATE t AS a SET n = 0 FROM u WHERE "a".org = :org:int64` + opt, ""},
		{"IN list of a slice", lite, "exec", "DELETE FROM t WHERE org IN (:orgs:[]int64)" + opt, ""},
		{"= ANY of an array", pg, "exec", "DELETE FROM t WHERE org = ANY(:orgs:string::bigint[])" + opt, ""},
		{"BETWEEN SYMMETRIC", pg, "exec",
			"DELETE FROM t WHERE k BETWEEN SYMMETRIC :a:int64 AND :b:int64 AND x = 1" + opt, ""},
		{"null-safe equality", my, "exec", "DELETE FROM t WHERE org <=> :org:int64" + opt, ""},
		{"value computed from a parameter", pg, "exec",
			"DELETE FROM t WHERE seen_at < now() - make_interval(0, 0, 0, :days:int32) " +
				"AND k > -CAST(:k:int64 AS bigint)" +
				opt, ""},
		{"multi-table UPDATE filtering each written table", my, "exec",
			"UPDATE t JOIN u ON u.id = t.u SET t.n = 0, u.m = 1 WHERE t.org = :org:int64 AND u.org = :org" + opt, ""},
		{"multi-table DELETE filtering each written table", my, "exec",
			"DELETE t, u FROM t JOIN u ON TRUE WHERE t.id = :id:int64 AND u.id = :id" + opt, ""},
		{"MySQL DELETE FROM ... USING", my, "exec",
			"DELETE FROM t USING t JOIN u ON u.id = t.u WHERE t.org = :org:int64" + opt, ""},
		{"PostgreSQL DELETE ... USING", pg, "exec",
			"DELETE FROM ONLY s.t AS x USING u WHERE x.org = :org:int64 AND x.u = u.id" + opt, ""},
		{"MySQL ORDER BY and LIMIT", my, "exec",
			"DELETE FROM t WHERE org = :org:int64" + opt + " ORDER BY id LIMIT 10", ""},

		{"alias missing after AS", pg, "exec", "DELETE FROM t AS WHERE org = :org:int64" + opt, untold},
		{"parenthesised target", pg, "exec", "UPDATE (t) SET n = 0 WHERE org = :org:int64" + opt, untold},
		{"MySQL DELETE list without FROM", my, "exec", "DELETE t WHERE org = :org:int64" + opt, untold},
		{"MySQL DELETE of a partition", my, "exec",
			"DELETE FROM t PARTITION (p0) WHERE org = :org:int64" + opt, untold},
		{"comparison without a value", pg, "exec", "DELETE FROM t WHERE x <> 1 AND org IN" + opt, lostFilter},
		{"cast to a number", pg, "exec", "DELETE FROM t WHERE org = 1 :: 2" + opt, lostFilter},
		{"parenthesised column as the value", pg, "exec", "DELETE FROM t WHERE org = (org)" + opt, lostFilter},
		{"function of the column as the value", pg, "exec", "DELETE FROM t WHERE org = abs(org)" + opt, lostFilter},
		{"CAST without a type", pg, "exec", "DELETE FROM t WHERE org = CAST(:org:int64 AS)" + opt, lostFilter},
		{"octal literal and a parenthesised value", pg, "exec",
			"DELETE FROM t WHERE k > 0o17 AND org = (:org:int64)" + opt, ""},
		{"UPDATE t *", pg, "exec", "UPDATE t * SET n = 0 WHERE org = :org:int64::pg_catalog.int8 + 1" + opt, ""},
		{"cast with a type modifier", pg, "exec", "DELETE FROM t WHERE amount = :a:string::numeric(10, 2)" + opt, ""},
		{"SQLite UPDATE OR IGNORE", lite, "exec", "UPDATE OR IGNORE t SET n = 0 WHERE org = :org:int64" + opt, ""},
		{"MySQL DELETE FROM a list USING", my, "exec",
			"DELETE FROM t, u USING t JOIN u ON TRUE WHERE t.id = :id:int64 AND u.id = :id" + opt, ""},
		{"MySQL SELECT that cannot be read", my, "many", "SELECT id:int64 FROM t WHERE k = 1x" + opt, notAnalyzed},
		{"IS DISTINCT FROM in SET", pg, "exec", "UPDATE t SET f = id IS DISTINCT FROM 1 WHERE id = :id:int64" + opt, ""},
		{"MySQL SELECT with an executable comment", my, "many",
			"SELECT /*! STRAIGHT_JOIN */ id:int64 FROM t WHERE 1=1" + opt, notAnalyzed},
		{"MySQL optimizer hint", my, "exec", "DELETE /*+ BKA(t) */ FROM t WHERE org = :org:int64" + opt, ""},
		{"quoted names that look like SQL", my, "exec", "DELETE FROM t WHERE `a--b or 1` = 1" + opt, ""},
		{"SQLite bracketed name that looks like SQL", lite, "exec", "DELETE FROM t WHERE [a--b] = 1" + opt, ""},
		{"block next to a parameter and a name", pg, "exec", "DELETE FROM t WHERE org = :org:int64{?A: AND x = 1}", ""},
		{"ON with a branch that leaves the target out", my, "exec", "UPDATE t JOIN u ON t.id = u.id OR u.g = 1 SET t.n = 0 WHERE u.e = 1" + opt, lostFilter},
		{"ON that a block turns into an alternative", my, "exec", "UPDATE t JOIN u ON t.id = u.id {?G: OR u.g = 1} SET t.n = 0 WHERE u.e = 1", lostFilter},
		{"negated ON", my, "exec", "UPDATE t JOIN u ON NOT (t.id <> u.id AND u.g = 1) SET t.n = 0 WHERE u.e = 1" + opt, lostFilter},
		{"subquery alias that hides the target", pg, "exec", "UPDATE t SET n = 0 FROM u WHERE u.e = (SELECT 1 FROM flags AS t WHERE t.id = 1) {?B: AND t.id = :b:int64}", lostFilter},
		{"subquery table that hides the target", pg, "exec", "UPDATE t SET n = 0 FROM u WHERE u.e = (SELECT 1 FROM s.t WHERE t.id = 1)" + opt, lostFilter},
		{"optional SET text that ends with an operator", pg, "exec", "UPDATE t SET n = n {?A: + 1 +} WHERE id = 1", badSetList},
		{"optional SET text that ends with a word operator", pg, "exec", "UPDATE t SET n = n > 1 {?A: OR n < 0 AND} WHERE id = 1", badSetList},
		{"required filter", pg, "exec", "DELETE FROM t WHERE org = :org:int64" + opt, ""},
		{"required filter after the block", pg, "exec", "DELETE FROM t WHERE {?A: x = :x:int64 AND} org = :org:int64", ""},
		{"required filter beside an optional OR group", pg, "exec", "DELETE FROM t WHERE org = :org:int64 AND (1=1 {?A: OR x = :x:int64})", ""},
		{"BETWEEN", pg, "exec", "DELETE FROM t WHERE n BETWEEN 1 AND :n:int64" + opt, ""},
		{"join with a restricting condition", pg, "exec", "UPDATE t SET n = 0 FROM u WHERE t.id = u.id AND t.org = :org:int64" + opt, ""},
		{"line comment ended inside its block", pg, "exec", "DELETE FROM t WHERE org = :org:int64 {?A: AND x = 1 -- why\n}", ""},
		{"trailing RETURNING block", pg, "many", "DELETE FROM t WHERE org = :org:int64 {?A: AND x = :x:int64} RETURNING id:int64", ""},
		{"locking SELECT", pg, "many", "SELECT id:int64 FROM t WHERE 1=1" + opt + " FOR UPDATE", ""},
		{"upsert", pg, "exec", "INSERT INTO t (id, n) VALUES (:id:int64, 1) ON CONFLICT (id) DO UPDATE SET n = 2 {?A: , x = :x:int64}", ""},
		{"no blocks, no composed query", pg, "exec", "DELETE FROM t", ""},

		// Whatever can change rows already there: upserts and REPLACE that take their rows from a query.
		{"upsert from a query", pg, "exec", "INSERT INTO t (id, n) SELECT id, 0 FROM t WHERE TRUE" + opt +
			" ON CONFLICT (id) DO UPDATE SET n = excluded.n", lostFilter},
		{"SQLite upsert from a query", lite, "exec", "INSERT INTO t (id, n) SELECT id, 0 FROM t WHERE TRUE" + opt +
			" ON CONFLICT (id) DO UPDATE SET n = excluded.n", lostFilter},
		{"MySQL upsert from a query", my, "exec", "INSERT INTO t (id, n) SELECT id, 0 FROM t WHERE TRUE" + opt +
			" ON DUPLICATE KEY UPDATE n = 1", lostFilter},
		{"optional upsert clause", pg, "exec",
			"INSERT INTO t (id, n) SELECT id, 0 FROM t WHERE TRUE {?A: ON CONFLICT (id) DO UPDATE SET n = 1}",
			lostFilter},
		{"MySQL REPLACE from a query", my, "exec", "REPLACE INTO t (id, n) SELECT id, 0 FROM t WHERE TRUE" + opt,
			lostFilter},
		{"MySQL REPLACE without INTO", my, "exec", "REPLACE t SELECT * FROM u WHERE TRUE" + opt, lostFilter},
		{"SQLite INSERT OR REPLACE from a query", lite, "exec",
			"INSERT OR REPLACE INTO t (id, n) SELECT id, 0 FROM t WHERE TRUE" + opt, lostFilter},
		{"REPLACE that gives the key a value", lite, "exec",
			"REPLACE INTO t (id, n) SELECT :id:int64, n FROM t WHERE TRUE" + opt, lostFilter},
		{"upsert from a set operation", pg, "exec",
			"INSERT INTO t (id, n) SELECT id, 0 FROM t WHERE id = :id:int64 UNION SELECT id, 0 FROM u WHERE TRUE" +
				opt + " ON CONFLICT (id) DO UPDATE SET n = 1", lostFilter},
		{"upsert from a join filtered on one side", pg, "exec",
			"INSERT INTO t (id, n) SELECT u.id, 0 FROM u JOIN v ON TRUE WHERE u.id = :id:int64" + opt +
				" ON CONFLICT (id) DO UPDATE SET n = 1", lostFilter},
		{"upsert from VALUES and a query", pg, "exec",
			"INSERT INTO t (id, n) VALUES (1, 1) UNION SELECT id, 0 FROM u WHERE TRUE" + opt +
				" ON CONFLICT (id) DO UPDATE SET n = 1", lostFilter},
		{"upsert from TABLE", pg, "exec", "INSERT INTO t TABLE u ON CONFLICT (id) DO UPDATE SET n = 1 WHERE TRUE" + opt,
			lostFilter},
		{"upsert on a constraint", pg, "exec", "INSERT INTO t (id, n) SELECT :id:int64, 0 FROM u WHERE TRUE" + opt +
			" ON CONFLICT ON CONSTRAINT t_pk DO UPDATE SET n = 1", lostFilter},
		{"upsert whose key column takes a column", pg, "exec",
			"INSERT INTO t (id, n) SELECT u.id, :n:int64 FROM u WHERE TRUE" + opt +
				" ON CONFLICT (id) DO UPDATE SET n = 1", lostFilter},
		{"upsert with an optional column", pg, "exec",
			"INSERT INTO t (id {?A: , n}) SELECT :id:int64 {?A: , u.n} FROM u WHERE TRUE " +
				"ON CONFLICT (id) DO UPDATE SET n = 1", lostFilter},
		{"second ON CONFLICT clause without the value", lite, "exec",
			"INSERT INTO t (org, id) SELECT :org:int64, id FROM u WHERE TRUE" + opt +
				" ON CONFLICT (org) DO NOTHING ON CONFLICT (id) DO UPDATE SET n = 1", lostFilter},
		{"MERGE in a WITH query", pg, "many", "WITH m AS (MERGE INTO t USING u ON t.id = u.id" + opt +
			" WHEN MATCHED THEN DELETE RETURNING t.id) SELECT id:int64 FROM m", "the MERGE cannot be analyzed"},
		{"EXPLAIN ANALYZE MERGE", pg, "exec", "EXPLAIN ANALYZE MERGE INTO t USING u ON t.id = u.id" + opt +
			" WHEN MATCHED THEN DELETE", "the MERGE cannot be analyzed"},
		{"write before a filtered one", pg, "exec", "UPDATE t SET n = 0; DELETE FROM t WHERE t.id = :id:int64" + opt,
			"the UPDATE has no WHERE clause"},
		{"write after an unreadable SELECT", my, "exec", "SELECT 1 FROM t WHERE id = 1{?A:0}; UPDATE t SET n = 0",
			notAnalyzed},
		{"SQLite write after an unreadable SELECT", lite, "exec",
			"SELECT 1 FROM t WHERE id = 1{?A:0}; UPDATE t SET n = 0", notAnalyzed},
		{"TRUNCATE after a SELECT", pg, "exec", "SELECT 1 FROM t WHERE 1=1" + opt + "; TRUNCATE t",
			"the TRUNCATE statement cannot be analyzed"},
		{"CALL", my, "exec", "CALL p(:x:int64)" + opt, "the CALL statement cannot be analyzed"},
		{"EXPLAIN EXECUTE", pg, "exec", "EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE p (1)" + opt,
			"the EXECUTE statement cannot be analyzed"},
		{"filtered write after EXPLAIN options", pg, "exec",
			"EXPLAIN (ANALYZE, FORMAT JSON) DELETE FROM t WHERE org = :org:int64" + opt, ""},
		{"statement in parentheses", pg, "exec", "(SELECT 1 FROM t WHERE 1=1" + opt + ");", ""},
		{"upsert from a filtered query", pg, "exec",
			"INSERT INTO t (id, n) SELECT id, 0 FROM u AS s WHERE s.org = :org:int64" + opt +
				" ON CONFLICT (id) DO UPDATE SET n = excluded.n", ""},
		{"upsert from a filtered query in parentheses after WITH", pg, "exec",
			"INSERT INTO t (id, n) (WITH s AS (SELECT 1) SELECT id, 0 FROM u WHERE org = :org:int64" + opt +
				") ON CONFLICT (id) DO UPDATE SET n = 1", ""},
		{"MySQL REPLACE from a filtered query", my, "exec",
			"REPLACE INTO t (id, n) SELECT id, 0 FROM u WHERE id IN (:ids:[]int64)" + opt, ""},
		{"upsert that gives a key column a value", pg, "exec",
			"INSERT INTO s.t AS x (org, id, n) SELECT :org:int64 AS org, u.id, 0 FROM u JOIN v ON TRUE WHERE TRUE" +
				opt + " ON CONFLICT (org, id) DO UPDATE SET n = 1", ""},
		{"SQLite upserts that give key columns values", lite, "exec",
			"INSERT INTO \"t\" (org, id) SELECT DISTINCT :org:int64, 1 FROM u WHERE TRUE" + opt +
				" ON CONFLICT (org) DO NOTHING ON CONFLICT (id) DO UPDATE SET n = 1", ""},
		{"upsert from a filtered query with OVERRIDING", pg, "exec",
			"INSERT INTO t (id, n) OVERRIDING SYSTEM VALUE SELECT id, 0 FROM u WHERE org = :org:int64" + opt +
				" ON CONFLICT (id) DO UPDATE SET n = 1", ""},
		{"upsert of listed rows", my, "exec",
			"INSERT INTO t (id, n) VALUES (:id:int64, 1) ON DUPLICATE KEY UPDATE n = 2" + opt, ""},
		{"MySQL INSERT and REPLACE functions", my, "many",
			"SELECT insert(name, 1, 1, 'x') AS a:string, replace(name, 'a', 'b') AS b:string FROM t WHERE 1=1" + opt,
			""},
		{"column named merge", pg, "many", "SELECT merge:int64 FROM t WHERE 1=1" + opt, ""},
		{"INSERT from an unfiltered query", pg, "exec", "INSERT INTO t (id, n) SELECT id, 0 FROM u WHERE TRUE" + opt +
			" ON CONFLICT DO NOTHING", ""},
		{"SELECT with blocks", pg, "many", "SELECT id:int64 FROM t WHERE 1=1" + opt, ""},

		// A set-returning function multiplies the new rows past what the text proves.
		{"upsert of a series without a table", pg, "exec", "INSERT INTO t (id, n) SELECT generate_series(1, 9), 0" +
			" FROM (SELECT 1) s ON CONFLICT (id) DO UPDATE SET n = 0 {?A: , x = :x:int64}", lostFilter},
		{"upsert of a series from a filtered query", pg, "exec",
			"INSERT INTO t (id, n) SELECT generate_series(1, 1000000), 0 FROM t WHERE id = :one:int64" +
				" ON CONFLICT (id) DO UPDATE SET n = 0 {?A: , x = :x:int64}", lostFilter},
		{"upsert of an unnested array", pg, "exec", "INSERT INTO t (id, n) SELECT unnest(ARRAY(SELECT id FROM t)), 0" +
			" ON CONFLICT (id) DO UPDATE SET n = 0 {?A: , x = :x:int64}", lostFilter},
		{"upsert of a series in listed rows", pg, "exec", "INSERT INTO t (id, n) VALUES (generate_series(1, 9), 0)" +
			" ON CONFLICT (id) DO UPDATE SET n = 0 {?A: , x = :x:int64}", lostFilter},
		{"upsert of a quoted function", pg, "exec", `INSERT INTO t (id, n) SELECT "abs"(id), 0 FROM t` +
			" WHERE id = :id:int64" + opt + " ON CONFLICT (id) DO UPDATE SET n = 0", lostFilter},
		{"upsert of a qualified function", pg, "exec", "INSERT INTO t (id, n) SELECT s.abs(id), 0 FROM t" +
			" WHERE id = :id:int64" + opt + " ON CONFLICT (id) DO UPDATE SET n = 0", lostFilter},
		{"upsert of a user function", pg, "exec", "INSERT INTO t (id, n) SELECT id, 1 + (ids(n)) FROM t" +
			" WHERE id = :id:int64" + opt + " ON CONFLICT (id) DO UPDATE SET n = 0", lostFilter},
		{"upsert of a series after clause words as labels", pg, "exec",
			"INSERT INTO t (a, b, id) SELECT 1 AS from, t.on, generate_series(1, 9) FROM t WHERE id = :id:int64" +
				opt + " ON CONFLICT (id) DO UPDATE SET a = 0", lostFilter},
		{"upsert of a series after DISTINCT ON", pg, "exec",
			"INSERT INTO t (id, n) SELECT DISTINCT ON (n) generate_series(1, 9), n FROM t WHERE id = :id:int64" +
				opt + " ON CONFLICT (id) DO UPDATE SET n = 0", lostFilter},
		{"REPLACE of an optional unknown function", lite, "exec",
			"REPLACE INTO t (id, n) SELECT id {?A: , f(n)} FROM t WHERE id = :id:int64", lostFilter},
		{"upsert of known scalar functions", pg, "exec",
			"INSERT INTO t (id, n) SELECT DISTINCT ON (n) coalesce(id, 1), CASE WHEN n IS DISTINCT FROM abs(n)" +
				" THEN CAST(n AS numeric(9, 2)) END FROM t WHERE id = :id:int64" + opt +
				" ON CONFLICT (id) DO UPDATE SET n = ids(0)", ""},
		{"upsert of listed rows with a row alias", my, "exec", "INSERT INTO t (id, n) VALUES (abs(:id:int64), now())" +
			" AS new(a, b) ON DUPLICATE KEY UPDATE n = new.b" + opt, ""},

		// A name before UPDATE or DELETE does not make it a lock clause or an upsert action.
		{"UPDATE after a search column named key", pg, "exec", searched + "SET key UPDATE t SET n = 0 WHERE TRUE" + opt,
			lostFilter},
		{"DELETE after a search column named key", pg, "exec", searched + "SET key DELETE FROM t WHERE TRUE" + opt,
			lostFilter},
		{"UPDATE after a cycle column quoted do", pg, "exec",
			searched + `SET s CYCLE n SET c USING "do" UPDATE t SET n = 0 WHERE TRUE` + opt, lostFilter},
		{"DELETE after a cycle column quoted for", pg, "exec",
			searched + `SET s CYCLE n SET c USING "for" DELETE FROM t WHERE TRUE` + opt, lostFilter},
		{"UPDATE after a search column quoted for", pg, "exec",
			searched + `SET "for" UPDATE t SET n = 0 WHERE TRUE` + opt, lostFilter},
		{"locking SELECT that keeps the keys", pg, "many", "SELECT id:int64 FROM t WHERE 1=1" + opt +
			" FOR NO KEY UPDATE", ""},

		{"all assignments optional", pg, "exec", "UPDATE t SET {?A: x = :x:int64,} {?B: y = :y:int64} WHERE id = :id:int64", badSetList},
		{"only assignment optional", pg, "exec", "UPDATE t SET {?A: x = :x:int64} WHERE id = :id:int64", badSetList},
		{"comma left behind", pg, "exec", "UPDATE t SET n = 1, {?A: x = :x:int64} WHERE id = :id:int64", badSetList},
		{"comma missing", pg, "exec", "UPDATE t SET n = 1 {?A: x = :x:int64} WHERE id = :id:int64", badSetList},
		{"block before without comma", pg, "exec", "UPDATE t SET {?A: x = :x:int64} n = 1 WHERE id = :id:int64", badSetList},
		{"block adds assignments inside one", pg, "exec", "UPDATE t SET n = 1 {?A: + :x:int64, y} = 2 WHERE id = :id:int64", badSetList},
		{"comma missing after another optional one", pg, "exec", "UPDATE t SET n = 1 {?A: , x = :x:int64} {?B: y = :y:int64} WHERE id = :id:int64", badSetList},
		{"upsert with optional SET", pg, "exec", "INSERT INTO t (id) VALUES (:id:int64) ON CONFLICT (id) DO UPDATE SET {?A: x = :x:int64}", badSetList},
		{"MySQL upsert with optional list", my, "exec", "INSERT INTO t (id) VALUES (:id:int64) ON DUPLICATE KEY UPDATE {?A: x = :x:int64}", badSetList},
		{"block after ends with its comma", pg, "exec", "UPDATE t SET n = 1 {?A: x = :x:int64,} WHERE id = :id:int64", badSetList},
		{"value in a block", pg, "exec", "UPDATE t SET n = {?A: :x:int64} WHERE id = :id:int64", badSetList},
		{"operand in a block", pg, "exec", "UPDATE t SET n = n + {?A: :x:int64} WHERE id = :id:int64", badSetList},
		{"target in a block", pg, "exec", "UPDATE t SET {?A: n} = 1 WHERE id = :id:int64", badSetList},
		{"comparisons chained by blocks", pg, "exec", "UPDATE t SET f = f {?A: = TRUE} {?B: = FALSE} WHERE id = :id:int64", badSetList},
		{"assignment after an optional WHERE", pg, "exec", "UPDATE t SET n = 1 {?A: WHERE x = 1} {?B: , y = 2}", badSetList},
		{"incomplete optional assignment", pg, "exec", "UPDATE t SET n = 1 {?A: , x =} WHERE id = :id:int64", badSetList},
		{"incomplete assignment after a continuation", pg, "exec", "UPDATE t SET n = n {?A: + 1, x} WHERE id = :id:int64", badSetList},
		{"SET check cannot be skipped", my, "exec", "UPDATE t SET {?A: n = 1} WHERE id = 1 /*! AND TRUE */", notAnalyzed},
		{"SET in a block", pg, "exec", "UPDATE t {?A: SET x = :x:int64} WHERE id = :id:int64", "the SET keyword of the UPDATE must be outside"},
		{"optional assignment after", pg, "exec", "UPDATE t SET n = 1 {?A: , x = :x:int64} {?B: , y = :y:int64} WHERE id = :id:int64", ""},
		{"optional continuation of an expression", pg, "exec", "UPDATE t SET n = n {?A: + :x:int64} WHERE id = :id:int64", ""},
		{"optional assignment before", pg, "exec", "UPDATE t SET {?A: x = :x:int64,} n = 1 WHERE id = :id:int64", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := genYAML(tc.dialect, guardStmt(tc.kind, "", tc.sql))
			if tc.want == "" {
				if err != nil {
					t.Fatalf("rejected: %v", err)
				}
				return
			}
			want, early := strings.CutPrefix(tc.want, refused)
			if err == nil || !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), "statement Q") {
				t.Fatalf("want error containing %q, got %v", tc.want, err)
			}
			// allow_unfiltered accepts a lost filter, never a SET list that is invalid or unchecked.
			_, err = genYAML(tc.dialect, guardStmt(tc.kind, "    allow_unfiltered: true\n", tc.sql))
			if early || tc.want == notAnalyzed || strings.Contains(tc.want, "SET ") {
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("allow_unfiltered: true: err = %v", err)
				}
			} else if err != nil {
				t.Fatalf("allow_unfiltered: true: err = %v", err)
			}
		})
	}
}

// The guard tracks no names: an alias of a composed query in one WITH query, or a name that a WITH query, a
// derived table or a join declares, neither stands for nor hides the qualifier of a write's own filter.
func TestUnfilteredWriteGuardScopesNames(t *testing.T) {
	t.Parallel()
	const composed = "(:q:sqlgen.Query)"
	for _, tc := range []struct{ name, sql, want string }{
		{"alias of a composed query in an earlier WITH query", `
WITH a AS (SELECT (SELECT c.n FROM Q AS c) AS m),
d AS (UPDATE s.carts c SET n = 0 FROM a o WHERE c.org = :org:int64 AND c.id = o.m)
SELECT 1 AS one:int32`, ""},
		{"alias of a composed query in a later WITH query", `
WITH d AS (DELETE FROM s.t c WHERE c.org = :org:int64 RETURNING c.id),
a AS (SELECT c.id FROM Q AS c)
SELECT 1 AS one:int32`, ""},
		{"alias in a data-modifying WITH query", `
WITH a AS NOT MATERIALIZED (INSERT INTO u (id) SELECT c.id FROM Q AS c RETURNING id)
DELETE FROM t c WHERE c.org = :org:int64`, ""},
		{"schema named like the table, before an INSERT", `
WITH d AS (UPDATE orders.orders SET status = 1 WHERE status = 0
  AND id IN (SELECT x.id FROM Q AS x) RETURNING id)
INSERT INTO orders.events (id) SELECT c.id FROM d c`, ""},
		{"alias of a composed query elsewhere, filter on the column set", `
WITH a AS (SELECT c.k FROM Q AS c)
UPDATE s.t c SET n = 0 WHERE c.n = :n:int64`, ""},
		{"the same name given to a table in the condition", `
WITH a AS (SELECT c.n FROM Q AS c)
DELETE FROM t WHERE t.k IN (SELECT c.k FROM v c)`, lostFilter},
		{"UPDATE after WITH queries with composed queries", `
WITH r AS (DELETE FROM s.r WHERE org = :org:int64 AND ref IN (SELECT x.ref FROM Q AS x) RETURNING id)
UPDATE s.coupons c SET n = 0 FROM r WHERE c.org = :org AND c.id = r.id`, ""},
		{"write after the WITH queries, filtered by the table's name", `
WITH a AS (SELECT id FROM Q AS x)
UPDATE carts SET n = 0 WHERE carts.org = :org:int64`, ""},
		{"alias of the statement after the WITH queries", `
WITH d AS (DELETE FROM t c WHERE c.org = :org:int64 RETURNING c.id)
INSERT INTO u (id) SELECT c.id FROM Q AS c`, ""},

		{"alias declared in the query of the write", `
DELETE FROM t USING Q AS c, w WHERE w.k = 1 AND t.c_id = c.id`, lostFilter},
		{"alias declared in an enclosing query", `
DELETE FROM t WHERE EXISTS (SELECT 1 FROM Q AS c WHERE EXISTS (SELECT 1 WHERE c.id = t.c_id))`, lostFilter},
		{"alias of the write's query, used in a subquery", `
DELETE FROM t USING Q AS c, w WHERE w.k = 1 AND t.k IN (SELECT c.id)`, lostFilter},
		{"alias used before its declaration", `
DELETE FROM t WHERE EXISTS (SELECT (SELECT c.id) FROM Q AS c)`, lostFilter},
		{"alias of a parenthesised join that starts with a subquery", `
DELETE FROM t USING ((SELECT 1 AS one) d JOIN Q AS c ON TRUE), w
WHERE w.k = 1 AND t.c_id = c.id`, lostFilter},
		{"alias of a join in parentheses", `
UPDATE t SET n = 0 FROM (v JOIN Q AS c ON TRUE), w WHERE w.k = 1 AND t.c_id = c.id`, lostFilter},
		{"output column of another WITH query", `
WITH a AS (SELECT :q:sqlgen.Query AS victim)
DELETE FROM t USING a WHERE a.k = 1 AND t.id = victim`, lostFilter},
		{"WITH query of the enclosing statement", `
WITH c AS (SELECT id FROM Q AS x),
d AS (DELETE FROM t USING w WHERE w.k = 1 AND t.c_id = c.id)
SELECT 1 AS one:int32`, lostFilter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			kind := "exec"
			if strings.Contains(tc.sql, ":int32") {
				kind = "many"
			}
			sql := strings.ReplaceAll(strings.TrimPrefix(tc.sql, "\n"), " Q ", " "+composed+" ")
			_, err := genYAML("postgres", guardStmt(kind, "", sql))
			switch {
			case tc.want == "" && err != nil:
				t.Fatal(err)
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
				t.Fatalf("want error containing %q, got %v", tc.want, err)
			}
		})
	}
}

// allow_unfiltered accepts a WHERE clause that is a block of its own, and SQL the analysis cannot read in a
// statement without blocks (whose SET lists, if any, are then valid as written).
func TestAllowUnfilteredAccepts(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ dialect, sql string }{
		{"postgres", "UPDATE t SET n = 1 {?A: WHERE id = :id:int64}"},
		{"mysql", "DELETE FROM t WHERE id IN (:q:sqlgen.Query) /*! AND TRUE */"},
	} {
		if _, err := genYAML(tc.dialect, guardStmt("exec", "    allow_unfiltered: true\n", tc.sql)); err != nil {
			t.Errorf("%s: %v", tc.sql, err)
		}
	}
}

func TestAllowUnfilteredMustBeNeeded(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ dialect, kind, sql string }{
		{"postgres", "exec", "DELETE FROM t WHERE org = :org:int64 {?A: AND x = :x:int64}"},
		{"postgres", "exec", "DELETE FROM t"},
		{"postgres", "exec", "INSERT INTO t (a) VALUES (:a:int64) {?A: ON CONFLICT DO NOTHING}"},
	} {
		_, err := genYAML(tc.dialect, guardStmt(tc.kind, "    allow_unfiltered: true\n", tc.sql))
		if err == nil || !strings.Contains(err.Error(), "allow_unfiltered: true is not needed") {
			t.Errorf("%s: err = %v", tc.sql, err)
		}
	}
}
