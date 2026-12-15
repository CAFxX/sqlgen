package gen

import (
	"errors"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/genrt"
)

// SlotColPreds (where condition columns go) sits at the end of the statement's own output column list,
// after any optional column, and is absent where a column cannot be added without changing the rows.
func TestColPredSlotPlacement(t *testing.T) {
	t.Parallel()
	const wc = ", CASE WHEN (x) THEN 1 ELSE 0 END AS _sqlgen_wc1 "
	cases := []struct {
		sql  string
		want string // "" when the statement must not have the slot
	}{
		{"SELECT id:int64, name:string FROM t WHERE id = :ID:int64", "SELECT id, name " + wc + "FROM t WHERE id = $1"},
		{"SELECT id:int64 FROM t ORDER BY id LIMIT 3", "SELECT id " + wc + "FROM t ORDER BY id LIMIT 3"},
		{"SELECT 1 AS one:int64", "SELECT 1 AS one" + wc},
		{"UPDATE t SET a = 1 WHERE id = :ID:int64 RETURNING id:int64, a:int64", "UPDATE t SET a = 1 WHERE id = $1 RETURNING id, a" + wc},
		{"INSERT INTO t (a) SELECT a FROM u RETURNING id:int64", "INSERT INTO t (a) SELECT a FROM u RETURNING id" + wc},
		{"WITH c AS (SELECT id FROM t UNION SELECT id FROM u) SELECT id:int64 FROM c", "WITH c AS (SELECT id FROM t UNION SELECT id FROM u) SELECT id " + wc + "FROM c"},
		{"SELECT id:int64 FROM t WHERE a IS DISTINCT FROM b", "SELECT id " + wc + "FROM t WHERE a IS DISTINCT FROM b"},
		{"SELECT DISTINCT id:int64 FROM t", ""},
		{"SELECT DISTINCT ON (a) id:int64 FROM t", ""},
		{"SELECT id:int64 FROM t UNION ALL SELECT id FROM u", ""},
		{"SELECT id:int64 FROM t EXCEPT SELECT id FROM u", ""},
	}
	for _, c := range cases {
		cs, err := compileStatement(1, StatementSpec{Name: "S", Kind: KindMany, SQL: c.sql}, stmtDialect{known: true, style: genrt.DialectDollar, family: "postgres"})
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		desc := buildRuntimeDescriptor(cs, &cs.Root)
		in := genrt.RenderInput{FlagMask: ^uint64(0), ColPreds: []genrt.ColPred{{SQL: "x"}}}
		got := genrt.BuildComposedSQL(desc, &in, genrt.DialectDollar)
		hasSlot := false
		for _, s := range desc.Slots {
			hasSlot = hasSlot || s.Kind == genrt.SlotColPreds
		}
		if c.want == "" {
			if hasSlot || strings.Contains(got, "_sqlgen_wc") {
				t.Errorf("%s: must not take a condition column:\n%s", c.sql, got)
			}
			continue
		}
		if got != c.want {
			t.Errorf("%s:\n got %q\nwant %q", c.sql, got, c.want)
		}
	}
	// after an optional output column
	cs, err := compileStatement(1, StatementSpec{Name: "S", Kind: KindMany, SQL: "SELECT id:int64 {?Named: , name:string} FROM t"}, stmtDialect{known: true, style: genrt.DialectDollar, family: "postgres"})
	if err != nil {
		t.Fatal(err)
	}
	var kinds []genrt.SlotKind
	for _, s := range cs.Root.Slots {
		kinds = append(kinds, s.Kind)
	}
	if len(kinds) < 2 || kinds[0] != genrt.SlotOptBlock || kinds[1] != genrt.SlotColPreds || !strings.HasPrefix(cs.Root.Segments[2], "FROM") {
		t.Fatalf("slots %v, segments %q", kinds, cs.Root.Segments)
	}
}

// On the MySQL flavor a gated main SELECT carries its gates in its own HAVING (no derived table, whose
// ORDER BY MariaDB and TiDB drop); where that is not possible an ordered statement is not applicable
// (sequential path) and an unordered one is wrapped.
func TestSelectGuardPlacement(t *testing.T) {
	t.Parallel()
	cases := []struct {
		sql  string
		want string // the operation's SQL contains it; "wrap": derived table; "seq": ErrWireNotApplicable
	}{
		{"SELECT id:int64 FROM t WHERE a = :A:int64 ORDER BY id DESC", "WHERE a = 7 HAVING @sqlgen_c1=1 ORDER BY id DESC;"},
		{"SELECT k:int64, SUM(v) AS s:int64 FROM t GROUP BY k HAVING SUM(v) > :A:int64 ORDER BY s", "GROUP BY k HAVING (@sqlgen_c1=1) AND (SUM(v) > 7 ) ORDER BY s;"},
		{"SELECT k:int64 FROM t GROUP BY k HAVING COUNT(*) > :A:int64", "HAVING (@sqlgen_c1=1) AND (COUNT(*) > 7) ;"},
		{"SELECT id:int64 FROM t WHERE t.limit = :A:int64 ORDER BY id LIMIT 3 FOR UPDATE", "WHERE t.limit = 7 HAVING @sqlgen_c1=1 ORDER BY id LIMIT 3 FOR UPDATE;"},
		{"SELECT id:int64 FROM t WHERE a = :A:int64 WINDOW w AS (ORDER BY id) ORDER BY id", "= 7 HAVING @sqlgen_c1=1 WINDOW w AS (ORDER BY id) ORDER BY id;"},
		{"SELECT COUNT(*) AS n:int64 FROM t WHERE a = :A:int64", "FROM t WHERE a = 7 HAVING @sqlgen_c1=1 ;"},
		{"SELECT :A:int64 AS one:int64", "SELECT 7 AS one HAVING @sqlgen_c1=1 ;"},
		{"SELECT id:int64 FROM (SELECT id FROM u ORDER BY id LIMIT 2) AS x WHERE id > :A:int64 ORDER BY id", "WHERE id > 7 HAVING @sqlgen_c1=1 ORDER BY id;"},
		{"SELECT id:int64 FROM t WHERE a = :A:int64 UNION SELECT id FROM u", "wrap"},
		{"SELECT id:int64 FROM t WHERE a = :A:int64 {?Lim: LIMIT 3}", "wrap"},
		{"SELECT id:int64 FROM t WHERE a = :A:int64 UNION SELECT id FROM u ORDER BY id", "seq"},
		{"SELECT id:int64 FROM t WHERE a = :A:int64 {?Ord: ORDER BY id}", "seq"},
		{"SELECT k:int64 FROM t GROUP BY k {?H: HAVING COUNT(*) > 1} ORDER BY k LIMIT :A:int64", "seq"},
		{"SELECT id:int64 FROM t WHERE offset > :A:int64", "wrap"},
		{"SELECT id:int64 FROM t WHERE a = :A:int64 ORDER BY id OFFSET 2 ROWS", "= 7 HAVING @sqlgen_c1=1 ORDER BY id OFFSET 2 ROWS;"},
		{"SELECT id:int64 FROM t WHERE a = :A:int64 OFFSET 2 ROWS", "wrap"},
	}
	for _, c := range cases {
		cs, err := compileStatement(1, StatementSpec{Name: "S", Kind: KindMany, SQL: c.sql}, stmtDialect{known: true, style: genrt.DialectQuestion, family: "mysql"})
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		desc := buildRuntimeDescriptor(cs, &cs.Root)
		ops := []genrt.PipelineOp{{Desc: desc, HasResultCols: true, Args: []any{int64(7)},
			Input:      genrt.RenderInput{BranchGates: []genrt.BranchGate{{CondID: 1, WantTrue: true}}},
			Decorators: genrt.OpDecorators{AssertRows: -1}}}
		_, err = genrt.RenderMySQLBatch(ops, genrt.MySQLRenderOptions{Flavor: &genrt.MySQLFlavor{}})
		switch c.want {
		case "seq":
			if !errors.Is(err, genrt.ErrWireNotApplicable) {
				t.Errorf("%s: err = %v, want ErrWireNotApplicable", c.sql, err)
			}
			continue
		case "wrap":
			if err != nil || !strings.Contains(ops[0].SQL, ") AS _sqlgen_if WHERE @sqlgen_c1=1") {
				t.Errorf("%s: want a derived table, got %v:\n%s", c.sql, err, ops[0].SQL)
			}
			continue
		}
		if err != nil || !strings.Contains(ops[0].SQL, c.want) || strings.Contains(ops[0].SQL, "_sqlgen_if") {
			t.Errorf("%s: err %v\n got %s\nwant it to contain %q", c.sql, err, ops[0].SQL, c.want)
		}
	}
}

// The gates of a write go where they keep its meaning (genrt.Ungatable): in an UPDATE's or DELETE's WHERE,
// before ORDER BY, LIMIT and RETURNING; around the one VALUES row list of an INSERT (INSERT ... SELECT <row>
// ... WHERE <gates>), not into the VALUES() of ON DUPLICATE KEY UPDATE. A statement without such a place is
// classified so, and gated (in an If arm, or after an assertion on the MySQL flavor) it runs sequentially:
// never ungated.
func TestWriteGatePlacement(t *testing.T) {
	t.Parallel()
	const (
		my  = "mysql"
		pg  = "postgres"
		pgc = "current_setting('sqlgen.c1', true) = 'true'"
		// what the gated form of a one-row INSERT reads its row from
		dual = " FROM (SELECT 1) AS _sqlgen_dual WHERE "
	)
	ok := genrt.GateOK
	cases := []struct {
		dialect, sql string
		shape        genrt.Ungatable
		want         string // the gated SQL contains it (GateOK only)
	}{
		{my, "UPDATE t SET n = n + 1 LIMIT 1", ok, "UPDATE t SET n = n + 1 WHERE @sqlgen_c1=1 LIMIT 1;"},
		{my, "DELETE FROM t ORDER BY id LIMIT 1", ok, "DELETE FROM t WHERE @sqlgen_c1=1 ORDER BY id LIMIT 1;"},
		{my, "UPDATE t SET n = 1 WHERE id >= :A:int64 OR id = 3 ORDER BY id DESC LIMIT 1", ok,
			"UPDATE t SET n = 1 WHERE (@sqlgen_c1=1) AND (id >= 7 OR id = 3) ORDER BY id DESC LIMIT 1;"},
		{my, "DELETE FROM t WHERE id >= :A:int64 LIMIT 1", ok,
			"DELETE FROM t WHERE (@sqlgen_c1=1) AND (id >= 7) LIMIT 1;"},
		{my, "UPDATE t SET n = 1 -- why\nLIMIT 1", ok, "UPDATE t SET n = 1 -- why\n WHERE @sqlgen_c1=1 LIMIT 1;"},
		{my, "UPDATE t SET n = 1 -- why", ok, "UPDATE t SET n = 1 -- why\n WHERE @sqlgen_c1=1;"},
		{my, "UPDATE t SET t.limit = 1 WHERE t.order = :A:int64", ok, "WHERE (@sqlgen_c1=1) AND (t.order = 7);"},
		{my, "UPDATE t a JOIN u b ON b.id = a.id SET a.n = b.n WHERE a.id = :A:int64", ok,
			"SET a.n = b.n WHERE (@sqlgen_c1=1) AND (a.id = 7);"},
		{my, "WITH x AS (SELECT :A:int64 AS id) UPDATE t SET n = 1 WHERE id IN (SELECT id FROM x)", ok,
			"WHERE (@sqlgen_c1=1) AND (id IN (SELECT id FROM x));"},
		{my, "INSERT INTO t (id, n) VALUES (:A:int64, 5) ON DUPLICATE KEY UPDATE n = VALUES(n) + 1", ok,
			"INSERT INTO t (id, n) SELECT 7, 5" + dual + "@sqlgen_c1=1 ON DUPLICATE KEY UPDATE n = VALUES(n) + 1;"},
		{my, "INSERT IGNORE INTO t (id) VALUES (:A:int64)", ok,
			"INSERT IGNORE INTO t (id) SELECT 7" + dual + "@sqlgen_c1=1;"},
		{my, "SELECT replace(name, 'a', 'b') AS r:string FROM t WHERE id = :A:int64", ok, "HAVING @sqlgen_c1=1"},
		{my, "INSERT INTO t (id, n) VALUES (:A:int64, 5) AS new ON DUPLICATE KEY UPDATE n = new.n + 1",
			genrt.UngatableInsertTail, ""},
		{my, "INSERT INTO t (id, n) VALUES (:A:int64, 5) {?U: ON DUPLICATE KEY UPDATE n = 1}",
			genrt.UngatableInsertTail, ""},
		{my, "INSERT INTO t (id, n) VALUES (1, 2), (:A:int64, 4) ON DUPLICATE KEY UPDATE n = VALUES(n)",
			genrt.UngatableInsertRows, ""},
		{my, "INSERT INTO t SET id = :A:int64", genrt.UngatableInsertRows, ""},
		{my, "INSERT INTO t (id) SELECT id FROM u WHERE id = :A:int64", genrt.UngatableInsertRows, ""},
		{my, "INSERT INTO t (id, n) VALUES (:A:int64, DEFAULT)", genrt.UngatableInsertValue, ""},
		// a VALUES that is not the row list: of a query, or the function of ON DUPLICATE KEY UPDATE
		{my, "INSERT INTO t (id, n) SELECT id, n FROM u WHERE id = :A:int64 ON DUPLICATE KEY UPDATE n = VALUES(n)",
			genrt.UngatableInsertRows, ""},
		{my, "INSERT INTO t SET id = :A:int64 ON DUPLICATE KEY UPDATE n = VALUES(n)", genrt.UngatableInsertRows, ""},
		{my, "INSERT INTO t (id) SELECT id FROM u UNION VALUES (:A:int64)", genrt.UngatableInsertRows, ""},
		// @limit, a$order: names, not clauses
		{my, "UPDATE t SET n = @limit WHERE id = :A:int64", ok,
			"UPDATE t SET n = @limit WHERE (@sqlgen_c1=1) AND (id = 7);"},
		{my, "DELETE FROM t WHERE id = @order", ok, "DELETE FROM t WHERE (@sqlgen_c1=1) AND (id = @order);"},
		{my, "UPDATE t SET n = @where", ok, "UPDATE t SET n = @where WHERE @sqlgen_c1=1;"},
		// the verb is the first word after a WITH list: any other first word has no place for gates
		{my, "CREATE TABLE x AS SELECT id FROM t WHERE id = :A:int64", genrt.UngatableStatement, ""},
		{my, "GRANT UPDATE ON t TO u", genrt.UngatableStatement, ""},
		{my, "WITH c AS (SELECT 1) REPLACE INTO t SELECT * FROM c", genrt.UngatableStatement, ""},
		// MySQL's VALUE spells the row list too; VALUES ROW(...) is not one the runtime gates
		{my, "INSERT INTO t (id, n) VALUE (:A:int64, 6) ON DUPLICATE KEY UPDATE n = VALUES(n)", ok,
			"INSERT INTO t (id, n) SELECT 7, 6" + dual + "@sqlgen_c1=1 ON DUPLICATE KEY UPDATE n = VALUES(n);"},
		{my, "INSERT INTO t (id, n) VALUES ROW(:A:int64, 6)", genrt.UngatableInsertRows, ""},
		// an executable comment hides SQL from the placement; an optimizer hint does not
		{my, "UPDATE t SET n = 1 WHERE id >= :A:int64 /*!80000 LIMIT 1 */", genrt.UngatableExecutableComment, ""},
		{my, "INSERT INTO t (id, n) VALUES (:A:int64, 5) /*!80019 AS new */ ON DUPLICATE KEY UPDATE n = n + 1",
			genrt.UngatableExecutableComment, ""},
		{my, "UPDATE /*+ NO_INDEX_MERGE(t) */ t SET n = 1 WHERE id = :A:int64", ok,
			"WHERE (@sqlgen_c1=1) AND (id = 7);"},
		{my, "SELECT n INTO @v FROM t WHERE id = :A:int64", genrt.UngatableSelectInto, ""},
		// a MySQL VALUES item may name a column of the row, which a SELECT cannot
		{my, "INSERT INTO t (id, n) VALUES (:A:int64, id * 2)", genrt.UngatableInsertValue, ""},
		{my, "INSERT INTO t (id, n) VALUES (:A:int64, `id` + 1)", genrt.UngatableInsertValue, ""},
		{my, "INSERT INTO t (id, n) VALUES (:A:int64, DEFAULT(n))", genrt.UngatableInsertValue, ""},
		{my, "INSERT INTO t (id, n) VALUES :rows:[]R(A:int64, id * 2)", genrt.UngatableInsertValue, ""},
		{my, "INSERT INTO t (id, n) VALUES (:A:int64, CASE WHEN @v IS NULL THEN _utf8mb4'x' ELSE X'1F' END)", ok,
			"SELECT 7, CASE WHEN @v IS NULL THEN _utf8mb4'x' ELSE X'1F' END" + dual},
		{my, "INSERT INTO t (id, n) VALUES (:A:int64, (SELECT max(n) FROM u WHERE u.id = id))", ok, ""},
		{my, "INSERT INTO t (id, n) VALUES (:A:int64, NOW() + INTERVAL 1 DAY)", ok, ""},
		{my, "INSERT INTO t (id, n) VALUES (:A:int64, 5)ON DUPLICATE KEY UPDATE n = 1", ok,
			"=1 ON DUPLICATE KEY UPDATE n = 1;"},
		{my, "INSERT INTO t (id, n) VALUES (:A:int64, /*d*/ DEFAULT)", genrt.UngatableInsertValue, ""},
		{pg, "INSERT INTO t (id, n) VALUES (:A:int64, /*d*/ DEFAULT)", genrt.UngatableInsertValue, ""},
		// multi-row values the CTE would type as text
		{pg, "INSERT INTO t (id, n) VALUES :rows:[]R(A:int64, /*c*/ NULL)", genrt.UngatableInsertValue, ""},
		{pg, "INSERT INTO t (id, n) VALUES :rows:[]R(A:int64, E'x')", genrt.UngatableInsertValue, ""},
		{pg, "INSERT INTO t (id, n) VALUES :rows:[]R(A:int64, $$x$$)", genrt.UngatableInsertValue, ""},
		{pg, "INSERT INTO t (id, n) VALUES :rows:[]R(A:int64, n + 1)", ok, ""},
		{my, "REPLACE INTO t (id, n) VALUES (:A:int64, 99)", genrt.UngatableStatement, ""},
		{my, "/* first */ REPLACE t SET id = :A:int64", genrt.UngatableStatement, ""},
		{my, "REPLACE INTO t (id, n) SELECT id, n FROM u WHERE id = :A:int64", genrt.UngatableStatement, ""},
		{my, "CALL p(:A:int64)", genrt.UngatableStatement, ""},
		{my, "UPDATE t SET n = 1 {?W: WHERE id = :A:int64}", genrt.UngatableClauseInBlock, ""},
		{my, "DELETE FROM t WHERE id > :A:int64 {?L: LIMIT 1}", genrt.UngatableClauseInBlock, ""},
		{my, "UPDATE t SET n = 1 WHERE id > :A:int64 {?O: ORDER BY id}", genrt.UngatableClauseInBlock, ""},
		{pg, "UPDATE t SET n = 1 WHERE id = :A:int64 RETURNING id:int64", ok,
			"WHERE (" + pgc + ") AND (id = $1) RETURNING id"},
		{pg, "DELETE FROM t USING u WHERE u.id = t.id AND u.k = :A:int64", ok,
			"WHERE (" + pgc + ") AND (u.id = t.id AND u.k = $1)"},
		{pg, "INSERT INTO t AS g (id) VALUES (:A:int64) ON CONFLICT (id) DO UPDATE SET n = g.n + 1 WHERE g.n < 9", ok,
			"INSERT INTO t AS g (id) SELECT $1" + dual + pgc +
				" ON CONFLICT (id) DO UPDATE SET n = g.n + 1 WHERE g.n < 9"},
		{pg, "WITH merge AS (SELECT 1 AS id) SELECT id:int64 FROM merge", ok, ") AS _sqlgen_if WHERE " + pgc},
		{pg, "MERGE INTO t USING (SELECT :A:int64 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET n = 1",
			genrt.UngatableStatement, ""},
		{pg, "UPSERT INTO t (id) VALUES (:A:int64)", genrt.UngatableStatement, ""},
		{pg, "TRUNCATE t", genrt.UngatableStatement, ""},
		{pg, "INSERT INTO t DEFAULT VALUES", genrt.UngatableInsertRows, ""},
		{pg, "SELECT id INTO TEMP x FROM t WHERE id = :A:int64", genrt.UngatableSelectInto, ""},
		{pg, "INSERT INTO t (id, n) OVERRIDING USER VALUE VALUES (:A:int64, 9)", ok,
			"INSERT INTO t (id, n) OVERRIDING USER VALUE SELECT $1, 9" + dual + pgc},
		{pg, "INSERT INTO t (id) SELECT id FROM u UNION ALL VALUES (:A:int64)", genrt.UngatableInsertRows, ""},
		{pg, "INSERT INTO t (id) TABLE u", genrt.UngatableInsertRows, ""},
		{pg, "CREATE TABLE x AS SELECT id FROM t WHERE id = :A:int64", genrt.UngatableStatement, ""},
		{pg, "EXPLAIN SELECT id FROM t WHERE id = :A:int64", genrt.UngatableStatement, ""},
		{pg, "WITH RECURSIVE r (n) AS NOT MATERIALIZED (SELECT 1) UPDATE t SET n = 1 FROM r WHERE t.id = r.n", ok,
			"WHERE (" + pgc + ") AND (t.id = r.n)"},
		{pg, "WITH d AS (DELETE FROM t WHERE id = :A:int64 RETURNING id) SELECT id:int64 FROM d",
			genrt.UngatableDataModCTE, ""},
	}
	// An INSERT is gated only when its rows are exactly one VALUES list: any query as the row source (a set
	// operator, parentheses, WITH, TABLE) is not, on every dialect; a set operator inside a value's subquery is.
	for _, d := range []string{my, pg} {
		for _, sql := range []string{
			"INSERT INTO t (id, n) (SELECT id + 10, n FROM u WHERE id = :A:int64) UNION ALL VALUES (:A + 20, 9)",
			"INSERT INTO t (id, n) SELECT id, n FROM u WHERE id = :A:int64 UNION ALL VALUES (:A + 20, 9)",
			"INSERT INTO t (id, n) SELECT id, n FROM u WHERE id = :A:int64 INTERSECT SELECT 1, 2",
			"INSERT INTO t (id, n) SELECT id, n FROM u WHERE id = :A:int64 EXCEPT VALUES (1, 2)",
			"INSERT INTO t (id, n) (VALUES (:A:int64, 9))",
			"INSERT INTO t (id, n) (( /* c */ (SELECT id, n FROM u WHERE id = :A:int64)))",
			"INSERT INTO t (id, n) (WITH s AS (SELECT 1 AS v) SELECT v + :A:int64, 9 FROM s)",
			"INSERT INTO t (id, n) WITH s AS (SELECT :A:int64 AS v) SELECT v, 9 FROM s",
			"INSERT INTO t (id, n) (TABLE u) UNION ALL VALUES (:A:int64, 9)",
			"INSERT INTO t (id, n) (SELECT id, n FROM u) ON DUPLICATE KEY UPDATE n = VALUES(n) + :A:int64",
		} {
			cases = append(cases, struct {
				dialect, sql string
				shape        genrt.Ungatable
				want         string
			}{d, sql, genrt.UngatableInsertRows, ""})
		}
		cases = append(cases, struct {
			dialect, sql string
			shape        genrt.Ungatable
			want         string
		}{d, "INSERT INTO t (id, n) VALUES ((SELECT max(id) FROM " +
			"(SELECT id FROM u UNION ALL SELECT :A:int64) AS x), 9)", ok, ""})
	}
	gates := []genrt.BranchGate{{CondID: 1, WantTrue: true}}
	mysqlFlavor := genrt.MySQLRenderOptions{Flavor: &genrt.MySQLFlavor{}}
	for _, c := range cases {
		kind := KindExec
		if strings.Contains(c.sql, ":int64 FROM") || strings.Contains(c.sql, ":string FROM") ||
			strings.HasSuffix(c.sql, "RETURNING id:int64") {
			kind = KindMany
		}
		sd := stmtDialect{known: true, style: genrt.DialectQuestion, family: "mysql"}
		if c.dialect == pg {
			sd = stmtDialect{known: true, style: genrt.DialectDollar, family: "postgres"}
		}
		cs, err := compileStatement(1, StatementSpec{Name: "S", Kind: kind, SQL: c.sql}, sd)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		cs.Dollar = c.dialect == pg
		desc := blockDescriptor(cs, &cs.Root, true)
		if desc.Ungatable != c.shape {
			t.Errorf("%s: shape %q, want %q", c.sql, desc.Ungatable, c.shape)
			continue
		}
		var args []any
		for _, sl := range desc.Slots {
			if sl.Kind == genrt.SlotScalar {
				args = append(args, int64(7))
			}
		}
		op := genrt.PipelineOp{Desc: desc, HasResultCols: kind == KindMany, Args: args,
			Input: genrt.RenderInput{BranchGates: gates}, Decorators: genrt.OpDecorators{AssertRows: -1}}
		var sql string
		switch {
		case c.dialect == my && c.shape != ok:
			_, err = genrt.RenderMySQLBatch([]genrt.PipelineOp{op}, mysqlFlavor)
			if !errors.Is(err, genrt.ErrWireNotApplicable) || !strings.Contains(err.Error(), c.shape.String()) {
				t.Errorf("%s: err = %v, want the statement fallback for %q", c.sql, err, c.shape)
			}
			// after an assertion the MySQL flavor gates every statement: the same fallback
			assertion := genrt.PipelineOp{Desc: desc, Args: args, Decorators: genrt.OpDecorators{AssertRows: 1}}
			ungated := op
			ungated.Input = genrt.RenderInput{}
			_, err = genrt.RenderMySQLBatch([]genrt.PipelineOp{assertion, ungated}, mysqlFlavor)
			if !errors.Is(err, genrt.ErrWireNotApplicable) {
				t.Errorf("%s after an assertion: err = %v, want the statement fallback", c.sql, err)
			}
			continue
		case c.dialect == my:
			ops := []genrt.PipelineOp{op}
			_, err = genrt.RenderMySQLBatch(ops, mysqlFlavor)
			sql = ops[0].SQL
			// (an INSERT also reads the gate to keep LAST_INSERT_ID: "IF((@sqlgen_c1=1) AND @sqlgen_lid<>0, ...")
			gateCount := strings.Count(sql, "@sqlgen_c1=1") - strings.Count(sql, "(@sqlgen_c1=1) AND @sqlgen_lid")
			if err != nil || gateCount != 1 {
				t.Errorf("%s: err %v, want the gate written once:\n%s", c.sql, err, sql)
				continue
			}
		case c.shape != ok:
			continue // the $N flavor's fallback is decided per batch (renderPipelineBatch), from the same shape
		default:
			sql = genrt.BuildComposedSQL(desc, &op.Input, genrt.DialectDollar)
			if strings.Count(sql, pgc) != 1 {
				t.Errorf("%s: want the gate written once:\n%s", c.sql, sql)
				continue
			}
		}
		if !strings.Contains(sql, c.want) {
			t.Errorf("%s:\n got %s\nwant it to contain %q", c.sql, sql, c.want)
		}
	}
}

// Every gate shape has the name the generated code writes it with: a shape left out would be written as GateOK.
func TestUngatableNamesAreComplete(t *testing.T) {
	t.Parallel()
	n := 0
	for u := genrt.GateOK + 1; !strings.HasPrefix(u.String(), "ungatable("); u++ {
		if n++; !strings.HasPrefix(ungatableNames[u], "genrt.Ungatable") {
			t.Errorf("shape %d (%s): name %q", u, u, ungatableNames[u])
		}
	}
	if n != len(ungatableNames) {
		t.Errorf("%d shapes, %d names", n, len(ungatableNames))
	}
}
