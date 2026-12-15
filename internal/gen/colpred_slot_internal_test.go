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

// The gates of a write go where they keep its meaning (genrt.Ungatable): in an UPDATE's or DELETE's WHERE, before
// ORDER BY, LIMIT and RETURNING; around the one VALUES row list of an INSERT (INSERT ... SELECT <row> ... WHERE
// <gates>), not into the VALUES() of ON DUPLICATE KEY UPDATE. A statement without such a place is classified so,
// and gated (in an If arm, or after an assertion on the MySQL flavor) it runs sequentially: never ungated.
func TestWriteGatePlacement(t *testing.T) {
	t.Parallel()
	const (
		my = "mysql"
		pg = "postgres"
	)
	cases := []struct {
		dialect, sql string
		shape        genrt.Ungatable
		want         string // the gated SQL contains it (GateOK only; "" checks only that the gates are written once)
	}{
		{my, "UPDATE t SET n = n + 1 LIMIT 1", genrt.GateOK, "UPDATE t SET n = n + 1 WHERE @sqlgen_c1=1 LIMIT 1;"},
		{my, "DELETE FROM t ORDER BY id LIMIT 1", genrt.GateOK, "DELETE FROM t WHERE @sqlgen_c1=1 ORDER BY id LIMIT 1;"},
		{my, "UPDATE t SET n = 1 WHERE id >= :A:int64 OR id = 3 ORDER BY id DESC LIMIT 1", genrt.GateOK,
			"UPDATE t SET n = 1 WHERE (@sqlgen_c1=1) AND (id >= 7 OR id = 3) ORDER BY id DESC LIMIT 1;"},
		{my, "DELETE FROM t WHERE id >= :A:int64 LIMIT 1", genrt.GateOK, "DELETE FROM t WHERE (@sqlgen_c1=1) AND (id >= 7) LIMIT 1;"},
		{my, "UPDATE t SET n = 1 -- why\nLIMIT 1", genrt.GateOK, "UPDATE t SET n = 1 -- why\n WHERE @sqlgen_c1=1 LIMIT 1;"},
		{my, "UPDATE t SET n = 1 -- why", genrt.GateOK, "UPDATE t SET n = 1 -- why\n WHERE @sqlgen_c1=1;"},
		{my, "UPDATE t SET t.limit = 1 WHERE t.order = :A:int64", genrt.GateOK, "WHERE (@sqlgen_c1=1) AND (t.order = 7);"},
		{my, "UPDATE t a JOIN u b ON b.id = a.id SET a.n = b.n WHERE a.id = :A:int64", genrt.GateOK, "SET a.n = b.n WHERE (@sqlgen_c1=1) AND (a.id = 7);"},
		{my, "WITH x AS (SELECT :A:int64 AS id) UPDATE t SET n = 1 WHERE id IN (SELECT id FROM x)", genrt.GateOK, "WHERE (@sqlgen_c1=1) AND (id IN (SELECT id FROM x));"},
		{my, "INSERT INTO t (id, n) VALUES (:A:int64, 5) ON DUPLICATE KEY UPDATE n = VALUES(n) + 1", genrt.GateOK,
			"INSERT INTO t (id, n) SELECT 7, 5 FROM (SELECT 1) AS _sqlgen_dual WHERE @sqlgen_c1=1 ON DUPLICATE KEY UPDATE n = VALUES(n) + 1;"},
		{my, "INSERT IGNORE INTO t (id) VALUES (:A:int64)", genrt.GateOK, "INSERT IGNORE INTO t (id) SELECT 7 FROM (SELECT 1) AS _sqlgen_dual WHERE @sqlgen_c1=1;"},
		{my, "SELECT replace(name, 'a', 'b') AS r:string FROM t WHERE id = :A:int64", genrt.GateOK, "HAVING @sqlgen_c1=1"},
		{my, "INSERT INTO t (id, n) VALUES (:A:int64, 5) AS new ON DUPLICATE KEY UPDATE n = new.n + 1", genrt.UngatableInsertTail, ""},
		{my, "INSERT INTO t (id, n) VALUES (:A:int64, 5) {?U: ON DUPLICATE KEY UPDATE n = 1}", genrt.UngatableInsertTail, ""},
		{my, "INSERT INTO t (id, n) VALUES (1, 2), (:A:int64, 4) ON DUPLICATE KEY UPDATE n = VALUES(n)", genrt.UngatableInsertRows, ""},
		{my, "INSERT INTO t SET id = :A:int64", genrt.UngatableInsertRows, ""},
		{my, "INSERT INTO t (id) SELECT id FROM u WHERE id = :A:int64", genrt.UngatableInsertRows, ""},
		{my, "INSERT INTO t (id, n) VALUES (:A:int64, DEFAULT)", genrt.UngatableInsertValue, ""},
		{my, "REPLACE INTO t (id, n) VALUES (:A:int64, 99)", genrt.UngatableStatement, ""},
		{my, "/* first */ REPLACE t SET id = :A:int64", genrt.UngatableStatement, ""},
		{my, "REPLACE INTO t (id, n) SELECT id, n FROM u WHERE id = :A:int64", genrt.UngatableStatement, ""},
		{my, "CALL p(:A:int64)", genrt.UngatableStatement, ""},
		{my, "UPDATE t SET n = 1 {?W: WHERE id = :A:int64}", genrt.UngatableClauseInBlock, ""},
		{my, "DELETE FROM t WHERE id > :A:int64 {?L: LIMIT 1}", genrt.UngatableClauseInBlock, ""},
		{my, "UPDATE t SET n = 1 WHERE id > :A:int64 {?O: ORDER BY id}", genrt.UngatableClauseInBlock, ""},
		{pg, "UPDATE t SET n = 1 WHERE id = :A:int64 RETURNING id:int64", genrt.GateOK, "WHERE (current_setting('sqlgen.c1', true) = 'true') AND (id = $1) RETURNING id"},
		{pg, "DELETE FROM t USING u WHERE u.id = t.id AND u.k = :A:int64", genrt.GateOK, "WHERE (current_setting('sqlgen.c1', true) = 'true') AND (u.id = t.id AND u.k = $1)"},
		{pg, "INSERT INTO t AS g (id) VALUES (:A:int64) ON CONFLICT (id) DO UPDATE SET n = g.n + 1 WHERE g.n < 9", genrt.GateOK,
			"INSERT INTO t AS g (id) SELECT $1 FROM (SELECT 1) AS _sqlgen_dual WHERE current_setting('sqlgen.c1', true) = 'true' ON CONFLICT (id) DO UPDATE SET n = g.n + 1 WHERE g.n < 9"},
		{pg, "WITH merge AS (SELECT 1 AS id) SELECT id:int64 FROM merge", genrt.GateOK, ") AS _sqlgen_if WHERE current_setting('sqlgen.c1', true) = 'true'"},
		{pg, "MERGE INTO t USING (SELECT :A:int64 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET n = 1", genrt.UngatableStatement, ""},
		{pg, "UPSERT INTO t (id) VALUES (:A:int64)", genrt.UngatableStatement, ""},
		{pg, "TRUNCATE t", genrt.UngatableStatement, ""},
		{pg, "INSERT INTO t DEFAULT VALUES", genrt.UngatableInsertRows, ""},
		{pg, "WITH d AS (DELETE FROM t WHERE id = :A:int64 RETURNING id) SELECT id:int64 FROM d", genrt.UngatableDataModCTE, ""},
	}
	gates := []genrt.BranchGate{{CondID: 1, WantTrue: true}}
	for _, c := range cases {
		kind := KindExec
		if strings.Contains(c.sql, ":int64 FROM") || strings.Contains(c.sql, ":string FROM") || strings.Contains(c.sql, "id:int64\n") || strings.HasSuffix(c.sql, "RETURNING id:int64") {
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
			t.Errorf("%s: shape %v (%q), want %v", c.sql, desc.Ungatable, desc.Ungatable, c.shape)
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
		if c.dialect == my {
			ops := []genrt.PipelineOp{op}
			_, err = genrt.RenderMySQLBatch(ops, genrt.MySQLRenderOptions{Flavor: &genrt.MySQLFlavor{}})
			sql = ops[0].SQL
			if c.shape != genrt.GateOK {
				if !errors.Is(err, genrt.ErrWireNotApplicable) || !strings.Contains(err.Error(), c.shape.String()) {
					t.Errorf("%s: err = %v, want the statement fallback for %q", c.sql, err, c.shape)
				}
				// after an assertion the MySQL flavor gates every statement: the same fallback
				assertion := genrt.PipelineOp{Desc: desc, Args: args, Decorators: genrt.OpDecorators{AssertRows: 1}}
				ungated := op
				ungated.Input = genrt.RenderInput{}
				if _, err := genrt.RenderMySQLBatch([]genrt.PipelineOp{assertion, ungated}, genrt.MySQLRenderOptions{Flavor: &genrt.MySQLFlavor{}}); !errors.Is(err, genrt.ErrWireNotApplicable) {
					t.Errorf("%s after an assertion: err = %v, want the statement fallback", c.sql, err)
				}
				continue
			}
			// (an INSERT also reads the gate to keep LAST_INSERT_ID: "IF((@sqlgen_c1=1) AND @sqlgen_lid<>0, ...")
			if err != nil || strings.Count(sql, "@sqlgen_c1=1")-strings.Count(sql, "(@sqlgen_c1=1) AND @sqlgen_lid") != 1 {
				t.Errorf("%s: err %v, want the gate written once:\n%s", c.sql, err, sql)
				continue
			}
		} else {
			if c.shape != genrt.GateOK {
				continue // the $N flavor's fallback is decided per batch (renderPipelineBatch), from the same shape
			}
			in := op.Input
			sql = genrt.BuildComposedSQL(desc, &in, genrt.DialectDollar)
			if strings.Count(sql, "current_setting('sqlgen.c1', true)") != 1 {
				t.Errorf("%s: want the gate written once:\n%s", c.sql, sql)
				continue
			}
		}
		if !strings.Contains(sql, c.want) {
			t.Errorf("%s:\n got %s\nwant it to contain %q", c.sql, sql, c.want)
		}
	}
}
