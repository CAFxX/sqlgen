package rt

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// fakeDescriber stands for a wire.ParamDescriber: it names the parameters of a statement t1, t2, ... (by
// the highest $N in its text), or gives n copies of name when n is set, and records the statements.
type fakeDescriber struct {
	n     int
	name  string
	err   error
	short bool // answer one statement too few
	calls int
	sqls  []string
}

var dollarRe = regexp.MustCompile(`\$(\d+)`)

func (d *fakeDescriber) DescribeParams(_ context.Context, sqls []string) ([][]string, error) {
	d.calls++
	d.sqls = append(d.sqls, sqls...)
	if d.err != nil {
		return nil, d.err
	}
	out := make([][]string, len(sqls))
	for i, s := range sqls {
		n := d.n
		if n == 0 {
			for _, m := range dollarRe.FindAllStringSubmatch(s, -1) {
				k, _ := strconv.Atoi(m[1])
				n = max(n, k)
			}
		}
		for k := 1; k <= n; k++ {
			if d.n > 0 {
				out[i] = append(out[i], d.name)
			} else {
				out[i] = append(out[i], "t"+strconv.Itoa(k))
			}
		}
	}
	if d.short {
		out = out[1:]
	}
	return out, nil
}

var (
	ptGates     = []BranchGate{{CondID: 1, WantTrue: true}}
	ptGate      = "current_setting('sqlgen.c1', true) = 'true'"
	ptSingleIns = &QueryDescriptor{StmtVerb: VerbInsert,
		Segments: []string{"INSERT INTO t (id, name) ", "", ", ", "", ""},
		Slots:    []Slot{{Kind: SlotInsertValuesOpen}, {Kind: SlotScalar}, {Kind: SlotScalar}, {Kind: SlotInsertValuesClose}}}
	// rows, then a scalar after them
	ptTupleIns = &QueryDescriptor{StmtVerb: VerbInsert, NumTuples: 1,
		Segments: []string{"INSERT INTO t (id, name) ", "", "", " ON CONFLICT (id) DO UPDATE SET name = ", ""},
		Slots: []Slot{{Kind: SlotInsertTupleValuesOpen},
			{Kind: SlotTupleSlice, Tuple: &TupleDescriptor{Segments: []string{"", ", ", ""}, NumFields: 2}},
			{Kind: SlotInsertTupleValuesClose}, {Kind: SlotScalar}}}
)

func ptRender(t *testing.T, d paramDescriber, cache *StmtCache, ops ...PipelineOp) ([]PipelineOp, error) {
	t.Helper()
	err := renderPipelineBatch(context.Background(), d, DialectDollar, cache, nil, ops)
	return ops, err
}

func ptRows(n int, gated bool) PipelineOp {
	op := PipelineOp{Desc: ptTupleIns, Input: RenderInput{TupleLens: []int{n}}, Decorators: OpDecorators{AssertRows: -1}}
	if gated {
		op.Input.BranchGates = ptGates
	}
	for i := range n {
		op.Args = append(op.Args, i, "x")
	}
	op.Args = append(op.Args, "y")
	return op
}

// A gated one-row INSERT is sent as INSERT ... SELECT, whose untyped values the server types by their
// target columns, as in VALUES: no cast, no describe. Ungated, every INSERT is the plain statement.
func TestGatedOneRowInsertIsTypedByTheServer(t *testing.T) {
	t.Parallel()
	d := &fakeDescriber{}
	ops, err := ptRender(t, d, nil,
		PipelineOp{Desc: ptSingleIns, Input: RenderInput{BranchGates: ptGates}, Args: []any{1, "a"}, Decorators: OpDecorators{AssertRows: -1}},
		PipelineOp{Desc: ptSingleIns, Args: []any{1, "a"}, Decorators: OpDecorators{AssertRows: -1}},
		ptRows(2, false),
	)
	if err != nil || d.calls != 0 {
		t.Fatalf("err %v, %d describes", err, d.calls)
	}
	for i, want := range []string{
		"INSERT INTO t (id, name) SELECT $1, $2 FROM (SELECT 1) AS _sqlgen_dual WHERE " + ptGate,
		"INSERT INTO t (id, name) VALUES ($1, $2)",
		"INSERT INTO t (id, name) VALUES ($1, $2), ($3, $4) ON CONFLICT (id) DO UPDATE SET name = $5",
	} {
		if ops[i].SQL != want {
			t.Errorf("op %d:\n got %s\nwant %s", i, ops[i].SQL, want)
		}
	}
}

// The rows of a gated multi-row INSERT are a CTE's VALUES: each placeholder is cast to the server's type of
// its parameter, described once per statement shape whatever the row count (the canonical statement has
// one row), cached and counted; the parameters after the rows map back to the canonical numbers.
func TestGatedRowsAreCastToTheDescribedTypes(t *testing.T) {
	t.Parallel()
	d := &fakeDescriber{}
	cache := NewStmtCache()
	for _, n := range []int{3, 1, 2} {
		ops, err := ptRender(t, d, cache, ptRows(n, true))
		if err != nil {
			t.Fatal(err)
		}
		var rows []string
		for r := range n {
			rows = append(rows, fmt.Sprintf("($%d::t1, $%d::t2)", 2*r+1, 2*r+2))
		}
		want := "INSERT INTO t (id, name) WITH _sqlgen_v AS (VALUES " + strings.Join(rows, ", ") + ") SELECT * FROM _sqlgen_v WHERE " + ptGate +
			fmt.Sprintf(" ON CONFLICT (id) DO UPDATE SET name = $%d", 2*n+1)
		if ops[0].SQL != want {
			t.Fatalf("%d rows:\n got %s\nwant %s", n, ops[0].SQL, want)
		}
	}
	if want := []string{"INSERT INTO t (id, name) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET name = $3"}; d.calls != 1 || !slices.Equal(d.sqls, want) {
		t.Fatalf("%d describes of %q, want one of %q", d.calls, d.sqls, want)
	}
	if st := cache.Stats(); st.WireDescribes != 1 {
		t.Fatalf("WireDescribes = %d", st.WireDescribes)
	}
	// Two operations of one shape in one batch: one statement described. A nil cache describes every time.
	if _, err := ptRender(t, d, nil, ptRows(2, true), ptRows(4, true)); err != nil || d.calls != 2 || len(d.sqls) != 2 {
		t.Fatalf("%v, %d describes of %q", err, d.calls, d.sqls)
	}
	// A forwarded value after the rows reads the canonical parameter number (3, not 7).
	p := fwdPipeline(EnginePostgres)
	id := fwdRow(p, fwdInsertOrder, "alice").Arg()
	args := []any{1, "a", 2, "b", 3, "c", bound(p, id)}
	p.QueueExec(ptTupleIns.StmtID, ptTupleIns, RenderInput{TupleLens: []int{3}}, MakeVariantKey(1, 0, 0, 0, 3), nil, &args, nil)
	p.BindForwarded()
	ops := fwdOps(p)
	if err := renderPipelineBatch(context.Background(), &fakeDescriber{}, DialectDollar, nil, nil, ops); err != nil {
		t.Fatal(err)
	}
	if want := "INSERT INTO t (id, name) VALUES ($1, $2), ($3, $4), ($5, $6) ON CONFLICT (id) DO UPDATE SET name = " + fwdSlot1 + "::t3"; ops[1].SQL != want {
		t.Fatalf("\n got %s\nwant %s", ops[1].SQL, want)
	}
}

// When the types cannot be had, nothing is sent and the pipeline runs on the sequential path: a connection
// without a describer, a failing or short description, a type the server did not name or did not describe.
// Neither do the gated INSERTs whose gated form would not mean the plain statement.
func TestGatedInsertDeclinesTheWirePath(t *testing.T) {
	t.Parallel()
	for name, d := range map[string]paramDescriber{
		"no describer": nil,
		"error":        &fakeDescriber{err: errors.New("boom")},
		"short":        &fakeDescriber{short: true},
		"unnamed":      &fakeDescriber{n: 3},
		"too few":      &fakeDescriber{n: 1, name: "int8"},
	} {
		if _, err := ptRender(t, d, NewStmtCache(), ptRows(1, true)); !errors.Is(err, ErrWireNotApplicable) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	insSelect := &QueryDescriptor{StmtVerb: VerbInsert, Segments: []string{"INSERT INTO t (a) SELECT ", ""}, Slots: []Slot{{Kind: SlotScalar}}}
	insTwo := &QueryDescriptor{StmtVerb: VerbInsert, Segments: []string{"INSERT INTO t (a) VALUES (", "), (", ")"}, Slots: []Slot{{Kind: SlotScalar}, {Kind: SlotScalar}}}
	withDefault := &QueryDescriptor{StmtVerb: VerbInsert, UngatableValues: true, Segments: ptSingleIns.Segments, Slots: ptSingleIns.Slots}
	for name, desc := range map[string]*QueryDescriptor{"INSERT ... SELECT": insSelect, "two VALUES rows": insTwo, "DEFAULT": withDefault} {
		op := PipelineOp{Desc: desc, Args: []any{1, 2}, Decorators: OpDecorators{AssertRows: -1}}
		if _, err := ptRender(t, nil, nil, op); err != nil {
			t.Errorf("%s, ungated: %v", name, err)
		}
		op.Input.BranchGates = ptGates
		_, err := ptRender(t, nil, nil, op)
		if !errors.Is(err, ErrWireNotApplicable) || !strings.Contains(err.Error(), "INSERT inside an If arm") {
			t.Errorf("%s, gated: %v", name, err)
		}
		if _, err := RenderMySQLBatch([]PipelineOp{op}, MySQLRenderOptions{Flavor: &MySQLFlavor{}}); !errors.Is(err, ErrWireNotApplicable) {
			t.Errorf("%s, gated, MySQL flavor: %v", name, err)
		}
	}
}

func TestForwardedValueIsCastToTheDescribedType(t *testing.T) {
	t.Parallel()
	p := fwdPipeline(EnginePostgres)
	id := fwdRow(p, fwdInsertOrder, "alice").Arg()
	fwdExec(p, fwdUpdate, "x", bound(p, id), bound(p, id))
	d := &fakeDescriber{}
	cache := NewStmtCache()
	ops := fwdOps(p)
	if err := renderPipelineBatch(context.Background(), d, DialectDollar, cache, nil, ops); err != nil {
		t.Fatal(err)
	}
	if want := "UPDATE orders SET a = $1, b = " + fwdSlot1 + "::t2 WHERE id = " + fwdSlot1 + "::t3"; ops[1].SQL != want {
		t.Fatalf("\n got %s\nwant %s", ops[1].SQL, want)
	}
	if want := []string{"UPDATE orders SET a = $1, b = $2 WHERE id = $3"}; !slices.Equal(d.sqls, want) {
		t.Fatalf("described %q, want %q", d.sqls, want)
	}
	if !strings.Contains(ops[0].SQL, "INSERT INTO orders (customer) VALUES ($1)") {
		t.Fatalf("the producer needs no types: %s", ops[0].SQL)
	}
}

// A connection wrapped by WrapConnector forwards DescribeParams to the driver's connection, and says
// driver.ErrSkip for one that cannot describe.
func TestWrappedConnectionForwardsDescribeParams(t *testing.T) {
	t.Parallel()
	cfg := &mockDriverConfig{describe: &fakeDescriber{}}
	w := &pipelineConnWrapper{Conn: &mockWireConn{mockConn: mockConn{cfg: cfg}}}
	if got, err := w.DescribeParams(context.Background(), []string{"SELECT $1"}); err != nil || !slices.Equal(got[0], []string{"t1"}) {
		t.Fatalf("%q, %v", got, err)
	}
	if paramDescriberOf(w) == nil || paramDescriberOf(&pipelineConnWrapper{Conn: &mockConn{cfg: cfg}}) != nil {
		t.Fatal("paramDescriberOf must look through the wrapper")
	}
	if _, err := (&pipelineConnWrapper{Conn: &mockConn{cfg: cfg}}).DescribeParams(context.Background(), nil); err != driver.ErrSkip {
		t.Fatalf("err = %v", err)
	}
}

// A statement may change the schema for a later one, or end the transaction its forwarded values travel in,
// unless its first keyword (comments and white space skipped, as the server does; parentheses too) says it
// provably cannot: whatever its verb, which is that of its query (CREATE TABLE ... AS SELECT has VerbSelect,
// an ALTER TABLE ... ON DELETE CASCADE VerbDelete).
func TestChangesSchema(t *testing.T) {
	t.Parallel()
	changes := []string{
		"CREATE TABLE t (v real)", "create temp table t as select 1", "CREATE VIEW v AS SELECT 1",
		"CREATE OR REPLACE FUNCTION f() ...", "CREATE TYPE e AS ENUM ('a')", "CREATE SCHEMA s",
		"CREATE SEQUENCE s", "CREATE /* c */ TEMP TABLE t", "CREATE", "CREATE UNIQUE",
		"ALTER TABLE t ALTER v TYPE float8",
		"ALTER TABLE t ADD FOREIGN KEY (a) REFERENCES u ON DELETE CASCADE", "DROP TABLE t", "DO $$ BEGIN END $$",
		"CALL p()", "EXECUTE s", "IMPORT FOREIGN SCHEMA s FROM SERVER x INTO y", "DISCARD TEMP", "USE db",
		// transaction control ends the transaction or undoes an earlier flush's statements
		"COMMIT", "END", "ROLLBACK", "ABORT", "ROLLBACK TO SAVEPOINT s", "ROLLBACK TO s", "rollback work",
		"PREPARE TRANSACTION 'x'", "BEGIN", "START TRANSACTION", "EXPLAIN SELECT 1", "COPY t FROM STDIN", "VACUUM t",
		// not known to be harmless: identifiers that merely start like a keyword
		"CREATED", "ALTERNATIVE", "DO_IT", "SETTING", "USE2", "DO$x", "CREATEü", "SELECTED", "LOCKS", "RESETS",
		"SET search_path = s", "SET SESSION search_path TO s", "SET LOCAL search_path TO s",
		"SET\fLOCAL\vsearch_path TO s",
		`SET "search_path" TO s`, "SET SCHEMA 's'", "SET ROLE r", "SET LOCAL ROLE r",
		"SET SESSION AUTHORIZATION r", "SET LOCAL SESSION AUTHORIZATION r", "SET database = d",
		"RESET search_path", "RESET ALL", "RESET ROLE", "reset session authorization", "RESET LOCAL search_path;",
		// a setting name that is not followed by white space, `=`, `;`, `.` or a comment is not read as a name
		`SET LOCAL U&"search\005fpath" TO s`, `SET U&"x" TO 1`, "SET x&y TO 1", "SET", "SET LOCAL", "SET SESSION",
		"SET LOCAL x, y", `SET "x"y = 1`, `SET "x"TO 1`, `SET "unterminated`, "SET /* unterminated", "SET LOCAL x-1",
	}
	keeps := []string{ // also on CockroachDB
		"SELECT 1", "INSERT INTO t VALUES (1)", "UPDATE t SET a = 1", "DELETE FROM t", "UPSERT INTO t VALUES (1)",
		"MERGE INTO t USING u ON true WHEN MATCHED THEN DELETE", "WITH a AS (SELECT 1) SELECT 1", "VALUES (1)",
		"TABLE t", "SHOW search_path", "SET statement_timeout = 0", "SET LOCAL app.tenant = 'x'",
		"SET SESSION timezone TO 'UTC'", "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY", "SET TIME ZONE 'UTC'",
		"SET CONSTRAINTS ALL DEFERRED", "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", "RESET statement_timeout",
		"SELECT set_config('search_path', 's', true)", "SET LOCAL x = 1", "SET LOCAL x=1", "SET x;",
		"SET\fLOCAL\vx\f=\v1",
		"SET x/* c */= 1", "SET x-- c\n= 1", `SET "x" = 1`, "SET search_pathx TO 1", "RESET x.y",
	}
	keepsButOnCockroach := []string{ // CockroachDB commits the transaction before them
		"LOCK TABLE t", "TRUNCATE t", "NOTIFY c", "ANALYZE t", "COMMENT ON TABLE t IS 'x'",
		"REFRESH MATERIALIZED VIEW v", "GRANT SELECT ON t TO r", "REVOKE SELECT ON t FROM r", "CREATE INDEX i ON t (a)",
		"CREATE UNIQUE INDEX i ON t (a)", "create /* c */ index i on t (a)", "CREATE UNIQUE -- c\n INDEX i ON t (a)",
		"SAVEPOINT s", "RELEASE s", "RELEASE SAVEPOINT s",
	}
	// none of these is read as a keyword
	prefixes := []string{
		"", " \t\r\n\f\v", "(", "( (", "-- CREATE\n", "/* DROP */", "/* a /* ALTER */ b */ (", "-- x\r\n",
	}
	for _, prefix := range prefixes {
		for _, verb := range []StmtVerb{VerbOther, VerbSelect, VerbInsert, VerbUpdate, VerbDelete} {
			for _, cockroach := range []bool{false, true} {
				wants := map[*[]string]bool{&changes: true, &keeps: false, &keepsButOnCockroach: cockroach}
				for sqls, want := range wants {
					for _, sql := range *sqls {
						if got := changesSchema(prefix+sql, verb, cockroach); got != want {
							t.Errorf("%q (verb %d, CockroachDB %v): %v, want %v",
								prefix+sql, verb, cockroach, got, want)
						}
					}
				}
			}
		}
	}
	// no keyword to tell: judged by the verb
	for _, head := range []string{"", "  ", ":", "'x'", "/* c */", "-- c\n"} {
		for verb, want := range map[StmtVerb]bool{VerbOther: true, VerbSelect: false, VerbInsert: false} {
			for _, cockroach := range []bool{false, true} {
				if got := changesSchema(head, verb, cockroach); got != want {
					t.Errorf("%q (verb %d, CockroachDB %v): %v, want %v", head, verb, cockroach, got, want)
				}
			}
		}
	}
	// what cannot be read is a change, whatever the verb
	for _, head := range []string{
		"/* unterminated", "-- c\rCREATE TABLE t", `"unterminated`, "( /* unterminated", "-- c",
	} {
		for _, verb := range []StmtVerb{VerbOther, VerbSelect, VerbInsert} {
			for _, cockroach := range []bool{false, true} {
				if !changesSchema(head, verb, cockroach) {
					t.Errorf("%q (verb %d, CockroachDB %v): no change, want one", head, verb, cockroach)
				}
			}
		}
	}
}

// The descriptions cached by an earlier flush may describe what a later flush changes: a flush that ran a
// statement that may change the schema (a CREATE, a ROLLBACK, ...) makes the next flush of a shape describe
// it again; one that ran none (a SET of another setting, a SELECT) does not. CockroachDB, where more
// statements count, as in changesSchema.
func TestFlushForgetsParamTypesAfterASchemaChange(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stmt := func(id uint32, verb StmtVerb, sql string) *QueryDescriptor {
		return &QueryDescriptor{Name: sql, StmtID: id, StmtVerb: verb, Segments: []string{sql}}
	}
	for _, tc := range []struct {
		sql              string
		verb             StmtVerb
		forgets, crdbToo bool
	}{
		{"CREATE TEMP TABLE orders (customer text)", VerbOther, true, true},
		{"ROLLBACK TO SAVEPOINT s", VerbOther, true, true},
		{"SELECT 1", VerbSelect, false, false},
		{"SET LOCAL x = 1", VerbOther, false, false},
		{"TRUNCATE orders", VerbOther, false, true}, // CockroachDB commits the transaction before it
	} {
		for _, eng := range []Engine{EnginePostgres, EngineCockroachDB} {
			cfg := &mockDriverConfig{enableWire: true, describe: &fakeDescriber{}}
			db := newMockDB(t, cfg)
			cache := NewStmtCache()
			flush := func(other *QueryDescriptor) {
				t.Helper()
				p := NewPipeline(ctx, db, cache, nil, false, eng)
				producer := fwdRow(p, fwdGetOrder, "x")
				fwdExec(p, fwdUpdate, 0.1, bound(p, producer.Arg()), int64(7))
				if other != nil { // after the statement that needs the types: no fallback, it only runs
					key := MakeVariantKey(other.StmtID, 0, 0, 0)
					p.QueueExec(other.StmtID, other, RenderInput{}, key, nil, &[]any{}, nil)
				}
				if err := p.Flush(); err != nil {
					t.Fatalf("%s: %v", tc.sql, err)
				}
			}
			flush(nil)
			flush(nil)
			if n := cache.Stats().WireDescribes; n != 1 {
				t.Fatalf("%s: %d describes of the same shape, want one", tc.sql, n)
			}
			flush(stmt(9701, tc.verb, tc.sql))
			flush(nil)
			want := uint64(1)
			if tc.forgets && eng == EnginePostgres || tc.crdbToo && eng == EngineCockroachDB {
				want = 2
			}
			if n := cache.Stats().WireDescribes; n != want {
				t.Errorf("%s on %s: %d describes, want %d", tc.sql, eng, n, want)
			}
		}
	}
}

// Only the engines that describe parameter types have descriptions to forget; none is forgotten without a
// cache.
func TestFlushForgetsParamTypesOnlyWhereTheyAreCached(t *testing.T) {
	t.Parallel()
	create := &QueryDescriptor{Name: "Create", StmtID: 9702, StmtVerb: VerbOther,
		Segments: []string{"CREATE TABLE t (v int)"}}
	key := MakeVariantKey(create.StmtID, 0, 0, 0)
	for _, eng := range []Engine{EnginePostgres, EngineCockroachDB, EngineMySQL, EngineMariaDB, EngineSQLite} {
		cache := NewStmtCache()
		epoch := cache.paramTypesEpoch()
		p := NewPipeline(context.Background(), newMockDB(t, &mockDriverConfig{}), cache, nil, false, eng)
		p.QueueExec(create.StmtID, create, RenderInput{}, key, nil, &[]any{}, nil)
		if err := p.Flush(); err != nil {
			t.Fatalf("%s: %v", eng, err)
		}
		if forgot := cache.paramTypesEpoch() != epoch; forgot != (eng.Dialect() == DialectDollar) {
			t.Errorf("%s: forgot the descriptions: %v", eng, forgot)
		}
	}
	// no cache: nothing to forget, nothing to fail
	(*StmtCache)(nil).forgetParamTypesAfter([]PipelineOp{{Desc: create}}, false)
}

// An operation that needs the types, queued after a statement that CockroachDB commits before (TRUNCATE),
// goes on the sequential path there, and is described as usual elsewhere.
func TestDescribeParamTypesAfterAStatementCockroachCommitsBefore(t *testing.T) {
	t.Parallel()
	truncate := &QueryDescriptor{Name: "Truncate", StmtID: 9703, StmtVerb: VerbOther,
		Segments: []string{"TRUNCATE orders"}}
	for _, cockroach := range []bool{false, true} {
		p := fwdPipeline(EnginePostgres)
		fwdExec(p, truncate)
		producer := fwdRow(p, fwdGetOrder, "x")
		fwdExec(p, fwdUpdate, 0.1, bound(p, producer.Arg()), int64(7))
		ops, d := fwdOps(p), &fakeDescriber{}
		_, err := describeParamTypes(context.Background(), d, NewStmtCache(), ops, false, cockroach)
		if got := errors.Is(err, ErrWireNotApplicable); got != cockroach || !got && err != nil {
			t.Errorf("CockroachDB %v: %v", cockroach, err)
		}
	}
}
