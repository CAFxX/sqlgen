package pgxwire_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/wire"
	"github.com/CAFxX/sqlgen/wire/pgxwire"

	"github.com/jackc/pgx/v5"
)

// runOps sends ops through the connection's pipeline entry points exactly as the runtime does.
func runOps(t *testing.T, db *sql.DB, tx bool, ops []genrt.PipelineOp) error {
	t.Helper()
	ctx := ctxT(t)
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var out error
	if err := conn.Raw(func(dc any) error {
		if tx {
			out = dc.(wire.TxPipeliner).ExecTxPipeline(ctx, nil, ops)
		} else {
			out = dc.(wire.Pipeliner).ExecPipeline(ctx, ops)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func readAll(dst *[][]any, n int) func(rows *sql.Rows) (int64, error) {
	return func(rows *sql.Rows) (int64, error) {
		var count int64
		for rows.Next() {
			vals := make([]any, n)
			ptrs := make([]any, n)
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				return count, err
			}
			*dst = append(*dst, vals)
			count++
		}
		return count, rows.Err()
	}
}

func equalValue(a, b any) bool {
	if ta, ok := a.(time.Time); ok {
		tb, ok := b.(time.Time)
		return ok && ta.Equal(tb)
	}
	return reflect.DeepEqual(a, b)
}

// Every column type must reach database/sql as the same Go value the plain pgx driver produces, so a
// generated scan function cannot tell the wire path from the sequential one.
func TestResultValuesMatchThePlainDriver(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		cols := []string{
			"1::int2", "2::int4", "3::int8", "1.5::float4", "2.25::float8", "true", "false",
			`'\xdeadbeef'::bytea`, "'héllo'::text", "'abc'::varchar(5)", "'ab'::char(4)", "'x'::name",
			"'2024-02-29 12:34:56.789123+00'::timestamptz", "'2024-02-29 12:34:56.789123'::timestamp", "'2024-02-29'::date",
			"12.34::numeric", `'{"a": 1}'::jsonb`, `'{"a": 1}'::json`, "'123e4567-e89b-12d3-a456-426614174000'::uuid",
			"NULL::text", "NULL::int8", "5::oid", "(-9223372036854775807 - 1)::int8", "'1 day 02:03:04'::interval",
		}
		if !e.crdb {
			cols = append(cols, "'7'::xid", "'8'::cid", "'{1,2}'::int4[]", "'(1,2)'::point")
		}
		if !e.crdb && !e.yb { // YugabyteDB is built without XML support
			cols = append(cols, "'<a/>'::xml")
		}
		var want []any
		q := "SELECT " + strings.Join(cols, ", ")
		dest := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range dest {
			ptrs[i] = &dest[i]
		}
		if err := plain.QueryRow(q).Scan(ptrs...); err != nil {
			t.Fatalf("plain driver: %v", err)
		}
		want = dest

		var got [][]any
		op := genrt.PipelineOp{SQL: q, HasResultCols: true, Decorators: genrt.OpDecorators{AssertRows: -1}, ScanWireRows: readAll(&got, len(cols))}
		for _, tx := range []bool{false, true} {
			got = nil
			if err := runOps(t, db, tx, []genrt.PipelineOp{op}); err != nil {
				t.Fatalf("tx=%v: %v", tx, err)
			}
			if len(got) != 1 {
				t.Fatalf("tx=%v: %d rows", tx, len(got))
			}
			for i := range cols {
				if !equalValue(got[0][i], want[i]) {
					t.Errorf("tx=%v %s: wire %T(%v), plain driver %T(%v)", tx, cols[i], got[0][i], got[0][i], want[i], want[i])
				}
			}
		}
	})
}

// Go values of every kind a generated query binds must be accepted and stored correctly without
// declaring parameter types.
func TestArgumentEncodings(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		table := newTable(t, db, `CREATE TABLE %s (a INT2, b INT4, c INT8, d FLOAT4, e FLOAT8, f BOOL, g BYTEA, h TEXT,
			i TIMESTAMPTZ, j TIMESTAMP, k DATE, l NUMERIC, m JSONB, n UUID, o TEXT, p TEXT, q INT8)`)
		ts := time.Date(2024, 2, 29, 12, 34, 56, 789123000, time.UTC)
		ins := genrt.PipelineOp{
			SQL: "INSERT INTO " + table + " VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)",
			Args: []any{int16(7), int32(-4), int64(1) << 40, float32(1.5), 2.25, true, []byte{1, 2, 3}, "héllo", ts, ts, ts, "12.34",
				`{"a": 1}`, "123e4567-e89b-12d3-a456-426614174000", nil, sql.NullString{String: "nv", Valid: true}, uint32(9)},
			Decorators: genrt.OpDecorators{AssertRows: -1},
		}
		insOps := []genrt.PipelineOp{ins}
		if err := runOps(t, db, true, insOps); err != nil {
			t.Fatal(err)
		}
		if insOps[0].RowCount != 1 {
			t.Fatalf("RowCount = %d", insOps[0].RowCount)
		}
		var a int16
		var b int32
		var c int64
		var d float32
		var ee float64
		var f bool
		var g []byte
		var h string
		var i, j, k time.Time
		var l, m, n string
		var o, p sql.NullString
		var qq int64
		if err := plain.QueryRow("SELECT a,b,c,d,e,f,g,h,i,j,k,l,m::text,n::text,o,p,q FROM "+table).Scan(&a, &b, &c, &d, &ee, &f, &g, &h, &i, &j, &k, &l, &m, &n, &o, &p, &qq); err != nil {
			t.Fatal(err)
		}
		if a != 7 || b != -4 || c != 1<<40 || d != 1.5 || ee != 2.25 || !f || string(g) != "\x01\x02\x03" || h != "héllo" ||
			!i.Equal(ts) || !j.Equal(ts.Truncate(time.Microsecond)) || k.Format("2006-01-02") != "2024-02-29" ||
			l != "12.34" || m != `{"a": 1}` || n != "123e4567-e89b-12d3-a456-426614174000" || o.Valid || p.String != "nv" || qq != 9 {
			t.Fatalf("stored values differ: %v %v %v %v %v %v %q %q %v %v %v %v %v %v %v %v %v", a, b, c, d, ee, f, g, h, i, j, k, l, m, n, o, p, qq)
		}
	})
}

func TestResultCountsAndConditionReadBack(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		k := newKVTable(t, db)
		ops := []genrt.PipelineOp{
			{SQL: "UPDATE " + k.table + " SET v = v + 1", Decorators: genrt.OpDecorators{AssertRows: -1}},
			{SQL: "SELECT id FROM " + k.table + " WHERE id > $1", Args: []any{int64(1)}, HasResultCols: true, Decorators: genrt.OpDecorators{AssertRows: -1},
				ScanWireRows: func(rows *sql.Rows) (int64, error) {
					var n int64
					for rows.Next() {
						n++
					}
					return n, rows.Err()
				}},
			{SQL: "SELECT pg_catalog.set_config('sqlgen.c4', 'true', true)", HasResultCols: true, Decorators: genrt.OpDecorators{AssertRows: -1, ProduceCond: &genrt.PipelineCond{}, CondID: 4},
				ScanWireRows: func(rows *sql.Rows) (int64, error) { return 1, nil }},
			{SQL: "SELECT pg_catalog.set_config('sqlgen.c5', 'false', true)", HasResultCols: true, Decorators: genrt.OpDecorators{AssertRows: -1, ProduceCond: &genrt.PipelineCond{}, CondID: 5},
				ScanWireRows: func(rows *sql.Rows) (int64, error) { return 1, nil }},
			{SQL: "WITH _sqlgen_op AS (UPDATE " + k.table + " SET v = v + 1 WHERE id = 1 RETURNING 1) SELECT (SELECT COUNT(*) FROM _sqlgen_op), 1", Decorators: genrt.OpDecorators{AssertRows: 1}},
			{SQL: "SELECT 1", Decorators: genrt.OpDecorators{IsAbort: true, AssertRows: -1}},
		}
		for _, tx := range []bool{true, false} {
			if err := runOps(t, db, tx, ops); err != nil {
				t.Fatal(err)
			}
			if ops[0].RowCount != 3 || ops[1].RowCount != 2 || ops[4].RowCount != 1 {
				t.Fatalf("tx=%v row counts = %d %d %d", tx, ops[0].RowCount, ops[1].RowCount, ops[4].RowCount)
			}
			if !ops[2].CondSet || !ops[2].CondVal || !ops[3].CondSet || ops[3].CondVal {
				t.Fatalf("tx=%v conditions = %+v / %+v", tx, ops[2], ops[3])
			}
			if ops[0].CondSet || ops[1].CondSet {
				t.Fatalf("ops without a recorded condition must not report one")
			}
			ops[2].CondSet, ops[3].CondSet = false, false
		}
		sameRows(t, k.rows(t, plain), []row{{1, 14}, {2, 22}, {3, 32}})
	})
}

// A pipeline reads results in the text format, the plain driver most of these types in the binary one, and
// it never changes a session setting: it delivers what a plain call delivers, or declines before any of its
// statements ran, and either way a transaction the caller began stays usable.
func TestResultsUnderSessionSettings(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		cols := []string{
			"0.1::float8 + 0.2::float8", "1.0::float4 / 3", "123456789.123456789::float8", "'Infinity'::float8",
			`'\x005c27ff4142'::bytea`, `''::bytea`,
			"'2024-03-17 10:11:12.123456+00'::timestamptz", "'1900-01-01 00:00:00+00'::timestamptz",
			"'2024-03-17 10:11:12.123456'::timestamp", "'2024-03-04'::date",
			"'1 year 2 mons -3 days 04:05:06.5'::interval", "'h' || chr(233) || 'llo'",
			// what the caller's SQL makes of a value is up to the caller's settings (random: not folded into a plan)
			"(0.1::float8 + 0.2::float8 + 0 * random())::text", "('2024-03-04'::date + (0 * random())::int)::text",
			`decode('41ff' || repeat('00', (0 * random())::int), 'hex')::text`,
		}
		q := "SELECT " + strings.Join(cols, ", ")
		settings := []struct {
			set     string
			decline bool // the results would not be read exactly
		}{
			{"extra_float_digits = -15", true}, {"extra_float_digits = 0", true}, {"extra_float_digits = 2", false},
			{"bytea_output = 'escape'", false}, {"bytea_output = 'base64'", true},
			{"DateStyle = 'SQL, DMY'", true}, {"DateStyle = 'German'", true}, {"DateStyle = 'ISO, DMY'", false},
			{"IntervalStyle = 'iso_8601'", false}, {"TimeZone = 'Europe/Amsterdam'", false},
			{"TimeZone = '<+00:19:32>-00:19:32'", false}, {"client_encoding = 'LATIN1'", false},
		}
		ctx := ctxT(t)
		var conns [2]*sql.Conn // the plain driver's, the pipeline's
		for i, d := range []*sql.DB{plain, db} {
			c, err := d.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			conns[i] = c
			defer func() {
				_ = c.Raw(func(any) error { return driver.ErrBadConn }) // its settings must not reach other tests
				_ = c.Close()
			}()
		}
		exec := func(c *sql.Conn, q string) {
			t.Helper()
			if _, err := c.ExecContext(ctx, q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
		for _, setting := range settings {
			var rejected error
			for _, c := range conns {
				exec(c, "RESET ALL")
				_, rejected = c.ExecContext(ctx, "SET "+setting.set)
			}
			if rejected != nil {
				continue // an engine need not know every setting or value
			}
			name, _, _ := strings.Cut(setting.set, " ")
			showSetting := func(name string) (v string) {
				t.Helper()
				if err := conns[1].QueryRowContext(ctx, "SHOW "+name).Scan(&v); err != nil {
					t.Fatalf("%s: %v", setting.set, err)
				}
				return v
			}
			show := func() string { t.Helper(); return showSetting(name) }
			timeout := func() string { t.Helper(); return showSetting("statement_timeout") }
			want := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range want {
				ptrs[i] = &want[i]
			}
			if err := conns[0].QueryRowContext(ctx, q).Scan(ptrs...); err != nil {
				t.Fatalf("%s: plain driver: %v", setting.set, err)
			}
			for _, mode := range []string{"own transaction", "idle connection", "caller's transaction",
				"caller's transaction, its own SET LOCAL", "caller's transaction, failed assertion"} {
				user := strings.HasPrefix(mode, "caller")
				local := strings.HasSuffix(mode, "LOCAL")
				failing := strings.HasSuffix(mode, "assertion")
				if local {
					exec(conns[1], "RESET "+name)
				}
				var mark string // set in the caller's transaction: gone should that be rolled back
				if user {
					exec(conns[1], "BEGIN")
					exec(conns[1], "SET LOCAL statement_timeout = '61s'")
					mark = timeout()
				}
				if local {
					exec(conns[1], "SET LOCAL "+setting.set)
				}
				before := show()
				var got [][]any
				ops := []genrt.PipelineOp{{SQL: q, HasResultCols: true, Decorators: genrt.OpDecorators{AssertRows: -1}, ScanWireRows: readAll(&got, len(cols))}}
				if failing {
					ops = append(ops, failingAssertion())
				}
				err := execWire(t, ctx, conns[1], mode == "own transaction", ops)
				var assert *sqlgen.AssertionError
				switch {
				case setting.decline:
					if !errors.Is(err, genrt.ErrWireNotApplicable) || len(got) != 0 {
						t.Errorf("%s, %s: not declined: %v, %d rows", setting.set, mode, err, len(got))
					}
				case failing:
					if !errors.As(err, &assert) || len(got) != 0 {
						t.Errorf("%s, %s: %v, %d rows", setting.set, mode, err, len(got))
					}
				case err != nil || len(got) != 1:
					t.Errorf("%s, %s: %v, %d rows", setting.set, mode, err, len(got))
				default:
					for i := range cols {
						if !equalValue(got[0][i], want[i]) {
							t.Errorf("%s, %s: %s: wire %T(%v), plain driver %T(%v)", setting.set, mode, cols[i], got[0][i], got[0][i], want[i], want[i])
						}
					}
				}
				if now := show(); now != before { // which also needs a usable transaction
					t.Errorf("%s, %s: the setting is %q after the pipeline, was %q", setting.set, mode, now, before)
				}
				if user && timeout() != mark {
					t.Errorf("%s, %s: the caller's transaction was rolled back", setting.set, mode)
				}
				if user {
					exec(conns[1], "ROLLBACK")
				}
				if local {
					exec(conns[1], "SET "+setting.set)
				}
			}
		}
	})
}

func failingAssertion() genrt.PipelineOp {
	return genrt.PipelineOp{SQL: "WITH _sqlgen_op AS (SELECT 1), _g AS (SELECT CASE WHEN COUNT(*) = 0 THEN 1 ELSE ('sqlgen:assert:' || COUNT(*)::text)::int END FROM _sqlgen_op) SELECT * FROM _g",
		Decorators: genrt.OpDecorators{AssertRows: 0}}
}

// execWire sends ops on conn, in a transaction of their own when own is set.
func execWire(t *testing.T, ctx context.Context, conn *sql.Conn, own bool, ops []genrt.PipelineOp) (err error) {
	t.Helper()
	if rerr := conn.Raw(func(dc any) error {
		if own {
			err = dc.(wire.TxPipeliner).ExecTxPipeline(ctx, nil, ops)
		} else {
			err = dc.(wire.Pipeliner).ExecPipeline(ctx, ops)
		}
		return nil
	}); rerr != nil {
		t.Fatal(rerr)
	}
	return err
}

// Statements of the batch itself that touch those settings keep their effect: the batch is declined when
// their text says so, and fails, delivering and committing nothing, when only their execution does. Those
// that must precede the transaction's first query still can.
func TestStatementsThatChangeSessionSettings(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		ctx := ctxT(t)
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			_ = conn.Close()
		}()
		table := newTable(t, db, "CREATE TABLE %s (v TEXT NOT NULL)")
		hidden := table + "_hide"
		_, ferr := db.Exec("CREATE FUNCTION " + hidden + "() RETURNS TEXT LANGUAGE SQL AS $$ SELECT set_config('extra_float_digits', '0', false) $$")
		if ferr == nil {
			t.Cleanup(func() { _, _ = db.Exec("DROP FUNCTION " + hidden) })
		}
		var got [][]any
		stmt := func(q string) genrt.PipelineOp {
			return genrt.PipelineOp{SQL: q, Decorators: genrt.OpDecorators{AssertRows: -1}}
		}
		read := func(q string) genrt.PipelineOp {
			return genrt.PipelineOp{SQL: q, HasResultCols: true, Decorators: genrt.OpDecorators{AssertRows: -1}, ScanWireRows: readAll(&got, 1)}
		}
		sum := read("SELECT (0.1::float8 + 0.2::float8)::text")
		insert := stmt("INSERT INTO " + table + " SELECT (0.1::float8 + 0.2::float8)::text")
		const (
			runs = iota
			declines
			fails
		)
		lock := stmt("LOCK TABLE " + table + " IN ACCESS SHARE MODE")
		isolation := read("SELECT current_setting('transaction_isolation')")
		changed := func(err error) bool { return strings.Contains(err.Error(), "changed a session setting") }
		asserted := func(err error) bool { var e *sqlgen.AssertionError; return errors.As(err, &e) }
		for _, tc := range []struct {
			name    string
			session string // set before
			ops     []genrt.PipelineOp
			own     int              // outcome on the connection by itself
			user    int              // and in a transaction the caller began
			row     string           // the one value read when it runs, "" for none
			failure func(error) bool // what it fails with
		}{
			{"a write alone", "0", []genrt.PipelineOp{insert}, runs, runs, "", nil},
			{"a write behind a read", "0", []genrt.PipelineOp{sum, insert}, declines, declines, "", nil},
			{"SET LOCAL ahead of a read", "1", []genrt.PipelineOp{stmt("SET LOCAL extra_float_digits = 0"), sum}, declines, declines, "", nil},
			{"SET LOCAL behind a read", "1", []genrt.PipelineOp{sum, stmt("SET LOCAL extra_float_digits = 2")}, declines, declines, "", nil},
			{"a function changes it", "1", []genrt.PipelineOp{insert, stmt("SELECT " + hidden + "()"), sum}, fails, fails, "", changed},
			{"SET TRANSACTION ahead", "1", []genrt.PipelineOp{stmt(" /* c */ SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
				{SQL: "-- c\n" + lock.SQL, Decorators: lock.Decorators}, isolation}, runs, declines, "serializable", nil},
			{"LOCK ahead, bad settings", "0", []genrt.PipelineOp{lock, sum}, declines, declines, "", nil},
			{"LOCK ahead, good settings", "1", []genrt.PipelineOp{lock, sum}, runs, runs, "0.30000000000000004", nil},
			{"SET ahead, bad settings", "0", []genrt.PipelineOp{stmt("SET LOCAL application_name = 'sqlgen_ahead'"), sum}, declines, declines, "", nil},
			{"session SET ahead, bad settings", "0", []genrt.PipelineOp{stmt("SET application_name = 'sqlgen_ahead'"), sum}, declines, declines, "", nil},
			{"SET of the transaction's mode ahead", "1", []genrt.PipelineOp{stmt("SET transaction_isolation = 'serializable'"), isolation}, runs, declines, "serializable", nil},
			{"SET ahead, good settings", "1", []genrt.PipelineOp{stmt("SET LOCAL application_name = 'x'"), sum, failingAssertion()}, fails, fails, "", asserted},
		} {
			if strings.HasPrefix(tc.name, "a function") && ferr != nil {
				t.Logf("no function: %v", ferr)
				continue
			}
			if e.name == "cockroach" { // no LOCK TABLE
				if strings.HasPrefix(tc.name, "LOCK") {
					continue
				}
				tc.ops = slices.DeleteFunc(slices.Clone(tc.ops), func(op genrt.PipelineOp) bool { return strings.Contains(op.SQL, "LOCK TABLE") })
			}
			for _, mode := range []string{"own transaction", "idle connection", "caller's transaction"} {
				user := strings.HasPrefix(mode, "caller")
				want := tc.own
				if user {
					want = tc.user
				}
				run := func(q string) {
					t.Helper()
					if _, err := conn.ExecContext(ctx, q); err != nil {
						t.Fatalf("%s: %v", q, err)
					}
				}
				timeout := func() (v string) { // "" in an aborted transaction
					_ = conn.QueryRowContext(ctx, "SHOW statement_timeout").Scan(&v)
					return v
				}
				run("DELETE FROM " + table)
				run("SET extra_float_digits = " + tc.session)
				run("SET application_name = 'sqlgen_base'")
				var mark string // set in the caller's transaction: gone should that be rolled back
				if user {
					run("BEGIN")
					run("SET LOCAL statement_timeout = '61s'")
					mark = timeout()
				}
				got = nil
				err := execWire(t, ctx, conn, mode == "own transaction", slices.Clone(tc.ops))
				declined := errors.Is(err, genrt.ErrWireNotApplicable)
				if (want == runs) != (err == nil) || (want == declines) != declined || (want != runs && len(got) != 0) ||
					(want == fails && (err == nil || !tc.failure(err))) {
					t.Errorf("%s, %s: want %d: %v %v", tc.name, mode, want, got, err)
				}
				if want == runs && tc.row != "" && (len(got) != 1 || got[0][0] != tc.row) {
					t.Errorf("%s, %s: read %v, want %s", tc.name, mode, got, tc.row)
				}
				usable := !user || want != fails || tc.name == "SET ahead, good settings"
				var efd string
				if err := conn.QueryRowContext(ctx, "SHOW extra_float_digits").Scan(&efd); (err == nil) != usable {
					t.Errorf("%s, %s: transaction usable=%v, want %v: %v", tc.name, mode, err == nil, usable, err)
				} else if err == nil && want != runs && efd != tc.session &&
					(e.name != "cockroach" || want != fails) { // there a rollback keeps what a function set
					t.Errorf("%s, %s: extra_float_digits is %s, was %s", tc.name, mode, efd, tc.session)
				}
				if want == declines { // nothing of a declined batch is left
					left := "sqlgen_base"
					if e.name == "cockroach" && strings.HasPrefix(tc.name, "session SET") {
						left = "sqlgen_ahead" // a rollback does not undo it there
					}
					var name string
					if err := conn.QueryRowContext(ctx, "SHOW application_name").Scan(&name); err != nil || name != left {
						t.Errorf("%s, %s: application_name %q, want %q: %v", tc.name, mode, name, left, err)
					}
				}
				if user {
					if usable && timeout() != mark {
						t.Errorf("%s, %s: the caller's transaction was rolled back", tc.name, mode)
					}
					run("ROLLBACK")
				}
				stored := column(t, ctx, conn, "SELECT v FROM "+table)
				wantStored := 0
				if want == runs && !user && slices.ContainsFunc(tc.ops, func(op genrt.PipelineOp) bool { return op.SQL == insert.SQL }) {
					wantStored = 1
				}
				if len(stored) != wantStored || (wantStored == 1 && stored[0] != "0.3") { // as a plain call under these settings
					t.Errorf("%s, %s: stored %q", tc.name, mode, stored)
				}
			}
		}
	})
}

// column returns the values of the one column q selects.
func column(t *testing.T, ctx context.Context, conn *sql.Conn, q string) (values []string) {
	t.Helper()
	rows, err := conn.QueryContext(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		values = append(values, v)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return values
}

// A pipeline declined over the session's settings runs statement by statement, counted under its reason,
// and WireRequired refuses to, before anything of it runs.
func TestSessionSettingsFallback(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		ctx := ctxT(t)
		cfg, err := pgx.ParseConfig(dsnFor(e))
		if err != nil {
			t.Fatal(err)
		}
		cfg.RuntimeParams["extra_float_digits"] = "0"
		rounding := sql.OpenDB(pgxwire.Connector(cfg))
		defer rounding.Close()
		k := newKVTable(t, db)
		var f *genrt.RowFuture[row]
		build := func(p *genrt.Pipeline) error {
			k.Upd(p, 1, 1)
			f = k.Get(p, 1)
			return nil
		}
		check := func(what string, want int64, err error) {
			t.Helper()
			if err != nil {
				t.Fatalf("%s: %v", what, err)
			}
			if got, err := f.Get(); err != nil || got.V != want {
				t.Fatalf("%s: %v %v, want v=%d", what, got, err, want)
			}
		}
		check("own transaction", 11, k.tx(ctx, rounding, nil, nil, build))
		p := genrt.NewPipeline(ctx, rounding, k.cache, nil, true, genrt.EnginePostgres)
		_ = build(p)
		check("standalone", 12, p.Flush())
		tx, err := rounding.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		tc := genrt.NewTxStmtCache(tx)
		defer tc.Close()
		p = genrt.NewPipeline(ctx, rounding, k.cache, tc, true, genrt.EnginePostgres)
		_ = build(p)
		check("caller's transaction", 13, p.Flush())
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if st := k.cache.Stats(); st.FallbackReasons[genrt.FallbackSession] != 3 {
			t.Fatalf("fallbacks: %v", st.FallbackReasons)
		}
		_ = k.cache.Close()
		k.cache = genrt.NewStmtCache(genrt.WithWire(genrt.WireRequired))
		err = k.tx(ctx, rounding, nil, nil, build)
		if !errors.Is(err, genrt.ErrWireNotApplicable) || !strings.Contains(err.Error(), "session-settings") {
			t.Fatalf("WireRequired: %v", err)
		}
		sameRows(t, k.rows(t, db), []row{{1, 13}, {2, 20}, {3, 30}})
		if !e.crdb { // no LOCK TABLE
			lockThenRead(t, ctx, db, k.table)
		}
	})
}

// lockThenRead locks table and then reads, in a REPEATABLE READ transaction the caller began: the single
// round trip takes it. Declined over the session's settings, it runs statement by statement and reads exactly.
func lockThenRead(t *testing.T, ctx context.Context, db *sql.DB, table string) {
	t.Helper()
	static := func(id uint32, name string, verb genrt.StmtVerb, q string) *genrt.QueryDescriptor {
		return &genrt.QueryDescriptor{Name: name, StmtID: id, StmtVerb: verb, StaticSQL: q, Segments: []string{q}}
	}
	lock := static(1, "Lock", genrt.VerbOther, "LOCK TABLE "+table+" IN ACCESS SHARE MODE")
	sum := static(2, "Sum", genrt.VerbSelect, "SELECT 0.1::float8 + 0.2::float8")
	wireOnly, fallback := genrt.NewStmtCache(genrt.WithWire(genrt.WireRequired)), genrt.NewStmtCache()
	defer wireOnly.Close()
	defer fallback.Close()
	for _, tc := range []struct {
		name     string
		digits   string // extra_float_digits in the transaction
		cache    *genrt.StmtCache
		declined bool // and the flush fails
	}{
		{"good settings", "1", wireOnly, false},
		{"bad settings", "0", fallback, false},
		{"bad settings, wire required", "0", wireOnly, true},
	} {
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.ExecContext(ctx, "SET LOCAL extra_float_digits = "+tc.digits); err != nil {
			t.Fatal(err)
		}
		stmts := genrt.NewTxStmtCache(tx)
		p := genrt.NewPipeline(ctx, db, tc.cache, stmts, true, genrt.EnginePostgres)
		p.QueueExec(1, lock, genrt.RenderInput{}, genrt.MakeVariantKey(1, 0, 0, 0), nil, args(), nil)
		f := genrt.QueueRow[float64](p, 2, sum, genrt.RenderInput{}, genrt.MakeVariantKey(2, 0, 0, 0), nil, args(), nil,
			func(s genrt.RowScanner, d *float64) error { return s.Scan(d) })
		err = p.Flush()
		if tc.declined {
			if !errors.Is(err, genrt.ErrWireNotApplicable) || !strings.Contains(err.Error(), "session-settings") {
				t.Errorf("%s: %v", tc.name, err)
			}
		} else if got, ferr := f.Get(); err != nil || ferr != nil || got != 0.30000000000000004 {
			t.Errorf("%s: %v %v %v", tc.name, got, err, ferr)
		}
		stmts.Close()
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
	}
	if n := fallback.Stats().FallbackReasons[genrt.FallbackSession]; n != 1 {
		t.Errorf("bad settings: %d fallbacks", n)
	}
}
