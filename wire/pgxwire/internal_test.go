package pgxwire

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"reflect"
	goruntime "runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/wire"
)

type foreignConn struct{ driver.Conn }

func (foreignConn) Close() error { return nil }

type foreignConnector struct{}

func (foreignConnector) Connect(context.Context) (driver.Conn, error) { return foreignConn{}, nil }
func (foreignConnector) Driver() driver.Driver                        { return nil }

func TestConnectorRejectsForeignConnections(t *testing.T) {
	t.Parallel()
	if _, err := (&connector{base: foreignConnector{}}).Connect(context.Background()); err == nil || !strings.Contains(err.Error(), "unexpected connection type") {
		t.Fatalf("err = %v", err)
	}
}

func TestBeginSQL(t *testing.T) {
	t.Parallel()
	cases := []struct {
		o    *sql.TxOptions
		want string
	}{
		{nil, "BEGIN"},
		{&sql.TxOptions{}, "BEGIN"},
		{&sql.TxOptions{ReadOnly: true}, "BEGIN READ ONLY"},
		{&sql.TxOptions{Isolation: sql.LevelReadUncommitted}, "BEGIN ISOLATION LEVEL READ UNCOMMITTED"},
		{&sql.TxOptions{Isolation: sql.LevelReadCommitted, ReadOnly: true}, "BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY"},
		{&sql.TxOptions{Isolation: sql.LevelRepeatableRead}, "BEGIN ISOLATION LEVEL REPEATABLE READ"},
		{&sql.TxOptions{Isolation: sql.LevelSnapshot}, "BEGIN ISOLATION LEVEL REPEATABLE READ"},
		{&sql.TxOptions{Isolation: sql.LevelSerializable}, "BEGIN ISOLATION LEVEL SERIALIZABLE"},
	}
	for _, tc := range cases {
		if got, err := beginSQL(tc.o); err != nil || got != tc.want {
			t.Errorf("beginSQL(%+v) = %q, %v; want %q", tc.o, got, err, tc.want)
		}
	}
	if _, err := beginSQL(&sql.TxOptions{Isolation: sql.LevelLinearizable}); err == nil {
		t.Error("LevelLinearizable must be rejected")
	}
}

func TestCondValueAndOpName(t *testing.T) {
	t.Parallel()
	res := func(rows ...[]byte) *pgconn.Result {
		r := &pgconn.Result{}
		for _, v := range rows {
			r.Rows = append(r.Rows, [][]byte{v})
		}
		return r
	}
	for _, tc := range []struct {
		res      *pgconn.Result
		val, set bool
	}{
		{res([]byte("true")), true, true},
		{res([]byte("false")), false, true},
		{res(nil), false, false},                            // NULL: the producer was gated off
		{res([]byte("")), false, false},                     // the placeholder GUC outlives the transaction as ''
		{res(), false, false},                               // no row
		{res([]byte("true"), []byte("true")), false, false}, // not a single answer
	} {
		if v, s := condValue(tc.res); v != tc.val || s != tc.set {
			t.Errorf("condValue(%v) = %v, %v", tc.res.Rows, v, s)
		}
	}
	if opName(&genrt.PipelineOp{}) != "pipeline statement" || opName(&genrt.PipelineOp{Desc: &genrt.QueryDescriptor{Name: "Upd"}}) != "Upd" {
		t.Error("opName")
	}
}

// ---- tests that need a server (any of the configured engines) ----

func rawConn(t testing.TB) (*conn, func()) {
	t.Helper()
	dsn := firstDSN(t)
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	dc, err := (&connector{base: stdlib.GetConnector(*cfg)}).Connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return dc.(*conn), func() { _ = dc.Close() }
}

func TestRowsConversionErrors(t *testing.T) {
	t.Parallel()
	c, done := rawConn(t)
	defer done()
	fds := []pgconn.FieldDescription{
		{Name: "n", DataTypeOID: pgtype.Int8OID},
		{Name: "d", DataTypeOID: pgtype.DateOID},
		{Name: "t", DataTypeOID: pgtype.TextOID},
	}
	r := c.driverRows(&pgconn.Result{FieldDescriptions: fds, Rows: [][][]byte{
		{[]byte("7"), []byte("2024-02-29"), nil},
		{[]byte("8"), []byte("not a date"), []byte("x")},
	}})
	if cols := r.Columns(); len(cols) != 3 || cols[1] != "d" {
		t.Fatalf("Columns = %v", cols)
	}
	dest := make([]driver.Value, 3)
	if err := r.Next(dest); err != nil || dest[0] != int64(7) || dest[2] != nil {
		t.Fatalf("first row: %v %v", dest, err)
	}
	if tm, ok := dest[1].(time.Time); !ok || tm.Day() != 29 {
		t.Fatalf("date = %v", dest[1])
	}
	if err := r.Next(dest); err == nil || !strings.Contains(err.Error(), "convert field 1 (d)") {
		t.Fatalf("second row err = %v", err)
	}
	if err := r.Next(dest); err == nil || err.Error() != "EOF" {
		t.Fatalf("expected EOF, got %v", err)
	}
	_ = r.Close()
	// converters are cached per type
	if c.converterFor(pgtype.Int8OID) == nil || len(c.conv) != 3 {
		t.Fatalf("converter cache = %d entries", len(c.conv))
	}
}

func TestDeliverOpErrors(t *testing.T) {
	t.Parallel()
	c, done := rawConn(t)
	defer done()
	ctx := context.Background()
	guarded := &genrt.PipelineOp{Decorators: genrt.OpDecorators{AssertRows: 1}}
	if err := c.deliverOp(ctx, guarded, &pgconn.Result{Rows: [][][]byte{{[]byte("not a number")}}}); err == nil || !strings.Contains(err.Error(), "affected-row count") {
		t.Fatalf("err = %v", err)
	}
	if err := c.deliverOp(ctx, guarded, &pgconn.Result{}); err != nil || guarded.RowCount != 0 {
		t.Fatalf("no row: %v, RowCount=%d", err, guarded.RowCount)
	}
	boom := errors.New("scan failed")
	rowsOp := &genrt.PipelineOp{HasResultCols: true, Decorators: genrt.OpDecorators{AssertRows: -1},
		ScanWireRows: func(*sql.Rows) (int64, error) { return 0, boom }}
	if err := c.deliverOp(ctx, rowsOp, &pgconn.Result{FieldDescriptions: []pgconn.FieldDescription{{Name: "x", DataTypeOID: pgtype.Int8OID}}}); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
}

func TestFailTranslatesByStatementRole(t *testing.T) {
	t.Parallel()
	c, done := rawConn(t)
	defer done()
	pg := c.Conn.Conn().PgConn()
	ctx := context.Background()
	op := &genrt.PipelineOp{Decorators: genrt.OpDecorators{AssertRows: 1}}
	refs := []stmtRef{{role: roleBegin}, {role: roleOp, op: op}, {role: roleCond, op: op}, {role: roleCommit}}
	ok := &pgconn.Result{}
	// the guard's own error: invalid_text_representation carrying the assertion marker
	serverErr := &pgconn.PgError{Code: "22P02", Message: `invalid input syntax for type integer: "sqlgen:assert:0"`}

	// the failed statement is the first one without a clean result
	if err := c.fail(ctx, pg, false, refs, firstFailed(nil), serverErr); err == nil || errors.Is(err, sqlgen.ErrAssertionFailed) {
		t.Fatalf("BEGIN failing must pass the server error through, got %v", err)
	}
	if err := c.fail(ctx, pg, false, refs, firstFailed([]*pgconn.Result{ok}), serverErr); !errors.Is(err, sqlgen.ErrAssertionFailed) {
		t.Fatalf("the guard's error on an asserting op is an assertion failure, got %v", err)
	}
	failedRes := &pgconn.Result{Err: serverErr}
	if err := c.fail(ctx, pg, false, refs, firstFailed([]*pgconn.Result{ok, failedRes}), serverErr); !errors.Is(err, sqlgen.ErrAssertionFailed) {
		t.Fatalf("a failed result is the statement that failed, got %v", err)
	}
	// a genuine overflow of the user's own statement is NOT the guard: it passes through unchanged
	overflow := &pgconn.PgError{Code: "22003", Message: "bigint out of range"}
	if err := c.fail(ctx, pg, false, refs, firstFailed([]*pgconn.Result{ok}), overflow); err != overflow {
		t.Fatalf("a genuine overflow must surface as the database error, got %v", err)
	}
	if err := c.fail(ctx, pg, false, refs, firstFailed([]*pgconn.Result{ok, ok, ok}), serverErr); err == nil {
		t.Fatal("expected the commit error")
	} else if _, isCommit := err.(*genrt.CommitError); !isCommit {
		t.Fatalf("a failing COMMIT must be a *CommitError, got %T", err)
	}
	if err := c.fail(ctx, pg, false, refs, firstFailed([]*pgconn.Result{ok, ok}), serverErr); err != serverErr {
		t.Fatalf("a failing condition read-back is passed through, got %v", err)
	}
	if err := c.fail(ctx, pg, false, refs[:1], firstFailed([]*pgconn.Result{ok}), serverErr); err != serverErr {
		t.Fatalf("an error past the last statement is passed through, got %v", err)
	}
	// transport errors: a commit-time failure inside a transaction, plain otherwise
	transport := errors.New("connection reset")
	if err := c.fail(ctx, pg, false, refs, firstFailed(nil), transport); err != transport {
		t.Fatalf("got %v", err)
	}
	if err := c.fail(ctx, pg, true, refs, firstFailed(nil), transport); !errors.Is(err, transport) {
		t.Fatalf("got %v", err)
	} else if _, isCommit := err.(*genrt.CommitError); !isCommit {
		t.Fatalf("a transport error inside a transaction has an unknown outcome and must not be retried: %T", err)
	}
}

// If even the ROLLBACK cannot be delivered the connection is closed; database/sql then discards it at the
// next checkout because ResetSession reports ErrBadConn.
func TestFailClosesAConnectionThatCannotBeRolledBack(t *testing.T) {
	t.Parallel()
	c, done := rawConn(t)
	defer done()
	pg := c.Conn.Conn().PgConn()
	ctx := context.Background()
	if v, err := pg.Exec(ctx, "SELECT version()").ReadAll(); err != nil || strings.Contains(string(v[0].Rows[0][0]), "CockroachDB") {
		t.Skip("needs pg_terminate_backend (PostgreSQL)")
	}
	if _, err := pg.Exec(ctx, "BEGIN").ReadAll(); err != nil || pg.TxStatus() != 'T' {
		t.Fatalf("BEGIN: %v, status %c", err, pg.TxStatus())
	}
	var pid int
	res, err := pg.Exec(ctx, "SELECT pg_backend_pid()").ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	pid = int(parseInt(t, res[0].Rows[0][0]))

	killer, err := pgx.Connect(ctx, firstDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer killer.Close(ctx)
	if _, err := killer.Exec(ctx, "SELECT pg_terminate_backend($1)", pid); err != nil {
		t.Fatal(err)
	}
	// the signal is asynchronous: wait until the backend is gone, so that the ROLLBACK cannot reach it first
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		var alive bool
		if err := killer.QueryRow(ctx, "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE pid = $1)", pid).Scan(&alive); err != nil {
			t.Fatal(err)
		}
		if !alive {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("backend %d is still there", pid)
		}
	}

	got := c.fail(ctx, pg, true, nil, firstFailed(nil), &pgconn.PgError{Code: "40001"})
	if got == nil || !pg.IsClosed() || !errors.Is(c.ResetSession(ctx), driver.ErrBadConn) {
		t.Fatalf("err = %v, closed = %v", got, pg.IsClosed())
	}
	if err := c.ExecPipeline(ctx, nil); !errors.Is(err, driver.ErrBadConn) {
		t.Fatalf("a closed connection must report ErrBadConn, got %v", err)
	}
}

// A statement that ends the session (a FATAL error: here its backend terminated) fails the batch with that error,
// a known rollback, not with the lost connection the read of the Sync behind it then meets: the session took its
// transaction with it, the COMMIT never ran.
func TestFatalErrorAheadOfTheCommitIsTheBatchsError(t *testing.T) {
	t.Parallel()
	c, done := rawConn(t)
	defer done()
	pg := c.Conn.Conn().PgConn()
	ctx := context.Background()
	v, err := pg.Exec(ctx, "SELECT version()").ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	version := string(v[0].Rows[0][0])
	if !strings.HasPrefix(version, "PostgreSQL") || strings.Contains(version, "-YB-") {
		t.Skip("needs pg_terminate_backend of its own backend (PostgreSQL)")
	}
	ops := []genrt.PipelineOp{{SQL: "SELECT pg_terminate_backend(pg_backend_pid())",
		Decorators: genrt.OpDecorators{AssertRows: -1}}}
	err = c.ExecTxPipeline(ctx, nil, ops)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "57P01" || errors.As(err, new(*genrt.CommitError)) {
		t.Fatalf("err = %v (%T), want the FATAL 57P01 itself", err, err)
	}
	if !pg.IsClosed() {
		t.Fatal("the connection outlived its session")
	}
}

// firstDSN returns the DSN of the first selected engine (SQLGEN_ENGINES, as in the integration module).
func firstDSN(t testing.TB) string {
	t.Helper()
	sel := strings.Split(strings.TrimSpace(os.Getenv("SQLGEN_ENGINES")), ",")
	for _, e := range [][2]string{{"postgres15", "SQLGEN_POSTGRES15_DSN"}, {"postgres18", "SQLGEN_POSTGRES18_DSN"}, {"cockroach", "SQLGEN_COCKROACH_DSN"}, {"yugabyte", "SQLGEN_YUGABYTE_DSN"}} {
		if sel[0] != "" && !slices.Contains(sel, e[0]) {
			continue
		}
		if dsn := os.Getenv(e[1]); dsn != "" {
			return dsn
		}
	}
	t.Skip("no PostgreSQL-protocol DSN configured")
	return ""
}

func parseInt(t *testing.T, b []byte) int64 {
	t.Helper()
	var n int64
	for _, c := range b {
		n = n*10 + int64(c-'0')
	}
	return n
}

func TestSettingsChecksPlacement(t *testing.T) {
	t.Parallel()
	read := func(q string) genrt.PipelineOp {
		return genrt.PipelineOp{SQL: q, HasResultCols: true, Decorators: genrt.OpDecorators{AssertRows: -1}}
	}
	write := func(q string) genrt.PipelineOp {
		return genrt.PipelineOp{SQL: q, Decorators: genrt.OpDecorators{AssertRows: -1}}
	}
	for _, tc := range []struct {
		name      string
		dateStyle string
		userTx    bool
		ops       []genrt.PipelineOp
		check     int
		after     bool
		reason    string // of the decline
	}{
		{"writes only", "SQL, DMY", false, []genrt.PipelineOp{write("UPDATE t SET datestyle = 1")}, -1, false, ""},
		{"one read", "ISO, MDY", false, []genrt.PipelineOp{read("SELECT 1")}, 0, false, ""},
		{"read then write", "", true, []genrt.PipelineOp{read("SELECT 1"), write("DELETE FROM t")}, 0, false, ""},
		{"two reads", "ISO", false, []genrt.PipelineOp{read("SELECT 1"), read("SELECT 2")}, 0, true, ""},
		{"write then read", "ISO", false, []genrt.PipelineOp{write("DELETE FROM t"), read("SELECT 1")}, 0, true, ""},
		{"preamble", "ISO", false, []genrt.PipelineOp{write(" -- a\n set transaction read only"), write("/* b */LOCK t"), read("SELECT 1")}, 2, false, ""},
		{"preamble in a caller's", "ISO", true, []genrt.PipelineOp{write("LOCK TABLE t"), write("SET LOCAL x = 1"), read("SELECT 1")}, 2, false, ""},
		{"lock behind a read in a caller's", "ISO", true, []genrt.PipelineOp{read("SELECT 1"), write("LOCK TABLE t"), read("SELECT 2")}, 0, true, ""},
		{"set transaction in a caller's", "ISO", true, []genrt.PipelineOp{write("SET\tTRANSACTION READ ONLY"), read("SELECT 1")}, 0, false, "SET TRANSACTION"},
		{"transaction mode in a caller's", "ISO", true, []genrt.PipelineOp{write("SET LOCAL transaction_read_only = on"), read("SELECT 1")}, 0, false, "SET TRANSACTION"},
		{"date style", "German, DMY", false, []genrt.PipelineOp{read("SELECT 1")}, 0, false, "DateStyle"},
		{"named", "ISO", false, []genrt.PipelineOp{read("SELECT 1"), write("select SET_CONFIG('Extra_Float_Digits', '0', true)")}, 0, false, "names"},
		{"named bytea", "ISO", false, []genrt.PipelineOp{write("RESET bytea_output"), read("SELECT 1")}, 0, false, "names"},
		{"named date style", "ISO", false, []genrt.PipelineOp{read("SELECT current_setting('DateStyle')")}, 0, false, "names"},
	} {
		check, after, err := settingsChecks(tc.dateStyle, tc.userTx, tc.ops)
		if tc.reason != "" {
			if !errors.Is(err, genrt.ErrWireNotApplicable) || !strings.Contains(err.Error(), tc.reason) {
				t.Errorf("%s: %v", tc.name, err)
			}
			continue
		}
		if err != nil || check != tc.check || after != tc.after {
			t.Errorf("%s: check %d, after %v, %v", tc.name, check, after, err)
		}
	}
	for _, q := range []string{"", "settle", "SET", "set_config('a', 'b', true)", "-- SET x", "/* SET x", "SELECT 1",
		"/* /* */ SET */ SELECT 1", "/* a /* b */ LOCK t */ DELETE FROM t", // block comments nest
		"-- c\rUPDATE t\nSET a = 1", // a lone CR ends a line comment on PostgreSQL, not on CockroachDB
	} {
		if precedesQueries(q) {
			t.Errorf("%q precedes queries", q)
		}
	}
	for _, q := range []string{"/* /* nested */ */ SET x = 1", "-- c\r\n LOCK t", "/**/set x = 1", "SET/* /* */ */x = 1",
		"\f\vSET\fLOCAL\vx = 1", "SET\fx = 1", "LOCK\vt"} {
		if !precedesQueries(q) {
			t.Errorf("%q does not precede queries", q)
		}
	}
	if mentionsSetting("SELECT date, extra, bytea FROM t WHERE d = 'datestyl'") {
		t.Error("a column is not a setting")
	}
}

// The front of a batch is encoded once and appended to in place: that gives the bytes encoding the whole
// batch anew would, as long as pgconn.Batch only appends to what it holds, and it costs a batch no buffer.
//
//sqlgen:serial counts the bytes the process allocates
func TestBatchFront(t *testing.T) {
	var names []string
	for f := range reflect.TypeFor[pgconn.Batch]().Fields() {
		names = append(names, f.Name)
	}
	if want := []string{"buf", "statementDescriptions", "resultFormats", "err"}; !slices.Equal(names, want) {
		t.Fatalf("pgconn.Batch holds %v, not %v: is a copy of one still independent of it?", names, want)
	}
	wire := func(b *pgconn.Batch) string { return string(reflect.ValueOf(b).Elem().FieldByName("buf").Bytes()) }
	encode := func(b pgconn.Batch, sqls ...string) pgconn.Batch {
		for _, q := range sqls {
			b.ExecParams(q, nil, nil, nil, nil)
		}
		return b
	}
	c := &conn{}
	for begin, front := range map[string][]string{
		"BEGIN": {"BEGIN", checkSettings},
		"":      {"SAVEPOINT " + settingsSavepoint, checkSettings, "RELEASE SAVEPOINT " + settingsSavepoint},
	} {
		for _, rest := range [][]string{{"SELECT 1"}, {"SELECT 22", "SELECT 333", checkSettings, "COMMIT"}, {"SELECT 4"}} {
			got, want := encode(c.front(begin), rest...), encode(pgconn.Batch{}, append(slices.Clone(front), rest...)...)
			kept := c.fronts[begin]
			if alone := encode(pgconn.Batch{}, front...); wire(&got) != wire(&want) || wire(&kept) != wire(&alone) {
				t.Fatalf("%q then %q: encoded %q, front now %q", begin, rest, wire(&got), wire(&kept))
			}
		}
	}

	// bytes allocated by encoding a one-statement batch
	cost := func(f func()) uint64 {
		defer goruntime.GOMAXPROCS(goruntime.GOMAXPROCS(1))
		const runs = 200
		var before, after goruntime.MemStats
		f()
		goruntime.ReadMemStats(&before)
		for range runs {
			f()
		}
		goruntime.ReadMemStats(&after)
		return (after.TotalAlloc - before.TotalAlloc) / runs
	}
	var sink pgconn.Batch
	unchecked := cost(func() { sink = encode(pgconn.Batch{}, "BEGIN", "SELECT 1", "COMMIT") })
	checked := cost(func() { sink = encode(c.front("BEGIN"), "SELECT 1", "COMMIT") })
	goruntime.KeepAlive(&sink)
	if checked > unchecked+100 {
		t.Errorf("a batch with the settings check allocates %d bytes, one without %d", checked, unchecked)
	}
}

func TestDecodeEscapeBytea(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"": "", "abc": "abc", `\\`: `\`, `a\000\377\\x`: "a\x00\xff\\x", `\012`: "\n",
	} {
		got, err := decodeEscapeBytea([]byte(in))
		if err != nil || got == nil || string(got) != want {
			t.Errorf("%q: %q %v", in, got, err)
		}
	}
	for _, in := range []string{`\`, `\0`, `\00`, `\400`, `\08a`, `ab\x41`} {
		if got, err := decodeEscapeBytea([]byte(in)); err == nil {
			t.Errorf("%q: decoded as %q", in, got)
		}
	}
}

// The runtime reads a capability from its method being there, so an absent one is part of the contract: without
// wire.Flavored the connection gets PostgreSQL SQL. The present ones are asserted next to conn.
func TestConnIsNotFlavored(t *testing.T) {
	t.Parallel()
	if _, ok := any((*conn)(nil)).(wire.Flavored); ok {
		t.Error("conn implements wire.Flavored")
	}
}
