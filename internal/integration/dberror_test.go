// What the runtime makes of a database error, pinned through its public surface over the drivers' own error
// types, bare and wrapped: every decision it takes on one (retry, commit outcome, what is left of the
// transaction, stale statement). No server: a scripted driver returns the error.
package integration

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"modernc.org/sqlite"
)

// scriptDriver is a connector whose statement, COMMIT or probes answer as told.
type scriptDriver struct {
	stmt, commit error // of a statement named "stmt" (the first time outside a transaction) and of COMMIT
	sent         int
}

func (d *scriptDriver) Connect(context.Context) (driver.Conn, error) { return &scriptConn{d: d}, nil }
func (d *scriptDriver) Driver() driver.Driver                        { return nil }

type scriptConn struct {
	d    *scriptDriver
	inTx bool
}

func (c *scriptConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("no prepare") }
func (c *scriptConn) Close() error                        { return nil }
func (c *scriptConn) Begin() (driver.Tx, error)           { c.inTx = true; return c, nil }
func (c *scriptConn) Commit() error                       { c.inTx = false; return c.d.commit }
func (c *scriptConn) Rollback() error                     { c.inTx = false; return nil }

func (c *scriptConn) ExecContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	switch {
	case q == "BEGIN": // SQLite's answer inside a transaction: it has not rolled it back
		return nil, errors.New("cannot start a transaction within a transaction")
	case strings.HasPrefix(q, "stmt"):
		c.d.sent++
		if c.inTx || c.d.sent == 1 {
			return nil, c.d.stmt
		}
	}
	return driver.RowsAffected(0), nil
}

// QueryContext answers MySQL's probe: innodb_rollback_on_timeout is off.
func (c *scriptConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &oneValue{v: "0"}, nil
}

type oneValue struct {
	v    string
	done bool
}

func (r *oneValue) Columns() []string { return []string{"v"} }
func (r *oneValue) Close() error      { return nil }
func (r *oneValue) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done, dest[0] = true, r.v
	return nil
}

var scriptStatements = func() (s [4]*genrt.QueryDescriptor) {
	for i, e := range []genrt.Engine{genrt.EnginePostgres, genrt.EngineCockroachDB, genrt.EngineMySQL, genrt.EngineSQLite} {
		s[i] = genrt.RegisterDescriptor(e, &genrt.QueryDescriptor{Name: "stmt", StaticSQL: "stmt"})
	}
	return s
}()

func execScript(ctx context.Context, h sqlgen.Handle, d *genrt.QueryDescriptor) error {
	t := genrt.TargetOf(h)
	_, err := t.Cache.Exec(ctx, t.DB, t.TxCache, false, genrt.MakeVariantKey(d.StmtID, 0, 0, 0), d.StmtID, 0, 0, nil,
		genrt.DialectDollar, d, &genrt.RenderInput{})
	return err
}

// verdicts lists what the runtime decides about err:
//
//	retry, retry@commit   IsRetryableTxError, before and during the COMMIT
//	app, stmt, commit     InTx runs again when err is the callback's own, a statement's, the COMMIT's
//	refused               a COMMIT that failed with it committed nothing (else the outcome is unknown)
//	four letters          what a statement failing with it leaves, on postgres, cockroach, mysql, sqlite:
//	                      K the transaction goes on, L the (nested) level is lost, W the whole transaction is
//	stale, rerun          the statement gets a new text; and is sent again at once
func verdicts(t *testing.T, err error) string {
	ctx := context.Background()
	var out []string
	add := func(ok bool, word string) {
		if ok {
			out = append(out, word)
		}
	}
	add(genrt.IsRetryableTxError(err, false), "retry")
	add(genrt.IsRetryableTxError(err, true), "retry@commit")

	open := func(d *scriptDriver) (*sql.DB, *sqlgen.DB) {
		db := sql.OpenDB(d)
		h := sqlgen.Open(db)
		t.Cleanup(func() { _, _ = h.Close(), db.Close() })
		return db, h
	}
	once := sqlgen.WithTxRetry(sqlgen.TxRetryPolicy{MaxRetries: 1, BaseDelay: time.Nanosecond})
	again := func(d *scriptDriver, fn func(tx *sqlgen.Tx) error) bool {
		_, h := open(d)
		attempts := 0
		_ = h.InTx(ctx, func(tx *sqlgen.Tx) error { attempts++; return fn(tx) }, once)
		return attempts == 2
	}
	add(again(&scriptDriver{}, func(*sqlgen.Tx) error { return err }), "app")
	add(again(&scriptDriver{stmt: err}, func(tx *sqlgen.Tx) error { return execScript(ctx, tx, scriptStatements[0]) }), "stmt")
	add(again(&scriptDriver{commit: err}, func(*sqlgen.Tx) error { return nil }), "commit")

	db, _ := open(&scriptDriver{commit: err})
	tx, berr := db.BeginTx(ctx, nil)
	if berr != nil {
		t.Fatal(berr)
	}
	add(!errors.Is(genrt.CommitTx(ctx, tx), genrt.ErrCommitOutcomeUnknown), "refused")

	damage := ""
	for _, d := range scriptStatements {
		_, h := open(&scriptDriver{stmt: err})
		level := "K"
		whole := h.InTx(ctx, func(tx *sqlgen.Tx) error {
			if nested := tx.InTx(ctx, func(n *sqlgen.Tx) error { _ = execScript(ctx, n, d); return nil }); nested != nil {
				level = "L"
			}
			return nil
		})
		if whole != nil {
			level = "W"
		}
		damage += level
	}
	out = append(out, damage)

	script := &scriptDriver{stmt: err}
	_, h := open(script)
	_ = execScript(ctx, h, scriptStatements[0])
	add(h.CacheStats().Invalidations == 1, "stale")
	add(h.CacheStats().Invalidations == 1 && script.sent == 2, "rerun")
	return strings.Join(out, " ")
}

// sqliteErrors provokes real errors of modernc.org/sqlite, whose type cannot be built.
func sqliteErrors(t *testing.T) map[int]error {
	dsn := "file:" + filepath.Join(t.TempDir(), "errors.db") + "?_pragma=busy_timeout(0)&_pragma=journal_mode(wal)"
	conn := func(dsn string) *sql.Conn {
		db, err := sql.Open("sqlite", dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		c, err := db.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	a, b := conn(dsn), conn(dsn)
	out := map[int]error{}
	run := func(c *sql.Conn, q string) {
		if _, err := c.ExecContext(context.Background(), q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	fail := func(c *sql.Conn, q string) {
		_, err := c.ExecContext(context.Background(), q)
		var se *sqlite.Error
		if !errors.As(err, &se) {
			t.Fatalf("%s: %v", q, err)
		}
		out[se.Code()] = err
	}
	run(a, "CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB)")
	run(a, "INSERT INTO t (id) VALUES (1)")
	fail(a, "INSERT INTO t (id) VALUES (1)")
	fail(a, "not sql")
	run(a, "BEGIN")
	run(a, "SELECT * FROM t")
	run(b, "BEGIN IMMEDIATE")
	run(b, "INSERT INTO t (id) VALUES (2)")
	fail(a, "BEGIN IMMEDIATE") // within a transaction: SQLITE_ERROR again
	run(a, "ROLLBACK")
	fail(a, "BEGIN IMMEDIATE") // SQLITE_BUSY
	run(a, "BEGIN")
	run(a, "SELECT * FROM t")
	run(b, "COMMIT")
	fail(a, "INSERT INTO t (id) VALUES (3)") // SQLITE_BUSY_SNAPSHOT
	run(a, "ROLLBACK")
	run(a, "PRAGMA max_page_count = 2")
	fail(a, "INSERT INTO t (v) VALUES (zeroblob(100000))") // SQLITE_FULL
	return out
}

// The errors of drivers the module does not have, by the methods and fields the runtime reads.
type (
	codeError   int    // a Code method: other SQLite drivers, MySQL-family drivers
	numberError uint16 // a Number method
	stateError  string // an SQLState method
	pqError     struct{ State, Routine, Where string }
	unsentError struct{ safe bool }
)

func (e codeError) Error() string     { return "driver error" }
func (e codeError) Code() int         { return int(e) }
func (e numberError) Error() string   { return "driver error" }
func (e numberError) Number() uint16  { return uint16(e) }
func (e stateError) Error() string    { return "driver error" }
func (e stateError) SQLState() string { return string(e) }
func (e *pqError) Error() string      { return "pq: refused" }
func (e *pqError) SQLState() string   { return e.State }
func (e unsentError) Error() string   { return "not sent" }
func (e unsentError) SafeToRetry() bool {
	return e.safe
}

func TestDriverErrorVerdicts(t *testing.T) {
	t.Parallel()
	pg := func(code string) error { return &pgconn.PgError{Severity: "ERROR", Code: code, Message: "m"} }
	plan := func(code, routine, where string) error {
		return &pgconn.PgError{Severity: "ERROR", Code: code, Message: "cached plan must not change result type", Routine: routine, Where: where}
	}
	// A message in another language, as a server with lc_messages set sends it.
	my := func(n uint16, state string) error {
		e := &mysql.MySQLError{Number: n, Message: "Fehler"}
		copy(e.SQLState[:], state)
		return e
	}
	lite := sqliteErrors(t)
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"pg serialization", pg("40001"), "retry retry@commit app stmt commit refused WWKK"},
		{"pg deadlock", pg("40P01"), "retry retry@commit app stmt commit refused WWKK"},
		{"pg lock not available", pg("55P03"), "retry retry@commit app stmt commit refused LLKK"},
		{"pg completion unknown", pg("40003"), "WWKK"},
		{"pg unique", pg("23505"), "refused LLKK"},
		{"pg in failed transaction", pg("25P02"), "refused LLKK"},
		{"pg canceled", pg("57014"), "LWKK"},
		{"pg terminated", pg("57P01"), "WWKK"},
		{"pg transaction timeout", pg("25P04"), "WWKK"},
		{"pg internal", pg("XX000"), "LLKK"},
		{"pg connection failure", pg("08006"), "LLKK"},
		{"pg stale plan", plan("0A000", "RevalidateCachedQuery", ""), "stmt commit refused LLKK stale rerun"},
		{"pg stale plan, no routine", plan("0A000", "", ""), "refused LLKK stale"},
		{"pg stale plan in a function", plan("0A000", "RevalidateCachedQuery", "PL/pgSQL"), "refused LLKK"},
		{"pg unsupported", pg("0A000"), "refused LLKK"},
		{"pg statement gone", plan("26000", "FetchPreparedStatement", ""), "stmt LLKK stale rerun"},
		{"pg statement gone, no routine", pg("26000"), "LLKK stale"},
		{"pq stale plan", &pqError{"0A000", "RevalidateCachedQuery", ""}, "stmt commit refused LLKK stale rerun"},
		{"pgx commit rollback", pgx.ErrTxCommitRollback, "refused KKKK"},

		{"mysql deadlock", my(1213, "40001"), "retry retry@commit app stmt commit refused LLWK"},
		{"mysql deadlock, no state", my(1213, ""), "retry retry@commit app stmt commit refused LLWK"},
		{"mysql lock wait", my(1205, "HY000"), "retry retry@commit app stmt commit refused LLKK"},
		{"mariadb record changed", my(1020, "HY000"), "retry retry@commit app stmt commit refused LLWK"},
		{"tidb write conflict", my(9007, "HY000"), "retry retry@commit app stmt commit refused LLWK"},
		{"tidb kv retry", my(8022, "HY000"), "retry retry@commit app stmt commit refused LLWK"},
		{"tidb schema changed", my(8028, "HY000"), "refused KKWK"},
		{"mysql lock table full", my(1206, "HY000"), "refused KKWK"},
		{"mysql duplicate", my(1062, "23000"), "refused KKKK"},
		{"tidb catch-all", my(1105, "HY000"), "KKKK"},
		{"mysql storage engine", my(1030, "HY000"), "KKKK"},
		{"mysql invalid connection", mysql.ErrInvalidConn, "retry stmt WWWW"},

		{"sqlite busy", lite[5], "retry retry@commit app stmt commit refused LLKK"},
		{"sqlite busy snapshot", lite[517], "retry retry@commit app stmt commit refused LLKK"},
		{"sqlite unique", lite[1555], "refused KKKK"},
		{"sqlite full", lite[13], "refused KKKK"},
		{"sqlite error", lite[1], "KKKK"},

		{"Code busy", codeError(5), "retry retry@commit stmt commit refused LLKK"},
		{"Code busy recovery", codeError(261), "retry retry@commit stmt commit refused LLKK"},
		{"Code deadlock", codeError(1213), "retry retry@commit stmt commit refused LLWK"},
		{"Code storage engine", codeError(1030), "retry retry@commit stmt LLKK"},
		{"Code other", codeError(7), "KKKK"},
		{"Number deadlock", numberError(1213), "retry retry@commit app stmt commit refused LLWK"},
		{"Number duplicate", numberError(1062), "refused KKKK"},
		{"SQLState serialization", stateError("40001"), "retry retry@commit app stmt commit refused WWKK"},
		{"SQLState empty", stateError(""), "KKKK"},
		{"SQLState short", stateError("22"), "LLKK"},

		{"message deadlock", errors.New("deadlock detected"), "retry retry@commit stmt WWKK"},
		{"message restart", errors.New("restart transaction"), "retry retry@commit stmt WWKK"},
		{"message locked", errors.New("database is locked"), "retry retry@commit stmt commit refused LLKK"},
		{"message other", errors.New("boom"), "KKKK"},
		{"bad connection", driver.ErrBadConn, "retry stmt WWWW"},
		{"eof", io.ErrUnexpectedEOF, "retry stmt WWWW"},
		{"network", &net.OpError{Op: "read", Err: errors.New("reset")}, "retry stmt WWWW"},
		{"conn closed", errors.New("conn closed"), "retry stmt WWWW"},
		{"canceled", context.Canceled, "KKKK"},
		{"deadline", context.DeadlineExceeded, "KKKK"},
		{"tx done", sql.ErrTxDone, "refused KKKK"},
		{"unsent", unsentError{true}, "refused KKKK"},
		{"maybe sent", unsentError{false}, "KKKK"},
		{"committed, unreadable", fmt.Errorf("%w: %w", genrt.ErrCommittedResultUnreadable, pg("40001")), "refused WWKK"},
		{"commit unknown", fmt.Errorf("%w: %w", genrt.ErrCommitOutcomeUnknown, pg("40001")), "WWKK"},

		// Several codes: the retry loop takes any transient one, a COMMIT is refused only by all of them, and the
		// other decisions go by the first.
		{"unique then serialization", errors.Join(pg("23505"), pg("40001")), "retry retry@commit app stmt commit refused LLKK"},
		{"serialization then unique", errors.Join(pg("40001"), pg("23505")), "retry retry@commit app stmt commit refused WWKK"},
		{"unknown then serialization", errors.Join(pg("XX000"), pg("40001")), "retry retry@commit app stmt LLKK"},
		{"unique then deadlock", errors.Join(my(1062, ""), my(1213, "")), "retry retry@commit app stmt commit refused LLKK"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			if c.err == nil {
				t.Fatal("no such error")
			}
			for form, err := range map[string]error{
				"bare":    c.err,
				"wrapped": fmt.Errorf("query: %w", c.err),
				"joined":  errors.Join(errors.New("cleanup failed"), c.err),
			} {
				if got := verdicts(t, err); got != c.want {
					t.Errorf("%s: %q, want %q", form, got, c.want)
				}
			}
		})
	}
}
