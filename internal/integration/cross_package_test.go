package integration

// Helpers of the cross-package tests (cross_<flavor>_test.go, generated from fixtures/cross_test.go.tmpl).

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/CAFxX/sqlgen"
)

var (
	errCrossOutOfStock = errors.New("out of stock")
	errCrossUnknownSKU = errors.New("unknown sku")
)

// crossFlavor names the generated packages (xpkg/x*<flavor>) whose dialect is e's.
func crossFlavor(e engine) string {
	switch e.family {
	case famPostgres, famCockroach, famYugabyte:
		return "pg"
	case famMySQL, famTiDB:
		return "my"
	case famMariaDB:
		return "md"
	case famSQLite:
		return "sl"
	}
	return ""
}

func crossSetup(t *testing.T, db *sql.DB) {
	t.Helper()
	for _, ddl := range []string{
		"CREATE TABLE xp_products (sku VARCHAR(16) PRIMARY KEY, stock BIGINT NOT NULL)",
		"CREATE TABLE xp_orders (id BIGINT PRIMARY KEY, sku VARCHAR(16) NOT NULL, qty BIGINT NOT NULL)",
		"CREATE TABLE xp_ledger (order_id BIGINT PRIMARY KEY, stock_after BIGINT NOT NULL)",
	} {
		name := strings.Fields(ddl)[2]
		mustExec(t, db, "DROP TABLE IF EXISTS "+name)
		mustExec(t, db, ddl)
		t.Cleanup(func() { _, _ = db.Exec("DROP TABLE IF EXISTS " + name) })
	}
}

func crossReset(t *testing.T, db *sql.DB) {
	t.Helper()
	mustExec(t, db, "DELETE FROM xp_ledger")
	mustExec(t, db, "DELETE FROM xp_orders")
	mustExec(t, db, "DELETE FROM xp_products")
	mustExec(t, db, "INSERT INTO xp_products (sku, stock) VALUES ('A', 5), ('B', 0), ('C', 2)")
}

// crossSnapshot is every table as db (a connection of its own) sees it.
func crossSnapshot(t *testing.T, db *sql.DB) string {
	t.Helper()
	var b strings.Builder
	for _, q := range []string{
		"SELECT sku, stock FROM xp_products ORDER BY sku",
		"SELECT id, sku, qty FROM xp_orders ORDER BY id",
		"SELECT order_id, stock_after FROM xp_ledger ORDER BY order_id",
	} {
		rows, err := db.Query(q)
		if err != nil {
			t.Fatal(err)
		}
		cols, _ := rows.Columns()
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		b.WriteString("  ")
		for rows.Next() {
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			for _, v := range vals {
				if bs, ok := v.([]byte); ok {
					v = string(bs)
				}
				fmt.Fprint(&b, v, " ")
			}
			b.WriteString("| ")
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		b.WriteString("\n")
	}
	return b.String()
}

// crossSKUs is the oracle of a Pick query: the skus whose stock satisfies cond, in order.
func crossSKUs(t *testing.T, db *sql.DB, cond string) string {
	t.Helper()
	rows, err := db.Query("SELECT sku FROM xp_products WHERE " + cond + " ORDER BY sku")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		out = append(out, s)
	}
	return strings.Join(out, ",")
}

func crossErr(err error) string {
	var ae *sqlgen.AssertionError
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, errCrossOutOfStock):
		return "aborted: out of stock"
	case errors.Is(err, errCrossUnknownSKU):
		return "aborted: unknown sku"
	case errors.As(err, &ae):
		return fmt.Sprintf("assertion failed: %s.%s, operation %d, got %d", ae.Package, ae.Statement, ae.Op, ae.Got)
	}
	return "error: " + err.Error()
}

// crossTransient is a retryable failure (SQLSTATE 40001) that the test raises itself where the engine cannot
// be made to.
type crossTransient struct{}

func (crossTransient) Error() string    { return "forced serialization failure (SQLSTATE 40001)" }
func (crossTransient) SQLState() string { return "40001" }

// crossForceRetry returns what a scope runs to fail once with a retryable error after its work: on
// PostgreSQL a real server-side serialization failure (a function that raises SQLSTATE 40001 the first time
// it is called after the call below, counted by a sequence, which a rollback does not undo), crossTransient
// elsewhere. e is nil for SQLite.
func crossForceRetry(t *testing.T, e *engine, db *sql.DB) func(context.Context, *sql.Tx) error {
	t.Helper()
	if e == nil || e.family != famPostgres {
		return func(context.Context, *sql.Tx) error { return crossTransient{} }
	}
	mustExec(t, db, "DROP FUNCTION IF EXISTS xp_fail_once()")
	mustExec(t, db, "DROP SEQUENCE IF EXISTS xp_once")
	mustExec(t, db, "CREATE SEQUENCE xp_once")
	mustExec(t, db, `CREATE FUNCTION xp_fail_once() RETURNS bigint LANGUAGE plpgsql AS $$
		BEGIN
			IF nextval('xp_once') = 1 THEN
				RAISE EXCEPTION 'forced serialization failure' USING ERRCODE = '40001';
			END IF;
			RETURN 0;
		END $$`)
	t.Cleanup(func() {
		_, _ = db.Exec("DROP FUNCTION IF EXISTS xp_fail_once()")
		_, _ = db.Exec("DROP SEQUENCE IF EXISTS xp_once")
	})
	return func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "SELECT xp_fail_once()")
		if err == nil {
			err = errors.New("the server did not raise the forced serialization failure")
		}
		return err
	}
}

// crossSQLite opens two pools on one new SQLite database: one to run the scenarios on, one to look at
// the tables from another connection.
func crossSQLite(t *testing.T) (db, qdb *sql.DB) {
	t.Helper()
	dsn := "file:" + filepath.Join(t.TempDir(), "cross.db") + "?_pragma=busy_timeout(20000)"
	for _, p := range []**sql.DB{&db, &qdb} {
		d, err := sql.Open("sqlite", dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = d.Close() })
		*p = d
	}
	return db, qdb
}

// crossFailTurns is what a batch that fails costs on e's single-round-trip driver: its own round trip, in which
// pgxwire's COMMIT behind a Sync of its own and mysqlwire's conditional COMMIT end the transaction, plus a
// ROLLBACK on CockroachDB, where pgxwire keeps a single Sync (DOCS "Failure semantics").
func crossFailTurns(e engine) int64 {
	if e.family == famCockroach {
		return 2
	}
	return 1
}

// crossOpen opens e with a turn-counting dialer, on the single-round-trip driver when wire is set.
func crossOpen(t *testing.T, e engine, wire bool) (*sql.DB, *atomic.Int64) {
	t.Helper()
	if e.isPG() {
		return countingDB(t, e.dsn, wire)
	}
	return myOpenCounted(t, e.dsn, wire, nil)
}
