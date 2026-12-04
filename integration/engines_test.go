// Package integration runs sqlgen's runtime and generated code against real database engines.
//
// SQLGEN_ENGINES=postgres15,mysql84 restricts a run to the named engines (CI runs one per job).
// Engines are configured by DSN environment variables (see engines below). Unset engines are skipped
// so `go test ./...` stays hermetic, unless SQLGEN_REQUIRE_ENGINES=1, in which case a missing DSN is
// a failure (CI sets this so the suite can never pass by silently skipping everything).
//
//	make engines-up && make test-engines     # from the repository root
package integration

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen/runtime/rt"
)

type family int

const (
	famPostgres family = iota
	famCockroach
	famMySQL
	famMariaDB
	famTiDB     // MySQL protocol and dialect, its own transaction/retry behaviour and no RETURNING
	famYugabyte // PostgreSQL protocol and dialect (YSQL), distributed: conflicts are mostly resolved server-side
	famSQLite   // only used by the fuzz tests (in-process, no DSN); not part of engines
)

type engine struct {
	name    string
	env     string // DSN environment variable: SQLGEN_<NAME>_DSN (see dsnEnv)
	driver  string
	family  family
	dialect rt.Dialect
}

var engines = []engine{
	newEngine("postgres15", "pgx", famPostgres, rt.DialectDollar),
	newEngine("postgres18", "pgx", famPostgres, rt.DialectDollar),
	newEngine("cockroach", "pgx", famCockroach, rt.DialectDollar),
	newEngine("mysql84", "mysql", famMySQL, rt.DialectQuestion),
	newEngine("mysql97", "mysql", famMySQL, rt.DialectQuestion),
	newEngine("mariadb1011", "mysql", famMariaDB, rt.DialectQuestion),
	newEngine("mariadb123", "mysql", famMariaDB, rt.DialectQuestion),
	newEngine("tidb", "mysql", famTiDB, rt.DialectQuestion),
	newEngine("yugabyte", "pgx", famYugabyte, rt.DialectDollar),
}

// dsnEnv is the DSN environment variable of an engine id: every engine is spelled the same way in the
// compose file, SQLGEN_ENGINES, the CI matrix and here.
func dsnEnv(name string) string { return "SQLGEN_" + strings.ToUpper(name) + "_DSN" }

func newEngine(name, driver string, f family, d rt.Dialect) engine {
	return engine{name: name, env: dsnEnv(name), driver: driver, family: f, dialect: d}
}

// isPG: the PostgreSQL wire protocol and dialect (PostgreSQL, CockroachDB, YugabyteDB: pgxwire applies).
func (e engine) isPG() bool {
	return e.family == famPostgres || e.family == famCockroach || e.family == famYugabyte
}

// isMySQL: the MySQL wire protocol and dialect (MySQL, MariaDB, TiDB: mysqlwire applies).
func (e engine) isMySQL() bool {
	return e.family == famMySQL || e.family == famMariaDB || e.family == famTiDB
}

// forEachEngine runs fn as a subtest against every configured engine.
func forEachEngine(t *testing.T, fn func(t *testing.T, e engine, db *sql.DB)) {
	t.Helper()
	selected := selectedEngines()
	for _, e := range engines {
		if selected != nil && !selected[e.name] {
			continue
		}
		t.Run(e.name, func(t *testing.T) {
			dsn := os.Getenv(e.env)
			if dsn == "" {
				if os.Getenv("SQLGEN_REQUIRE_ENGINES") == "1" {
					t.Fatalf("%s is not set but SQLGEN_REQUIRE_ENGINES=1", e.env)
				}
				t.Skipf("%s not set", e.env)
			}
			db, err := sql.Open(e.driver, dsn)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			t.Cleanup(func() { _ = db.Close() })
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			if err := db.PingContext(ctx); err != nil {
				t.Fatalf("ping %s: %v", e.name, err)
			}
			fn(t, e, db)
		})
	}
}

// reopen returns another pool on e, whose sessions all start from now on.
func reopen(t *testing.T, e engine) *sql.DB {
	t.Helper()
	db, err := sql.Open(e.driver, os.Getenv(e.env))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// eventually waits up to 30 s until cond holds.
func eventually(t testing.TB, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
	}
}

// fastDeadlocks makes the sessions that start from now on in db's database detect deadlocks quickly:
// PostgreSQL only looks after deadlock_timeout (1s by default), which turns deliberate opposing-order
// contention into minutes of waiting.
func fastDeadlocks(t *testing.T, db *sql.DB) {
	t.Helper()
	var name string
	if err := db.QueryRow("SELECT current_database()").Scan(&name); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, fmt.Sprintf("ALTER DATABASE %q SET deadlock_timeout = '20ms'", name))
	t.Cleanup(func() { _, _ = db.Exec(fmt.Sprintf("ALTER DATABASE %q RESET deadlock_timeout", name)) })
}

// selectedEngines parses SQLGEN_ENGINES (comma-separated engine names); nil means all engines.
func selectedEngines() map[string]bool {
	v := strings.TrimSpace(os.Getenv("SQLGEN_ENGINES"))
	if v == "" {
		return nil
	}
	m := map[string]bool{}
	for _, n := range strings.Split(v, ",") {
		m[strings.TrimSpace(n)] = true
	}
	return m
}

var tableSeq atomic.Int64

// uniqueName returns a table name unique to this test process run, so reruns and parallel packages
// never collide and tests need no global cleanup.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s_%d_%d", prefix, os.Getpid(), tableSeq.Add(1))
}

// mustExec runs DDL/DML and fails the test on error.
func mustExec(t testing.TB, db *sql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatalf("exec %q: %v", firstLine(q), err)
	}
}

// makeTable creates a table (dropped on cleanup). ddl uses %s for the table name.
func makeTable(t testing.TB, db *sql.DB, prefix, ddl string) string {
	t.Helper()
	name := uniqueName(prefix)
	mustExec(t, db, fmt.Sprintf(ddl, name))
	t.Cleanup(func() { _, _ = db.Exec("DROP TABLE IF EXISTS " + name) })
	return name
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}
