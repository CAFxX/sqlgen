// Package integration runs sqlgen's runtime and generated code against real database engines.
//
// SQLGEN_ENGINES=postgres15,mysql84 restricts a run to the named engines (CI runs one per job, or a pair of them
// on one runner).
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
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/internal/testdb"
	"github.com/CAFxX/sqlgen/wire/pgxwire"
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
	dialect genrt.Dialect

	// Set on the engine a test is given: the DSN of the test's own database (testdb.Own), and whether
	// the pool it was given is pgxwire's (forEachFuzzEngine).
	dsn  string
	wire bool
}

var engines = []engine{
	newEngine("postgres15", "pgx", famPostgres, genrt.DialectDollar),
	newEngine("postgres18", "pgx", famPostgres, genrt.DialectDollar),
	newEngine("cockroach", "pgx", famCockroach, genrt.DialectDollar),
	newEngine("mysql84", "mysql", famMySQL, genrt.DialectQuestion),
	newEngine("mysql97", "mysql", famMySQL, genrt.DialectQuestion),
	newEngine("mariadb1011", "mysql", famMariaDB, genrt.DialectQuestion),
	newEngine("mariadb123", "mysql", famMariaDB, genrt.DialectQuestion),
	newEngine("tidb", "mysql", famTiDB, genrt.DialectQuestion),
	newEngine("yugabyte", "pgx", famYugabyte, genrt.DialectDollar),
}

// dsnEnv is the DSN environment variable of an engine id: every engine is spelled the same way in the
// compose file, SQLGEN_ENGINES, the CI matrix and here.
func dsnEnv(name string) string { return "SQLGEN_" + strings.ToUpper(name) + "_DSN" }

func newEngine(name, driver string, f family, d genrt.Dialect) engine {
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

// processlist is the table listing the sessions of a MySQL-protocol server and the statement each is running
// (columns id, db, command, info, ...). MySQL's information_schema.processlist converts the text of every
// session's statement to utf8mb3, so as long as any session on the server runs text that is not valid UTF-8 (the
// escaping tests send such text on purpose) its queries fail with error 3854 (MySQL 9.7; 8.4 never does);
// performance_schema.processlist has the same columns and no such conversion, but cuts INFO to 1024 bytes, so
// a poll searches the start of a statement only. MariaDB has no performance_schema.processlist.
func (e engine) processlist() string {
	if e.family == famMySQL {
		return "performance_schema.processlist"
	}
	return "information_schema.processlist"
}

// Every top-level test works in a database of its own on each engine, as does each parallel part of the long
// tests (internal/testdb): they all create the same tables (sg_items, fz_rows) and run side by side.
func TestMain(m *testing.M) { testdb.Main(m) }

// forEachEngine runs fn as a subtest against every configured engine. The engine fn is given names a database
// of the subtest's own (e.dsn), which db is a pool on.
func forEachEngine(t *testing.T, fn func(t *testing.T, e engine, db *sql.DB)) {
	t.Helper()
	forEachServer(t, func(t *testing.T, e engine) {
		e, db := fork(t, e)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := db.PingContext(ctx); err != nil {
			t.Fatalf("ping %s: %v", e.name, err)
		}
		fn(t, e, db)
	})
}

// forEachServer is forEachEngine without the database: for tests whose parallel parts each take their own
// (fork, inLanes), and which would only hold one more while those run.
func forEachServer(t *testing.T, fn func(t *testing.T, e engine)) {
	t.Helper()
	selected := selectedEngines()
	for _, e := range engines {
		if selected != nil && !selected[e.name] {
			continue
		}
		t.Run(e.name, func(t *testing.T) {
			if os.Getenv(e.env) == "" {
				if os.Getenv("SQLGEN_REQUIRE_ENGINES") == "1" {
					t.Fatalf("%s is not set but SQLGEN_REQUIRE_ENGINES=1", e.env)
				}
				t.Skipf("%s not set", e.env)
			}
			fn(t, e)
		})
	}
}

// pgxwirePools (SQLGEN_PG_POOL=pgxwire, make PG_POOL=pgxwire) makes every pool open gives a PostgreSQL-protocol
// engine a pgxwire one: the whole suite then runs sqlgen's sequential calls in-band (wire/pgxwire/sequential.go),
// and must pass as it does on pgx's stdlib driver.
var pgxwirePools = os.Getenv("SQLGEN_PG_POOL") == "pgxwire"

// open returns a pool of the test's kind on e.dsn, closed when t ends. Every call returns a new one, whose
// sessions all start from now on.
func (e engine) open(t testing.TB) *sql.DB {
	t.Helper()
	var db *sql.DB
	var err error
	if e.wire || pgxwirePools && e.isPG() {
		db, err = pgxwire.OpenDB(e.dsn)
	} else {
		db, err = sql.Open(e.driver, e.dsn)
	}
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// fork returns e with a new database of t's own and a pool on it. The in-process SQLite gets a file of its own.
func fork(t *testing.T, e engine) (engine, *sql.DB) {
	t.Helper()
	if e.family == famSQLite {
		return e, openFzSQLite(t)
	}
	e.dsn = testdb.Own(t, e.name, os.Getenv(e.env))
	return e, e.open(t)
}

// testLanes is how many lanes inLanes spreads the cases of a long test over.
const testLanes = 4

// inLanes runs a long test of independent cases as testLanes subtests that run in parallel, each with a
// database of its own (and a pool on it): run takes the cases lane, lane+testLanes, ...
func inLanes(t *testing.T, e engine, run func(t *testing.T, e engine, db *sql.DB, lane int)) {
	t.Helper()
	for lane := range testLanes {
		t.Run("lane"+strconv.Itoa(lane), func(t *testing.T) {
			t.Parallel()
			le, db := fork(t, e)
			run(t, le, db, lane)
		})
	}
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
