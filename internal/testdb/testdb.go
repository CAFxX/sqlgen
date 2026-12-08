// Package testdb gives the engine tests of the repository's modules databases of their own, so that tests
// which create the same tables can run side by side, and counts the network turns those tests assert
// (CountTurns).
//
// An engine is named as in docker-compose.yml (postgres18, cockroach, yugabyte, mysql84, mariadb123, tidb, ...)
// and its server by the DSN of its compose database. The test binary registers the database/sql drivers: "pgx"
// for the PostgreSQL protocol, "mysql" for the MySQL one.
//
// Creating and dropping a database is cheap everywhere but on YugabyteDB, which takes over ten seconds to drop
// one: there the databases are emptied and handed to the next test, and dropped when the run ends (Main), unless
// SQLGEN_KEEP_TEST_DATABASES=1 says the server is thrown away as a whole (CI).
package testdb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

type family int

const (
	postgres family = iota
	cockroach
	yugabyte
	mysql // MySQL, MariaDB and TiDB
)

func familyOf(engine string) (family, error) {
	for prefix, f := range map[string]family{
		"postgres": postgres, "cockroach": cockroach, "yugabyte": yugabyte,
		"mysql": mysql, "mariadb": mysql, "tidb": mysql,
	} {
		if strings.HasPrefix(engine, prefix) {
			return f, nil
		}
	}
	return 0, fmt.Errorf("testdb: unknown engine %q", engine)
}

// Manager hands out the test databases of one run.
type Manager struct {
	open  func(driver, dsn string) (*sql.DB, error)
	keep  bool   // leave the pooled databases behind (Close)
	runID string // tells the databases of this run from those of any other one against the same servers

	mu      sync.Mutex
	seq     int
	servers map[string]*server // by DSN
}

type server struct {
	family family
	dsn    string
	admin  *sql.DB  // connected to the database of dsn
	idle   []string // pooled databases no test is using (guarded by Manager.mu)
}

// NewManager returns a Manager that connects with open; keep leaves pooled databases behind.
func NewManager(open func(driver, dsn string) (*sql.DB, error), keep bool) *Manager {
	return &Manager{
		open: open, keep: keep, servers: map[string]*server{},
		runID: fmt.Sprintf("%d_%x", os.Getpid(), uint32(time.Now().UnixNano())),
	}
}

var run = NewManager(sql.Open, os.Getenv("SQLGEN_KEEP_TEST_DATABASES") == "1")

// Own is Manager.Own on the databases of this test binary, whose TestMain must be Main.
func Own(t testing.TB, engine, dsn string) string {
	t.Helper()
	return run.Own(t, engine, dsn)
}

// Main is the TestMain of a package whose tests call Own: it runs them and drops the databases still pooled.
func Main(m interface{ Run() int }) { os.Exit(run.main(m)) }

func (m *Manager) main(tests interface{ Run() int }) int {
	code := tests.Run()
	if err := m.Close(); err != nil {
		fmt.Fprintln(os.Stderr, "dropping the test databases:", err)
		code = max(code, 1)
	}
	return code
}

// Own returns the DSN of an empty database of t's own on the server of engine, whose DSN is dsn. The database
// is removed (or emptied for the next test) when t ends, whether or not t failed; register what uses it later,
// so that it is closed first.
func (m *Manager) Own(t testing.TB, engine, dsn string) string {
	t.Helper()
	s, err := m.server(engine, dsn)
	if err != nil {
		t.Fatalf("%s: %v", engine, err)
		return ""
	}
	name, err := m.take(s)
	if err != nil {
		t.Fatalf("%s: a database for the test: %v", engine, err)
		return ""
	}
	t.Cleanup(func() {
		if err := m.release(s, name); err != nil {
			t.Errorf("%s: release database %s: %v", engine, name, err)
		}
	})
	own, err := WithDatabase(engine, dsn, name)
	if err != nil {
		t.Fatalf("%s: %v", engine, err)
	}
	return own
}

func (m *Manager) server(engine, dsn string) (*server, error) {
	f, err := familyOf(engine)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if s := m.servers[dsn]; s != nil {
		return s, nil
	}
	admin, err := m.open(driverOf(f), dsn)
	if err != nil {
		return nil, err
	}
	s := &server{family: f, dsn: dsn, admin: admin}
	m.servers[dsn] = s
	return s, nil
}

func driverOf(f family) string {
	if f == mysql {
		return "mysql"
	}
	return "pgx"
}

func (m *Manager) take(s *server) (string, error) {
	m.mu.Lock()
	if n := len(s.idle); n > 0 {
		name := s.idle[n-1]
		s.idle = s.idle[:n-1]
		m.mu.Unlock()
		return name, nil
	}
	m.seq++
	name := fmt.Sprintf("sgt_%s_%d", m.runID, m.seq)
	m.mu.Unlock()
	return name, s.ddl("CREATE DATABASE " + name)
}

func (m *Manager) release(s *server, name string) error {
	if s.family != yugabyte {
		return s.drop(name)
	}
	if err := m.empty(s, name); err != nil {
		return errors.Join(fmt.Errorf("empty it: %w", err), s.drop(name))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	s.idle = append(s.idle, name)
	return nil
}

func (s *server) drop(name string) error {
	q := "DROP DATABASE IF EXISTS " + name
	switch s.family {
	case postgres, yugabyte:
		q += " WITH (FORCE)" // sessions of closed pools may still be on their way out
	case cockroach:
		q += " CASCADE"
	}
	return s.ddl(q)
}

// ddlTimeout bounds one schema change of the manager, retries included.
const ddlTimeout = 3 * time.Minute

// ddl runs a statement on the admin connection, again while it collides with a concurrent schema change.
func (s *server) ddl(q string) error {
	ctx, cancel := context.WithTimeout(context.Background(), ddlTimeout)
	defer cancel()
	return retrySchemaChange(ctx, s.admin, q)
}

// retrySchemaChange runs q again while YugabyteDB refuses it because another session changed the catalog.
func retrySchemaChange(ctx context.Context, db *sql.DB, q string) error {
	for wait := 10 * time.Millisecond; ; wait = min(2*wait, time.Second) {
		_, err := db.ExecContext(ctx, q)
		if err == nil {
			return nil
		}
		if !catalogConflict(err) {
			return fmt.Errorf("%s: %w", q, err)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", q, err)
		case <-time.After(wait):
		}
	}
}

func catalogConflict(err error) bool {
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "could not serialize access") || strings.Contains(s, "restart read required") ||
		strings.Contains(s, "catalog version")
}

// leftBehind counts what a test left in a PostgreSQL-protocol database.
const leftBehind = `SELECT
	(SELECT COUNT(*) FROM pg_namespace WHERE nspname <> 'public' AND nspname <> 'information_schema' AND nspname NOT LIKE 'pg\_%') +
	(SELECT COUNT(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.oid >= 16384) +
	(SELECT COUNT(*) FROM pg_type y JOIN pg_namespace n ON n.oid = y.typnamespace WHERE n.nspname = 'public' AND y.oid >= 16384) +
	(SELECT COUNT(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'public' AND p.oid >= 16384)`

const userSchemas = `SELECT quote_ident(nspname) FROM pg_namespace WHERE nspname <> 'information_schema' AND nspname NOT LIKE 'pg\_%'`

// empty removes everything a test left in the pooled database name.
func (m *Manager) empty(s *server, name string) (err error) {
	own, err := withPath(s.dsn, name)
	if err != nil {
		return err
	}
	db, err := m.open(driverOf(s.family), own)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	ctx, cancel := context.WithTimeout(context.Background(), ddlTimeout)
	defer cancel()
	var left int
	if err := db.QueryRowContext(ctx, leftBehind).Scan(&left); err != nil || left == 0 {
		return err
	}
	schemas, err := column(ctx, db, userSchemas)
	if err != nil {
		return err
	}
	for _, q := range []string{"DROP SCHEMA " + strings.Join(schemas, ", ") + " CASCADE", "CREATE SCHEMA public"} {
		if err := retrySchemaChange(ctx, db, q); err != nil {
			return err
		}
	}
	return nil
}

// column returns the values of the one column q selects.
func column(ctx context.Context, db *sql.DB, q string) (out []string, err error) {
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// Close drops the databases still pooled (unless the Manager keeps them) and closes the admin connections.
func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for _, s := range m.servers {
		wg.Go(func() {
			var failed []error
			if !m.keep {
				for _, name := range s.idle {
					failed = append(failed, s.drop(name))
				}
			}
			failed = append(failed, s.admin.Close())
			mu.Lock()
			defer mu.Unlock()
			errs = append(errs, failed...)
		})
	}
	wg.Wait()
	clear(m.servers)
	return errors.Join(errs...)
}

// WithDatabase returns dsn, a DSN of engine, naming the database name instead of its own.
func WithDatabase(engine, dsn, name string) (string, error) {
	f, err := familyOf(engine)
	if err != nil {
		return "", err
	}
	if f != mysql {
		return withPath(dsn, name)
	}
	// user:password@net(address)/database?parameters: the database follows the last slash
	slash := strings.LastIndexByte(dsn, '/')
	if slash < 0 {
		return "", fmt.Errorf("testdb: MySQL DSN %q has no /database", dsn)
	}
	params := ""
	if q := strings.IndexByte(dsn[slash:], '?'); q >= 0 {
		params = dsn[slash+q:]
	}
	return dsn[:slash+1] + name + params, nil
}

// withPath is WithDatabase for the PostgreSQL protocol: a URL or a keyword=value DSN.
func withPath(dsn, name string) (string, error) {
	if !strings.Contains(dsn, "://") {
		return dsn + " dbname=" + name, nil // the last setting wins
	}
	u, err := url.Parse(dsn)
	if err != nil {
		return "", fmt.Errorf("testdb: %w", err)
	}
	u.Path, u.RawPath = "/"+name, ""
	// a database named in the query would override the path
	if q := u.Query(); q.Has("dbname") || q.Has("database") {
		q.Del("dbname")
		q.Del("database")
		u.RawQuery = q.Encode()
	}
	return u.String(), nil
}
