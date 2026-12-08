// Package testpg gives tests a throwaway PostgreSQL database: created from the server named by
// SQLGEN_POSTGRES18_DSN (a superuser DSN of any PostgreSQL 18), migrated with every module,
// dropped when the test binary exits (Fresh: one for a single test). Nothing but those databases is
// ever touched (the three roles are cluster-wide and created only when missing).
package testpg

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/bootstrap"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/seed"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/tenants"
	"github.com/CAFxX/sqlgen/pgxwire"
	"github.com/CAFxX/sqlgen/runtime"
)

// EnvDSN names the environment variable that holds the superuser DSN of the PostgreSQL server.
const EnvDSN = "SQLGEN_POSTGRES18_DSN"

const dropTimeout = time.Minute

var passwords = bootstrap.Passwords{Owner: "owner-pw", App: "app-pw", Operator: "operator-pw"}

// DB is one throwaway database.
type DB struct {
	Name  string
	admin *sql.DB
	base  *url.URL

	seedOnce sync.Once
	seeded   []seed.Tenant
	seedErr  error
}

var (
	current *DB
	// template is migrated and never used otherwise, so that Fresh can clone it; created on first
	// use.
	template struct {
		sync.Once
		db  *DB
		err error
	}
)

// Run is the body of TestMain: it creates the database (unless no server is configured), runs the
// tests and drops it, failing the run when a database cannot be dropped. Tests get it with Get.
func Run(m *testing.M) int {
	dsn := os.Getenv(EnvDSN)
	if dsn == "" {
		if os.Getenv("SQLGEN_REQUIRE_ENGINES") != "" {
			fmt.Fprintf(os.Stderr, "testpg: %s is not set\n", EnvDSN)
			return 1
		}
		return m.Run()
	}
	d, err := create(context.Background(), dsn)
	if err != nil {
		fmt.Fprintln(os.Stderr, "testpg:", err)
		return 1
	}
	current = d
	code := m.Run()
	var left error
	if template.db != nil {
		left = template.db.drop()
	}
	if err := errors.Join(left, d.drop()); err != nil {
		fmt.Fprintln(os.Stderr, "testpg:", err)
		code = max(code, 1)
	}
	d.admin.Close()
	return code
}

// Get returns the package's database, or skips the test when no server is configured.
func Get(tb testing.TB) *DB {
	tb.Helper()
	if current == nil {
		tb.Skipf("%s is not set", EnvDSN)
	}
	return current
}

// Fresh returns a migrated database of the test's own, cloned from a template and dropped when the
// test ends: for a test whose writes another run of it (-count), or another test, must not find.
func Fresh(tb testing.TB) *DB {
	tb.Helper()
	d := Get(tb)
	ctx := context.Background()
	template.Do(func() { template.db, template.err = migrated(ctx, d.admin, d.base) })
	if template.err != nil {
		tb.Fatal(template.err)
	}
	c, err := newDatabase(ctx, d.admin, d.base, template.db.Name)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { // registered first, so it runs after the pools the test opens are closed
		if err := c.drop(); err != nil {
			tb.Error(err)
		}
	})
	return c
}

func create(ctx context.Context, adminDSN string) (*DB, error) {
	base, err := url.Parse(adminDSN)
	if err != nil {
		return nil, err
	}
	admin, err := sql.Open("pgx", adminDSN)
	if err != nil {
		return nil, err
	}
	if err := bootstrap.ProvisionRoles(ctx, admin, passwords); err != nil {
		return nil, err
	}
	return migrated(ctx, admin, base)
}

// newDatabase creates a database owned by the owner role, as a copy of template.
func newDatabase(ctx context.Context, admin *sql.DB, base *url.URL, template string) (*DB, error) {
	var b [6]byte
	rand.Read(b[:])
	name := "mkt_test_" + hex.EncodeToString(b[:])
	if _, err := admin.ExecContext(ctx, fmt.Sprintf("CREATE DATABASE %s OWNER %s TEMPLATE %s", name,
		platform.RoleOwner, template)); err != nil {
		return nil, err
	}
	return &DB{Name: name, admin: admin, base: base}, nil
}

// migrated creates a database with every module's migrations applied.
func migrated(ctx context.Context, admin *sql.DB, base *url.URL) (*DB, error) {
	d, err := newDatabase(ctx, admin, base, "template1")
	if err != nil {
		return nil, err
	}
	owner, err := sql.Open("pgx", d.DSN(platform.RoleOwner))
	if err == nil {
		err = bootstrap.Migrate(ctx, owner)
		owner.Close()
	}
	if err != nil {
		return nil, errors.Join(err, d.drop())
	}
	return d, nil
}

// drop removes the database; the error names the one left behind on the server.
func (d *DB) drop() error {
	ctx, cancel := context.WithTimeout(context.Background(), dropTimeout)
	defer cancel()
	if _, err := d.admin.ExecContext(ctx, fmt.Sprintf("DROP DATABASE IF EXISTS %s WITH (FORCE)",
		d.Name)); err != nil {
		return fmt.Errorf("database %s is left behind: %w", d.Name, err)
	}
	return nil
}

// DSN connects to the database as one of the platform roles.
func (d *DB) DSN(role string) string {
	u := *d.base
	pw := map[string]string{platform.RoleOwner: passwords.Owner, platform.RoleApp: passwords.App,
		platform.RoleOperator: passwords.Operator}[role]
	u.User = url.UserPassword(role, pw)
	u.Path = "/" + d.Name
	return u.String()
}

// OpenSuperuser returns a pool connected to this database as the server's superuser (the DSN of
// EnvDSN): for what no platform role may do, such as a test that creates an event trigger or an
// extension to show that a check finds it. The caller rolls back what it creates.
func (d *DB) OpenSuperuser(tb testing.TB) *sql.DB {
	tb.Helper()
	u := *d.base
	u.Path = "/" + d.Name
	db, err := sql.Open("pgx", u.String())
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { db.Close() })
	return db
}

// Open returns a pool for role through plain pgx (the sequential baseline), or through pgxwire when
// wire is set.
func (d *DB) Open(tb testing.TB, role string, wire bool) *sql.DB {
	return d.open(tb, role, wire)
}

// Turns counts the network turns of a pool: a turn is an answer to what was written to the server.
type Turns struct{ n atomic.Int64 }

// Count is the number of turns so far.
func (t *Turns) Count() int64 { return t.n.Load() }

type turnConn struct {
	net.Conn
	t     *Turns
	wrote atomic.Bool
}

func (c *turnConn) Write(p []byte) (int, error) { c.wrote.Store(true); return c.Conn.Write(p) }

// Read counts the turn when the answer arrives, not when the read for it starts: pgx may be reading
// before the request is written (its background reader, when a Write takes over 15ms).
func (c *turnConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 && c.wrote.Swap(false) {
		c.t.n.Add(1)
	}
	return n, err
}

// OpenCounting is Open on a pgxwire pool whose connections count network turns.
func (d *DB) OpenCounting(tb testing.TB, role string) (*sql.DB, *Turns) {
	turns := new(Turns)
	return d.open(tb, role, true, func(cfg *pgx.ConnConfig) {
		cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
			c, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return &turnConn{Conn: c, t: turns}, nil
		}
	}), turns
}

func (d *DB) open(tb testing.TB, role string, wire bool, with ...func(*pgx.ConnConfig)) *sql.DB {
	tb.Helper()
	cfg, err := pgx.ParseConfig(d.DSN(role))
	if err != nil {
		tb.Fatal(err)
	}
	cfg.RuntimeParams["lock_timeout"] = strconv.FormatInt(lockWait.Milliseconds(), 10)
	for _, configure := range with {
		configure(cfg)
	}
	// pgx pings a pooled connection that was idle for over a second: a turn that is not the
	// application's.
	noPing := stdlib.OptionShouldPing(func(context.Context, stdlib.ShouldPingParams) bool {
		return false
	})
	var db *sql.DB
	if wire {
		db = sql.OpenDB(pgxwire.Connector(cfg, noPing))
	} else {
		db = sql.OpenDB(stdlib.GetConnector(*cfg, noPing))
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(1) // a test holds its pools until it ends: keep the server's slots free
	if len(with) == 0 {
		// a test's pools sit idle between its bursts of work, and the server has a few hundred
		// slots for the many tests of many packages at once. (A pool that counts turns keeps its
		// connections: a new one would add turns of its own.)
		db.SetConnMaxIdleTime(200 * time.Millisecond)
	}
	tb.Cleanup(func() { db.Close() })
	return db
}

// PlatformWithParam is Platform on connections whose session has the server parameter name set to
// value (for example default_transaction_isolation: a deployment's hardening).
func (d *DB) PlatformWithParam(tb testing.TB, role, name, value string) *platform.DB {
	tb.Helper()
	db := d.open(tb, role, true, func(cfg *pgx.ConnConfig) { cfg.RuntimeParams[name] = value })
	return wired(tb, db)
}

// PlatformBoundingWork is the application's Platform on sessions that may keep only a little of a
// statement's rows on disk: a recursive walk that does not end is refused (SQLSTATE 53400) after
// the same work on any machine under any load, where a deadline would also fail a slow correct one.
func (d *DB) PlatformBoundingWork(tb testing.TB) *platform.DB {
	tb.Helper()
	return wired(tb, d.open(tb, platform.RoleApp, true, func(cfg *pgx.ConnConfig) {
		// temp_file_limit is a superuser's to set; the session then takes the application's role
		cfg.User = d.base.User.Username()
		cfg.Password, _ = d.base.User.Password()
		cfg.RuntimeParams["role"] = platform.RoleApp
		cfg.RuntimeParams["work_mem"] = "64kB"
		cfg.RuntimeParams["temp_file_limit"] = "1MB"
	}))
}

// wired is the *platform.DB over db: pipelines must take the single-round-trip path.
func wired(tb testing.TB, db *sql.DB) *platform.DB {
	p := platform.New(db, runtime.WithWire(runtime.WireRequired))
	tb.Cleanup(func() { p.Close() })
	return p
}

// Platform opens the application's *platform.DB for role. Pipelines must take the single-round-trip
// path (runtime.WireRequired): a test that would fall back fails instead of passing slowly.
func (d *DB) Platform(tb testing.TB, role string) *platform.DB {
	tb.Helper()
	return wired(tb, d.Open(tb, role, true))
}

// PlatformSequential is Platform on the plain pgx driver: every pipeline runs statement by
// statement.
func (d *DB) PlatformSequential(tb testing.TB, role string) *platform.DB {
	tb.Helper()
	p := platform.New(d.Open(tb, role, false))
	tb.Cleanup(func() { p.Close() })
	return p
}

// PlatformCounting is Platform on a pool that counts network turns.
func (d *DB) PlatformCounting(tb testing.TB, role string) (*platform.DB, *Turns) {
	tb.Helper()
	db, turns := d.OpenCounting(tb, role)
	return wired(tb, db), turns
}

var tenantSeq atomic.Int64

// NewTenant provisions a marketplace (as the control plane does) with a fresh slug and returns its
// id.
func (d *DB) NewTenant(tb testing.TB) platform.TenantID {
	tb.Helper()
	n := tenantSeq.Add(1)
	ctx := context.Background()
	ops := d.Platform(tb, platform.RoleOperator)
	var id *runtime.RowFuture[int64]
	if err := ops.Control(ctx, func(p *runtime.Pipeline) error {
		id = tenants.Provision(p).CreateTenant(fmt.Sprintf("test-%d-%s", n, d.Name[len(d.Name)-6:]),
			fmt.Sprintf("Test marketplace %d", n), "EUR")
		return nil
	}); err != nil {
		tb.Fatal(err)
	}
	v, err := id.Get()
	if err != nil {
		tb.Fatal(err)
	}
	return platform.TenantID(v)
}

var oneSeq atomic.Int64

// Seeded is the shared read-only dataset (seed.Small: two marketplaces), created on first use.
// Tests must not modify it; a test that writes seeds its own marketplace with SeedOne.
func (d *DB) Seeded(tb testing.TB) []seed.Tenant {
	tb.Helper()
	d.seedOnce.Do(func() {
		pool, err := pgxwire.OpenDB(d.DSN(platform.RoleOperator))
		if err != nil {
			d.seedErr = err
			return
		}
		defer pool.Close()
		// the pool is the process's, not the first test's: it is closed with the seeding
		op := platform.New(pool)
		defer op.Close()
		d.seeded, d.seedErr = seed.Run(context.Background(), op, seed.Small())
		// a bulk load is followed by ANALYZE, so that plans are made from statistics
		if d.seedErr == nil {
			var owner *sql.DB
			if owner, d.seedErr = sql.Open("pgx", d.DSN(platform.RoleOwner)); d.seedErr == nil {
				_, d.seedErr = owner.Exec("ANALYZE")
				owner.Close()
			}
		}
	})
	if d.seedErr != nil {
		tb.Fatal(d.seedErr)
	}
	return d.seeded
}

// SeedOne seeds one small marketplace of its own, for a test that changes data.
func (d *DB) SeedOne(tb testing.TB) seed.Tenant {
	tb.Helper()
	n := oneSeq.Add(1)
	spec := seed.Spec{Seed: uint64(n), Namespace: fmt.Sprintf("s%d-", n), Tenants: 1,
		ProductsPerLeaf: 3, Sellers: 4, ListingsPerSeller: 12}
	ts, err := seed.Run(context.Background(), d.Platform(tb, platform.RoleOperator), spec)
	if err != nil {
		tb.Fatal(err)
	}
	return ts[0]
}

// PublicID is the public id of the row of table whose internal id is id, read on the control plane:
// what a test needs to name a seeded entity the way a client does.
func (d *DB) PublicID(tb testing.TB, table string, id int64) platform.PublicID {
	tb.Helper()
	var public platform.PublicID
	if err := d.Open(tb, platform.RoleOperator, false).QueryRow(
		`SELECT public_id FROM `+table+` WHERE id = $1`, id).Scan(&public); err != nil {
		tb.Fatalf("testpg: public id of %s %d: %v", table, id, err)
	}
	return public
}
