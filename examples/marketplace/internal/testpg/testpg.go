// Package testpg gives tests a throwaway PostgreSQL database: created on the server named by
// SQLGEN_POSTGRES18_DSN (a superuser DSN of any PostgreSQL 18), migrated with every module,
// dropped when the test binary exits (Fresh: one for a single test). Nothing but those databases
// and the template they are copies of (template.go) is ever touched (the three roles are
// cluster-wide and created only when missing).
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

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/bootstrap"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/seed"
	"github.com/CAFxX/sqlgen/wire/pgxwire"
)

// EnvDSN names the environment variable that holds the superuser DSN of the PostgreSQL server.
const EnvDSN = "SQLGEN_POSTGRES18_DSN"

const dropTimeout = time.Minute

// Passwords are the platform roles' passwords on the test server.
var Passwords = bootstrap.Passwords{Owner: "owner-pw", App: "app-pw", Operator: "operator-pw"}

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
	source  *template // what the databases of this process are copies of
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
	if err := errors.Join(d.drop(), source.release()); err != nil {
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

// Fresh returns a migrated database of the test's own, dropped when the test ends: for a test whose
// writes another run of it (-count), or another test, must not find.
func Fresh(tb testing.TB) *DB {
	tb.Helper()
	d := Get(tb)
	c, err := newDatabase(context.Background(), d.admin, d.base, source.name)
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
	if err := bootstrap.ProvisionRoles(ctx, admin, Passwords); err != nil {
		return nil, err
	}
	if source, err = acquireTemplate(ctx, admin, base); err != nil {
		return nil, err
	}
	d, err := newDatabase(ctx, admin, base, source.name)
	if err != nil {
		return nil, errors.Join(err, source.release())
	}
	return d, nil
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
	pw := map[string]string{platform.RoleOwner: Passwords.Owner, platform.RoleApp: Passwords.App,
		platform.RoleOperator: Passwords.Operator}[role]
	u.User = url.UserPassword(role, pw)
	u.Path = "/" + d.Name
	return u.String()
}

// OpenSuperuser returns a pool connected to this database as the server's superuser (the DSN of
// EnvDSN): for what no platform role may do, such as a test that creates an event trigger or an
// extension to show that a check finds it. The caller rolls back what it creates.
func (d *DB) OpenSuperuser(tb testing.TB) *sql.DB {
	tb.Helper()
	db, err := sql.Open("pgx", d.SuperuserDSN())
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { db.Close() })
	return db
}

// SuperuserDSN connects to the database as the server's superuser (the user of EnvDSN).
func (d *DB) SuperuserDSN() string {
	u := *d.base
	u.Path = "/" + d.Name
	return u.String()
}

// Open returns a pool for role through plain pgx (the sequential baseline), or through pgxwire when
// wire is set.
func (d *DB) Open(tb testing.TB, role string, wire bool) *sql.DB {
	return d.open(tb, role, wire)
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
	var db *sql.DB
	if wire {
		db = sql.OpenDB(pgxwire.Connector(cfg)) // it pings only connections idle for a minute
	} else {
		// pgx pings a pooled connection that was idle for over a second: a round trip that none of
		// the tests of these pools is about
		db = sql.OpenDB(stdlib.GetConnector(*cfg, stdlib.OptionShouldPing(
			func(context.Context, stdlib.ShouldPingParams) bool { return false })))
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(1) // a test holds its pools until it ends: keep the server's slots free
	if len(with) == 0 {
		// a test's pools sit idle between its bursts of work, and the server has a few hundred
		// slots for the many tests of many packages at once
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

// PlatformWritten is Platform on a pool whose connections count the bytes they write, which
// written reads, and that prepares no statement when prepared is false
// (sqlgen.WithPrepared(false)): the two sides of the measurement of what pgxwire's in-band
// prepared statements save (BenchmarkPreparedReadPages). Its idle connection stays open, and opts
// add to the options of its statement cache.
func (d *DB) PlatformWritten(
	tb testing.TB, role string, prepared bool, opts ...sqlgen.CacheOption,
) (p *platform.DB, written func() int64) {
	tb.Helper()
	var n atomic.Int64
	db := d.open(tb, role, true, func(cfg *pgx.ConnConfig) {
		dial := cfg.DialFunc
		cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
			c, err := dial(ctx, network, addr)
			return writeCounter{c, &n}, err
		}
	})
	p = platform.New(db, append([]sqlgen.CacheOption{sqlgen.WithWire(sqlgen.WireRequired),
		sqlgen.WithPrepared(prepared)}, opts...)...)
	tb.Cleanup(func() { p.Close() })
	return p, n.Load
}

type writeCounter struct {
	net.Conn
	n *atomic.Int64
}

func (c writeCounter) Write(b []byte) (int, error) {
	c.n.Add(int64(len(b)))
	return c.Conn.Write(b)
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

// PlatformAboveSecurity is the application's Platform on sessions of the server's superuser, whom
// row-level security does not bind: for a test that shows that a statement keeps to its tenant by
// its own predicates.
func (d *DB) PlatformAboveSecurity(tb testing.TB) *platform.DB {
	tb.Helper()
	return wired(tb, d.open(tb, platform.RoleApp, true, func(cfg *pgx.ConnConfig) {
		cfg.User = d.base.User.Username()
		cfg.Password, _ = d.base.User.Password()
	}))
}

// wired is the *platform.DB over db: pipelines must take the single-round-trip path.
func wired(tb testing.TB, db *sql.DB) *platform.DB {
	p := platform.New(db, sqlgen.WithWire(sqlgen.WireRequired))
	tb.Cleanup(func() { p.Close() })
	return p
}

// Platform opens the application's *platform.DB for role. Pipelines must take the single-round-trip
// path (sqlgen.WireRequired): a test that would fall back fails instead of passing slowly.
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

var tenantSeq atomic.Int64

// NewTenant provisions a marketplace (as the control plane does) with a fresh slug and returns its
// id.
func (d *DB) NewTenant(tb testing.TB) platform.TenantID {
	tb.Helper()
	n := tenantSeq.Add(1)
	control := app.New(d.Platform(tb, platform.RoleOperator))
	id, err := control.ProvisionMarketplace(context.Background(), app.Marketplace{
		Slug: fmt.Sprintf("test-%d-%s", n, d.Name[len(d.Name)-6:]),
		Name: fmt.Sprintf("Test marketplace %d", n), Currency: "EUR",
		CommissionBPS: ledger.DefaultCommissionBPS})
	if err != nil {
		tb.Fatal(err)
	}
	return id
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
