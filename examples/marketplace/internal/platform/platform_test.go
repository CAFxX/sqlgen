package platform_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

// The tenant context is transaction-local: after a scoped transaction the very same pooled
// connection carries no tenant, so the next user of the pool can never inherit it.
func TestTenantContextDoesNotLeakAcrossPooledConnections(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	pool := d.Open(t, platform.RoleApp, true)
	pool.SetMaxOpenConns(1) // every use below runs on the one physical connection
	app := platform.New(pool, runtime.WithWire(runtime.WireRequired))
	defer app.Close()
	ctx := context.Background()

	var seen *runtime.RowFuture[*int64]
	if err := app.Write(ctx, 42, func(p *runtime.Pipeline) error {
		seen = platform.CurrentTenant(p)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	got, err := seen.Get()
	if err != nil || got == nil || *got != 42 {
		t.Fatalf("inside the scoped transaction: tenant = %v, %v; want 42", got, err)
	}

	var raw sql.NullString
	if err := pool.QueryRowContext(ctx, "SELECT current_setting('app.tenant_id', true)").Scan(
		&raw); err != nil {
		t.Fatal(err)
	}
	if raw.String != "" {
		t.Fatalf("tenant context leaked to the pooled connection: %q", raw.String)
	}

	var after *runtime.RowFuture[*int64]
	if err := app.Control(ctx, func(p *runtime.Pipeline) error {
		after = platform.CurrentTenant(p)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got, err := after.Get(); err != nil || got != nil {
		t.Fatalf("an unscoped transaction sees tenant %v, %v; want none", got, err)
	}
}

type serializationFailure struct{}

func (serializationFailure) Error() string    { return "forced serialization failure" }
func (serializationFailure) SQLState() string { return "40001" }

// InTx hands out one retried, tenant-scoped transaction: a retryable failure re-runs the callback
// as a whole in a new transaction (the tenant scope queued again, the first attempt's writes gone),
// and the tenant context is the transaction's, never the pool's.
func TestInTxRetriesTheScopeAsAWhole(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	pool := d.Open(t, platform.RoleApp, true)
	app := platform.New(pool)
	defer app.Close()
	ctx := context.Background()

	attempts := 0
	var rows int
	err := app.InTx(ctx, 42, func(tx *sql.Tx) error {
		attempts++
		var tenant string
		if err := tx.QueryRowContext(ctx, "SELECT current_setting('app.tenant_id')").Scan(
			&tenant); err != nil || tenant != "42" {
			t.Errorf("attempt %d: tenant = %q, %v; want 42", attempts, tenant, err)
		}
		// A temporary table lives and dies with the transaction: the failed attempt's rows must not
		// survive it.
		if _, err := tx.ExecContext(
			ctx, "CREATE TEMPORARY TABLE scope_probe (n int) ON COMMIT DROP"); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO scope_probe VALUES (1)"); err != nil {
			return err
		}
		if attempts == 1 {
			return serializationFailure{}
		}
		return tx.QueryRowContext(ctx, "SELECT count(*) FROM scope_probe").Scan(&rows)
	})
	if err != nil || attempts != 2 || rows != 1 {
		t.Fatalf("err = %v, attempts = %d, rows = %d; want one retry and one row", err, attempts,
			rows)
	}
	var raw sql.NullString
	if err := pool.QueryRowContext(ctx, "SELECT current_setting('app.tenant_id', true)").Scan(
		&raw); err != nil || raw.String != "" {
		t.Fatalf("tenant context leaked to the pool: %q, %v", raw.String, err)
	}
}

// result is a future that has its outcome already and counts its readers.
type result struct {
	value int
	err   error
	read  int
}

func (r *result) Get() (int, error) { r.read++; return r.value, r.err }

// A use case reads its results one after another and checks once: the first failure is the one
// kept, and nothing is read after it.
func TestGetKeepsTheFirstError(t *testing.T) {
	t.Parallel()
	first := errors.New("first")
	good, bad, after := &result{value: 1}, &result{err: first},
		&result{value: 2, err: errors.New("second")}
	var err error
	got := []int{platform.Get(&err, good), platform.Get(&err, bad), platform.Get(&err, after)}
	if err != first || got[0] != 1 || got[1] != 0 || got[2] != 0 || after.read != 0 {
		t.Errorf("read %v with %v, the last %d times", got, err, after.read)
	}
}

// A write is READ COMMITTED whatever the server hands out by default: the statements that take a
// lock and then read what others committed while they waited are only sound there, and a
// deployment that hardens its roles with default_transaction_isolation must not weaken them.
func TestWritesAreReadCommittedWhateverTheRoleDefaultsTo(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	ctx := context.Background()
	for _, level := range []string{"repeatable read", "serializable"} {
		app := d.PlatformWithParam(t, platform.RoleApp, "default_transaction_isolation", level)
		var seen string
		err := app.InTx(ctx, 1, func(tx *sql.Tx) error {
			return tx.QueryRow(`SHOW transaction_isolation`).Scan(&seen)
		})
		if err != nil || seen != "read committed" {
			t.Errorf("InTx under a default of %s: %q, %v", level, seen, err)
		}
	}
}
