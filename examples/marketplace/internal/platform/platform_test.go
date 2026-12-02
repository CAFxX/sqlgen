package platform_test

import (
	"context"
	"database/sql"
	"os"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

// The tenant context is transaction-local: after a scoped transaction the very same pooled connection carries
// no tenant, so the next user of the pool can never inherit it.
func TestTenantContextDoesNotLeakAcrossPooledConnections(t *testing.T) {
	d := testpg.Get(t)
	pool := d.Open(t, platform.RoleApp, true)
	pool.SetMaxOpenConns(1) // every use below runs on the one physical connection
	app := platform.New(pool, runtime.WithWire(runtime.WireRequired))
	defer app.Close()
	ctx := context.Background()

	var seen *runtime.RowFuture[*int64]
	if err := app.Write(ctx, 42, func(p *platform.Pipeline) error {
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
	if err := pool.QueryRowContext(ctx, "SELECT current_setting('app.tenant_id', true)").Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if raw.String != "" {
		t.Fatalf("tenant context leaked to the pooled connection: %q", raw.String)
	}

	var after *runtime.RowFuture[*int64]
	if err := app.Control(ctx, func(p *platform.Pipeline) error {
		after = platform.CurrentTenant(p)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got, err := after.Get(); err != nil || got != nil {
		t.Fatalf("an unscoped transaction sees tenant %v, %v; want none", got, err)
	}
}
