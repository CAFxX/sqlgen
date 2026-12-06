package inventory_test

import (
	"database/sql"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/seed"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// What inventory reads must not depend on what the planner knows of the marketplace (ARCHITECTURE
// 7.5). The writes are not measured here: they run under the row locks of the stock items they
// touch, and their plans are the same few index probes whatever the statistics say.
func TestInventoryWorkGrowsWithTheDataWhateverThePlannerKnows(t *testing.T) {
	t.Parallel()
	testpg.WorkGrowsWithTheData(t, `SELECT
		(SELECT count(*) FROM inventory.stock_items WHERE tenant_id = $1) +
		(SELECT count(*) FROM inventory.stock_movements WHERE tenant_id = $1) +
		(SELECT count(*) FROM inventory.reservations WHERE tenant_id = $1)`,
		func(tb testing.TB, d *testpg.DB, tn seed.Tenant) map[string]testpg.ReadCase {
			tb.Helper()
			holder, err := inventory.NewHolder("somebody")
			if err != nil {
				tb.Fatal(err)
			}
			variants, item := ids(tb, d.Open(tb, platform.RoleOperator, false), tn.ID)
			stock := func(variants []int64) testpg.ReadCase {
				return func(p *runtime.Pipeline) error {
					_, err := inventory.In(p, tn.ID).StockOf(variants)
					return err
				}
			}
			return map[string]testpg.ReadCase{
				"the stock of many variants": stock(variants),
				"the stock of one variant":   stock(variants[:1]),
				"reconciliation": func(p *runtime.Pipeline) error {
					inventory.In(p, tn.ID).Reconcile(0, inventory.MaxPage)
					return nil
				},
				"the ledger of an item": func(p *runtime.Pipeline) error {
					inventory.In(p, tn.ID).Ledger(item, 0, inventory.MaxPage)
					return nil
				},
				"the reservations of a holder": func(p *runtime.Pipeline) error {
					inventory.In(p, tn.ID).ReservationsOf(holder)
					return nil
				},
			}
		})
}

// ids are the variants (at most MaxLines) with stock and one stock item.
func ids(tb testing.TB, db *sql.DB, tenant platform.TenantID) (variants []int64, item int64) {
	tb.Helper()
	rows, err := db.Query(`SELECT id, variant_id FROM inventory.stock_items
		WHERE tenant_id = $1 ORDER BY id LIMIT $2`, int64(tenant), inventory.MaxLines)
	if err != nil {
		tb.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, variant int64
		if err := rows.Scan(&id, &variant); err != nil {
			tb.Fatal(err)
		}
		item = max(item, id)
		variants = append(variants, variant)
	}
	if err := rows.Err(); err != nil || len(variants) == 0 {
		tb.Fatalf("%d variants with stock: %v", len(variants), err)
	}
	return variants, item
}
