package catalog_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// The cycle guard relies on seeing the moves that committed while it waited for the lock, which only READ COMMITTED
// gives: under any other isolation level a move is refused with a serialization failure (a retry policy re-runs it on
// a fresh snapshot) instead of being checked against a stale tree. A stale check could commit a cycle, and a cycle
// makes every recursive query of the tree loop.
func TestCategoryMoveRefusesSnapshotIsolation(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	app := d.Platform(t, platform.RoleApp)
	pool := d.Open(t, platform.RoleApp, false)
	tenant := d.NewTenant(t)
	ctx := context.Background()

	if err := app.Write(ctx, tenant, func(p *runtime.Pipeline) error {
		c := catalog.In(p, tenant)
		c.UpsertCategories([]catalog.CategoryInput{{Slug: "a", Name: "A"}, {Slug: "b", Name: "B"}}).AssertRows(2)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, level := range []sql.IsolationLevel{sql.LevelReadCommitted, sql.LevelRepeatableRead, sql.LevelSerializable} {
		tx, err := pool.BeginTx(ctx, &sql.TxOptions{Isolation: level})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(`SELECT set_config('app.tenant_id', $1, true)`, fmt.Sprint(int64(tenant))); err != nil {
			t.Fatal(err)
		}
		_, err = tx.Exec(`UPDATE catalog.categories SET parent_id = (SELECT id FROM catalog.categories WHERE slug = 'b') WHERE slug = 'a'`)
		tx.Rollback()
		switch level {
		case sql.LevelReadCommitted:
			if err != nil {
				t.Errorf("read committed: %v", err)
			}
		default:
			if platform.SQLState(err) != "40001" {
				t.Errorf("isolation level %v: %v, want a serialization failure (40001)", level, err)
			}
		}
	}
}

// Attribute values stay applicable when the category tree changes: a move that would strand a product's values is
// refused, a move that keeps them is allowed, and an attribute definition cannot change category.
func TestCategoryChangesKeepAttributeValuesApplicable(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.Seeded(t)[0]
	op := d.Open(t, platform.RoleOperator, false)

	try := func(want, stmt string, args ...any) {
		t.Helper()
		tx, err := op.Begin() // rolled back: the shared dataset is not changed
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		_, err = tx.Exec(stmt, append([]any{int64(tn.ID)}, args...)...)
		if got := platform.Constraint(err); got != want {
			t.Errorf("constraint %q (%v), want %q", got, err, want)
		}
	}
	id := func(slug string) int64 { return tn.Categories[slug] }
	const move = `UPDATE catalog.categories SET parent_id = $2 WHERE tenant_id = $1 AND id = $3`

	try("categories_move_keeps_values", move, id("fashion"), id("laptops"))   // the laptops' attributes belong to computers
	try("categories_move_keeps_values", move, id("fashion"), id("computers")) // and everything below it
	try("", move, id("audio"), id("keyboards"))                               // still under electronics: its attributes still apply
	try("categories_acyclic", move, id("laptops"), id("computers"))           // and the cycle guard is still in front
	try("attribute_definitions_category_is_fixed", `UPDATE catalog.attribute_definitions SET category_id = $2 WHERE tenant_id = $1 AND key = 'memory_gb'`, id("fashion"))
}
