package catalog_test

import (
	"context"
	"io/fs"
	"path"
	"reflect"
	"testing"
	"testing/fstest"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/bootstrap"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/migrate"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// firstVersion is every module's migrations as of its first version.
func firstVersion(t *testing.T) []migrate.Module {
	t.Helper()
	mods := bootstrap.Migrations()
	for i, m := range mods {
		files, err := fs.Glob(m.FS, path.Join(m.Dir, "001_*.sql"))
		if err != nil || len(files) != 1 {
			t.Fatalf("%s: first version %v: %v", m.Name, files, err)
		}
		body, err := fs.ReadFile(m.FS, files[0])
		if err != nil {
			t.Fatal(err)
		}
		mods[i].FS = fstest.MapFS{files[0]: {Data: body}}
	}
	return mods
}

// What was on sale before the upgrade stays named in the bundles it is part of: the products that
// were active, whenever they are retired, and the retired ones that had a variant to sell. Drafts
// and what never had a variant stay unannounced.
func TestUpgradeKeepsWhatWasOnSaleNamed(t *testing.T) {
	t.Parallel()
	d := testpg.Empty(t)
	ctx := context.Background()
	owner := d.Open(t, platform.RoleOwner, false)
	if err := migrate.Apply(ctx, owner, firstVersion(t)...); err != nil {
		t.Fatal(err)
	}
	s := d.NewShop(t)
	product := func(title, status string, prices ...int64) int64 {
		id := s.Product(t, title, prices...)
		s.Exec(t, `UPDATE catalog.products SET status = $2 WHERE id = $1`, id, status)
		return id
	}
	bundle := product("Bundle", "active", 1)
	live := product("Live", "active", 1)
	parts := []int64{live, product("Retired before", "retired", 1),
		product("NEVER SOLD", "retired"), product("DRAFT", "draft", 1)}
	for i, part := range parts {
		s.Relate(t, part, catalog.PartOfBundle, bundle, int64(i+1))
	}
	if err := bootstrap.Migrate(ctx, owner); err != nil {
		t.Fatal(err)
	}

	app := d.Platform(t, platform.RoleApp)
	if err := app.Write(ctx, s.Tenant, func(p *runtime.Pipeline) error {
		catalog.In(p, s.Tenant).Retire(live).AssertRows(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	named := map[int64]string{} // titles by quantity
	for _, c := range contents(t, app, s.Tenant, bundle)[0].Components {
		if c.Title != nil {
			named[c.Quantity] = *c.Title
		}
	}
	if want := map[int64]string{1: "Live", 2: "Retired before"}; !reflect.DeepEqual(named, want) {
		t.Errorf("the upgraded bundle names %v, want %v", named, want)
	}
}
