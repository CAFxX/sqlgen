package catalog_test

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"math/rand/v2"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// parts is a bundle graph: parts[w][p] is how many of product p go into one of w.
type parts map[int]map[int]int64

func (g parts) add(whole, part int, quantity int64) {
	if g[whole] == nil {
		g[whole] = map[int]int64{}
	}
	g[whole][part] = quantity
}

// newProducts adds n active products to the shop and returns their ids.
func newProducts(t *testing.T, d *testpg.DB, s *testpg.Shop, n int) []int64 {
	t.Helper()
	rows, err := d.Open(t, platform.RoleOperator, false).Query(`INSERT INTO catalog.products
			(tenant_id, slug, title, category_id, status)
		SELECT $1, 'g' || gen_random_uuid(), 'Part', $2, 'active'
		FROM generate_series(1, $3) RETURNING id`, int64(s.Tenant), s.Category, n)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil || len(ids) != n {
		t.Fatalf("%d products of %d: %v", len(ids), n, err)
	}
	return ids
}

// store stores the graph over the products ids, in one statement.
func (g parts) store(op *sql.DB, tenant platform.TenantID, ids []int64) error {
	var from, to, quantities []int64
	for whole, of := range g {
		for part, quantity := range of {
			from, to = append(from, ids[part]), append(to, ids[whole])
			quantities = append(quantities, quantity)
		}
	}
	_, err := op.Exec(`INSERT INTO catalog.product_relations (tenant_id, from_product_id,
			to_product_id, relation, quantity) SELECT $1, f, t, 'part_of_bundle', q
		FROM unnest($2::bigint[], $3::bigint[], $4::bigint[]) AS u(f, t, q)`,
		int64(tenant), from, to, quantities)
	return err
}

// build stores the graph over n new products, and returns their ids.
func (g parts) build(t *testing.T, d *testpg.DB, s *testpg.Shop, n int) []int64 {
	t.Helper()
	ids := newProducts(t, d, s, n)
	if err := g.store(d.Open(t, platform.RoleOperator, false), s.Tenant, ids); err != nil {
		t.Fatal(err)
	}
	return ids
}

// explode is the meaning of a bundle's components, by following every path of an acyclic graph.
func (g parts) explode(whole int, times int64, leaves map[int]int64) {
	for part, quantity := range g[whole] {
		if len(g[part]) == 0 {
			leaves[part] += times * quantity
		} else {
			g.explode(part, times*quantity, leaves)
		}
	}
}

// contents reads the contents of the bundles, on one pipeline.
func contents(t *testing.T, db *platform.DB, tenant platform.TenantID,
	bundles ...int64) []catalog.BundleContents {
	t.Helper()
	pending := make([]catalog.Contents, len(bundles))
	read(t, db, tenant, func(c catalog.Ops) {
		for i, id := range bundles {
			pending[i] = c.BundleComponents(runtime.Val(id))
		}
	})
	got := make([]catalog.BundleContents, len(bundles))
	for i, p := range pending {
		got[i] = ok(t, p.Get)
	}
	return got
}

// quantities maps the ids of the contents' components to their quantities.
func quantities(c catalog.BundleContents) map[int64]int64 {
	got := map[int64]int64{}
	for _, part := range c.Components {
		got[part.ProductID] = part.Quantity
	}
	return got
}

// Random graphs of bundles within bundles, shared parts included, explode into the leaves and
// quantities that following every path adds up to.
func TestBundlesExplodeLikeTheirPaths(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	s := d.NewShop(t)
	r := rand.New(rand.NewPCG(5, 6))
	const graphs, n = 8, 12
	db := d.Platform(t, platform.RoleApp)
	for i := range graphs {
		g := parts{}
		for whole := range n {
			for part := whole + 1; part < n; part++ {
				if r.IntN(4) == 0 {
					g.add(whole, part, 1+r.Int64N(4))
				}
			}
		}
		ids := g.build(t, d, s, n)
		for whole, got := range contents(t, db, s.Tenant, ids...) {
			leaves, want := map[int]int64{}, map[int64]int64{}
			g.explode(whole, 1, leaves)
			for leaf, quantity := range leaves {
				want[ids[leaf]] = quantity
			}
			if got.OverBounds || !maps.Equal(quantities(got), want) {
				t.Errorf("graph %d, bundle %d of %v: %+v, want %v", i, whole, g, got, want)
			}
		}
	}
}

// The contents of a read that failed are its error, not an empty bundle.
func TestBundleContentsOfAFailedRead(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	s := d.NewShop(t)
	failed := errors.New("failed")
	var pending catalog.Contents
	err := d.Platform(t, platform.RoleApp).Read(context.Background(), s.Tenant,
		func(p *runtime.Pipeline) error {
			pending = catalog.In(p, s.Tenant).BundleComponents(runtime.Val(int64(1)))
			return failed
		})
	got, readErr := pending.Get()
	if !errors.Is(err, failed) || readErr == nil || len(got.Components) != 0 {
		t.Errorf("read %v: contents %+v, %v", err, got, readErr)
	}
}

// Each bound of the expansion admits a bundle at it and lists nothing of one past it. The write
// side refuses to store a bundle past a bound (TestBundlesStayWithinTheBounds); with its trigger
// off, as in a database that was restored from a dump or edited by hand, the read side is still
// safe: that is the defence in depth this test pins, in a database of its own.
func TestBundleExpansionIsBounded(t *testing.T) {
	t.Parallel()
	d := testpg.Fresh(t)
	if _, err := d.Open(t, platform.RoleOwner, false).Exec(
		`ALTER TABLE catalog.product_relations DISABLE TRIGGER USER`); err != nil {
		t.Fatal(err)
	}
	s := d.NewShop(t)
	// a chain of bundles within bundles, depth levels of them down to one component
	chain := func(depth int) (parts, int) {
		g := parts{}
		for i := range depth {
			g.add(i, i+1, 1)
		}
		return g, depth + 1
	}
	// a bundle of links components
	wide := func(links int) (parts, int) {
		g := parts{}
		for i := range links {
			g.add(0, i+1, 1)
		}
		return g, links + 1
	}
	// two paths to one component whose quantities, multiplied along them, add up to quantity
	many := func(quantity int64) (parts, int) {
		g := parts{}
		g.add(0, 1, 1000)
		g.add(1, 2, (quantity-1)/1000)
		g.add(0, 2, quantity-(quantity-1)/1000*1000)
		return g, 3
	}
	cycle := parts{}
	cycle.add(0, 1, 1)
	cycle.add(1, 0, 1)
	cycle.add(1, 2, 1) // a leaf beside the cycle does not make the rest listable
	pure := parts{}
	pure.add(0, 1, 1)
	pure.add(1, 0, 1)
	db := d.Platform(t, platform.RoleApp)
	for name, tc := range map[string]struct {
		graph    func() (parts, int)
		over     bool
		listed   int
		quantity int64 // of the last product
	}{
		"deepest":  {func() (parts, int) { return chain(catalog.MaxBundleDepth) }, false, 1, 1},
		"too deep": {func() (parts, int) { return chain(catalog.MaxBundleDepth + 1) }, true, 0, 0},
		"widest": {func() (parts, int) { return wide(catalog.MaxBundleLinks) }, false,
			catalog.MaxBundleLinks, 1},
		"too wide": {func() (parts, int) { return wide(catalog.MaxBundleLinks + 1) }, true, 0, 0},
		"most": {func() (parts, int) { return many(catalog.MaxBundleQuantity) }, false, 1,
			catalog.MaxBundleQuantity},
		"too many": {func() (parts, int) { return many(catalog.MaxBundleQuantity + 1) }, true,
			0, 0},
		"a cycle":      {func() (parts, int) { return cycle, 3 }, true, 0, 0},
		"only a cycle": {func() (parts, int) { return pure, 2 }, true, 0, 0},
		"no bundle":    {func() (parts, int) { return parts{}, 1 }, false, 0, 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			g, n := tc.graph()
			ids := g.build(t, d, s, n)
			got := contents(t, db, s.Tenant, ids[0])[0]
			if got.OverBounds != tc.over || len(got.Components) != tc.listed ||
				tc.listed > 0 && quantities(got)[ids[n-1]] != tc.quantity {
				t.Errorf("over bounds %v, %d components: %v", got.OverBounds, len(got.Components),
					quantities(got))
			}
		})
	}
}
