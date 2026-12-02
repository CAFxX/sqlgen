package app_test

import (
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// What a composed pipeline costs against the same number of operations queued from one package, on the wire path:
//
//	make test-marketplace RUN=XXX GOTESTFLAGS='-bench=. -benchmem -run=^$'   (or: go test -bench . -benchmem -run '^$' ./internal/app)
//
// BenchmarkStorefrontPage is the real use case: four reads from three modules (one of them composing two other
// modules' queries). BenchmarkCatalogReads queues four reads of one module. BenchmarkViews isolates the cost of the
// per-module views (catalog.In and sellers.In on a shared pipeline), which is what composition adds.

func BenchmarkStorefrontPage(b *testing.B) {
	d := testpg.Get(b)
	tn := d.Seeded(b)[0]
	a := app.New(d.Platform(b, platform.RoleApp))
	category := tn.Categories["electronics"]
	run := func() {
		if _, err := a.Storefront(ctx, tn.ID, category, sellers.PriceAsc, sellers.StorefrontCursor{}, 20); err != nil {
			b.Fatal(err)
		}
	}
	run()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		run()
	}
}

func BenchmarkCatalogReads(b *testing.B) {
	d := testpg.Get(b)
	tn := d.Seeded(b)[0]
	db := d.Platform(b, platform.RoleApp)
	electronics, computers := tn.Categories["electronics"], tn.Categories["computers"]
	run := func() {
		if err := db.Read(ctx, tn.ID, func(p *platform.Pipeline) error {
			c := catalog.In(p.Runtime(), tn.ID)
			c.Tree(electronics)
			c.Breadcrumb(computers)
			c.Children(&computers)
			c.Brands()
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
	run()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		run()
	}
}

func BenchmarkViews(b *testing.B) {
	d := testpg.Get(b)
	tn := d.Seeded(b)[0]
	db := d.Platform(b, platform.RoleApp)
	if err := db.Read(ctx, tn.ID, func(p *platform.Pipeline) error {
		rt := p.Runtime()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = catalog.In(rt, tn.ID)
			_ = sellers.In(rt, tn.ID)
		}
		b.StopTimer()
		return nil
	}); err != nil {
		b.Fatal(err)
	}
}
