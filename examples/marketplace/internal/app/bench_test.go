package app_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/search"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

// What a composed pipeline costs against the same number of operations queued from one package, on
// the wire path:
//
//	make test-marketplace RUN='^$' GOTESTFLAGS='-bench=. -benchmem -benchtime=300x'
//
// BenchmarkReadPages are the shopper's pages, the heavy reads of the application.
// BenchmarkCatalogReads queues four reads of one module. BenchmarkViews isolates the cost of the
// per-module views (catalog.In and sellers.In on a shared pipeline), which is what composition
// adds.

// repeat runs the operation once to warm the connection, then measures it.
func repeat(b *testing.B, run func() error) {
	b.Helper()
	if err := run(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := run(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkReadPages(b *testing.B) {
	d := testpg.Get(b)
	tn := d.Seeded(b)[0]
	a := app.New(d.Platform(b, platform.RoleApp))
	electronics := d.PublicID(b, "catalog.categories", tn.Categories["electronics"])
	product := d.PublicID(b, "catalog.products", tn.Products[tn.ByCategory["bundles"][1]])
	lo, err := platform.ParseDecimal("1")
	if err != nil {
		b.Fatal(err)
	}
	price := int64(1000)
	storage, err := catalog.InRange("storage_gb", &lo, nil)
	if err != nil {
		b.Fatal(err)
	}
	system, err := catalog.HasOption("os", "ios", "android")
	if err != nil {
		b.Fatal(err)
	}
	for _, page := range []struct {
		name string
		p    search.Params
	}{
		{"home", search.Params{}},
		{"category", search.Params{Category: &electronics, Sort: search.PriceLowToHigh}},
		{"filtered", search.Params{Category: &electronics, MinPrice: &price,
			Attributes: []catalog.AttributeFilter{storage, system}}},
	} {
		r, err := search.NewRequest(page.p)
		if err != nil {
			b.Fatal(err)
		}
		b.Run("search/"+page.name, func(b *testing.B) {
			repeat(b, func() error { _, err := a.Search(ctx, tn.ID, r); return err })
		})
	}
	b.Run("product", func(b *testing.B) {
		repeat(b, func() error { _, err := a.ProductPage(ctx, tn.ID, product); return err })
	})
}

func BenchmarkCatalogReads(b *testing.B) {
	d := testpg.Get(b)
	tn := d.Seeded(b)[0]
	db := d.Platform(b, platform.RoleApp)
	electronics := tn.Categories["electronics"]
	computers := d.PublicID(b, "catalog.categories", tn.Categories["computers"])
	repeat(b, func() error {
		return db.Read(ctx, tn.ID, func(p *runtime.Pipeline) error {
			c := catalog.In(p, tn.ID)
			c.Tree(electronics)
			c.Breadcrumb(runtime.Val(tn.Categories["computers"]))
			c.Children(&computers)
			c.Brands()
			return nil
		})
	})
}

func BenchmarkViews(b *testing.B) {
	d := testpg.Get(b)
	tn := d.Seeded(b)[0]
	db := d.Platform(b, platform.RoleApp)
	if err := db.Read(ctx, tn.ID, func(p *runtime.Pipeline) error {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = catalog.In(p, tn.ID)
			_ = sellers.In(p, tn.ID)
		}
		b.StopTimer()
		return nil
	}); err != nil {
		b.Fatal(err)
	}
}

// The two write use cases: PublishListing branches (an If with an Else over three modules),
// OnboardSeller forwards values across three modules. Their allocations are what a change to the
// handle or to the steps must not move.
func BenchmarkUseCases(b *testing.B) {
	d := testpg.Get(b)
	tn := d.Seeded(b)[0]
	a := app.New(d.Platform(b, platform.RoleApp))
	b.Run("PublishListing", func(b *testing.B) {
		run := func() {
			// no such listing: the blockers arm
			if _, err := a.PublishListing(ctx, tn.ID, 1<<40, nil); err != nil {
				b.Fatal(err)
			}
		}
		run()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			run()
		}
	})
	b.Run("OnboardSeller", func(b *testing.B) {
		loc := app.Location{Country: "NL", City: "Utrecht", PostalCode: "3511",
			AddressLine: "1 Domplein"}
		n := 0
		run := func() {
			n++
			x := fmt.Sprintf("bench-%d-%d", time.Now().UnixNano(), n)
			if _, err := a.OnboardSeller(ctx, tn.ID, app.SellerApplication{
				Slug: x, LegalName: x, ExternalRef: x, Location: loc}); err != nil {
				b.Fatal(err)
			}
		}
		run()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			run()
		}
	})
}
