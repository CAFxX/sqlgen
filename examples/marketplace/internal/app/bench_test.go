package app_test

import (
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/search"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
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

// BenchmarkPreparedReadPages measures what pgxwire's in-band prepared statements change on each of
// the shopper's pages (DOGFOOD 6): the same page on two pools, one that prepares the hot
// statements and one that does not, called in turn so that a load that drifts moves both alike.
// It reports, per page and pool, the median duration of a call (prepared-ms, unprepared-ms) and
// the bytes the pool wrote per call (prepared-B, unprepared-B), and the statements the first
// prepared (prepares).
func BenchmarkPreparedReadPages(b *testing.B) {
	d := testpg.Get(b)
	tn := d.Seeded(b)[0]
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
	filters := []catalog.AttributeFilter{storage, system}
	pages := map[string]func(a *app.App) error{
		"product": func(a *app.App) error {
			_, err := a.ProductPage(ctx, tn.ID, product)
			return err
		},
	}
	for name, params := range map[string]search.Params{
		"home":     {},
		"category": {Category: &electronics, Sort: search.PriceLowToHigh},
		"filtered": {Category: &electronics, MinPrice: &price, Attributes: filters},
	} {
		r, err := search.NewRequest(params)
		if err != nil {
			b.Fatal(err)
		}
		pages["search/"+name] = func(a *app.App) error {
			_, err := a.Search(ctx, tn.ID, r)
			return err
		}
	}
	type side struct {
		db      *platform.DB
		app     *app.App
		written func() int64
		took    []time.Duration
		sent    int64
	}
	for _, name := range slices.Sorted(maps.Keys(pages)) {
		run := pages[name]
		b.Run(name, func(b *testing.B) {
			sides := [2]*side{{}, {}} // prepared, unprepared
			for i, s := range sides {
				s.db, s.written = d.PlatformWritten(b, platform.RoleApp, i == 0)
				s.app = app.New(s.db)
				s.took = make([]time.Duration, 0, b.N)
			}
			call := func(s *side, measured bool) {
				before, start := s.written(), time.Now()
				if err := run(s.app); err != nil {
					b.Fatal(err)
				}
				if measured {
					s.took = append(s.took, time.Since(start))
					s.sent += s.written() - before
				}
			}
			// A statement is sent unprepared by its first use, prepared by its second, and only
			// bound after that.
			for range 3 {
				call(sides[0], false)
				call(sides[1], false)
			}
			b.ResetTimer()
			for i := range b.N {
				call(sides[i%2], true)
				call(sides[1-i%2], true)
			}
			b.StopTimer()
			for i, s := range sides {
				slices.Sort(s.took)
				kind := []string{"prepared", "unprepared"}[i]
				b.ReportMetric(float64(s.took[len(s.took)/2].Microseconds())/1000, kind+"-ms")
				b.ReportMetric(float64(s.sent)/float64(b.N), kind+"-B")
			}
			b.ReportMetric(float64(sides[0].db.Stats().InbandPrepares), "prepares")
		})
	}
}

func BenchmarkCatalogReads(b *testing.B) {
	d := testpg.Get(b)
	tn := d.Seeded(b)[0]
	db := d.Platform(b, platform.RoleApp)
	electronics := tn.Categories["electronics"]
	computers := d.PublicID(b, "catalog.categories", tn.Categories["computers"])
	repeat(b, func() error {
		return db.Read(ctx, tn.ID, func(p *sqlgen.Pipeline) error {
			c := catalog.In(p, tn.ID)
			c.Tree(electronics)
			c.Breadcrumb(sqlgen.Val(tn.Categories["computers"]))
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
	if err := db.Read(ctx, tn.ID, func(p *sqlgen.Pipeline) error {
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
