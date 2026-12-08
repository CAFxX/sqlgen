package testpg

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
)

// Shop is a marketplace of a test's own, built row by row with plain SQL on the control plane: for
// the cases the generated data does not have, and for states no use case can produce.
type Shop struct {
	Tenant   platform.TenantID
	Category int64 // its one root category
	Seller   int64 // its one active seller

	op   *sql.DB
	rows atomic.Int64 // names what is inserted
}

// NewShop provisions an empty marketplace with a category and a seller (with its fulfillment
// location).
func (d *DB) NewShop(tb testing.TB) *Shop {
	tb.Helper()
	s := &Shop{Tenant: d.NewTenant(tb), op: d.Open(tb, platform.RoleOperator, false)}
	s.Category = s.ID(tb, `INSERT INTO catalog.categories (tenant_id, slug, name)
		VALUES ($1, 'all', 'All') RETURNING id`, s.Tenant)
	party := s.ID(tb, `INSERT INTO tenants.parties (tenant_id, kind, display_name)
		VALUES ($1, 'organization', 'Seller') RETURNING id`, s.Tenant)
	s.Seller = s.ID(tb, `INSERT INTO sellers.sellers (tenant_id, party_id, slug, status)
		VALUES ($1, $2, 'seller', 'active') RETURNING id`, s.Tenant, party)
	s.Exec(tb, `INSERT INTO sellers.fulfillment_locations (tenant_id, seller_id, country, city,
			postal_code, address_line)
		VALUES ($1, $2, 'NL', 'Amsterdam', '1011', '1 Canal Street')`, s.Tenant, s.Seller)
	return s
}

// Party adds a person (a buyer) and returns its id.
func (s *Shop) Party(tb testing.TB, name string) int64 {
	tb.Helper()
	return s.ID(tb, `INSERT INTO tenants.parties (tenant_id, kind, display_name)
		VALUES ($1, 'person', $2) RETURNING id`, s.Tenant, name)
}

// Offer is a published listing of the shop's seller for a variant.
type Offer struct{ Variant, Listing int64 }

// Offers returns the offers Product made for the product, in the order of its prices.
func (s *Shop) Offers(tb testing.TB, product int64) []Offer {
	tb.Helper()
	rows, err := s.op.Query(`SELECT v.id, l.id FROM catalog.variants v
		JOIN sellers.listings l ON l.tenant_id = v.tenant_id AND l.variant_id = v.id
		WHERE v.tenant_id = $1 AND v.product_id = $2 ORDER BY v.id`, s.Tenant, product)
	if err != nil {
		tb.Fatal(err)
	}
	defer rows.Close()
	var offers []Offer
	for rows.Next() {
		var o Offer
		if err := rows.Scan(&o.Variant, &o.Listing); err != nil {
			tb.Fatal(err)
		}
		offers = append(offers, o)
	}
	if err := rows.Err(); err != nil {
		tb.Fatal(err)
	}
	return offers
}

// DB is the shop's control-plane handle (it bypasses row-level security), for tests that read what
// the modules wrote.
func (s *Shop) DB() *sql.DB { return s.op }

// ID runs a statement that returns one id.
func (s *Shop) ID(tb testing.TB, query string, args ...any) (id int64) {
	tb.Helper()
	if err := s.op.QueryRow(query, args...).Scan(&id); err != nil {
		tb.Fatalf("testpg: %s: %v", query, err)
	}
	return id
}

// Exec runs a statement.
func (s *Shop) Exec(tb testing.TB, query string, args ...any) {
	tb.Helper()
	if _, err := s.op.Exec(query, args...); err != nil {
		tb.Fatalf("testpg: %s: %v", query, err)
	}
}

// Brand returns the id of the brand with the slug, which is also its name.
func (s *Shop) Brand(tb testing.TB, slug string) int64 {
	tb.Helper()
	return s.ID(tb, `INSERT INTO catalog.brands (tenant_id, slug, name) VALUES ($1, $2, $2)
		ON CONFLICT (tenant_id, slug) DO UPDATE SET name = EXCLUDED.name RETURNING id`,
		s.Tenant, slug)
}

// PricedSince is when the listings of a Shop got their asking price: each has one period of price
// history, open, from that instant on (what the import of a listing writes, from long enough ago
// for a test to quote the past).
var PricedSince = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

// Product adds an active product, offered at each of the prices (a variant each).
func (s *Shop) Product(tb testing.TB, title string, prices ...int64) int64 {
	tb.Helper()
	id := s.ID(tb, `INSERT INTO catalog.products (tenant_id, slug, title, category_id, status)
		VALUES ($1, $2, $3, $4, 'active') RETURNING id`,
		s.Tenant, fmt.Sprint("p", s.rows.Add(1)), title, s.Category)
	for _, price := range prices {
		n := fmt.Sprint(s.rows.Add(1))
		variant := s.ID(tb, `INSERT INTO catalog.variants (tenant_id, product_id, sku, size)
			VALUES ($1, $2, 'SKU' || $3, $3) RETURNING id`, s.Tenant, id, n)
		s.Exec(tb, `WITH l AS (
				INSERT INTO sellers.listings (tenant_id, seller_id, variant_id, seller_sku,
					condition, price_minor, state, published_at)
				VALUES ($1, $2, $3, 'SKU' || $4, 'new', $5, 'published', now())
				RETURNING id, price_minor)
			INSERT INTO pricing.listing_prices (tenant_id, listing_id, period, price_minor)
			SELECT $1, l.id, tstzrange($6, NULL, '[)'), l.price_minor FROM l`,
			s.Tenant, s.Seller, variant, n, price, PricedSince)
	}
	return id
}

// Products adds n products, each with one variant on sale at price, in one statement (a test that
// needs hundreds of them), and returns their offers in the order of the variants.
func (s *Shop) Products(tb testing.TB, n int, price int64) []Offer {
	tb.Helper()
	first := s.rows.Add(int64(n)) - int64(n) + 1
	rows, err := s.op.Query(`
		WITH p AS (
			INSERT INTO catalog.products (tenant_id, slug, title, category_id, status)
			SELECT $1, 'p' || g, 'product ' || g, $2, 'active'
			FROM generate_series($3::bigint, $3::bigint + $4::bigint - 1) AS g
			RETURNING id, slug
		), v AS (
			INSERT INTO catalog.variants (tenant_id, product_id, sku, size)
			SELECT $1, p.id, 'SKU' || substr(p.slug, 2), substr(p.slug, 2) FROM p
			RETURNING id, sku
		), l AS (
			INSERT INTO sellers.listings (tenant_id, seller_id, variant_id, seller_sku, condition,
				price_minor, state, published_at)
			SELECT $1, $5, v.id, v.sku, 'new', $6, 'published', now() FROM v
			RETURNING variant_id, id, price_minor
		), priced AS (
			INSERT INTO pricing.listing_prices (tenant_id, listing_id, period, price_minor)
			SELECT $1, l.id, tstzrange($7, NULL, '[)'), l.price_minor FROM l
		)
		SELECT variant_id, id FROM l ORDER BY variant_id`,
		s.Tenant, s.Category, first, n, s.Seller, price, PricedSince)
	if err != nil {
		tb.Fatal(err)
	}
	defer rows.Close()
	var offers []Offer
	for rows.Next() {
		var o Offer
		if err := rows.Scan(&o.Variant, &o.Listing); err != nil {
			tb.Fatal(err)
		}
		offers = append(offers, o)
	}
	if err := rows.Err(); err != nil {
		tb.Fatal(err)
	}
	return offers
}

// Relate adds a relation from one product to another; a part of a bundle needs a quantity.
func (s *Shop) Relate(tb testing.TB, from int64, relation string, to int64, quantity ...int64) {
	tb.Helper()
	var q *int64
	if len(quantity) > 0 {
		q = &quantity[0]
	}
	s.Exec(tb, `INSERT INTO catalog.product_relations (tenant_id, from_product_id,
			to_product_id, relation, quantity) VALUES ($1, $2, $3, $4, $5)`,
		s.Tenant, from, to, relation, q)
}

// Checkout has the buyer order one unit of the listing, with the coupon unless "", through the
// application's use cases, and returns the payment of the order: what a test of payments starts
// from. The shop's currency is EUR.
func (s *Shop) Checkout(a *app.App, buyer, listing int64,
	coupon string) (platform.PublicID, error) {
	ctx := context.Background()
	var none platform.PublicID
	if _, err := a.PutInCart(ctx, s.Tenant, buyer, listing, 1); err != nil {
		return none, err
	}
	var code *pricing.CouponCode
	if coupon != "" {
		parsed, err := pricing.ParseCouponCode(coupon)
		if err != nil {
			return none, err
		}
		code = &parsed
	}
	page, err := a.Cart(ctx, s.Tenant, buyer, code)
	if err != nil {
		return none, err
	}
	key, err1 := orders.ParseIdempotencyKey("order")
	due, err2 := orders.NewMoney(page.Total.TotalMinor, "EUR")
	request, err3 := orders.NewRequest(key, page.Cart.Revision, code, due)
	if err := errors.Join(err1, err2, err3); err != nil {
		return none, err
	}
	placed, err := a.Checkout(ctx, s.Tenant, buyer, request)
	return placed.Payment, err
}
