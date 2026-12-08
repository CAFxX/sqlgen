# Marketplace

A multi-tenant, B2C-first marketplace on PostgreSQL 18, written end to end with sqlgen: the example to copy when the
application is bigger than one package. It shows

- **independently owned SQL modules** that expose only typed query contracts and pipeline steps, never tables;
- **cross-module composition**: modules' queries composed into one another's SQL (a search page is made of the
  catalog's matches, the sellers' offers and the tenants' party names), and one transaction, one network round trip
  across modules (a seller is onboarded, a listing published, a search page with all its facets read, with ids flowing
  between modules on the server);
- **real-world schema patterns**: multi-tenancy with composite keys and forced row-level security, typed EAV, a
  recursive category tree with a concurrency-safe cycle guard, a product relation graph, class-table inheritance,
  faceted full-text search with keyset pagination, public ids over internal keys, bulk upserts by natural key,
  streaming export, an append-only audit log, effective-dated prices the database keeps from overlapping, coupons
  with redemption limits and a stock ledger that replays to its balances, whose "last unit" is decided by row locks
  and conditional statements, not by luck;
- **rules as statements, not stored code**: the migrations are declarative (no function, trigger or procedure; DBOS
  brings its own); what a constraint cannot state is a guard in the module's own statements, composed in the caller's
  pipeline, and ARCHITECTURE.md says which rule is kept by what;
- the **tests** that pin all of it against a real PostgreSQL, including that the single-round-trip path ran.

The design is in [ARCHITECTURE.md](ARCHITECTURE.md) (start with section 7, "Composition across modules"); what sqlgen
could do better, found by building this, is in [DOGFOOD.md](DOGFOOD.md).

## Layout

```
internal/platform   the kernel: database handle, tenant-scoped transactions, RLS, migration ledger
internal/tenants    marketplaces, parties (people, organizations), users, roles, settings
internal/catalog    brands, category tree, products, variants, attributes, relations, images
internal/sellers    seller accounts, fulfillment location, listings
internal/audit      append-only audit log
internal/pricing    effective-dated prices, promotions, coupons and their redemptions
internal/inventory  stock balances over an append-only ledger, reservations with expiry, backorders
internal/orders     carts, idempotent checkout, orders split by seller, what each line cost
internal/payments   payment intents over append-only events, notifications, a simulated provider
internal/ledger     double-entry journals of the money that moved, the commission of a sale
internal/search     product search and facets, composed from other modules' queries; no tables
internal/app        cross-module use cases (onboard, publish, pages, cart, checkout, payment)
internal/payflow    the durable workflow (DBOS) that takes the money of each order
internal/httpapi    the HTTP API
internal/seed       deterministic generator: tenants, ~145 products each, sellers, listings
internal/migrate    the migration runner      internal/bootstrap  module order, roles, migrate
internal/testpg     a throwaway PostgreSQL database per test run, counting dialer, shared datasets
```

Each module: `<module>.go` (the facade), `contract.go` (public queries), `sqlgen.yaml`, `migrations/`, generated code
under `internal/<module>db/`, tests.

## Run it

```sh
make engines-up ENGINES=postgres18     # PostgreSQL 18 in Docker (the repository's compose file)
make test-marketplace                  # every test, in a throwaway database; sqlgen-verify included
make test-marketplace RUN=TestPublish  # a subset
make gen                               # regenerate the sqlgen code of every module
```

The tests need `SQLGEN_POSTGRES18_DSN` (the make target sets it): a superuser of a PostgreSQL 18 server. Each test
binary copies a migrated template into `mkt_test_<random>` and drops it at exit (the last one drops the template); the
three database roles (`marketplace_owner`, `marketplace_app`, `marketplace_operator`) are created when missing and left
in place. A run that is killed leaves a `mkt_template_*` database behind (and its `mkt_test_*` ones): the next run of
the same migrations and migrating code uses and drops the template, any other leaves it for you to drop.

Benchmarks of the read pages, of composed pipelines and of the cost of the module views:

```sh
make test-marketplace RUN='^$' GOTESTFLAGS='-bench=. -benchmem -benchtime=300x'
```

## Use it

```go
db := platform.New(pgxwireDB, sqlgen.WithWire(sqlgen.WireRequired)) // connect as marketplace_app
a := app.New(db)

seller, err := a.OnboardSeller(ctx, tenant,
    app.SellerApplication{Slug: "acme", LegalName: "Acme Ltd", ...})
res, err := a.PublishListing(ctx, tenant, listingID, &actorUserID) // res.Blockers says why not

query, err := search.NewRequest(search.Params{Text: "phone", Sort: search.PriceLowToHigh})
page, err := a.Search(ctx, tenant, query) // hits, count and facets in one round trip
detail, err := a.ProductPage(ctx, tenant, page.Results.Hits[0].ProductPublicID)

_, err = a.PutInCart(ctx, tenant, buyer, listingID, 2)
cart, err := a.Cart(ctx, tenant, buyer, nil)      // nil: no coupon; its total is what is charged
key, err := orders.ParseIdempotencyKey(formToken) // one per checkout form
due, err := orders.NewMoney(cart.Total.TotalMinor, cart.Total.Currency)
req, err := orders.NewRequest(key, cart.Cart.Revision, nil, due)
placed, err := a.Checkout(ctx, tenant, buyer, req) // one round trip; a retry answers the same order
// a price changed since the page: *orders.PriceChangedError says what the cart costs now

pay := app.NewPayments(db, provider, secrets) // secrets: a marketplace's notification key
// a worker runs the workflow each checkout enqueued; pool is a *pgxpool.Pool of the application
// with the operator's database it also reconciles what no workflow finishes
worker, err := payflow.Start(pool, pay,
    payflow.Config{ExecutorID: "payments-0", Control: operatorDB})
defer worker.Close()
delivery, err := worker.Notify(ctx, tenant, body, signature) // a notification of the provider

// the same over HTTP; the marketplace is chosen by the host name
api := httpapi.New(httpapi.Config{App: a, Tenant: httpapi.Hosts(shops), Timeout: 5 * time.Second,
    Notifications: worker, Buyer: signedInBuyer})
err = httpapi.NewServer(":8080", api).ListenAndServe()
// GET /v1/search?q=phone&opt.os=ios&range.storage_gb=128..&sort=price_asc
// GET /v1/products/{id}
// GET /v1/payments/{id}            the signed-in buyer's
// POST /v1/payment-notifications   the provider's, signed
```

Seed a demo shop: `seed.Run(ctx, operatorDB, seed.Demo())` (four marketplaces).

## What is not here yet

A real payment provider's adapter, settlement against its books, the operator's tools, the outbox
and analytics: ARCHITECTURE.md section 14 lists the stages.
