# Marketplace

A multi-tenant, B2C-first marketplace on PostgreSQL 18, written end to end with sqlgen: the example to copy when the
application is bigger than one package. It shows

- **independently owned SQL modules** (tenants, catalog, sellers, audit; more to come) that expose only typed query
  contracts and pipeline steps, never tables;
- **cross-module composition**: one module's query composed into another's SQL (the catalog's variant card inside the
  sellers' storefront query), and one transaction, one network round trip across modules (a seller is onboarded, a
  listing published, a category page read, with ids flowing between modules on the server);
- **real-world schema patterns**: multi-tenancy with composite keys and forced row-level security, typed EAV, a
  recursive category tree with a concurrency-safe cycle guard, a product relation graph, class-table inheritance,
  keyset pagination, bulk upserts by natural key, streaming export, an append-only audit log;
- the **tests** that pin all of it against a real PostgreSQL, including that the single-round-trip path ran.

The design is in [ARCHITECTURE.md](ARCHITECTURE.md) (start with section 7, "Composition across modules"); what sqlgen
could do better, found by building this, is in [DOGFOOD.md](DOGFOOD.md).

## Layout

```
internal/platform   the kernel: database handle, transactions with the tenant context, RLS helpers, migration ledger
internal/tenants    marketplaces, parties (people, organizations), users, roles, memberships, settings
internal/catalog    brands, category tree, products, variants, typed attributes, relation graph, images
internal/sellers    seller accounts, fulfillment location, listings
internal/audit      append-only audit log
internal/app        the use cases that span modules (onboard a seller, publish, suspend, the storefront page)
internal/seed       a deterministic generator: tenants, ~145 products each (Small), sellers, live listings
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

The tests need `SQLGEN_POSTGRES18_DSN` (the make target sets it): a superuser of any PostgreSQL 15+ server. Each test
binary creates `mkt_test_<random>`, migrates it, and drops it at exit; the three database roles
(`marketplace_owner`, `marketplace_app`, `marketplace_operator`) are created when missing and left in place.

A benchmark of a composed pipeline against single-module reads and of the cost of the module views:

```sh
make test-marketplace RUN='^$' GOTESTFLAGS='-bench=. -benchmem -benchtime=300x'
```

## Use it

```go
db := platform.New(pgxwireDB, runtime.WithWire(runtime.WireRequired)) // connect as marketplace_app
a := app.New(db)

seller, err := a.OnboardSeller(ctx, tenant, app.SellerApplication{Slug: "acme", LegalName: "Acme Ltd", ...})
res, err := a.PublishListing(ctx, tenant, listingID, &actorUserID)      // res.Blockers explains a refusal
page, err := a.Storefront(ctx, tenant, categoryID, sellers.PriceAsc, sellers.StorefrontCursor{}, 24)
```

Seed a demo shop: `seed.Run(ctx, operatorDB, seed.Demo())` (four marketplaces).

## What is not here yet

Pricing, inventory, cart and checkout, payments and durable workflows (DBOS), the ledger, fulfillment, the outbox and
analytics: ARCHITECTURE.md section 14 lists the stages.
