# Marketplace: architecture

A multi-tenant, B2C-first marketplace on PostgreSQL 18, built end to end with sqlgen. This document is the design
of the WHOLE application; the code in this directory is the part built so far (stage 1, see section 14). When code and
document disagree, that is a bug in one of them: the tests that pin the rules are named in each section.

The point of the example is to show what sqlgen buys in a real, data-intensive application: independently owned
SQL modules that compose through typed contracts, and business operations that span modules as ONE transaction and,
with `pgxwire`, ONE network round trip.

## 1. The business in one paragraph

A **tenant** is a marketplace operator; many tenants share one database. A marketplace has many **sellers** (a
person or an organization); **buyers** are people or organizations (users act for an organization through a
membership). One checkout contains items of several sellers of one marketplace and becomes a parent order split into
seller suborders. B2C is the primary journey; C2C and B2B are the same party model with other kinds. One currency per
marketplace, one fulfillment location per seller, one simulated provider per external interface. Deliberate
exclusions (m14 section 7): B2B procurement, multi-currency, multiple warehouses, auctions and subscriptions, tax
compliance, real providers, microservices, a graph database, universal EAV, event sourcing everywhere, partitioning.

## 2. Modules and ownership

One database, one deployment (a modular monolith). A **module** owns: its tables (in a PostgreSQL schema of the
same name), its migrations, its `sqlgen.yaml` and generated package, its public contract file, and its tests.

| Module | Schema | Owns | Stage | Depends on |
|---|---|---|---|---|
| platform | `platform` | tenant context, RLS helpers, migration ledger, the database handle and transactions | 1 | none |
| tenants | `tenants` | tenants, parties (people, organizations), users, roles, memberships, settings | 1 | platform |
| catalog | `catalog` | brands, category tree, products, variants, typed EAV, relation graph, images | 1 | tenants |
| sellers | `sellers` | seller accounts, fulfillment location, listings | 1 | tenants, catalog |
| audit | `audit` | append-only audit log | 1 | tenants |
| pricing | `pricing` | effective-dated prices, promotions, coupons, redemptions | 3 | sellers |
| inventory | `inventory` | stock balances, movement ledger, reservations | 3 | catalog, sellers |
| orders | `orders` | carts, checkout idempotency, orders, suborders, snapshots, order history | 3 | everything above |
| payments | `payments` | intents, append-only events (event sourced), projection, refunds, provider inbox | 4 | orders |
| ledger | `ledger` | double-entry accounts, journals, postings, payouts | 5 | orders, payments |
| fulfillment | `fulfillment` | shipments, returns, inspections, restocking | 5 | orders, inventory |
| integration | `integration` | transactional outbox, webhook delivery | 6 | orders |
| analytics | `analytics` | incremental projections, reports | 6 | read-only on contracts |

"Depends on" is the migration order and the import order: a module may import and reference only modules above it
(`internal/bootstrap` lists them in that order and applies the migrations in it). There are no import cycles because
dependencies only point up; a feedback ("when X happens in orders, update Y in analytics") is a step the orchestrator
queues, or an event, never a back-edge.

### Layout of a module

```
internal/<module>/
  <module>.go            the facade: Migrations(), row type aliases, In(p, tenant) Ops with one method per step
  contract.go            the public query contracts (named queries with documented columns)
  sqlgen.yaml            the module's statements (package <module>db, out: internal/<module>db/...)
  migrations/001_*.sql   plain SQL, embedded, applied in file order
  internal/<module>db/   generated; private to the module by Go's internal rule
  <module>_test.go       tests against a real PostgreSQL (internal/testpg)
```

`internal/<module>db` can be imported by the module only, so another module cannot call a statement the facade does not
expose. This is sqlgen's documented "module boundary" pattern (DOCS "Module boundaries").

### What a module may expose

1. **Named query constructors** (`contract.go`): functions returning `runtime.Query` for other modules to compose into
   their SQL (`catalog.VariantCards`, `catalog.CategorySubtree`, `tenants.PartyDirectory`, `sellers.PublishedOffers`).
   Each documents its **output columns and types** and carries the tenant predicate itself. A `runtime.Query` is not
   a typed view and not an access boundary: its columns are a contract the module's tests pin, and row-level security
   is the wall. A query is added to the contract only when another module needs it; the contract grows by decision,
   not by accident.
2. **Operations as pipeline steps** (`In(p, tenant).Step(...)`): typed methods that queue one statement on a shared
   pipeline and return its future. Steps take values from earlier steps as `runtime.Arg[T]`. They never begin or end a
   transaction.
3. **Row types** as aliases of the generated ones (`type Tenant = tenantsdb.Tenant`), so callers can name what they get.
4. **Streaming** (`Module.Export...`) for results that must not be materialized: it takes the `*sql.Tx` of
   `platform.DB.ReadTx`, so the tenant context is already set.

A module does **not** expose table names, generated statements, or anything that lets another module read its tables.
The rule is enforced by the Go `internal` rule, and its footprints are tested: `bootstrap_test` checks the tenancy
shape of every table, the sellers tests run composed queries against the database.

## 3. Cross-module foreign keys

A module's migration may reference another module's table only if that table is a declared **key table** and the
referenced module is above it in the dependency order. Key tables, their stable keys (always `(tenant_id, id)` unless
noted) and why they are safe to reference:

| Key table | Referenced by | Why stable |
|---|---|---|
| `tenants.tenants (id)` | every tenant-owned root table | a tenant is never deleted |
| `tenants.parties (tenant_id, id)` | sellers, later orders (buyer), payments | parties are never deleted, only disabled |
| `tenants.users (tenant_id, id)` | audit (actor), later orders | users are disabled, not deleted |
| `catalog.variants (tenant_id, id)` | sellers.listings, later inventory, orders | retired by product status, never deleted |
| `catalog.products`, `catalog.categories` | later pricing, orders snapshots | same |
| `sellers.listings (tenant_id, id)`, `sellers.sellers` | later pricing, inventory, orders | listings end, never deleted |

Rules: the **referencing** module's migration declares the constraint (it needs the integrity, it owns the
column); the referenced module commits to never changing or deleting those rows (no cascades across modules: every
cross-module FK is `RESTRICT`/no action) and to keeping the key columns; a module that wants to remove data
retires it with a status. Every FK, inside or across modules, is **composite and starts with `tenant_id`**, so a row
can never reference another tenant's row, with or without row-level security (the referential-integrity check itself
bypasses RLS: a constraint is the wall that works for every role). Test: `bootstrap_test`
(`TestEveryTenantTableFollowsTheTenancyRules`) checks all of this over the catalog of the database, so a later
module cannot forget it; `TestCompositeForeignKeysBlockCrossTenantReferences`, `TestCatalogIsolation` and
`TestSellerForeignKeysStayInsideTheTenant` try to break it.

Alternative rejected: no cross-module FKs at all, only application checks. It would make the "modular" boundary
cheap but loses the one guarantee the database can give for free, and the inventory/orders/ledger modules rely on
it (an order line cannot point at a listing of another marketplace).

## 4. Tenancy

- **tenant_id on every tenant-owned table**, first column of its primary key, unique keys and foreign keys. Ids
  (`bigint generated always as identity`) are globally unique per table anyway; `(tenant_id, id)` keys give the
  composite-FK integrity above and keep a tenant's rows together in the indexes.
- **The tenant comes from trusted context only**: authenticated request context into `platform.TenantID`, an
  opaque type. No function takes "a tenant id from the request body"; every operation takes a `TenantID` its caller
  obtained from the session.
- **Every tenant-plane statement carries its tenant predicate** (`WHERE tenant_id = :tenant_id`; only the control-plane
  statements that list tenants do not), so the planner uses the
  tenant-first indexes and a missing RLS context can never widen a result.
- **Row-level security as defense in depth.** Every tenant table has `ENABLE` and `FORCE ROW LEVEL SECURITY` and one
  policy `tenant_id = platform.current_tenant_id()` for reads and for `WITH CHECK`; the helper
  `platform.enable_tenant_rls(table)` makes it one line per table in a migration. With no tenant context the function
  returns NULL, the policy is false, and the table reads as empty and refuses writes: default deny. `tenants.tenants` is read-only for the application role
  (a SELECT policy and no write privilege): provisioning is the control plane's.
- **The context is transaction-local.** `platform.DB.Read/Write` queue `set_config('app.tenant_id', $1, true)` as
  the first step of the pipeline's transaction; `is_local = true` makes it vanish at COMMIT/ROLLBACK, so it can never
  leak to the next user of a pooled connection. On the wire path the step costs nothing (it is one more statement in
  the same batch); plain single queries outside a transaction have no tenant and therefore see nothing, by design.
- **Three database roles.** `marketplace_owner` owns the objects and runs migrations (RLS is FORCEd on it too);
  `marketplace_app` is what the application connects as: it owns nothing, has DML only (no TRUNCATE, no REFERENCES,
  no DDL), and no BYPASSRLS; `marketplace_operator` is the control plane (tenant provisioning, seeding, later
  cross-tenant reporting), non-owner, `BYPASSRLS`. Roles are cluster-wide, so `bootstrap.ProvisionRoles` is
  provisioning, not a migration. The `tenants.tenants` table has a read policy for the own row and no INSERT policy:
  only the control plane creates a marketplace.
- Tests: `TestRowLevelSecurity` (no context sees nothing; a tenant sees only its rows; cannot insert, update or delete
  another's; the table owner is bound by FORCE; a tenant cannot provision tenants),
  `TestTenantContextDoesNotLeakAcrossPooledConnections` (one physical connection, scoped transaction, then raw read),
  `TestEveryTenantTableFollowsTheTenancyRules`.

## 5. Data rules

- **Money**: integer minor units (`bigint`, `CHECK (>= 0)` where it is an amount), never floats; one currency per
  marketplace, stored once in `tenants.tenants.currency` and never repeated per row. A listing's `price_minor` is the
  seller's asking price; effective-dated prices, promotions and the order snapshot belong to pricing and orders.
- **Ids**: `bigint generated always as identity` per table, exposed to clients as opaque tokens (a later HTTP layer
  concern). They sort by creation, which keyset pagination uses as the unique tie-breaker. Natural keys (slugs, SKUs,
  `external_ref`) exist wherever an import or integration needs idempotency.
- **Time**: `timestamptz`, UTC in Go, `DEFAULT now()` (transaction time) for `created_at`; only business-meaningful
  instants are stored (published_at, suspended_at). Nothing depends on the server's time zone.
- **Enumerations**: `text` with a `CHECK (col IN (...))`, mirrored by Go constants in the facade. No PostgreSQL enum
  types (they are hard to evolve and awkward for generated code).
- **JSONB** only for genuinely free-form data (tenant settings, product metadata, audit details, export attributes);
  never for something a query filters on. Variants and attributes that drive a purchase are relational or typed EAV.
- **EAV** (catalog): definitions tied to a category and inherited by its subtree; values typed by a discriminator
  checked against the definition by a composite FK, exactly one typed column set (a `CHECK`), enum options tied to
  the same attribute by FK, applicability to the product's category by triggers (on a value write, a product's
  category change, a category move, and a definition changing category, which is refused; value writers take the
  tenant's category lock shared, category moves exclusive, so a move and a value written below it cannot both pass).
  Decimal attributes are specifications carried as `float64`, never money. Tests: `TestAttributeValuesAreTypedAndScoped`.
- **Graph** (catalog): the category tree is an adjacency list with recursive CTEs and a concurrency-safe acyclicity
  trigger (a per-tenant advisory lock taken by every re-parenting, so the second of two opposite moves waits and
  then sees the first; `TestCategoryTreeCannotBecomeCyclic` includes a deterministic race that fails without the
  lock; the guard needs READ COMMITTED and raises a serialization failure under any other isolation level, because a
  snapshot taken before the wait cannot see the move it waited for); `product_relations` is a typed edge table with real FKs (symmetric kinds stored once, smaller id first),
  traversed with cycle-safe recursive CTEs and a bill-of-materials explosion.
- **Idempotency convention**: an operation that a client or a job may repeat carries a natural key that is unique per
  tenant, and a bulk statement is an upsert by it; a single-entity registration (a party, a seller) is duplicate-guarded
  instead: the repeat fails on the unique key and the caller reads the row. The keys: `external_ref` of a party, slug
  of a product, `seller_sku` of a listing; later `(tenant, buyer, idempotency_key)` plus a request fingerprint for
  checkout, `(workflow_id, effect)` for durable effects, the provider event id for webhooks. A retried bulk import
  returns the same ids (`TestImportsAreIdempotent`).
- **Soft retire, not delete**: referenced rows are retired by status. The audit log cannot be updated, deleted or
  truncated at all (`marketplace_app` has no privilege; triggers refuse it for everyone, the owner included).

## 6. Migrations

Plain ordered SQL files per module, embedded in the module (`//go:embed migrations/*.sql`), applied by
`internal/migrate` in the dependency order of `internal/bootstrap`: one transaction per file, a checksum recorded in
`platform.schema_migrations (module, version)`, an advisory lock so concurrent deployers serialise, and an error
when an applied file was edited. No new dependency. Files are forward-only; a module that needs to change a table
adds `002_...sql`. The migration role is `marketplace_owner`; `GRANT`s to the other roles are
`ALTER DEFAULT PRIVILEGES` in the module's first file, so later tables inherit them.

## 7. Composition across modules

This is the chapter the rest of the application is built on. There are three idioms, from most to least preferred.

### 7.1 Pipeline composition (the orchestrator owns the transaction, modules contribute steps)

**Roles.** The *orchestrator* (an `internal/app` use case, later a workflow step) owns the transaction: it calls
`platform.DB.Write` or `Read`, which begins the pipeline's transaction, queues the tenant scope, and runs the callback
that **only queues**. The callback receives sqlgen's shared handle, `*runtime.Pipeline`: no module owns it, so every
module and the orchestrator hold the same type. A *module* contributes **typed steps**: `catalog.In(p, tenant).Activate(id)` queues
statements of the catalog's generated package on the orchestrator's pipeline (sqlgen's `WrapPipeline`) and returns
futures. The callback is pure queuing, so the retry policy of `Write` may run it again; nothing in it touches the
database or global state.

```go
// internal/app: the onboarding of a seller reads like a script. One transaction, one round trip.
err := db.Write(ctx, tenant, func(p *runtime.Pipeline) error {
    people, sel, log := tenants.In(p, tenant), sellers.In(p, tenant), audit.In(p, tenant)

    party  := people.RegisterOrganization(in.LegalName, taxID, ref)          // tenants
    seller := sel.OpenSeller(party.Arg(), in.Slug).AssertFound()             // sellers, takes tenants' id
    sel.SetFulfillmentLocation(seller.Arg(), loc...).AssertRows(1)           // sellers
    sel.Activate(seller.Arg()).AssertRows(1).Label("activate seller")        // sellers, aborts all if no location
    log.Record(in.Actor, "seller.onboarded", "seller", seller.Arg(), audit.NoDetails) // audit, takes sellers' id
    return nil
})
```

**Idioms** (every module follows them; the facade doc comments say so):

1. **A step is a method of the module's `Ops`**, a tenant-bound view built by `In(p *runtime.Pipeline, tenant)`.
   The view hides the tenant parameter and the generated names, adds nothing else, and allocates nothing
   (`BenchmarkViews`: 0 B/op, 0 allocs/op for `catalog.In` + `sellers.In`).
2. **Values flow as `runtime.Arg[T]`.** A step that consumes an id declares the parameter `Arg[int64]` in its YAML
   (`:party_id:Arg[int64]`); the producer's future gives `.Arg()`. The value never comes back to Go between the
   steps; `runtime.Val(x)` passes a known value. An unresolvable value fails the pipeline with a typed `ArgError`.
3. **Assertions are part of the step call** (`.AssertRows(n)`, `.AssertFound()`, `.Label("...")`): a failed one
   aborts and rolls back everything queued, in any module, and the error names the statement, the queue position and
   the label. They are also how a bulk step that skips unresolved natural keys is made strict.
4. **Branches are `p.If(cond, arm).ElseIf(...).Else(...)`** on a future's condition (`Found`, `NotFound`,
   `RowsGt`, or a condition the owning module declares in its `sqlgen.yaml` (`conds:`) and generates as a typed
   method, `<module>db.<Statement>Where(f).<Cond>(args)`, combined with `And/Or/Not`: the SQL of a
   condition lives in the module's YAML and application code never writes any); an arm queues on its own handle
   (`func(p *runtime.Pipeline)`, the same shared handle type) and may call any module's steps. `app.PublishListing` shows the shape: a sellers
   update guarded by a catalog query, then an `If` that records the audit entry when it applied and reads the
   reasons when it did not: three modules, two outcomes, one round trip either way.
5. **A module that needs its own branch** (catalog's `Activate`) uses the `If` of its own generated pipeline (typed
   arms) or `p.If` of the shared handle on the same shared pipeline: composition and branching nest.
6. **Data of other modules enters through their contracts** (query composition), inside the step: `sellers.Publish`
   composes `catalog.VariantCards` into its `UPDATE`, so "active product" is the catalog's definition.
   Query composition and pipeline composition are two halves of one style: queries share *data*, steps share *work*.
7. **The owner of the pipeline is `platform`.** Its generated `Pipeline` is the handle the callback receives (and
   the one `If` arms receive); the owner's statement cache serves every module's steps (an operation on a view is
   cached under its own package-unique key, so there is no cross-module cache collision; sqlgen's documented
   "Cache identity").

**What it costs.** One transaction, one network round trip on the wire path including the first sighting where no
step needs the server's parameter types, and one extra "describe" turn the first time a shape with a forwarded
value is seen (counted in `CacheStats.WireDescribes`; the tests warm it). Measured in tests (counting dialer, wire
path required): onboarding 1 turn, publish 1 turn on both branches, suspend 1 turn, a four-module category page
1 turn. Allocations: the views add none; the cost of a pipeline is its statements and decoded rows
(`BenchmarkCatalogReads`: 4 reads, 680 allocs/op; `BenchmarkStorefrontPage`: 4 reads of 3 modules incl. a 20-row,
16-column page, 1571 allocs/op).

**Equivalence.** The tests run the same use case on the wire path and on a plain `*sql.DB` (sequential) and require
identical results (`TestOnboardSellerIsOneAtomicRoundTrip`, `TestPublishListing`,
`TestStorefrontPageIsOneRoundTripOnOneSnapshot`, `TestStorefrontComposesOtherModulesQueries`); `runtime.WireRequired`
makes a fallback an error, and `CacheStats` assertions (`SequentialPipelines == 0`, `FallbackReasons`) prove the
fast path ran.

**Friction.** Several parts of this style are heavier than they should be (a forwarding wrapper per statement per
module; the shared handle (`*runtime.Pipeline`, with `If` and `Abort`) already removed the owner's `If` handle
leaking into facades and the `p.Runtime()` plumbing). They are recorded with
proposed API changes in `DOGFOOD.md` (section "Composition ergonomics"); this document describes the idiom as it is
today, and later stages should not invent a second one.

### 7.2 Transaction composition for non-pipeline code

Some work cannot be a pipeline: a stream that is consumed row by row, an algorithm that must read before it decides
and cannot express the decision in SQL, a call into a library that wants a `*sql.Tx`. The rule is the same as for
pipelines, with the transaction in the orchestrator's hands:

- The outermost scope owns the transaction and its retries: `platform.DB.ReadTx` (read-only, REPEATABLE READ, tenant
  scoped) for reads; for writes `platform.DB.InTx` (retried, READ COMMITTED, tenant scoped: it queues the scope again
  on every attempt and hands `fn` the `*sql.Tx`, which is `Tx()` of the kernel's generated `*Queries` inside its own
  `InTx`). Retries are decided only there: inner functions never begin a transaction and never retry (an inner retry
  would re-run work the outer transaction has already committed to); a `PipelineTx` or `InTx` of a module that joined
  with `WithTx` runs in the scope as a nested transaction (a savepoint).
- A nested transaction that fails is undone alone, and `fn` may handle its error and go on, unless the error matches
  `runtime.ErrTxAborted`: no savepoint undoes that one (DOCS 3.3, "Nested transactions"). A failed `Flush` directly inside `platform.DB.InTx`, or an error after which the server aborted
  the transaction, dooms it: handling the error does not make `platform.DB.InTx` commit (DOCS 3.3, "A transaction
  that can only be rolled back"). `ReadTx` calls `Commit` itself, so `fn` must return the errors it gets.
- Each module offers its non-pipeline operations as methods on its own `Module`, taking the `*sql.Tx`
  (`catalog.Module.ExportProducts(ctx, tx, tenant)`), which uses `q.WithTx(tx)` and releases the transaction-scoped
  statements when it is done. Several modules' `*Queries` can share one `*sql.Tx` this way, in one atomic unit.
- `fn` of `InTx` may run again: it must not have effects outside the transaction.
- A stream that stops early (`break`) releases its rows and statements (`TestExportStreamsProducts`).

Use it only when a pipeline cannot express the work; prefer set-based SQL (`INSERT ... SELECT`, conditional
`UPDATE`) over a read-modify-write loop in either style.

### 7.3 Reads

Independent reads that belong to one application operation are **one read pipeline** (`platform.DB.Read`): one
snapshot (REPEATABLE READ, READ ONLY), one round trip, any number of modules. `app.Storefront` reads the marketplace
(tenants), the breadcrumb and the subcategories (catalog) and one keyset page of live listings (sellers composing
catalog's variant cards and category subtree and tenants' party directory). `TestStorefrontPageIsOneRoundTripOnOneSnapshot`
asserts the single turn and the identical result on the sequential path. A query that stands alone and is heavy is a
candidate for a plain prepared query instead (see DOGFOOD, "the wire path plans every statement"), but then it has no
tenant context unless it runs in a transaction of its own: that is why tenant-scoped reads go through `Read`.

## 8. The pipeline-first rule of thumb

| Situation | Use |
|---|---|
| several independent reads for one operation | `Read` (one pipeline, one snapshot) |
| a business operation that writes (and maybe reads) | `Write` (one `PipelineTx`), steps from the modules involved |
| decisions that depend on data | `If` on a future's condition inside the same pipeline, not a round trip to Go |
| a set of rows to create or change | one set-based statement (`INSERT ... SELECT`, `VALUES :rows`, conditional `UPDATE`), never a Go loop of one-row statements |
| a value one step produces for the next | `runtime.Arg` forwarding, never read-back-and-pass |
| one query, nothing else | still `Read`: the tenant context needs the transaction, and the transaction costs no extra turn |
| rows to consume one by one, or too many to hold | `Module.Stream...` inside `ReadTx` |
| a statement that must lock rows in a stable order | `ASC` presort on its list/tuple parameter (`ActivateProducts`) |
| an action that cannot be inside the database transaction (a provider call) | outside it, with the effect recorded under an idempotency key (stage 4) |

## 9. Observability

`platform.DB.Stats()` is the `runtime.CacheStats` of the owning `*Queries`: `WirePipelines`, `SequentialPipelines`,
`FallbackReasons`, `WireDescribes` and the cache counters. Services export them as metrics; tests assert them
(`SequentialPipelines == 0`). `testpg` opens pools with `runtime.WireRequired`, so a pipeline that would fall back
fails the test instead of passing slowly, and `testpg.Turns` (a counting dialer: a turn is a read that follows a
write) measures real network round trips as DOCS recommends. Constraint violations surface as `*pgconn.PgError`;
`platform.Constraint(err)` names the constraint, which facades turn into typed checks (`catalog.IsCategoryCycle`).

## 10. Testing

Every test run creates one throwaway database (`CREATE DATABASE ... OWNER marketplace_owner`), applies every
module's migrations as the owner, and drops it at exit; roles are created only when missing. Tests run in parallel
inside a package, each on its own tenant, and share one seeded read-only dataset where the data is only read
(`Seeded`); a test that changes data seeds its own marketplace (`SeedOne`). Real PostgreSQL 18 only; the example is
deliberately PostgreSQL-specific (RLS, advisory locks, range and partial indexes, recursive CTEs).
`sqlgen-verify` runs over every module's configuration against the migrated database as the application role
(`TestVerifyEveryModuleConfig`; the findings that remain are justified in the test and in DOGFOOD).
`make test-marketplace` runs everything; `make check` also vets the module and checks the generated code.

## 11. The seed

`internal/seed` produces a deterministic marketplace per `Spec`: tenants with a 33-category tree, 25 typed
attributes (enum, integer, decimal, boolean, text) with required ones, about 145 products per tenant with `seed.Small()` (`seed.Demo()` is about three times that; typed
values, up to four variants each, images, a relation graph with nested bundles), two drafts that cannot go live, and
sellers onboarded through the application use case with 180 published listings per tenant (`Small`). It is a client of the
modules, not a shortcut around them.

## 12. Where the classic patterns live

| Pattern | Where | Stage |
|---|---|---|
| Typed EAV | catalog attributes | 1 |
| Graph schema | category tree (recursive), product relations (typed edges, traversal, BOM) | 1 |
| Class-table inheritance with discriminator | tenants parties/people/organizations | 1 |
| Append-only log | audit entries | 1 |
| Multi-tenancy with RLS and composite keys | everywhere | 1 |
| Inventory movement ledger + reservations | inventory | 3 |
| Idempotency keys and request fingerprints | checkout | 3 |
| Event sourcing | payments (events authoritative, projection) | 4 |
| Inbox / transactional outbox with `SKIP LOCKED` | payments webhooks / integration | 4, 6 |
| Double-entry ledger | ledger | 5 |
| CQRS projections | analytics | 6 |
| Durable workflows (DBOS) | orders, payments, fulfillment, payouts | 4+ |

## 13. Decisions that complete or deviate from the proposal (m14)

1. **Schemas per module** (`catalog.products`), not prefixed names: ownership is visible in every statement and
   `GRANT`/`REVOKE` can follow it later.
2. **A kernel module, `platform`**, owns the database handle, the transactions and the tenant context. m14 left
   "who owns the pipeline" open; the answer is that the orchestrator calls the kernel and modules only contribute steps.
3. **Every data access is a pipeline**, including a single read, because RLS context needs a transaction and a
   pipeline puts the context in the same turn.
4. **A control-plane role** (`marketplace_operator`, `BYPASSRLS`, not an owner) provisions tenants and seeds; m14
   only required a non-owner application role. Forced RLS applies to the owner role too.
5. **An `audit` module in stage 1** (m14 lists audit as a later omission) because it is the smallest module that makes
   the cross-module step idiom visible, and the pipeline-composition requirement needed a third participant.
6. **Listing price lives on the listing** (the seller's asking price). Pricing (stage 3) adds effective-dated
   prices and promotions on top and the order snapshots whichever applies.
7. **Variants, not products, are what listings offer**; `catalog.VariantCards` is therefore the "listing card"
   contract (one row per variant of an active product, with the product, brand, category and primary image).
8. **Cross-module FKs only onto declared key tables**, composite, `RESTRICT` (section 3); m14 only said "composite
   tenant keys".
9. **Attribute keys are unique per tenant**, so an attribute shared by several categories is defined once at their
   common ancestor (and applies to the whole subtree); applicability is a trigger because a foreign key cannot say it.
10. **A sellers' invariant in the database**: a published listing needs an active seller, checked by a deferred
    constraint trigger at COMMIT that share-locks the seller row (so a concurrent suspension waits and then pauses the
    listing), so a use case may do both steps in any order but cannot commit a violation.
11. **Dependencies**: no third-party dependency beyond pgx (through pgxwire) and the repository's own `verify`; DBOS
    arrives in stage 4 as the only addition.

## 14. Stages

1. **Foundation (this stage)**: platform, tenants, catalog, sellers, audit, the application layer with onboarding,
   publish, suspend and the storefront page, the seed, the isolation and composition tests, `sqlgen-verify`.
2. **Read side**: search and facets (full-text, category subtree, EAV filters, price ranges in one composable query),
   more public contracts, projections, multi-read pipelines, an HTTP read API.
3. **Commerce core**: pricing, inventory, carts, idempotent pipeline-first checkout (parent order, suborders,
   reservations, snapshots; `INSERT ... SELECT` from the cart; conditional updates with row-count assertions; bounded
   retry on serialization failures).
4. **Payments and DBOS**: event-sourced payments, webhook inbox, `dbos.enqueue_workflow` from the checkout
   transaction, durable messages, idempotent effects.
5. **Ledger and fulfillment**: double-entry journals with a database-enforced balance, shipments, returns, refunds, payouts.
6. **Background and analytics**: imports, outbox dispatch, reconciliation, projections, streaming exports.

## 15. Open decisions

- **Opaque ids on the outside**: bigint identity internally; the HTTP layer needs a token scheme (encrypted id,
  UUIDv7 column, or hashids). Decide in stage 2.
- **Search**: PostgreSQL full-text with a `simple` configuration for now; per-language configurations and trigram
  matching need a per-tenant language setting.
- **Plan caching on the wire path**: the unprepared single-round-trip path plans every statement every time; for the
  heaviest composed reads that costs more than the saved round trip (DOGFOOD). Either sqlgen adds prepared-statement
  reuse to `pgxwire`, or the heaviest reads become plain prepared queries inside a tenant-scoped transaction.
- **Per-tenant settings schema**: `tenants.settings` stores JSON by key; a typed registry of known keys (with defaults and
  validation) is worth adding with the first module that reads one.
- **RLS for views**: if a module ever exposes a database view instead of a `runtime.Query`, it must be
  `security_invoker` so policies apply; not needed yet.
- **Partitioning and archiving**: deliberately none until a measured need.
