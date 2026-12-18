# Marketplace: architecture

A multi-tenant, B2C-first marketplace on PostgreSQL 18, built end to end with sqlgen. This document is the design
of the WHOLE application; the code in this directory is the part built so far (section 14). When code and document
disagree, that is a bug in one of them: the tests that pin the rules are named in each section.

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

A deployment turns PostgreSQL's JIT off for the database (`ALTER DATABASE <database> SET jit = off`; DOGFOOD 22).

| Module | Schema | Owns | Stage | Depends on |
|---|---|---|---|---|
| platform | `platform` | tenant context, RLS helpers, migration ledger, the database handle and transactions | 1 | none |
| tenants | `tenants` | tenants, parties (people, organizations), users, roles, memberships, settings | 1 | platform |
| catalog | `catalog` | brands, category tree, products, variants, typed EAV, relation graph, images | 1 | tenants |
| sellers | `sellers` | seller accounts, fulfillment location, listings | 1 | tenants, catalog |
| audit | `audit` | append-only audit log | 1 | tenants |
| search | none | the composed product search and its facets | 2 | tenants, catalog, sellers |
| pricing | `pricing` | effective-dated prices, promotions, coupons, redemptions | 3a | sellers |
| inventory | `inventory` | stock balances, movement ledger, reservations | 3a | catalog, sellers |
| orders | `orders` | carts, checkout idempotency, orders, suborders, snapshots | 3b | tenants, catalog, sellers, pricing, inventory |
| payments | `payments` | intents (the projection), append-only events (event sourced), the inbox of provider notifications | 4 | orders |
| fulfillment | `fulfillment` | one shipment per suborder: shipped, delivered or canceled; its returns | 5 | orders, inventory |
| ledger | `ledger` | the marketplace's terms, double-entry journals and postings, sellers' payouts | 5 | tenants, sellers, orders, payments |
| integration | `integration` | transactional outbox, webhook delivery | 6 | orders |
| analytics | `analytics` | incremental projections, reports | 6 | read-only on contracts |

"Depends on" is the migration order and the import order: a module may import and reference only modules above it
(`internal/bootstrap` lists them in that order and applies the migrations in it). There are no import cycles because
dependencies only point up; a feedback ("when X happens in orders, update Y in analytics") is a step the orchestrator
queues, or an event, never a back-edge. `internal/app` (the use cases) and `internal/httpapi` (the HTTP API) sit above
every module and, like `search`, own no tables. `internal/payflow` (the durable workflows that move the money, 7.9)
sits above `app`, and owns none either: DBOS's tables are in schema `dbos`.

### Layout of a module

```
internal/<module>/
  <module>.go            the facade: Migrations(), row type aliases, In(p, tenant) Ops, one per step
  contract.go            the public query contracts (named queries with documented columns)
  sqlgen.yaml            the module's statements (package <module>db, out: internal/<module>db/...)
  migrations/001_*.sql   plain SQL, embedded, applied in file order
  internal/<module>db/   generated; private to the module by Go's internal rule
  <module>_test.go       tests against a real PostgreSQL (internal/testpg)
```

`internal/<module>db` can be imported by the module only, so another module cannot call a statement the facade does not
expose. This is sqlgen's documented "module boundary" pattern (DOCS "Module boundaries").

### What a module may expose

1. **Named query constructors** (`contract.go`): functions returning `sqlgen.Query` for other modules to compose into
   their SQL (`catalog.Matches`, `catalog.SellableVariants`, `tenants.PartyDirectory`, `sellers.PublishedOffers`).
   Each documents its **output columns and types** and carries the tenant predicate itself (but for
   `orders.Suborders` and `SuborderNamed`, which a statement joins by `tenant_id` to what carries it, so that the
   statement binds the tenant once). A `sqlgen.Query` is not a typed view and not an access boundary: its columns are a
   contract the module's tests pin, and row-level security is the wall. A query is added to the contract only when
   another module needs it; the contract grows by decision, not by accident.
2. **Operations as pipeline steps** (`In(p, tenant).Step(...)`): typed methods that queue one statement on a shared
   pipeline and return its future. Steps take values from earlier steps as `sqlgen.Arg[T]`. They never begin or end a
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
| `tenants.parties (tenant_id, id)` | sellers, later orders (buyer) | parties are never deleted, only disabled |
| `tenants.users (tenant_id, id)` | audit (actor), later orders | users are disabled, not deleted |
| `catalog.variants (tenant_id, id)` | sellers.listings, later inventory, orders | retired by product status, never deleted |
| `catalog.products`, `catalog.categories` | later pricing, orders snapshots | same |
| `sellers.listings (tenant_id, id)`, `sellers.sellers` | later pricing, inventory, orders | listings are never deleted |
| `orders.orders (tenant_id, id)` | payments | an order is never deleted; only its status changes |
| `orders.suborders (tenant_id, id)`, `(tenant_id, id, seller_id)` | payments, fulfillment, ledger | a suborder is never changed or deleted |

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
- **Every tenant-plane statement carries its tenant predicate** (`WHERE tenant_id = :tenant_id`), so the
  planner uses the tenant-first indexes and a missing RLS context can never widen a result. A secondary index need not
  lead with the tenant, and `catalog.product_relations_incoming` `(to_product_id, tenant_id, relation)` deliberately
  does not: led by `tenant_id` it would rival the primary key of `product_relations` for the links going out of a
  product, which it can narrow by tenant alone (7.5).
- **Row-level security as defense in depth.** Every tenant table has `ENABLE` and `FORCE ROW LEVEL SECURITY` and one
  policy, `USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint)`, for reads and (having no
  `WITH CHECK` of its own) for writes. Its module's migration spells out two plain statements per table (the
  `ALTER TABLE` and the `CREATE POLICY`): no helper function, because a function is stored code, and no
  generator, because the repetition is short, greppable and checked (`TestEveryTenantTableFollowsTheTenancyRules`
  fails for a table that lacks the pair or words it differently). With no tenant context the setting is NULL, the
  policy is false, and the table reads as empty and refuses writes: default deny. `tenants.tenants` is read-only for
  the application role (a SELECT policy and no write privilege): provisioning is the control plane's.
- **The context is transaction-local.** `platform.DB.Read/Write` queue `set_config('app.tenant_id', $1, true)` as
  the first step of the pipeline's transaction; `is_local = true` makes it vanish at COMMIT/ROLLBACK, so it can never
  leak to the next user of a pooled connection. On the wire path the step costs nothing (it is one more statement in
  the same batch); plain single queries outside a transaction have no tenant and therefore see nothing, by design.
- **Three database roles.** `marketplace_owner` owns the objects and runs migrations (RLS is FORCEd on it too);
  `marketplace_app` is what the application connects as: it owns nothing, has DML only (no TRUNCATE, no REFERENCES,
  no DDL), and no BYPASSRLS; `marketplace_operator` is the control plane (tenant provisioning, seeding,
  reconciliation's listing of what is left over, later cross-tenant reporting), non-owner, `BYPASSRLS`. Roles are
  cluster-wide, so `bootstrap.ProvisionRoles` is provisioning, not a migration: one query asks the database which
  roles are missing and has it write their `CREATE ROLE` (it quotes the names and the passwords), so provisioning
  that finds them all costs one round trip; a missing one is asked again under an advisory lock (the database's:
  concurrent provisioners connect to one database) and created in a second query. That second query exists because
  `CREATE ROLE` has no `IF NOT EXISTS`, and making it conditional in the database would take a `DO` block, code this
  example does not run. The same query compares the roles that exist with the design, so that an existing role is no
  longer accepted whatever it is: LOGIN; no SUPERUSER, CREATEROLE, CREATEDB or REPLICATION; BYPASSRLS for the
  operator only; a member of no role (membership of a role with BYPASSRLS, or of the owner, is the same power one
  `SET ROLE` away); no default `app.tenant_id` set for the role (`ALTER ROLE ... SET`: every connection would carry
  a tenant, and the policies would show its rows to a request that names none). One that differs fails the deploy
  with a `bootstrap.RoleAttributeError` per difference (the role, what it has, what it needs), before anything is
  created, and is never altered (the deploy did not create it: whoever did decides). Passwords of existing roles
  are not compared; other settings of a role are not either (`row_security = off` makes a query fail, not bypass).
  The check is **deploy-time only**, by decision: the application has no startup step (`platform.New` wraps a pool
  and does no I/O), and a check at connect would cost one more round trip per process or one more statement in every
  pipeline. What it leaves open: a role altered after the deploy (until the next one: running `ProvisionRoles`
  again is the check, at one round trip), a default tenant set for the database or the server (`ALTER DATABASE ...
  SET`, `ALTER SYSTEM`) or by the connection (`PGOPTIONS`), and an application started with the credentials of the
  wrong role (the operator's, say): nothing a deploy can see. The last is a deployment's configuration;
  `platform.RequireEveryTenant` guards the opposite mistake, the control plane on the application's role, in the
  pipelines that need it. The `tenants.tenants` table has a read policy for the own row and no INSERT policy: only the
  control plane creates a marketplace, and only through `app.ProvisionMarketplace`, which writes the tenant and its
  ledger's terms in one transaction (the tenants module does not write the ledger;
  `TestOnlyTheApplicationProvisionsMarketplaces`).
- Tests: `TestRowLevelSecurity` (no context sees nothing; a tenant sees only its rows; cannot insert, update or delete
  another's; the table owner is bound by FORCE; a tenant cannot provision tenants),
  `TestTenantContextDoesNotLeakAcrossPooledConnections` (one physical connection, scoped transaction, then raw read),
  `TestEveryTenantTableFollowsTheTenancyRules`, `TestProvisioningRefusesAnExistingRoleWithOtherAttributes` (every
  combination of attributes that differ, for a role that bypasses RLS and one that does not),
  `TestProvisioningRefusesAMembershipAndADefaultTenant`,
  `TestOfTwoProvisionersOneCreatesTheRole` (also for a role the other provisioner created with more power).

## 5. Data rules

- **Money**: integer minor units (`bigint`, `CHECK (>= 0)` where it is an amount), never floats; one currency per
  marketplace, stored once in `tenants.tenants.currency` and never repeated per row. A listing's `price_minor` is the
  seller's asking price; effective-dated prices, promotions and the order snapshot belong to pricing and orders.
- **Ids**: `bigint generated always as identity` per table, internal only: keys, foreign keys, values forwarded
  between steps. What a client may name (categories, products, variants, sellers, listings) also has a
  `public_id uuid DEFAULT uuidv7()` (PostgreSQL 18), unique per tenant; `platform.PublicID` is its Go type and the read
  API accepts and returns nothing else (`TestSearchThenProductPage`). An outside id is resolved by the first step of
  the pipeline that needs it and the `bigint` is forwarded to the later ones, so it costs no round trip. Natural keys
  (slugs, SKUs, `external_ref`) exist wherever an import or integration needs idempotency.
- **Time**: `timestamptz`, UTC in Go, `now()` (transaction time) for `created_at`, `updated_at` and the instants of a
  lifecycle (published_at, suspended_at, activated_at), which are records no rule reads; only business-meaningful
  instants are stored. Nothing depends on the server's time zone. A rule that turns on the clock reads
  `statement_timestamp()`, the time its statement runs, never `now()`, the time its transaction began: a price period
  starts and ends, a hold is made, runs out, is shipped or settled, and a redemption falls in its window when the
  statement does it, so a transaction that began earlier (or waited for a lock) cannot backdate a price, ship a hold
  that ran out while it waited, or redeem in a window that has closed (`TestAPriceTakesEffectWhenTheChangeIsMade`,
  `TestHoldsAreTimedWhenTheStatementRuns`, `TestARedemptionIsTimedWhenItIsMade`).
- **Enumerations**: `text` with a `CHECK (col IN (...))`, mirrored by Go constants in the facade. No PostgreSQL enum
  types (they are hard to evolve and awkward for generated code).
- **JSONB** only for genuinely free-form data (tenant settings, product metadata, audit details, export attributes);
  never for something a query filters on. Variants and attributes that drive a purchase are relational or typed EAV.
- **EAV** (catalog): definitions tied to a category and inherited by its subtree; values typed by a discriminator
  checked against the definition by a composite FK, exactly one typed column set (a `CHECK`), enum options tied to the
  same attribute by FK, applicability to the product's category by the catalog's statements (the writes that could
  strand a value, that is a value write, a product's category change and a category move, each check afterwards and fail
  the pipeline; value writers take the tenant's category lock shared, category moves exclusive, so a move and a value
  written below it cannot both pass, and hold the products they write `FOR NO KEY UPDATE` as every write of a
  product's children does (see "Size of a product"), so that a product's change of category, which updates the row,
  and a value written for it cannot both pass either), and a definition's category
  fixed by privilege (the column is left out of the UPDATE grant). Decimal attributes are specifications, never money,
  and they are exact end to end: written, read back (the product page too) and used as range bounds and facet bounds as
  `platform.Decimal` (a string in JSON), never as `float64`. Tests: `TestAttributeValuesAreTypedAndScoped`,
  `TestFacetBoundsFindWhatTheyCameFrom`.
- **What travels back is bounded.** Whatever a client sends back as a filter or inside a cursor (titles, creation
  times, brand slugs, attribute keys, option values, free-text values) has the same bound as a constraint and in the Go
  that accepts it, so no page or facet shows a value a search refuses (`TestDatabaseAdmitsWhatSearchCanFilterOn` and
  `TestNewestPagesAtTheBoundsOfCreationTimes` pin the two).
- **Graph** (catalog): the category tree is an adjacency list with recursive CTEs and a concurrency-safe acyclicity
  guard (`MoveCategory` queues a per-tenant advisory lock, a guard statement that returns a row for a move under the
  category's own subtree, and the update; the second of two opposite moves waits for the lock and then sees the first;
  `TestCategoryTreeCannotBecomeCyclic` includes a deterministic race that fails without the lock; the writes that take
  the lock are refused under any isolation level but READ COMMITTED, because a snapshot taken before the wait cannot see
  the move it waited for); `product_relations` is a typed edge table with real FKs (symmetric kinds stored once, smaller
  id first), traversed with a cycle-safe recursive CTE. A bundle explodes into its leaf components level by level, the
  quantities of a component added up at each level, so the cost grows with the links read and not with the paths through
  them (exponential in the depth). It is bounded: 32 levels, 1000 links (one counting once per level it is reached at)
  and 10^12 of a component; a cycle exceeds the depth. Past a bound nothing is listed, the page says
  `components_omitted` and the server logs it (`TestBundlesExplodeLikeTheirPaths`, `TestBundleExpansionIsBounded`). The
  write side refuses what the read side would have to cut off (see "Bundle graph" below).
- **Size of a product** (catalog): the pages list every variant, image and attribute value of a product, so the module
  keeps a counter per product (`catalog.product_sizes`) with the limits as named `CHECK`s: at most 100 variants, 20
  images, 50 attribute values and 50 bundles the product is part of. Every statement that writes those rows is one
  statement: a data-modifying CTE upserts the rows and returns, for each, whether it inserted it (`xmax = 0`: a row it
  updated, or found inserted by a writer it waited for, is not new), and the counter adds the inserted ones by
  `ON CONFLICT DO UPDATE`, so a re-import counts nothing, two imports of the same new rows count them once, and the
  violation is the named constraint (`product_has_too_many_variants`, ...), which the facade turns into a typed
  `catalog.BoundError` (`catalog.AsBoundError`). Two writers of one product's variants, images or attribute values take
  turns before either writes a row: each statement holds its products `FOR NO KEY UPDATE`, in id order, until the
  transaction ends (a foreign key's check takes `FOR KEY SHARE` and does not wait). Turns taken only at the counter's
  row would come too late: two writers of the same new variant could both pass `ON CONFLICT`'s check of the SKU and
  collide on the unique index of colour and size, which `ON CONFLICT` does not absorb (an untyped 23505, one run in
  twenty of `TestCountersAreTheNumberOfRows`). With the turns a collision on the other unique index is a real one, and
  typed too: `VariantOptionsTaken` (`variants_one_per_options`), `SecondPrimaryImage` (`product_images_one_primary`).
  A bundle write holds the products it makes part of a bundle the same way (`LockProducts`, before the bundle graph's
  lock: see "Locks are taken in one global order"); counting their bundles without holding them, it deadlocked with a
  writer of their variants. The roles of the application may not delete a counter.
  Tests: `TestProductSizeIsBounded` (the limit, the limit plus one, an over-limit batch that stores nothing, a race for
  the last place), `TestCountersAreTheNumberOfRows` (random sequences, three writers at a time),
  `TestConcurrentImportsOfTheSameRowsCountThemOnce`, `TestOnlyBundlesAreCounted`,
  `TestWritesOfAProductsChildrenHoldTheProduct`, `TestChildWritesOfAProductThenItsVariantsDoNotDeadlock`,
  `TestWritersOfProductsNeverDeadlock`, `TestAnotherVariantOfTheSameOptionsOrPrimaryImageIsABound`.
- **Bundle graph** (catalog): a write of `part_of_bundle` edges (`ImportRelations`, at most 200 edges a call) is the
  guards' pipeline, all on the caller's transaction: `platform.RequireReadCommitted` (which fails the pipeline under any
  other isolation level: the guards see what the writer they waited for committed only under READ COMMITTED), the
  products made part of a bundle (`LockProducts`, whose bundles the write counts; it forwards the ids it holds, and
  the write relates no other part: one created while the write waited for the graph would be locked after the
  graph's lock, which deadlocked with a writer of its variants, `TestBundleWritesRelateOnlyThePartsTheyHeld`), the
  tenant's bundle-graph advisory lock (`LockBundleGraph`, exclusive, until the transaction ends; written as a bare
  `SELECT pg_advisory_xact_lock(...)` because `SELECT 1 FROM pg_advisory_xact_lock(k) WHERE <check>` never takes the
  lock when the check is false), the write with its counter, then the guards (each a statement that must return no row):
  `BundleContainers` (the bundles written to and every bundle that contains them, however deep, are at most
  `MaxBundleContainers` = 200: it is what the other two walk, so what they cost), `BundleCycle` (a written bundle is its
  own container after a step or more, found with a recursive CTE under `UNION`, so an existing cycle cannot loop it) and
  `BundleChecks` (the expansion of each of those bundles, level by level as the read does, passes the depth 32, the
  1000 links or 10^12 of a component: `BundleOverBounds`; or finding that would read more than `MaxBundleWalkLinks` =
  20,000 links: `TooManyLinksToCheck`, its own refusal with the budget as its limit). It returns a verdict, and two
  statements that take it as a forwarded value (`RefusedBundleWrite`) are the two refusals. The walk of a bundle is a
  chain of levels, and a level at a depth decides the rest, so the checks walk each level once for each depth it is
  reached at and every bundle follows its chain through them: a product in many bundles is read once a depth, not once
  a bundle. Read one bundle at a time, a component more for a product in 197 bundles was 197 walks of its expansion
  (0.8 s under the lock), and legal writes elsewhere could bring a bundle past the budget for good, edges never being
  deleted (`TestBundlesInManyBundlesCanStillBeAddedTo`); now it is three (0.1 s,
  `TestTheChecksOfABundleWriteReadSharedComponentsOnce`). The budget is a running total, decided first, so the walk
  stops where it passes (`TestTheChecksOfABundleWriteHaveABudget`: at it, and two links past it). Like
  `MaxBundleContainers` it is a bound of the write, not of a bundle: legal writes elsewhere in the graph (more
  containers, or more components of theirs) can still bring a bundle past it, and then nothing can be added to it or
  below it. A component's quantity is bounded on each component (`TestTheQuantityBoundIsOnEachComponent`). A refusal
  fails the pipeline, so the whole write rolls back; `catalog.AsBoundError` gives `BundleCycle`, `TooManyContainers`,
  `BundleOverBounds`, `TooManyLinksToCheck` (a product that is part of itself is the CHECK
  `product_relations_no_self_loop`, mapped to `BundleCycle` too). Every statement of a pipeline runs even
  after an earlier guard failed, so each walk is capped (`LIMIT` on what it reaches) and probes by key through `LATERAL
  (...) OFFSET 0`, because the planner, told nothing, joins a recursive step by scanning
  (`TestBundleGuardsCostTheSameWhateverTheContainers`: the work of a guard is the same for 300 and 1500 containers).
  Tests: `TestBundleCyclesAreRefused` (lengths 1, 2, 3, 10, 31, alone, in a batch, a whole cycle in one batch),
  `TestBundleWritesFollowTheModel` (random batches against a model),
  `TestBundlesAreStoredWithinTheBoundsOfTheirExpansion` (depth, width and quantity, at the bound and one past it, in the
  bundle written and in one above it), `TestBundleEdgesThatCloseACycleTogetherTakeTurns` and
  `...PassTheBoundsTogetherTakeTurns` (a held transaction between the statements of the first writer; the second must
  wait), `TestBundleWritesRefuseSnapshotIsolation`. Removing any one guard fails at least one of them.
- **Prices** (pricing): `pricing.listing_prices` keeps every period a listing had a price, as a `tstzrange`, keyed by
  listing first; a unique index allows one open period per listing, and the roles of the application may update the
  period column only (`GRANT UPDATE (period)`), never the price, and may not delete or truncate. The asking price on
  `sellers.listings` is what search and the pages show, and its history follows it: every write of an asking price
  (`ImportListings`, `ChangePrice` of sellers) takes a `sellers.PriceHistory`, which is `pricing.FollowAskingPrices`,
  and queues it in the same pipeline after the write (a nil one fails the pipeline with `sellers.ErrNoPriceHistory`:
  there is no write of an asking price without its history). `FollowAskingPrices` is a READ COMMITTED check and two
  statements over the asking prices just written: end each open period of another price at the statement's
  `statement_timestamp()`, which the first returns as a forwarded value, and start the new price's period from that
  same instant. That every period ends where the next begins, so that periods never overlap, is this discipline of the
  statements, not a constraint (an exclusion constraint would need `btree_gist`, which ships code; a writer that
  bypasses the module can insert an overlapping period). Two writers of a listing take turns on the listing's row,
  which the write of the asking price locks (`TestConcurrentPriceChangesTakeTurns`): a change ends the period that
  the one before it opened, whether that one committed while this transaction was open or was made earlier in it,
  because it is made after it (`TestAChangeFollowsTheChangesBeforeIt`). Only a period that begins after the change
  (a bypassing writer's period in the future, or a clock set back) is not ended, and the unique index then refuses
  the change (`PriceOverlaps`). A price takes effect when it is set: there is no effective-from argument, so nothing
  is written into the past, with one exception: the new period starts at the change but is seen from the commit, so
  a quote of an instant in between, taken before the commit, reads the old price, and after the commit the new one.
  That window lasts as long as the transaction stays open after the change, which is the caller's to keep short
  (`TestAPriceTakesEffectWhenTheChangeIsMade`). **The history begins with the listing**: its first period starts
  when its asking price is first written, and before that instant the listing has no price, so
  `pricing.EffectivePrices` (the price at an instant) and `pricing.PricedOffers` (adding the best automatic promotion)
  have no row for it; nothing falls back to the current asking price, which would rewrite the past
  (`TestAskingPriceWritesLeaveThePastAlone`). Both compose into any statement like the other contracts.
- **Promotions and coupons** (pricing): a promotion is a percent (basis points) or a fixed amount, marketplace-wide or
  of one seller, with a validity window; it applies by itself or only with a coupon. At most 20 automatic ones are
  active: `pricing.promotion_counts` holds the count with the limit as a `CHECK`, and creating and ending a promotion
  move it in the same statement. A coupon has a redemption limit overall and per party, each a counter with its `CHECK`
  (`coupons.redeemed_count`, `coupon_parties.redeemed_count` against the limit copied from the coupon by a composite
  FK). A redemption is a lock statement (the attempts at one coupon and reference take turns, so that a retry waits for
  the attempt it retries and finds it: `TestWritesTakeTurnsWithTheWriteInFlight`) and then one statement: a CTE checks
  that the coupon and its promotion are live and the reference unused, the party counter and the coupon counter are
  incremented, and the redemption is inserted. The violation of either limit is a named constraint, so of any number of
  concurrent redemptions exactly as many succeed as the limits allow. A canceled order gives its redemption back
  (`Unredeem`, once: the row stays, marked `returned_at`, and both counters go down), and its reference does not
  redeem that coupon again. Of a redemption the roles of the application can update that mark only. The discount is
  computed in the one statement of `PricedOffers`, exact and rounded down, and an exact big-integer oracle in the tests
  gives the same cents (`TestTheQuoteTakesOffExactlyWhatTheOracleSays`).
- **Stock** (inventory): `inventory.stock_items` holds one balance per (variant, seller location) and
  `inventory.stock_movements` is the append-only ledger: replaying it gives `on_hand` and `reserved` exactly
  (`Reconcile`; `TestTheLedgerReplaysToTheBalances` replays random histories against an independent model). `reserved`
  counts the units promised by open reservations (holds, `active`, which expire; and confirmed ones, which do not),
  `backorder_limit` how many may be promised past `on_hand` (`CHECK
  reserved <= on_hand + backorder_limit`). Every operation is one statement that writes the ledger rows and moves the
  balance by what they say (a CTE inserts the movements, the main statement updates the balance from them), after a lock
  statement that takes the stock items `FOR UPDATE` in id order (a pipeline's next statement sees what the lock waited
  for, because the transaction is pinned to READ COMMITTED); a statement's `WHERE` is the rule (room to promise, units
  on the shelf, an unexpired hold) and the facade asserts the row count, with a label for each refusal (`OutOfStock`,
  `NothingToConfirm`, `NothingToCommit`, `AdjustRefused`, `HolderAtItsLimit`). **Confirming** (`Confirm`: an order
  whose payment is about to be captured) turns a holder's holds, only those that have not run out, into reservations
  that do not expire, backordered units included; nothing moves, and only a release or a shipment (`Commit`) ends
  them. A holder holds an item at most once at a time (partial unique index), and at most `MaxHeldItems` items: the
  holder's reservations take turns on an advisory lock named by tenant and holder, then a guard statement counts them. A
  hold that ran out of time promises nothing: the Reserve pipeline ends the due holds of the items it asks for first. A
  sweep (`ExpireDue`, and that lazy expiry) picks the due holds once, locks their items and returns the ids it picked;
  the settlement ends those and no others, so it never ends a hold on an item it did not lock (picked again after the
  wait, it found the next due holds and deadlocked with a reservation: `TestASweepSettlesOnlyWhatItLocked`). A receipt
  and an adjustment carry a reference (required; `movements_referenced`), accepted once per item. A failed multi-line
  reservation vanishes whole with the pipeline's rollback. Movements and reservations cannot be updated or deleted by
  the roles of the application (a reservation changes only `status` and `settled_at`).
- **Carts and orders** (orders): a buyer has at most one open cart (partial unique index); every change of it moves
  its `revision` on to the next of one sequence, in the statement that locks its row (an upsert on that index), so a
  revision names one state of one cart, and the cart counts its lines (`carts_lines_within_bound`: at most 100, of at
  most 1000 units each). A checkout names the revision the buyer saw, an idempotency key, and the amount the cart page
  showed (`CartTotal`, with the coupon if one is entered): **the price charged is the price the buyer saw**. It places
  an order with one suborder per seller and a line per listing, each line a snapshot of what it cost then (the title,
  the SKU, the unit price, the automatic promotion's discount and the coupon's share), and closes the cart, in one
  statement that reads the cart and the prices once and places nothing unless its total is that amount, in the
  marketplace's currency (else `PriceChanged`, which says what the cart costs now:
  `TestACheckoutChargesWhatTheBuyerWasShown`). The cart page's total and the placement are one computation
  (`PricedCart`) of the same coupon terms (`pricing.Redeemable` before the redemption, `pricing.Redeemed` after). A
  coupon applies after the automatic promotion, to the lines of its seller (or every line): a percent takes its share
  of each line, rounded down; a fixed amount (at most what those lines cost) is split in proportion, each share
  rounded down and the units left over going one each to the largest remainders (the lowest listing on a tie), so that
  the shares add up to the amount (`TestCheckoutChargesWhatTheOracleSays` against an oracle in Go); a coupon that
  takes nothing off (no line of its seller, or only free ones) is refused (`CouponIdle`), not redeemed for nothing.
  Every total is a `CHECK` of its row (`orders_total_is_subtotal_less_discount`, the suborders' and the lines' own),
  and the unique keys say one order per cart and per `(buyer, idempotency key)`. **The order's history** is
  `orders.order_events`, an append-only event log (not event sourcing: the order's row is its state), numbered per
  order; the placement appends `placed` in its statement and the order page shows the history in its round trip. Its
  payment concludes it, `paid` or `canceled`, once (`Conclude` moves the status from `placed` and appends the event
  in one statement); fulfillment and refunds add their kinds, each about a suborder. Of an order the roles of the
  application can update the status only; suborders, lines and events they cannot update, and none of them can they
  delete (`TestAnOrderIsARecord`).
- **Payments** (event sourced): `payments.events` is the history, append-only by privilege, and `payments.intents` is
  its projection, written by the same statement (`Move`: the intent moves and the event is appended), so that
  `payments.Replay` of the events is the intent's state and version. The table of transitions is a Go value that the
  statement receives (`status IN (:from)`). No state is entered twice (the graph has no cycle,
  `TestTransitions`), so the check of the current state is the whole optimistic check: no expected version is passed.
  One intent per order, of the order's own total; the provider and its id of the payment are fixed by its first
  answer. A notification is kept once per `(provider, event id)` with the verified bytes and what came of it
  (`applied`, `stale`, `rejected` and why).
- **Idempotency convention**: an operation that a client or a job may repeat carries a natural key that is unique per
  tenant, and a bulk statement is an upsert by it; a single-entity registration (a party, a seller) is
  duplicate-guarded instead: the repeat fails on the unique key and the caller reads the row. The keys: `external_ref`
  of a party, slug of a product, `seller_sku` of a listing, `(tenant, buyer, idempotency_key)` plus a request
  fingerprint (SHA-256 of the revision, the coupon and the amount) for a checkout, `(tenant, suborder, key)` for a
  return request (a repeat is compared by its lines), the provider event id for a notification,
  `payment:<id>:authorize`, `capture` or `void` for the calls to a provider, `pay:<tenant>:<payment>` for an order's
  workflow (7.9). A retried bulk import returns the same ids (`TestImportsAreIdempotent`).
- **Retries** (a client that repeats a write after a lost answer; `platform.DB.Write`'s own retry reruns a
  transaction that rolled back, so it repeats nothing): a price change to the price in force changes nothing and
  records no audit entry; a receipt or adjustment with a reference already told is refused (`DuplicateReference`),
  so nothing is counted twice; a redemption with the same coupon and `CheckoutReference` finds the first and records
  nothing, and a repeated `Unredeem` gives nothing back; a repeated reservation of an item the holder holds is refused
  (`AlreadyHeld`), a repeated `Release` releases nothing, a repeated `Confirm` finds nothing to confirm
  (`NothingToConfirm`), and a repeated `Commit` finds nothing to ship
  (`NothingToCommit`); a repeated checkout answers the order the first placed (`Placed.Replayed`), and one under the
  same key for another request is refused (`KeyReused`). `CreatePromotion` and `CreateCoupon` have no key of the
  caller's: a coupon's code is unique, so a repeat is refused, but a repeated promotion is a second one (and takes a
  place among the 20 automatic ones); a caller that cannot tell whether its creation committed lists the promotions
  (`Promotions`) before it creates again.
- **Soft retire, not delete**: referenced rows are retired by status, and the module's statements delete nothing they
  count or record from. Privileges hold it where a deletion would break a rule: the audit log, the stock ledger and
  reservations, prices, redemptions, promotions, coupons and their counters, the stock balances and the sizes of
  products, intents, payment events and notifications, and the terms, journals and postings of the money ledger
  cannot be deleted (or truncated) by the application and operator roles, and the audit log, both ledgers and the
  payment events not updated either (nor the terms written by the application); the owner role could. The
  other tables keep the default DELETE grant (no statement uses it): `TestEveryTenantTableFollowsTheTenancyRules` pins
  every privilege of both roles on every table.
- **What shoppers may know of a product**: one on sale has a page and appears in searches and related products. Where
  it is part of a bundle, a retired one that was on sale (`products.activated_at`) keeps its title and quantity but no
  id; one that never was, a draft or a draft that was retired, shows its quantity only. The catalog's query withholds
  the rest, so it never leaves the module (`TestProductPageShowsNothingNeverOnSale`).

### What the database guarantees (pricing, inventory, orders, payments, fulfillment, ledger, the sizes of the catalog)

The migrations of these modules hold declarative DDL only: tables, columns, `CHECK`, `UNIQUE`, foreign keys (composite,
with the tenant), partial and unique indexes, RLS and `GRANT`/`REVOKE`; no function, trigger, procedure or extension
(`btree_gist`, for an exclusion constraint, ships code; the one stored code in the database is DBOS's, section 6). A
rule is enforced by one of three things, and it is said which:

- **By constraints and privileges, against any writer that is bound by them** (the roles of the application and the
  operator): every range and shape of a column (quantities, lengths, the movement kinds and their deltas, the
  reference of a delivery or a count), a counter within its limit (`stock_promised_within_backorder`, the
  `product_has_too_many_*` and `redemptions_*` checks, `too_many_automatic_promotions`), at most one active hold of an
  item per holder, one movement per reference, one journal per reference, a posting of a positive amount between two
  different accounts of the chart (so every journal balances), naming a seller exactly when one of them is a
  seller's, and a posting that names a seller and a suborder naming that suborder's seller (a composite foreign
  key), one shipment per suborder, of its seller, with the parcel and instants of its state (only a shipped one has a
  return window or is released), one return of a suborder open and one under a key, one payout of
  a seller under way and its payouts numbered each number once, one refund per cause, what a payment has refunded
  within what it captured, at most one open price period per listing, at most one open cart per
  buyer and 100 lines per cart, one order per cart and per buyer's key, the totals of each order, suborder and line
  (each the row's own subtotal less its discounts), a line's suborder of the same order and seller (a composite
  foreign key), and what privileges say:
  nobody but the owner of the tables deletes a movement, a redemption, a price, an order, its suborders and lines, a
  payment, its events or a notification, or updates more of them than the period of a price, the status and settlement
  time of a reservation, the mark of a redemption given back, the status of an order, the state of an intent (not its
  amount, currency or order), what came of a notification, the state, parcel, window, release and return count of a
  shipment, the status of a return, the restock mark of its lines, the status of a payout and that of a refund (its
  resolution by the operator alone); and no role of the application may delete or truncate a row of these tables or a
  counter of `product_sizes` (`TestEveryTenantTableFollowsTheTenancyRules` pins them). The tenant's rows are isolated by
  RLS as everywhere else.
- **By the module's statements, which are the only writers** (the generated statements are private to the module by
  Go's `internal` rule): that a counter is the number of rows it counts, that a balance is the sum of its movements,
  that a hold is promised only with room, shipped only unexpired and with the units on the shelf, ended once, that
  the bundle graph has no cycle and every bundle expands within the read bounds, that a redemption is counted
  against both limits exactly once and given back at most once, that a payment moves only as the table of
  transitions says, with its event, and that what a state means for the order, its stock and its coupon happens in
  the same transaction, that a captured payment of more than nothing has its journal and no other payment has one, with
  each suborder's total split into the commission of the marketplace's rate and the rest, that a shipment is shipped
  or canceled once, by its seller, with its units leaving the shelf or the promise and the refund opened in the same
  transaction, that a refund ends once and a refunded one reverses its share of what the capture posted, that no more
  units come back than were bought and no suborder has more than `orders.MaxReturns` returns (each is counted on
  its shipment, whose constraint holds the count), that a seller's money is released once, after the window, with
  nothing of the suborder left to refund, and is not taken back after, that a payout is of what is available and is
  posted once, that a price changes only by ending the open period and starting the next (so that the periods of a
  listing never overlap), that every asking price written has its period (sellers cannot write one without
  `pricing.FollowAskingPrices`), that a cart's counter is its lines and every change moves its revision on, that an
  order is placed only of the cart the buyer saw, of lines on sale and priced, with its stock held and its coupon
  redeemed, and that an order's totals are the sums of its suborders' and lines'. Each is a conditional
  `INSERT`/`UPDATE ... WHERE`, a CTE that writes the rows and moves
  their counter or balance in the same statement, or a guard statement under a lock, with the row count asserted; the
  tests prove them against random histories and real concurrent transactions (`TestCountersAreTheNumberOfRows`,
  `TestRedemptionCountersAreTheRedemptions`, `TestTheLedgerReplaysToTheBalances`,
  `TestConcurrentOperationsConserveTheStock`).
- **Not guaranteed against a writer that bypasses the module** (the owner of the tables, a superuser, a migration, a
  hand-written statement with the application's role where privileges allow): a balance or counter that no longer
  matches its rows (`stock_items`, `redeemed_count`, `product_sizes`, `promotion_counts` are updatable by the
  application role, because the statements update them), a hold promised without room or shipped expired, an ended
  hold that was not settled by its statement, a bundle graph with a cycle or past the bounds of its expansion,
  overlapping price periods, an asking price without its period (a listing priced by hand has a history that says
  otherwise, or none), a changed `period` of a price (the application role may update that column, because ending a
  period is an update), a cart line changed by hand without its revision (the checkout of the revision the buyer saw
  would place what the buyer did not see), and an order whose totals are not the sums of its rows (each row's own
  arithmetic is a `CHECK`; the sums across rows are the statement's). Reads detect the drift that matters
  (`Reconcile` and `inventory.Consistent` compare the shelf, the promise, the ledger and the active holds); the
  repair is a decision of the operator, not of a trigger. Moving a rule from the second list to the first needs a
  trigger or a constraint trigger, which this example does not use.

## 6. Migrations

Plain ordered SQL files per module, embedded in the module (`//go:embed migrations/*.sql`), applied by
`internal/migrate` in the dependency order of `internal/bootstrap`: one transaction per file, a checksum recorded in
`platform.schema_migrations (module, version)`, an advisory lock so concurrent deployers serialise, and an error when
an applied file was edited. One query compares every file with the ledger and returns the pending and the edited
ones, before anything runs: an edited file fails the deploy with nothing applied, and applying the migrations when
none is pending costs three round trips on a new connection however many files there are (the lock with the ledger's
DDL, the comparison, the unlock, none prepared first; `TestDeployingAgainCostsAFewRoundTrips`). A pending file is DDL
of its own and runs in its own transaction. No new dependency. Files are forward-only; a module that needs to change
a table adds `002_...sql`. The migration role is `marketplace_owner`; `GRANT`s to the other roles are `ALTER DEFAULT
PRIVILEGES` in the module's first file, so later tables inherit them. The example is unreleased: files may still
change, and a database made by an earlier version of it is recreated, not upgraded.

**DBOS** (`github.com/dbos-inc/dbos-transact-golang` v1.10.0, MIT, no paid feature) keeps the state of its workflows in
schema `dbos` of the same database, which is what lets a checkout enqueue one in its own transaction.
`bootstrap.Migrate` runs DBOS's own migrations (`dbos.Migrate`, as the owner) before the modules', and the application
launches it without migrating. What that installs is third-party infrastructure, not part of the example's rules, and
includes stored code: the plpgsql functions `dbos.enqueue_workflow` (which the checkout calls) and
`dbos.send_message` (which a notification calls), and a trigger with its function on `dbos.notifications`
(`TestMigrationsStoreNoCode` lists exactly these, so anything more fails). DBOS would grant an application role every
privilege on every table of the schema; the example grants instead what a checkout, a notification and a worker use
(`bootstrap/migrations/001_dbos_grants.sql`, pinned by `TestWhatTheApplicationMayDoWithDBOS`; each was found necessary
by revoking it), nothing to `PUBLIC` or the operator. A DBOS upgrade is a deliberate change that may need a grant.

### What the database guarantees

Migrations are declarative: tables, columns, `CHECK`, `UNIQUE`, composite foreign keys, indexes, generated columns,
row-level-security policies, `GRANT` and `REVOKE`, and nothing that stores code (no function, trigger or procedure,
DBOS's own aside:
`TestMigrationsStoreNoCode`, which asks the migrated database for functions, triggers, rules, operators, casts,
languages and extensions rather than reading the migrations). A rule that a constraint cannot state is a statement of
the module's sqlgen configuration, queued on the caller's pipeline with an assertion; the generated package is private
to the module (Go's `internal` rule), so those statements are the only writers the application has.

| Rule | Kept by | Against a writer that goes around the module |
|---|---|---|
| keys, tenancy of references, types, enumerations, one typed column per value, an option of its attribute, a suspension explained | constraint | holds |
| a tenant sees and writes only its rows | forced RLS policy | holds for the application role; the control plane bypasses it |
| the audit log is append-only | privilege: INSERT and SELECT only | holds for the application and operator roles; the owner can rewrite it |
| an attribute definition keeps its category | column privilege | same |
| the category tree is acyclic | `MoveCategory`: tree lock, guard statement | does not hold; every recursive read of the tree still ends on a cycle (`UNION`, or `CYCLE` where a row carries its depth: `TestReadsOfACycleEnd`) |
| an attribute value applies to its product's category | `SetAttributes` (tree lock shared, product rows `FOR NO KEY UPDATE`), `ImportProducts` (tree lock shared, product rows `FOR NO KEY UPDATE`), `MoveCategory` (tree lock): lock, write, check | does not hold |
| a published listing has an active seller | `Publish` (seller row `FOR SHARE`), `Suspend` (row updated, then listings paused), both READ COMMITTED only | does not hold |

A writer that is not the module is the application role with raw SQL (a bug, an injection), the control plane, or the
owner: each has the DML privileges of those tables, so each can write what the last three rules forbid. What the
database cannot do for them it does not pretend to: the tests that pin them go through the module (the races
deterministically, with a transaction held open between the module's own statements), and one case each writes around
the module to show the rule is the module's (`TestSellerAndListingInvariants`, `TestAuditLogIsAppendOnly`). The
transactions are READ COMMITTED, which these rules need: each statement of a pipeline then takes a new snapshot and sees
what the writer it waited for committed. The tree-dependent writes and `Suspend` and `Publish` refuse any other level
(`platform.RequireReadCommitted`; `TestTreeWritesRefuseSnapshotIsolation`,
`TestSuspendAndPublishRefuseSnapshotIsolation`), and so do the writes of pricing (`FollowAskingPrices`, `Redeem`) and of
inventory (`Receive`, `Adjust`, `Reserve`, `Release`, `Commit`, `ExpireDue`), each before its first lock
(`TestWritesRefuseSnapshotIsolation` in both). Their races run held too: `TestWritesTakeTurnsWithTheWriteInFlight`.

## 7. Composition across modules

This is the chapter the rest of the application is built on. There are three idioms, from most to least preferred.

### 7.1 Pipeline composition (the orchestrator owns the transaction, modules contribute steps)

**Roles.** The *orchestrator* (an `internal/app` use case) owns the transaction: it calls
`platform.DB.Write` or `Read`, which begins the pipeline's transaction, queues the tenant scope, and runs the callback
that **only queues**. The callback receives sqlgen's shared handle, `*sqlgen.Pipeline`: no module owns it, so every
module and the orchestrator hold the same type. A *module* contributes **typed steps**: `catalog.In(p,
tenant).Activate(id)` queues statements of the catalog's generated package on the orchestrator's pipeline (sqlgen's
`WrapPipeline`) and returns futures. The callback is pure queuing, so the retry policy of `Write` may run it again;
nothing in it touches the database or global state.

```go
// internal/app: the onboarding of a seller reads like a script. One transaction, one round trip.
err := db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
    people, sel, log := tenants.In(p, tenant), sellers.In(p, tenant), audit.In(p, tenant)

    party  := people.RegisterOrganization(in.LegalName, taxID, ref)  // tenants
    seller := sel.OpenSeller(party.Arg(), in.Slug).AssertFound()     // sellers, takes tenants' id
    sel.SetFulfillmentLocation(seller.Arg(), loc...).AssertRows(1)   // sellers
    sel.Activate(seller.Arg()).AssertRows(1).Label("activate seller") // aborts all if no location
    log.Record(in.Actor, "seller.onboarded", "seller", seller.Arg(), // audit, takes sellers' id
        audit.NoDetails)
    return nil
})
```

**Idioms** (every module follows them; the facade doc comments say so):

1. **A step is a method of the module's `Ops`**, a tenant-bound view built by `In(p *sqlgen.Pipeline, tenant)`.
   The view hides the tenant parameter and the generated names, adds nothing else, and allocates nothing
   (`BenchmarkViews`: 0 B/op, 0 allocs/op for `catalog.In` + `sellers.In`).
2. **Values flow as `sqlgen.Arg[T]`.** A step that consumes an id declares the parameter `Arg[int64]` in its YAML
   (`:party_id:Arg[int64]`); the producer's future gives `.Arg()`. The value never comes back to Go between the
   steps; `sqlgen.Val(x)` passes a known value. An unresolvable value fails the pipeline with a typed `ArgError`.
3. **Assertions are part of the step call** (`.AssertRows(n)`, `.AssertFound()`, `.Label("...")`): a failed one
   aborts and rolls back everything queued, in any module, and the error names the statement, the queue position and
   the label. They are also how a bulk step that skips unresolved natural keys is made strict.
4. **Branches are `p.If(cond, arm).ElseIf(...).Else(...)`** on a future's condition (`Found`, `NotFound`, `RowsGt`, or a
   condition the owning module declares in its `sqlgen.yaml` (`conds:`) and generates as a typed method,
   `<module>db.<Statement>Where(f).<Cond>(args)`, combined with `And/Or/Not`: the SQL of a condition lives in the
   module's YAML and application code never writes any); an arm queues on its own handle (`func(p *sqlgen.Pipeline)`,
   the same shared handle type) and may call any module's steps. `app.PublishListing` shows the shape: a sellers update
   guarded by a catalog query, then an `If` that records the audit entry when it applied and reads the reasons when it
   did not: three modules, two outcomes, one round trip either way.
5. **A module that needs its own branch** (catalog's `Activate`) uses the `If` of its own generated pipeline (typed
   arms) or `p.If` of the shared handle on the same shared pipeline: composition and branching nest.
6. **Data of other modules enters through their contracts** (query composition), inside the step: `sellers.Publish`
   composes `catalog.SellableVariants` into its `UPDATE`, so "active product" is the catalog's definition.
   Query composition and pipeline composition are two halves of one style: queries share *data*, steps share *work*.
7. **The owner of the pipeline is `platform`.** Its generated `Pipeline` is the handle the callback receives (and
   the one `If` arms receive); the owner's statement cache serves every module's steps (an operation on a view is
   cached under its own package-unique key, so there is no cross-module cache collision; sqlgen's documented
   "Cache identity").

**What it costs.** One transaction, one network round trip on the wire path including the first sighting where no
step needs the server's parameter types, and one extra "describe" turn the first time a shape with a forwarded
value is seen (counted in `CacheStats.WireDescribes`). What each use case costs is held by tests (section 9).
Allocations: the views add none; the cost of a pipeline is its statements and decoded rows (`BenchmarkCatalogReads`:
4 reads, 601 allocs/op; the read pages: section 7.5).

**Equivalence.** The tests run the same use case on the wire path and on a plain `*sql.DB` (sequential) and require
identical results (`TestOnboardSellerIsAtomic`, `TestPublishListing`, `TestPagesAreTheSameOnBothPaths`,
`TestSearchIsTheSameOnBothPaths`); `sqlgen.WireRequired`
makes a fallback an error, and `CacheStats` assertions (`SequentialPipelines == 0`, `FallbackReasons`) prove the
fast path ran.

**Friction.** Several parts of this style are heavier than they should be (a forwarding wrapper per statement per
module; the shared handle (`*sqlgen.Pipeline`, with `If` and `Abort`) already removed the owner's `If` handle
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
  `sqlgen.ErrTxAborted`: no savepoint undoes that one (DOCS 3.3, "Nested transactions"). A failed `Flush` directly
  inside `platform.DB.InTx`, or an error after which the server aborted the transaction, dooms it: handling the error
  does not make `platform.DB.InTx` commit (DOCS 3.3, "A transaction that can only be rolled back"). `ReadTx` calls
  `Commit` itself, so `fn` must return the errors it gets.
- Each module offers its non-pipeline operations as methods on its own `Module`, taking the `*sql.Tx`
  (`catalog.Module.ExportProducts(ctx, tx, tenant)`), which uses `q.WithTx(tx)` and releases the transaction-scoped
  statements when it is done. Several modules' `*Queries` can share one `*sql.Tx` this way, in one atomic unit.
- `fn` of `InTx` may run again: it must not have effects outside the transaction.
- A stream that stops early (`break`) releases its rows and statements (`TestExportStreamsProducts`).

Use it only when a pipeline cannot express the work; prefer set-based SQL (`INSERT ... SELECT`, conditional
`UPDATE`) over a read-modify-write loop in either style.

### 7.3 Reads

Independent reads that belong to one application operation are **one read pipeline** (`platform.DB.Read`): one snapshot
(REPEATABLE READ, READ ONLY; `TestPageIsOneSnapshot`), one round trip, any number of modules. A tenant-scoped read
cannot do without it: the tenant context needs the transaction. Two things let a page that looks sequential stay one
pipeline:

- **Forwarding.** `app.ProductPage` takes a public id: the first step resolves it (and aborts the page when nothing on
  sale has it), the next eight receive the `bigint` as `sqlgen.Arg`, and the breadcrumb receives a second forwarded
  value, the product's category.
- **Composing instead of reading back.** Whatever a later statement needs of an earlier one's rows is the earlier
  query composed into it, with its seek and limit when it is a page: `search` asks for the colors of the products of
  `searchdb.HitsQuery(page)`. The same snapshot makes both evaluations agree (the cost: DOGFOOD 10).

`TestPagesAreTheSameOnBothPaths` and `TestSearchIsTheSameOnBothPaths` compare with the sequential path;
`TestPagesStayInsideTheMarketplace` and `TestSearchStaysInsideTheMarketplace` check tenant isolation, the latter also
with row-level security bypassed.

### 7.4 The search: one page out of three modules

`search` owns no table. Each statement of its `sqlgen.yaml` is a frame of slots that producers fill, and every
filter lives with the module that owns the data:

```yaml
# internal/search/sqlgen.yaml, shortened
- name: Hits
  kind: many
  args: struct
  sql: |
    SELECT m.product_id:int64, m.title:string, best.price_minor AS from_price_minor:int64,
           pd.display_name AS seller_name:string
    FROM (:products:sqlgen.Query) AS m                 -- catalog.Matches: text, subtree, EAV
    CROSS JOIN LATERAL (                               -- the cheapest live offer
      SELECT o.price_minor, o.seller_party_id
      FROM (:variants:sqlgen.Query) AS v               -- catalog.VariantProducts
      JOIN (:offers:sqlgen.Query) AS o                 -- sellers.PublishedOffers: price range
        ON o.variant_id = v.variant_id
      WHERE v.product_id = m.product_id
      ORDER BY o.price_minor, o.listing_id
      LIMIT 1
    ) AS best
    JOIN (:parties:sqlgen.Query) AS pd ON pd.party_id = best.seller_party_id
    WHERE :after:sqlgen.Seek
    ORDER BY :sort:sqlgen.Order(rank, from_price_minor, title, created_at, product_public_id)
    LIMIT :limit:int64
```

- **Typed filters, no SQL from callers.** `search.NewRequest` turns `Params` into a `Request` that holds only what a
  statement can answer: bounded text, brands, page size and cursor, `catalog.AttributeFilter` values built by
  `HasOption`, `HasFlag` and `InRange` (at most `catalog.MaxAttributeFilters`, one per attribute) and a
  `sellers.PriceRange`. `catalog.Matches` turns them into optional blocks and composed queries: full text
  (`websearch_to_tsquery`), the category subtree (recursive CTE) and the EAV filters (one `VALUES` list; values of one
  attribute are alternatives, different attributes must all hold).
- **Facets count everything but themselves.** The brand, price and per-attribute counts are taken over the search
  without the filter of their own dimension, so the alternatives to a choice stay visible: the brand and attribute
  counts compose `SoldProducts` over a `MatchFilter` changed in Go (`Without(key)`), the price bands compose the
  matches without the price range. The brand facet lists the selected brands, always, then the largest. The price
  bands are cut over each product's cheapest offer, and a band counts the products with any offer in it: exactly what
  the search finds with the band as its price range, so a product may count in several.
- **Contracts are cut by purpose.** `SellableVariants` (variants of active products, with SKU) serves writes and
  product pages; `VariantProducts` is only variant to product, because every join in a contract is planned again by
  every statement composing it (DOGFOOD 6).
- **Keyset pages.** Five orders, each with the product's public id as the unique tie-breaker; the cursor is the sort
  key of the last hit, base64url JSON, refused when malformed or made under another order. It is not signed: any
  well-formed cursor is just a position inside the same search.
- **Bounds.** Page size 24 by default, 50 at most; matches counted up to 10000; 20 brands; 5 price bands; 50 offers
  per product page; 100 related products; bundle contents as in section 5.
- **Proof.** `TestSearchAgreesWithTheOracle` evaluates random searches in Go over a dump of the tables and requires the
  same hits in the same order across all pages, and the same facets. `TestSearchesOfCollidingShapesDoNotShareStatements`
  runs shapes that differ only in composed queries and optional blocks against one statement cache.

`httpapi` is the outside: `GET /v1/search` and `GET /v1/products/{id}` (parameters in the package documentation).
The marketplace comes from the host name, never from a parameter; every parameter is parsed into the types above or
the request is refused with 400 (unknown and doubled ones too); responses are explicit structs with public ids only;
each request has a deadline (one that runs out is 503 and logged) and the server bounds headers, reads and writes.

### 7.5 What the reads cost

Measured on a shared workstation (WSL2, PostgreSQL 18 in a Lima VM, load average about 20 on 16 cores, a network turn
of 4 to 5 ms) on one `seed.Small()` marketplace (145 products, 347 variants, 180 listings). Turns and allocations are
exact; times are indicative and moved by tens of percent between runs.

| Page | Statements | Turns | Planning ms | Execution ms | One pipeline ms | Sequential ms | allocs/op | KB/op |
|---|---|---|---|---|---|---|---|---|
| search, front page | 9 | 1 | 12 | 17 | 29 | 55 | 3202 | 296 |
| search in a category, by price | 11 | 1 | 12 | 8 | 23 | 44 | 2975 | 309 |
| search, category, two attributes, price | 13 | 1 | 33 | 14 | 54 | 59 | 2125 | 357 |
| product page | 11 | 1 | 5 | 1 | 11 | 58 | 689 | 118 |

Planning and execution are the sums over the page's statements of `EXPLAIN (ANALYZE, SUMMARY)` (median of 9; parsing
and rewriting are not included). The two elapsed times are medians of 61 runs: one pipeline on the wire path, and the
same code on plain `database/sql` with pgx's statement cache. Allocations are `BenchmarkReadPages`. The front page's
execution is mostly the facets over the whole catalog: they grow with the marketplace, and a large one would need the
projections of stage 6. The pipeline column was measured before `pgxwire` prepared hot statements, which cuts the
filtered search and the category page to 6.6 ms and the product page to 2.4 ms on the same data (DOGFOOD 6).

What a read costs must not depend on what the planner has been told. A marketplace that went on sale after the last
`ANALYZE` (or in a database never analyzed) is, to the planner, one row per table, and with one row it re-runs a whole
scope subquery for every row it joins: a search page took 82 s in CI instead of milliseconds. Three things keep that
from happening. Every tenant table's migration sets `STATISTICS 0` on `tenant_id`, so every tenant is guessed at the
same share of the table whether or not it was analyzed. The statements that combine a scope (the matches of a search)
with the rows of another table read the scope once (`DISTINCT`) and probe the other table by key, with `CROSS JOIN
LATERAL (...) OFFSET 0`, which no plan can fold back into a join; the facets keep their per-scope aggregates in
`MATERIALIZED` CTEs. The links between products (`catalog.product_relations`) are probed from either end, and a probe
answered by the other direction's index reads every link of the marketplace. Two things together keep each in its own,
neither enough alone: the index of the incoming links leads with `to_product_id` (4), and the two products of a link
have `STATISTICS 0`. With the index led by `tenant_id`, a sample of one link makes the two indexes cost the same; with
statistics, a sample of other marketplaces' links can say that a product narrows nothing, which PostgreSQL 18 answers
by skipping over an index's first column (the bundle guards are tested against such samples). And
`testpg.EachKnowledge` holds every query (`SELECT` or `WITH`, run under `EXPLAIN ANALYZE` and rolled back) of the
search and of the guards of catalog writes (`search/plans_test.go`), and of pricing, inventory and the checkout
(`app/commerce_plans_test.go`) to a bound on the work of its plan per row of the marketplace (`testpg.Explainer`: the
sum over plan nodes of loops times rows read, a statement that runs past five seconds counting as infinite) under four
states of planner knowledge: nothing analyzed, analyzed while empty, analyzed with other marketplaces only, analyzed
after the fill. At about a thousand products every search statement runs in 1 to 4 ms (median) in all four. The quote
of 180 listings is the dearest of the new reads (about 130 units of work per row of a marketplace that has no more rows
than listings): an index probe per listing for its price and one for its promotion, as many as there are listings
quoted and no more (`pricing.MaxQuoteListings` bounds them; `TestQuoteWorkIsPerQuotedListing` holds the work per quoted
listing). A plain `INSERT` or `UPDATE` is not measured this way; its shape is a few probes by key under the locks of
the rows it changes.

### 7.6 Pricing and inventory as steps of other pipelines

The checkout (7.7) queues these steps; their contracts are made for it. Every operation returns a future or a
`sqlgen.Query`, takes the pipeline of its caller and ids as `sqlgen.Arg`, and never a caller's SQL fragment. Each is a
few statements of the caller's pipeline, the rule in the `WHERE` of one of them and its row count asserted with a
label: a reservation (`Reserve`) is the READ COMMITTED check, the holder's lock, the items' lock, the guard of the
holder's room and the conditional insert; a redemption (`Redeem`) the check, its lock, the conditional insert that
counts it and the read of the redemption (a retry finds the first); a price change (`app.ChangePrice`) the update of
the asking price, then the check and the two statements of the history. The failure of any step rolls the whole
pipeline back, and `AsRefusal` turns the label (or the constraint name of a database check) into a typed `Refusal`.
Input is parsed at the boundary into types that cannot hold an invalid value (`Lines`: merged, at most 200,
canonically ordered; `Holder`; `Discount`; `Window`; `CouponCode`; `CheckoutReference`; `Instant`, which is `Now()`,
the clock of the statement, or `At(t)`).

Two things about concurrency are worth keeping, both pinned by tests against real concurrent connections
(`inventory/race_test.go`, `TestConcurrentRedemptionsRespectEveryLimit`):

- **Locks are taken in one global order, by statements that only lock**: the buyer's open cart first (`LockCart`, `FOR
  NO KEY UPDATE`; a change of the cart takes it with its upsert, then writes the lines), then a redemption's advisory
  lock and the coupon's rows, then the holder's advisory lock (tenant and holder name it), then the stock items by id
  (`SELECT id ... ORDER BY id FOR UPDATE`), so buyers who reserve the same items in any order take turns instead of
  deadlocking (`TestReservationsOfSeveralItemsNeverDeadlock`, `TestReceiptsAndReservationsNeverDeadlock`); nothing
  uses `SKIP LOCKED`, which would make a buyer lose a unit that was about to be released. Writes of bundle edges take
  one tenant-wide lock (the bundle graph's) before they write, for the same reason: a check of the graph passes
  against what is committed. The catalog's order, across the statements of a transaction: the category tree's lock
  (shared by the writers of products and values, exclusive for a move), the products in id order (`FOR NO KEY UPDATE`:
  every writer of a product or of its variants, images, values or bundle memberships, `ActivateProducts` too, holds
  the products before it writes, in a statement or CTE that only locks), the bundle graph's lock, then the counters of
  `catalog.product_sizes`, whose rows only writers that hold the product touch. The products come before the bundle
  graph because a transaction writes products and their children before it can relate them (the seed does): with the
  graph's lock first, such a transaction, holding its products, deadlocked with a bundle write that held the graph and
  waited for them (`TestWritersOfProductsNeverDeadlock` counts the server's deadlocks, which the retrying `Write`
  would hide). For the same reason a bundle write relates only the parts its `LockProducts` held, not one created
  while it waited for the graph. A move holds the tree exclusively and locks no product, so a shared tree lock taken
  after products (values written after variants) cannot close a cycle. What is left to the caller: a transaction
  writes bundle edges once, after its other writes of products, or before writes of only the products it already holds
  (a write of other products, or a second bundle write, would lock products after the graph's lock). The order has two
  gaps, where a deadlock (`40P01`) is possible and `Write` runs the transaction again: `ImportProducts` locks the
  products that existed when its lock statement began, so one that another import commits while it waits is locked
  late, by the upsert (it takes three imports of overlapping new products); and a relation that is no bundle edge is
  written without holding its products, so two transactions that write the same relation and the same product's
  children in opposite orders can meet. A statement that first reads a row and only later locks it for update
  deadlocks with another doing the same (a lock upgrade), which is why the locks come first and in id order, and why
  what a statement locked is what the next one changes: a lock statement returns what it locked when the next could
  pick otherwise (`LockPicked` forwards the ids of the holds it locked to `Settle`, `LockProducts` the parts of a
  bundle write to `ImportRelations`).
- **Lock, then guard.** Every statement of a pipeline takes a fresh snapshot, and under READ COMMITTED (which
  `platform.writeTx` pins whatever the role's default, `TestWritesAreReadCommittedWhateverTheRoleDefaultsTo`) the
  statement that follows a lock sees what the lock waited for. The guarded statement therefore reads the committed
  rows, and its `WHERE` is the rule; the pin matters because a snapshot taken before the lock could not see what
  it waited for. A guard that cannot lock a row (the holder's room: a count) takes
  an advisory lock of its own first; its key is `hashtextextended('<module>.<what>:' || <key>, tenant)` (the
  holder's `'inventory.holder:' || holder`, a redemption's `'pricing.redemption:' || code || ':' || reference`; the
  tenant-wide locks of the category tree and the bundle graph name no key), so it never collides with another
  tenant's or another rule's (a collision of the hash would only make two writers take turns).

### 7.7 The checkout: five modules, one statement list, one round trip

`app.Checkout` is the script; each line queues a module's typed steps on the shared pipeline and nothing comes back
to Go before the pipeline runs:

```go
c.placing = p.Try(func(p *sqlgen.Pipeline) {
    placing := orders.In(p, tenant).Checkout(buyer, r) // guards; locks the cart
    if code := r.Coupon(); code != nil {
        pricing.In(p, tenant).Redeem(*code, sqlgen.Val(buyer), placing.Reference())
    }
    _, err = inventory.In(p, tenant).Reserve(placing.Holder(), orders.PaymentWindow,
        placing.Demand())
    placing.Place() // the order, its suborders, lines and first event; closes the cart
    placed, pay := orders.PlacedOrder(tenant, buyer, r.Key()), payments.In(p, tenant)
    pay.Open(placed, r.Due().Currency(), string(placing.Holder()), orders.PaymentWindow)
    pay.HandOver(placed) // dbos.enqueue_workflow: the order's workflow, in this transaction
})
c.order = orders.In(p, tenant).PlacedFor(buyer, r) // aborts KeyReused if another request's
p.If(c.order.NotFound(), func(p *sqlgen.Pipeline) { // refused: what the cart costs now
    c.total = orders.In(p, tenant).CartTotal(buyer, r.Coupon())
})
```

The cart's lines never come back to Go: they are queries. `orders.Demand` (the cart's quantity per variant and
seller, of the listings on sale) is the `lines` of `inventory.Reserve`. `Place` composes the cart priced now
(`pricing.PricedOffers`, with the titles of `catalog.SellableVariants`) with the terms of the promotion the coupon
redeemed for this checkout's reference (`pricing.Redeemed`), what the reservation holds (`inventory.Holding`) and the
marketplace's currency (`tenants.Currency`); it writes the order, the suborders, the lines and the order's first event
and closes the cart in one statement, so that all of them come from one reading of the cart and the prices. It writes
nothing unless every line is orderable and held for the checkout (a listing unpublished when the reservation read
the cart and republished before the placement is not held: `TestAPlacementSellsOnlyWhatIsHeld`), the coupon takes
something off, and the total is the request's amount. Its row's `conds` say which failed, and an `If` on them aborts
the block with the refusal (`Unorderable`, `CouponIdle`, `PriceChanged`), in the same round trip.

**Round trips** (the budgets of section 9): putting in the cart, the cart page (with its total), the checkout, a retry
and the order page (with its history) are one each. Every refusal and taking out of the cart are counted case by case
(`TestEveryRefusalIsTypedAndLeavesNothing`): a refusal inside the checkout's block is one round trip, whatever refused
(a guard, the stock, the placement: the block is rolled back to its savepoint and the transaction commits); a refusal
that fails the whole transaction is one too, because the batch's `COMMIT` ends the failed transaction (the server
answers `ROLLBACK`). Those are the constraints (a coupon used up, a party's share, a full cart) and the assertions of a
change of the cart, which has no block (a listing not on sale). `PriceChanged` costs no more: the read of what the cart
costs now runs in the same pipeline, only when no order was found. The checkout's statements: orders' four guards (the
READ COMMITTED check, the key unused, the cart at its revision and locked, not empty), pricing's four (with a coupon),
inventory's seven (its check, the holder's lock, the items' lock, the lazy expiry's lock and settlement, the holder's
room, the reservation), the placement and its three conditional aborts, the payment's intent, the read of the order
with its conditional abort (`KeyReused`) and of its payment and,
on a refusal, of the cart's total, and the block's savepoint. Three READ COMMITTED checks run where one would do,
because each module guards its own steps (DOGFOOD R5). The sequential path runs the same steps a statement at a time and
answers the same (`TestTheSequentialPathChecksOutAsTheWirePathDoes`).

**Where `p.Try` is used, and why only there.** The block makes a failure an answer: when a guard fails (the key
placed an order, the cart changed, the stock or the coupon refused, the placement refused), the block is rolled back
and the pipeline goes on to the read of the order placed under the key. A retry fails the key's guard and finds its
order; a twin (two submissions of one form) waits on the cart's lock, finds the cart checked out and finds the
first's order; a refusal finds none, and the block's error says which (`orders.AsRefusal`, `pricing.AsRefusal`,
`inventory.AsRefusal`). Nothing inside it is a block of its own: an order placed without the coupon the buyer
entered, or without some of its lines because their stock ran out, is not the order the buyer saw, so a coupon or the
stock refused is the checkout refused, all or nothing. The limits of a coupon are constraints (a database error, not
an assertion): they fail the whole pipeline, which is rolled back the same way, and `pricing.AsRefusal` types them.

**Idempotency.** A request is the key (1 to 64 letters, digits and `._:-`), the revision of the cart the buyer saw,
the coupon and the amount the cart page showed (`orders.Money`: minor units and the currency's code); the order
records the key and a fingerprint of the rest. A retry of the same request answers the same order (`Replayed`);
another request under the key (another amount included) is `KeyReused`: the read of the order compares the
fingerprints (a `conds` of `PlacedUnder`) and an `If` on it aborts the transaction, in the same round trip, so no Go
reads the stored fingerprint. A key is the buyer's in one marketplace: from another the order is not found
(`TestAKeyIsNotFoundFromAnotherMarketplace`). Of any number of twins exactly one places the order and every one
answers it; of rivals under one key (requests that differ) the first places and each other is `KeyReused`
(`TestRacingCheckoutsSettleByTheRules`, which also races the last unit, a coupon's
last redemption, a change of the cart against its checkout and a seller pausing a line under it, and counts the
server's deadlocks: none). The key's guard runs before the cart's: without it, a request under a used key for the
cart the buyer opened next would reach the order's unique key, an error, not an answer. The checkout's name in other
modules (`checkout:<buyer>:<key>`) is the redemption's reference and the holder of the stock.

**Plans.** A composed contract joined to the cart line by line runs once per line when the planner knows little (it
did, for every line, read the whole marketplace's offers). Each contract is therefore read once, for the keys of the
step before it (`WHERE listing_id = ANY (ARRAY(SELECT listing_id FROM lines))`, an array computed first), into a
materialized CTE; whatever the planner knows, the work is the cart's (`TestCommerceWorkGrowsWithTheDataWhateverThe
PlannerKnows` rehearses the checkout, rolled back, so that its statements are measured on the cart they read).

**The payment** is opened in the checkout's block (`Open` composes `orders.PlacedOrder`, so that the amount is the
order's own total, which the placement proved to be the amount the buyer was shown): there is no order without its
payment, and a retry finds both. Nothing here calls a provider. The stock is held and the coupon redeemed for
`orders.PaymentWindow` (30 minutes), and what happens to them is the payment's business (7.8).

### 7.8 Payments: two ways forward, one place for what a state does

```
requires_authorization -> authorization_pending -> authorized -> capturing -> captured
            |                      |                  |              |
            +----------------------+                  |              +-> failed
            |  declined, expired                      +-> voided
```

(`requires_authorization` also moves to `authorized` directly.) A payment moves on in two ways, which may race each
other and themselves and are safe to repeat:

- `app.Payments.Attempt`, a worker's attempt: the provider is called **outside any transaction** with what the work
  item says (`payments.WorkItem`: the payment's state, call, amount and what is left of its window, which each
  attempt leaves for the next, sealed; `app.Payments.Begin` reads the payment for the first), and one round trip
  records the answer. That round trip locks the payment and binds the answer
  as parameters (`payments.Ops.Observe`); its conditions say, in SQL, what the answer means where the payment stands
  now, and every move is queued, each in a block that undoes itself unless its condition is the one that holds
  (`settle`). An answer to an item the payment has moved past is no news. An authorization is asked for or, once
  asked, looked up; past the window (by the database's clock) it is given up. An authorized payment begins its capture
  by confirming the order's reservations (`inventory.Confirm`, counted in the same round trip); if their hold has run
  out it is voided instead. A capturing one is captured, so money is taken only for units that are the order's to
  keep.
- `app.Payments.Notify`, a provider's notification: HMAC-SHA256 over the raw bytes, then one round trip that keeps
  the event once, applies it if the payment can still take it, says what came of it, does what follows and wakes the
  payment's workflow. The whole delivery is a `p.Try` block (a repeat is refused by the inbox's key and rolled back),
  and the change is a block inside it (a stale or ill-fitting one is undone while the notification is kept). A change
  that a module refuses for what it means for the order (`settling.refused`, decided in SQL) aborts the delivery's
  block too: nothing of the notification is kept, the provider is answered with the error, and its redelivery tries
  the change again instead of finding the event received. The wake-up is `payments.Ops.Wake`: DBOS's
  `dbos.send_message` in the same transaction, for a notification classified `applied`, keyed by the event, to the
  workflow's row locked first (`FOR KEY SHARE`), so that a workflow that does not exist, or is deleted meanwhile, is
  not sent a message (DBOS would raise a foreign key violation) and the notification is handled all the same.

What a state means is in one function, `queueChange`, queued in the transaction of the change: `captured` makes the
order paid, posts the money to the ledger (below) and opens the shipments (7.12); `declined`, `expired`, `voided` and
`failed` cancel it and give back the coupon and the reservations, held or confirmed. **Payment moves no stock**: units
leave the shelf when they ship, so an order accepted as a backorder is paid like any other and its units stay promised
to it. Because a state is entered at most once, each effect happens at most once, whoever gets there first. The
effects find the order by the payment as a query (`payments.CheckoutOf`), so a notification needs no read before it
writes. The coupon is locked before the stock, as in the checkout.

**The journal of a capture.** `ledger.Ops.PostCapture` is one more statement of the change: a journal named
`capture:<payment>`, and per suborder a posting of what the seller is owed (the total less the commission,
`seller_pending`) and one of the commission, each from the money held at the provider (`clearing`); a part that is
nothing is not posted, and a capture of nothing (a fully discounted order) has no journal. The statement reads the
capture itself (`payments.CaptureOf`: no row unless the payment is captured) and the suborders' totals
(`orders.Suborders`), so it posts nothing that did not happen and needs no read before it. The commission is the
marketplace's `commission_bps` (`ledger.terms`, written with the marketplace, `app.ProvisionMarketplace`) of each
suborder's total after discounts, rounded down to whole minor units; a coupon is thus borne by the sellers. A
marketplace without terms cannot capture: the record fails whole and is tried again, and reconciliation reports the
payment, which is still `capturing`. (A notification of that capture is kept as `rejected`, and is disputed, 7.10,
until the capture is recorded.) No balance is stored: `ledger.Ops.Balance` sums the postings.

**Unanswered calls.** An error from the provider concludes nothing: the payment stays where it is and the next step
repeats the call under the same idempotency key, or asks (`Retrieve`). A payment is given up only after the provider
confirms a `Void`, which is final there, so money cannot arrive afterwards for a canceled order. An answer that does
not fit (another amount, currency or provider payment, a state that makes no sense) changes nothing and is
`app.ErrUnconfirmed`, for a person to look at; a notification that does not fit is kept as `rejected`. One exception:
an authorization reported `voided` gives the payment up whatever provider payment the answer names. Past the window
an answer about the authorization that does not fit is given up like no answer: the authorization is voided, the order
canceled, and nothing of the answer recorded.

**What only a person can resolve**, because money may have moved: a `capturing` payment whose capture is answered with
something that does not fit, or never confirmed either way. It holds its order `pending`, the order's coupon redemption
counted, and its units confirmed to it, which nothing expires. A payment whose void is answered `captured` stays where
it was and holds the same, except units not yet confirmed, which their hold's expiry gives back. Both are surfaced
(7.10) and **nothing in the example resolves either**: there is no operation or operator tool for it. The workflow of
7.9, and those reconciliation hands the payment back to, only repeat the call (a `capturing` payment moves on only
if a later answer to `Capture`, or the provider's `captured` notification, fits).
`payments.Provider` states what an adapter must do (idempotency keys kept while a payment is open, the final void);
`payments/fakepay` is the only implementation, a scripted provider in memory with a mailbox of notifications. An order
that costs nothing passes the same states with no provider called.

The invariants (the amount the buyer saw, one capture, nothing concluded from silence, the state is the replay of the
events, stock and coupon given back exactly once, no money for a hold that had run out) are checked after every
action of seeded random interleavings of workers, provider faults, repeated and reordered notifications, elapsed
windows and holds and their sweeps, backorders among the orders, including a step that overtakes
another between its provider call and its record (`TestPaymentsHoldUnderAnyInterleaving`). Races are forced, not left
to the scheduler: a transaction of the test holds the row they all write until every participant waits for it, workers
and deliveries on a payment, and the sweep and a checkout against securing and canceling on an item's stock.

### 7.9 The durable workflow that takes the money

Every order gets one workflow (`internal/payflow`; every refund one too, 7.12), enqueued by the checkout's
transaction: `payments.Ops.HandOver` is one more statement of its block, `SELECT dbos.enqueue_workflow(...)` from the
intent just opened, so the checkout is still one round trip, and an order that is not placed, or a replay of one that
is, enqueues nothing. The workflow's id is the payment's (`payments.WorkflowID`).

The workflow is a loop of steps (`dbos.RunAsStep`) and waits. A step attempts the work item the last step recorded
(`app.Payments.Begin`'s until there is one), and attempts again with the item each attempt returns while the payment
moves to a call that is due at once (`authorized`: secure, `capturing`: capture): so a step ends with the payment
final or waiting, for the provider (`authorization_pending`: retrieve), for time, or after an attempt that failed. A
checkout is captured in one step, the read and three attempts (DBOS: 18 round trips), and a pending authorization goes
to its wait without a step that asks at once what was just answered. The workflow returns when the payment is final;
otherwise it waits (`dbos.Recv`, a durable wait) 1s, doubling to 15m, from 1s again after a step that moved the
payment, cut short when the payment window ends or when a notification arrives: `app.Payments.Notify` sends the
workflow a durable message (`payments.Topic`) in the transaction that applies the notification, so the message is
sent exactly when the payment moved, and costs DBOS's pool nothing. What a state means stays in `queueChange`: the
workflow writes nothing of its own to the application's tables. It is not DBOS's transactional step
(`RunAsTransaction`, which cannot run sqlgen's statements: DOGFOOD D1) that makes this safe, but that `Attempt` may be
repeated.

**Guaranteed**, given a provider that keeps its contract (idempotency keys, a final void):

- an order placed has its workflow, committed with it;
- a worker stopped anywhere (before or after a provider call, between a commit and DBOS's record of the step, while
  waiting) leaves the workflow pending; the next worker of the same executor id makes the step again from its start
  and ends the payment in the state an uninterrupted one would have, with at most one capture and each call asked
  under one key (`TestAPaymentSurvivesAWorkerStoppedAnywhere`, which stops workers at each of those points of eight
  ways a payment goes, and `TestTwoWorkersOfOneExecutorTakeTheMoneyOnce`). DBOS records a step's last item only:
  the first step made again reads the payment again; any other repeats, from the item the step before recorded, its
  earlier calls (under their keys, but for retrieve, which asks nothing), which the provider answers as before and
  whose moves the database finds made (no news), and goes on from where the payment stands;
- so an unpaid order gives back its coupon and stock once its window has ended and the provider answers.

**Not guaranteed**: exactly-once calls to the provider (an interrupted or unanswered one is made again, under the same
key, and so are the calls of an interrupted step before it, at most two); and that every workflow finishes its
payment. A workflow gives up after 500 steps (about five days of waiting) and ends in `ERROR`, the payment where it
was; DBOS also stops one it has recovered 100 times, and ends one in `ERROR` if its own bookkeeping fails for good.
Reconciliation (7.10) takes those payments on; the cases of 7.8 that need a person still do.

**Operating it** (`payflow.Config`): the executor id must be stable across restarts, because only a worker of the same
name recovers what one left pending (a retired name's workflows wait until a worker takes it again, their payments
being reconciled meanwhile; a StatefulSet's ordinal is such a name). The application version is fixed, so that a
deployment recovers its predecessor's workflows: a change of the workflow's steps that cannot replay them needs a new
workflow name (or `dbos.Patch`), and `Start` refuses `DBOS__APPVERSION`. So the payment's is `marketplace.payment.v2`
since its steps make every move due at once: a worker runs no workflow of the first name, one left in flight stays
`PENDING`, and reconciliation (7.10) hands its payment back to a workflow of the current name
(`TestAWorkflowOfAnEarlierNameIsLeftToReconciliation`).
`Concurrency` (1000) bounds the steps under way, not the workflows: DBOS's own limit counts waiting ones too, so that
abandoned checkouts would hold it for their whole window and later orders would expire without being authorized. So a
worker takes every workflow that is enqueued when it looks, and its memory grows with the open payments. Limiting how
many a client can open belongs to checkout admission, which this example does not have. The pool given to `Start`
needs two connections at least (one listens). DBOS's rows are never deleted: retention is not set up. Only
`Worker.Close` stops a worker: DBOS takes the cancellation of the context it was made with for a cancellation of every
workflow under way, for good, so it is given none of the caller's.

**Tenancy**: DBOS's tables have no row-level security, and the application's role may write them. A workflow is told
the tenant and the payment's id, taken from the row the checkout's transaction could see; its first step reads the
payment in that tenant's scope, so an input that named another's payment finds none and asks nothing
(`TestAWorkflowToldTheWrongThingChangesNothing`). Each step records the work item of the next: the payment's state,
amount and window, nothing about the buyer or the order (the amount is the price of asking the provider without
reading the payment first). The item is sealed with HMAC-SHA256 under a key of the application's configuration
(`payments.ItemKey`, versioned in the item), which nothing the database's roles can read derives; every attempt
verifies its item before it asks the provider anything, so an item written anywhere else, or changed, ends the
workflow with nothing asked (`payments.ErrForged`, `TestAForgedWorkItemAsksNothing`); so does an item sealed for
another payment than the workflow's. A sealed item can still be replayed: what it asks is asked again under the
payment's idempotency key, so the provider must keep its keys longer than an item can be replayed (the workflow's
life, at most `Attempts` waits, and those of the workflows reconciliation hands the payment back to). There is one
key at a time: rotating it strands the items of the old one (their workflows end in error) until reconciliation hands
them back to new workflows; accepted, as a rotation is rare and costs only a delay. The workflows of a refund and of
a payout carry a work item in the same way, sealed with the same
key (`payments.RefundItem`, `payments.PayoutItem`: which one, its money, and the payment or the seller it goes to;
each kind's seal covers its kind, so that none verifies as another's): their first step reads it
(`app.Payments.BeginRefund`, `BeginPayout`), every later one asks from it without a read, and a forged item, or one of
another refund or payout than the workflow's, ends the workflow with nothing asked
(`TestAForgedRefundOrPayoutItemAsksNothing`, `TestARefundOrPayoutWorkflowWithAForgedItemAsksNothing`). Their step is
the call and one round trip, so a refund that ends at its first answer costs a read and a write, as before; each
answer after a pending one costs one round trip. The application role can read and write every tenant's rows of
`dbos`, as it can choose any tenant's scope: a compromised application is not contained by either.

### 7.10 Reconciliation: what no workflow finishes

`app.Payments.Reconcile` is one pass over the whole database, and a worker given the control plane's database
(`payflow.Config.Control`) makes one as it starts and then every `ReconcileEvery` (5m). It does not ask DBOS what
became of a workflow: it reads the application's own tables, which say it whatever the reason, and hands what stopped
back to DBOS's queue.

- **Disputed notifications** (inbox rows `rejected`: money for a canceled order, another amount or provider payment,
  an unknown payment) are reported on every pass until a person, having dealt with one, gives it another outcome (as
  the operator, `UPDATE payments.inbox SET outcome = 'stale', reason = '...'` of the row of the logged `tenant`,
  `provider` and `event`). A capture told before its payment was ready is dropped from the list once the payment is
  `captured` as it says.
- **Declined refunds** are reported at Error on every pass until a person, having paid the buyer some other way or
  decided not to, says so (as the operator, `UPDATE payments.refunds SET resolution = '...'`). The money of its suborder
  is not released to the seller, resolved or not (7.13, 15).
- **Stopped work**: a payment not final `Grace` (15m) after its window, and a refund or payout still `requested`, that
  no attempt has recorded an answer about for `Idle` (`attempted_at`, which every attempt's record sets; the worker's
  `Idle` is `RetryMax + AttemptTimeout + Grace`, longer than a live workflow waits) is **handed back**: in one
  statement, its row is marked attempted and a new workflow of the current name is enqueued
  (`dbos.enqueue_workflow`), told what the first one was. Whatever stopped the first (it gave up, DBOS marked it
  failed, its executor is gone, or there was none), the new one runs the same steps from the record. Its id is the
  first one's plus the attempt the item was idle since (`pay:<tenant>:<payment>:r<µs>`), and a concurrent pass skips
  the locked row (`SKIP LOCKED`) or finds it attempted since. Each is reported at Warn, a `capturing` payment, whose
  money may have been taken, at Error.
- **Backoff**: each hand-back waits twice as long as the one before. `handbacks` counts the hand-backs since the item
  last moved (the hand-back adds one, up to 8; a payment's move resets it, and a refund or payout leaves the lists
  when it moves), and an item is handed back again only after `Idle × 2^handbacks` with no answer recorded
  (`TestAHandBackWaitsLongerEachTime`). An answer that moves nothing puts the next hand-back off and does not reset
  the count (`TestAMoveResetsTheHandBacks`, `TestAnAnswerKeepsTheHandBacks`), so a provider that comes and goes does
  not multiply them. The eighth hand-back is the last: an item due after it (`2^8 × Idle`, some five days, with no
  answer) is **given up**, marked with no workflow and reported at Error (`app.ErrGivenUp`), and again every
  `2^8 × Idle` until it moves or a person resets `handbacks` (as the application, in the marketplace's scope). So
  however long the provider is away and however long a workflow lives, an item has eight hand-backs at most in a
  state (a payment has four states that are not final, and moves through them one way), each of which repeats the
  call under the same key, so no money moves twice; and however its workflows died, it is not lost from sight. From
  its second hand-back since it last moved an item is reported at Error (`Finding.HandBacks`), every time.

What needs a person (`Finding.NeedsPerson`: money held or moved that the record does not settle, such as
`app.ErrUnconfirmed`, a payment still `capturing`, money sent back or out and not recorded, `app.ErrUnrecorded`, a
failed payout, an overdue shipment not canceled, a payout run that stopped at its limit, or an item handed back again)
is logged at Error, by the
pass or by the workflow that met it; else at Warn. The same timer then sweeps the shipments and returns past their
time (7.12, 7.13).

A pass reads the disputes, the declined refunds and the marketplaces with stopped work of each kind in one round trip
of the control plane (`payments.Across`, which fails on a role that row-level security binds rather than find
nothing), a keyset page of each list over partial indexes that hold only what is left over, and pages on while a list
is full. It hands back in each marketplace's own scope, one round trip per marketplace and kind with stopped work (at
most `Page` items each, the rest by the next pass), as the application: the operator has no rights on DBOS's tables,
and gets none. No provider is called and no connection is held for long, so a pass stays short when a
provider is away.

It is a timer of the worker and not a DBOS scheduled workflow: a schedule would need write access to
`dbos.workflow_schedules` and leave a row per tick. Every worker with a control database makes its own passes, which
is safe: what one hands back the others find attempted.

Consequences to know: a payment whose workflow died is looked at only after its window, when the stock's hold has
ended too, so an authorization that was not yet secured is voided and the sale lost rather than risked. A workflow
handed something back runs only on a worker whose queue runs, and a notification wakes only the first workflow of a
payment: one handed back moves on at its next attempt (`RetryMax` at most). An attempt the provider does not answer
records nothing, so an outage longer than `Idle` hands every open item back, and one longer than three times that
hands it back again and tells a person, at ever longer intervals; the items need nothing of them once the provider
answers again, unless the outage outlasted their workflows and they were given up. A pass hands back at most
`Page` items per marketplace and kind, so after a mass loss of workers a large backlog takes many passes. The
workflow rows of a retired executor id stay `PENDING`; should the id return, they find their payment final and
end. Provider settlement against the marketplace's records (money moved that no notification and no answer ever told
of) is not looked for (stages 5 and 6).

### 7.11 The payment endpoints

- `POST /v1/payment-notifications` is the provider's webhook. The marketplace is the host's, as everywhere; the body
  (at most 16 KiB) is read as bytes and nothing is made of them until their HMAC under **that marketplace's** secret
  matches the `Payment-Signature` header, so a refusal costs no round trip and a sender reaches only the marketplace
  whose secret it holds (which must therefore differ between marketplaces). 200 with the outcome for everything
  handled, repeats included; 401, 400, 413 for what will not be handled; 500 or 503 to be delivered again (of which a
  change refused by what it means for the order, kept nowhere so that the redelivery tries it again). It also wakes
  the payment's workflow, which may or may not exist.
- `GET /v1/payments/{id}` is the buyer's: status, amount, currency, in one round trip. Another buyer's, another
  marketplace's and an unknown one are the same 404. Who the buyer is comes from `Config.Buyer`, the deployment's
  authentication: the example has none, and without one the endpoint is not served.

Neither has rate limiting.

### 7.12 Fulfillment, cancellation and refunds

The capture opens one shipment per suborder (`fulfillment.Ops.Open`), to ship within `fulfillment.ShipWithin` (7 days).

```
awaiting -> shipped -> delivered
    `-----> canceled
```

Each step is one transaction, one round trip, whose first statement moves the shipment's row from a state that may be
followed by the new one: of racing steps (the seller ships, the seller cancels, the deadline passes) exactly one is
made, and the others are refused whole (`fulfillment.NotAllowed`).

- `app.Fulfillment.Ship` takes the units off the shelf and out of the promise (`inventory.Commit` of what the order
  holds of that seller's items, all or nothing: a backorder not yet received refuses the shipment) and tells the
  order's history. `Deliver` records the arrival; there is no carrier's adapter, so the seller says it.
- `Cancel` releases that seller's reservations, opens the refund of the suborder's total (`payments.Ops.OpenRefunds`:
  the refunds, their amounts reserved on the intents, the events and the enqueues of their workflows, in one
  statement) and tells the history. A suborder that cost nothing has no refund. What a cancellation means is queued
  over a set of suborders, the ids its first statement forwards (`queueCanceled`): `Cancel`'s set is one.
- `Sweep` cancels what is past its time, as `Cancel` does, and expires the returns past theirs, in every marketplace:
  one round trip of the control plane lists a page of the marketplaces with anything overdue, and each is swept in its
  own scope (row-level security stays the backstop) by one pipeline per page of shipments and returns, set-based: the
  first statement locks and cancels the page (`SKIP LOCKED`: a row another transaction holds is left to the next
  sweep) and forwards the ids to the refunds, releases and history of `queueCanceled`. Sweeping 10 shipments and 10
  returns of a marketplace costs 2 round trips (it cost 22). A page that fails for a row (the database refuses one
  that breaks an invariant, or it meets another transaction: a payment, stock item or order it touches stays locked
  past `RunLockWait` at each of `Write`'s attempts, or a deadlock its retries meet again) is read and run in halves,
  down to that row, which is left out for the rest of the sweep: a round trip for the read and about
  2 log2(2 page) more for each such row, on that path only (with a held row, each failing one waits its attempts
  out). A refused row is reported at Error and found again by every sweep until a person mends it; a held one at
  Warn (`ErrHeld`), and the next sweep takes it. More than 64 such rows fail the marketplace's sweep. Until a sweep
  comes, the seller may still ship late.

A refund is `requested` until the provider's word ends it, once, as `refunded` or `declined`.
`app.Payments.AttemptRefund` asks from the refund's work item (`payments.RefundItem`: the refund, its payment and its
money, read once by the workflow's first step, `BeginRefund`, and sealed as a payment's item is, 7.9), without reading
the refund: `Provider.Refund` under the key `refund:<id>`, outside any transaction. One transaction and one round trip
records the answer: `payments.Ops.ObserveRefund` locks the refund with the answer beside it, and its conditions decide
what the answer means (returned, declined, not decided, or no news for a refund another attempt ended; none: the
answer is not about this money, `app.ErrUnconfirmed`). Every end is queued and only the one whose condition holds
stays: the refund's end, and for returned money the journal that reverses the refund's share of the capture's
postings of the suborder (`ledger.Ops.PostRefund`: with commission C of a suborder of S, of which R was refunded
before, a refund of a gives up `floor(C(R+a)/S) - floor(CR/S)`, so refunds of all of S give up exactly C) and the
order's history (`orders.Ops.Record` of `payments.RefundedOf`). Its workflow (`payments.RefundWorkflowName`, the loop
of 7.9 around that step, which carries the item) repeats it until it ends, or reconciliation (7.10) hands it back to
a new one.
Money is returned once because the key is the refund's and a refund is one per cause; the adapter's part is to keep
that key, and answer a repeat under it as it answered first, for longer than the refund's item can be replayed (its
workflow's life, at most `Attempts` waits, and theirs it is handed back to: a workflow that wakes after something
else ended the refund asks again).
An answer about an ended refund that says otherwise than how it ended (money returned of one recorded declined) is
`app.ErrUnconfirmed`, logged at Error, never no news. A declined refund returns its reservation, posts nothing and waits
for a person (7.10): the example has no other way to pay the buyer.

### 7.13 Returns, release and payouts

The buyer returns units of a shipped suborder until its window ends: `fulfillment.ReturnWindow` (14 days) after the
delivery, or, with none reported, `AssumedDelivered` (30 days) and the window after the shipment. A late report never
moves the end later. The policy's times are constants of `fulfillment` (`policy.go`).

```
requested -> received          (the seller says the units arrived: restock, refund)
    `------> expired           (not received within ReceiveWithin, 14 days: the sweep)
```

- `app.Fulfillment.RequestReturn` (a line is a listing and a quantity) is refused for units not bought or already
  received back, while a return of the suborder is open (`ReturnOpen`), and after `orders.MaxReturns` (3) of them,
  expired ones included, which bounds the histories of the order and payment (`orders.MaxOrderEvents`,
  `payments.MaxEvents`). The request carries the buyer's key, kept on the return and unique per suborder: a repeat is
  answered with that return as it stands, also once it ended or the window did, and other lines under the key are
  `fulfillment.ErrKeyReused`.
- `ReceiveReturn` records the receipt, which listings go back on the shelf (`inventory.Ops.Restock`) and opens the
  refund of the units' money, one round trip. A line's money for its first n returned units is
  `floor(total * n / quantity)`, so any split of a line's units refunds exactly its total. The full price is refunded:
  no restocking fee and no return shipping.
- **Release.** What is still pending for the seller of a suborder moves to available (journal `release:<suborder>`)
  once its window has ended with no return of it open and no refund of it requested or declined. A declined refund
  holds it even once resolved, and nothing releases it until the operator's tools of stage 5's PR 4 (15).
  It is permanent (`shipments.released_at`): no return is accepted after it, also one asked just before the window
  ended that waited for the shipment's row. The release skips a shipment held by another transaction.
- **Payout run** (`app.Payments.PayOut`, `PayOutAll`; a worker with a control plane makes one as it starts and every
  `PayoutEvery`, 24h): a transaction, one round trip, releases at most a page and, once a page of releases is not
  full, takes the next page of sellers by id (`ledger.Ops.Payees`: a keyset over those ever owed something available,
  reading their postings only) and opens a payout of what is available to each that has none under way, with its
  workflow. So a run pays a seller once at most. Its number (the seller's payouts so far plus one) is read with the
  balance, so that a run that did not see another's payout opens one of the same number, which the unique key refuses.
- `PayOutAll` is the runs of every marketplace with work: one round trip of the control plane lists a page of them
  (`ledger.Control.Payable`: of the marketplaces with terms, those with money past its window and held by nothing
  (`fulfillment.Releasable`, the release's conditions), or a seller owed something with no payout under way), and each
  is paid out in its own scope (row-level security stays the backstop), from the instant of the list. A pass over
  five marketplaces with nothing to pay costs that one round trip (it cost 6), and one more per marketplace with work
  per page. A page that fails for a row (a suborder whose release, or a seller whose payout, the database refuses, or
  one that meets another transaction past `RunLockWait`) is read and run in halves as a sweep's is (7.12), down to that
  row, which is left out of the run and reported (`app.Finding.Seller`, and `Suborder` for a release): at Error, and
  by every run until a person mends it, or at Warn (`ErrHeld`), and the next run takes it. A page of sellers taken
  apart is done, and the run goes on after them, so that it opens a seller one payout at most; a page with releases is
  taken apart for those alone, and the next page pays their sellers. A marketplace whose run fails otherwise (more
  than 64 such rows, rows refused together and not alone, or the database unreachable or slower than a page's
  attempt) is reported at Error (`app.ErrNotPaidOut`), as a sweep's is (`app.ErrNotSwept`).
- A run makes at most `app.MaxRunPages` (10 000) pages of a marketplace, then fails with `app.ErrRunCapped`, which is
  logged at Error. What it released and opened is done and the next run goes on with the releases, but takes the
  sellers from the first again: those past its last page are never reached until the page is larger (the worker's is
  100, so a million sellers).
- A payout is `requested` until the provider's word ends it as `paid` (journal `payout:<payout>`) or `failed`
  (nothing is posted; a later run tries again, and its workflow logs it at Error). `AttemptPayout` asks from the
  payout's sealed work item (`payments.PayoutItem`) under the key `payout:<id>`, so the money is sent once (the
  provider keeps payout keys as it keeps refunds', 7.12), and records the answer as `AttemptRefund` does
  (`ledger.Ops.ObservePayout`). A payout is at most `orders.MaxDueMinor`; the rest follows.

## 8. The pipeline-first rule of thumb

| Situation | Use |
|---|---|
| several independent reads for one operation | `Read` (one pipeline, one snapshot) |
| a business operation that writes (and maybe reads) | `Write` (one `PipelineTx`), steps from the modules involved |
| decisions that depend on data | `If` on a future's condition inside the same pipeline, not a round trip to Go |
| a set of rows to create or change | one set-based statement (`INSERT ... SELECT`, `VALUES :rows`, conditional `UPDATE`), never a Go loop of one-row statements |
| a value one step produces for the next | `sqlgen.Arg` forwarding, never read-back-and-pass |
| rows one step produces for the next | compose the producing query into the consumer (7.3) |
| one query, nothing else | still `Read`: the tenant context needs the transaction, and the transaction costs no extra turn |
| rows to consume one by one, or too many to hold | `Module.Stream...` inside `ReadTx` |
| a statement that must lock rows in a stable order | a lock first, `SELECT ... ORDER BY id FOR NO KEY UPDATE` (a statement: `LockProducts`; a CTE: `ActivateProducts`): an `ASC` presort orders the rows a statement binds, not those its plan scans |
| an action that cannot be inside the database transaction (a provider call) | outside it, under an idempotency key, with the answer recorded in a transaction of its own (7.8) |

## 9. Observability

`platform.DB.Stats()` is the `sqlgen.CacheStats` of the owning `*Queries`: `WirePipelines`, `SequentialPipelines`,
`FallbackReasons`, `WireDescribes` and the cache counters. Services export them as metrics; tests assert them
(`SequentialPipelines == 0`). `testpg` opens pools with `sqlgen.WireRequired`, so a pipeline that would fall back
fails the test instead of passing slowly, and `testpg.Turns` (a counting dialer: a turn is a read that follows a
write that runs a statement) measures real network round trips as DOCS recommends. Constraint violations surface as
`*pgconn.PgError`; `platform.Constraint(err)` names the constraint, which facades turn into typed checks
(`catalog.AsBoundError`).

**Round-trip budgets.** One table (`budgets`, `internal/app/budgets_test.go`) says what each use case, HTTP request,
worker step, background pass and workflow costs on the application's pool, the control plane's and DBOS's, each opened
as a deployment opens it; it holds a write retried after a conflict, and one poll of an idle DBOS queue. A count above
its row fails, and so does a count below it: a change that saves a round trip lowers the row. Left out of the rows,
because no operation determines them: connecting; the first use of a statement, which never recurs (a pool that prepares
or describes a statement a second time on a connection fails its test, so a cache that stopped hitting is caught
whatever the rows say); the driver's ping of a connection idle for over a minute (pgx's own driver pings after a
second: one row waits past that second to pin that pgxwire does not); how often DBOS polls; and a worker's start and
close. Of DBOS's pool only the transactions that name a
workflow of the operation count.

## 10. Testing

A run migrates one template database as the owner (`bootstrap.Migrate`, named by a hash of what it applies and of the
code that applies it, shared by the packages and dropped by the last one); each test binary works on a copy of it
(`CREATE DATABASE ... TEMPLATE`) that it drops at exit, and roles are created only when missing. Tests run in parallel
inside a package, each on its own tenant, and share one seeded read-only dataset where the data is only read
(`Seeded`); a test that changes data seeds its own marketplace (`SeedOne`). Real PostgreSQL 18 only; the example is
deliberately PostgreSQL-specific (RLS, advisory locks, partial indexes, recursive CTEs, full text, `uuidv7()`).
`sqlgen-verify` runs over every module's configuration against the migrated database as the application role
(`TestVerifyEveryModuleConfig`; the findings that remain are justified in the test and in DOGFOOD).
DBOS's schema is part of every test database; the tests of `payflow` and of reconciliation each take a database of
their own (a worker takes whatever its database enqueues, and a pass looks at every marketplace) and stop workers by
closing them while an attempt is held at a point, never by killing a process or by waiting a time.
`make test-marketplace` runs everything; `make check` also vets the module and checks the generated code.

## 11. The seed

`internal/seed` produces a deterministic marketplace per `Spec`: tenants with a 33-category tree, 25 typed attributes
(enum, integer, decimal, boolean, text) with required ones, about 145 products per tenant with `seed.Small()`
(`seed.Demo()` is about three times that; typed values, up to four variants each, images, a relation graph with nested
bundles), two drafts that cannot go live, and sellers onboarded through the application use case with 180 published
listings per tenant (`Small`), each stocked (every tenth with a backorder limit) and priced from its import on,
two promotions that apply by themselves and two coupons (`WELCOME10`, unlimited; `FLASH20`, five redemptions). It is a
client of the modules, not a shortcut around them.

## 12. Where the classic patterns live

| Pattern | Where | Stage |
|---|---|---|
| Typed EAV | catalog attributes | 1 |
| Graph schema | category tree (recursive), product relations (typed edges, traversal, BOM) | 1 |
| Class-table inheritance with discriminator | tenants parties/people/organizations | 1 |
| Append-only log | audit entries | 1 |
| Multi-tenancy with RLS and composite keys | everywhere | 1 |
| Public ids (UUIDv7) over internal keys | everything a client names | 2 |
| Faceted search: full text, subtree, typed EAV filters, price | search over catalog, sellers, tenants | 2 |
| Inventory movement ledger + reservations | inventory | 3a |
| Idempotency keys and request fingerprints | checkout | 3b |
| Optimistic concurrency (a revision the client names) | carts | 3b |
| Snapshots of what a line cost | order lines | 3b |
| Parent and child documents (order, suborders per seller) | orders | 3b |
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
7. **Variants, not products, are what listings offer**; the catalog publishes narrow queries over them
   (`SellableVariants`, `VariantProducts`) and a separate one with what a result card shows (`Matches`).
8. **Cross-module FKs only onto declared key tables**, composite, `RESTRICT` (section 3); m14 only said "composite
   tenant keys".
9. **Attribute keys are unique per tenant**, so an attribute shared by several categories is defined once at their
   common ancestor (and applies to the whole subtree); applicability is a check of the module's statements because a
   foreign key cannot say it.
10. **A sellers' invariant in the module**: a published listing needs an active seller. `Publish` is a conditional
    `UPDATE` that holds the seller row `FOR SHARE`; `Suspend` updates the row (which waits for any publication in
    flight) and, as a statement of its own so that it takes a fresh snapshot, pauses the listings. A trigger would have
    kept the rule against any writer; the choice is statements (see "What the database guarantees").
11. **Dependencies**: no third-party dependency beyond pgx (through pgxwire), the repository's own `verify` and DBOS
    (section 6), in this module only.
12. **Public ids are a `uuidv7()` column**, not encrypted keys or hashids: no key to manage, nothing to decode, ordered
    index inserts; the price is one unique index per exposed table and a resolving step.
13. **Search is a module without tables.** The composed page belongs to none of catalog, sellers or tenants; putting
    it in sellers would make sellers follow the shape of a results page, and `app` stays free of SQL.

## 14. Stages

1. **Foundation** (built): platform, tenants, catalog, sellers, audit, the application layer with onboarding, publish
   and suspend, the seed, the isolation and composition tests, `sqlgen-verify`.
2. **Read side** (built): search and facets composed across modules, the search and product pages as single
   pipelines, public ids, the HTTP read API.
3. **Commerce core** (built): pricing, inventory (3a), carts and the idempotent pipeline-first checkout (3b: parent
   order, suborders, holds, coupon, snapshots, the price the buyer saw, the order's history, one round trip; 7.7).
   What 3b did with the design notes of 3a's review: the coupon's terms are not read back but composed
   (`pricing.Redeemed`, a query, is a slot of the statement that places the order); a retry never reserves again (the
   key's guard answers it before inventory is asked); a holder and a redemption's reference are the checkout's name,
   `checkout:<buyer>:<key>`, a namespace of their own. The write-off while promised is still open (section 15).
4. **Payments and DBOS**: built are the event-sourced payments, the intent opened by the checkout, the inbox of
   signed notifications, the provider's interface with its simulator, the effects of each state (7.8) and the durable
   workflow enqueued by the checkout (7.9), reconciliation (7.10) and the webhook and payment-status endpoints
   (7.11). To come: an adapter of a real provider.
5. **Ledger and fulfillment**: built are the double-entry ledger, whose journals balance by construction (a posting
   row carries the debit account, the credit account and one amount), with the journal of each capture (7.8), and the
   shipments with cancellation and its refund (7.12), returns, release and payouts (7.13). To come: settlement against
   the provider's books and the operator's tools.
6. **Background and analytics**: imports, outbox dispatch, reconciliation, projections, streaming exports.

## 15. Open decisions

- **Search**: PostgreSQL full text with the `simple` configuration; per-language configurations and trigram matching
  need a per-tenant language setting. Facets are counted per request; a large marketplace needs projections (stage 6).
- **Serving**: there is no server binary yet; configuration (DSN, host names, secrets), the authentication of buyers,
  rate limits and metrics are the deployment's.
- **Closing a dispute**, or a declined refund, is an `UPDATE` by the operator (7.10). An operator's tool, and who may
  use it, would come with the ledger's corrections (stage 5). A suborder with a declined refund is never released,
  resolved or not: the buyer may have been paid by hand, and then the seller is not owed that money. Telling the two
  apart, posting the correction and releasing the rest need that tool, and until it exists (stage 5, PR 4) nothing
  releases such a suborder.
- **Balances** are summed from all of a seller's postings at each payout run, whose cost grows with the history; a
  kept balance waits for a measured need. A run looks at every seller ever owed something, and stops at
  `app.MaxRunPages` pages of them (7.13); the list of marketplaces with work sums the balances of each marketplace
  it looks at, until it has a page of them.
- **A seller whose payouts keep failing** is tried by every run, each logged at Error; there is no backoff or block.
- **Per-tenant settings schema**: `tenants.settings` stores JSON by key; a typed registry of known keys (with defaults
  and validation) is worth adding with the first module that reads one.
- **RLS for views**: if a module ever exposes a database view instead of a `sqlgen.Query`, it must be
  `security_invoker` so policies apply; not needed yet.
- **Partitioning and archiving**: deliberately none until a measured need.
- **A write-off while units are promised** (inventory): an adjustment that would leave more promised than the shelf
  and the backorder limit cover is refused (`AdjustRefused`). Ending the cheapest holds, or backordering their
  orders, is a decision of the order's lifecycle (stage 4 or 5).
- **A decline** cancels the order (and frees its stock and coupon). Leaving the buyer another attempt within the
  window means a state that returns to `requires_authorization`: the table of transitions, `queueChange`, and an
  expected version in `Move`, because a state could then be entered twice.
- **One coupon per checkout**: the request carries at most one; stacking needs an order between coupons.
- **Holder kinds**: the checkout's holds are named `checkout:<buyer>:<key>`; a typed `Holder` per kind of holder
  (a checkout, a manual hold) would make collisions impossible rather than unlikely.
