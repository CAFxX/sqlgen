# Dogfooding log

The marketplace is the first large application written on sqlgen. Whatever was awkward, impossible or silently
wrong is recorded here instead of being hidden inside the example: what was tried, what was expected, what happened,
what a better design would be. Severity: **high** = a path-dependent or silent wrong result, **medium** = a real gap
with a workaround, **low** = friction. Each entry says whether the example works around it and how.

Everything below was reproduced against PostgreSQL 18 with `pgxwire` and with plain `pgx` (the sequential path) at
the commit that introduced this file.

## Bugs and gaps

### 1. A statement with a data-modifying CTE fails on the wire path when it carries an assertion, a condition or a forwarded value (high)

Tried: create a party and its person row in one atomic statement.

```yaml
- name: RegisterPerson
  kind: one
  sql: |
    WITH party AS (INSERT INTO tenants.parties (...) VALUES (...) RETURNING id)
    INSERT INTO tenants.people (...)
    SELECT :tenant_id, party.id, ... FROM party RETURNING party_id:int64
```

Expected: the same result on every path (DESIGN-PRINCIPLES 2). Happened: with `p.RegisterPerson(...).Arg()` or
`.AssertFound()` the wire path fails with `ERROR: WITH clause containing a data-modifying statement must be at the
top level (SQLSTATE 0A000)` and the sequential path succeeds. A minimal reproduction is a `kind: many` statement
`WITH ins AS (INSERT ... RETURNING key) SELECT key:string FROM ins` queued with `.AssertRows(1)`: wire fails, sequential
passes, wire without the assertion passes. The wire flavor wraps an asserted statement in `WITH _sqlgen_op AS
(<statement>)`; PostgreSQL does not allow a data-modifying `WITH` below the top level. (A `WITH` whose CTEs only read, such
as `WITH src AS (SELECT ...) INSERT ...`, is wrapped fine.)

Workaround in the example (and a legitimate design): two statements, the second taking the first's id as a forwarded
value (`InsertParty` then `InsertPerson(party.Arg())`): the same single round trip. Proposed sqlgen change: when the
user's statement starts with `WITH`, hoist its CTEs into the wrapper (`WITH <user ctes>, _sqlgen_op AS (<main>)`), or
fall back to the sequential path observably (a new `FallbackReason`), never send SQL that the server refuses; and a
differential test with a data-modifying CTE.

**Fixed** (branch `fix/dogfood-correctness`): the wrapper hoists the statement's CTE list into its own `WITH` (`WITH <your CTEs>, _sqlgen_op AS (...)`), still one round trip, on PostgreSQL, CockroachDB and YugabyteDB (`TestRealEnginePipelineDataModifyingCTE`, a differential matrix of 14 statement shapes by 8 modes). Found on the way: the same statement inside an `If` arm that did not run still wrote on the wire path (a data-modifying CTE runs whether or not anything reads it); such a statement now runs the pipeline sequentially, counted as `FallbackStatement`. The two-statement shape above stays a legitimate design.

### 2. An alias in `sqlgen.Order` makes the seek predicate invalid SQL (high)

Tried: page a join by `(price_minor, listing_id)` where `listing_id` is `l.id AS listing_id`. DOCS 2.6 rule 1 says an
`Order` column may be "a selected column name (or alias)".

Happened: the first page works, every later page fails with `column "listing_id" does not exist`: the seek is
rendered in `WHERE (price_minor, listing_id) < ($4, $5)` with the output names, and an output alias cannot be used in
`WHERE`. (The generator does know the expression: the wire wrapper's `SortKeys` are `(l.price_minor)`, `(l.id)`.)
Unqualified names that are real columns are also ambiguous as soon as a join has two columns of that name.

Workaround (a legitimate shape, but it should not be needed): cut the page from a derived table whose output names are
the sort names (`SELECT ... FROM (SELECT l.id AS listing_id, ... JOIN ...) AS offers WHERE :after:sqlgen.Seek`).
Proposed: render the seek (and `ORDER BY`) with the resolved expressions the generator already derives, or reject an
alias at generate time with this hint. The paged-oracle tests (`TestStorefrontComposesOtherModulesQueries`) caught it.

**Fixed**: the seek predicate is written with the sort columns' own select-list expressions (`WHERE (l.price_minor, l.id) > ($4, $5)`), so an alias, an alias that is also a real column of another joined table, and a bare name that two tables share all page correctly; `ORDER BY` keeps the output name. An alias of an expression that holds a parameter cannot be repeated in `WHERE` and is a generate-time error. The derived-table workaround is no longer needed (`TestRealEngineKeysetOverJoins`).

### 3. A placeholder inside `ARRAY[...]` is silently left in the SQL (medium)

Tried: `ARRAY[:root_id::bigint]` and then `ARRAY[CAST(:root_id AS bigint)]` in a recursive CTE, where `:root_id` was
declared earlier in the statement.

Happened: generation succeeds; the generated segment still contains the text `:root_id` and the server answers
`syntax error at or near ":"` at run time. Presumably the lexer treats `[...]` as a quoted identifier (DOCS 2.5
lists `[total]` among the quoting styles it understands; in PostgreSQL brackets are the array constructor and
subscript, never an identifier quote). Workaround: `array_append(ARRAY[]::bigint[], CAST(:root_id AS bigint))`.
Proposed: brackets are identifier quotes only for dialects that have them; and a leftover `:name` that looks like a
parameter after rendering is a generate-time error ("unresolved parameter reference").

**Fixed**: square brackets are an identifier quote on SQLite only; on the other dialects they nest and their contents are scanned, so `ARRAY[:root_id::bigint]` is a placeholder. A `:name` that is still in the SQL after generation is now a generate-time error (`unresolved parameter reference`).

### 4. `sqlgen-verify` rejects keyset pages over tenant-scoped keys (medium)

Every tenant-owned table has the key `(tenant_id, id)` and every statement filters `tenant_id = :tenant_id`.
`SearchProducts` orders by `(title, id)` and verify reports an error: "the last sort column id (products.id) is not
unique: no primary key or unique index of products is on it". Within the filter `id` is unique, so the pages are
correct (`TestSearchPagesMatchTheOracle` pages against an oracle). Adding `UNIQUE (id)` only to please the check
would be a redundant index per table, so the example accepts the finding (justified in `verify_test.go`).
Proposed: when the top-level `WHERE` binds a column of a unique key by equality to a parameter or constant, count that
key's remaining columns as unique.

### 5. `sqlgen-verify` cannot check a statement that composes another package's query (medium)

`GetSeller`, `ListSellers`, `ImportListings`, `StorefrontListings` take `tenants.PartyDirectory` or
`catalog.VariantCards`. Verify fills the slot with queries of the same configuration, finds none that fits, and
reports a warning per statement ("does not prepare with any query of this configuration"), so nothing about those
statements is verified statically. The runtime tests cover them. Proposed (the larger idea): let a slot declare the
columns it expects, `:cards:sqlgen.Query(variant_id:int64, sku:string, category_id:int64)`. The generator can then
check the composition site (the consumer's SQL uses only declared columns), verify can synthesize a stand-in query
with those columns, and a producer's contract test can compare its query's real columns against the declaration:
today the "documented columns" of a contract are prose plus tests.

### 6. The single-round-trip path plans every statement of every flush (medium, performance)

The wire path sends unnamed statements, so the server plans each one each time (DOCS 3.4 says so). For the heaviest
composed read of the example (the storefront page: a join of listings, sellers, the party directory, the variant
cards and a recursive category subtree, 8 relations) planning takes 4 to 14 ms against 0.25 ms of execution
(`EXPLAIN ANALYZE`, statistics present). Timing 20 runs of that one read in a tenant-scoped transaction on this
workstation (WSL2, Lima, about 2 to 4 ms per network turn): wire 44 ms, sequential with pgx's prepared statements 24 ms;
the lighter reads are wire-faster (an empty scoped transaction: 4.6 ms against 9.3 ms). So the saved round trips
are irrelevant when planning dominates. Proposed: let `pgxwire` keep a named prepared statement per connection for
shapes it has seen N times (`Parse` once, then `Bind/Execute` in the batch: still one turn), behind an option and a
counter; until then the heaviest reads would be plain prepared queries inside a scoped transaction.
(Single measurement on one machine; the direction is what matters.)

### 7. A `UNION` read with `ORDER BY` inside an `If` arm forces the sequential path (low, documented, not reproduced)

`PublishBlockers` and `ActivationBlockers` are `UNION ALL` of reasons. With an `ORDER BY` they cannot be wrapped in
an arm (DOCS 3.4, "Ordered SELECTs keep their order": a `UNION`, or an ordinal `ORDER BY 1`, makes a pipeline that would wrap the
statement run sequentially), which `WireRequired` turns into an error. I did not reproduce this one: the statements
were written with `ORDER BY 1, 2` (an ordinal, doubly excluded) and the `ORDER BY` was removed before the first run
(the arms come in a fixed order anyway).
Proposed: wrap a set operation as `SELECT * FROM (<union>) ORDER BY <output names>`.

### 8. The zero `sqlgen.Order` sorts by the tie-breaker only (low, footgun)

A zero `SearchProductsOrder` is `ORDER BY id`, not `ORDER BY title, id`, which is what the `Order(title, id)` list
suggests; the facade's first doc comment said so wrongly and the oracle test found it. The example defines
`TitleAsc`/`PriceAsc` explicitly. Proposed: the default order is the declared list, ascending.

**Fixed**: a zero `<Stmt>Order` is the order the statement lists (every `sqlgen.Order` column, in the listed order, ascending): `Order(title, id)` sorts by `title, id`. `OrderOf(ID.Asc())` is the tie-breaker alone.

### 9. Positional parameters follow their first textual position (low)

`MoveCategory(newParentID, tenantID, id)` because `SET parent_id = :new_parent_id` comes before `WHERE tenant_id`;
`RelatedProducts(productID, tenantID, relations)`. Reordering SQL silently reorders the Go signature, and the facades
exist partly to hide it. `args: struct` avoids it at the price of a struct. Proposed: allow
declaring the order (`args: [tenant_id, id, new_parent_id]`) or default to the order of first declaration in a leading
comment.

## Composition ergonomics

The owner's requirement: cross-module pipeline and transaction composition should be clean, functional and efficient.
It works and it is efficient (one round trip; the views allocate nothing: `BenchmarkViews` 0 allocs/op; the
equivalence and rollback tests pass), and the orchestration site reads like a script (`app.OnboardSeller`,
`app.PublishListing`). The following is clunky, from most to least painful.

### C1. A forwarding facade per module per statement

Each module hand-writes `In(p, tenant) Ops` with one method per statement only to (a) bind the tenant, (b) give a
stable name and typed result alias, (c) compose the other modules' contracts into the call. About a third of every
facade is that boilerplate (catalog: ~30 one-line methods). Proposed: a package-level binding in the YAML,
`bind: {tenant_id: int64}`, generating `func (pl *Pipeline) Bound(tenantID int64) *BoundPipeline` whose methods omit
the bound parameters; and optionally `bind` of a query slot to a constructor, so `ImportListings(...)` need not be
re-typed to pass `catalog.VariantCards(tenant)` every time.

### C2. The orchestrator must pick one package's generated `Pipeline` as the handle (fixed)

Fixed: `runtime.Pipeline` has `If` and `Abort`, and `platform.DB` hands the shared handle out (`func(p *runtime.Pipeline)
error`); the text below is the report as it was written.

`runtime.Pipeline` has no methods, so `If`, `Abort` and `Flush` exist only on a generated package's `Pipeline`. The
orchestrator's callback therefore receives `platform.Pipeline` (an alias of `platformdb.Pipeline`), `If` arms receive
it again, and a facade that needs an `If` of its own (catalog's `Activate`) uses its own generated `Pipeline` on the
same shared one. Every use site writes `p.Runtime()` to hand the shared pipeline to `X.In(...)`. Proposed:
`runtime.Pipeline` gets `If`, `Abort` and arm handles of its own (`p.If(cond, func(p *runtime.Pipeline))`), and
`PipelineTx` of any package hands out the shared handle (`func(p *runtime.Pipeline) error`), so orchestration code
depends on `runtime` only and the kernel's generated package is an implementation detail.

### C3. Three `X.In(rt, tenant)` lines at the top of every use case

Repeated in every use case with the same arguments. With C1's bound view this becomes `s := p.For(tenant)` and
`s.Catalog()`, but that needs a registry of modules the runtime does not (and should not) have. A small helper in
`app` (`type Steps struct{ Tenants tenants.Ops; Catalog catalog.Ops; ... }` built by one `steps(p, tenant)`) is the
application-level answer and will be added when the fourth module appears.

### C4. `Arg` is only for single-column rows and wants a declaration in the consumer's YAML

`fut.Arg()` forwards a one-column result; a consumer parameter must be written `:id:Arg[int64]` at every occurrence,
which makes the same statement unusable with a plain value through its `*Queries` method without `runtime.Val`.
Acceptable, but "the same step with a known value or a forwarded value" is common (audit's `Record`).
Proposed: nothing now; if a later stage needs a column of a multi-column row, DOCS already names `ColArg`.

### C5. Futures of a failed pipeline all return the pipeline's error

Fine in principle (DOCS 3.4), but a use case that wants to report "which step failed" has to use `AssertionError.Label`,
so every assertion in a use case carries a `Label` (the example does where the failure is a business outcome).
Proposed: nothing; the label mechanism is good, it only has to be taught. (Added since: an error also names the
generated package of the statement, `AssertionError.Package` and `sellersdb.Publish` in the message, so a failure in
a pipeline of several modules says which module.)

## What worked well

- `runtime.Arg` across packages: party id into sellers, seller id into audit, in one round trip, no Go glue.
- Query composition across generated packages with a derived table (`JOIN (:cards:sqlgen.Query) AS cards`), nested
  with other composed queries and a recursive CTE, with the correct cache identity.
- `runtime.WireRequired` and `CacheStats`: a use case that silently fell back would have failed the build; a counting
  dialer measured the real turns (`TestOnboardSellerIsOneAtomicRoundTrip`, `TestPublishListing`).
- Keyset pagination types: an order and a cursor cannot be mixed between statements, and the generated `SeekAfter`
  made the oracle tests short.
- `ASC` presort of an `IN` list for lock order, tuple casts (`::bigint`, `::text`), `ON CONFLICT` upserts by natural
  key, and a deferred constraint trigger for a cross-table invariant all compose with pipelines without special care.
