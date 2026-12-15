# Dogfooding log

The marketplace is the first large application written on sqlgen. Whatever was awkward, impossible or silently
wrong is recorded here instead of being hidden inside the example: what was tried, what was expected, what happened,
what a better design would be. Severity: **high** = a path-dependent or silent wrong result, **medium** = a real gap
with a workaround, **low** = friction. Each entry says whether the example works around it and how.

Everything below was reproduced against PostgreSQL 18 with `pgxwire` and with plain `pgx` (the sequential path) at
the commit that introduced the entry, unless it says otherwise.

## Bugs and gaps

### 1. A data-modifying CTE fails on the wire path under an assertion, a condition or a forwarded value (high)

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
`.AssertFound()` the wire path fails with `ERROR: WITH clause containing a data-modifying statement must be at the top
level (SQLSTATE 0A000)` and the sequential path succeeds. A minimal reproduction is a `kind: many` statement `WITH ins
AS (INSERT ... RETURNING key) SELECT key:string FROM ins` queued with `.AssertRows(1)`: wire fails, sequential passes,
wire without the assertion passes. The wire flavor wraps an asserted statement in `WITH _sqlgen_op AS (<statement>)`;
PostgreSQL does not allow a data-modifying `WITH` below the top level. (A `WITH` whose CTEs only read, such as `WITH src
AS (SELECT ...) INSERT ...`, is wrapped fine.)

Workaround in the example (and a legitimate design): two statements, the second taking the first's id as a forwarded
value (`InsertParty` then `InsertPerson(party.Arg())`): the same single round trip. Proposed sqlgen change: when the
user's statement starts with `WITH`, hoist its CTEs into the wrapper (`WITH <user ctes>, _sqlgen_op AS (<main>)`), or
fall back to the sequential path observably (a new `FallbackReason`), never send SQL that the server refuses; and a
differential test with a data-modifying CTE.

**Fixed** (branch `fix/dogfood-correctness`): the wrapper hoists the statement's CTE list into its own `WITH` (`WITH
<your CTEs>, _sqlgen_op AS (...)`), still one round trip, on PostgreSQL, CockroachDB and YugabyteDB
(`TestRealEnginePipelineDataModifyingCTE`, a differential matrix of 14 statement shapes by 8 modes). Found on the way:
the same statement inside an `If` arm that did not run still wrote on the wire path (a data-modifying CTE runs whether
or not anything reads it); such a statement now runs the pipeline sequentially, counted as `FallbackStatement`. The
two-statement shape above stays a legitimate design.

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
alias at generate time with this hint. The paged-oracle test of stage 1 caught it.

**Fixed**: the seek predicate is written with the sort columns' own select-list expressions (`WHERE (l.price_minor,
l.id) > ($4, $5)`), so an alias, an alias that is also a real column of another joined table, and a bare name that two
tables share all page correctly; `ORDER BY` keeps the output name. An alias of an expression that holds a parameter
cannot be repeated in `WHERE` and is a generate-time error. The derived-table workaround is no longer needed
(`TestRealEngineKeysetOverJoins`).

### 3. A placeholder inside `ARRAY[...]` is silently left in the SQL (medium)

Tried: `ARRAY[:root_id::bigint]` and then `ARRAY[CAST(:root_id AS bigint)]` in a recursive CTE, where `:root_id` was
declared earlier in the statement.

Happened: generation succeeds; the generated segment still contains the text `:root_id` and the server answers
`syntax error at or near ":"` at run time. Presumably the lexer treats `[...]` as a quoted identifier (DOCS 2.5
lists `[total]` among the quoting styles it understands; in PostgreSQL brackets are the array constructor and
subscript, never an identifier quote). Workaround: `array_append(ARRAY[]::bigint[], CAST(:root_id AS bigint))`.
Proposed: brackets are identifier quotes only for dialects that have them; and a leftover `:name` that looks like a
parameter after rendering is a generate-time error ("unresolved parameter reference").

**Fixed**: square brackets are an identifier quote on SQLite only; on the other dialects they nest and their contents
are scanned, so `ARRAY[:root_id::bigint]` is a placeholder. A `:name` that is still in the SQL after generation is now a
generate-time error (`unresolved parameter reference`).

### 4. `sqlgen-verify` rejects keyset pages over tenant-scoped keys (medium)

Every tenant-owned table has the key `(tenant_id, id)` and every statement filters `tenant_id = :tenant_id`. A page
ordered by `(title, id)` (the product search of stage 1) was an error for verify: "the last sort column id
(products.id) is not unique: no primary key or unique index of products is on it". Within the filter `id` is unique,
so the pages were correct (checked against an oracle). Adding `UNIQUE (id)` only to please the check would be a
redundant index per table. The statement is gone (the search of stage 2 is composed, and verify does not check it at
all, finding 5), so nothing in the example shows the finding any more; the gap stands.
Proposed: when the top-level `WHERE` binds a column of a unique key by equality to a parameter or constant, count that
key's remaining columns as unique.

### 5. `sqlgen-verify` leaves composed statements unchecked, or checks them with the wrong query (medium)

Verify fills every `sqlgen.Query` slot of a statement with the same candidate, a query of the same configuration
(plus one level of nesting). So:

- A statement whose producer is in another configuration is not verified: one warning, nothing about its columns,
  types or nullability. Many statements of the example are in that state, among them the whole search page and the
  offers of a product page (`composed` in `verify_test.go`, which fails when an entry stops being needed).
- Two slots that need different columns cannot be filled even when both producers are in the same configuration.
  Reproduced with `Ids` (`SELECT id AS a`), `Names` (`SELECT name AS b`) and a statement selecting `x.a` from
  `(:left:sqlgen.Query) AS x CROSS JOIN (:right:sqlgen.Query) AS y WHERE y.b <> ''`: "does not prepare with any
  query of this configuration in its sqlgen.Query slots (tried Ids, Names, ...): column y.b does not exist".
- A candidate that happens to fit is accepted silently: `sellers.PublishListings` and `PublishBlockers` compose the
  catalog's `SellableVariants`, and verify passes them with the sellers' own `PublishedOffers`, which also has a
  `variant_id`. Nothing in the output says which query stood in.

Cost: the columns a composition relies on are checked only by running it; a producer that makes a column nullable
breaks a consumer at scan time. The tests run every composed statement against the database.
Proposed (the larger idea): let a slot declare the columns it expects,
`:cards:sqlgen.Query(variant_id:int64, sku:string)`. The generator can then check the composition site (the
consumer's SQL uses only declared columns), verify can synthesize a stand-in with exactly those columns for each
slot, and a producer's contract test can compare its query's real columns against the declaration: today the
"documented columns" of a contract are prose plus tests. Until then, verify should name the candidate it used.

### 6. The single-round-trip path plans every statement of every flush (fixed, medium, performance)

Fixed: `pgxwire` prepares a statement the cache finds hot (its second use) on the connection that runs it, in the
write that runs it: `Close`, `Parse` and `Describe` of a named statement ahead of its `Bind` the first time on a
connection, `Bind` alone afterwards, at most `WithMaxPreparedStmts` per connection, so one turn whatever the state
(DOCS 3.4, "Prepared statements on `pgxwire`"; `CacheStats.InbandPrepares` counts them), the statements rendered for
the batch included (below). Measured with `BenchmarkPreparedReadPages` on this example (PostgreSQL 18 in the Lima VM,
one `seed.Small()` marketplace, a load average of 4 to 9 on 16 cores): the same page on two pools, one that prepares
and one that does not (`WithPrepared(false)`), called in turn, 400 calls each, medians of 5 runs (each within 12% of
its median); the bytes the pool wrote are exact.

| Page | Statements prepared | Bytes sent per call | Call, unprepared | Call, prepared |
|---|---|---|---|---|
| search, front page | 10 | 18484 -> 1915 (-90%) | 17.7 ms | 14.3 ms (-19%: its time is the facets) |
| search in a category, by price | 12 | 22962 -> 2875 (-87%) | 11.6 ms | 6.6 ms (-43%) |
| search, category, two attributes, price | 14 | 39386 -> 4332 (-89%) | 18.2 ms | 6.6 ms (-64%) |
| product page | 12 | 12655 -> 4016 (-68%) | 4.5 ms | 2.4 ms (-46%) |

Planning was the cost, as reported: the filtered search, the page that gained least before, gains most. The product
page prepared nothing at first: every one of its statements is rendered for the batch (an assertion, or the product's
id forwarded from the statement before it), and a rendered use did not count towards making a statement hot. Fixed: a
rendering is a statement of its own, counted by its text, which is the same on every call of the page, so the page's
statements are prepared on its second call (`TestProductPageStatementsArePrepared`; its row above), and so are the
rendered statements of the search pages (the 2 to 4 more each, against the 8 to 10 prepared before: 1915, 2875 and
4332 bytes a call where 2718, 4820 and 6277 were left). A rendered text that changes with the values stays unprepared
and within the cache's bounds (DOCS 3.4, "Which operations"). Still sent unprepared: the check ahead of each statement
that uses a forwarded value (9 of the page's 12), a 184-byte `SELECT CASE ...` sent unnamed, about 2 KB of the 4 KB
left. Preparing it needs the driver to tell a check that went stale from its statement, so that the batch is sent once
more (a failing check does not set the operation's error).
Contract granularity (a lean variant-to-product query) still helps the cold calls and the plans themselves, as before.

The text below is the report as it was written.

The wire path sends unnamed statements, so the server plans each one each time (DOCS 3.4 says so). The read pages of
the example are 9 to 13 statements composed of up to three modules each, and planning is a large share of what the
server does for them: of 47 ms of planning plus execution for the filtered search, 33 ms are planning (the table in
ARCHITECTURE 7.5). With a network turn of 4 to 5 ms that page is barely faster in one round trip (54 ms) than on the
sequential path with pgx's prepared statements (59 ms), while the lighter pages are 2 to 5 times faster; with
sub-millisecond turns the filtered search would likely go the other way (an extrapolation, not measured). The
application's only lever is contract granularity: giving the search a lean variant-to-product query without the joins
of `SellableVariants` roughly halved the planning time of the filtered search.
Proposed: let `pgxwire` keep a named prepared statement per connection for shapes it has seen N times (`Parse` once,
then `Bind/Execute` in the batch: still one turn), behind an option and a counter.

### 7. A `UNION` read with `ORDER BY` inside an `If` arm forces the sequential path (low, documented, not reproduced)

`PublishBlockers` and `ActivationBlockers` are `UNION ALL` of reasons. With an `ORDER BY` they cannot be wrapped in an
arm (DOCS 3.4, "Ordered SELECTs keep their order": a `UNION`, or an ordinal `ORDER BY 1`, makes a pipeline that would
wrap the statement run sequentially), which `WireRequired` turns into an error. I did not reproduce this one: the
statements were written with `ORDER BY 1, 2` (an ordinal, doubly excluded) and the `ORDER BY` was removed before the
first run (the arms come in a fixed order anyway). Proposed: wrap a set operation as `SELECT * FROM (<union>) ORDER BY
<output names>`.

### 8. The zero `sqlgen.Order` sorts by the tie-breaker only (low, footgun)

A zero `SearchProductsOrder` is `ORDER BY id`, not `ORDER BY title, id`, which is what the `Order(title, id)` list
suggests; the facade's first doc comment said so wrongly and the oracle test found it. The example defines
`TitleAsc`/`PriceAsc` explicitly. Proposed: the default order is the declared list, ascending.

**Fixed**: a zero `<Stmt>Order` is the order the statement lists (every `sqlgen.Order` column, in the listed order,
ascending): `Order(title, id)` sorts by `title, id`. `OrderOf(ID.Asc())` is the tie-breaker alone.

### 9. Positional parameters follow their first textual position (low)

`MoveCategory(newParentID, tenantID, id)` because `SET parent_id = :new_parent_id` comes before `WHERE tenant_id`;
`RelatedProducts(productID, tenantID, relations)`. Reordering SQL silently reorders the Go signature, and the facades
exist partly to hide it. `args: struct` avoids it at the price of a struct. Proposed: allow
declaring the order (`args: [tenant_id, id, new_parent_id]`) or default to the order of first declaration in a leading
comment.

Seen again in stage 3a: the generated `BundleComponents` takes its two bounds (depth, links) in the order they first
appear in the SQL, and both are integers, so a reordered statement would swap them without a compile error; the
facade passes them by name from constants and the bounds tests (`TestBundleExpansionIsBounded`) would notice.

And in stage 3b: `CartOffersQuery` changed its signature three times while the statement was tuned for its plans
(the slots and the price bound moved into CTEs), each time a compile error at the one call, but the bound and the
tenant are both `int64`, so an edit that swapped only those two would have compiled.

### 10. The rows of one step cannot be the input of the next (medium, performance)

A page of search results shows the colors of each product on it. Tried: queue the page, then a statement over the
product ids of its rows. A pipeline forwards one column of one row (`Arg`), not a column of many rows into
`IN (...)` or `= ANY(...)`. Workaround: `search` composes the whole page query, with its seek and limit, into the
swatch query (`cat.Swatches(searchdb.HitsQuery(page))`): still one round trip and one snapshot, but the page is
planned and executed twice. Medians of 9 `EXPLAIN ANALYZE` runs, planning plus execution: front page, page 3.8 ms
and swatches 3.0 ms; filtered search, 6.8 and 5.1 ms. The count and the facets likewise evaluate the matching
products once each. Proposed: forward a result column as a list (`fut.ColumnArg(column)` into `Arg[[]int64]`),
resolved on the server like `Arg` is, with the producer's statement as a CTE.

### 11. `sqlgen-verify` ignores `IS NOT NULL` when it derives nullability (low)

`SELECT color:string FROM catalog.variants WHERE color IS NOT NULL` is an error: "column color can be NULL
(variants.color) but declared string". Workaround: `COALESCE(color, '')` beside the `WHERE` that already excludes
NULL. Proposed: a top-level conjunct that is false for NULL (`IS NOT NULL`, a comparison) removes nullability.

### 12. An optional block has no alternative (low)

"The children of a category, or the roots when none is named" needs one text when the parameter is absent and
another when it is present. `{?Name: ...}` only adds. Workaround (`ChildCategories`, `CategoryFacet`):
`COALESCE(parent_id, 0) = CASE WHEN CAST(:parent AS uuid) IS NULL THEN 0 ELSE (<id of :parent>) END`, which no
index on `parent_id` serves (harmless on a tree of 33 categories) and which has to be read twice to be believed.
Proposed: `{?Name: ... | otherwise ...}`.

### 13. On a pool of one connection a one-round-trip read takes three turns (fixed, low)

With `db.SetMaxOpenConns(1)` a warm product, category or front page took 3 turns instead of 1 (a cold product page 4
instead of 2), counted with `testpg.Turns` on `pgxwire`. Cause: `flushWireConn` (`genrt/flush.go`) never
borrowed the only connection of a pool for a batch (`MaxOpenConnections == 1`), so `PipelineTx` began an ordinary
transaction and sent the operations inside it: `BEGIN`, the batch, `COMMIT`. DOCS 3.4 listed it. Nothing told the
application: the flush still counted as a wire pipeline, so `sqlgen.WireRequired` accepted it and `CacheStats` looked
healthy. Workaround then: a pool of two connections or more. Proposed: send `BEGIN`, the batch and `COMMIT` in one turn
on that connection too, or else count such flushes apart, so that a service can notice.

**Fixed** (branch `fix/pool-self-deadlock`): the batch takes the only connection, `BEGIN` and `COMMIT` included (one
turn); nothing else is asked of the pool meanwhile, statement promotion included.

### 14. `AssertFound` means exactly one row, and there is no "at least one" (low)

Shipping a holder's reservations returns one row per line settled; the caller wants "at least one, else refuse"
(nothing to commit). `AssertFound()` on a slice future asserts exactly one row, and `AssertRows(0)` passes trivially,
so `inventory.Commit` queues a guard statement of its own for it (`Remaining`), and `fulfillment`'s opening of the
shipments wraps its `INSERT` in a CTE to return one row. Expected: an assertion for a lower bound
(`AssertAtLeast(1)`), the usual shape of "this write must have affected something".

### 15. A `VALUES` list in a CTE types its placeholders as text (low)

`WITH lines AS (VALUES :lines:[]Line(Variant:int64, Quantity:int64))` leaves the placeholders of the `VALUES` without
a type, which PostgreSQL resolves as `text` there, so a comparison with a bigint column does not work; the field list
wants `Variant:int64::bigint` (as the catalog's imports already do). Expected: the declared Go type is enough for the
generator to cast it.

### 16. A conditional write behind an `If` arm is sequential, and every stock operation is one (medium)

Reserve, release, commit, expire and receive are each ONE statement with data-modifying CTEs (a statement that locks,
updates the balances, records the movements and settles the reservation must be atomic to be correct), and
a statement with a data-modifying `WITH` queued inside an `If` arm makes the pipeline run sequentially
(`FallbackStatement`: DOCS section "Data-modifying CTEs"; an error under `WireRequired`). Stage 3b's checkout wants
"reserve, but only if the cart has stock-managed lines". No workaround was needed in 3a (an empty `Lines` is refused
when it is built, so a step is queued or it is not), nor in 3b: the checkout decides in Go which steps to queue (the
redemption only for a request with a coupon), every line is stock-managed, and the conditional writes run inside a
`Try` block, where a data-modifying statement keeps the wire path. Proposed:
gate a data-modifying statement by hoisting the condition into its CTEs (`WHERE <cond>` on the first modifying
CTE) instead of refusing the wire path.

### 17. "End the price, start the next" is two statements; "no overlap" is theirs, not a constraint's (low, PostgreSQL)

An exclusion constraint would state that the periods of a listing never overlap, but it needs the `btree_gist`
extension, which ships code, and the migrations store none (`TestMigrationsStoreNoCode`). `listing_prices` has a
unique index of open periods instead, and `FollowAskingPrices` keeps the rest: the data-modifying CTEs of one statement
see one snapshot (a statement that ends the open period and starts the next would find the old one still open), so it
queues the two statements (still one round trip; the first returns its `statement_timestamp()` as the forwarded
start of the second, so the two meet exactly). Racing writers of a listing take turns on the listing's row, which the
write of the asking price locks, so the second ends the period the first opened. What stays is a period that begins
after the change (written by a writer that bypasses the module, or behind a clock set back): the change does not end
it, and the unique index refuses the change, typed as `PriceOverlaps`. Not a sqlgen defect; recorded because it
decides the shape of the facade.

### 18. The work a plan does inside a function is invisible to `EXPLAIN` (low)

`testpg.Explainer` sums loops times rows over plan nodes; a statement that calls a function or fires a trigger does
its work in a function body that is not part of the plan `EXPLAIN ANALYZE` shows. The example stores no code
(`TestMigrationsStoreNoCode`), so its plans show all of their work; an application that does would need `auto_explain`
with `log_nested_statements` to see it. Proposed for the generator: nothing.

### 19. A placeholder in a cast is typed by the cast on one path and by Go on the other (medium)

`hashtextextended('orders.checkout:' || CAST(:buyer:int64 AS text) || ...)` ran on the wire path, which writes the
number as the text the server asks for (DOCS, Known divergences, row 6), and failed on the sequential path without
prepared statements ("unable to encode 7 into text format for text"), where PostgreSQL infers the parameter's type from
the cast (`text`) and pgx refuses to encode an `int64` as one. Only the plan test, which records statements on that
path, found it. Workaround: the name is built in Go and passed as one `string`. Wished: the generator casts a
placeholder to the SQL type of its declared Go type (`$3::bigint`) wherever the statement does not, as finding 15 asks
for `VALUES`, so that the two paths type it the same.

### 20. A composed contract joined row by row runs once per row when the planner knows little (medium, performance)

The cart page joined each cart line to the priced offers (`pricing.PricedOffers`, itself a composition of three
modules' queries) by the line's listing, in a `LEFT JOIN LATERAL (... OFFSET 0)`, then in a plain `LEFT JOIN`. With
statistics of an empty or a smaller marketplace, the planner put the whole composed query on the inner side of a
nested loop without a parameterized path, and read the marketplace's offers once per line (0.7 million units of work
for 40 lines of a 726-row marketplace; the bound is 150 per row). What holds in every state: each contract read once,
for the keys of the step before it, into a materialized CTE (`priced AS MATERIALIZED (SELECT ... FROM (:priced) q
WHERE q.listing_id = ANY (ARRAY(SELECT listing_id FROM lines)))`), and the results joined after. A slot cannot be
handed the keys it will be probed with (finding 10, R1), so every consumer of a contract repeats this. Wished: a
`sqlgen.Query` slot that declares its probe (`:priced:sqlgen.Query(listing_id)`), expanded by the generator into that
shape.

### 21. A refusal that fails the transaction costs a second round trip (fixed)

Fixed: pgxwire puts a Sync between a batch's statements and its `COMMIT`, so a failed transaction ends at its own
`COMMIT` (the server answers `ROLLBACK`), in the same round trip; every refusal is one (CockroachDB without `Try` blocks
excepted). The text below is the report as it was written.

A failed assertion or `Abort` inside a `Try` block is rolled back to the block's savepoint and the batch goes on to
`COMMIT`: one round trip. A database error (a constraint: a coupon used up, a party's share, a full cart) and an
assertion outside any block (the cart's `NotOnSale`) abort the transaction, the server skips the rest of the batch,
`COMMIT` included, and pgxwire sends the `ROLLBACK` in a second round trip (`TestEveryRefusalIsTypedAndLeavesNothing`
counts each). The docs had claimed one for every refusal. Workarounds: a limit written as a conditional write that
finds no row (an assertion in the block) instead of a counter's `CHECK` (which then only backs it up), or the
refusal accepted at two round trips, as here. Wished: a batch that ends a failed transaction itself (a `ROLLBACK`
the server runs only when the transaction failed, as the MySQL path's `IF(@sqlgen_f<0,'COMMIT','ROLLBACK')` does).

### 22. A default PostgreSQL server JIT-compiles the recursive catalog statements (medium, performance, PostgreSQL)

The planner cannot know how far a `WITH RECURSIVE` walk goes, and puts a few of the catalog's recursive statements
past `jit_above_cost` although they read a handful of rows, so a server with the default `jit = on` compiles them on
every execution: in the example's test run that was 22 of the server's 84 CPU seconds, in 417 of 104,000 calls
(`pg_stat_statements`). Remedy, for a deployment: `ALTER DATABASE <database> SET jit = off` (these are short
transactions that compilation does not pay off for; the test server runs with `jit=off`, `docker-compose.yml`). Not a
sqlgen defect.

### 23. A parameter named twice is sent twice (low, performance)

A named parameter used in two places is one Go argument and two bound parameters on PostgreSQL too, which can refer to
one `$n` as often as it likes; a statement that reads the value twice sends it twice (`Move`, `Classify`).
Reconciliation's listings compute their cutoffs in a one-row `FROM` subquery for that reason. Composed queries bind
their own: the ledger's journal of a capture joins `orders.Suborders`, a contract that takes no tenant, to the
payment's, which does. It also costs where the guard on unfiltered writes applies (statements with optional blocks or
composed queries): the guard wants of each `UPDATE` a comparison of the changed table's column with a value, and does
not count a join to the statement's own rows. `OpenRefund` updates the intent of the refund it has just inserted, for
which `i.tenant_id = r.tenant_id AND i.id = r.intent_id` would do; to pass the guard it says
`i.tenant_id = :tenant_id` instead and sends the tenant a second time. The other way out, `allow_unfiltered: true`,
turns the guard off for every write of the statement. Proposed: reuse the placeholder where the dialect numbers them.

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
re-typed to pass `catalog.SellableVariants(tenant)` every time.

### C2. The orchestrator must pick one package's generated `Pipeline` as the handle (fixed)

Fixed: `sqlgen.Pipeline` has `If` and `Abort`, and `platform.DB` hands the shared handle out (`func(p
*sqlgen.Pipeline) error`); the text below is the report as it was written.

`sqlgen.Pipeline` has no methods, so `If`, `Abort` and `Flush` exist only on a generated package's `Pipeline`. The
orchestrator's callback therefore receives `platform.Pipeline` (an alias of `platformdb.Pipeline`), `If` arms receive
it again, and a facade that needs an `If` of its own (catalog's `Activate`) uses its own generated `Pipeline` on the
same shared one. Every use site writes `p.Runtime()` to hand the shared pipeline to `X.In(...)`. Proposed:
`sqlgen.Pipeline` gets `If`, `Abort` and arm handles of its own (`p.If(cond, func(p *sqlgen.Pipeline))`), and
`PipelineTx` of any package hands out the shared handle (`func(p *sqlgen.Pipeline) error`), so orchestration code
depends on `sqlgen` only and the kernel's generated package is an implementation detail.

### C3. Three `X.In(rt, tenant)` lines at the top of every use case

Repeated in every use case with the same arguments. With C1's bound view this becomes `s := p.For(tenant)` and
`s.Catalog()`, but that needs a registry of modules the runtime does not (and should not) have. A small helper in
`app` (`type Steps struct{ Tenants tenants.Ops; Catalog catalog.Ops; ... }` built by one `steps(p, tenant)`) is the
application-level answer; the use cases need different subsets, so it has not been worth adding.

### C4. `Arg` is only for single-column rows and wants a declaration in the consumer's YAML

`fut.Arg()` forwards a one-column result; a consumer parameter must be written `:id:Arg[int64]` at every occurrence,
which makes the same statement unusable with a plain value through its `*Queries` method without `sqlgen.Val`.
Acceptable, but "the same step with a known value or a forwarded value" is common (audit's `Record`). Proposed: nothing
now. Stage 3b wanted a column of a multi-column row: the statement that opens or touches a cart returns its revision,
and the statements after it wanted its id too. None can be forwarded, so they find the cart again by the buyer's
open-cart predicate (a unique partial index makes it one row), which costs a probe per statement and repeats the
predicate in five statements.

A forwarded value is also one scalar: `Arg[[]int64]` is refused. The sweep of due holds forwards the ids it locked to
the statement that settles them (inventory's `LockPicked`, then `Settle` or `Confirm`), so it forwards the text of a
`bigint[]` (`CAST(ARRAY(...) AS text)`, an `Arg[string]`) and the consumer casts it back (`= ANY(CAST(:picked AS
bigint[]))`). It works and is bounded (by the limit of the sweep), but the types say nothing. Proposed: forwarding of a
one-column array result as `Arg[[]T]`.

A plain slice cannot be bound as an array either: `:ids:[]int64` is valid only as the whole list of `IN (...)`. A
statement that needs the array itself (the receipt of a return marks the lines to restock and counts that each listing
named is one) takes its text and casts it.

Nor can an `Arg` be bound in a `kind: subquery`, so a value one step learns cannot parameterise a query another
module composes. A notification of a payment names the payment only, and what follows concerns its order, its
holder and its redemption's reference: instead of forwarding them, `payments.CheckoutOf(payment)` is composed into
each effect (`inventory.Release`, `pricing.Unredeem`, `orders.Conclude` take a query). It keeps the delivery at one
round trip, and costs a probe of the intent per effect and a second shape of `Release` for a caller with a plain
holder (`Holder.Query()`).

### C5. Futures of a failed pipeline all return the pipeline's error

Fine in principle (DOCS 3.4), but a use case that wants to report "which step failed" has to use `AssertionError.Label`,
so every assertion in a use case carries a `Label` (the example does where the failure is a business outcome).
Proposed: nothing; the label mechanism is good, it only has to be taught. (Added since: an error also names the
generated package of the statement, `AssertionError.Package` and `sellersdb.Publish` in the message, so a failure in
a pipeline of several modules says which module.)

## Rules without stored code

The migrated database holds no function, trigger or procedure (`TestMigrationsStoreNoCode`): what a constraint cannot
state (an acyclic category tree, attribute values that apply to their product's category, a published listing behind an
active seller) is a guard in the module's own statements (ARCHITECTURE.md, "What the database guarantees"). It works, in
one round trip, and every race is pinned deterministically. What was clumsy:

### R1. A correlated fragment cannot be named (medium)

The ancestors of a category are a recursive CTE. Uncorrelated (the lineage of one given category) it is a `subquery`
statement composed into two others; correlated (the lineage of each product's category, in `ActivateProducts`,
`ActivationBlockers` and `StrandedValues`) it is pasted three times, because a `sqlgen.Query` slot is closed: it
cannot see the columns of the statement around it. A function did this once. Proposed: a statement kind whose
parameters may be columns of the enclosing query (`:category_id:column`), expanded in place, or a `fragment` kind.
The cost is not only text: `ActivateProducts` walks the lineage three times per draft and does 127 to 225 units of
work per row of the marketplace in the plan test's states (the search statements stay under 80). That is structural
here (the copies are the statement), so it is the one write-path statement the plan test does not hold to its bound
(`TestWriteGuardWorkGrowsWithTheDataWhateverThePlannerKnows` holds the guards of the writes, `StrandedValues`
among them); it stays so until a fragment can be named once.

### R2. A refusal is a label, not a value (medium)

A guard is `Guard(...).AssertRows(0).Label("category tree stays acyclic")`, and the caller's `catalog.Violated(err)`
finds the rule again by `errors.As` to `*AssertionError` and a string comparison. A trigger raised an error with a
constraint name the same way, so nothing is lost, but nothing is gained: a typed error is what the owner asked for.
Proposed: `AssertRows(0).Fail(ErrAcyclic)` (the pipeline fails with an error that wraps `ErrAcyclic` and the
`AssertionError`), so that `errors.Is` replaces the label.

A refusal also cannot say why: the statement that moves a payment either moves one row or none, and the reason a
notification was refused (another amount, an unknown payment, too late) is worked out again by a second statement
(`payments.Classify`).

### R3. One statement, one snapshot, however many writes it makes (medium, documentation)

Suspending a seller and pausing its listings looks like one statement (a CTE with two writes, "in step"). It is not
safe: under READ COMMITTED the second write sees the snapshot of the statement's start, before the suspension waited
for the publication in flight, and misses the listing that publication made live. They are two statements, the second
after the first (`Suspend` queues both; `TestPublishAndSuspendRaceCannotLeaveAPublishedListingBehind`). Nothing in the
generator or its documentation says that the snapshot belongs to the statement, which is exactly what a
data-modifying CTE hides. Proposed: say it in DOCS next to data-modifying CTEs (section 2), with this example.

### R4. A lock statement is easy to write so that it never runs (low, footgun)

`SELECT 1 FROM pg_advisory_xact_lock(k) AS l WHERE <a check on the isolation level>` is a natural way to lock and check
in one statement. The planner turns the check into a one-time filter in front of the function scan, so with the check
false (the normal case) the lock is never taken. The statements are two (`NeedsReadCommitted` of platform,
`LockCategoryTree` with a bare `SELECT pg_advisory_xact_lock(...)` in the select list). Not sqlgen's, but the YAML gives
no place to state what the statement is for: a lock whose effect is the side effect looks like a query that returns
nothing. Proposed: nothing for the generator; `kind: exec` accepting a `SELECT` already helped.

### R5. A requirement on the transaction is a guard statement the modules share by hand (low)

The tree-dependent writes and the seller suspension are only sound at READ COMMITTED, so every such operation queues
`platform.RequireReadCommitted` first (one statement, `NeedsReadCommitted`, asserted to return nothing; before it lived
in the catalog and `Suspend` had none, which the review found). `platform.DB.Write` is READ COMMITTED and `Read` is not,
which is the real guard; the statement defends against a pipeline someone runs on another transaction. A checkout
runs three of them (orders', pricing's and inventory's, each guarding its own steps) where one would do. Proposed: a
pipeline-level `sqlgen.RequireIsolation(level)` that the runtime checks from the transaction's own options, with no
round trip.

### R6. A check over a collection is one statement, bounded by what a statement binds (low)

`SetAttributes` and `ImportProducts` take a collection of any size, and the check after the write
(`StrandedValues` over `ProductsNamed(slugs)`) names the distinct products in one statement, which fails with
`ErrCollectionTooLarge` past what a statement binds: a very large import has to be written in several calls, a bound
the facade documents and does not hide. Proposed: let a composed query slot take a collection that is split with the
statement that composes it (the check then runs per chunk, which is sound here: a product is in one chunk).

### R7. Holding a transaction between statements needs the module's generated package (low)

A deterministic race test holds one transaction open between the module's own statements, then runs the other. The
generated package gives exactly that (`New(db).WithTx(tx).Pipeline(ctx)`, `Flush`), and `catalog.In(pl.Runtime(),
tenant)` runs the module's real operation on it, but only a test inside the module can import the package, so the
helper (`testpg.BeginScoped`, `WaitBlockedBy`) takes the tenant context and the wait on `pg_blocking_pids` and
leaves the pipeline to the test. Proposed: a `sqlgen` test helper that opens a transaction, flushes pipelines on it
and reports when another backend waits for it.

## A library with tables of its own (DBOS)

The payment workflow runs on DBOS v1.10.0, whose state lives in the application's database (ARCHITECTURE.md 7.9). The
checkout calling its SQL function is one more statement of the pipeline; `sqlgen-verify` prepares it like any other
once DBOS's schema is in the database it checks.

### D1. A library's transaction cannot run generated statements (medium, not sqlgen's)

DBOS commits a step's writes with its record of the step only through `RunAsTransaction`, which on PostgreSQL takes a
`*pgxpool.Pool` and hands the step a `dbos.Tx` of its own (`Exec`, `Query`, `QueryRow`): no `*sql.Tx` or `pgx.Tx` for
`WithTx` or a pipeline. The example makes every step safe to repeat instead (a state is left once). Proposed upstream:
accept a `*sql.Tx`, or expose the native transaction.

### D2. Cancelling the context given to DBOS cancels its workflows for good (high, not sqlgen's)

`dbos.NewContext(ctx, ...)` takes the cancellation of `ctx` for the user cancelling every workflow under way, which
are then `CANCELLED` and never recovered: with a process's signal context, a deployment strands the work it
interrupts. Only `dbos.Shutdown` leaves them pending. `payflow` gives DBOS no caller's context.

### D3. A placeholder in a variadic argument has no type until it is cast (low, PostgreSQL)

`json_build_object('v', :version:int32)` does not prepare (`could not determine data type of parameter`): the
annotation types the Go argument, not the SQL parameter. `sqlgen-verify` reports it;
`CAST(:version:int32 AS int)` fixes it.

## What worked well

- Four slots filled by three modules in one statement, composed queries that hold optional blocks and further
  composed queries, and no two shapes confused in the statement cache
  (`TestSearchesOfCollidingShapesDoNotShareStatements`); `sqlgen.Order` and `Seek` over that composed page, in five
  orders, agreed with an oracle written in Go.
- `sqlgen.Arg` across packages: party id into sellers, seller id into audit, in one round trip, no Go glue.
- Query composition across generated packages with a derived table (`JOIN (:cards:sqlgen.Query) AS cards`), nested
  with other composed queries and a recursive CTE, with the correct cache identity.
- `sqlgen.WireRequired` and `CacheStats`: a use case that silently fell back would have failed the build; a counting
  dialer measures the real turns (the round-trip budgets, ARCHITECTURE 9).
- Keyset pagination types: an order and a cursor cannot be mixed between statements, and the generated `SeekAfter`
  made the oracle tests short.
- `ASC` presort of an `IN` list, tuple casts (`::bigint`, `::text`), `ON CONFLICT` upserts by natural
  key, and the locks that replace a trigger's (`pg_advisory_xact_lock` and `FOR SHARE` in a statement) all compose
  with pipelines without special care.
- A guard after the write it guards (the check sees the write, a failed assertion rolls both back) is simpler than a
  check of what the write is about to do, and costs a statement in the same round trip.
- `p.Try` made the checkout's idempotency a script, not a protocol: the guards and the writes run in a block, a retry
  or a twin fails a guard, the block is rolled back, and the read after it finds the order the first placed, all in
  the same round trip (`*RolledBackError` keeps the guard's `AssertionError` for `errors.As`). A refusal is answered
  the same way, so the use case has one path: read the order, else report what refused it.
- Nested `p.Try` blocks made a webhook one round trip with no read before it: the outer block turns a repeat into an
  answer (the inbox's key refuses it), the inner one undoes a change the payment cannot take while the notification
  stays, and the statements after them classify, wake the workflow and read what came of it (`app.Payments.Notify`).
  An inner block's `RolledBack()` in an `If` after it lets the server abort the outer block when the change was
  refused; the futures of the rolled-back outer block keep each inner block's own error (`Try.Err`), but its `If`
  chains forget which arm was taken, so the use case finds the refusal by its error, not by the chain.
- `testpg.Rehearsal`: a write case that ends with `p.Abort` runs every statement and leaves the data as it was, so
  the plan test measures the checkout on the cart it reads, not on the closed cart it leaves.
