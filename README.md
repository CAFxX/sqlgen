# sqlgen

[![ci](https://github.com/CAFxX/sqlgen/actions/workflows/ci.yml/badge.svg)](https://github.com/CAFxX/sqlgen/actions/workflows/ci.yml) [![engines](https://github.com/CAFxX/sqlgen/actions/workflows/engines.yml/badge.svg)](https://github.com/CAFxX/sqlgen/actions/workflows/engines.yml)

`sqlgen` compiles a `sqlgen.yaml` file of annotated SQL into strongly typed, idiomatic Go code on top of
`database/sql`, backed by a small zero-reflection runtime.

What it takes off your hands: writing the argument lists and `Scan` calls, and keeping them in step with the
SQL; gluing SQL strings together for optional filters, `IN` lists, sort orders and page cursors; splitting a
large batch to fit the engine's parameter limit; retrying a transaction that lost a deadlock or serialization
conflict; and paying one network round trip per statement in a transaction whose statements you already know.
An `UPDATE` or `DELETE` whose options could take its filter away is refused when the code is generated: outside
the options it must compare a column of the table it changes with a value, unless the statement says otherwise.

```yaml
package: store
out: store_gen.go
dialect: postgres          # required: postgres | cockroachdb | mysql | mariadb | sqlite
statements:
  - name: GetItem
    kind: one
    result_type: Item
    sql: |
      SELECT id:int64, name:string, score:int64 FROM items WHERE id = :id:int64

  - name: SearchItems
    kind: many
    result_type: Item
    sql: |
      SELECT id:int64, name:string, score:int64 FROM items
      WHERE org_id = :org_id:int64          -- the tenant filter is not optional
        {?WithMinScore: AND score >= :min_score:int64}
        {?WithStatuses: AND status IN (:statuses:[]string)}
      ORDER BY id

  - name: CountItems            # one output column, no result_type: returns the int64 itself
    kind: one
    sql: SELECT COUNT(*) AS n:int64 FROM items

  - name: InsertItems           # multi-row insert: any size, chunked to fit the wire limit
    kind: exec
    sql: |
      INSERT INTO items (id, org_id, name, score)
      VALUES :items:[]NewItem(ID:int64 ASC, OrgID:int64, Name:string, Score:int64)
```

```go
//go:generate go run github.com/CAFxX/sqlgen/cmd/sqlgen -config sqlgen.yaml
q := store.New(db)
item, err := q.GetItem(ctx, 42)
rows, err := q.SearchItems(ctx, org)         // every item of the organization
rows, err = q.SearchItems(ctx, org, store.WithMinScore(10), store.WithStatuses(wanted))
for row, err := range q.SearchItemsSeq(ctx, org) { /* stream rows in O(1) memory */ }
n, err := q.CountItems(ctx)                 // (int64, error)
res, err := q.InsertItems(ctx, newItems)    // chunked automatically; an empty slice is a no-op
```

A `many` statement has two forms, `X` (a slice) and `XSeq` (an iterator: `for row, err := range q.XSeq(ctx, ...)`);
`sqlgen.AppendTo(dst, seq)` appends any iterator's rows to your slice (`dst[:0]` reuses a buffer, `nil` gives a new slice).

Typed output columns and parameters, slices (`IN (:ids:[]int64)`), multi-row tuple inserts with automatic
wire-limit-aware batching and streaming, optional `{?Name: ...}` blocks switched on by typed
options (an `UPDATE` or `DELETE` whose filter could vanish with them is refused), keyset pagination (`Seek`/`Order`),
composable sub-queries, deadlock-avoiding presorting, automatic transaction retries, and single-roundtrip
`Pipeline`/`PipelineTx` with server-side assertions, conditions on a returned row that the YAML declares (`conds:`, called as typed methods: `GetAccountWhere(fut).CanDebit(cur, amount)`) and `If`/`ElseIf`/`Else` chains: with the `pgxwire` driver on PostgreSQL,
CockroachDB or YugabyteDB, or the `mysqlwire` driver on MySQL, MariaDB or TiDB, a whole transaction (`BEGIN`, every statement,
`COMMIT`) is one network round-trip on warm connections, measured (a new pooled connection, and one idle for over a minute, cost more: DOCS.md 3.4), with `CacheStats` counters to verify it, also when a later statement uses a
value an earlier one produced (`:order_id:Arg[int64]` fed by `order.Arg()`, the id an `INSERT ... RETURNING` generated; on
`pgxwire` such a statement shape costs one describe round trip the first time it is seen). Independently generated packages share one pipeline
(`pkg.WrapPipeline(p)`; `*sqlgen.Pipeline` is the shared handle, with its own `If`, `Try` and `Abort`, for code that belongs to none of them). `Try`/`Else` blocks undo a part of a
pipeline and let the rest go on, still in one round trip on `pgxwire`, and in the one batch on `mysqlwire`, which pays one more round trip for each block it rolls back on MySQL. A two-tier adaptive statement cache
(rendered SQL, then prepared statements) keeps hot statements prepared without any caller bookkeeping.

The types, nullability and keys the SQL declares are checked against a real database by `sqlgen-verify`, which
prepares every variant a statement can render (each optional block, projection, sort and cursor) against a dev
database whose schema is applied, and turns a wrong type, a missing `*T` for a nullable column or a non-unique
keyset tie-breaker into a CI failure:

```sh
go run github.com/CAFxX/sqlgen/cmd/sqlgen-verify -config sqlgen.yaml -dsn "$DEV_DATABASE_URL"
```

**Examples:** [examples/](examples/README.md) has a ledger and a member directory that run offline
on SQLite, and a larger multi-tenant marketplace on PostgreSQL 18.

**Documentation:** [DOCS.md](DOCS.md) is the user manual and DSL cookbook; [docs/SPEC.md](docs/SPEC.md) is the
engineering specification.

## See what runs

`sqlgen.WithObserver` hands you a `Trace` of every unit of work (a call, a pipeline, a transaction): each
statement as it was sent, whether it ran prepared, its rows, where it sits among the `If` arms and `Try` blocks
around it and whether it ran or was skipped, the transaction's outcome, and the network turns it took (counted by
`pgxwire`); argument values only with `sqlgen.WithObservedArgs`. `sqlgen.TraceTo(w)` prints them as the SQL script
that was sent: every statement whole, as it was sent, under a comment saying what is known of it, the ones the server
skipped included. Take stock of an
item, or backorder it when it is short, and flag what is left, in one transaction: a `Try` that may fail with its
`Else`, and an `If` / `ElseIf` / `Else` chain that decides on the row it read, whose condition the YAML declares
(`conds:`) and whose SQL the server evaluates:

```yaml
  - name: TakeStock             # no row changes when the item has less than qty
    kind: exec
    sql: UPDATE items SET score = score - :qty:int64 WHERE id = :id:int64 AND score >= :qty:int64

  - name: SetStatus
    kind: exec
    sql: UPDATE items SET status = :status:string WHERE id = :id:int64

  - name: GetItem               # one row, with two conditions on it
    kind: one
    result_type: Item
    sql: |
      SELECT id:int64, org_id:int64, name:string, score:int64, status:string
      FROM items WHERE id = :id:int64
    conds:
      - name: SoldOut
        sql: score = 0
      - name: LowStock
        sql: score < :threshold:int64
```

```go
q := store.New(pgxwire.OpenDBConfig(cfg), sqlgen.WithObserver(sqlgen.TraceTo(os.Stderr)))
err := q.PipelineTx(ctx, nil, func(p *store.Pipeline) error {
	p.Try(func(p *store.Pipeline) {
		p.TakeStock(qty, id).AssertRows(1) // short of stock: the block is undone, its Else runs
		left := store.GetItemWhere(p.GetItem(id).AssertFound())
		p.If(left.SoldOut(), func(p *store.Pipeline) { p.SetStatus("soldout", id) }).
			ElseIf(left.LowStock(10), func(p *store.Pipeline) { p.SetStatus("restock", id) }).
			Else(func(p *store.Pipeline) { p.SetStatus("ok", id) })
	}).Else(func(p *store.Pipeline) { p.SetStatus("backordered", id) })
	return nil
})
```

Every statement is queued, and the server picks: an arm's statement carries its condition, a `Try` is a savepoint
the server rolls back to when an assertion fails. The trace says what ran. On PostgreSQL 18, once its statements
are hot (also on a connection that sat idle for over a second, where pgx's own driver would ping it first), as
`TestReadmeTraces` runs it, failing if this drifts. With 20 to take of 10 in stock, the block is rolled back (what ran
in it is marked, the rest skipped) and its `Else` runs. The statements are what the server received, whole, the
skipped ones too: a batch sends them all and the server runs the ones whose gate is closed (the condition in their
`WHERE`, the `Try`'s assertion) as no-ops, which their comments say:

<!-- trace:wire-short -->
```text
/* PipelineTx: one batch, 6 statements, 1 network turn, committed, 3.048ms */
BEGIN;
  /* store.TakeStock: Try, prepared, rolled back, error: sqlgen: pipeline assertion failed on statement "store.TakeStock", operation 0: expected 1 rows affected, got 0 */
  WITH _sqlgen_op AS (UPDATE items SET score = score - $1 WHERE id = $2 AND score >= $3 RETURNING 1), _sqlgen_chk AS (SELECT CASE WHEN COUNT(*) = 1 THEN 1 ELSE length(set_config('sqlgen.t0', 'f' || (COUNT(*))::text, true)) END AS _ok FROM _sqlgen_op) SELECT (SELECT COUNT(*) FROM _sqlgen_op) AS _cnt, (SELECT _ok FROM _sqlgen_chk) AS _a;
  /* store.GetItem: Try, skipped (gate false), prepared */
  WITH _sqlgen_op AS (SELECT id, org_id, name, score, status
  , CASE WHEN (score = 0) THEN 1 ELSE 0 END AS _sqlgen_wc1, CASE WHEN (score < $2) THEN 1 ELSE 0 END AS _sqlgen_wc2 FROM items
  WHERE id = $1), _sqlgen_chk AS (SELECT CASE WHEN LEAST(COUNT(*),1) = 1 THEN 1 ELSE length(set_config('sqlgen.t0', 'f' || (LEAST(COUNT(*),1))::text, true)) END AS _ok FROM _sqlgen_op), _sqlgen_cond AS (SELECT COUNT(*) AS _cnt, set_config('sqlgen.c1', CASE WHEN (COUNT(*) > 0 AND MIN(_sqlgen_wc1) = 1) THEN 'true' ELSE 'false' END, true) = 'true' AS _ok FROM _sqlgen_op), _sqlgen_x2 AS (SELECT COUNT(*) AS _cnt, set_config('sqlgen.c2', CASE WHEN (COUNT(*) > 0 AND MIN(_sqlgen_wc2) = 1) THEN 'true' ELSE 'false' END, true) = 'true' AS _ok FROM _sqlgen_op) SELECT _r.* FROM (SELECT 1 AS _o, (SELECT _ok FROM _sqlgen_chk) AS _a, (SELECT _ok FROM _sqlgen_cond) AS _c, (SELECT _ok FROM _sqlgen_x2) AS _x2) AS _f CROSS JOIN LATERAL (SELECT * FROM _sqlgen_op WHERE _f._o IS NOT NULL AND _f._a IS NOT NULL AND _f._c IS NOT NULL AND _f._x2 IS NOT NULL) AS _r;
  /* store.SetStatus: Try > If, skipped (gate false), prepared */
  UPDATE items SET status = $1 WHERE (current_setting('sqlgen.c1', true) = 'true') AND (id = $2);
  /* store.SetStatus: Try > ElseIf, skipped (gate false), prepared */
  UPDATE items SET status = $1 WHERE (current_setting('sqlgen.c1', true) = 'false' AND current_setting('sqlgen.c2', true) = 'true') AND (id = $2);
  /* store.SetStatus: Try > Else, skipped (gate false), prepared */
  UPDATE items SET status = $1 WHERE (current_setting('sqlgen.c1', true) = 'false' AND current_setting('sqlgen.c2', true) = 'false') AND (id = $2);
  /* store.SetStatus: Try Else, 1 row, prepared */
  UPDATE items SET status = $1 WHERE id = $2;
COMMIT;
```

With 4 to take of 10, the block stands and the chain picks its `ElseIf` (6 are left, fewer than 10). The script is
the same statements, so here are only the lines of the trace that change (the comments), as a diff: `GetItem` and
the `ElseIf` statement ran, and the `Try Else` one is skipped:

<!-- trace:wire-low -->
```diff
-  /* store.TakeStock: Try, prepared, rolled back, error: sqlgen: pipeline assertion failed on statement "store.TakeStock", operation 0: expected 1 rows affected, got 0 */
+  /* store.TakeStock: Try, 1 row, prepared */
-  /* store.GetItem: Try, skipped (gate false), prepared */
+  /* store.GetItem: Try, 1 row, prepared */
-  /* store.SetStatus: Try > ElseIf, skipped (gate false), prepared */
+  /* store.SetStatus: Try > ElseIf, 1 row, prepared */
-  /* store.SetStatus: Try Else, 1 row, prepared */
+  /* store.SetStatus: Try Else, skipped (gate false), prepared */
```

Whichever way the block and the chain go (the other arms are picked alike), the transaction takes one turn through
`pgxwire`, and six one statement at a time with `sqlgen.WithWire(sqlgen.WireOff)`:

<!-- trace:turns -->
```text
network turns          stock fits   stock short
one batch (pgxwire)    1            1
WireOff                6            6
```

`mysqlwire` sends the same transaction as one batch too, whose `Try` costs one more round trip on MySQL when it is
rolled back (MariaDB and TiDB keep to one; DOCS.md 3.4), here on MySQL 8.4:

<!-- trace:turns-mysql -->
```text
network turns          stock fits   stock short
mysqlwire, MySQL 8.4   1            2
```

All of it is atomic and runs prepared statements, without a `Prepare` call in sight. The durations above are on a
local server, and each turn adds a network round trip to them anywhere else.

## Status

Unreleased (pre-1.0). The generated API and the YAML format may still change.

## Verified engines

The CI matrix runs the whole suite against real servers with real drivers (`pgx`, `go-sql-driver/mysql`):
PostgreSQL 15 and 18, CockroachDB, YugabyteDB 2025.2, MySQL 8.4 and 9.7, MariaDB 10.11 and 12.3, TiDB 8.5, plus SQLite
(`modernc.org/sqlite`). Every engine runs the whole suite per push; a nightly workflow adds a larger-scale fuzz soak. See "Engine support" in DOCS.md for what each engine supports. The single-roundtrip pipeline path has one
driver per wire protocol, each a nested module so the main module keeps its two dependencies:
`github.com/CAFxX/sqlgen/wire/pgxwire` (PostgreSQL 15, 18, CockroachDB and YugabyteDB) and `github.com/CAFxX/sqlgen/wire/mysqlwire`
(MySQL 8.4, 9.7, MariaDB 10.11, 12.3 and TiDB; the batches run on your pool's connections, in your transaction too, while your own statements stay single statements, see DOCS.md 3.4). Both are verified to take
exactly one network turn per `PipelineTx` on a warm connection, first-seen statements included (on `pgxwire`, a statement shape whose
forwarded values or gated rows need the server's parameter types costs one describe turn the first time); every other engine and driver (SQLite,
a plain `*sql.DB`) runs the equivalent sequential path, as does any batch a wire driver declines (for example one
larger than MySQL's `max_allowed_packet`).

## Development

Every user-facing change follows [docs/DESIGN-PRINCIPLES.md](docs/DESIGN-PRINCIPLES.md) and is reviewed with
[docs/API-REVIEW-CHECKLIST.md](docs/API-REVIEW-CHECKLIST.md); remaining differences between paths and engines are
listed in DOCS "Known divergences".

```sh
make check            # gofmt, go vet (every module), fixtures and generated code up to date
make gen              # regenerate the engine fixtures (internal/integration/fixtures templates), then
                      # every generated package
make api              # rewrite the checked-in exported API of the public packages
                      # (internal/repolint/testdata/api), which make test compares with the source
make test             # hermetic tests (SQLite + mock driver): at full size with the coverage
                      # gate, and under -race
make engines-up       # start every real engine in containers (docker compose);
                      # ENGINES=postgres18,mysql84 to select
make test-engines     # integration suite + both wire drivers against all of them
                      # (same ENGINES selection)
# only the integration module (also what each CI engine job runs)
make test-integration ENGINES=postgres18
# a quick smoke subset (SMOKE_RUN in the Makefile; RUN=<regex> for any other)
make test-integration ENGINES=yugabyte SMOKE=1
# one of three shards by recorded duration, as CI runs it (internal/testshard)
make test-integration ENGINES=yugabyte SHARD=1/3
# the pgxwire driver's own tests (PostgreSQL / CockroachDB / YugabyteDB)
make test-pgxwire ENGINES=postgres18
# the mysqlwire driver's own tests (MySQL / MariaDB / TiDB); a list is gated engine by engine
make test-mysqlwire ENGINES=mysql84,mysql97
# sqlgen-verify's tests, and every configuration of the repo verified clean (+ SQLite)
make verify ENGINES=postgres18,mysql84
# generated call vs hand-written database/sql, PipelineTx wire vs sequential
make bench-engines ENGINES=postgres18
# every suite against PostgreSQL 18, the marketplace example's included, at once (as CI runs them)
make test-postgres18
make engines-down
```

Engines are named once everywhere (compose service, `ENGINES`/`SQLGEN_ENGINES`, CI matrix, `SQLGEN_<NAME>_DSN` / `_PORT`
variables): `postgres15 postgres18 cockroach yugabyte mysql84 mysql97 mariadb1011 mariadb123 tidb`, plus the in-process
`sqlite`. YugabyteDB needs about 4 GB of memory (the compose file caps it there).
Every test runs in parallel (a lint fails one that neither calls `t.Parallel` nor says why it cannot,
`//sqlgen:serial <reason>`); the integration and verify tests each work in a database of their own
(`internal/testdb`), so they can create what they like. On YugabyteDB, where DDL is slow and fails beside other
DDL in one database, the pgxwire and verify tests that use the server take turns instead. `PARALLEL=<n>` sets the
width of the engine targets (8 per engine of `ENGINES`, as a test runs its engines one after the other; 4 with
YugabyteDB, whose backends cost memory).
The per-engine fixtures (`internal/integration/{pgq,myq,mdbq,fzpg,fzmy,fzsl}/sqlgen.yaml` and their Go adapters) are rendered from
one template each by `make gen`; never edit them by hand. `SQLGEN_FUZZ_SCALE=<n>` grows every fuzz suite. The seeded
suites run with a fixed seed; `SQLGEN_FUZZ_SEED=<n>` chooses another, such as the one a failing nightly run
(`make test-fuzz-sqlite-random`, `make test-integration-random`) printed.

The real-engine suite lives in the nested module `internal/integration/`, the pipeline drivers in `wire/pgxwire/` (pgx)
and `wire/mysqlwire/` (go-sql-driver/mysql), and `sqlgen-verify` in `cmd/sqlgen-verify/` (all three drivers), so the main
module depends only on `yaml` and (for its tests) `sqlite`.

## License

[MIT](LICENSE).
