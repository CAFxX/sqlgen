# Cross-package composition and pipelines

Status: implemented (branch feat/cross-package-pipelines, on top of PR #1). User documentation: DOCS.md
section 2.7 (composition) and 3.4 "Several generated packages in one pipeline".

## Problem (reproduced before the change)
Statement ids were package-local ordinals and a composed query's shape tag was built from that id. Packages
a, b, c, each with a first statement `Pick` (same parameters and shape, different SQL), produced the same tag,
so after `a.ListItems(a.PickQuery(1))` warmed the exact cache entry, `a.ListItems(b.PickQuery(1))` returned
a's rows, on the direct and the pipeline paths, prepared or not, also under concurrency.

## Design
1. **One identity, the descriptor's.** Every generated descriptor is created by
   `rt.RegisterDescriptor(engine, desc)` at package initialisation, which assigns `StmtID` from a
   process-wide counter. Cache keys (`MakeVariantKey`) and composed-query tags use it, so they are globally
   exact. Ids beyond 15 bits (keys) or 14 bits (tags) make the key or tag inexact. Those statements are looked
   up by rendered SQL and counted in `CacheStats.SQLKeyed`. No hash is treated as an identity.
2. **Opaque `runtime.Query`.** It has unexported fields only, and `rt.NewQuery(desc, in, params, expand)`
   derives the tag from `desc` and `in`. A tag therefore cannot disagree with the SQL its query renders.
3. **Typed engine.** `rt.Engine` (postgres, cockroachdb, mysql, mariadb, sqlite) fixes the dialect.
   `NewPipeline` and `RunPipelineTx` take it, so a pipeline always knows its engine. An operation whose
   descriptor was registered for another engine fails the pipeline when it is queued (`appendOp`). A query
   composed into a statement of another engine fails `Query.AppendArgs(dst, engine)`. Both errors are
   `ErrInvalidArgument`, at every depth.
4. **Views.** `WrapPipeline(p *runtime.Pipeline)` returns a typed view with no Queries, so it has no DB, no
   transaction and no cache. The generated `Pipeline` no longer embeds `*runtime.Pipeline`: it holds it in
   `p`, and exposes `Runtime()`, `If`, `Abort` and `Flush` (a view's `Flush` returns `ErrInvalidArgument`).
   A view uses the owner's cache under the same exact keys. It never uses its own package's fast slot,
   which belongs to another cache.
5. **Generator contract.** Generated code says `const _ = rt.GeneratedCodeV2` (package `runtime/rt`, see below).

## Runtime surface split (design-audit #13)
`runtime` is what an application imports; `runtime/rt` is the plumbing generated code and the wire drivers share
(statement cache, descriptors, pipeline engine, wire contract data), with a "no API promise" banner.
- The implementation lives in `rt`. `runtime` re-declares the user-facing part: errors, options and data types as
  aliases (`type CacheStats = rt.CacheStats`), and the types with behaviour (`ExecFuture`, `RowFuture[T]`,
  `SliceFuture[T]`, `IfChain[P]`, `PipelineCond`, `Pipeline`) as defined types over the `rt` ones, with forwarding
  methods for exactly what an application may call. Conversions between the two are free and generated code makes
  them at the user-visible boundary (the future a Pipeline method returns, `If`, `Runtime`, `WrapPipeline`).
- An alias carries every exported method of its target, so an SPI method on an aliased type would leak: those
  became functions of `rt` (`BindArg`, `AddResult`, `QueryShapeTag`, `AppendQueryArgs`, `QuerySQL`, `EvalCond`), and
  `PipelineCond` has unexported fields.
- Guard: generated code says `rt.GeneratedCodeV2`; code generated for the earlier contract (`runtime.GeneratedCodeV1`)
  fails to compile with `undefined: runtime.GeneratedCodeV1`.
- Tests: `TestSurfaceIsClassified` (an exported symbol, method or field added to `runtime` must be classified),
  `TestAliasTargetsExposeOnlyUserMethods`, `TestGeneratedCodeGuardLivesInRt` and `TestDocsNameRtOnlyForDriverAuthors`.
- Alternative rejected: all-aliases (no conversions) would put the methods of every user type in `rt`'s documentation
  only; an internal core package with two facades was the same shape with one more package.

## Invariants and their tests
- An exact key or tag encodes the statement id and the dynamic shape bijectively.
  Tests: `TestRegisterDescriptorIdentity`, `TestDescriptorIDBudget` and `FuzzVariantKeyAndSubqueryShapeBijectivity` (runtime);
  `internal/crosspkg` (3 packages, warm caches, alternating order, prepared on and off, concurrent, depth 1 to 3,
  pipeline).
- A Query is immutable: `TestQueryHasNoExportedFields`.
- All statements of one rendered SQL and of one pipeline have the same engine: `TestQueryAppendArgsRejectsAnotherEngine`,
  `TestPipelineRejectsAnOperationOfAnotherEngine`, `TestComposedQueryOfAnotherEngineFails` and `TestViewOfAnotherEngineFails`.
- One pipeline means one transaction, one queue order and one lifecycle: `TestOperationsOfTwoPackagesInOnePipelineTx`
  (forwarding, If/ElseIf/Else, Abort rollback), `TestForwardingFromAnotherPipelineFails` and `TestViewLifecycle`.
  On the real engines and SQLite: `integration/cross_<flavor>_test.go` (from `fixtures/cross_test.go.tmpl`):
  three packages, first-seen and warm, sequential and single-round-trip results identical, one round trip
  (two on a failing pgxwire batch: its ROLLBACK), rollback seen from another connection, collision differential.
- A view costs what the owner's handle costs: `TestPipelineAllocationBudget` (queue: own 24, view +1 for the view
  itself; with Flush: own 74, view within +2; `SQLKeyed == 0`).

## Alternatives rejected
- A hash of package path and statement name as the id would be trusted as exact.
- Keying all cross-package operations by rendered SQL (PR #1's first version) was correct but rendered and
  hashed the SQL on every operation, and no counter showed the fallback.
- A descriptor pointer in the map key is exact but cannot fit in a 64-bit child tag, so it would be a second mechanism.
- Lazy compare-and-swap ids made ids depend on first-use order, and every lookup paid an atomic load.
- A workspace mode that generates several packages in one run would couple the modules at build time.
