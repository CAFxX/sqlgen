<!-- throwaway docs-only CI check -->
# `sqlgen` — Complete Production Architecture, Ergonomics & Verification Specification (`SPEC.md`)

Note: the spec comes from the spec workshop on https://share.gemini.google/Nm8OXGBJD6LD

The design rules every change is held to are [docs/DESIGN-PRINCIPLES.md](DESIGN-PRINCIPLES.md) and the review checklist [docs/API-REVIEW-CHECKLIST.md](API-REVIEW-CHECKLIST.md); where they and this history disagree, they win. The user contract is DOCS.md, whose section "Known divergences" lists every remaining difference between paths and engines.

## 1. System Overview & The Ten Non-Negotiable Architectural Laws

`sqlgen` is a production-grade Go SQL code generator and zero-reflection runtime library that compiles a declarative YAML configuration (`sqlgen.yaml`) containing annotated SQL statements into strongly-typed, idiomatic Go code backed by `database/sql`.

### 1.1. The Ten Core Invariants

1. **The Single-`strings.Builder` Law & Provable Upper-Bound Pre-Sizing**:
   - **Standalone Statement Execution**: Rendering any SQL statement at runtime—regardless of how many nested `sqlgen.Query` CTEs, `{?Name: ...}` conditional blocks, `SelectCols` bitmasks, `Seek`/`Order` clauses, or multi-row `VALUES` tuples it contains—MUST instantiate **at most one `strings.Builder`** (`0` on a Tier-1 or Tier-2 cache hit; `1` on a cache miss).
   - **Provable Upper-Bound Pre-Sizing (`estimateOpBytes`)**: Before streaming SQL into a `strings.Builder`, `b.Grow(estimateOpBytes(...))` MUST be called where `estimateOpBytes` is a guaranteed mathematical upper bound (`estimateOpBytes >= len(renderedSQL)`). Reallocating a `strings.Builder`'s internal `[]byte` slice mid-render is a specification violation.
   - **Pipeline / `PipelineTx` Execution**: Rendering an entire $M$-statement `Pipeline` or `PipelineTx`—including all `AssertRows` CTE guards (`_sqlgen_chk`), `If/Then/Else` condition producers (`_sqlgen_cond`), and inline branch guards—MUST instantiate **at most one `strings.Builder` for the entire batch**. All uncached or decorated operations stream sequentially into that single builder, `master := b.String()` is called **once** after all operations are written, and each `ops[i].SQL` is assigned via zero-allocation string slicing `master[span.start:span.end]`.
   - **Zero String Formatting in Combinators or Helpers**: Constructing curried `sqlgen.Query` values, `Order` specifications, or `PipelineCond` boolean AST trees (`.RowsEq(1).And(...)`) MUST NEVER call `fmt.Sprintf`, `strings.Join`, `+` string concatenation, or instantiate `strings.Builder`. All integer formatting (`$1`, `COUNT(*) = N`, `'sqlgen.cN'`) MUST use stack-allocated `[20]byte` buffers with `strconv.AppendInt`.
2. **Zero-Closure Cache Resolution & Zero-Reflection Execution**:
   - Zero `reflect` usage anywhere in the runtime packages or generated code.
   - `StmtCache` methods (`Resolve`, `Exec`, `Query`, `QueryRow`) MUST accept `(dialect Dialect, desc *QueryDescriptor, in *RenderInput)` rather than a `func() string` closure so local variables never escape to the heap on cache hits.
   - Flattened `[]any` query arguments MUST use pooled `*[]any` slice pointers (`acquireArgs`, `AcquireArgsCap`, `ReleaseArgs`) cleared via `clear(s)` before returning to `sync.Pool`.
   - Dynamic column scanning MUST bind field pointers into a stack-allocated `[NumCols]any` buffer once *before* `for rows.Next()`, zeroing the target struct in-place (`item = RowType{}`) on each iteration.
3. **100% `database/sql` Compatibility**:
   - Works seamlessly with `*sql.DB` (implicit transactions) and `*sql.Tx` (explicit transactions via `q.WithTx(tx)` and `q.InTx(...)`) across PostgreSQL, CockroachDB, YugabyteDB, SQLite, MySQL, MariaDB and TiDB, including when `db.SetMaxOpenConns(1)`.
4. **Everything-in-SQL Typed DSL**:
   - Output columns (`col:GoType`), input parameters (`:Param:GoType`), 1D slices (`:IDs:[]int64`), multi-row tuple slices (`:Rows:[]Patch(ID:int64, ...)`), deadlock-prevention sort modifiers (`ASC`/`DESC`), conditional blocks (`{?Name: ...}`), keyset pagination (`:Seek:sqlgen.Seek` and `:Order:sqlgen.Order(...)`), and composable subqueries (`:Sub:sqlgen.Query`) are expressed inline in the SQL string. Every parameter starts with a colon; there is no other spelling, and no out-of-line `params:` / `columns:` lists.
5. **16-Shard Two-Tier Adaptive Statement Cache (W-TinyLFU + SLRU)**:
   - **Tier 1 (Partially Prepared / Staged SQL)**: Stores pre-rendered `sqlStr` strings in memory (`MaxSQLVariants`, `MaxPartialBytes`) using Segmented LRU (20% Probation, 80% Protected), W-TinyLFU admission filtering (via a 2 KB 4-bit Count-Min Sketch per shard), and in-place `cacheEntry` struct recycling.
   - **Tier 2 (Fully Prepared `*sql.Stmt`)**: Stores reference-counted `ManagedStmt` handles (`MaxPreparedStmts`). Variants promote from Tier 1 to Tier 2 (using singleflight coordination via `entry.preparing`) when their decayed TinyLFU frequency reaches `PromoteThreshold` and beats the Tier-2 victim, and demote back to Tier 1 Protected (closing `*sql.Stmt` when `refs == 0` while keeping `sqlStr` warm) when superseded.
6. **Dual Resultset Consumption (Slice & Streaming)**:
   - Every `kind: many` query generates exactly `<Name>` (slice, `nil` when there are no rows) and `<Name>Seq` (lazy `iter.Seq2[Row, error]` iterator). The other consumption styles are range-over-func (`for row, err := range q.<Name>Seq(...)`) and the generic helper `sqlgen.AppendTo(dst, seq)` (reuses the caller's slice capacity, `sqlgen.AppendTo(nil, seq)` gathers into a new slice; on error returns `dst` exactly as passed; a nil `seq` is `ErrNilArgument`); it allocates nothing beyond the appended elements.
7. **Arity-Scaled Chunking, Heavy-Hitter Promotion & Iterator Streaming Writes**:
   - A statement with exactly one top-level collection parameter is chunked by its plain method `<Name>` (and `<Name>Seq` for `kind: many`); no generated name carries a `Batch` suffix. More than one chunk runs in an implicit transaction unless the caller's `*Queries` is already bound to one.
   - Per-statement row ceiling $N_{\text{chunk\_max}} \in [1, 65{,}535]$ computed from scalar count $S$, tuple arity $F$, the engine's parameter limit (`65,535`; SQLite's `32,766`), and `WithMaxBatchParams` (default `16,384`).
   - A collection of $N \le N_{\text{chunk\_max}}$ rows is always ONE statement of exactly $N$ rows (no implicit transaction, one round trip, statement-level atomicity), on the first call with a size and on every later call. Only $N > N_{\text{chunk\_max}}$ is chunked: full-limit chunks, the remainder last as one exact chunk. A size that recurs (`>= promoteThreshold`) is promoted to a dedicated Tier-2 `*sql.Stmt`; a one-off size stays a Tier-1 SQL string under the admission filter.
   - Decomposable one-collection statements (tuple slice or 1D slice) also generate `<Name>Stream` (and, for `kind: many`, `<Name>StreamSeq`) accepting `iter.Seq2[Elem, error]` (the tuple struct or the slice's element type) for $O(1)$-memory streaming.
8. **Deadlock-Prevention Global Presorting (`ASC` / `DESC`)**:
   - Slices and tuple-slices with `ASC`/`DESC` modifiers run an $O(N)$ `isSorted` check first (0 allocs). If unsorted, they sort a pooled `*[]int` index permutation (`AcquireIndices`) globally **before** chunk slicing—never mutating the caller's slice and guaranteeing that the *bound parameters* are globally monotonic across all chunks. Monotonic **lock acquisition** follows only where the engine processes keys in bound order (multi-row `INSERT`/upsert `VALUES`); for `UPDATE`/`DELETE ... WHERE col IN (...)` the engine's plan decides the order rows are visited, locked and returned (PostgreSQL scans an `IN` list in ascending index order, so `DESC` has no effect there).
9. **Single-Roundtrip `Pipeline` & `PipelineTx` with Server-Side Bail-Out & `If/Then/Else`**:
   - Flushes `[BEGIN + Q1..Qn + COMMIT + Sync]` in **1 network round-trip** on connections implementing `wire.TxPipeliner` (`PipelineTx` and a standalone `Pipeline.Flush`), and `[Q1..Qn + Sync]` in 1 round-trip inside a caller-owned `*sql.Tx` on connections implementing `wire.Pipeliner` (via `WrapConnector`). The shipped driver is the nested module `pgxwire` (pgx `ExecBatch` with `QueryExecModeExec` semantics, so first-seen statements need no describe round-trip, except those whose batch form needs the server's parameter types: forwarded values and gated multi-row `INSERT`s cost one describe round-trip the first time a statement shape is seen, counted in `CacheStats.WireDescribes`); it is verified on PostgreSQL 15/18 and CockroachDB by counting real network turns (`internal/integration/wire_roundtrip_test.go`). The second shipped driver is the nested module `mysqlwire` (go-sql-driver/mysql, `multiStatements`): the same contract on MySQL 8.4/9.7 and MariaDB 10.11/12.3, where one operation renders as a statement SEQUENCE over session user variables instead of one CTE statement (the "wire flavor", see §6.1 and "Wire flavors" below), verified by counting real network turns (`internal/integration/wire_my_roundtrip_test.go`). A wire pipeliner may refuse a batch BEFORE sending anything by returning `genrt.ErrWireNotApplicable` (packet limit, argument it cannot inline, failed capability probe); the runtime then runs that pipeline sequentially and counts it in `SequentialPipelines`. Everything else falls back automatically to sequential Tier-2 prepared statements, and `CacheStats.WirePipelines` / `SequentialPipelines` report which path ran.
   - Supports `.AssertRows(n)`, `.AssertFound()`, and `p.If(cond, fn).ElseIf(cond, fn).Else(fn)` chains with `p.Abort(err)`.
10. **Automatic Transaction Retries (`TxRetryPolicy`)**:
    - `InTx` and `PipelineTx` retry with exponential backoff and full jitter (`math/rand/v2`) on deterministic transient deadlocks and serialization failures (`40P01`, `40001`, `55P03`, MySQL `1213`/`1205`, TiDB `9007`/`8022`, SQLite `SQLITE_BUSY`/`SQLITE_LOCKED`), while never retrying ambiguous network disconnects (`driver.ErrBadConn`, `io.EOF`, `net.Error`) during `Commit`.

---

## 2. Repository Structure & Module Layout

Target Go version: **Go 1.27+** (matches `go.mod`)

```text
.
├── go.mod
├── DOCS.md                             # Complete, freestanding user documentation & cookbook
├── docs/SPEC.md                        # This specification
├── sqlgen.go, handle.go, futures.go,   # Package sqlgen: the whole user API
│   seq.go
├── genrt/                              # What generated code imports (no API promise)
│   ├── model.go                        # Shared data model: QueryDescriptor, PipelineOp, PipelineCond and their parts
│   ├── runtime.go                      # Pools, VariantKey, Order/Seek, errors, descriptor registration, Query
│   ├── sql_stream.go                   # Single-strings.Builder SQL renderer (BuildComposedSQL, renderPipelineBatch)
│   ├── cache.go                        # 16-shard Two-Tier StmtCache: options, lookup, Query/Exec, stats
│   ├── cache_policy.go                 # W-TinyLFU + SLRU admission, promotion and eviction
│   ├── cache_batch.go                  # Batch row limits and chunk-size planning
│   ├── tx_stmt_cache.go                # ManagedStmt, TxStmtCache
│   ├── pipeline.go                     # Pipeline and its state
│   ├── queue.go, future.go,            # Queueing, futures, If/Then/Else, conditions
│   │   if_chain.go, cond.go
│   ├── exec.go, flush.go               # Executor and row scanning; flush strategies
│   ├── conn.go, wire_errors.go         # WrapConnector and the wire driver seam; error translation
│   ├── tx_retry.go                     # PipelineTx, InTx options, TxRetryPolicy
│   └── runtime_test.go                 # AST audit, mockdriver faults, PBT, fuzzing, concurrency & benchmark tests
├── wire/
│   ├── wire.go                         # Driver SPI interfaces (Pipeliner, TxPipeliner, Flavored) and RowsFromDriverRows; imported only by wire drivers
│   ├── pgxwire/                        # NESTED MODULE (pgx/v5): single-round-trip wire.Pipeliner / wire.TxPipeliner for PostgreSQL, CockroachDB & YugabyteDB
│   │   ├── pgxwire.go                  # OpenDB / OpenDBConfig / Connector (pool and ping defaults), ExecPipeline / ExecTxPipeline: builds a batch (QueryExecModeExec semantics)
│   │   ├── liveness.go                 # the check of a reused connection: a non-blocking socket peek (liveness_unix.go), a ping only after DefaultPingAfterIdle
│   │   ├── batch.go                    # batchBuilder: every batch is sent in one write in pgconn's pipeline mode, one Sync per segment; the one place that chooses a statement's messages
│   │   ├── try.go                      # Try blocks (genrt.WireTry) lowered into the batch's statements and segments
│   │   ├── args.go                     # argument resolution for typeless placeholders: time.Time keeps its offset, []byte -> raw binary, [16]byte -> uuid text, map/struct -> JSON, Valuers resolved (DOCS.md 3.4)
│   │   ├── named.go                    # hot statements prepared in-band: named, parsed once per connection inside the write that runs them
│   │   ├── sequential.go               # a statement sqlgen runs on its own goes out in-band, without database/sql's second turn
│   │   ├── describe.go                 # DescribeParams and the user-type OIDs of the connection
│   │   ├── rows.go                     # text-format results -> database/sql driver values
│   │   ├── settings.go                 # session settings under which a batch that returns rows is read exactly
│   │   └── *_test.go                   # engine tests (skipped without SQLGEN_*_DSN)
│   └── mysqlwire/                      # NESTED MODULE (go-sql-driver/mysql): single-round-trip wire.TxPipeliner for MySQL, MariaDB & TiDB (WireFlavorMySQL)
│       ├── mysqlwire.go                # OpenDB / Connector (pool default; pooled conns negotiate multi-statements; caller text that could stack runs through the prepared protocol: stacks), conn.ExecTxPipeline (own tx) and ExecPipeline / ExecPipelineAfter (the caller's tx), one QueryContext of the multi-statement text each, capability probe, max_allowed_packet check, failure recovery turn, lose (close the conn when an in-tx outcome is unknown)
│       └── *_test.go                   # engine tests (skipped without SQLGEN_*_DSN) and hermetic fake-connection tests
├── cmd/
│   ├── sqlgen/
│   │   ├── main.go                     # CLI binary (-config, -out, -stdout, -check, -version)
│   │   └── main_test.go                # CLI exit-code, drift-check, and stderr diagnostic tests
│   └── sqlgen-verify/                  # NESTED MODULE: checks configurations against a database
│       └── verify/                     # its library
├── internal/gen/                       # The generator
│   ├── generator.go                    # YAML parser, lexical SQL scanner, validator, single-buffer Go emitter
│   ├── options.go                      # Functional options of the optional blocks
│   ├── unfiltered.go                   # Generate-time guard against unfiltered writes
│   └── generator_test.go               # Compilation matrix, parser fuzzing, PBT pagination, and SQLite e2e tests
├── internal/integration/               # NESTED MODULE: real-engine suite incl. wire-vs-sequential differential, network-turn counts, failure/concurrency tests
├── internal/repolint/                  # Checks over the repository itself (CI budgets, docs, test rules, public API)
├── internal/testfixtures/              # Regression fixtures with their hand-written code, tests and benchmarks
│   ├── clearing/                       # sqlgen.yaml, exchange_gen.go, engine.go
│   └── inventory/                      # sqlgen.yaml, inventory_gen.go, worker.go
└── examples/                           # Clean-room dogfooding applications built strictly from DOCS.md (README.md indexes them)
    ├── ledger/                         # sqlgen.yaml, ledger_gen.go, schema.sql, ledger.go, *_test.go
    ├── directory/                      # sqlgen.yaml, directory_gen.go, schema.sql, directory.go, example_test.go
    └── marketplace/                    # NESTED MODULE (PostgreSQL 18): several modules composing queries and transactions
```

External dependencies in `go.mod`:
- `go.yaml.in/yaml/v3`
- `modernc.org/sqlite` (test-only dependency)

The root module depends on nothing else. `wire/pgxwire/` (module `github.com/CAFxX/sqlgen/wire/pgxwire`, requires `pgx/v5` and `sqlgen`), `wire/mysqlwire/` (module `github.com/CAFxX/sqlgen/wire/mysqlwire`, requires `go-sql-driver/mysql` and `sqlgen`) and `internal/integration/` are separate modules, each with `replace github.com/CAFxX/sqlgen => ../../`, so pgx and the database drivers never enter the root module's dependency graph.

---

## 3. YAML Configuration Schema (`sqlgen.yaml`) & CLI Contract (`cmd/sqlgen`)

### 3.1. Configuration Types (`generator.go`)
```go
type QueryKind string

const (
	KindExec     QueryKind = "exec"
	KindOne      QueryKind = "one"
	KindMany     QueryKind = "many"
	KindSubquery QueryKind = "subquery"
)

type StatementSpec struct {
	Name       string    `yaml:"name"`
	Kind       QueryKind `yaml:"kind"`
	ResultType string    `yaml:"result_type"`
	Args       string    `yaml:"args"` // "" or "auto" | "positional" | "struct"
	AllowUnfiltered bool `yaml:"allow_unfiltered"` // accept a write whose filter can vanish with the options
	ScalarFunctions []string `yaml:"scalar_functions"` // select-list functions declared not to be aggregates (section on Decomposable)
	Doc        string    `yaml:"doc"`  // free text: the Go doc comment of the statement's generated methods
	SQL        string    `yaml:"sql"`
	Conds      []CondSpec `yaml:"conds"` // kind one | many: named conditions on the returned row(s) (see "Conditions" below)
}

type CondSpec struct {
	Name string `yaml:"name"` // exported Go identifier, unique in the statement
	Doc  string `yaml:"doc"`  // free text: the Go doc comment of the generated method
	SQL  string `yaml:"sql"`  // one boolean expression, in the scope of the statement's output column list
}

type Config struct {
	PackageName  string          `yaml:"package"`
	Out          string          `yaml:"out"`
	ExtraImports []string        `yaml:"extra_imports"`
	Dialect      string          `yaml:"dialect"`
	Statements   []StatementSpec `yaml:"statements"`
}

// `dialect` is REQUIRED and is exactly one of the five names below (parseDialect). There are no aliases and
// no case folding; a missing or unknown value fails with
//   <where>: dialect is required; set dialect: to one of postgres, cockroachdb, mysql, mariadb, sqlite
//   <where>: unsupported dialect "<v>" (valid dialects: postgres, cockroachdb, mysql, mariadb, sqlite)
// The name alone decides the placeholder style (engineStyle: `$N` for postgres and cockroachdb, `?` for mysql,
// mariadb and sqlite) and the engine-specific diagnostics (mysql rejects RETURNING; mariadb allows it).
// Generated code carries only the style, as `const sqlDialect = genrt.DialectDollar | genrt.DialectQuestion`.
```

### 3.2. Strict YAML Unmarshaling & Import Resolution Rules
1. `ParseYAML(data []byte) (Config, error)` MUST use `dec := yaml.NewDecoder(bytes.NewReader(data))` with `dec.KnownFields(true)`. Empty input (`io.EOF`), trailing YAML documents after the first document, or any key not in `Config` / `StatementSpec` (in particular the removed `version`, `runtime_import`, `params` and `columns`) MUST return an error. `ParseYAMLFile(path)` reads and parses the same way.
1a. **Error locations (`errors.go`).** Every error about a configuration is `<file>:<line>: <message>` for a file, `sqlgen: line <line>: <message>` for bytes, `sqlgen: <message>` for a `Config` built in Go. The line is the offending key's (merge keys and aliases followed), else the statement's `name:`; messages about a statement start with `statement `. `compileStatement` and `generate` mark errors with `at(err, key...)` / `inStatement(i, err)`; `Generate` resolves them against the parsed document, finding statements by name. yaml.v3's errors are rewritten: no Go type names (`yamlNames` covers every type of `Config`), unknown keys with a suggestion, and the parser's 0-based line numbers corrected.
2. Output columns and parameters are declared only inline in the SQL (section 4); `generator.go` has no `ColumnSpec` / `ParamSpec` types and no custom `UnmarshalYAML`.
3. **Strict Unused-Import Prevention (`resolveImports`)**:
   - `context` and `database/sql` are imported when at least one non-`subquery` statement exists (or in `Queries` methods).
   - `sync` is imported ONLY if at least one statement emits a `<tupleStruct>ChunkPool` (`CanStream == true`).
   - `sync/atomic` is imported ONLY if at least one statement emits a static `Fast` atomic pointer slot (`DynamicSlots == 0 && Kind != KindSubquery`).
   - `iter` is imported ONLY if at least one statement has `Kind == KindMany` or `CanStream == true`.
   - `slices` is imported ONLY if at least one 1D slice parameter or tuple field has `HasSort == true`.
   - Standard library packages (`time`, `encoding/json`, `math/big`, `net/netip`, `net/url`, `database/sql/driver`) are auto-imported ONLY when their package selector (`time.`, `json.`, etc.) appears in a parameter, tuple field, or output column type.
4. `GenerateFromYAMLFile` (the single file-level entry point; `cmd/sqlgen` calls it) MUST write the formatted output file atomically through `WriteFileAtomic`: a same-directory temporary file (mode `0666` filtered by the umask, or the existing file's permission bits), `Sync()`, `Close()` and `os.Rename`, removing the temp file on any error.

### 3.3. CLI Binary Contract (`cmd/sqlgen/main.go`)
`cmd/sqlgen` MUST expose a testable `run(args []string, stdout, stderr io.Writer) int` function called by `main()`:
- **Flags**:
  - `-config <path>`: Path to YAML configuration file (default `"sqlgen.yaml"`). It is the only way to name the configuration: a positional argument is rejected with exit code `2`.
  - `-out <path>`: Overrides the `out` path in `sqlgen.yaml`.
  - `-stdout`: Writes generated Go code to `stdout` instead of disk.
  - `-check`: CI verification mode. Generates the Go code in memory and compares it byte-for-byte against the existing output file on disk without modifying disk files. If the file is missing or differs, prints an actionable diff/drift message to `stderr` and exits with code `2`.
  - `-version`: Prints `sqlgen <version>\n` to `stdout` and exits with code `0`, where `<version>` is the main module version from `runtime/debug.ReadBuildInfo` (for example `v0.3.1`), or `(devel)` when it is empty or no build information is available.
- **Exit Codes**:
  - `0`: Success.
  - `1`: Configuration, file I/O, SQL parsing, or validation error.
  - `2`: Invalid CLI flag usage or `-check` drift detected.
- **Output Safety**: The output file is written atomically (same-directory temporary file, `fsync`, rename). A symbolic link at the output path is followed (the link is preserved); an existing output keeps its permission bits and a new one gets `0666` filtered by the umask. The generator MUST refuse (exit `1`) to overwrite the configuration file, or any non-empty file that does not begin with `// Code generated by sqlgen.`, and MUST reject an output path containing a backslash when the path separator is `/`. A relative `-out` is relative to the working directory; a relative `out:` is relative to the configuration file.

---

## 4. Formal SQL DSL Grammar & Lexical Scanner (`generator.go`)

### 4.1. Protected Lexical Contexts (Copied Verbatim)
Every lexical analysis of SQL text in the generator (the statement scanner `scanSpan`, optional-block and parenthesis matching, tuple templates, conditions, chunk decomposition, WITH hoisting, sort keys, positional references, unresolved parameters, gated VALUES) goes through ONE dialect-aware tokenizer, `sqlLexer` (`sqllex.go`), which reads comments, string literals and quoted identifiers exactly as the target server does; no other code may skip quotes or comments by hand. In `scanSpan`, before recognizing any `sqlgen` annotation or keyword, the scanner copies the token `sqlLexer.token` finds verbatim into the current SQL segment (a line comment that ends the text is ended with a line break, so that nothing the runtime appends lands in it):
1. **Comments**: `--` to the end of the line (on MySQL/MariaDB/TiDB only before a blank or a control character, or at the end of the text; PostgreSQL also ends it at `\r`); `#` to the end of the line on MySQL/MariaDB/TiDB; `/* */` block comments, nested on PostgreSQL/CockroachDB. A MySQL-family executable comment or hint (`/*!`, `/*M!`, `/*T!`, `/*+`) is a comment whose body MUST NOT hold a quote, a backslash, a comment or a parameter (`?`, `:name`, `:1`): some servers run it, others skip it.
2. **String literals**: `'...'` with `''`; on MySQL/MariaDB/TiDB also `"..."`, and a backslash escapes the next byte; on PostgreSQL `E'...'` (an `E` that is a word of its own) has backslash escapes; PostgreSQL dollar quotes `$tag$...$tag$` (tag: letters, digits, `_`, non-ASCII bytes, not starting with a digit; not inside a word; one glued to a number is an error).
3. **Quoted identifiers**: `"..."` (PostgreSQL, SQLite) and `` `...` `` with doubling; `[...]` on SQLite.
4. **Fail closed**: a token whose end depends on server settings is a compile-time error that says how to rewrite it: a MySQL `'...'`/`"..."` that ends elsewhere with `NO_BACKSLASH_ESCAPES` / `ANSI_QUOTES`, a PostgreSQL standard `'...'` that ends elsewhere with `standard_conforming_strings=off`. So is a token that engines of one dialect read differently: a PostgreSQL-family line comment holding a lone carriage return (CockroachDB runs it to the line feed), a MySQL `--` before a control character other than a tab or a line break (an operator on TiDB), a dollar quote glued to a number or to a word longer than 64 characters. Unclosed tokens are compile-time errors.
5. **Hand-written placeholders** outside tokens are errors: `$N` (PostgreSQL family), `?` (MySQL family, SQLite), and on SQLite `@name`, `#name`, `$name`, `:N`.
6. **Render check** (`lexcheck.go`): after compiling, the generator renders the statement as the runtime does (every optional block off, on, and each one flipped; collections of two; the conditions' columns; seek) with a placeholder appended after it, and reads it back with `sqlLexer`: the placeholders the server reads MUST be exactly the ones the renderer wrote, and on the MySQL family none may touch a quote, a backslash or an `@` (an inlined literal would join them).
7. **Square-Bracketed Expressions** (not SQLite): `[` through matching `]`, tracked via `bracketDepth` (e.g., PostgreSQL array slice `arr[1:3]`). Unclosed `[` (`bracketDepth != 0` at end of span) MUST return a compile-time error.
8. **Two-Character Colon Operators**: `::` (PostgreSQL typecast) and `:=` (assignment) consumed atomically (2 bytes).

### 4.2. Formal EBNF Grammar (Outside Protected Contexts)
```ebnf
sql_statement      = { top_level_element } ;
top_level_element  = protected_token | conditional_block | annotated_token | raw_sql_char ;

conditional_block  = "{?" , identifier , ":" , { inner_element } , "}" ;     (* an exported Go identifier: the option constructor *)
inner_element      = protected_token | annotated_token | raw_sql_char ;

annotated_token    = tuple_slice_param
                   | order_directive
                   | seek_directive
                   | query_param
                   | param_decl
                   | param_ref
                   | output_column ;

tuple_slice_param  = ":" , identifier , ":" , "[]" , go_ident , "(" , tuple_body , ")" ;
tuple_body         = { protected_token | tuple_field | "(" , tuple_body , ")" | raw_sql_char } ;
tuple_field        = identifier , ":" , scalar_go_type , [ typecast_suffix ] , [ sort_dir ] ;
typecast_suffix    = "::" , identifier , [ "(" , { digit | "," | " " } , ")" ] ;

order_directive    = ":" , identifier , ":" , "sqlgen.Order" , "(" , order_col_list , ")" ;
order_col_list     = sql_col_ref , { "," , sql_col_ref } ;
sql_col_ref        = [ identifier , "." ] , identifier ;

seek_directive     = ":" , identifier , ":" , "sqlgen.Seek" ;
query_param        = ":" , identifier , ":" , "sqlgen.Query" ;
param_decl         = ":" , identifier , ":" , go_type , [ sort_dir ] ;          (* scalar ":name:T", slice ":name:[]T" [ASC|DESC] *)
param_ref          = ":" , identifier , [ sort_dir ] ;                          (* repeat of an earlier declaration *)
output_column      = identifier , ":" , go_type ;                               (* only at the end of a top-level SELECT / RETURNING item *)

sort_dir           = ( "ASC" | "asc" | "DESC" | "desc" ) ;
identifier         = ( letter | "_" ) , { letter | digit | "_" } ;
go_ident           = identifier ;
go_type            = { "[]" | "*" } , [ identifier , "." ] , identifier ;
scalar_go_type     = [ "[]" | "*" ] , [ identifier , "." ] , identifier ;
```

### 4.3. Context-Sensitive Disambiguation (`SELECT` / `RETURNING` vs. Input Parameter)
1. **Projection & Statement Verb State Tracking**:
   At `parenDepth == 0 && bracketDepth == 0`, when scanning an unquoted SQL word `W` (no leading `:`, not followed by `:`):
   - Track the primary statement verb `stmtVerb` (`VerbSelect`, `VerbInsert`, `VerbUpdate`, `VerbDelete`, `VerbOther`): the statement's first top-level word decides it, after a leading `WITH` list (its CTE names, `AS`, `RECURSIVE`, `[NOT] MATERIALIZED`; the CTE bodies are inside `parenDepth >= 1`): `select`, `insert`, `update` or `delete` sets `stmtVerb`; any other word (`replace`, `merge`, `upsert`, `create`, `explain`, ...; a `replace` / `merge` / `upsert` in the `WITH` list followed by `(` or `as` is a CTE name) leaves it `VerbOther`, and later keywords (`WHEN MATCHED THEN UPDATE`, `CREATE TABLE ... AS SELECT`) do not change it. A word after `.`, `@` or `$` (`t.limit`, `@order`, `a$where`) is a name, never a clause keyword.
   - A `;` outside literals and comments (inside a MySQL executable comment `/*! ... */` too) is a generate-time error: a statement is one SQL statement.
   - If `lower(W) == "select"` and `stmtVerb == VerbSelect` and `!seenMainSel`: set `inProjection = true`, `seenMainSel = true`. *(Crucial: if `stmtVerb` is `VerbInsert`, e.g., `INSERT INTO t SELECT ... RETURNING ...`, `SELECT` MUST NOT set `inProjection = true`; only `RETURNING` is the output projection of an `INSERT`/`UPDATE`/`DELETE`.)*
   - If `lower(W) == "returning"`: set `inProjection = true`, `hasReturning = true`.
   - If `inProjection == true` and `lower(W)` is in the **Projection Terminator Set** `{"from", "into", "where", "group", "having", "window", "order", "limit", "offset", "fetch", "for", "union", "intersect", "except"}`: set `inProjection = false`.
2. **Classification Rule**:
   There is exactly one spelling per concept, so classification is by the leading colon:
   - A token that starts with `:` is a **parameter**: `:name:Type` declares one (a `[]T` type other than `[]byte` is a slice and may be followed by `ASC` / `DESC`; `*T` is nullable), `:name:[]Struct(...)` a tuple slice, `:name:sqlgen.Order(...)` / `:name:sqlgen.Seek` / `:name:sqlgen.Query` the directives, and a bare `:name` repeats a parameter declared earlier in the statement (an undeclared `:name` is an error: declare the type at the first use). Referencing a non-scalar, non-slice parameter again is an error.
   - A token without a leading `:` followed by `:Type` is an **Output Column** if and only if `inProjection == true`, `parenDepth == 0`, `bracketDepth == 0` and **`isEndOfProjectionItem(span, pos)` returns `true`**:
     Starting at `pos`, loop to skip whitespace, `--` comments, `/*...*/` comments, and **any `{?Name: ...}` conditional blocks** (scanning balanced `{...}` while respecting `'...'` strings). After skipping those, return `true` if and only if `i >= len(span)`, `span[i] == ','`, or `span[i]` starts an unannotated identifier word `W` whose lowercase form is in the **Projection Terminator Set**.
   - Any other colon-less `name:Type` is a generate-time error that names the token and the corrected spelling (`:name:Type`).
   - The name of an annotated token is an ASCII identifier (it becomes a Go name). A colon annotation after a name with a non-ASCII byte or after a quoted identifier, and a parameter name that runs on into non-ASCII bytes, are generate-time errors naming the whole name (never read as its ASCII part, or as the parameter after the colon).
   - Parameters are keyed by `paramKey` (their words, case and separators aside), which is their Go name: a second spelling of a declared key (`:userId` after `:user_id`) is a generate-time error naming both (`declaredParam`).
   - The retired spellings are errors too: `name...` / `Type...` slices (declare `:name:[]Type`), the `runtime.` and bare `Query` / `Seek` / `Order` directive prefixes (only `sqlgen.Order`, `sqlgen.Seek`, `sqlgen.Query` exist), and YAML `params:` / `columns:`.

### 4.4. Unconditional `SlotSelectCols` Splicing (Single-Pass Safe)
Whenever a statement has `len(UncondCols) > 1` (inline output columns in `SELECT` or `RETURNING`), **regardless of the argument style (`StructArgs`), which is decided after `SELECT` scanning**:
1. Each unconditional output column records its full trimmed SQL projection expression in `QueryDescriptor.SelectColExprs` (e.g., `"u.id"`, `"COALESCE(o.display_name, o.slug) AS org_name"`).
2. In the top-level `QueryDescriptor`, the entire span of unconditional column expressions (from after the `SELECT ` / `RETURNING ` whitespace to the end of the last unconditional column) is replaced by a single `SlotSelectCols` slot in `QueryDescriptor.Slots`.
3. Any conditional output columns (`{?WithOrg: , o.name AS org_name:string}`) remain as `SlotOptBlock` occurrences immediately following `SlotSelectCols`.
4. When no columns are selected (`p.SelectCols & ColsAll` is `0` or every column; the canonical value is `0`, in both argument styles), `in.ColMask` is `0`, which `SlotSelectCols` renders as all unconditional columns (`effectiveMask = validMask`). When `DynamicSlots == 0`, `StaticSQL` also expands `SlotSelectCols` with `ColMask == 0`. This guarantees that discovering a `{?Name: ...}` block later in `WHERE` never invalidates the already-scanned `SELECT` clause.
5. In a statement with `sqlgen.Order`, a non-zero mask is OR-ed with the bits of every `Order(...)` column before the "all columns" canonicalisation (`compute<Name>Key`): the sort/cursor columns are always selected, since `<Name>SeekAfter(row, order)` reads them.

### 4.5. Inline Branch-Guard Slots (`SlotBranchGuard*` & `SlotInsertValues*`)
To allow any statement inside a pipelined `p.If(...)` branch to be gated on the server in a **single streaming pass** with **one `strings.Builder`** across both PostgreSQL and SQLite:
1. **`SELECT` Statements (`desc.StmtVerb == VerbSelect`)**:
   - Handled directly in `streamOpSQL`: when `len(in.BranchGates) > 0`, `streamOpSQL` writes `"SELECT * FROM ("` before streaming `desc` and writes `") AS _sqlgen_if WHERE "` + `<branch_gates>` after streaming `desc`.
   - Ordered statements (`desc.TopOrderBy`), PostgreSQL flavor: the derived table `_sqlgen_if` and the guard CTE `_sqlgen_op` (an assertion, a recorded condition / leaf / forwarded value) do not keep the statement's `ORDER BY`. At its `SlotColPreds` (after the `_sqlgen_wc<k>` columns) the statement also writes `", <SortKeys[j]> AS _sqlgen_k<j>"` for every key, and the outermost wrapper ends with `" ORDER BY <alias>._sqlgen_k<j> <SortKeyMods[j]>, ..."` (alias `_sqlgen_if` or `_r`); for an `ORDER BY` that is one `sqlgen.Order` directive (`SortKeyMods` empty) the keys are the `OrderCols` expressions and the wrapper's items and directions follow `expandOrder(in.OrderSpec)`. The statement keeps its own `ORDER BY` / `LIMIT` (no window function: a top-N sort stays one). The wire scanner (`newWireRowScanner`) drops the trailing `len(SortKeys)` columns when the last one is `_sqlgen_k<len-1>`. The generator (`stmtParser.sortKeys`, `sort_keys.go`) sets `SortKeys` / `SortKeyMods` only when the keys provably sort like the statement: the top-level `ORDER BY` after `SlotColPreds`, wholly in the root block, ended by `LIMIT` / `OFFSET` / `FETCH` / `FOR`, the end, or an optional block starting with one of them; a bare output-column name is replaced by its column's expression (`resultExpr`, only when that text is verbatim in one segment or a `SelectColExprs` entry); an ordinal position, a parameter, a comment / escape / dollar string, `DISTINCT` and compound statements give none. A wrapped ordered `SELECT` without them makes `renderPipelineBatch` return an error wrapping `ErrWireNotApplicable` (sequential path).
   - MySQL flavor (`streamCursor.my != nil`): the gates go into the statement's own `HAVING` instead (no derived table: MariaDB drops a derived table's `ORDER BY`, and SQL leaves its row order unspecified). In `scanSpan`, for the main `SELECT` at `parenDepth == 0` at the top level, a `HAVING` keyword emits `SlotSelectGuardOpen` right after `"HAVING "` (written `"("` + gates + `") AND ("`), and the first of `HAVING`'s place-closing words (`WINDOW`, `ORDER`, `LIMIT`, `OFFSET`, `FETCH`, `FOR`, `LOCK`, `UNION`, `INTERSECT`, `EXCEPT`; not after a `.`) or the end emits `SlotSelectGuardClose` (`") "`) after an open `HAVING`, else `SlotSelectGuardHaving` (`" HAVING "` + gates + `" "`). MySQL applies a `HAVING` without `GROUP BY` to every row and to the single row of an aggregate. The slots are removed from a compound statement and when a `HAVING` or a place-closing word sits in an optional block; `streamCoreStatement` then wraps the `SELECT` as above unless `desc.TopOrderBy` (a top-level `ORDER` of the `SELECT`), which makes the batch `ErrWireNotApplicable`. Every other path writes nothing for the three slots.
2. **`INSERT` Statements (`desc.StmtVerb == VerbInsert`)**:
   - **Subcase 2A: Single-Row `INSERT INTO tbl (c1, c2) VALUES (e1, e2)`** (where `VALUES` is followed by `(`):
     - Replace `VALUES (` (including the opening parenthesis) with `SlotInsertValuesOpen`, and replace the matching closing `)` of the `VALUES (...)` tuple with `SlotInsertValuesClose`.
     - When `len(in.BranchGates) == 0`: `SlotInsertValuesOpen` writes `"VALUES ("` and `SlotInsertValuesClose` writes `")"`.
     - When `len(in.BranchGates) > 0`: `SlotInsertValuesOpen` writes `"SELECT "` and `SlotInsertValuesClose` writes `" FROM (SELECT 1) AS _sqlgen_dual WHERE "` + `<branch_gates>`.
     - *(Emitting `INSERT INTO tbl (c1, c2) SELECT $1, $2 FROM (SELECT 1) AS _sqlgen_dual WHERE <gates> [ON CONFLICT ...] [RETURNING ...]` is valid syntax in PostgreSQL, CockroachDB and SQLite, but it does NOT preserve PostgreSQL's target-column type inference: a placeholder in a SELECT list is not typed from the target column (PostgreSQL resolves it to `text` and fails with `column "id" is of type bigint but expression is of type text`; CockroachDB fails with `could not determine data type of placeholder $1`). Therefore, under `DialectDollar`, every placeholder rendered inside a branch-gated INSERT's value list is typed explicitly: `Slot.Cast` / `TupleDescriptor.Casts[i]` (emitted by the generator for `INSERT` statements from the parameter's Go type: `int`/`int64`/`uint32`→`bigint`, `int32`/`rune`/`uint16`→`integer`, `int16`/`int8`/`uint8`/`byte`→`smallint`, `string`→`text`, `bool`→`boolean`, `float64`→`double precision`, `float32`→`real`, `[]byte`→`bytea`, `time.Time`→`timestamptz`; no cast for other types, where the user adds an explicit `::type`) renders as `$1::bigint`. Un-gated INSERTs keep plain `VALUES (...)`, where inference works, and carry no casts.)*
   - **Subcase 2B: Multi-Row Tuple Slice `INSERT INTO tbl (c1, c2) VALUES :Rows:[]Tuple(...)`** (where `VALUES` is followed by a `SlotTupleSlice` token):
     - Replace the `VALUES` keyword with `SlotInsertTupleValuesOpen`, and place `SlotInsertTupleValuesClose` immediately after the `SlotTupleSlice` occurrence (before `ON CONFLICT`, `RETURNING`, or `EOF`).
     - When `len(in.BranchGates) == 0`: `SlotInsertTupleValuesOpen` writes `"VALUES "` and `SlotInsertTupleValuesClose` writes `""`.
     - When `len(in.BranchGates) > 0`: `SlotInsertTupleValuesOpen` writes `"WITH _sqlgen_v AS (VALUES "` and `SlotInsertTupleValuesClose` writes `") SELECT * FROM _sqlgen_v WHERE "` + `<branch_gates>`.
3. **`UPDATE` and `DELETE` Statements (`desc.StmtVerb == VerbUpdate` or `VerbDelete`)**:
   - In `scanSpan` at `parenDepth == 0`:
     - If a top-level `WHERE` keyword is present: emit `SlotBranchGuardOpen` immediately after `"WHERE "`, and emit `SlotBranchGuardClose` immediately before top-level `ORDER BY`, `LIMIT`, `RETURNING`, or `EOF` (MySQL's single-table `UPDATE` / `DELETE ... ORDER BY ... LIMIT n`).
       - When `len(in.BranchGates) == 0`: both write `""`.
       - When `len(in.BranchGates) > 0`: `SlotBranchGuardOpen` writes `"("` + `<branch_gates>` + `") AND ("`, and `SlotBranchGuardClose` writes `")"`.
     - If no top-level `WHERE` keyword is present: emit `SlotBranchGuardWhere` immediately before top-level `ORDER BY`, `LIMIT`, `RETURNING`, or `EOF`.
     - The whitespace before that clause is moved after the slot, so that a gate ending in a digit never touches `LIMIT` (before a clause with no whitespace, a space is added), except after a `-- comment`, whose line end stays before the slot.
       - When `len(in.BranchGates) == 0`: writes `""`.
       - When `len(in.BranchGates) > 0`: writes `" WHERE "` + `<branch_gates>`.
4. **Statements without a place for gates (`QueryDescriptor.Ungatable`).** The generator classifies every statement (`compiledStmt.gateShape`); `GateOK` means the slots above carry its gates soundly, any other value names why not: `UngatableStatement` (`VerbOther`: `REPLACE`, `MERGE`, `UPSERT`, `TRUNCATE`, `CALL`, `SET`, ...), `UngatableInsertRows` (no single gateable `VALUES` list: `INSERT ... SELECT`, `INSERT ... SET`, `DEFAULT VALUES`, several literal rows), `UngatableInsertValue` (`valuesNeedPlainInsert`), `UngatableInsertTail` (after the `VALUES` list's close slot comes anything but the end, `ON` or `RETURNING`: MySQL's row alias, an optional block), `UngatableClauseInBlock` (an `UPDATE` / `DELETE` whose `WHERE`, `ORDER BY`, `LIMIT` or `RETURNING` is in an optional block), `UngatableDataModCTE`. An `INSERT` is `GateOK` only when its rows are exactly one `VALUES` (MySQL: `VALUE`) list: the first top-level `VALUES` / `VALUE (` before any top-level `SELECT`, `WITH`, `TABLE`, `UNION`, `INTERSECT`, `EXCEPT`, `SET` or `DEFAULT`, and before any top-level parenthesis that starts a query (`startsQuery`: `SELECT`, `WITH`, `VALUES` or `TABLE` after blanks, comments and further parentheses), is the row list; it must be followed by nothing but `ON` or `RETURNING` (`checkInsertTail`). Otherwise there is no row list (`UngatableInsertRows`): `VALUES(col)` in `ON DUPLICATE KEY UPDATE`, `(SELECT ...) UNION ALL VALUES (...)`. `UngatableExecutableComment`: a MySQL executable comment (not an optimizer hint) anywhere in the text. `UngatableSelectInto`: a top-level `INTO` in a `SELECT`. `emitBlockLiteral` panics on a shape without a name in `ungatableNames`, which would otherwise be written as `GateOK`. A gated op (branch gates; on the MySQL flavor also a `Try` scope or the failure gate after an assertion) whose descriptor is not `GateOK` makes the batch `NotApplicable(FallbackStatement, ...)` (`PipelineOp.gatedNeedsSequential`); as a backstop, `streamCoreStatement` fails the same way when gates were due and no slot wrote them, so a gated write is never sent ungated.

### 4.6. Parameter Deduplication, Presort Modifiers (`ASC` / `DESC`) & Diagnostics
1. **Parameter Deduplication Invariant**:
   - Within a single statement, input parameters are deduplicated by `canonicalKey = strings.ToLower(toGoParamName(rawName))`.
   - If `OrgID:int64` and `org_id:int64` both appear in the same statement, they resolve to a **single** Go function parameter (`orgID int64`) or `<Name>Params` struct field (`OrgID int64`), while binding separate positional SQL placeholders (`$1`, `$3`) at each occurrence in `Occurrences`.
   - If the same `canonicalKey` is redeclared in the same statement with conflicting Go types, slot kinds, or sort directions, `parseSQL` MUST fail with a compile-time error.
2. **Presort Modifiers (`ASC` / `DESC`)**:
   - After a `SlotSlice` token (`:IDs:[]int64`) or a tuple field (`ID:int64` or `ID:int64::bigint`), look ahead across horizontal whitespace (`' '`, `'\t'`). If the next word is `ASC`, `asc`, `DESC`, or `desc` (followed by whitespace, `,`, `)`, `\n`, or `EOF`), consume it and set `HasSort = true, Desc = (lower == "desc")`.
   - Validate that the element/field Go type is orderable (`int*`, `uint*`, `float*`, `uintptr`, `byte`, `rune`, `string`, `time.Time`, `[]byte`, `[]uint8`); otherwise return a compile-time error.
4. **Generator input restrictions** (each is rejected at generation time rather than emitting code that does not compile or silently misbehaves):
   - A block name MUST be an exported Go identifier. A parameter used only inside optional blocks MUST be used by one block only (`assignBlockParams`); one also used outside is required. An option constructor (`<Block>`, and `<Block>Arg` when the block holds an `Arg[T]`) MUST NOT equal another generated package-level name, and statements declaring one block name MUST agree on its parameters' names, types, `Arg`-ness and order (`blockOptions`).
   - A parameter name and a `SelectCols` Go field of one statement MUST NOT collide.
   - A 1D slice parameter (first occurrence or repeat) MUST be the whole list of an `IN (...)` / `NOT IN (...)`: the SQL text before it ends with `IN (` and the next non-space byte is `)` (an empty preceding segment, after another slot, cannot be judged and is accepted, like the tuple-slice rule).
   - **List padding.** An occurrence proven to be such a list (`slotRef.InList`: judged, not merely accepted) is sent as `genrt.PadLen(n, padLimit)` elements: `n` rounded up to a power of two, at most `padLimit`; `n < 2` and `n >= padLimit` are sent as they are. `expand<Name>Params` appends the copies with `genrt.PadArgs` (copies of the last element appended, so a sorted list stays sorted), and `compute<Name>Key` (the variant dimension and `approxArgs`) and the `RenderInput`'s `SliceLens` use the same padded length. Duplicates in an `IN` / `NOT IN` list change no result, NULL elements included. `padLimit` is a parameter of those functions (only on statements with such a list): `maxRows` (`MaxRowsPerBatch`) on the method paths of a `CanBatch` statement, so a padded chunk stays within `WithMaxBatchParams`; `genrt.PadListLimit` (1024) everywhere else (other statements, every `*Pipeline` method, whose conditions add parameters at render time, and `<Name>Query`), whose parameter count the generated code does not bound: such a list gains fewer than 512 parameters, and a method or `*Pipeline` method whose expanded arguments pass the wire's limit (`genrt.PastParamLimit`, before a pipeline's condition parameters) makes its key, arguments and `SliceLens` again with `padLimit` 0 (no padding), so padding never fails a call that fits without it, except within 512 parameters per list of the limit in two cases kept as known limits: a `*Pipeline` method decides before its conditions' parameters are added (they are attached after it returns), and `<Name>Query` cannot know its dialect or its outer statement and keeps the padding; such a call fails with the `Params` `CollectionTooLargeError` of the parameter-limit rule (`CanBatch` predicates below) rather than a driver error. An unjudged occurrence is sent exactly. Tuple slices are never padded.
   - An unconditional output column MUST NOT follow a conditional one, and a statement MUST NOT have more than 64 unconditional output columns.
   - Statements sharing a `result_type` may declare different `sqlgen.Order` lists: the sort and seek helpers are per statement.
   - **Result type (scalar vs struct).** For `kind: one` / `kind: many`: when the statement has exactly one output column, that column is unconditional and `result_type` is empty, `RowTypeName` is the column's Go type and the statement returns the value itself (`ScalarResult == true`: `(T, error)`, `([]T, error)`, `iter.Seq2[T, error]`, `*RowFuture[T]` / `*SliceFuture[T]`), for any `T` the column may be declared as (`time.Time`, `[]byte`, `*string`, `pkg.Type`). Otherwise `RowTypeName` is `result_type` when set, and `<Name>Row` when not; the row struct is then generated, even for one column. `result_type` MUST be a valid Go identifier that is not declared in the Go universe scope (`go/types.Universe.Lookup(name) == nil`: `int64`, `string`, `any`, `error`, `nil`, `len`, ... are rejected with an error naming the predeclared identifier).
   - Statement names, `result_type` names and tuple struct names MUST NOT equal a generated declaration (`reservedStatementNames`, `reservedTypeNames`).
   - A parameter whose Go name equals a generated local (`reservedParamNames`) or the package of a declared type (`renamePackageShadows`) is renamed `<name>Param`. A declared type spelled like a package-level declaration of the generated file other than a row or tuple struct, such a struct holding itself by value (`checkRecursiveStructs`), and a name the file would declare twice, are errors (`checkPackageNames`).
   - **Conditions (`conds:`, `conds.go`).** The entries (strict YAML: unknown keys are errors) are accepted on a `kind: one` / `kind: many` statement whose descriptor has a `SlotColPreds` (a `SELECT` that is neither `DISTINCT` nor a top-level `UNION` / `INTERSECT` / `EXCEPT`, or a `RETURNING` list). `compileConds` fails at generate time, naming the statement and the cond, on: a name that is not an exported Go identifier, is one of `And Or Not Found NotFound RowsEq RowsGt RowsGe RowsLt RowsLe AssertRows AssertFound Label Get Arg Result` or is declared twice; empty SQL; text that cannot be written as a column (`checkCondText`, on the text as written: `;`, a comment (`--`, `/*`, MySQL `#`), a `$` outside a string literal (positional or named parameters; dollar-quoted strings are accepted on the PostgreSQL family), SQLite `@name`, an unclosed quote (backslash escapes read as the dialect reads them), parenthesis or bracket, a control character, in `sql` or `doc`) or is visibly not one expression (`checkCondExpr`, on the flattened text, where a parameter and its type are a `?`: a top-level `SELECT` / `UNION` / `INTERSECT` / `EXCEPT` / `ORDER` / `GROUP` (except `WITHIN GROUP`) / `HAVING` / `LIMIT` / `OFFSET` / `RETURNING` / `WINDOW` / `VALUES` / `INTO` / `FOR` / `FROM` (except `IS DISTINCT FROM`) as an unqualified, unquoted word, a top-level comma, `CASE` / `END` / `WHEN` / `THEN` / `ELSE` that do not pair, a leading `AND` / `OR`, a trailing operator, a lone number or string); an aggregate call in the condition's own query level (`aggregateCall`: built-in aggregate names; not in a subquery, not with `OVER`, not `min` / `max` of several arguments) on a statement that does not aggregate (`statementAggregates`: an unconditional output column calls an aggregate, or a top-level `GROUP BY` / `HAVING`), since the added column would collapse the statement's rows; a use of a parameter of the statement (even by name), of an output alias (`forbiddenNames`, read on the flattened text with string literals blanked; a column aliased with its own name is not one) or of a column of an optional block; a parameter that is not a plain scalar or is `Arg[T]`; an optional block, `sqlgen.Order` or `sqlgen.Seek`. The text is compiled by the statement parser as the `WHERE` clause of a probe `DELETE` (`condProbePrefix`), so quotes, comments, dollar quotes and `:name:Type` follow the rules of every statement; the result is `compiledCond{Name, Doc, SQL (a `?` per placeholder, for the doc comment), Marked (an `genrt.PredMarker` per placeholder, the constant the generated code passes), Params (the distinct parameters in order of first use), Args (the `Params` index bound to each `?`)}`. `emitConds` writes, per statement with conds, `type <Stmt>Conds struct{ f *genrt.RowFuture[T] }` (`genrt.SliceFuture[T]` for `many`), `func <Stmt>Where(f *sqlgen.RowFuture[T]) <Stmt>Conds` and one method per cond, `func (fut <Stmt>Conds) <Name>(<params>) sqlgen.PipelineCond { return sqlgen.PipelineCond(fut.f.CondOf(desc<Stmt>, "<marked sql>", args...)) }`, whose doc comment states the quantifier, the `doc:` text and the SQL. `<Stmt>Conds` and `<Stmt>Where` are generated package-level names (`generatedTypeNames`): a `result_type` or tuple struct spelled like one is a generate-time error. The verification plan (`internal/plan`) adds, per cond, the variant `cond <Name>` with `Variant.Hidden = 1` (the computed column no generated row carries), rendered by `genrt.RenderWithCondColumns(desc, in, dialect, own)` as the sequential path sends it; `sqlgen-verify` compares the described column count with `len(Columns)+Hidden`.
   - A `:name` token inside a tuple body (outside quotes, comments and `::` casts) is a generate-time error naming the parameter: a tuple body holds only fields and literal SQL (a parameter would otherwise be left in the text with its `:`). Tuple bodies accept `--` and `/* */` comments and `$tag$` strings. `DISTINCT ON (...)` stays in the projection prefix, and neither `IS [NOT] DISTINCT FROM` nor a qualified word such as `t.limit` ends the projection.
3. **Exact `CanBatch` and `CanStream` Predicates**:
   - Let `collectionOccs := ps.SliceOccs + ps.TupleOccs`.
   - `CanBatch` is `true` if and only if:
     `(ps.Spec.Kind == KindExec || ps.Spec.Kind == KindMany) && collectionOccs == 1 && collectionParam.FlagBit == 0 && ps.QueryOccs == 0 && !ps.HasOrder && !ps.HasSeek`.
   - `Decomposable` (only meaningful when `CanBatch`) is the lexical, conservative verdict of `decomposable()` (`decompose.go`): the collection is the `VALUES` list of a top-level `INSERT`, or a positive `IN (...)` list that is a whole conjunct of the top-level `WHERE` of a `SELECT`/`UPDATE`/`DELETE` (also inside parenthesised `AND` groups that are not sub-queries), or a `VALUES` list joined as a row source into a top-level `UPDATE`/`DELETE` (`valuesJoinDecomposable`: a derived table `(VALUES coll) [AS] v[(cols)]` after `FROM`/`USING`/`JOIN`/`,`, or the statement's only CTE `WITH v[(cols)] AS (VALUES coll)` named once, at the top level, by the statement's `FROM`/`USING`/`JOIN`; no `LEFT`/`RIGHT`/`FULL`/`OUTER`/`NATURAL`/`LATERAL` at the top level; `v` otherwise referenced only as `v.col`; and a top-level `WHERE`/`ON` conjunct `x.col = v.col` with a column of another table), and the top level (plus the enclosing groups) has no `GROUP BY`, `HAVING`, `DISTINCT`, `ORDER BY`, `LIMIT`, `OFFSET`, `FETCH`, `OVER`, `WINDOW`, `UNION`, `INTERSECT`, `EXCEPT` and, for an `IN` list, no `OR`; optional blocks are inlined, the SelectCols projection is scanned through its column expressions, and in a `SELECT` sub-queries that do not contain the collection are ignored. A statement that writes must read only the rows it writes (`chunkedWriteReads`): no sub-query or CTE anywhere, tuple row templates included (a `select` word, or `table` / `with` / `insert` / `update` / `delete` / `merge` opening a group), other than the `WITH v AS (VALUES coll)` holding the collection, and no table source other than the written table and the collection's `VALUES` rows (each table introduced by `FROM`, `USING`, `JOIN`, `STRAIGHT_JOIN` or a comma in a table list, except the target of `UPDATE` / `DELETE [modifiers] FROM`, must be the group holding the collection or the name of its CTE); nor (`chunkedUpdateMovesRows`) a `MERGE`, or an `UPDATE` whose `SET` list assigns a column (last part of the name, or a name of a `(a, b) =` list; compared case-insensitively) named in the conjunct holding its `IN` list or in a top-level `WHERE` / `ON` conjunct naming the joined `VALUES` alias, or, on PostgreSQL and CockroachDB (`upsertMovesKey`), an `INSERT ... ON CONFLICT` whose `DO UPDATE SET` assigns a column named in its conflict target other than as `k = excluded.k` (`keepsKey`), or whose target is `ON CONSTRAINT` (MySQL, MariaDB and SQLite apply an upsert's rows one at a time, as chunks do). A qualified `SET` target `x.y` assigns `x` on the PostgreSQL family (a composite's field) and `y` elsewhere (a table's column); there, a writing statement with a `SET` and a `U&"..."` name is refused. `lexDecomp` makes `IS [NOT] DISTINCT FROM` one operator token (`distinctFromAsOp`), never a `DISTINCT` or a `FROM` clause, for these checks and `checkChunking`; a `SELECT` with a data-modifying `WITH` (`!readsOnly()`) is not decomposable. When unsure: not decomposable. A decomposable `SELECT` must also pass `checkChunking` (`calls.go`): every function call of its own select list, at any depth, is in the dialect's scalar set (`internal/sqlfunc`) or listed in the statement's `scalar_functions:`; a built-in aggregate cannot be listed; qualified and quoted names are unknown, a quoted name even when it spells a built-in scalar (so it can be listed; PostgreSQL's `pg_catalog.` is read through); the names `sqlgen-verify` looks up are unquoted ones folded as the engine does (`postgres`: ASCII letters only); `DISTINCT` / `ORDER BY` / `*` arguments, `FILTER`, `WITHIN GROUP` and `OVER` refuse it; inside a sub-query of the select list a call that is not known scalar refuses it unless the `SELECT` holding it has a `FROM` and every column it takes (arguments, `FILTER`, `WITHIN GROUP`) is qualified by a name that `FROM` gives a table (`introduces`: spelled identically, schema included; an alias on a parenthesized join hides the inner names) and that the statement's own `FROM` does not use in any spelling (`outerNames`, the check that keeps the statement's columns out); a sub-query among the arguments or a word that may be a column refuses (`foreignColumn`). On the PostgreSQL family `x.name` is also the call `name(x)`: the built-in aggregates over a row refuse (unless `x` is provably the sub-query's), other names go to the plan as `Attribute` calls; a `U&"..."` identifier refuses. The check rests on `lexDecompSQL` reading no keyword or call as part of another token, as each engine lexes (white space, MySQL's variables, `$` names and numbers). An optional block in the select list or an executable comment in a MySQL-family `SELECT` refuses. An entry of `scalar_functions:` the statement does not need is an error. The plan (`internal/plan`) carries the calls of a chunked statement (`Calls`), which `sqlgen-verify` looks up in the catalog (`cmd/sqlgen-verify/verify/aggregates.go`); `TestCheckUserAggregates` checks that the aggregate sets are complete against the engines' catalogs.
   - The chunked methods of a decomposable statement whose collection is not an `INSERT`'s `VALUES` rows (an `IN` list, or `VALUES` rows joined into an `UPDATE` / `DELETE`) pass a collection of more than `MaxRowsPerBatch` elements through `genrt.DistinctElems` before presorting and chunking (`emitChunkElems`): a repeat changes nothing within one statement but would be matched again by each chunk it lands in. It drops the elements `==` to an earlier one (a pointer element by the value it points to, nil equal to nil; keeping order; the caller's slice is returned as is when nothing repeats, else copied), and leaves alone an element type `==` cannot compare without a possible panic (holding a slice, map, function or interface). The slice form of a `many` that writes counts the elements without repeats before it decides on its implicit transaction.
   - A `CanBatch && !Decomposable` statement never chunks: its plain method and `<Name>Seq` return `*sqlgen.CollectionTooLargeError` (`errors.Is(err, sqlgen.ErrCollectionTooLarge)`; its `Reason` is `NotDecomposableWhy`) before sending anything when `len(collection) > MaxRowsPerBatch`, and otherwise run the single statement.
   - **Parameter limit, every statement and path.** `genrt.checkParamLimit` refuses a statement whose bound parameters pass `Engine.paramLimit` of the statement's engine (`QueryDescriptor.engine`, which `RegisterDescriptor` sets from the generated `sqlEngine`; a pipeline's engine: 65535, SQLite's 32766) with `*sqlgen.CollectionTooLargeError{Statement, Package, Items: <parameters>, Limit: <engine's limit>, Params: true, Reason: desc.NotChunked, Pipeline}` before anything is sent: `StmtCache.Query`, `QueryRow` and `Exec` check `len(args)` first (before observation, admission to a transaction or the cache), and a pipeline's flush (`Pipeline.checkParamLimits`, right after its build error, before any path is chosen) checks every operation's `len(Args)` plus the arguments of its condition columns (`Input.ColPreds`), so the wire paths (pgxwire, mysqlwire), the sequential one, `PipelineTx`, `Try` blocks and `If` arms refuse alike; `WithMaxBatchParams` does not apply. `QueryDescriptor.NotChunked` is set by the generator (`notChunkedWhy`): `NotDecomposableWhy` for a `CanBatch` statement (empty when decomposable: its methods stay within the limit, and only a pipeline operation, never chunked, can fail), else why it is not `CanBatch` (`kind: one`, more than one collection occurrence, a composed query, `Order`, `Seek`, a collection in an optional block); empty for a statement without a collection or composed query. The count does not depend on the path (a forwarded `Arg` value counts as one parameter, as the sequential path binds it, even where a wire path renders it otherwise; condition arguments count even where the MySQL flavor inlines them), so the decision is the same on every path.
   - `CanStream` is `true` if and only if:
     `ps.CanBatch && ps.Decomposable` (one collection, tuple or 1D slice). The chunk buffers come from a `sync.Pool` per tuple struct (`<tuple>ChunkPool`) or per 1D element type (`chunkPool_<sanitized type>`).
   - A struct-style `<Name>Stream` / `<Name>StreamSeq` returns `genrt.ArgumentError("<pkg>.<Name>", "<Field>", "must be empty: Stream takes the rows from seq")` (matching `sqlgen.ErrInvalidArgument`) when the collection field of `p` is non-empty, before pulling `seq`. An empty `seq` is a no-op when `ValuesParamIdx == BatchParamIdx` and `genrt.EmptySliceError` (below) otherwise (counted with `totalRows`).
5. **Empty collections (`ValuesParamIdx`).** `ValuesParamIdx` is the parameter index of the tuple slice parsed as the row source of `INSERT ... VALUES :rows:[]T(...)` (Subcase 2B of 4.5: top level, not inside a `{?Name:}` block, `StmtVerb == VerbInsert`), or `-1`. Emptiness is judged by that structure, never by the statement kind:
   - A statement with `ValuesParamIdx >= 0` and `Kind` `KindExec` or `KindMany` treats `len(collection) == 0` as a successful no-op, checked before anything but the options (a duplicate or nil option fails first; the `*Pipeline` method also binds the `Arg` parameters, so an unset or misplaced one fails the pipeline), that is before argument expansion, chunk planning, transaction start and cache access: `<Name>` returns `genrt.BatchExecResult{}` (`RowsAffected() == 0`, nil error) / a nil slice, `<Name>Seq` and `<Name>StreamSeq` yield nothing, `<Name>Stream` of an empty iterator likewise, and the `*Pipeline` method returns `QueueExecNoop()` / `QueueSliceNoop[T]()` (section 8). No SQL, no transaction.
   - Every other empty collection stays an error: `genrt.EmptySliceError("<pkg>.<Name>", "<Field>")`, matching `sqlgen.ErrEmptySliceParam` and `sqlgen.ErrInvalidArgument` (emitted in `expand<Name>Params` and the chunked paths): a 1D slice, a tuple slice used inside `IN (...)`, a `VALUES` list that is not the row source of an `INSERT` (a CTE or derived table: what emptiness means depends on its use), and any collection of a `KindOne` statement. In a pipeline the error is recorded as the build error and returned by the flush, nothing is sent.

---

## 5. Core Runtime Primitives, `VariantKey`, `Order`/`Seek` & Pools (`genrt/runtime.go`, `genrt/model.go`)

```go
package runtime

import (
	"bytes"
	"database/sql"
	"errors"
	"iter"
	"math/bits"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Dialect uint8

const (
	DialectQuestion Dialect = iota
	DialectDollar
)

type StmtVerb uint8

const (
	VerbOther StmtVerb = iota
	VerbSelect
	VerbInsert
	VerbUpdate
	VerbDelete
)

type SlotKind uint8

const (
	SlotScalar                 SlotKind = iota // ? or $N
	SlotSlice                                  // ?, ? or $N, $N+1
	SlotTupleSlice                             // (?, ?), (?, ?)
	SlotQuery                                  // Composed sqlgen.Query
	SlotSelectCols                             // Dynamic SELECT column projection (ColMask)
	SlotOptBlock                               // Conditional block {?Name: ...} (FlagMask)
	SlotSeek                                   // Keyset pagination WHERE predicate
	SlotOrder                                  // Custom multi-column ORDER BY
	SlotBranchGuardOpen                        // "(" + gates + ") AND (" after WHERE in UPDATE/DELETE
	SlotBranchGuardClose                       // ")" at end of WHERE in UPDATE/DELETE
	SlotBranchGuardWhere                       // " WHERE " + gates in UPDATE/DELETE without WHERE
	SlotInsertValuesOpen                       // "VALUES (" or "SELECT "
	SlotInsertValuesClose                      // ")" or " FROM (SELECT 1) AS _sqlgen_dual WHERE " + gates
	SlotInsertTupleValuesOpen                  // "VALUES " or "WITH _sqlgen_v AS (VALUES "
	SlotInsertTupleValuesClose                 // "" or ") SELECT * FROM _sqlgen_v WHERE " + gates
	SlotColPreds                               // end of the top-level SELECT / RETURNING list: one declared-condition column per RenderInput.ColPreds
	SlotSelectGuardOpen                        // MySQL flavor: "(" + gates + ") AND (" after the main SELECT's HAVING
	SlotSelectGuardClose                       // MySQL flavor: ") " at the end of that HAVING
	SlotSelectGuardHaving                      // MySQL flavor: " HAVING " + gates + " " in a main SELECT without HAVING
)

const (
	defaultMaxPreparedStmts = 256
	defaultMaxSQLVariants   = 4096
	defaultMaxPartialBytes  = 16 << 20 // 16 MB
	defaultPromoteThreshold = 2
	defaultMaxBatchParams   = 16384
	maxPowerOfTwoChunk      = 32768
	inexactKeyBit           = uint64(1) << 63
)

var (
	// The argument error family: every member matches (errors.Is) ErrInvalidArgument and reads
	// "sqlgen: invalid argument: ...". The two sentinels below are its more specific members;
	// genrt.ArgumentError(stmt, field, problem) reads "sqlgen: invalid argument: <stmt>: <field>: <problem>",
	// and genrt.EmptySliceError(stmt, field) is the same for an empty collection, matching ErrEmptySliceParam.
	ErrEmptySliceParam    error // "sqlgen: invalid argument: slice parameter cannot be empty"
	ErrUninitializedQuery error // "sqlgen: invalid argument: curried Query argument is uninitialized"
	ErrAssertionFailed    = errors.New("sqlgen: pipeline row-count assertion failed")
	ErrBranchNotTaken     = errors.New("sqlgen: pipeline if/else branch was not taken")
	ErrRolledBack         = errors.New("sqlgen: the Try block was rolled back") // matched by *RolledBackError
	ErrInvalidArgument    = errors.New("sqlgen: invalid argument")
	ErrNilArgument        = errors.New("sqlgen: nil iterator or callback argument")
	ErrFutureNotReady     = errors.New("sqlgen: pipeline future read before the pipeline was flushed")
	// After a failed flush (Pipeline.failErr, set by run), a future reports its operation's own error or
	// else the flush error, never a result: futureErr.
	ErrPipelineRan        = errors.New("sqlgen: operation queued on a pipeline that already ran")
	// An operation queued after the pipeline ran (appendOp sees flushed) carries a *PipelineRanError that
	// its future returns; the first one is also returned by every later Flush (lateErr).
)

// AssertionError is what a failed AssertRows / AssertFound returns. It matches
// errors.Is(err, ErrAssertionFailed) via Unwrap. GotKnown is false on the wire path, where the
// server only signals the violation and the actual count is unavailable.
type AssertionError struct {
	Statement string // QueryDescriptor.Name; empty when unknown
	Package   string // QueryDescriptor.Package (the generated package's name); the message prints Package.Statement
	Op        int    // 0-based queue position of the failing operation (every queued statement call and Abort, branches included)
	Label     string // set by the future's Label(string); empty when none was set
	Want, Got int64
	GotKnown  bool
}
// Error(): `sqlgen: pipeline assertion failed on [statement "S", ]operation K[ ("label")]: expected N rows affected[, got M]`
```

`ErrAssertionFailed` is the sentinel; assertion failures are always returned as `*AssertionError` wrapping it. The generator emits the statement name into `QueryDescriptor.Name` for every statement so the runtime can report it. `Op` is `PipelineOp`'s queue index, assigned when the operation is queued, so the single-round-trip translation (`TranslateWireError`, the MySQL guard translation), the client-side NoOp check and the sequential path report the same value; `Label` is copied from the operation the same way. Every future type has `Label(string)` (chainable, like `AssertRows`).

### 5.1. 256-Bit `VariantKey` & Bijective Query Shape Tags
```go
// VariantKey is a 256-bit comparable value type that uniquely identifies a query variation
// across StmtID, ColMask, FlagMask, OrderKey, and up to 4 slice/tuple/subquery dimensions.
type VariantKey [4]uint64

func MakeVariantKey(stmtID uint32, colMask, flagMask, orderKey uint64, dims ...uint64) VariantKey {
	inexact := stmtID == 0 || stmtID > 0x7FFF || colMask > 0xFFFFFF || flagMask > 0xFFFFFF || len(dims) > 4
	for _, d := range dims {
		if (d & inexactKeyBit) != 0 {
			inexact = true
			break
		}
	}
	if !inexact {
		canPackDims := true
		var w2, w3 uint64
		switch len(dims) {
		case 0:
		case 1:
			w2 = dims[0]
		case 2:
			w2 = dims[0]
			w3 = dims[1]
		case 3:
			if dims[0] <= 0xFFFFFFFF && dims[1] <= 0xFFFFFFFF && dims[2] <= 0xFFFFFFFF {
				w2 = (dims[0] << 32) | dims[1]
				w3 = dims[2]
			} else {
				canPackDims = false
			}
		case 4:
			if dims[0] <= 0xFFFFFFFF && dims[1] <= 0xFFFFFFFF && dims[2] <= 0xFFFFFFFF && dims[3] <= 0xFFFFFFFF {
				w2 = (dims[0] << 32) | dims[1]
				w3 = (dims[2] << 32) | dims[3]
			} else {
				canPackDims = false
			}
		}
		if canPackDims {
			// Encode len(dims) in bits 47..45 so (dims=[0]) and (dims=[]) or (dims=[1,0]) are bijective:
			// Word 0: [Bit 63: 0][Bits 62..48: stmtID (15b)][Bits 47..45: len(dims) (3b)][Bits 44..22: colMask (23b)][Bits 21..0: flagMask (22b)]
			if colMask <= 0x7FFFFF && flagMask <= 0x3FFFFF {
				w0 := (uint64(stmtID) << 48) | (uint64(len(dims)) << 45) | ((colMask & 0x7FFFFF) << 22) | (flagMask & 0x3FFFFF)
				return VariantKey{w0, orderKey, w2, w3}
			}
		}
	}
	return VariantKey{inexactKeyBit | uint64(stmtID), colMask ^ flagMask, orderKey, uint64(len(dims))}
}

func (k VariantKey) isExact() bool { return (k[0] & inexactKeyBit) == 0 }

func (k VariantKey) hash() uint64 {
	h := k[0]*0x9e3779b97f4a7c15 + k[1]*0xbf58476d1ce4e5b9 + k[2]*0x94d049bb133111eb + k[3]
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	return h ^ (h >> 31)
}

// computeSubqueryShape packs a composable query's coordinates bijectively into 63 bits (inexactKeyBit == 0)
// when all fields fit, or sets inexactKeyBit so the outer query falls back to exact SQL string keying.
// NewQuery computes it from the query's descriptor and RenderInput (queryShape).
func computeSubqueryShape(stmtID uint32, colMask, flagMask, orderKey uint64, hasNestedSubs bool, sliceOrTupleLens ...int) uint64 {
	if !hasNestedSubs && orderKey == 0 && stmtID > 0 && stmtID <= 0x3FFF &&
		colMask <= 0xFF && flagMask <= 0xFF && len(sliceOrTupleLens) <= 2 {
		var s0, s1 uint64
		fits := true
		if len(sliceOrTupleLens) >= 1 {
			if sliceOrTupleLens[0] < 0 || sliceOrTupleLens[0] > 0xFFFF {
				fits = false
			}
			s0 = uint64(sliceOrTupleLens[0])
		}
		if len(sliceOrTupleLens) == 2 {
			if sliceOrTupleLens[1] < 0 || sliceOrTupleLens[1] > 0xFFFF {
				fits = false
			}
			s1 = uint64(sliceOrTupleLens[1])
		}
		if fits {
			return (uint64(stmtID) << 49) | (uint64(len(sliceOrTupleLens)) << 47) |
				((colMask & 0x7F) << 40) | ((flagMask & 0xFF) << 32) | (s0 << 16) | s1
		}
	}
	vk := MakeVariantKey(stmtID, colMask, flagMask, orderKey)
	return inexactKeyBit | (vk.hash() & ^inexactKeyBit)
}
```

**Statement identity (cross-package, 2026-11).** `stmtID` above is not a package-local ordinal: every generated descriptor is created with `genrt.RegisterDescriptor(engine, desc)`, which assigns `StmtID` from a process-wide counter when the package is initialised. Statements of independently generated packages therefore never share a key or a shape tag, so a `sqlgen.Query` of one package composes into a statement of another, and a pipeline view (`WrapPipeline`) queues another package's operations under the same exact keys. An id beyond the packed widths (15 bits for keys, 14 for tags) makes the key or tag inexact (SQL-keyed, counted by `CacheStats.SQLKeyed`). `sqlgen.Query` is opaque: `NewQuery` derives its tag, and its engine is checked against the composing statement's.

### 5.2. Complete Keyset Pagination (`Order` & `Seek`) Algorithms
```go
// MaxOrderCols is the largest number of columns a sqlgen.Order(...) directive may list, and so the
// largest number of terms a packed Order can carry: every term is 5 bits wide (a 1-based column index
// of 1..12 in the upper four bits, the DESC flag in the lowest), so twelve terms fill bits 0..59 and
// leave bit 63 for the Seek flag of EncodeOrderKey.
const MaxOrderCols = 12

const (
	orderTermBits = 5
	orderTermMask = 1<<orderTermBits - 1
)

// orderInvalidBit marks a packed Order built from an invalid term list (see PackOrder). It sits above the
// 60 term bits and below the Seek flag, and is ignored by expandOrder.
const orderInvalidBit = uint64(1) << 62

// PackOrder packs up to MaxOrderCols sort column terms (each encoded as ((colIdx1Based) << 1) | descBit)
// into a single collision-free uint64 with zero heap allocations. It accepts any type whose underlying
// type is uint8, so the generated per-statement term types (which make mixing the tokens of two
// statements a compile error) pack without conversion. A term that is zero, names a column beyond
// MaxOrderCols, or repeats a column already named marks the result invalid: orderValid reports false
// and the generated statement methods return ErrInvalidArgument instead of running a sort the caller did
// not ask for.
func PackOrder[T ~uint8](terms ...T) uint64 {
	var (
		packed uint64
		seen   uint64
		shift  uint
	)
	for _, term := range terms {
		t := uint8(term)
		col1 := t >> 1
		if col1 == 0 || col1 > MaxOrderCols {
			packed |= orderInvalidBit
			continue
		}
		bit := uint64(1) << col1
		if (seen & bit) != 0 {
			packed |= orderInvalidBit
			continue
		}
		seen |= bit
		packed |= uint64(t) << shift
		shift += orderTermBits
	}
	return packed
}

// orderValid reports whether orderSpec was packed from a valid term list (see PackOrder). The zero Order
// (no terms) is valid.
func orderValid(orderSpec Order) bool { return orderSpec&orderInvalidBit == 0 }

// expandOrder unpacks a packed uint64 order specification into column indices (0..numCols-1)
// and direction flags (true == DESC), automatically appending the tie-breaker column (numCols-1)
// if not already present (inheriting the preceding sort column's direction so single-direction
// DESC sorts use uniform tuple comparison). numCols must not exceed MaxOrderCols (the generator
// rejects larger Order directives); count is at most numCols.
func expandOrder(orderSpec uint64, numCols int) (cols [MaxOrderCols]int, desc [MaxOrderCols]bool, count int, allSameDir bool) {
	if numCols <= 0 {
		return cols, desc, 0, true
	}
	if numCols > MaxOrderCols {
		numCols = MaxOrderCols
	}
	var seen uint64
	for shift := uint(0); shift < MaxOrderCols*orderTermBits; shift += orderTermBits {
		t := uint8((orderSpec >> shift) & orderTermMask)
		if t == 0 {
			break
		}
		colIdx := int(t>>1) - 1
		if colIdx < 0 || colIdx >= numCols {
			continue
		}
		bit := uint64(1) << uint(colIdx)
		if (seen & bit) != 0 {
			continue
		}
		seen |= bit
		cols[count] = colIdx
		desc[count] = (t & 1) != 0
		count++
	}
	tieIdx := numCols - 1
	tieBit := uint64(1) << uint(tieIdx)
	if (seen & tieBit) == 0 {
		cols[count] = tieIdx
		if count > 0 {
			desc[count] = desc[count-1]
		} else {
			desc[count] = false
		}
		count++
	}
	allSameDir = true
	for i := 1; i < count; i++ {
		if desc[i] != desc[0] {
			allSameDir = false
			break
		}
	}
	return cols, desc, count, allSameDir
}

// seekArgCount returns the number of positional parameters consumed by SlotSeek.
func seekArgCount(dialect Dialect, orderSpec uint64, numCols int, hasSeek bool) int {
	if !hasSeek || numCols <= 0 {
		return 0
	}
	_, _, count, allSameDir := expandOrder(orderSpec, numCols)
	if dialect == DialectDollar || count == 1 || allSameDir {
		return count
	}
	// DialectQuestion (?) with mixed ASC/DESC directions expands to:
	// 1 bounding-box param + count*(count+1)/2 lexicographical branch params.
	return 1 + (count*(count+1))/2
}

// AppendSeekArgs appends cursor column values into dst in the exact order expected by formatSeekSQL.
func AppendSeekArgs(dst *[]any, dialect Dialect, orderSpec uint64, numCols int, colValues []any) {
	cols, _, count, allSameDir := expandOrder(orderSpec, numCols)
	if dialect == DialectDollar || count == 1 || allSameDir {
		for i := 0; i < count; i++ {
			*dst = append(*dst, colValues[cols[i]])
		}
		return
	}
	*dst = append(*dst, colValues[cols[0]])
	for i := 0; i < count; i++ {
		for j := 0; j <= i; j++ {
			*dst = append(*dst, colValues[cols[j]])
		}
	}
}

func formatOrderSQL(b *strings.Builder, orderCols []string, orderSpec uint64) {
	cols, desc, count, _ := expandOrder(orderSpec, len(orderCols))
	for i := 0; i < count; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(orderCols[cols[i]])
		if desc[i] {
			b.WriteString(" DESC")
		} else {
			b.WriteString(" ASC")
		}
	}
}

func formatSeekSQL(b *strings.Builder, dialect Dialect, paramIndex *int, numBuf *[20]byte, orderCols []string, orderSpec uint64, hasSeek bool) {
	if !hasSeek || len(orderCols) == 0 {
		b.WriteString("TRUE")
		return
	}
	cols, desc, count, allSameDir := expandOrder(orderSpec, len(orderCols))
	writeParam := func(idx int) {
		if dialect == DialectQuestion {
			b.WriteByte('?')
		} else {
			b.WriteByte('$')
			b.Write(strconv.AppendInt((*numBuf)[:0], int64(idx), 10))
		}
	}
	if count == 1 {
		b.WriteString(orderCols[cols[0]])
		if desc[0] {
			b.WriteString(" < ")
		} else {
			b.WriteString(" > ")
		}
		writeParam(*paramIndex)
		*paramIndex++
		return
	}
	if allSameDir {
		b.WriteByte('(')
		for i := 0; i < count; i++ {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(orderCols[cols[i]])
		}
		if desc[0] {
			b.WriteString(") < (")
		} else {
			b.WriteString(") > (")
		}
		for i := 0; i < count; i++ {
			if i > 0 {
				b.WriteString(", ")
			}
			writeParam(*paramIndex)
			*paramIndex++
		}
		b.WriteByte(')')
		return
	}
	// Mixed ASC/DESC directions: emit index-friendly bounding-box + lexicographical OR branches
	baseParam := *paramIndex
	if dialect == DialectDollar {
		*paramIndex += count
	}
	nextColParam := func(colPos int) int {
		if dialect == DialectDollar {
			return baseParam + colPos
		}
		p := *paramIndex
		*paramIndex++
		return p
	}
	b.WriteByte('(')
	b.WriteString(orderCols[cols[0]])
	if desc[0] {
		b.WriteString(" <= ")
	} else {
		b.WriteString(" >= ")
	}
	writeParam(nextColParam(0))
	b.WriteString(" AND (")
	for i := 0; i < count; i++ {
		if i > 0 {
			b.WriteString(" OR (")
		}
		for j := 0; j < i; j++ {
			b.WriteString(orderCols[cols[j]])
			b.WriteString(" = ")
			writeParam(nextColParam(j))
			b.WriteString(" AND ")
		}
		b.WriteString(orderCols[cols[i]])
		if desc[i] {
			b.WriteString(" < ")
		} else {
			b.WriteString(" > ")
		}
		writeParam(nextColParam(i))
		if i > 0 {
			b.WriteByte(')')
		}
	}
	b.WriteString("))")
}
```

---

## 6. Single-`strings.Builder` Streaming SQL Renderer (`genrt/sql_stream.go`)

### 6.1. Dialect-Agnostic Condition & Assertion SQL Generation
1. **`condColPred` (declared conditions)**:
   The method generated for a cond of the statement calls `genrt.RowFuture.CondOf(desc, sqlPred, args...)` (`genrt.SliceFuture.CondOf` for `many`), which first checks that the future's operation is one of the statement `desc` (the descriptor identity: a cond applied to the future of another statement is a pipeline build error matching `ErrInvalidArgument` that names both `package.Statement`s, and the returned leaf is false), then adds `ColPred{SQL, Args}` to the operation's `RenderInput.ColPreds`. `sqlPred` is the constant the generator wrote, with an `genrt.PredMarker` byte (NUL, which the generator refuses in condition text) at the position of each entry of `args`: the renderer replaces each marker with the next placeholder (or, on the MySQL flavor, literal) and never searches the text for `?`, so a value can only go where the generator put a marker, and a marker count that differs from `len(args)` fails the render with `ErrInvalidArgument`; a statement whose descriptor has no `SlotColPreds` is a build error matching `ErrInvalidArgument`. `CondOf` is the one exported method of package `genrt` that takes SQL text, because generated code calls it; package `genrt` has no API promise and no `sqlgen` method takes SQL text. A multi-row operation with an empty collection (`genrt.QueueSliceNoop(p, desc)`) sends nothing but remembers `desc`, so the same check applies to its future. The call returns the leaf `{Kind: condColPred, Op, Col: k}` (k = its 1-based position). The generator emits `SlotColPreds` at the end of the statement's own top-level output column list (before `FROM` / the next clause of the main `SELECT`, or at the end of a `RETURNING` list, after any optional column), and removes it from a `DISTINCT` main `SELECT` and from a statement with a top-level `UNION` / `INTERSECT` / `EXCEPT`. Every renderer writes there `, CASE WHEN (<sqlPred>) THEN 1 ELSE 0 END AS _sqlgen_wc<k> ` per predicate, so the server evaluates it on every path, in the same statement: the placeholders are `$N` numbered after the arguments the operation sends (`colBase`; the values are appended), `?` under `DialectQuestion` (the values are inserted at the position of the slot, `colAt` = placeholders written before it, `spliceColArgs`), literals on the MySQL flavor (`MySQLFlavor.normalize` + `writeLiteral`; a value without a literal form makes the batch `ErrWireNotApplicable`). `renderPipelineBatch` builds the arguments on a copy of `op.Args` (never the pooled buffer) and `dropCondArgs` restores them, so a declined batch runs with the statement's own; the sequential path renders such an operation itself (`renderColPredSQL`, bypassing the statement cache). The scan reads the columns after the row's own (`RowScanner` wrapper `colPredScanner`) and records in `op.colFail[k-1]` any row whose value is not 1 (`NULL` included); `EvalGoFn` of the leaf is `!Skipped && RowCount > 0 && !colFail[k-1]`. Server-side the leaf streams `"COUNT(*) > 0 AND MIN(_sqlgen_wc<k>) = 1"` over `_sqlgen_op` (valid on PostgreSQL, CockroachDB, SQLite and MySQL without `BOOL_AND`); the MySQL flavor runs the `SELECT` once: it folds the column, while the rows are returned, into `@sqlgen_w<k>` (`SET @sqlgen_w<k>=1` before the statement, which is wrapped in a derived table `(SELECT _sqlgen_op.*, (@sqlgen_w<k> := @sqlgen_w<k> AND _sqlgen_op._sqlgen_wc<k>) FROM (<select>) AS _sqlgen_op)` so that the assignments run over the rows actually returned; a server without in-expression assignment declines with `FallbackServer`), and the leaf is `(@sqlgen_n<i>>0 AND @sqlgen_w<k>=1)`; over a `RETURNING` statement or a statement that is not a `SELECT` it declines with `FallbackStatement`. A leaf without operation or column is `FALSE`. Equal leaves (same kind, threshold and column) of one operation share a recorded leaf.
2. **`_sqlgen_cond` CTE** (and the `_sqlgen_chk` assertion CTE):
   *Evaluation guarantee:* both CTEs have side effects (an overflow error, `set_config`) and MUST run whenever the batch runs, even when `_sqlgen_op` yields zero rows. For operations with result columns the final statement is therefore `SELECT _r.* FROM (SELECT 1 AS _o[, (SELECT _ok FROM _sqlgen_chk) AS _a][, (SELECT _ok FROM _sqlgen_cond) AS _c]) AS _f CROSS JOIN LATERAL (SELECT * FROM _sqlgen_op WHERE _f._o IS NOT NULL[ AND _f._a IS NOT NULL][ AND _f._c IS NOT NULL]) AS _r`. A plain `FROM (SELECT 1, (SELECT _ok FROM ...)) AS _f JOIN _sqlgen_op ON TRUE` is forbidden: PostgreSQL prunes the unused `_f` columns and never evaluates the CTEs, so conditions are never recorded and assertions never fire. Verified on PostgreSQL 15/18 and CockroachDB by `internal/integration/wire_pg_test.go`.
   For operations WITHOUT result columns (plain exec) the final statement is `SELECT (SELECT COUNT(*) FROM _sqlgen_op) AS _cnt[, (SELECT _ok FROM _sqlgen_chk) AS _a][, (SELECT _ok FROM _sqlgen_cond) AS _c][, (SELECT _ok FROM _sqlgen_x<ID>) AS _x<ID> ...]`; the first column is the number of affected rows. *Every* guard CTE (`_sqlgen_chk`, `_sqlgen_cond`, every `_sqlgen_x<ID>`) MUST be read by the target list of the final SELECT in EVERY statement shape: PostgreSQL removes a CTE whose output is unused, and a `CROSS JOIN` against it that never references one of its columns counts as unused (an assertion that also fed an `If` condition used to commit although the caller was told it failed). Pinned structurally by `TestEveryGuardCTEIsReferencedByTheFinalSelect` (verb x result columns x assertion x conditions x gates) and proved on real engines by `TestRealEnginePipelineGuardMatrix`.
   Stream `", _sqlgen_cond AS (SELECT COUNT(*) AS _cnt, set_config('sqlgen.c"` + `condID` + `"', CASE WHEN ("` + `cond` + `") THEN 'true' ELSE 'false' END, true) = 'true' AS _ok FROM _sqlgen_op)"`.
   *Compound conditions across operations:* `Pipeline.If` binds the condition (`bindCond`, a copy; the caller's value is never modified). The condition is rendered by its root operation, the latest operation of its leaves. A leaf over a DIFFERENT operation is not evaluated by the root's statement (that would count the root's rows); its own operation records it in an extra CTE `_sqlgen_l<ID>` (`OpDecorators.LeafRecs`, one record per distinct leaf and operation, IDs drawn from the same counter as condition IDs) as `set_config('sqlgen.l<ID>', CASE WHEN (<leaf>) THEN 'true' ELSE 'false' END, true)`, read through the usual guard column `(SELECT _ok FROM _sqlgen_l<ID>) AS _l<ID>`. The root renders such a leaf as `COALESCE(current_setting('sqlgen.l<ID>', true) = 'true', false)`; a leaf of the root itself uses its own `_sqlgen_op`. A leaf over an operation with branch gates is rendered `CASE WHEN (<gates>) THEN (<leaf>) ELSE FALSE END` (NULL gates count as closed) so that an operation that did not run is FALSE, also under `NOT`, exactly like `PipelineCond.EvalGoFn`; a leaf without an operation is `FALSE`. Proved against the sequential path by `TestRealEnginePipelineCompoundConditions` and the differential fuzz.
3. **`_sqlgen_chk` CTE & `IsAbort` guard error**:
   - A guard fails its statement with an error that can be told apart from every error the caller's own statement may raise (a genuine integer overflow, SQLSTATE 22003, must surface as the database error, exactly as on the sequential path). In `DialectDollar` the guard casts a text carrying a marker to an integer: assertion `('sqlgen:assert:' || COUNT(*)::text)::int` as the `ELSE` branch of the `_sqlgen_chk` CASE, abort `('sqlgen:abort:' || (SELECT COUNT(*))::text)::int` (constant `wireAssertMarker` / `wireAbortMarker`). PostgreSQL answers `invalid input syntax for type integer: "sqlgen:assert:3"` (22P02), CockroachDB `could not parse "sqlgen:assert:3" as type int ...` (22P02); the marker names the guard and an assertion's marker carries the actual row count.
   - This MUST NOT be a constant expression: PostgreSQL constant-folds constants at plan time even inside an unreached `CASE` branch, which would make every guarded statement fail unconditionally (an earlier constant overflow guard did, and `-9223372036854775808::bigint` parses as `-(9223372036854775808::bigint)`, whose cast already overflows). The aggregate (`COUNT(*)`, or the scalar subquery `(SELECT COUNT(*))` for an abort, which has no FROM) defers evaluation to the moment the branch is taken. Verified against real PostgreSQL 15/18 and CockroachDB (`internal/integration/wire_guard_test.go`, `internal/integration/wire_pg_test.go`).
   - `TranslateWireError(op, err)` translates ONLY errors whose SQLSTATE (when the driver exposes one) is 22P02 and whose message carries the operation's own marker: `sqlgen:abort:` on an `IsAbort` operation becomes `op.AbortErr`; `sqlgen:assert:<n>` on an operation with `AssertRows >= 0` becomes `*AssertionError{Want, Got: n, GotKnown: true}`. Every other error, a genuine overflow included, is returned unchanged.
   - In `DialectQuestion`: `"ABS(-9223372036854775808)"`, a constant integer overflow (SQLite; MySQL/MariaDB have no wire path since the pipeline SQL also relies on PostgreSQL-only `set_config`/`current_setting`). Neither can carry a marker in an error message, so `renderPipelineBatch` flags every guarded operation it rendered for a non-`$N` dialect (`PipelineOp.overflowGuard`) and `TranslateWireError` then recognises that overflow (`SQLSTATE 22003`, `integer overflow`, `bigint out of range`) on such an operation as the guard. This is what the example suites' SQLite-backed simulated wire driver relies on; operations rendered for `$N` never do.

### 6.2. Provable Upper-Bound Byte Estimator (`estimateOpBytes`)
`estimateOpBytes(desc *QueryDescriptor, in *RenderInput, dec *OpDecorators) int` MUST compute a strict upper bound (`estimateOpBytes >= len(renderedSQL)`):
- Per `BranchGate`: `56` bytes.
- Per `SlotScalar`: `12` bytes.
- Per `SlotSlice` of length $L$: `12 * L` bytes.
- Per `SlotTupleSlice` of length $R$ with tuple segments $S_0 \dots S_F$: `R * (4 + sum(len(S_j) + 12))` bytes.
- Per `SlotSelectCols`: `sum(len(expr) + 2)` across all `desc.SelectColExprs`.
- Per `SlotOrder`: `sum(len(col) + 6)` across all `desc.OrderCols`.
- Per `SlotSeek`: if `!in.HasSeek`, `4` bytes; if `in.HasSeek` with $K = \text{len}(\text{desc.OrderCols})$ and `maxColLen = max(len(col))`, `(1 + K*(K+1)/2) * (maxColLen + 24) + 32` bytes.
- Per `SlotInsertValuesOpen` / `Close` and `SlotInsertTupleValuesOpen` / `Close`: when `len(in.BranchGates) > 0`, `96 + 56 * len(in.BranchGates)` bytes; when `len(in.BranchGates) == 0`, `16` bytes.
- Per `SlotBranchGuardOpen` / `Close` / `Where` when `len(in.BranchGates) > 0`: `16 + 56 * len(in.BranchGates)` bytes.
- Per `SlotColPreds`: `64 + len(SQL) + 12 * len(Args)` per `in.ColPreds` entry (`estimateMySQLOpBytes` adds the literal bound of the arguments once per copy of the statement).
- For `VerbSelect` wrapper when `len(in.BranchGates) > 0`: `48 + 56 * len(in.BranchGates)` bytes.
- For `dec.IsAbort`: `144 + 56 * len(in.BranchGates)` bytes (the whole statement).
- For `dec.AssertRows >= 0`: `400 + 56 * len(in.BranchGates)` bytes (the CTE, its guard error and the guard's column in the final SELECT).
- For `dec.ProduceCond != nil`: `480 + dec.ProduceCond.estimateBytes(len(in.BranchGates))` bytes, and the same for every `dec.ExtraConds[i]` and `dec.LeafRecs[i]` (a leaf costs `80`, plus `48 + 56 * len(in.BranchGates)` when gated).
- Per `SlotScalar` / tuple field when `len(in.BranchGates) > 0`: `len(Cast) + 2` extra bytes (see §4.5).
- These constants are verified by `TestEstimateOpBytesCoversEveryPipelineOpShape`, which renders every verb × assertion × condition × gate-count × dialect shape and requires `estimateOpBytes >= len(rendered)`.

---

## 7. 16-Shard Two-Tier W-TinyLFU + SLRU Statement Cache (`genrt/cache.go`, `cache_policy.go`, `cache_batch.go`, `tx_stmt_cache.go`)

### 7.1. 4-Bit `tinyLFUSketch` Implementation
```go
type tinyLFUSketch struct {
	table        [256]uint64 // 256 * 16 nibbles = 4,096 4-bit counters (2 KB inline)
	additions    uint32
	sampleWindow uint32
}

func (s *tinyLFUSketch) init(sampleWindow uint32) {
	if sampleWindow < 512 {
		sampleWindow = 4096
	}
	s.sampleWindow = sampleWindow
}

func (s *tinyLFUSketch) increment(h uint64) uint8 {
	s.additions++
	if s.additions >= s.sampleWindow {
		for i := range s.table {
			s.table[i] = (s.table[i] >> 1) & 0x7777777777777777
		}
		s.additions = 0
	}
	var minVal uint8 = 15
	for i := uint(0); i < 4; i++ {
		idx := ((h >> (i * 12)) ^ (h * (uint64(i)*0x517cc1b727220a95 + 1))) & 4095
		wordIdx := idx >> 4
		shift := (idx & 15) << 2
		val := uint8((s.table[wordIdx] >> shift) & 0xF)
		if val < 15 {
			val++
			s.table[wordIdx] = (s.table[wordIdx] & ^(uint64(0xF) << shift)) | (uint64(val) << shift)
		}
		if val < minVal {
			minVal = val
		}
	}
	return minVal
}

func (s *tinyLFUSketch) estimate(h uint64) uint8 {
	var minVal uint8 = 15
	for i := uint(0); i < 4; i++ {
		idx := ((h >> (i * 12)) ^ (h * (uint64(i)*0x517cc1b727220a95 + 1))) & 4095
		wordIdx := idx >> 4
		shift := (idx & 15) << 2
		val := uint8((s.table[wordIdx] >> shift) & 0xF)
		if val < minVal {
			minVal = val
		}
	}
	return minVal
}
```

### 7.2. Strict `partialBytes` Accounting Invariant & Singleflight Promotion
1. **`partialBytes` Accounting Invariant**:
   For every shard, `shard.partialBytes` MUST equal the exact sum of `len(e.sqlStr)` across all entries currently residing in `shard.partialProb` or `shard.partialProt`:
   $$\text{shard.partialBytes} \equiv \sum_{e \in \text{partialProb} \cup \text{partialProt}} \text{len}(e.\text{sqlStr})$$
   - Linking an entry into `partialProb` or `partialProt` (on Tier-1 admission or Tier-2 $\rightarrow$ Tier-1 demotion) adds `len(e.sqlStr)` to `shard.partialBytes`.
   - Unlinking an entry from `partialProb` or `partialProt` (on Tier-1 $\rightarrow$ Tier-2 promotion or Tier-1 eviction) subtracts `len(e.sqlStr)` from `shard.partialBytes`.
   - Moving an entry between `partialProb` and `partialProt` leaves `shard.partialBytes` unchanged.
2. **Singleflight Promotion (`entry.preparing`)**:
   - When a Tier-1 entry qualifies for promotion to Tier 2 (`freq >= promoteThreshold` and beats `preparedVictim`), the first goroutine sets `entry.preparing = true` under `shard.mu` before unlocking to call `db.PrepareContext(ctx, cachedSQL)`.
   - Any concurrent goroutine hitting the same `entry` while `entry.preparing == true` does NOT call `db.PrepareContext`, increments `partialHits`, and executes `cachedSQL` immediately without blocking.
   - When `promoteThreshold == 1` (prepare on first sight), a cache miss inserts `entry` into `byKey`/`bySQL` and `partialProb` with `entry.preparing = true` under `shard.mu` *before* calling `db.PrepareContext(ctx, sqlStr)` so concurrent misses on the same cold key never duplicate `PrepareContext` calls.
3. **`ManagedStmt` Reference-Counted Lifecycle**:
   - `newManagedStmt(stmt, 2)` initializes `refs = 2` when promoted (`1` for Tier-2 residency + `1` for the active caller).
   - `StmtCache.Query` returns `(*sql.Rows, Call, error)` and `QueryRow` `(*sql.Row, Call, error)`; the `Call` holds the `*ManagedStmt` (and the observer's unit, §8 item 6). If `QueryContext` returns an error, `StmtCache.Query` releases the statement immediately. Otherwise the caller ends the call: `ReleaseRows` closes `rows` first and then releases the statement, `Call.EndRow` does the same for a single row.
   - `TxStmtCache` holds an internal `*txState` with `heldMS []*ManagedStmt`. Calling `stmtFromManaged(ctx, ms)` acquires `+1` ref on `ms` on first bind in that transaction. All held refs are released deterministically in `txCache.Close()` AND via `runtime.AddCleanup(tc, (*txState).releaseAll, state)`.

---

## 8. Single-Roundtrip `Pipeline`, `PipelineTx`, `If/Then/Else` & `TxRetryPolicy` (`genrt/pipeline.go`, `queue.go`, `flush.go`, `exec.go`, `tx_retry.go`)

1. **Wire-Pipelined Mode (`wire.TxPipeliner` / `wire.Pipeliner`)**:
   - `wire.TxPipeliner.ExecTxPipeline(ctx, txOpts, ops)` runs `BEGIN [isolation / read-only from txOpts]`, every operation and `COMMIT` in one round-trip. It is detected via `db.Conn` + `conn.Raw` (unwrapping `WrapConnector`'s wrapper) when the runtime owns the transaction: `PipelineTx` (via `RunPipelineTx`, which only *queues* in the user callback and begins the transaction when it flushes, retrying the whole attempt under `WithTxRetry`) and a standalone `Pipeline.Flush`. It also runs on a pool of one connection: until the batch gave the connection back, nothing else is asked of the pool. On any error the implementation leaves no transaction open on the connection (an extra `ROLLBACK` round-trip is allowed on the error path only; pgxwire needs none except on CockroachDB in a batch without `Try` blocks: its `COMMIT` follows a `Sync` of its own and rolls back, in the same round trip, a transaction a failure aborted) and reports a broken connection to the pool; an error raised by the `COMMIT`, and a transport or context error once the batch was sent, is wrapped in `*genrt.CommitError`; the runtime removes the wrapper and applies the commit-outcome rule (below). An error reading a result into Go (`ScanWireRows`, a decoding error) after every answer of the batch, its `COMMIT` included, was read is not a commit-time failure: the transaction committed, and the driver returns it wrapping `ErrCommittedResultUnreadable` (own transaction, no failed guard) or as is (user-managed transaction, or a failed guard rolled the batch back). So is a failure of the server or the connection behind the confirmed `COMMIT`, whatever its code: pgxwire takes the answer to the `COMMIT`, the batch's last statement, as the confirmation; mysqlwire with a summary result set behind the `COMMIT` takes the arrival of that result as it, and without one cannot see such a failure apart from one of the `COMMIT`. A batch of which anything was sent is never reported as `driver.ErrBadConn`, so `database/sql` cannot send it again.
   - `wire.Pipeliner.ExecPipeline(ctx, ops)` runs the operations only, inside the transaction the connection is in (a caller-owned `*sql.Tx`, reached via `WrapConnector` sentinel execution `tx.ExecContext(withPipelinePayload(ctx, payload), "--sqlgen:pipeline")` when `txCache != nil`; the caller commits or rolls back). On an idle connection the `pgxwire` implementation wraps the batch in `BEGIN ... COMMIT` itself, because the transaction-local `set_config` the condition recording relies on is rejected by CockroachDB outside an explicit transaction. A driver implementing only `wire.Pipeliner` gets `BeginTx` + one wire call + `Commit` for `PipelineTx`.
   - **Lazy `BEGIN` (pgxwire).** A transaction `database/sql` begins on a `pgxwire` connection sends nothing at `BeginTx` (`wire/pgxwire/tx.go`): its `BEGIN` goes at the head of the first batch (`ExecPipeline`, `ExecPipelineAfter`) or in-band statement sent in it, in the same write, and on its own ahead of anything pgx runs (the application's SQL, a prepared statement). A transaction that sends nothing sends no `COMMIT`/`ROLLBACK` either. A `BEGIN` that failed fails every later statement of the transaction before it is sent, and its `Commit` with `pgx.ErrTxCommitRollback`; one not sent because nothing was (`SafeToRetry`) stays pending. `ExecTxPipeline` refuses a connection whose transaction is open, its `BEGIN` sent or not.
   - **Commit outcome.** `commitFailure` (genrt/commit.go) is the one rule for every COMMIT the runtime sends (`InTx`, `PipelineTx`, a standalone flush, `genrt.CommitTx` in generated chunked statements, and a `*genrt.CommitError` of a wire driver): unknown (`ErrCommitOutcomeUnknown`, which wraps the cause and is never retried) unless there is positive proof that nothing was committed: no COMMIT sent (`sql.ErrTxDone`, `SafeToRetry`), or a server code that means rolled back (an allow-list per engine family; an unlisted code is unknown). A context found ended before COMMIT is sent is returned as is, after a rollback.
   - **Admission.** Each level of a transaction scope (`txScope.gate`) counts the statements, pipeline runs and nested transactions it has admitted. `runManaged` closes the level when the callback returns or panics (nothing more is admitted: `sql.ErrTxDone`), waits for the admitted work (bounded by the transaction's context) and only then reads the scope's failure and commits or rolls back. An admitted pipeline run or nested `PipelineTx` completes: admission is what counts, and a level closed in the meantime waits for it. A nested `PipelineTx` that fails and still held its admission when the level around it was closed dooms that level, the look at the closed flag and the release being one step (`leaveRun`). A nested `InTx` still running is not waited for and aborts the transaction (the statements it has in flight are waited for). A registry scope released while work is in it stays registered until the last unit leaves. Generated code brackets work that outlives its admission with `genrt.BeginParts(txCache, outlives).End()`: an operation of several statements (a chunked statement, a Stream), and a statement that returns rows (a `Seq`, the `QueryRow` and scan of a single-row statement), from before it is run until after `genrt.ReleaseRows` or `genrt.Call.EndRow` saw how reading them ended. One under way when the level is closed is not waited for but aborts the transaction, at every depth: `database/sql` closes its rows during the commit and drops the error, and on the MySQL family a deadlock met there has already rolled the transaction back, so that the `COMMIT` succeeds and commits nothing. For the same reason a single-row scan that fails with an error of `database/sql` itself (`sql: ...`: `Row.Scan` discards what draining the result says) dooms a managed scope on every engine but PostgreSQL, CockroachDB and SQLite, which refuse the `COMMIT` of a transaction they ended (`Call.EndRow`).
   - **Wire flavors.** A pipeliner that implements `wire.Flavored` (`WireFlavor() WireFlavor`) says how its batch must be rendered; one without it is `WireFlavorPostgres`. For `WireFlavorMySQL` the runtime does NOT pre-render `ops[i].SQL`: the connection calls `genrt.RenderMySQLBatch(ops, MySQLRenderOptions{Flavor, InTx, TxOpts})` (it knows the time zone and character set of the literals, whether the caller's transaction is open, and `max_allowed_packet`). That renders ONE multi-statement text per batch (`MySQLBatch.SQL`; `ops[i].SQL` is the part of it that belongs to operation i): `SET @sqlgen_p=-1;` then, per operation, `SET @sqlgen_p=<i>;`, the core statement with the arguments INLINED as literals by the renderer (`MySQLFlavor.writeLiteral`; the placeholders are slots of the descriptor, so no text is ever searched for `?`) and every branch gate / failure gate rendered as `@sqlgen_c<ID>=1|0` / `@sqlgen_f<0`, `SET @sqlgen_n<i>=ROW_COUNT()` (or `FOUND_ROWS()` after a SELECT, or a `(@sqlgen_k:=@sqlgen_k+1)` counter column after a MariaDB `RETURNING`), an assertion as `SET @sqlgen_f=IF(@sqlgen_f<0 AND (gates) AND NOT (@sqlgen_n<i><=>want), i, @sqlgen_f)`, an Abort as the same without the count test, every condition as `SET @sqlgen_c<ID>=COALESCE(expr,0)` (leaves recorded for a compound condition as `@sqlgen_e<ID>`, never `@sqlgen_l<i>`, which holds the key the INSERT at operation i generated: condition IDs and operation indexes overlap; a declared-condition leaf reads `@sqlgen_w<k>`, folded from the rows the SELECT returned), one assignment per `SET`, and every `@sqlgen_` variable assigned earlier in the SAME batch (session variables outlive a batch on a pooled connection). The batch ends with `COMMIT` (own transaction, no guard in the batch) or `SET @sqlgen_q=IF(@sqlgen_f<0,'COMMIT','ROLLBACK'); PREPARE/EXECUTE/DEALLOCATE`, then the summary row `SELECT @sqlgen_f, @sqlgen_n.., @sqlgen_c..`. The k-th row-returning operation is the k-th result set of the answer (`MySQLBatch.ResultSetOps`), the summary row follows. A failed assertion or Abort is NOT a server error: later operations are gated off, the transaction rolls back and `MySQLBatch.Apply(ops, summaryRow)` builds the same `*AssertionError` (with Got) / `op.AbortErr` the sequential path returns and fills `op.RowCount` / `CondVal` / `ExtraConds[].Val`. A database error of a statement is a real error; the recovery turn is `ROLLBACK; SELECT @sqlgen_p` (own transaction) and tells which operation it was (`@sqlgen_p == len(ops)` is the COMMIT: `*genrt.CommitError`, as when the position cannot be learned). Inside the caller's transaction (`InTx`, with an optional preamble: the savepoint statements of a nested transaction) the batch starts `SET @sqlgen_ac=(SELECT 1 UNION ALL SELECT 1 FROM DUAL WHERE @@autocommit=0);SET @sqlgen_b=<Batch>,@sqlgen_p=-2;SAVEPOINT sqlgen_sp_tx;RELEASE SAVEPOINT sqlgen_sp_tx;` (refused, 1305, when the server ended the transaction: nothing else runs), each preamble statement is preceded by `SET @sqlgen_p=-3-j`, an assertion operation runs after `SAVEPOINT sqlgen_sp_a<batch>_<i>` (named apart per batch of the connection), and the batch ends without COMMIT: `SET @sqlgen_p=n;SET @sqlgen_q=CASE @sqlgen_f WHEN i THEN 'ROLLBACK TO SAVEPOINT ...' ... ELSE 'DO 0' END; PREPARE/EXECUTE/DEALLOCATE; RELEASE SAVEPOINT <first>` then the summary. MySQL cannot prepare `ROLLBACK TO SAVEPOINT` (1295): there the CASE names a marker whose PREPARE raises 1064 (`MySQLBatch.GuardRaised`), and one more turn `RecoverySQL(op)` rolls back, releases and reads the summary. A database error is attributed by `SELECT @sqlgen_p,@sqlgen_b` alone (no ROLLBACK; a @sqlgen_b that does not name the batch means the server refused the whole text before running any of it, as TiDB does for a syntax error, or the first statement refused a session with autocommit off (1242), where SAVEPOINT would begin a transaction of its own: mysqlwire then declines, `RecoveryRan`; the end sets @sqlgen_p to CommitPos, so a failure of the summary is not taken for the last operation's); a position of the check (`NotInTx`), of the end (`CommitPos`), or no position at all, and any transport, context or unreadable-summary error, make mysqlwire close the connection (the server rolls the transaction back) and return an error wrapping `driver.ErrBadConn`. `RenderMySQLBatch` returns an error wrapping `ErrWireNotApplicable` for what the flavor cannot express: an argument that cannot be inlined (unsupported Go type, NaN, Inf), `RETURNING` on a server without it (MySQL), a column condition over a RETURNING statement, an isolation level without MySQL equivalent. The renderer pre-sizes its single `strings.Builder` with an upper bound of what it writes (literal sizes included), pinned by `FuzzEstimateMySQLOpBytesUpperBound` and the shape matrix.
   - For `WireFlavorPostgres`, calls `renderPipelineBatch(dialect, cache, ops)` to populate `ops[i].SQL` using at most 1 `strings.Builder`. `PipelineOp.WireResult()` tells a driver how to read each answer (command tag, scanned rows, guarded `(affected, ok)` row, discarded abort row). Conditions recorded by `set_config('sqlgen.c<ID>', ..., true)` are read back inside the same batch with `current_setting('sqlgen.c<ID>', true)`; several `If`s over one future record one condition each (`OpDecorators.ExtraConds`, CTE `_sqlgen_x<ID>`), and the driver reads each back (`ProducedCond.Val/Set`).
   - `Pipeline.Flush`/`Exec` called inside a `PipelineTx` callback returns `ErrFlushInPipelineTx`. A flush counts toward `CacheStats.WirePipelines` when a wire pipeliner ran it and `SequentialPipelines` when it ran statement by statement; an empty flush or one that fails while being built counts as neither.
   - `TranslateWireError` translates ONLY the guard's own marked error (see §6.1 item 3): `sqlgen:abort:` on an operation with `Decorators.IsAbort == true` into `op.AbortErr`, and `sqlgen:assert:<n>` on an operation with `Decorators.AssertRows >= 0` into a `*sqlgen.AssertionError` (matching `sqlgen.ErrAssertionFailed`) carrying the statement name (`op.Desc.Name`), the expected count and the actual count (`Got == n`, `GotKnown == true`). A genuine integer overflow (SQLSTATE 22003) or any other error of the caller's own statement passes through unchanged, identical to the sequential path.
2. **Sequential Fallback Mode (`*sql.DB` / `*sql.Tx`)**:
   - Executes operations sequentially through `StmtCache` (using Tier-2 prepared statements).
   - **If chains** (`genrt.If`, `IfChain.ElseIf` / `Else`) are sugar over `BranchGates`, so every path (sequential, PostgreSQL and MySQL wire flavors) needs nothing else: arm k of a chain is gated on the enclosing gates, then every earlier arm's condition `WantTrue: false`, then its own condition `WantTrue: true`; the `Else` arm on the enclosing gates and every condition false. Each arm's condition is produced (`produceCond`) like any `If` condition. A `*Pipeline` is a handle (`pipelineState` shared, plus the `branchScope` of its arm): `appendOp`, `If`/`ElseIf`/`Else` and `Flush` fail the pipeline (`ErrInvalidArgument`) when the handle's scope is not the running closure's (`pipelineState.cur`) or is closed. `IfChain.Taken(i)` is resolved at the end of `executePipelineOps` by evaluating each arm's gates.
   - **Try blocks** (`genrt/try.go`) leave the queue flat: `pipelineState.tries` holds the blocks in the order they were queued, each with the ranges `[begin, alt, end)` its body and its `Else` take among the operations, the If chains and the later blocks, and the gates around its `Try`; the queued operations carry nothing about them. The executor walks the ranges: a block whose gates fail is skipped whole; a body runs as a nested transaction of the pipeline's level (savepoint with its first statement); a verdict (failed assertion, `Abort`, unresolved forwarded argument) rolls it back and runs the `Else` range, any other failure dooms the transaction. Conditions over a block's outcome (`CondTryCommitted` / `CondTryRolledBack`) are evaluated from the block, and the queue-time rules keep what a block produced out of reach where the block may have been rolled back, so a wire flavor can lower a block to savepoint statements at its positions. The PostgreSQL flavor does (`genrt/try_wire.go`): `renderPipelineBatch` has each caught verdict (failed assertion, `Abort`, unresolved argument) recorded in the block's outcome instead of raised, and attaches to the rendered operations the statements of the blocks (`PipelineOp.Try`: savepoints, the deliberate verdict and skip errors raised from what was recorded, the checks of the recorded outcome behind each recovery, `Sync` boundaries that cut the batch into segments), which a driver implementing `wire.TryPipeliner` (pgxwire) sends in one round trip; the executor then replays the walk over the results (`runOp` in wire mode reads verdicts off the operations). The MySQL flavor does too (`genrt/mysql_try.go`, own-transaction batches only): `RenderMySQLBatch` gives each block a state variable `@sqlgen_t<n>` that its caught verdicts go to and that gates the statements of its body and `Else`, and ends the block with a prepared `ROLLBACK TO SAVEPOINT`. Where the server refuses to prepare that statement (MySQL), the end prepares a text that is not SQL instead, and the driver resumes after the error with `MySQLBatch.TryResume`, at the cost of one more round trip per block rolled back. Other drivers are not handed such a pipeline (`FallbackTry`), nor is one with an operation that sends nothing but carries an assertion in a block (`prepareNoOps`, `FallbackStatement`).
   - Evaluates `BranchGates` in Go via `cond.EvalGoFn()`: if any gate is false, calls `op.OnSkipped()` (the future then reports `ErrBranchNotTaken`: that error is the only way a future says "my operation did not run", there is no `Skipped()` accessor) and skips database execution for that operation.
   - **NoOp operations** (`PipelineOp.noOp`, queued by `Pipeline.QueueExecNoop` / `QueueSliceNoop[T]`: an empty `INSERT ... VALUES` collection). They take part in branch gating and conditions like any operation (zero rows affected, `Skipped` when gated off) but have no statement. At flush, first the assertion of every NoOp outside any branch (`len(Input.BranchGates) == 0`) and `Try` block is decided client-side against `RowCount == 0`: a passing one is cleared (`AssertRows = -1`), a failing one returns its `*AssertionError` (`Got: 0, GotKnown: true`) before anything is sent, and the NoOp's own future reports that same error (its `OnDone` receives it, on this path and on the sequential one, like any failing operation). Then: if every operation is a *plain* NoOp (no `AssertRows`, no `ProduceCond`/`ExtraConds`/`LeafRecs`) the pipeline resolves them without touching the database (no connection, no transaction, nothing counted in `CacheStats`); otherwise a NoOp that still carries an assertion (inside a branch or block) or a condition forces the whole pipeline onto the sequential path (`noWire`; a pipeline with a block is never handed to a driver and keeps that as its counted reason), where it resolves with `RowCount == 0` in order; otherwise the NoOps are removed from the slice handed to `wire.Pipeliner` / `wire.TxPipeliner` (`wireOps`) and the results the driver wrote are copied back. A wire driver therefore never sees a NoOp.
   - If an active `IsAbort` operation is reached, returns `op.AbortErr` (triggering `tx.Rollback()`).
   - **Row count of a single-row operation** (`PipelineOp.IsSingleRow`): `min(rows matched, 1)` on every path, for assertions, row count conditions and `AssertionError.Got`. The sequential path scans the first row only (all of them when the operation has condition columns, which every matched row must satisfy); the PostgreSQL flavor renders `LEAST(COUNT(*),1)` and the MySQL flavor `LEAST(@sqlgen_n<i>,1)`. A `ScanWireRows` of such an operation returns the capped count.
   - If an operation has `Decorators.AssertRows >= 0` and the actual affected/returned row count does not equal `AssertRows`, sets `op.Err` to a `*sqlgen.AssertionError{Statement, Package, Op, Label, Want: AssertRows, Got: RowCount, GotKnown: true}` (matching `sqlgen.ErrAssertionFailed`) and returns it. The implicit transaction of a standalone `Pipeline`, and `PipelineTx`, roll back; a pipeline bound to a user-managed `*sql.Tx` (`WithTx(tx).Pipeline(ctx)`) does not: the error is returned, the transaction stays usable, the writes of the operations before the failing one stay in it, and the caller owns the rollback. A `wire.Pipeliner` must provide the same for a failed assertion or `Abort` inside a transaction it did not begin: `pgxwire` takes a `SAVEPOINT` before each guarded operation in the same batch, releases the first one at the end, and on a guard failure (not on a database error of the caller's statement, which aborts a PostgreSQL-protocol transaction on every path) rolls back to the failing operation's savepoint (one extra round-trip, error path only). The failing operation's own effect is discarded there, whereas the sequential path has already run it.
3. **`IsRetryableTxError(err error, duringCommit bool) bool`**:
   - Returns `false` if `err == nil`, `errors.Is(err, context.Canceled)`, `errors.Is(err, context.DeadlineExceeded)`, `errors.Is(err, ErrAssertionFailed)`, or `errors.Is(err, ErrCommittedResultUnreadable)`.
   - If `err` is a lost connection (`errors.Is(err, driver.ErrBadConn)`, `errors.Is(err, io.EOF)`, `errors.Is(err, io.ErrUnexpectedEOF)`, a `net.Error`, or, anywhere in its chain, the exact text of `go-sql-driver/mysql`'s `ErrInvalidConn` (`invalid connection`) or `pgx`'s `ErrConnClosed` (`conn closed`)), returns `!duringCommit`: ahead of the `COMMIT` the transaction is lost with the connection, behind it the outcome is open. A wire driver therefore wraps in `*genrt.CommitError` every such error of a batch whose `COMMIT` may have reached the server and was not confirmed; one met behind the server's confirmation wraps `genrt.ErrCommittedResultUnreadable` instead, the transaction being known to have committed (`wire`).
   - Returns `true` for SQLSTATE `"40001"`, `"40P01"`, `"55P03"`, MySQL codes `1213` / `1205`, TiDB codes `9007` (write conflict) / `8022` (KV error safe to retry, at commit), SQLite codes `(code & 0xFF) == 5` or `6`, MariaDB `1020`, and matching error substrings.
   - It classifies an error a database call returned. The retry loop of `InTx` / `PipelineTx` applies it only to what the attempt's own `BEGIN`, statements and `COMMIT` returned; from any other error it accepts only a driver's typed transient code (`SQLState()`, a MySQL error number, a `modernc.org/sqlite` code).
4. **Transaction scopes** (`genrt/txscope.go`, `nested.go`): every `TxStmtCache` of one `*sql.Tx` shares a scope, a stack of levels: the transaction and the nested transactions open in it, each cache bound to the level current when it was made. A level admits work only while no level is open inside it. A failed `Pipeline.Flush` dooms a level sqlgen ends (`InTx`, every nested one; not a transaction the caller began); what a failed statement leaves of the level it ran in is per engine (`damageOf`, one rule for every level, DOCS 3.3): on PostgreSQL and CockroachDB every server error dooms the level; on MySQL, MariaDB and SQLite an error that only undoes its statement (a duplicate key, by default a lock wait timeout) dooms nothing, and the level is kept if its callback carries on. An error behind which only a rollback of the whole is left (a deadlock, SQLSTATE class 40 at any depth, a lost connection) poisons the whole transaction. A context error alone dooms no level on the server engines (the driver closes the connection, so the next statement finds it lost); SQLite is asked whether it rolled back. Finding no row (`sql.ErrNoRows`) dooms nothing. Rows that were not read to their end have their own rule (Admission, above). A nested level is a savepoint, named `sqlgen_sp<depth>_<n>`: `SAVEPOINT` is sent ahead of its first statement (a wire driver that implements `wire.PreamblePipeliner` takes it in the batch, as `genrt.Preamble`), `RELEASE` of a kept one is owed by the level around it until a later batch carries it, 16 are owed or the `COMMIT` covers it, and is sent at once when the `*sql.Tx` was handed out; `ROLLBACK TO SAVEPOINT` of an undone one is sent at once. A savepoint statement that fails poisons the transaction. A doomed scope refuses further statements with a `*sqlgen.TxFailedError` and is never committed. Generated code reports errors that surface while rows are read through `(*TxStmtCache).Observe`, `Call.EndRow` and `ReleaseRows`.
5. **Value forwarding (`Arg[T]`, `genrt/forward.go`)**:
   - DSL: a scalar parameter declared `:name:Arg[T]` (T scalar; not a slice, tuple, directive or `Arg`; not in `kind: subquery`; every occurrence `Arg` or none; on the `$N` dialect a T whose `pgCastForGoType` is empty or `text` must be followed by an explicit `::type` at every occurrence, a generate-time error otherwise). Only the Pipeline method takes `sqlgen.Arg[T]` (struct style: `<Name>PipelineParams`); `*Queries` methods and `<Name>Query` keep T. An `Arg` is unset (the zero value), a value (`Val`; `Null[T]()` is `Val[*T](nil)`) or forwarded, told apart by one pointer. The generated Pipeline method binds the Arg parameters through `expand<Name>PipelineParams` with `genrt.BindArg(pipeline, "<pkg>.<Name>", "<Field>", a)`: the value, or the `*argRef` marker after checking it (same pipeline; the producer's branch gates are a prefix of the consumer's). An unset `Arg` and a marker that fails a check set the pipeline's build error (`genrt.ArgumentError`), so the flush fails with it before sending anything; the no-op of an empty `VALUES` list binds the Arg parameters too. The method then queues the operation and calls `Pipeline.BindForwarded()`, which counts the markers into `PipelineOp.nRefs`. On `$N` every Arg slot carries `Slot.Cast` (the Go type's cast). `QueryDescriptor.ResultCols` / `ResultExpr` (kind one) name the single column `RowFuture.Arg` forwards.
   - Producers: `RowFuture.Arg()` (exactly one output column, else `ErrInvalidArgument`; sets `countRows`, so the sequential path reads the rows with `Query` and counts them) and `ExecFuture.LastInsertIDArg()` (`ErrInvalidArgument` on `DialectDollar`) append a `ValRec{ID, Col, Expr, LastInsertID}` to `OpDecorators.ValRecs` (`guarded()` is then true). Resolution rule, identical on every path: the producer ran and its statement returned exactly 1 row (a `kind: one` producer's `RowCount` is capped at 1, so the sequential path keeps the number matched apart) (and, for `LastInsertIDArg`, an id was generated); otherwise the consumer fails, when its gates are open, with `*ArgError{Statement, Op, Label, Producer, ProducerOp, ProducerLabel, Got, GotKnown, LastInsertID}` (`errors.Is(err, ErrArgUnresolved)`), naming the first unresolved value in argument order; the pipeline fails like an assertion.
   - Sequential: `executePipelineOps` calls `resolveRefs(op)` before `execSeq` of an operation with `nRefs > 0` (the markers in `op.Args` are replaced by the producers' values; the SQL is the plain statement's).
   - `WireFlavorPostgres` (`renderPipelineBatch`; DialectDollar only, `ErrWireNotApplicable` otherwise): a producer's statement gets the recorder CTE `_sqlgen_v<ID> AS (SELECT set_config('sqlgen.v<ID>', CASE COUNT(*) WHEN 1 THEN COALESCE('v' || MIN((col)::text), 'n') ELSE 'x' || COUNT(*)::text END, true) AS _ok FROM _sqlgen_op)`, read by the final SELECT like every guard. A consumer's slot renders `(CASE WHEN current_setting('sqlgen.v<ID>', true) LIKE 'v%' THEN substr(current_setting('sqlgen.v<ID>', true), 2) END)::<cast>` instead of `$N`; the later placeholders are renumbered and `op.Args` compacted (restored by `dropCondArgs` when the batch is declined). `op.CheckSQL` = `SELECT CASE [WHEN (<gates>) IS NOT TRUE THEN 1] WHEN COALESCE(left(current_setting('sqlgen.v<ID>', true), 1), '') NOT IN ('v', 'n') THEN ('sqlgen:ref:<ID>:' || COALESCE(current_setting(...), '?'))::int ... ELSE 1 END`, which the driver sends right before the operation (after its savepoint in a caller's transaction); `TranslateWireError` maps the marker to the `*ArgError` (Got from `x<n>`). `estimateWireOpBytes` bounds the op SQL plus its check.
   - `WireFlavorMySQL` (`RenderMySQLBatch`; needs `MySQLFlavor.Forwarding`, set by the mysqlwire probe `DO LAST_INSERT_ID(LAST_INSERT_ID());SELECT (@sqlgen_probe_v:=2),LAST_INSERT_ID(LAST_INSERT_ID())-LAST_INSERT_ID();`, else `ErrWireNotApplicable`): SELECT producer `SET @sqlgen_v<ID>=NULL;SELECT _sqlgen_op.*,(@sqlgen_v<ID>:=_sqlgen_op.<col>) FROM (<select>) AS _sqlgen_op;` (one extra trimmed column, `MySQLBatch.TrimColumns`); MariaDB RETURNING producer `..., (@sqlgen_v<ID>:=<expr>)` after the row counter; `LastInsertIDArg` producer (and every INSERT, for its key) `SET @sqlgen_lid=LAST_INSERT_ID();DO LAST_INSERT_ID(IF(@sqlgen_lid<>0,<max int64>,@sqlgen_lid));<insert>;SET @sqlgen_n<i>=ROW_COUNT();SET @sqlgen_v<ID>=IF(LAST_INSERT_ID()=<max int64>,0,LAST_INSERT_ID());DO LAST_INSERT_ID(IF(LAST_INSERT_ID()=<max int64>,@sqlgen_lid,LAST_INSERT_ID()))`; a producer's count is always in the summary. Consumer i: per distinct value `SET @sqlgen_r=IF(@sqlgen_f<0 AND (<gates>) AND NOT COALESCE(<resolved>,0),<ID>,@sqlgen_r);SET @sqlgen_f=IF(<same>,len(ops)+i,@sqlgen_f);` with resolved `@sqlgen_n<p>=1` (`AND @sqlgen_v<ID><>0` for an id), the statement itself gated on `@sqlgen_f<0`, its slots `@sqlgen_v<ID>`. `@sqlgen_r` is initialised and summarised when the batch has a consumer; `MySQLBatch.Apply` maps `@sqlgen_f` in `[len(ops), 2*len(ops))` to the consumer's `*ArgError`.
   - Documented differences (tests pin them): `LastInsertIDArg` of an INSERT that sets the AUTO_INCREMENT column explicitly (the driver reports the explicit value, `LAST_INSERT_ID()` does not change); on MariaDB the first row `Get()` reports for a SELECT producer with several rows (derived tables ignore ORDER BY). Not in v1: `ColArg` (a column of a multi-column row), `RowsAffectedArg`.
6. **Observer (`genrt/observe.go`, `trace_format.go`; DOCS 3.5, "Observing what ran")**:
   - `WithObserver(fn)` sets `StmtCache.obs` and, for good, the package flag `observing`. Every hook starts with `observing.Load()` (then the context or the cache), so a process with no observed cache pays one atomic load per unit and no allocation (pinned by an allocation test and `BenchmarkObserver`).
   - A unit is a `*unit` carried in the context the runtime passes down (never the caller's): `StmtCache.Query` / `QueryRow` / `Exec` and `ChunkRun` begin a call (`beginCall`) unless the context has a unit already (a pipeline's sequential statement, a chunked statement's group pipeline: they join it); `Pipeline.run` begins a `TracePipeline` / `TracePipelineTx` (`beginTrace`); `runManaged` begins one `TraceInTx` per attempt, and stores it in the scope's root level (`txScope.trace`), so that the units begun with a `TxStmtCache` of that transaction are adopted by it (`unit.adopt`, under its mutex) instead of being emitted. A generated read ends its call when it knows how reading ended: `Call.EndRow` for a single row, `ReleaseRows` for rows (the generated code counts them with `Call.Row`).
   - Statements are recorded where their text is final (`sent`, after rendering and the prepare decision; a pipeline operation's sequential record is kept per operation, `pipelineTrace.traced`); a wire batch's are read from the `PipelineOp`s after the flush (`SQL`, `Named`, `Skipped`, `RowCount`). Arguments are copied only with `WithObservedArgs` (`copyArgs` clones `[]byte`).
   - Turns: a connection implementing `wire.TurnCounting` counts through `genrt.TurnCounter` (a `net.Conn` wrapper: a write, then the first read that returns bytes, is one turn, as `internal/testdb.CountTurns`). `WrapConnector`'s wrapper points the counter at the unit of the context of every call that has one (`ResetSession`, `BeginTx`, `ExecContext`, `QueryContext`, `PrepareContext`, `Ping`, the pipeline calls) and, at `Connect`, the connection's own. `COMMIT` and `ROLLBACK` carry no context in `database/sql`: before them `runManaged` sends the sentinel `--sqlgen:observe` through the transaction (`trackTx`), which the wrapper answers without sending anything, after pointing the counter at the transaction's unit.
   - A unit ends at most once (`unit.ended`): with the error of its operation, with `errUnitPanicked` if the runtime's code unwinds through it, and with `TxRolledBack` for a transaction that panicked (the panic goes on). Two panics happen in generated code, outside the runtime: a scan that panics in a single-row read leaves `Call.EndRow` uncalled, so the call is never traced; a panic in the body of a loop over a `Seq` iterator reaches the iterator's deferred `ReleaseRows(..., nil)`, which ends the call as a loop that stopped (no error). Both are documented (DOCS 3.5) rather than caught: catching them would put a `recover` in every generated read. `fn` runs after the connection was released and the transaction ended, through `observer.emit`, which recovers a panic of `fn` (logged once). A trace holds at most `MaxTraceEntries` statements and units, and the units adopted by a transaction's unit at most `MaxTraceEntries` statements between them (`unit.nested`; `adopt` empties a unit past that into its `Omitted`); arguments are copied only for a statement the trace keeps (`unit.room`). On the MySQL flavor a wire operation's text is its slice of the batch, with the arguments inlined: `endTrace` records `BuildComposedSQL` (placeholders) instead.
   - `Trace.String` (`trace_format.go`) renders the unit as the SQL script it sent: block comments for the unit and each statement, the statement text whole, `;`-ended and indented (a skipped one that was sent, as every statement of a batch is, written like any other and annotated `skipped (gate false)`; one never sent, on the sequential path, as its comment only: `skipped, not sent`), `BEGIN;`/`COMMIT;`/`ROLLBACK;` of a transaction of its own, arguments in a comment. Comment text is put on one line and has `*/` and `/*` neutralized (PostgreSQL nests comments); the format is specified in DOCS 3.5 and pinned by golden and property tests (`trace_format_test.go`).
   - The internal/integration real-engine tests check that a trace's `Turns` equal the independent counter's on random units, and the README's traces are a golden test (`TestReadmeTraces`: the first outcome in full, the second as the diff of its comments).

---

## 9. Code Generator Specification (`generator.go`)

For each statement `<Name>` in `sqlgen.yaml`, `Generate` emits into a single `bytes.Buffer`:
1. Tuple structs (`<TupleStruct>`), `<tupleStruct>ChunkPool`, `compare<TupleStruct>`, and `is<TupleStruct>Sorted` (when `HasSort == true`).
2. 1D slice presort helpers `is<Type>AscSorted` / `is<Type>DescSorted` (when `HasSort == true`).
3. Output row struct (`<RowType>`) and, per statement with unconditional output columns, the mask type `<Stmt>Cols` (`uint64`) with its constants `<Stmt>Col<X>` (`1 << iota`) and `<Stmt>ColsAll`; per statement that declares `sqlgen.Order`, the types `<Stmt>Order` (`struct{ o genrt.Order }`), `<Stmt>OrderCol` / `<Stmt>OrderTerm`, the constants `<Stmt>OrderBy<Col>` and `<Stmt>OrderOf(terms ...<Stmt>OrderTerm)` (which calls `genrt.PackOrder(<number of sort columns>, terms...)`: a term for a column the statement does not have marks the order invalid) and (with `sqlgen.Seek`) the cursor type `<Stmt>Seek` (`struct{ s genrt.Seek }`; `genrt.Seek` has unexported fields: the order it was built under, canonical, and one value per sort column), `<Stmt>SeekKey` (one named, typed field per `sqlgen.Order` column), `<Stmt>SeekAt(order, key)` and, unless the result is a scalar without a row type, `<Stmt>SeekAfter(row <RowType>, order)`. The params struct holds `Sort <Stmt>Order`, `After <Stmt>Seek` and `SelectCols <Stmt>Cols`; the expansion fails with `sqlgen.ErrInvalidArgument` on a mask bit outside `<Stmt>ColsAll`, an invalid order, and a cursor whose order differs from the order of the call (`genrt.AppendSeekArgs` compares the canonical orders). Nothing is keyed by the row type: statements sharing a `result_type` may declare different `sqlgen.Order` lists, each with its own `<Stmt>SeekAfter`.
4. `<Name>Params` struct (when `StructArgs == true`, i.e. `args: struct`; `auto` is positional): the required parameters and, with the projection, `SelectCols`.
   For a statement with optional blocks (`options.go`): an internal `params<Name>` (the required fields, embedding `<Name>Params` in the struct style; one field per block-owned parameter; `blocks uint64`, the mask of the blocks switched on), the interface `<Name>Option` (unexported marker method) and, when a block holds an `Arg[T]`, `<Name>PipelineOption`, embedded in it; `newParams<Name>` / `newPipelineParams<Name>` apply `opts` by a type switch (a bit set twice, a nil or a foreign value is `genrt.ArgumentError`, carried by `genrt.NewInvalidQuery` in `<Name>Query` and by the build error of the pipeline). Once per distinct block name the file declares the value type `block_<Name>` and its constructor(s), shared by the statements that declare the same signature: options are values, with no closures and no reflection. In a positional statement with blocks and a projection `<Name>Cols` implements `<Name>Option` (masks are OR-ed).
   Every statement with optional blocks or composed queries passes `checkWrites` (`unfiltered.go`, DOCS section 2.5): each `UPDATE` / `DELETE` keeps, outside the blocks and ANDed with the rest of its `WHERE`, a comparison of a column of each table it changes with a value (an upsert or `REPLACE`: its new rows call only functions known to return one value, and where a query supplies them, that query keeps one on the table it reads, or the upsert's `ON CONFLICT` key takes a value; a `MERGE`, or a statement that starts with another verb (`TRUNCATE`, `CALL`, ...), never qualifies), unless `allow_unfiltered: true`, and each `SET` list is valid for every combination of blocks. The check reads literals, comments and quoted identifiers with `sqlLexer` only, and also requires the text that an absent or present block places side by side to give the same tokens as its pieces (`checkBlockJoins`).
5. Static `QueryDescriptor` (`<name>Desc`) and non-capturing `expand<Name>Args` function.
6. Currying constructors: `func <Name>Query(...) sqlgen.Query` (package-level only; stateless, so no `*Queries` method form), emitted only for `kind: subquery` and for `one`/`many` statements with `StmtVerb == VerbSelect` (a data-modifying statement cannot be embedded in a composition slot). The generated file never declares aliases or wrappers of runtime symbols (no `type Query = sqlgen.Query`, no helper of any runtime function): signatures spell `sqlgen.X`, and applications import `sqlgen` for the user-facing API. The only package-level names it declares are `Queries`, `Pipeline`, `New` and the per-statement names (`reservedTypeNames`).
7. Direct execution methods on `*Queries`:
   - `kind: exec`: `<Name>` (chunked when `CanBatch`), `<Name>Stream` (if `CanStream`).
   - `kind: one`: `<Name>`.
   - `kind: many`: `<Name>` and `<Name>Seq` (both chunked when `CanBatch`), `<Name>Stream`, `<Name>StreamSeq` (if `CanStream`; a `kind: exec` statement has `<Name>Stream` only). There are no other consumption or batch method variants: the base method chunks, and range-over-func or `sqlgen.AppendTo` consume any iterator.
8. Pipeline queuing method on `*Pipeline`: `func (p *Pipeline) <Name>(...) *sqlgen.ExecFuture` / `*sqlgen.RowFuture[<RowType>]` / `*sqlgen.SliceFuture[<RowType>]`.

---

## 10. User Documentation Specification (`DOCS.md`)

Because the Clean-Room Dogfooding Protocol (Section 11) requires users/sub-agents to build applications relying **exclusively on `DOCS.md` and the `sqlgen` CLI**, `DOCS.md` MUST be authored as a comprehensive, accurate, self-contained user manual containing:
1. **Quickstart & CLI Reference**: Exact `go run ./cmd/sqlgen -config sqlgen.yaml` and `//go:generate` usage, `-check` mode for CI, and full `sqlgen.yaml` schema reference.
2. **Complete SQL DSL Cookbook**: Copy-pasteable examples and exact rules for:
   - Inline output columns (`SELECT id:int64, expr AS alias:string`) and single-column vs. struct return types.
   - Scalar parameters (`:ID:int64`, `:Payload:[]byte`), parameter deduplication when the same parameter name appears multiple times in one statement, 1D slices (`:IDs:[]int64`), and multi-row tuple slices (`:Users:[]NewUser(OrgID:int64, Email:string, NOW())`).
   - Deadlock-prevention presorting (`:IDs:[]int64 ASC`, `OrgID:int64 ASC, Email:string DESC`), PostgreSQL `::type` casts inside `VALUES` tuples (`ID:int64::bigint ASC`), and a clear note that `RETURNING` rows of a presorted multi-row `INSERT`/upsert are returned in presorted order (verified on PostgreSQL/CockroachDB by `internal/integration/features_test.go`) while the caller's input slice remains unmutated, and that the returned order of `UPDATE`/`DELETE ... WHERE col IN (...) RETURNING` is unspecified.
   - Conditional blocks (`{?Name: ...}`) across `SELECT`, `JOIN`, and `WHERE`, and `SelectCols` bitmask projection (`UserColID | UserColEmail`).
   - Keyset pagination (`After:sqlgen.Seek` and `Sort:sqlgen.Order(col1, col2, id)`) and constructing sort orders via `<Stmt>OrderOf(<Stmt>OrderBy<Col>.Asc(), ...)`.
   - Runtime query composition (`<Name>Query(...)` passed into `Sub:sqlgen.Query` slots in `WITH` CTEs or `WHERE IN`).
3. **Generated Go API & Execution Modes Reference**:
   - Reading: `<Name>`, `<Name>Seq`, range-over-func, and `sqlgen.AppendTo`.
   - Chunking & Streaming: automatic chunking of the plain `<Name>`, `<Name>Stream`, `<Name>StreamSeq`, and `sqlgen.FromSeq` / `sqlgen.MapSeq2`; empty-collection rules (2.3).
   - Transactions & Retries: `q.WithTx(tx)`, `q.InTx(ctx, txOpts, fn, sqlgen.WithTxRetry(sqlgen.DefaultRetryPolicy()))`.
   - Pipelining & Conditional Control Flow: `q.Pipeline(ctx)`, `q.PipelineTx(...)`, futures (`ExecFuture`, `RowFuture[T]`, `SliceFuture[T]`), `.AssertRows(n)`, `.AssertFound()`, `p.If(cond, fn).ElseIf(cond, fn).Else(fn)`, the conditions a statement declares in `conds:` (`<Stmt>Where(fut).<Name>(...)`), `p.Abort(err)`, and `IfChain.Taken(i)`.
   - Cache Tuning & Observability: `WithMaxPreparedStmts`, `WithMaxSQLVariants`, `WithMaxBatchParams`, `q.WithPrepared(false)` (the one way to disable Tier-2 prepared statements; a non-positive `WithMaxPreparedStmts` is ignored), `q.CacheStats()`, and the observer (`WithObserver`, `WithObservedArgs`, `TraceTo`; §8 item 6). The Tier-1 byte budget (`defaultMaxPartialBytes`, 16 MiB) and the promotion threshold (`defaultPromoteThreshold`, 2) are fixed constants; the runtime tests reach them through test-only options (`genrt/options_test.go`).

---

## 11. Multi-Persona Clean-Room Dogfooding Protocol (`examples/`)

To validate ergonomics and documentation, the applications in `examples/` MUST be built from the user documentation and tested end-to-end.

### 11.1. The Clean-Room Information Barrier & Ergonomics Feedback Loop
1. **Information Barrier**:
   - When building each dogfooding package under `examples/`, the developer/sub-agent acting as the "sqlgen user" MUST rely **exclusively on `DOCS.md` and the compiled `cmd/sqlgen` binary** (generating `*_gen.go` by invoking `cmd/sqlgen` on the example's `sqlgen.yaml`).
   - The dogfooding packages MUST NOT import internal generator symbols or rely on undocumented runtime internals.
2. **Zero-Friction Ergonomics Loop**:
   - Any ambiguity in `DOCS.md`, unintuitive generated method signature, confusing compile-time error message, or awkward call-site boilerplate discovered while writing the dogfooding applications MUST be treated as a defect: fix `generator.go`, the runtime packages, and `DOCS.md`, regenerate `*_gen.go`, and re-verify.

### 11.2. The Examples
The examples show the recommended way and nothing else; each has a README with its reading order. [examples/README.md](../examples/README.md) indexes them.
- `examples/ledger`: transactions. `PipelineTx` with conditions (`conds:`), `If` / `ElseIf` / `Else`, `Abort`, guarded writes with `AssertRows(1)`, `InTx`, retries and idempotency keys (a replay is `ErrKeyUsed`).
- `examples/directory`: one search statement with optional blocks, `sqlgen.Order`, `sqlgen.Seek` keyset pagination and a `SelectCols` mask.
- `examples/marketplace`: independently owned modules composing queries and sharing transactions and round trips on PostgreSQL 18.

The two small ones run offline on SQLite; their tests are `Example` functions with checked output.

### 11.3. The Regression Fixtures (`internal/testfixtures`)
Applications whose tests pin sqlgen's behaviour; they are not documentation.
- `clearing`: three levels of composed subqueries, optional blocks, four-column keyset pagination checked against a model, conditions, and a concurrent clearing run on both the sequential and the `wire.Pipeliner` path with conservation invariants; column mask, order and cursor misuse; benchmarks.
- `inventory`: bulk lookup by composite key, batch promotion, a streaming archive (`Seq` to `MapSeq2` to `Stream`), projections, empty and nil collections.

---

## 12. Exhaustive Testing Discipline: Unit, Fault-Injection, PBT & Fuzzing

### 12.1. Six Engineering Verification Oracles
1. **AST & Static Invariant Gate (`TestSingleStringsBuilderASTAudit`)**:
   - Parse `genrt`'s `model.go`, `runtime.go`, `sql_stream.go`, `cache.go`, `pipeline.go` and the files split from those two (`cache_batch.go`, `cache_policy.go`, `tx_stmt_cache.go`, `cond.go`, `conn.go`, `exec.go`, `flush.go`, `future.go`, `if_chain.go`, `queue.go`, `tx_retry.go`, `wire_errors.go`), `generator.go`, and all generated `*_gen.go` files using `go/parser` and `go/ast`.
   - Assert `reflect` is never imported.
   - Assert `strings.Builder` is instantiated ONLY inside `BuildComposedSQL` (1) and `renderPipelineBatch` (1).
   - Assert `fmt.Sprintf`, `strings.Join`, and `bytes.Buffer` are never called in `genrt/sql_stream.go`.
2. **12-Schema Compilation Isolation Gate (`TestCompilationIsolationMatrix`)**:
   - Generate and type-check (`go/types`) 12 minimal orthogonal schemas (1 statement each: static `exec` 0 params, static `exec` 2 params, static `one` 1 col, static `one` 3 cols, `many` with `SelectCols` only, `many` with `WHERE` flag only, `many` with `SELECT`+`WHERE` flags, `exec` with 1D `ASC` slice, `exec` with tuple `ASC` slice, `many` with `Order` only, `many` with `Seek`+`Order`, `subquery` only) to guarantee zero unused imports or variables in any feature subset.
3. **Property-Based Testing (PBT) Suite (`runtime_test.go` & `generator_test.go`)**:
   - **PBT 1 (`TestPropertyEstimateOpBytesStrictUpperBound`)**: Across 2,000 randomized descriptors, slice/tuple lengths, flags, sort specs, and pipeline decorators, assert `len(renderedSQL) <= estimateOpBytes(...)`; `TestBuildComposedSQLAllocatesOnlyItsString` pins `testing.AllocsPerRun <= 1`.
   - **PBT 2 (`TestPropertyKeysetPaginationEquivalence`)**: Across 250 duplicate-heavy rows, all 16 sort-direction masks ($\{\text{ASC}, \text{DESC}\}^4$), and page sizes `1, 2, 7, 25, 250, 500`, assert keyset pagination returns the exact same row sequence as unpaginated SQL `ORDER BY`.
   - **PBT 3 (`TestPropertyPresortImmutabilityAndMonotonicity`)**: Across 500 randomized slice/tuple inputs, assert the caller's slice is never mutated and the emitted parameter sequence is strictly monotonic under the declared `ASC`/`DESC` comparator.
   - **PBT 4 (`TestPropertyBatchChunkDecompositionConservation`)**: Across batch sizes `1..25,000` and randomized promoted Tier-2 sizes (which must not influence the plan), assert $\sum \text{chunk}_i == N$, $\text{chunk}_0 == N$ when $N \le N_{\text{chunk\_max}}$, and every $\text{chunk}_i \times F + S \le \text{MaxWireParams}$.
   - **PBT 5 (`TestPropertyPipelineWireVsSequentialParity`)**:
     - Note on SQLite vs. PostgreSQL CTE Grammar: PostgreSQL/CockroachDB (`DialectDollar`) supports data-modifying CTEs (`WITH _sqlgen_op AS (UPDATE ...)`), whereas SQLite's grammar forbids `UPDATE`/`INSERT`/`DELETE` inside a `WITH` clause.
     - Therefore: (a) Test the exact PostgreSQL `renderPipelineBatch` CTE SQL generation (`WITH _sqlgen_op AS (...)`, `_sqlgen_chk`, `_sqlgen_cond`, `SlotBranchGuard`, `SlotInsertValuesOpen`) and wire-scanning state machine using the `DialectDollar` `mockdriver` `wire.Pipeliner`, and (b) For live SQLite differential parity between `wire.Pipeliner` and sequential `*sql.Tx`, implement a SQLite `wire.Pipeliner` test adapter that executes the queued `PipelineOp` batch over the SQLite connection (evaluating `SlotBranchGuard` / `SlotInsertValuesOpen` directly in SQLite SQL and recording `_sqlgen_cond` via connection-scoped SQLite custom functions `set_config` and `current_setting`), asserting identical database state and future outcomes between `wire.Pipeliner` and sequential `*sql.Tx`.
   - **Real-engine differentials (`internal/integration/`, PostgreSQL 15/18 + CockroachDB, pgxwire vs plain pgx, in `PipelineTx`, standalone `Flush` and a user-managed tx)**: `TestRealEnginePipelineWireMatchesSequential` (named scenarios), `TestRealEnginePipelineGuardMatrix` (statement kind x assertion x 0-3 conditions x row present/absent), `TestRealEnginePipelineCompoundConditions` (conditions over several operations), `TestRealEnginePipelineUserOverflowIsNotAnAssertion`, `TestRealEnginePipelineUserTransactionAfterFailure`, `TestRealEnginePipelineArgumentsMatchPreparedStatements` (Go type x column type), and the seeded, bounded `TestRealEnginePipelineDifferentialFuzz` (a fixed seed, so a gate run is deterministic; `SQLGEN_FUZZ_SEED=<n>` chooses another and `SQLGEN_FUZZ_SCALE` grows the case counts; a failure prints the seed and the generated pipeline). The oracle is always the sequential path. The MySQL-protocol counterparts (`internal/integration/wire_my_*_test.go`, MySQL 8.4/9.7 and MariaDB 10.11/12.3, mysqlwire vs plain go-sql-driver) are `TestRealEngineMySQLPipelineWireMatchesSequential`, `TestRealEngineMySQLPipelineGuardMatrix`, `TestRealEngineMySQLPipelineCompoundConditions`, `TestRealEngineMySQLPipelineArgumentLiterals` (Go type x column type x 9 session variants incl. NO_BACKSLASH_ESCAPES, ANSI_QUOTES, latin1, gbk, binary, a non-UTC loc, utf8mb4_bin) and `TestRealEngineMySQLPipelineDifferentialFuzz` (statements limited to what the engine supports: no RETURNING on MySQL, INSERT/DELETE only on MariaDB).
   - **Seeded differential tests of the generated code against an in-memory oracle (`internal/integration/fuzz_*_test.go`, all seven server engines, each also through `pgxwire` on the PostgreSQL protocol, plus in-process SQLite)**: three generated fixtures with the same statements (`fzpg`, `fzmy`, `fzsl`; rendered with their Go adapters from one template each by `internal/integration/fixtures`, so they cannot drift (`make check` verifies)) over one table, driven through the engine-agnostic `fzAPI`. The oracle is plain Go over rows the test wrote and reads back with hand-written SQL, never through the product. Every case derives from one seed: a fixed one, so the gates are deterministic, or `SQLGEN_FUZZ_SEED=<n>` (the nightly runs draw a fresh one and print it, and a failure prints it, so it replays; `SQLGEN_FUZZ_SCALE=<n>` multiplies the case counts for soak runs). The tests run in parallel, each (and each shard of the long ones) on a database of its own. Covered: all 256 combinations of eight `{?Name:}` blocks (shared scalars, 1D and tuple slices, NULL-able columns, enabled-but-empty lists -> `ErrEmptySliceParam`, disabled blocks ignoring their parameters) on the default, prepare-early and tiny evicting caches; every `SelectCols` subset; multi-row inserts (presorted ASC/DESC, unsorted, literal tuple templates; base method, `Stream`) and `IN` / tuple-`IN` lookups at sizes around the chunk boundary with small `WithMaxBatchParams` budgets; keyset pagination over random `Order` specs of 0..12 columns (mixed directions, tie-breaker named, implied or mid-list, int64 extremes, direction-flipped twin, random cursors) walked page by page against the oracle's total sort; composed sub-queries to depth 3 with flags, a slot referenced twice, conditional JOIN/columns; `UPDATE` / `DELETE` with `IN` lists (base method, chunked) and every supported `RETURNING` form; user transactions (`WithTx`) with commit and rollback; `Seq` iterators with range-over-func and `sqlgen.AppendTo` including early exit and cancelled contexts (no connection left checked out); concurrent readers sharing one `Queries`; SQL-looking and non-ASCII strings round-tripping. Text columns hold lowercase ASCII only because engines collate text differently; every other sort key is numeric.
4. **Native Go Fuzzing Suite (`testing.F`)**:
   - `FuzzParseSQL` (`parse_internal_test.go`): seeded with valid and malformed annotated SQL, including every retired spelling; asserts zero panics and that whatever `Generate` accepts is syntactically valid Go.
   - `FuzzParseYAML`: Fuzzes `ParseYAML` across arbitrary byte inputs; asserts zero panics.
   - `FuzzEstimateOpBytesUpperBound`: Fuzzes SQL rendering inputs; asserts `len(sql) <= estimateOpBytes`.
   - `FuzzVariantKeyAndSubqueryShapeBijectivity`: Fuzzes `MakeVariantKey` and `computeSubqueryShape`; asserts zero collisions whenever `isExact() == true`.
   - `FuzzStmtCacheAdversarialStateTransitions`: Fuzzes cache operations (hits, misses, promotions, demotions, byte-budget overflows); asserts internal doubly-linked list invariants (`partialProb.len + partialProt.len == count(partialItems)`, `preparedProb.len + preparedProt.len <= maxPrepared`, and `shard.partialBytes == sum(len(e.sqlStr))` for all Tier-1 entries).
5. **Deterministic Fault-Injecting & Handle-Counting Driver Suite (`mockdriver` in `runtime_test.go`)**:
   - Inject faults at `PrepareContext`, `BeginTx`, `ExecContext`, `QueryContext`, `Rows.Next` (mid-stream), `Rows.Close`, `Stmt.Close`, `Tx.Commit` (`40001` retryable vs. `driver.ErrBadConn`/`io.EOF` non-retryable), and user closure `panic` inside `InTx` / `PipelineTx`.
   - Assert `mockdriver.OpenStmts.Load() == 0` after demotions, GC cleanup of orphaned `q.WithTx(tx)` (`runtime.AddCleanup`), and `q.Close()`.
   - Assert singleflight promotion under a 64-goroutine thundering herd calls `PrepareContext` **exactly once**.
6. **Resource & Concurrency Gates**:
   - **`MaxOpenConns(1)` Deadlock Gate**: Run all read, batch, streaming (`Seq`/`StreamSeq` with early `break`), `InTx`, and `PipelineTx` operations on a live SQLite DB with `db.SetMaxOpenConns(1)`.
   - **Zero-Allocation Hot-Path Gate**: Verify via `testing.AllocsPerRun` that `MakeVariantKey`, `PackOrder`/`expandOrder`, `acquireArgs`/`ReleaseArgs`, `AcquireIndices`/`ReleaseIndices`, and Tier-1/Tier-2 cache hits allocate `0` heap objects on the cache/pool path.

---

## 13. Mandatory Acceptance Gates, Coverage Thresholds & Verification Commands

The implementation is NOT complete until all of the following commands execute cleanly with zero errors:

```bash
# 1. Formatting, vet of every module, committed generated code up to date (sqlgen -check on every configuration)
make check

# 2. Static analysis gate
go vet ./...

# 3. Full test & dogfooding suite with race detector and coverage profile
#    Requirement: >= 95% total statement coverage (make test, scripts/covgate.sh)
go test -race -v -count=1 -coverprofile=coverage.out ./...
go tool cover -func=coverage.out

# 4. Native Fuzzing targets (every target of scripts/fuzz-targets.txt; nightly in .github/workflows/fuzz.yml)
make fuzz FUZZTIME=5s

# 5. Zero-allocation and throughput benchmarks (every benchmark of the root module)
make bench-smoke

# 6. Nested modules (real engines; `. scripts/engines-env.sh` exports the DSNs of `make engines-up`)
(cd wire/pgxwire && go vet ./... && go test -race -count=1 -cover ./...)        # >= 90% with the PG/CRDB/YugabyteDB engines up
(cd wire/mysqlwire && go vet ./... && go test -race -count=1 -cover ./...)      # >= 90% with the MySQL/MariaDB/TiDB engines up
(cd internal/integration && SQLGEN_REQUIRE_ENGINES=1 go test -race -count=1 -timeout 15m ./...)
make test-marketplace                                                      # examples/marketplace, PostgreSQL 18
# Real engines (docker-compose.yml, scripts/engines-env.sh, CI matrix): postgres15 postgres18 cockroach yugabyte
# mysql84 mysql97 mariadb1011 mariadb123 tidb. YugabyteDB (PostgreSQL family, dialect postgres) runs the full suite
# per push, over two CI jobs (SMOKE=1 is only a quick local subset); .github/workflows/nightly.yml adds a larger-scale fuzz soak;
# TiDB (MySQL family, dialect mysql, no RETURNING) runs the full suite per push.
```