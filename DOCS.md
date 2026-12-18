# `sqlgen` User Manual & SQL DSL Cookbook

`sqlgen` is a compile-time Go 1.27+ SQL code generator and zero-reflection execution runtime. Write standard SQL in a YAML configuration file (`sqlgen.yaml`) using lightweight inline type annotations (`:type`, `{?Name: ...}`, `[]Tuple(...)`, `sqlgen.Seek`, `sqlgen.Order`, `sqlgen.Query`), and `sqlgen` generates strongly-typed, zero-allocation Go methods for direct execution, batching, `iter.Seq2` streaming, retryable transactions, and single-roundtrip speculative pipelines.

---

## Surface at a glance

Everything below is the whole surface; each item has one spelling and the sections that follow detail it.

- **YAML file keys**: `package`, `out`, `dialect` (`postgres` | `cockroachdb` | `mysql` | `mariadb` | `sqlite`, required), `extra_imports`, `statements`.
- **Statement keys**: `name`, `kind` (`exec` | `one` | `many` | `subquery`), `sql`, `result_type` (names the row struct: an exported identifier, never a predeclared type), `args` (`auto` | `positional` | `struct`), `allow_unfiltered` (section 2.5), `scalar_functions` (section 3.2), `doc` (free text: the Go doc comment of the statement's methods), `conds` (`one` / `many` only: named conditions on the row(s) the statement returns, for pipeline `If`).
- **Token grammar inside `sql`** (placeholders are never written by hand):
  - output column `col:Type`, `expr AS alias:Type`, nullable `*Type`; one unconditional column and no `result_type` returns the value itself.
  - parameter `:name:Type`, repeat of an earlier parameter `:name`, 1D slice `:name:[]Type` (optionally `ASC` / `DESC` to presort), tuple slice `:rows:[]Struct(Field:Type [ASC|DESC] [::cast], ...)`.
  - directives `:name:sqlgen.Seek`, `:name:sqlgen.Order(col, ...)`, `:name:sqlgen.Query`; optional block `{?Name: ... }` (switched on by the option `Name(...)`, which carries the parameters used only inside it; its columns join the statement).
- **Generated per statement kind** (`q` is a `*Queries`, `p` a `*Pipeline`; a statement with optional blocks takes `opts ...NameOption` last on every form):
  - `exec`: `q.Name(ctx, ...) (sql.Result, error)`; when chunked (a decomposable one-collection statement) also `q.NameStream(ctx, seq, ...)`. A one-collection statement is chunked by the base method.
  - `one`: `q.Name(ctx, ...) (Row, error)`. `many`: `q.Name(ctx, ...) ([]Row, error)` and `q.NameSeq(ctx, ...) iter.Seq2[Row, error]`; when chunked also `NameStream` / `NameStreamSeq`.
  - `subquery` statements and `one` / `many` statements that are a `SELECT` (also `WITH ... SELECT`): package-level `NameQuery(...) sqlgen.Query` (compose into `:sub:sqlgen.Query` slots; a data-modifying `INSERT`/`UPDATE`/`DELETE ... RETURNING` gets none, engines reject it inside `IN (...)`); every non-`subquery` kind: `p.Name(...)` returning a future (`ExecFuture`, `RowFuture[T]`, `SliceFuture[T]`).
  - per `one` / `many` statement with `conds:`: `NameConds`, `NameWhere(fut)` and one typed method per condition returning a `sqlgen.PipelineCond` (`NameWhere(fut).CanDebit(currency, amountCents)`), see "Conditions on a statement's rows".
  - types and helpers (every per-statement name starts with the statement's name, so typing `Name` completes all of them): `Row` struct, `NameParams` (struct style); per statement with optional blocks the option type `NameOption` (and `NamePipelineOption` when a block holds an `Arg[T]`) and one constructor per block, named like the block; the projection mask type `NameCols` with its constants `NameCol<X>` / `NameColsAll` (trailing `selectCols ...NameCols`, one more option of a positional statement with blocks, or a `SelectCols NameCols` field; only for statements that have the projection, i.e. two or more unconditional output columns); per statement with `sqlgen.Order`: the order type `NameOrder`, built by `NameOrderOf(NameOrderBy<Col>.Asc(), ...)` (terms `NameOrderTerm`, columns `NameOrderCol`); with a `sqlgen.Seek` also the cursor type `NameSeek`, built by `NameSeekAfter(row, order)` or, from decoded values, `NameSeekAt(order, NameSeekKey{...})`. A mask, an order and a cursor belong to their statement: another statement's does not compile (section 2.6).
  - on every `*Queries`: `WithTx(tx)`, `Tx()` (the transaction of an `InTx` callback or a `WithTx` view, for other packages to join), `InTx(ctx, opts, fn, ...sqlgen.TxOption)`, `Pipeline(ctx)`, `PipelineTx(ctx, opts, fn, ...)`, `WithPrepared(bool)`, `CacheStats()`, `Close()`; package-level `New(db, ...sqlgen.CacheOption)`.
- **Commands**: `sqlgen` (generate, `-check`) and `sqlgen-verify` (check the configuration against a database, module `github.com/CAFxX/sqlgen/cmd/sqlgen-verify`).
- **Runtime user API** (import `github.com/CAFxX/sqlgen`; the generated file declares no aliases):
  - reading: `AppendTo`, `FromSlice`, `FromSeq`, `MapSeq2` (rows are consumed with range-over-func).
  - values: `Query`; `Arg`, `Val` and `Null` (what an `Arg[T]` parameter takes: a value, SQL `NULL`, or a value forwarded in a pipeline). (A statement's column mask, order and cursor are generated types of the statement, `NameCols`, `NameOrder` and `NameSeek`; none of them is a type of package `sqlgen`.)
  - handles: `Open`, `DB` (`Pipeline`, `PipelineTx`, `InTx`, `Join`, `CacheStats`, `Close`), `Tx` (`Run`, `SQL`, `Close`), `Handle` (section 3.3, "One handle for every package").
  - transactions: `ReadOnly`, `Isolation`, `WithTxRetry`, `DefaultRetryPolicy`, `TxRetryPolicy`.
  - pipelines: futures (`ExecFuture`, `RowFuture`, `SliceFuture`: `Rows{Eq,Gt,Ge,Lt,Le}`, `Found`, `NotFound`, `AssertRows`, `AssertFound`, `Label`, `Result`, `Get`), `PipelineCond` (`And`, `Or`, `Not`; the conditions a statement declares in `conds:` are generated, never written in Go), `p.If(cond, fn).ElseIf(cond, fn).Else(fn)` (`IfChain`: `Taken(i)`, `Skipped`), `p.Try(fn).Else(fn)` (`Try`: `Label`, `Committed`, `RolledBack`, `Err`; `RolledBackError`), `p.Abort`, `p.Flush`, `AssertionError`; `sqlgen.Pipeline`, the handle shared by every generated package (`pl.Runtime()` gives it, `WrapPipeline` takes it) with its own `If`, `Try` and `Abort`, for code that is not written against one package.
  - cache and path: `WithMaxPreparedStmts`, `WithMaxSQLVariants`, `WithMaxBatchParams`, `WithPrepared`, `WithWire`, `CacheStats`; drivers: `WrapConnector` and the `pgxwire` / `mysqlwire` modules.
  - errors: the `Err...` sentinels and the error types `AssertionError`, `ArgError`, `CollectionTooLargeError`, `PipelineRanError`, `TxFailedError` (and `sqlgen.ErrCommitOutcomeUnknown`: section 3.3, "A COMMIT whose outcome is unknown"). An argument a statement cannot use (an unset `Arg`, a misplaced forwarded value, an empty collection, a zero `Query`, a bad option, column mask, order or cursor) is an error matching `sqlgen.ErrInvalidArgument` that reads `sqlgen: invalid argument: <package>.<Statement>: <parameter or option>: <problem>`; `sqlgen.ErrEmptySliceParam` and `sqlgen.ErrUninitializedQuery` are the more specific members of that family. Match them with `errors.Is`, not `==`.
  - Everything else the generated code needs lives in `github.com/CAFxX/sqlgen/genrt`, a package for generated code and wire drivers only (no API promise: it may change in any release; applications never import it).

---

## 1. Quickstart & CLI Reference

### Running the CLI

Generate code from `sqlgen.yaml` in the current directory:

```bash
go run github.com/CAFxX/sqlgen/cmd/sqlgen -config sqlgen.yaml
```

Or add a `//go:generate` directive to any Go file in your package:

```go
//go:generate go run github.com/CAFxX/sqlgen/cmd/sqlgen -config sqlgen.yaml
```

### CLI Flags & Exit Codes

| Flag | Description |
| :--- | :--- |
| `-config <path>` | Path to YAML configuration file (default `"sqlgen.yaml"`). It is given with `-config` only; positional arguments are rejected. |
| `-out <path>` | Overrides the `out` path configured in `sqlgen.yaml`; unlike `out`, a relative `-out` is relative to the working directory. |
| `-stdout` | Writes generated Go code to `stdout` instead of disk. |
| `-check` | CI verification mode. Generates the Go code in memory and compares it byte-for-byte against the existing output file on disk without modifying any files. Exits with code `2` if the file is missing or out of date. |
| `-version` | Prints `sqlgen <version>` to `stdout` and exits with code `0`. The version is the one Go records for the sqlgen module in the binary's build information: `go install github.com/CAFxX/sqlgen/cmd/sqlgen@v0.3.1` prints `sqlgen v0.3.1` (an untagged commit prints its pseudo-version, `v0.0.0-<date>-<commit>`); a build inside the sqlgen repository (`go run ./cmd/sqlgen`) prints `sqlgen (devel)`; run as a dependency of your module (`go run github.com/CAFxX/sqlgen/cmd/sqlgen`, a `tool` directive) it prints the version your `go.mod` requires, and with a `replace` pointing at a local checkout that is still the required version (often `v0.0.0`), not the checkout's state. |

**Exit Codes**:
- `0`: Success.
- `1`: Configuration, file I/O, SQL parsing, or validation error.
- `2`: Invalid CLI flag usage or `-check` drift detected.

**Errors** about the configuration, from `sqlgen` and `sqlgen-verify` in every mode, read `<file>:<line>: <message>`: the line of the offending key (`kind:`, `sql:`, `args:`, a condition's `sql:`, ...), of the statement's `name:` when the key is missing, or of the top-level key; a message about a statement starts with `statement <Name>`. A mistake inside a `sql:` block is reported on the line of its `sql:` key. Unknown keys are all reported, one line each, with the key that was probably meant (`sqlgen.yaml:6: statement GetUser: unknown key "kidn" in a statement (did you mean "kind"?)`). In the library, `ParseYAMLFile` and `GenerateFromYAMLFile` name the file the same way; `ParseYAML` and `GenerateFromYAML`, which take bytes, report `sqlgen: line <line>: <message>`, and so does `Generate` on a `Config` they returned; a `Config` built in Go has no lines. Errors that are not about the configuration's content (reading or writing a file, flags) start with `sqlgen:` (`sqlgen-verify:`).

**Output safety**: the output file is written atomically (temporary file in the same directory, synced, then renamed). A symbolic link at the output path is followed, so the link survives; an existing output keeps its permission bits and a new one gets `0666` filtered by the umask. sqlgen refuses (exit `1`) to overwrite the configuration file or any non-empty file that does not start with the `// Code generated by sqlgen.` header, and rejects an output path containing a backslash on systems whose path separator is `/`.

### Verifying against a database (`sqlgen-verify`)

The types in `sqlgen.yaml` are declared inline, and sqlgen generates code without a database. `sqlgen-verify` checks the declarations against a development database whose schema is already applied: it prepares every statement in a bounded set of the variants its generated code can send (see "Variants" below) and compares what the database reports with what the configuration declares. Run it in CI next to `sqlgen -check`, so that a wrong type, a missing `*T` for a nullable column or a keyset tie-breaker that is not unique fails the build instead of a request in production.

```bash
go run github.com/CAFxX/sqlgen/cmd/sqlgen-verify -config sqlgen.yaml -dsn "$DEV_DATABASE_URL"
```

It is a separate command in its own module (`github.com/CAFxX/sqlgen/cmd/sqlgen-verify`) because it links the database drivers (`pgx`, `go-sql-driver/mysql`, `modernc.org/sqlite`); `sqlgen` itself, and every `go:generate` that runs it, depends on none of them. The package `github.com/CAFxX/sqlgen/cmd/sqlgen-verify/verify` offers the same check as a function, `verify.Check(ctx, path, dsn)`, for a test that starts its own database.

| Flag | Description |
| :--- | :--- |
| `-config <path>` | The configuration file (default `"sqlgen.yaml"`), as for `sqlgen`. |
| `-dsn <dsn>` | Required. The database, of the configuration's dialect: a `pgx` connection string (`postgres://...` or `key=value`) for `postgres` and `cockroachdb`, a `go-sql-driver/mysql` DSN (`user:pass@tcp(host)/db`) for `mysql` and `mariadb`, a file name for `sqlite`. |
| `-strict` | Warnings fail too. |
| `-json` | One JSON object per finding and line (`severity`, `file`, `line`, `statement`, `variant`, `message`) instead of text. |

It prints one line per finding to `stdout`, `file:line: severity: statement [variant]: message`, and a summary to `stderr`:

```text
sqlgen.yaml:18: error: SearchMembers [blocks WithOrgDetails]: does not prepare: ERROR: column o.plan_tier does not exist (SQLSTATE 42703)
sqlgen.yaml:31: error: ListMembers [base +3 more]: column nick can be NULL (members.nick) but declared string, which cannot hold NULL: declare *string
sqlgen.yaml:40: error: PageMembers: the last sort column score (members.score) is not unique: no primary key or unique index of members is on it, so keyset pages can skip or repeat rows that tie (DOCS section 2.6)
sqlgen.yaml:52: warning: OrgTotals [base]: column total is numeric (decimal) but declared int64: values with a fractional part do not scan into int64
sqlgen-verify: sqlgen.yaml: 12 statements, 140 variants (151 prepared): 3 errors, 1 warning
```

The line is the one of the first enabled `{?Name: ...}` block of the variant, else the statement's SQL (or its `name:` for a statement-wide finding). The variant names the combination it shows in: `base` (every block off, all columns, the default sort, no cursor), `blocks A+B`, `columns id,email`, `order score DESC, id DESC`, `seek`; `+N more` counts the other variants with the same finding. **Exit codes**: `0` no error (and, with `-strict`, no warning); `2` an error (or a warning under `-strict`), or invalid flags, as for `sqlgen -check`; `1` the check could not run (an invalid configuration, an unreachable database).

**What is checked.** An *error* is a statement that fails, or returns something its declaration cannot hold; a *warning* is a statement that works but where some values fail or lose information, or a check that could not be made.

| Check | PostgreSQL, CockroachDB, YugabyteDB | MySQL, MariaDB, TiDB | SQLite |
| :--- | :--- | :--- | :--- |
| SQL prepares (syntax, unknown table or column) | yes | yes | yes |
| Result column count and names | yes | yes (statements that return rows, see below) | yes |
| Declared Go type vs column type | yes | yes | columns of a table (an expression has no declared type) |
| Non-pointer Go type for a nullable column | columns of a table (`pg_attribute.attnotnull`) | columns declared as a plain column reference (`information_schema`) | columns of a table (`PRAGMA table_info`; a `PRIMARY KEY` column counts as `NOT NULL`) |
| Parameter types vs bound Go types | yes (the server infers them) | no: parameters are untyped | no: parameters are untyped |
| Keyset: `sqlgen.Order` columns `NOT NULL`, the last one unique | yes | yes | yes |
| Chunked statements call no aggregate (section 3.2) | `pg_proc` (the function's schema, else the search path) | user aggregates: `mysql.func`, `performance_schema.user_defined_functions`, MariaDB's `mysql.proc` | the connection's functions |

- **Types.** Definite mismatches are errors: `text` into `int64`, an integer into `time.Time`, `int64` bound to a `text` parameter. Values that scan only sometimes, or lose information, are warnings: a `numeric` of unknown scale (PostgreSQL's `SUM(bigint)`, `AVG(...)`) or a float into an integer, a 64-bit column into `int32`, an unsigned `BIGINT` into `int64`, a number or a time into `string` (it scans as its text form). Write `SUM(x)::bigint` on PostgreSQL to make the sum an integer. A Go type of your own (`uuid.UUID`, a `sql.Scanner`) and a server type the tables do not cover are not judged. The tables are tested against what the drivers actually scan and bind.
- **Nullability** is the table column's: an expression (`COUNT(*)`, `COALESCE(...)`) is not judged, and neither is a column made nullable by an outer join (declare it `*T` yourself). `*T`, `sql.Null*`, `[]byte`, `json.RawMessage` and `any` hold `NULL`.
- **Keyset pagination** (section 2.6): a nullable sort column is an error; the last column must be unique on its own (a primary key or a unique index on exactly it, with no predicate). A unique key that also needs other sort columns is a warning, because a sort that leaves them out (the default sort uses the last column alone) can skip or repeat rows that tie; a last column that is an expression is a warning (not checked). A unique column of a joined table can still repeat across join rows; that is not detected.
- **Chunked statements** (section 3.2): every function that the select list of a chunked `SELECT` calls is looked up in the catalog. A name listed in `scalar_functions:` that is an aggregate is an error; a call sqlgen takes for a built-in scalar function while the database also has an aggregate of that name (an overload of your own) is a warning; a catalog that may not be read is a warning. On the MySQL family an unqualified built-in name always calls the built-in and is not looked up.
- **Composed queries.** A `:q:sqlgen.Query` slot is filled with each other statement of the same configuration that has a `<Name>Query` constructor (`subquery` statements first; a candidate with slots of its own gets its own first candidate), up to 8, and the variant passes when one of them prepares. When none does, the finding is a warning, since the intended query may come from another package; a statement whose slot has no candidate at all is reported as not verified (a warning).

**Variants.** Each dimension is varied from the `base` variant, so the count grows with the sum, not the product, of the dimensions: every combination of the optional blocks up to 4 blocks (above that: each block alone, all of them, and all but each one), each single column of a `SelectCols` projection (the always-selected columns join it, as at run time), each `sqlgen.Order` column alone, all of them ascending, descending and alternating, a `sqlgen.Seek` cursor with the default, ascending, descending and alternating sorts, and one variant with every block, the narrowest projection, an alternating sort and a cursor. Every slice and tuple slice has two items. Variants that render the same SQL are prepared once. The SQL comes from the same descriptors the generated code renders. Each condition a statement declares in `conds:` is one more variant, `cond <Name>`: the statement as a pipeline sends it, with the condition's column added to the select list (one extra result column that no row carries), so a wrong column name, and on engines that check the type of the expression (PostgreSQL) a non-boolean one, is reported with the file and the statement. The other pipeline-only renderings (the branch gates of `If`, assertions) are not prepared: the differential test suites cover them.

**What runs on the database.** Nothing is changed in a transactional table. PostgreSQL, CockroachDB and YugabyteDB: the statement is parsed and described as the unnamed prepared statement, never executed. SQLite: it is prepared (`sqlite3_prepare`), never stepped. MySQL, MariaDB and TiDB describe no result columns for a prepared statement through `go-sql-driver/mysql`, so a statement that returns rows is executed inside a transaction that is always rolled back: with one value of each argument's type (`1`, `"x"`, ...) bound to its placeholders; a statement that fails when it runs is a warning, its columns unchecked. Every other statement (an `exec` statement, a `CALL`) is only prepared; for a `one` / `many` statement that is a warning, its columns unchecked. What a rollback does not undo is not undone: a row written to a non-transactional table (MyISAM, Aria) stays, `AUTO_INCREMENT` counters and sequences may advance, and a function with side effects called by a `SELECT` runs. Point it at a development database.

---

### `sqlgen.yaml` Schema Reference

```yaml
package: ledger                                 # Target Go package name (required)
out: ledger_gen.go                              # Output Go file path relative to YAML file (default: "sqlgen_gen.go")
dialect: postgres                               # Required, exactly one of: postgres | cockroachdb ($1, $2) | mysql | mariadb | sqlite (?)
                                                # (no aliases; a missing or unknown value is an error listing the five; SQL Server and Oracle are not supported)
extra_imports:                                  # Optional extra Go import paths for types outside the standard library prefixes
  - "github.com/google/uuid"                    # (time, encoding/json, math/big, net/netip, net/url and database/sql/driver are imported automatically)

statements:
  - name: GetAccount                            # Exported Go identifier (required)
    kind: one                                   # Required: "exec" | "one" | "many" | "subquery"
    result_type: Account                        # Optional exported row struct name for "one"/"many" (default: "<Name>Row"); never a predeclared type
    args: auto                                  # Optional argument style: auto (default) | positional | struct (section 2.2)
    # allow_unfiltered: true                    # Only for a write whose filter can vanish with the options (section 2.5)
    # scalar_functions: [app.display_name]      # Only for a chunked SELECT: user functions of its select list that are not aggregates (section 3.2)
    doc: |                                      # Optional free text: the Go doc comment of the statement's generated methods
      GetAccount returns one account of an organization.
    sql: |                                      # Output columns and parameters are typed inline (section 2)
      SELECT id:int64, balance:int64, status:string
      FROM accounts
      WHERE org_id = :org_id:int64 AND id = :account_id:int64
    conds:                                      # Optional, "one" / "many" only: named conditions on the returned row(s), for pipeline If (section 3.4, "Conditions on a statement's rows")
      - name: Frozen                            # Exported Go identifier, unique in the statement (required)
        doc: The account is frozen.             # Optional free text: the Go doc comment of the generated method
        sql: "status = 'frozen'"                # One boolean SQL expression, in the scope of the output column list (required)
      - name: Above                             # its own parameters are typed inline, like any other
        sql: |
          balance > :floor:int64
```

`doc:` is the statement's documentation, free text (a YAML `|` block for several lines). The generator writes it, trimmed, as the Go doc comment of every method the statement generates: the `*Queries` method and its `Seq` / `Stream` / `StreamSeq` forms, the `Pipeline` method and the `<Name>Query` constructor (the variants add a first line saying which form they are). A package that re-exports a statement therefore keeps its documentation without writing a forwarding method for it, and the text lives with the SQL it describes. A statement without `doc:` gets no comment on its own methods, as before; `sqlgen-verify` ignores the key.

`conds:` (a list; `kind: one` and `kind: many` only) declares the conditions a pipeline can ask of the row or rows the statement returns: each has a `name`, an optional `doc` and the `sql` of one boolean expression, and the generator turns it into a typed method. The grammar and the rules are in "Conditions on a statement's rows" (3.4). SQL text lives only in `sqlgen.yaml`: no function of `sqlgen` or of a generated package takes SQL text, or `any` for a value.

A statement's `sql:` is one SQL statement, without a terminating `;`: a `;` outside a string, a quoted identifier or a comment is a generate-time error (`statement X: ';' is not allowed`). A prepared statement holds one statement, and the single-round-trip path gates, wraps and counts each statement as a unit; queue several statements on one pipeline instead, which costs the same one round trip.

Statement names are exported Go identifiers: `name: getAccount` is rejected at generate time (`must be an exported Go identifier`), as are names that collide with generated methods. The `out:` directory is created if it does not exist.

> **Strict YAML Validation**: `sqlgen` decodes `sqlgen.yaml` with `KnownFields(true)`. Unknown keys at any level, empty YAML files, or trailing YAML documents produce an immediate compile-time error. Every type is declared inline in the SQL, a condition's parameters included (`:floor:int64` in the `sql:` of a `conds:` entry): there are no `params:` / `columns:` lists, and no `version:` or `runtime_import:` keys. A removed key is reported together with the key that replaces it.

> **Write `sql:` as a block scalar (`sql: |`).** YAML reads the value before `sqlgen` does, and some of its forms lose or move text: in a plain (unquoted) scalar ` #` starts a YAML comment that drops the rest of the SQL, and a folded block (`sql: >`) or a plain or quoted scalar over several lines is joined into one line, so a `-- comment` would swallow the lines after it. Every such `sql:` (of a statement or of a condition, wherever an anchor or a merge key puts it) is a generate-time error naming its line: a plain scalar followed by anything on its line or by a comment line indented deeper than its key (YAML drops it), and every folded or multi-line one that is not a literal block. `sql: |` (a literal block) passes the text through verbatim; a plain or quoted scalar on one line is accepted (a plain one may not contain `: ` and may not start with an indicator such as `{`, `[`, `*`, `&`, `!`, `'`, `"`).

#### Placeholders are generated, never hand-written

Write parameters as `:name:type` and let `sqlgen` emit the engine's placeholders. A hand-written placeholder would collide with the generated numbering and arguments, so it is a generate-time error when it can be recognised without ambiguity (placeholder-looking text inside string literals, quoted identifiers, dollar-quoted strings and comments is never flagged):
- `dialect: postgres` / `cockroachdb` (`$N`): a literal `$1`, `$2`, ... is rejected. A bare `?` is left alone, because PostgreSQL's `jsonb` operators (`?`, `?|`, `?&`) use it.
- `dialect: mysql` / `mariadb` / `sqlite` (`?`): a literal `?` is rejected (none of these engines has a `?` operator, so outside literals it can only be a placeholder). `$1` text is left alone. On SQLite, `@name`, `#name`, `$name` and `:1` are parameters too, and are rejected.
- A `:name` that is still in the SQL after generation (a parameter reference the scanner did not replace) fails the generation with `unresolved parameter reference :name`, never a syntax error at run time. Literals, quoted identifiers, dollar-quoted strings, comments, `::` casts, `:=` and a colon that follows a name (`arr[lo:hi]`, `name:type`) are not parameter references.
- Square brackets are an identifier quote on SQLite only (`[total]`: the text inside is not SQL). On PostgreSQL, CockroachDB, MySQL and MariaDB they are the array constructor and subscripts, so a placeholder inside them is a placeholder: `ARRAY[:a, :b]`, `ids = ARRAY[CAST(:root AS bigint)]`, `tags[1] = :tag`.
- A tuple slice (`:rows:[]T(...)`) expands to a comma-separated list of parenthesised rows, so it is only accepted after `VALUES` or inside `IN (...)`; anywhere else (`WHERE x = :rows:[]T(...)`) is an error.

#### Comments and strings are read as the server reads them

`sqlgen` finds parameters only outside comments, string literals and quoted identifiers, and it reads those as the engine of the `dialect:` does: `:name:type` inside one is text, never a parameter, and one outside them is always a parameter.
- MySQL / MariaDB (and TiDB): `#` starts a comment, `--` starts one only before a blank or a control character (`1--:x` subtracts), a backslash escapes the next character in `'...'` and `"..."` (which is a string), and `/* */` does not nest.
- PostgreSQL / CockroachDB: `/* */` nests, `E'...'` has backslash escapes, `$tag$...$tag$` is a string; `#` is an operator.
- SQLite: `[name]` is a quoted identifier, a backslash is an ordinary character.

Text whose meaning depends on the server's settings or version is a generate-time error that says how to rewrite it, because a setting could make the server see a parameter where `sqlgen` saw text (on the MySQL flavor of the single-round-trip pipeline, which writes values into the SQL, that would be SQL injection):
- a MySQL string with a backslash before a quote, which ends elsewhere under `NO_BACKSLASH_ESCAPES` (`'it\'s'`: write `'it''s'`) or, for `"..."`, under `ANSI_QUOTES`;
- a PostgreSQL standard string with a backslash before a quote, which ends elsewhere with `standard_conforming_strings` off (`'C:\'`: write `E'C:\\'`);
- a MySQL executable comment or optimizer hint (`/*! */`, `/*M! */`, `/*T! */`, `/*+ */`) that holds a quote, a backslash, a comment or a parameter (`/*+ INDEX(t i) */` is fine);
- a PostgreSQL dollar-quoted string glued to a number (`1$q$...$q$`: put a space before it) or to a word of more than 64 characters;
- a line comment with a carriage return not followed by a line feed on PostgreSQL / CockroachDB (PostgreSQL ends the comment there, CockroachDB does not);
- a MySQL `--` followed by a control character other than a tab or a line break (`--\x01`: a comment on MySQL and MariaDB, an operator on TiDB).

The generator then renders every statement the way the runtime does (each optional block on and off, collections, conditions) and reads the result again: the text around a parameter or an optional block must not join into a comment, a string or a quoted identifier (`2 -{?F:- 1}` would become `2 -- 1`, a comment; on MySQL a parameter right next to a quote, a backslash or an `@`, as in `'x':p:string`, would join the inlined value with it; a letter, digit, `_` or `$` right after a parameter, as in `{?F::p:int64}0`, would join it too: `$1` then `0` reads as `$10`). A line comment at the end of a statement is ended with a line break, so what the runtime writes after the statement is never in it.

### Engine support

| Feature | PostgreSQL | CockroachDB | YugabyteDB | SQLite | MySQL | MariaDB | TiDB |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `dialect:` | `postgres` | `cockroachdb` | `postgres` | `sqlite` | `mysql` | `mariadb` | `mysql` |
| Placeholders | `$N` | `$N` | `$N` | `?` | `?` | `?` | `?` |
| `RETURNING` (`kind: many` on `INSERT` / `UPDATE` / `DELETE`) | yes | yes | yes | yes | **no** (generate-time error) | `INSERT` and `DELETE` only (no `UPDATE ... RETURNING`) | **no** (as MySQL) |
| Tested versions | 15, 18 | v25.2 | 2025.2 (YSQL) | `modernc.org/sqlite` | 8.4, 9.7 | 10.11, 12.3 | v8.5 |
| Keyset `Seek` / `Order`, `SelectCols`, `{?Name:}` blocks, automatic chunking / `Stream`, `InTx` | yes | yes | yes | yes | yes | yes | yes |
| Single-round-trip pipelines | yes (`pgxwire`) | yes (`pgxwire`) | yes (`pgxwire`) | no (sequential) | yes (`mysqlwire`) | yes (`mysqlwire`) | yes (`mysqlwire`) |
| Typed `::type` placeholder casts in gated inserts | yes | yes | yes | n/a | n/a | n/a | n/a |
| Batch chunk limit (parameters per statement, see `WithMaxBatchParams`) | 16384 default, at most 65535 | same | same | 16384 default, at most 32766 | same as SQLite | same as SQLite | same as SQLite |

Notes:
- **`RETURNING`.** MySQL has no `RETURNING` clause; a statement containing one under `dialect: mysql` fails at generate time with a hint. MariaDB 10.5+ supports it for `INSERT` and `DELETE` (not `UPDATE`): pick `dialect: mariadb` for it (the two dialects generate the same `?` placeholders, so `mariadb` merely allows `RETURNING`). On MySQL read the rows back with a `SELECT`.
- **`time.Time` on MySQL and MariaDB.** `go-sql-driver/mysql` returns `DATE` / `DATETIME` / `TIMESTAMP` columns as `[]byte` unless the DSN has `parseTime=true`; scanning them into a `time.Time` result field fails without it (`user:pass@tcp(host)/db?parseTime=true`).
- **`time.Time` ordering on SQLite.** `modernc.org/sqlite` stores a `time.Time` as text in the value's own zone (`2026-01-01 23:29:00.123456789 +0100 CET`), and SQLite compares the text, so `ORDER BY` and the keyset comparisons of `sqlgen.Seek` follow the wall-clock text, not the instant, as soon as values with different UTC offsets are mixed (and a value in a zone without a name, such as a `time.FixedZone("", ...)`, cannot be scanned back). Write times as UTC (`t.UTC()`), or store Unix times in an `INTEGER` column; with UTC values pages are in time order (checked by paging 60 sub-second-spread values against Go's order).
- **`time.Time` from SQLite expressions.** `modernc.org/sqlite` turns a value into `time.Time` only for a column whose declared type is `DATE`, `DATETIME` or `TIMESTAMP`. An expression has no declared type, so an aggregate over such a column (`MAX(created_at)`, `MIN(...)`, also `CAST(... AS DATETIME)`) comes back as the stored text and scanning it into `time.Time` fails (`unsupported Scan, storing driver.Value type string into type *time.Time`). Declare it as `MAX(created_at) AS last:string` and parse it, or select the column itself (`SELECT created_at:time.Time FROM e ORDER BY created_at DESC LIMIT 1`).
- **YugabyteDB** speaks the PostgreSQL protocol and dialect (`dialect: postgres`, `pgx`, `pgxwire`); it is not CockroachDB. Things that differ from PostgreSQL: its `SERIALIZABLE` takes read locks (two serializable transactions that read a row and then both write it wait on each other: use `REPEATABLE READ`, which is snapshot isolation and fails the second writer with SQLSTATE 40001); most write conflicts are resolved inside the server by waiting or by a transparent statement retry, so fewer of them reach `WithTxRetry` than on PostgreSQL; `CREATE CONSTRAINT TRIGGER` does not exist; and the server wants about 4 GB of memory.
- **TiDB** speaks the MySQL protocol and dialect (`dialect: mysql`, `go-sql-driver/mysql`, `mysqlwire`; no `RETURNING`). Things that differ from MySQL: the default collation is `utf8mb4_bin` (binary comparison and ordering of text); transactions are pessimistic by default, and in optimistic mode (`tidb_txn_mode = 'optimistic'`) a write conflict surfaces at `COMMIT` as error 9007 (`Write conflict ... [try again later]`) or 8022, which `IsRetryableTxError` classifies as retryable (`WithTxRetry` re-runs the transaction); `SERIALIZABLE` and `READ UNCOMMITTED` are refused (error 8048) and so are read-only transactions (`sql.TxOptions{ReadOnly: true}`, error 1235), unless the corresponding `tidb_skip_isolation_level_check` / `tidb_enable_noop_functions` variables are set; `AUTO_INCREMENT` values are unique but not consecutive. On the `mysqlwire` path TiDB parses the whole multi-statement batch before it runs any of it, so a syntax error in a hand-written statement means no operation of that pipeline ran (on MySQL the operations before it did, and are kept or rolled back as described below), and a string argument that would need the `_<charset> 0x...` literal form is not inlined (see "Argument literals").
- **First page of a keyset query.** The `Seek` slot renders the literal `TRUE` (a valid boolean expression on every engine above) when no cursor is given.

---

## 2. Complete SQL DSL Cookbook

### 2.1. Inline Output Columns (`SELECT col:type`)

In `kind: one` and `kind: many` queries, annotate top-level `SELECT` (or `RETURNING`) expressions with `:GoType`:

```yaml
statements:
  # Single output column and no result_type -> returns the column's value directly ((int64, error), not a struct)
  - name: GetAccountBalance
    kind: one
    sql: |
      SELECT balance:int64
      FROM accounts
      WHERE id = :account_id:int64

  # Multiple output columns -> generates struct AccountSummary { ID int64; Email string; TotalCents int64 }
  - name: ListAccountSummaries
    kind: many
    result_type: AccountSummary
    sql: |
      SELECT
        u.id:int64,
        u.email:string,
        COALESCE(SUM(t.amount_cents), 0) AS total_cents:int64
      FROM users u
      LEFT JOIN transfers t ON t.user_id = u.id
      GROUP BY u.id, u.email
```

- **Column Name Inference**:
  - If an `AS alias:type` clause is present, the Go struct field name is `PascalCase(alias)` (with these initialisms uppercased, singular and plural: `id` $\rightarrow$ `ID`, `ids` $\rightarrow$ `IDs`, `sku` $\rightarrow$ `SKU`, `url` $\rightarrow$ `URL`, `uri` $\rightarrow$ `URI`, `uuid` $\rightarrow$ `UUID`; and `sql` $\rightarrow$ `SQL`, `api` $\rightarrow$ `API`, `http` $\rightarrow$ `HTTP`, `https` $\rightarrow$ `HTTPS`, `ip` $\rightarrow$ `IP`, `json` $\rightarrow$ `JSON`, `xml` $\rightarrow$ `XML`, `html` $\rightarrow$ `HTML`, `cpu` $\rightarrow$ `CPU`; any other word is simply capitalized).
  - Otherwise, if the expression is a table-qualified column `u.created_at:time.Time`, the `u.` prefix is stripped and the field name is `CreatedAt`.
  - Complex expressions without a trailing identifier (e.g., `COUNT(*):int64` without `AS alias`) MUST include `AS <alias>:type`.
- **Column and parameter restrictions**:
  - The name of an annotated column or parameter is an ASCII identifier (letters, digits, `_`): it becomes a Go name. A non-ASCII name (`ñame:int64`, `:naïve:int64`) or a quoted one (`"abc":int64`) with an annotation is a generate-time error naming it; alias the column with an ASCII name (`"été" AS ete:int64`). Such names are fine everywhere else in the SQL.
  - Conditional output columns must come after all unconditional ones, and a statement may have at most 64 unconditional output columns; `sqlgen` rejects anything else.
  - A parameter whose Go name would shadow a generated local (e.g. `:in:string`) is renamed with a `Param` suffix (`inParam`), and so is one spelled like the package of a declared type (`:slog` next to a `slog.Level` column). Generated code imports sqlgen's packages as `sqlgen` and `genrt`: a parameter of either name is renamed, and a declared type qualified by either (a package of your own with that name) is refused.
- **Checked against the database**: the declared types are never read from a database when generating; `sqlgen-verify` (section 1, "Verifying against a database") compares them, and their nullability, with a development database.
- **Single-Column vs. Struct Return Types**:
  - A `kind: one` or `kind: many` statement with **exactly 1 output column and no `result_type`** returns that column's value directly: `(T, error)` for `one`, `([]T, error)` and `iter.Seq2[T, error]` for `many`, and `*sqlgen.RowFuture[T]` / `*sqlgen.SliceFuture[T]` in a pipeline. `T` is whatever the column is declared as: `int64`, `time.Time`, `[]byte`, a pointer or nullable type (`*string`), a named type from another package.
  - With several output columns (and no `result_type`) `sqlgen` generates a struct `<Name>Row`.
  - `result_type: MyStruct` only ever **names a row struct**, one that can be shared across statements that return the same columns, and it makes even a single column a struct (`MyStruct{ID int64}`). It must be a valid Go identifier that is not predeclared: `result_type: int64` (or `string`, `any`, ...) is rejected with an error, because it used to mean "the scalar" and now never does.

---

### 2.2. Scalar Parameters, Parameter Deduplication & 1D Slices

A parameter is declared where it is first used, always with a leading colon and its Go type: `:name:Type` for a scalar, `:name:[]Type` for a slice (optionally followed by `ASC` / `DESC`, section 2.4), `:name:*Type` for a nullable value. Later uses repeat just `:name` (or `:name ASC|DESC` for a slice). Without the leading colon, `name:Type` is only an output column (section 2.1), and a `name:Type` anywhere else is an error that tells you to add the colon. The `Type...` / `name...` slice spellings do not exist.

```yaml
statements:
  # Scalar parameters + automatic deduplication when the same parameter appears multiple times
  - name: RecordTransferAudit
    kind: exec
    sql: |
      INSERT INTO audit_logs (actor_id, target_id, payload)
      VALUES (:actor_id:int64, COALESCE(:target_id:*int64, :actor_id:int64), :payload:[]byte)

  # 1D slice parameter (IN clause)
  - name: GetUsersByIDs
    kind: many
    sql: |
      SELECT id:int64, email:string
      FROM users
      WHERE org_id = :org_id:int64
        AND id IN (:user_ids:[]int64)
```

- **Parameter Deduplication**: If `:actor_id:int64` appears twice in the SQL query, the generated Go function accepts `actorID int64` **once** and binds its value to both SQL placeholders automatically. A parameter has one spelling: `:userId` and `:user_id` would both be the Go parameter `userID`, one value for what reads as two, so a statement using both is a generate-time error naming them.
- **Where a 1D slice may appear**: only as the whole list of an `IN (...)` / `NOT IN (...)` (`id IN (:ids:[]int64)`, also when repeated as `:ids`). It expands to comma-separated placeholders, so anywhere else (`x = :x:[]int64`, a function argument, next to other items in the list) is a generate-time error; use a scalar type for a single value.
- **List lengths share statements**: every distinct length of a list would be a statement of its own (its own cache entry, server-side prepared statement and, on MySQL, extra round trips the first times it runs). So a list is sent padded to the next power of two with copies of its last element (`id IN (1, 2, 3)` is sent as `id IN (?, ?, ?, ?)` with `1, 2, 3, 3`): duplicates change nothing in an `IN` / `NOT IN`, NULL elements included, and a presorted list stays sorted. Every length up to 1024 is one of 11 statements (lengths 1..64: 7; measured on MySQL 8.4, 1,200 calls with lengths 1..64 took 1,214 network turns instead of 1,328, lengths 1..1000 1,222 instead of 2,399), for at most twice the parameters. The method of a statement with one collection (see 3.2) pads up to its chunk limit (`WithMaxBatchParams`, never past it); every other statement, and every pipeline method, pads lists of up to 1,024 elements (adding fewer than 512 parameters per list) and sends longer ones as they are; when padding would take a call past the parameter limit (32,766 for `?`, 65,535 for `$N`), its lists are sent as they are, so padding never fails a call that fits without it (two exceptions, within 512 parameters per list of the limit: a pipeline method decides before the parameters of the conditions over its future are added, and a composed `<Name>Query` keeps its padding; such a call fails with `sqlgen.ErrCollectionTooLarge`, section 3.2). The padded lengths are what you observe: the arguments of an observer's trace (`WithObservedArgs`) include the copies, and `CacheStats` counts one statement per padded length. On PostgreSQL, a custom plan's row estimate for the list grows with the copies, up to about twice the elements; this affects performance only, and is why lists are padded only to the next power of two and only up to 1,024 elements. A slice in a place where `sqlgen` cannot tell it is the whole list (right after another parameter or block, e.g. `{?F: :ids:[]int64}`) is never padded.
- **Byte Slices**: `[]byte` (and `json.RawMessage`) is always treated as a **scalar** binary/JSON parameter, never expanded into comma-separated placeholders.
- **Empty collections** (the rule is structural: it depends on what the collection is used for, not on the statement kind):
  - An empty 1D slice (`len(userIDs) == 0`) in an active `IN (...)`/`NOT IN (...)`, and an empty tuple slice anywhere but as the row source of an `INSERT`, returns an error matching `sqlgen.ErrEmptySliceParam` (and `sqlgen.ErrInvalidArgument`), naming the statement and the parameter, before hitting the database: `IN ()` is invalid SQL, and what an empty list *means* (`NOT IN ()` is true for every row) is a decision for the caller, not the generator.
  - The one exception is the multi-row `VALUES` list of an `INSERT` (section 2.3): inserting nothing is a **successful no-op** (details there).
- **Argument style (`args:`)**: the `args:` key of a statement selects how its generated methods take the **required** parameters, those the SQL uses outside every optional block (the others travel in the blocks' options, section 2.5, which follow as `opts ...<Name>Option` in either style). The value is an enum, one of:

  | Value | Call shape |
  |---|---|
  | `auto` (default when the key is omitted) | `positional` |
  | `positional` | each required parameter is a Go argument: `q.GetUsersByIDs(ctx, orgID, userIDs)` |
  | `struct` | one generated `<Name>Params` struct: `q.GetUsersByIDs(ctx, GetUsersByIDsParams{OrgID: orgID, UserIDs: userIDs})` |

  Any other value is a generate-time error that lists the valid ones. The style only changes the signature: `Name`, `NameQuery`, the `Pipeline` method, `NameSeq`/`NameStream` and the SQL and caching behaviour are the same in every style, so switching a statement is a mechanical call-site change. Both styles are always legal; `Seek` / `Order` parameters, slices, tuple slices and `sqlgen.Query` parameters are ordinary parameters. Choose `struct` explicitly for a statement with many parameters of the same type, where named fields read better than a long positional list. The argument styles are an extension point: a future style is a new value of this key, not a new key.

---

### 2.3. Multi-Row Tuple Slices (`[]StructName(...)`)

For bulk `INSERT ... VALUES` or composite-key `WHERE (a, b) IN (...)` queries, use a tuple slice parameter:

```yaml
statements:
  - name: InsertOrderItems
    kind: exec
    sql: |
      INSERT INTO order_items (order_id, sku, quantity, created_at)
      VALUES :items:[]NewOrderItem(OrderID:int64, SKU:string, Quantity:int64, CURRENT_TIMESTAMP)

  - name: GetInventoryBySKUs
    kind: many
    result_type: InventoryItem
    sql: |
      SELECT warehouse_id:int64, sku:string, available_qty:int64
      FROM inventory
      WHERE (warehouse_id, sku) IN (:keys:[]SKUKey(WarehouseID:int64, SKU:string))
```

- A tuple template holds only fields and literal SQL: a statement parameter inside it (`(ID:int64, :batch:int64)`) is a generate-time error. Make the value a field of the tuple (`Batch:int64`) and set it in every row.
- Literal SQL expressions inside the tuple template (such as `CURRENT_TIMESTAMP`, `NOW()`, `'active'`, or `0`) are preserved verbatim in every expanded tuple row, while `FieldName:GoType` slots are extracted into the generated `NewOrderItem` struct and bound as positional parameters.
- Statements with **exactly 1 collection parameter** (a tuple slice or a 1D slice, at the top level of the statement, no `sqlgen.Order` / `sqlgen.Seek` / composed `sqlgen.Query`) whose result is the concatenation of per-chunk results (*decomposable*, section 3.2: no aggregate, `GROUP BY`, `DISTINCT`, `ORDER BY`, `LIMIT`, ...) are **chunked automatically**: the plain method splits the collection into wire-safe chunks and runs them in an implicit transaction (section 3.2). A decomposable statement (tuple or 1D slice) also gains `*Stream` (and, for `many`, `*StreamSeq`). A non-decomposable one runs as one statement and returns `sqlgen.ErrCollectionTooLarge` when the collection does not fit.
- **An empty `VALUES` list is a no-op.** For `INSERT ... VALUES :items:[]NewOrderItem(...)` (an `exec` statement, or a `many` one with `RETURNING`), `len(items) == 0` inserts nothing: `exec` returns a `sql.Result` with `RowsAffected() == 0` and a nil error, `many` returns no rows (`len(rows) == 0`; the slice is `nil`), `*Stream` of an empty iterator likewise. No SQL is sent and no transaction is opened. In a `Pipeline` / `PipelineTx` the future resolves to zero rows / an empty slice (not an error), the empty operation is never handed to a wire driver (`pgxwire`, `mysqlwire`), and a pipeline made only of such operations sends nothing, not even `BEGIN`. Its row count is known client-side (0), so an assertion on it outside any `If` branch is decided before anything is sent: `p.InsertEvents(nil).AssertRows(0)` costs nothing (the pipeline keeps its single round trip, or sends nothing if it has no other operation), and a failing one (`AssertFound()`, `AssertRows(n)` with `n > 0`) fails the pipeline with the usual `*sqlgen.AssertionError` before anything is sent (nothing is committed, as on the rollback of the sequential path). An assertion on an empty operation inside an `If` branch (it applies only if the branch is taken) and a condition over an empty operation (`p.If(empty.Found(), ...)`) are resolved on the sequential path (one statement at a time): correct, but not a single round trip. A tuple slice inside `IN (...)`, or a `VALUES` list that feeds a CTE or derived table rather than an `INSERT`, is not covered by this rule and stays `sqlgen.ErrEmptySliceParam` (what an empty list means there depends on how the rows are used).

---

### 2.4. Deadlock-Prevention Presorting (`ASC` / `DESC`) & PostgreSQL `::type` Casts

Concurrent transactions updating or deleting multiple rows in arbitrary order can cause B-tree page/row lock deadlocks. Append `ASC` or `DESC` to any 1D slice or tuple field to instruct `sqlgen` to presort the keys before binding parameters:

```yaml
statements:
  # 1D slice presorting
  - name: DeleteFulfilledOrdersByIDs
    kind: exec
    sql: |
      DELETE FROM orders
      WHERE id IN (:ids:[]int64 ASC)

  # Composite multi-column tuple presorting (with optional PostgreSQL ::type casts)
  - name: UpsertAccountBalances
    kind: exec
    sql: |
      INSERT INTO accounts (org_id, id, balance_cents)
      VALUES :items:[]AccountDelta(OrgID:int64 ASC, AccountID:int64 ASC, DeltaCents:int64)
      ON CONFLICT (org_id, id)
      DO UPDATE SET balance_cents = accounts.balance_cents + EXCLUDED.balance_cents
```

Need PostgreSQL explicit type casts inside `VALUES` or `UNNEST` tuples? Place `::pg_type` immediately before `ASC`/`DESC`:

```sql
VALUES :items:[]AccountPatch(ID:int64::bigint ASC, Delta:int64::bigint)
```

**Important Presorting Guarantees**:
1. **Caller Slice Immutability**: `sqlgen` never mutates the caller's input slice! It sorts a pooled index permutation (`[]int`) in $O(N \log N)$ (or $O(N)$ fast-path when already sorted).
2. **Global Sort Before Chunking**: In the plain `<Name>` method of a chunked statement, `sqlgen` sorts the entire $N$-item batch globally *before* splitting it into wire-safe chunks, guaranteeing globally monotonic lock acquisition across all chunks.
3. **`RETURNING` Row Order**: For `INSERT ... VALUES` / upserts driven by a presorted tuple slice, the database processes and returns rows in the **presorted order** (verified on PostgreSQL and CockroachDB, including across batch chunks), while your input slice remains in its original order. For `UPDATE` / `DELETE ... WHERE col IN (:ids ASC|DESC) ... RETURNING` the presort fixes the order of the *bound parameters* only: the database visits, locks and returns rows in the order its query plan chooses (PostgreSQL turns an `IN` list into a sorted index scan, so a `DESC` list has no effect). Treat the returned order of such statements as unspecified; if you need one, wrap the statement in a CTE and `ORDER BY` the result.
4. **What presorting does and does not buy you**: it makes lock acquisition monotonic where the engine processes keys in the order they are bound (multi-row `INSERT`/upsert `VALUES`). For `IN` lists the engine decides, so prefer `ASC` there (it matches the ascending index order engines use) and use `SELECT ... FOR UPDATE ... ORDER BY` first if you need a guaranteed lock order.

---

### 2.5. Optional Blocks (`{?Name: ...}`), Options & `SelectCols` Bitmask Projection

Wrap an optional SQL clause in `{?Name: ...}`. The block is switched on by a functional option, a constructor named exactly `Name` whose arguments are the parameters the SQL uses only inside the block, in order of first use (none: a zero-argument constructor). Every form of the statement takes the options after the required arguments, as `opts ...<Stmt>Option`; a block whose option is absent is left out. Where a block has an `Arg[T]` parameter, the `Pipeline` method takes `opts ...<Stmt>PipelineOption` instead: every `<Stmt>Option` is one, and so are the `<Block>Arg` constructors, which `<Stmt>Option` does not include.

```yaml
statements:
  - name: SearchMembers
    kind: many
    result_type: MemberRow
    sql: |
      SELECT
        m.id:int64,
        m.org_id:int64,
        m.email:string,
        m.role:string,
        m.status:string,
        m.score:int64
        {?WithOrgDetails: , o.name AS org_name:string, o.plan_tier AS org_plan:string }
      FROM members m
      {?WithOrgDetails: JOIN organizations o ON o.id = m.org_id }
      WHERE m.org_id = :org_id:int64
        {?WithRole: AND m.role = :role:string }
        {?WithStatuses: AND m.status IN (:statuses:[]string) }
        {?WithMinScore: AND m.score >= :min_score:int64 }
      ORDER BY m.id ASC
```

```go
rows, err := q.SearchMembers(ctx, orgID)                                     // every member of the organization
rows, err = q.SearchMembers(ctx, orgID, WithRole("admin"), WithMinScore(10)) // two filters
rows, err = q.SearchMembers(ctx, orgID, WithOrgDetails())                    // more columns
```

- **Names.** A block name is an exported Go identifier (it is the constructor). Blocks of one name in one statement are one block with one option. A parameter that is also used outside the blocks is a required argument, and the option does not carry it. A parameter used only inside blocks belongs to one block: two blocks that share it are a generate error.
- **Typed per statement.** `<Stmt>Option` is an interface only the statement's own constructors satisfy: another statement's option does not compile. Statements of one package that declare the same block name with the same parameters (names, types, `Arg`-ness, order) share one constructor, whose result satisfies the option type of each; the same name with other parameters, or a constructor name that collides with another generated identifier, is a generate error naming both places.
- **Misuse fails before anything is sent.** The same option passed twice (there is no last-one-wins) and a `nil` option are `sqlgen.ErrInvalidArgument`, naming the statement and the option (`opts` for a `nil` one): the `*Queries` method returns it, `Seq` yields it, `Stream` returns it without reading its input, a `<Name>Query` value fails the statement that composes it, and a `Pipeline` method makes it the pipeline's build error. An empty `VALUES` collection is a no-op only when the options are valid.
- **Values.** An option is a plain immutable value: build it once and reuse it, collect options in a slice (`var opts []SearchMembersOption`), share them between goroutines. It holds a slice argument by reference, like a direct argument; so does an iterator hold the `opts` slice, which it applies (reporting a bad option) when it runs: do not change either before it has.
- **Anywhere.** Blocks work anywhere in the statement, including the `SET` list of an `UPDATE`, which gives a partial update (PATCH) in one statement: `UPDATE members SET {?WithRole: role = :role:string, }{?WithScore: score = :score:int64, }updated_at = CURRENT_TIMESTAMP WHERE id = :id:int64`.
- If a block wraps columns in the `SELECT` clause (`WithOrgDetails` above), those struct fields (`OrgName`, `OrgPlan`) are left at their zero values when the block is off, and scanned normally when it is on. This is one rule for every row field a call does not fill (an absent block's column, a column outside the `SelectCols` mask below): it holds its zero value, which is also a real value, so a row alone cannot tell "not selected" from "zero". The generated row type says so in its Go doc.
- **Forwarded values.** An `Arg[T]` parameter used only inside a block gives the block two constructors: `Name(v T)`, usable everywhere, and `NameArg(v sqlgen.Arg[T])`, whose option only a `Pipeline` method takes (section 3.4, "Forwarding values").

#### Writes keep a filter (`allow_unfiltered`)

An absent option widens a statement. For a `SELECT` that is the point; for a write it can rewrite or empty a table. So every write of a statement with optional blocks or `sqlgen.Query` slots that can change rows already there (in data-modifying CTEs too, and after `EXPLAIN`) is generated only when its own text proves a filter that no option takes away:

```yaml
statements:
  - name: DeleteSessions
    kind: exec
    sql: |
      DELETE FROM sessions
      WHERE user_id = :user_id:int64                    -- stays whatever the options are
        {?OlderThan: AND created_at < :before:int64 }
```

- the `WHERE` keyword is outside every block, and nothing at the top level of the condition, inside the blocks at that level included, is an `OR` (nor MySQL's `XOR` or `||`); parentheses may hold one;
- one operand of the condition's top-level `AND`, outside every block (a block beside it starts or ends with `AND`), is `<column> <comparison> <value>`, or a parenthesised condition that has such an operand;
- the column is one of the table the write changes: `<alias>.<column>`, or `<table>.<column>` when the table has no alias; a bare `<column>` only when the write reads no other table (no `FROM`, `USING` or join). Each table a write changes needs such an operand: a MySQL multi-table `UPDATE` changes the tables its `SET` list qualifies (so each assignment must be qualified), a multi-table `DELETE` the tables it lists;
- the comparison is `=`, `<=>`, `<`, `<=`, `>`, `>=`, `IN (...)`, `= ANY (...)` or `BETWEEN [SYMMETRIC] ... AND ...`;
- the value names no column: parameters, literals (numbers, strings, `TRUE`, `FALSE`, `NULL`, `CURRENT_DATE`, ...), and arithmetic, `||` (outside MySQL), casts (`CAST`, `::`) and function calls of them. A subquery, a composed query, a `CASE`, or a SQLite or MySQL `"..."` (a name, as the context or `ANSI_QUOTES` make it) is not a value;
- the text that leaving a block out, or putting it in, places side by side reads as it does apart: `1{?A:0}` would be `10`, `-{?A: 0 }-` a comment (a space between them is enough);
- an `INSERT` that can change rows already there (`REPLACE`, SQLite's `INSERT OR REPLACE`, `ON CONFLICT ... DO UPDATE`, `ON DUPLICATE KEY UPDATE`, in a block or not) changes the rows its new ones conflict with. The expressions that give the new rows (the `VALUES` list, MySQL's `SET`, or the `SELECT` list) may call only the built-in scalar functions sqlgen lists that return one value, unquoted and unqualified (an aggregate or a function of yours is not among them): a set-returning function (`generate_series`, `unnest`) multiplies the rows past any proof. Then rows it lists (`VALUES`, MySQL's `SET`) need nothing more; `VALUES ... UNION SELECT ...` is a query. Rows a query supplies need one of two proofs: the query is one `SELECT ... FROM <one table> [AS alias] WHERE <condition>` (after `WITH` queries, or in parentheses; no join, derived table or `UNION`) whose condition filters that table as above, a bare column included; or, for an `INSERT` without `REPLACE`, every `ON CONFLICT (<columns>)` target names a column to which the `SELECT` list, outside the blocks, gives a value through the `INSERT`'s column list (`INSERT INTO t (tenant_id, ...) SELECT :tenant_id, ... ON CONFLICT (tenant_id, ...)`): a row the upsert changes then holds that value, as if an `UPDATE` compared the column with it. `REPLACE`, MySQL's upsert and `ON CONFLICT ON CONSTRAINT` have no such target;
- a `MERGE` always counts as unfiltered, and so does a statement that starts, after opening parentheses or `EXPLAIN` and its options, with anything but `SELECT`, `VALUES`, `TABLE`, `WITH`, `INSERT`, `REPLACE`, `UPDATE`, `DELETE` or `MERGE` (`TRUNCATE`, `CALL`, DDL, `EXPLAIN EXECUTE`); SQL the analysis cannot read (a MySQL `/*! ... */` comment, a number that runs into a word, as `1e1or`, text that a block joins to its neighbour) is refused, in a `SELECT` too: unread text may hold a write.

Nothing else counts. A join condition, a condition on another table, `<>`, `NOT IN`, `IS NULL`, `EXISTS (...)` or `IN (SELECT ...)` may narrow the write further, but is not its filter; the names that `WITH` queries, derived tables and joins declare play no part. A statement without options or composed queries is not checked: its SQL is what runs. Nor is what the schema does beyond the statement's text: triggers, foreign-key actions (`ON DELETE CASCADE`), and SQLite's `ON CONFLICT REPLACE` declared on a column or table constraint (`UNIQUE ON CONFLICT REPLACE`), with which a plain `INSERT`, unchecked here, changes existing rows.

The rule errs on the side of refusing. It protects against filters that options can take away, not against a value chosen to match every row (`id > :min` with the smallest `min`). `allow_unfiltered: true` on the statement accepts the risk (and is itself an error where it is not needed). Independently of it, the `SET` list of an `UPDATE` or upsert with optional blocks must be valid with every combination of options: keep at least one complete assignment outside the blocks and give each optional one its comma (`{?Name: , name = :name:string}` after it, or `{?Name: name = :name:string,}` before it). `allow_unfiltered` does not skip this check. Two options that assign the same column are left to the database.

#### Runtime Column Projection (`SelectCols`)

Every `kind: one` or `kind: many` statement with at least two unconditional output columns can return a subset of them, in either argument style. The mask is a type of its own per statement, `<Name>Cols`, with the constants `<Name>Col<X>` and `<Name>ColsAll` (statements sharing a `result_type` each get their own set, since each projects its own columns). A mask of another statement, a number variable, an order or a cursor does not compile where a `<Name>Cols` is expected:

```go
// Generated mask type and constants for SearchMembers (returning MemberRow):
// type SearchMembersCols uint64
// SearchMembersColID, SearchMembersColOrgID, SearchMembersColEmail, SearchMembersColRole,
// SearchMembersColStatus, SearchMembersColScore, SearchMembersColsAll

// SearchMembers is positional and has blocks: a mask is one more of its options.
// Compact list view: only fetch ID, Email, and Role over the wire!
rows, err := q.SearchMembers(ctx, orgID, SearchMembersColID|SearchMembersColEmail|SearchMembersColRole)

// A positional statement without blocks (a kind: one statement GetMember returning MemberRow): a trailing
// variadic argument, selectCols ...GetMemberCols. No argument returns every column.
m, err := q.GetMember(ctx, memberID, GetMemberColID, GetMemberColEmail)

// Struct style: the SelectCols field of <Name>Params.
```

- Several masks passed to one call add up (they are not "the same option twice"). Selecting nothing (`SelectCols: 0`, or no mask) or `SearchMembersColsAll` selects all unconditional columns. A bit that is none of the statement's constants (`SearchMembersCols(1 << 40)`) is not ignored: the call returns `sqlgen.ErrInvalidArgument` and nothing is sent.
- Setting specific bits omits unselected unconditional columns from the rendered `SELECT` list and skips scanning them, saving network bandwidth and allocation for wide rows; unselected fields keep their zero values.
- **Some columns are always selected.** Every non-zero mask also selects, decided when the code is generated (no runtime cost):
  - in a statement with `sqlgen.Order` (and `sqlgen.Seek`), every column of the `Order(...)` list (which includes the tie-break column), because `<Name>SeekAfter(row, order)` builds the next page's cursor from those fields: `SelectCols: PageItemsColName` returns `name` plus the sort columns;
  - every column whose output name the SQL outside the select list uses, in or out of a `{?Name: ...}` block (`SUM(score) AS total` with `ORDER BY total DESC`, `GROUP BY k`, `HAVING total > 0`), because without it that name would be undefined or would bind to a table column. The match errs toward selecting a column too many: it ignores case and quoting (`"total"`, `` `total` ``, `[total]`) and also counts a name inside a string literal or a comment. It leaves out a name qualified by a table (`t.total`), a function call (`max(...)` for `MAX(x) AS max`) and, before any `HAVING`, a column that is the bare table column of the same name (`SELECT id ... ORDER BY id` stays valid without it; MySQL and MariaDB resolve a `HAVING` name against the select list only, so there it counts).

  Their `<Name>Col<X>` constants exist like the others, so a mask can name them or not and means the same.
- The projection exists whenever the statement has two or more unconditional output columns whose list is a plain span of the `SELECT` / `RETURNING` clause, and none of these holds (each would make a projected statement invalid or return other rows):
  - a plain `SELECT DISTINCT` or `DISTINCTROW` (`DISTINCT ON (...)` has the projection), or a comment, an optimizer hint or a modifier (`SQL_CALC_FOUND_ROWS`, ...) between `SELECT` and the first column;
  - a `UNION` / `INTERSECT` / `EXCEPT` of the statement's own (one inside a subquery does not count);
  - an integer item in a `BY` list, a `ROLLUP` / `CUBE` / `GROUPING SETS` list or a `DISTINCT ON` list (`ORDER BY 2`, `GROUP BY 1`), which names an output column by its position; a window's `ORDER BY 1` counts too.

  It does not depend on the argument style. The mask is passed the same way to `<Name>`, `<Name>Query`, the `Pipeline` method, `<Name>Seq` and `<Name>Stream`, and never changes the default path: the call without it uses the same cached statement and fast slot as before. A positional parameter that maps to the Go field `SelectCols` (`:select_cols:...`) is rejected, as in the struct style.
- Why a trailing variadic (or one more option): the common call carries nothing, the parameters keep the order of the SQL, and no statement needs a second method; a leading mask argument would make the common call carry a meaningless `0`.

---

### 2.6. Keyset Pagination (`sqlgen.Seek` & `sqlgen.Order`)

Avoid slow `OFFSET` pagination on deep pages using `After:sqlgen.Seek` (in `WHERE`) and `Sort:sqlgen.Order(col1, col2, ...)` (in `ORDER BY`).

**Requirements for correct pages.** The sort columns must be `NOT NULL`, and the last column listed must be unique (a primary key, say) so that it breaks every tie. `sqlgen-verify` (section 1) checks both against the database. `sqlgen` compares each column with `<` / `>` / `=`, and any comparison with `NULL` is unknown, so a row whose sort column is `NULL` is skipped by every page after the first; engines also disagree on where `NULL`s sort. If a column can be `NULL`, sort on `COALESCE(col, sentinel)` in a subquery or generated column instead. The pagination test suite (`internal/integration/suite_test.go`) checks every ASC/DESC combination and page size against an in-memory oracle on every supported engine, on duplicate-heavy but non-null data. A seeded differential suite (`internal/integration/fuzz_*_test.go`) additionally pages random `Order` specs of 1 to 12 columns, with mixed directions, tied keys and `int64` extremes, over every engine and SQLite (`SQLGEN_FUZZ_SEED` replays a failure).

```yaml
statements:
  - name: ListMembersPaginated
    kind: many
    result_type: MemberItem
    args: struct
    sql: |
      SELECT
        id:int64,
        role:string,
        score:int64,
        created_at:int64
      FROM members
      WHERE org_id = :org_id:int64
        AND :after:sqlgen.Seek
      ORDER BY :sort:sqlgen.Order(role, score, created_at, id)
      LIMIT :limit:int64
```

**Important Rules for `Seek` & `Order`**:
1. Every column listed in `sqlgen.Order(col1, col2, ...)` must match an unconditional selected column name (or alias) in the `SELECT` list, and at most 12 columns may be listed (the sort selection is packed into 5 bits per term, so every column of a valid directive can be named in one sort and none is silently dropped). A column is named by its output name or alias, or by its expression (`l.id`, `a.grp`), in that order of preference, as `ORDER BY` reads a bare name; a qualified name must be the expression of a selected column (`b.score` does not name `abs(b.score - 2) AS score`). The keyset predicate is a `WHERE` condition, which cannot read an output alias and cannot tell two joined columns of one name apart, so `sqlgen` writes each column there as its own select-list expression: `p.price_minor AS price, l.id AS listing_id` pages with `WHERE (p.price_minor, l.id) > (...)`, and names that two tables share (`a.id`, `b.id`) need no qualifier in the list. `ORDER BY` keeps the output name (the qualified name for an unaliased qualified column such as `a.grp`, which SQLite would find ambiguous next to the `grp` of another table). An alias of an expression that holds a parameter or an optional block cannot be repeated in the `WHERE` clause, and the alias cannot stand for it there (PostgreSQL, CockroachDB, MySQL, MariaDB and TiDB do not read an output alias in `WHERE`; SQLite does only when no table in `FROM` has a column of that name, and otherwise compares that column, so with `abs(n - :x) AS n` pages would skip or repeat rows): generation fails on every engine and says so. Select the expression from a derived table under the sort name instead: `SELECT id:int64, n:int64 FROM (SELECT id, abs(n - :x:int64) AS n FROM t) AS d WHERE :after:sqlgen.Seek ORDER BY :sort:sqlgen.Order(n, id)`. `sqlgen.Seek` pages a `SELECT` statement only, and must be an `AND`-ed condition of its outermost `WHERE` or `HAVING` (grouping parentheses are fine, unless the first thing in them is a subquery), not of a derived table, CTE or subquery, nor of a join's `ON`, and the statement cannot be a `UNION` / `INTERSECT` / `EXCEPT`: inside a derived table it would compare that table's columns, in the `ON` of an outer join the preserved rows would come back on every page, and so would the other arms of a compound statement. Both are generate-time errors.
2. `sqlgen` generates, per statement, the types the statement takes and the helpers that build them. Every name starts with the statement's name `<Stmt>`:
   - `<Stmt>Order`: the sort, a type of its own (the `Sort` field above). Build it with `<Stmt>OrderOf(<Stmt>OrderBy<Col>.Asc(), <Stmt>OrderBy<Col>.Desc(), ...)`; the terms are `<Stmt>OrderTerm` values, the columns `<Stmt>OrderCol` constants. The zero value is the default order (rule 4).
   - `<Stmt>Seek`: the keyset cursor, a type of its own (the `After` field above). Its zero value is the first page. Build the cursor of the next page with `<Stmt>SeekAfter(row, order)` (`row` is the last row of the page, a `<RowType>`; `order` is the `<Stmt>Order` that page was sorted by), or, from values you stored, with `<Stmt>SeekAt(order, <Stmt>SeekKey{Role: "admin", Score: 50, CreatedAt: 7, ID: 9})`: `<Stmt>SeekKey` has one named, typed field per `sqlgen.Order` column (a page token decoded into the wrong type does not compile, and two values of the same type cannot be swapped by position).

   **One set per statement.** Every statement with a `sqlgen.Order` gets its own types and tokens; nothing is keyed by the row type. Statements that share one `result_type` may therefore declare different `sqlgen.Order` lists, each with its own `<Stmt>OrderBy<Col>` tokens and its own `<Stmt>SeekAfter` (there is no cursor method on the row type: a row type shared by statements with different sort lists has no single cursor).

   **Misuse does not compile, or fails loudly.**
   - A column mask (`<Stmt>Cols`, section 2.5), an order (`<Stmt>Order`) and a cursor (`<Stmt>Seek`) are three different types per statement. Passing the one of another statement, an order where a cursor is expected, a mask where an order is expected, or a number variable, does not compile. The fields of `<Stmt>Order` and `<Stmt>Seek` are unexported: outside the generated package the only way to get one is the generated constructors above (an explicit conversion between two statements' struct types, or code in the generated package itself, can bypass this; the runtime checks below still apply). An untyped constant such as `SelectCols: 3` converts to the mask type: its bits are checked at runtime.
   - `<Stmt>OrderOf` takes `<Stmt>OrderTerm` values, so the tokens of another statement, a column without a direction and a plain `uint8` do not compile either. A term list that repeats a column, contains a zero term, or names a column the statement does not have (only reachable by converting an arbitrary number, `<Stmt>OrderCol(40).Asc()`) makes the statement method return `sqlgen.ErrInvalidArgument` instead of running a different sort.
   - A cursor remembers the order it was built under, because it is the position after one row **in that order** (the last row of an ascending page is the first row of a descending one). Using it with another order returns `sqlgen.ErrInvalidArgument`, and the error names the statement and both orders: `ListMembersPaginated: the cursor was built under the order (score ASC, id ASC) and cannot be used with the order (score DESC, id DESC)`. Two spellings of the same order are the same order (`OrderOf(Score.Desc())` and `OrderOf(Score.Desc(), ID.Desc())`, rule 4), and the default order (`<Stmt>Order{}`) is an order like any other: a cursor built under it is only valid with it or a spelling of it.
   - A mask with a bit the statement has no column for returns `sqlgen.ErrInvalidArgument` (section 2.5). The generated cursor always carries every `sqlgen.Order` column of its statement, with its Go type, so it cannot disagree with the sort in arity or type (a wrongly typed value would otherwise bind silently, and SQLite, which compares across types, would return a wrong page).
3. **First Page vs. Subsequent Pages**:
   - On Page 1, pass the zero cursor (`After: ListMembersPaginatedSeek{}`, or leave the field out; in the positional style the cursor is a required argument, so a first page is asked for explicitly). A `Seek` or `Order` used only inside an optional block travels in that block's option, like any parameter. `sqlgen` renders `TRUE` and binds `0` cursor parameters.
   - On Page 2+, pass `After: <Stmt>SeekAfter(lastRow, order)` with the same `order` as `Sort`.
   - If all sort columns share the same direction (all `ASC` or all `DESC`), `sqlgen` renders compact row-value comparison `(col1, col2) > (?, ?)` (or `<`).
   - If sort directions are **mixed** (e.g. `score DESC, id ASC`), `sqlgen` automatically renders a B-tree index-friendly bounding-box prefix (`col1 <= ?`) combined with exact lexicographical tie-breaking `OR` branches!

4. **Defaults for a short or empty `Sort`.** A zero `<Stmt>Order` (an unset `Sort` field, or `<Stmt>OrderOf()`) is the order the statement lists: every `sqlgen.Order` column, in the listed order, ascending (`ORDER BY role ASC, score ASC, created_at ASC, id ASC` for the example below). A partial `Order` keeps the terms you gave, in your order, and appends the last column listed (the unique tie-breaker) if you did not name it, using the direction of the **last term you gave** (so `Desc(score)` gives `score DESC, id DESC`, and `Desc(score), Asc(role)` gives `score DESC, role ASC, id ASC`); name the tie-breaker yourself to choose its direction. The tie-breaker is always part of the sort: `OrderOf(ID.Asc())` sorts by `id ASC` alone.

```go
sortSpec := ListMembersPaginatedOrderOf(
    ListMembersPaginatedOrderByRole.Asc(),
    ListMembersPaginatedOrderByScore.Desc(),
    ListMembersPaginatedOrderByCreatedAt.Asc(),
    ListMembersPaginatedOrderByID.Asc(),
)

// Page 1:
page1, err := q.ListMembersPaginated(ctx, ListMembersPaginatedParams{
    OrgID: orgID,
    After: ListMembersPaginatedSeek{}, // first page
    Sort:  sortSpec,
    Limit: 25,
})

// Page 2 (using the last row from Page 1 and the order Page 1 was sorted by):
if len(page1) > 0 {
    last := page1[len(page1)-1]
    page2, err := q.ListMembersPaginated(ctx, ListMembersPaginatedParams{
        OrgID: orgID,
        After: ListMembersPaginatedSeekAfter(last, sortSpec),
        Sort:  sortSpec,
        Limit: 25,
    })
    _ = page2
}
```

---

### 2.7. Runtime Query Composition (`sqlgen.Query` Currying)

Every `subquery` statement, and every `one` or `many` statement that is a `SELECT` (including `WITH ... SELECT`), `<Name>` generates a currying constructor `<Name>Query(...) sqlgen.Query`, a package-level function (there is no `*Queries` method form: it is stateless, composition happens before any DB handle exists, and a method would only ignore its receiver). You can compose curried queries into parent queries using `:sub:sqlgen.Query` slots inside `WITH` CTEs, `FROM (...)`, or `WHERE col IN (:sub:sqlgen.Query)`:

```yaml
statements:
  - name: ActiveOrgs
    kind: subquery
    sql: |
      SELECT id
      FROM organizations
      WHERE plan_tier IN (:tiers:[]string) AND is_active = 1

  - name: CohortMemberIDs
    kind: subquery
    sql: |
      SELECT m.id
      FROM members m
      WHERE m.org_id IN (:active_orgs:sqlgen.Query)
        {?WithRole: AND m.role = :role:string }
        AND m.score >= :min_score:int64

  - name: AggregateCohortInvoices
    kind: many
    result_type: CohortSummary
    args: struct
    sql: |
      WITH target_members AS (:member_query:sqlgen.Query)
      SELECT
        i.currency:string,
        COUNT(*) AS invoice_count:int64,
        COALESCE(SUM(i.amount_cents), 0) AS total_cents:int64
      FROM invoices i
      WHERE i.member_id IN (SELECT id FROM target_members)
        AND i.status = :status:string
      GROUP BY i.currency
      ORDER BY i.currency ASC
```

Usage in Go:

```go
orgsQ := ActiveOrgsQuery([]string{"enterprise", "pro"})
membersQ := CohortMemberIDsQuery(orgsQ, 50, WithRole("admin"))
summaries, err := q.AggregateCohortInvoices(ctx, AggregateCohortInvoicesParams{
    MemberQuery: membersQ,
    Status:      "paid",
})
```

A `sqlgen.Query` can come from **another generated package** of the same engine: packages generated independently (each with its own `sqlgen.yaml`) compose each other's queries, nested to any depth (see "Several generated packages" in section 3.4). A `sqlgen.Query` is an immutable value: its fields are unexported, and the zero value fails with `sqlgen.ErrUninitializedQuery`. Composing a query generated for another engine (a `mysql` query in a `postgres` statement) fails the statement with `sqlgen.ErrInvalidArgument`. A `sqlgen.Query` composes SQL; it is not an access-control boundary (a tenant predicate still belongs in the SQL or in the database's permissions).

---

## 3. Generated Go API & Execution Modes Reference

### Constructing `*Queries`

```go
q := New(db) // uses default cache configuration
// Or with custom cache & batch options:
q := New(db,
    sqlgen.WithMaxPreparedStmts(512),
    sqlgen.WithMaxSQLVariants(4096),
    sqlgen.WithMaxBatchParams(4000),
)
defer q.Close()
```

### 3.1. Reading Modes (`kind: one` & `kind: many`)

For a `kind: exec` statement `<Name>`:
- `q.<Name>(ctx, ...) (sql.Result, error)`

For a `kind: one` statement `<Name>`:
- `q.<Name>(ctx, ...) (<RowType>, error)` — returns `sql.ErrNoRows` if no row matches.

For a `kind: many` statement `<Name>` there are exactly two methods:
- `q.<Name>(ctx, ...) ([]<RowType>, error)` — returns all matching rows as a slice. A query that matches nothing returns a `nil` slice and no error: test `len(rows) == 0`, not `rows == nil`.
- `q.<Name>Seq(ctx, ...) iter.Seq2[<RowType>, error]` — Go 1.23+ range-over-func iterator that streams rows in $O(1)$ memory and automatically closes `*sql.Rows` (and releases the cached `*ManagedStmt`) even if the caller exits the `for range` loop early with `break` or `return`, and when the loop body panics.

`<RowType>` is the row struct (`<Name>Row`, or your `result_type`), or, for a statement with a single output column and no `result_type`, the column's own type (`int64`, `time.Time`, `[]byte`, `*string`, ...): `q.CountUsers(ctx) (int64, error)`, `q.UserEmails(ctx) ([]string, error)`.

Iterate with a `for row, err := range q.<Name>Seq(ctx, ...)` loop: it is the way to consume rows one at a time (check `err` first on every iteration; `break`, `return` and a panic in the body all release the rows). To gather the rows into a slice there is one helper in `sqlgen`, which works for every `iter.Seq2[T, error]` (every `<Name>Seq`, `<Name>StreamSeq`, `sqlgen.MapSeq2(...)`):
- `sqlgen.AppendTo(dst []T, seq) ([]T, error)` — appends the rows to the caller's slice (like `append`: use the returned slice, which reuses `dst`'s backing array while its capacity suffices; pass `buf[:0]` to reuse a buffer across calls and avoid growing a new slice per call; pass `nil` to get a new slice, which is what `q.<Name>` does). On an error it returns `(dst, err)` with `dst` exactly as you passed it, so the data you already held is never dropped (never a partial slice). It allocates nothing beyond what `append` grows. A nil `seq` is `sqlgen.ErrNilArgument`.

```go
for o, err := range q.ListOpenOrdersSeq(ctx, symbol) { // one row at a time
    if err != nil {
        return err
    }
    if err := process(o); err != nil {
        return err
    }
}
rows, err := sqlgen.AppendTo(buf[:0], q.ListOpenOrdersSeq(ctx, symbol)) // reuse a buffer
```

---

### 3.2. Automatic Chunking & $O(1)$-Memory Streaming (`<Name>`, `*Stream`, `MapSeq2`)

#### Automatic Wire-Safe Chunking (the plain `<Name>` method)

Database drivers enforce hard limits on parameters per statement (e.g., 65,535 in PostgreSQL, 32,766 in SQLite). `sqlgen` starts a chunk at no more than `16384` parameters by default (see `WithMaxBatchParams`). When a `kind: exec` or `kind: many` statement has exactly one collection parameter (a tuple slice `[]Tuple` or a 1D slice `[]T`) and no `sqlgen.Order`, `sqlgen.Seek` or composed `sqlgen.Query` parameter, the plain method `<Name>` (and, for `many`, `<Name>Seq`) splits the collection into chunks that fit; there is no separate "batch" method:

- `kind: exec`:
  - `q.<Name>(ctx, ...) (sql.Result, error)` — the result sums `RowsAffected()` over all chunks (`LastInsertId()` is the one of the final chunk).
- `kind: many`:
  - `q.<Name>(ctx, ...) ([]<RowType>, error)` — the rows of all chunks, concatenated in chunk order (so `RETURNING` rows keep the presorted order across chunks).
  - `q.<Name>Seq(ctx, ...) iter.Seq2[<RowType>, error]` — the same rows as an iterator. It runs the chunks one after the other but does not open a transaction of its own (a lazily consumed iterator cannot own one): run it on a `WithTx`/`InTx` query when a multi-chunk `INSERT ... RETURNING` must be all or nothing.

The pipeline method (`pl.<Name>(...)`) queues the statement as one operation: it does not chunk, so split the collection yourself if it can exceed the parameter limit. An operation whose bound parameters pass the wire limit (65,535 placeholders on the `$N` dialects, 32,766 on the `?` ones; its collection's elements, its other parameters and those of the conditions over its future all count; `WithMaxBatchParams` does not apply, since nothing is chunked) fails the pipeline with a `*sqlgen.CollectionTooLargeError` (its `Pipeline` and `Params` fields are true; `Items` and `Limit` count parameters) before anything is sent: nothing reaches the database, no transaction is begun.

**Only decomposable statements are chunked.** Chunking is correct only when the statement's result is the concatenation of the per-chunk results. `sqlgen` decides this lexically and conservatively at generate time; when it cannot be sure, the statement is *not decomposable*. A statement is decomposable when:

- its collection is the `VALUES` list of a top-level `INSERT` (with or without `ON CONFLICT` / `ON DUPLICATE KEY UPDATE` / `RETURNING`), or
- its collection is a positive `IN (...)` list (1D or tuple slice) that is a whole conjunct of the top-level `WHERE` of a `SELECT`, `UPDATE` or `DELETE` (`... WHERE org = :org AND id IN (:ids:[]int64)`, also inside parenthesised `AND` groups), with or without `RETURNING`, or
- its collection is a `VALUES` list joined as a row source into a top-level `UPDATE` or `DELETE` (a bulk update), with or without `RETURNING`: `UPDATE t SET n = n + v.d FROM (VALUES :rows:[]D(ID:int64, D:int64)) AS v(id, d) WHERE t.id = v.id`, the same with `WITH v(id, d) AS (VALUES ...) UPDATE ... FROM v WHERE ...` (the statement's only CTE, named only by that `FROM`), `DELETE FROM t USING (VALUES ...) AS v(id) WHERE t.id = v.id`, or `UPDATE t JOIN (VALUES ...) AS v(id, d) ON t.id = v.id SET ...`. The join must be an inner join with an equality between a column of `v` and a column of another table as a whole conjunct of the top-level `WHERE` / `ON` (no `OR` at the top level), and `v` may appear elsewhere only as `v.col` (not as a table in a sub-query: `(SELECT sum(d) FROM v)` is not row-wise). Each chunk then changes the rows its own `v` rows match. Repeated rows (equal in every field) are dropped before chunking, as in `IN` lists (below); two different rows with one key match one target row, which one statement changes once, from one of them the engine picks, while chunks change it once per chunk they land in: give each key one row. (MySQL accepts a `VALUES` table only as `VALUES ROW(...), ROW(...)`, which a tuple slice does not generate: there, write bulk updates as `INSERT ... ON DUPLICATE KEY UPDATE` or an `IN` list.)

and the top level of the statement (plus any parenthesised group around the `IN` list) contains none of: `GROUP BY`, `HAVING`, `DISTINCT` (incl. `DISTINCT ON`; the comparison `IS [NOT] DISTINCT FROM` does not count), `ORDER BY` (a global order is not the concatenation of per-chunk orders), `LIMIT` / `OFFSET` / `FETCH` (incl. MySQL `UPDATE`/`DELETE ... ORDER BY ... LIMIT`), a window function (`OVER`, `WINDOW`), a set operation (`UNION`, `INTERSECT`, `EXCEPT`) or, for an `IN` list, `OR`. Optional `{?Flag: ...}` blocks count as if they were on. An `IN` list under `NOT` (`NOT IN`, `NOT (... IN ...)`), inside `CASE`, a comparison or `IS ...`, in an `ON`/`SET`/projection clause, or inside a sub-query, CTE body or derived table (including `WITH v AS (VALUES :rows:[]T(...)) UPDATE ...`), and an `INSERT ... SELECT`, are not decomposable. In a `SELECT`, sub-queries that do *not* contain the collection (a scalar sub-query in the projection, even with `COUNT(*)`; an `EXISTS` in another conjunct; a CTE that does not read the collection) are evaluated per row or independently of the chunking, so they do not matter, with the exception below.

**A chunked write reads only the rows it writes.** The chunks run one after the other, so whatever a chunk reads may already hold the earlier chunks' writes: `UPDATE t SET n = (SELECT max(n) FROM t) + 1 WHERE id IN (...)` would set a later chunk's rows above the earlier chunk's, where one statement sets them all from the same maximum. So a statement that writes (`INSERT`, `UPDATE`, `DELETE`) is not decomposable when it has a sub-query or CTE anywhere (its `SET`, `WHERE`, `VALUES` row template, `ON CONFLICT`, `RETURNING`), other than the `WITH v AS (VALUES ...)` that holds the collection, or reads another table: one in `FROM`, `USING`, a `JOIN` or after a comma, other than the collection's own `VALUES` rows. sqlgen knows no schema, so every other table counts: a view, a synonym or another spelling may be the written table. Nor may it change what its collection matches on: an `UPDATE` that sets a column named in the conjunct holding its `IN` list, or in a `WHERE` / `ON` conjunct naming the joined `VALUES` rows (`UPDATE t SET k = k + 1 WHERE k IN (...)`), is not decomposable, since a later chunk would match the rows an earlier one changed (on PostgreSQL, setting the field `c.f` of a composite column sets `c`, and a `U&"..."` name, which sqlgen does not decode, refuses a statement that sets columns); nor is a `MERGE` (a later chunk would match the rows the earlier ones inserted). On PostgreSQL and CockroachDB, an upsert whose update sets a column of its conflict target (`ON CONFLICT (k) DO UPDATE SET k = excluded.k + 1`; `k = excluded.k` keeps the key and counts as no change), or whose target is `ON CONSTRAINT` (sqlgen cannot see its columns), is not decomposable either: one statement fails when a row it changed conflicts with a later row (`cannot affect row a second time`), where a later chunk would change it again. MySQL, MariaDB and SQLite apply the rows of one upsert one after the other, each seeing the rows before it, as the chunks do, so there it is chunked. A `SELECT` with a data-modifying `WITH` is not decomposable either (each chunk would run the CTE). These rules are conservative (an authorization `EXISTS (SELECT ... FROM perms ...)` in a bulk `UPDATE` refuses it too): such a statement runs as one statement, and fails with `sqlgen.ErrCollectionTooLarge` above the limit. What the SQL text does not show is yours to keep out of a chunked write, since sqlgen knows no schema. Chunks then differ from one statement when:

- a function or trigger reads the written table;
- a generated column the collection matches on is computed from a column the statement sets (`WHERE g IN (...)`, `g` generated from `n`, `SET n = ...`): a later chunk matches the rows an earlier one moved;
- a constraint is checked at the end of the statement (on PostgreSQL a foreign key with the default `NO ACTION`, a `DEFERRABLE INITIALLY IMMEDIATE` constraint; on SQLite every foreign key that is not deferred): one statement may pass through rows the constraint forbids, a chunk may not. A self-referencing foreign key whose child rows come before their parents in the `INSERT` rows, or a unique key the statement shifts, fails a chunk. Order the rows, or make the constraint `DEFERRABLE INITIALLY DEFERRED` (checked at `COMMIT`; the chunks share one transaction);
- a foreign key cascades within the written table (`ON DELETE CASCADE` on a self-reference): one statement deletes every row it matched, while an earlier chunk's cascade deletes a later chunk's rows first. The rows are gone either way, but `RowsAffected` and the `RETURNING` rows miss those the cascade took.

**No call that could be an aggregate.** An aggregate returns one row for all the rows it reads, so a chunked statement calling one would silently return a row per chunk. A database accepts an aggregate of a statement's own level only in the select list (everywhere else it refuses it, or it is in a clause listed above), and sqlgen cannot know every function: so **every function call in the select list of a `SELECT` must be known not to be an aggregate**, at any depth (`coalesce(sum(n), 0)`), or the statement is not decomposable. Known are the common scalar built-ins of the dialect (string, math, date and time, JSON, array, ... functions; the sets are in `internal/sqlfunc`). Everything else counts as a possible aggregate: a user-defined function, a built-in sqlgen does not list, a schema-qualified or quoted name (`app.lower`, `"MyFn"`; PostgreSQL's `pg_catalog.` is read through), and syntax only aggregates and windows take (`DISTINCT`, `ORDER BY` or `*` as arguments, `FILTER`, `WITHIN GROUP`, `OVER`). On PostgreSQL and CockroachDB a column can be a call too: `t.count` is `count(t)` when `t` has no column `count`, so a qualified name ending in `any_value`, `array_agg`, `count`, `json_agg`, `json_agg_strict`, `jsonb_agg`, `jsonb_agg_strict`, `max` or `min` refuses chunking (write the column unqualified), as does a `U&"..."` identifier; `sqlgen-verify` looks the other qualified names up for aggregates of your own over a row. Calls elsewhere (`WHERE`, `SET`, `VALUES`, `ON CONFLICT`, `RETURNING`) need nothing.

A statement whose select list calls your own scalar functions says so, naming each as the SQL calls it:

```yaml
  - name: ListUsers
    kind: many
    scalar_functions: [app.display_name, initials]   # not aggregates: the statement may be chunked
    sql: |
      SELECT id:int64, app.display_name(id) AS name:string, initials(full_name) AS short:string
      FROM users
      WHERE id IN (:ids:[]int64)
```

The declaration is checked against the database by `sqlgen-verify` (section 1), so run it: declaring an aggregate scalar brings the silent per-chunk results back. An entry that is a built-in aggregate, a function sqlgen already knows, or that the statement does not need to be chunked, is an error.

An aggregate in a sub-query of the select list belongs to the sub-query, unless the columns it takes are the enclosing statement's, and sqlgen knows no table's columns. So it counts a possible aggregate there as the sub-query's own only when the `SELECT` holding it (one branch of a `UNION`) has a `FROM` and **every column it takes**, as an argument, in `FILTER (...)` or in `WITHIN GROUP (...)`, **is qualified by a name that**

- that `FROM` gives a table: its alias or, without one, its name, with or without the schema as written there; spelled identically (`FROM u AS X` does not name `x`); an alias on a parenthesized join hides the tables inside, and
- the `FROM` of the statement does not use anywhere, in any spelling: MySQL, MariaDB and SQLite take `t.n` from an outer `t` when the inner `t` has no column `n`.

```sql
SELECT o.id, (SELECT sum(l.amount) FROM lines l WHERE l.order_id = o.id) AS total:int64  -- chunked
FROM orders o WHERE o.id IN (:ids:[]int64)
--   sum(amount)                            refused: qualify the column
--   sum(l.amount * o.rate)                 refused: o is the statement's
--   (SELECT sum(o.amount) FROM lines o ...)  refused: give lines an alias the statement does not use
```

An aggregate that takes no column (`count(*)`, `count(1)`) is the sub-query's own when it has a `FROM`. A sub-query among the arguments, and any word that may be a column (only literals, parameters, calls, types and unambiguous keywords are read as anything else; SQLite's `true` and `false` name a column where there is one), refuse the statement. The same holds for calls sqlgen does not know to be scalar.

The select list must also be the same text on every call and every server: an optional block in it, or an executable comment (`/*! */`, `/*M! */`, `/*T! */`) anywhere in a MySQL or MariaDB `SELECT`, refuses chunking.

A non-decomposable statement is never chunked and has no `<Name>Stream` / `<Name>StreamSeq` form. A collection that fits one statement runs exactly as before (one statement); one that does not fit returns an error matching `sqlgen.ErrCollectionTooLarge` (a `*sqlgen.CollectionTooLargeError` naming the statement, the collection size and the limit; its `Reason` says why the statement cannot be chunked: `it uses GROUP BY`, the call that may be an aggregate, `it writes and reads another table ...`) **before anything is sent**: no statement, no transaction. Raise `WithMaxBatchParams` (up to the wire limit) or split the work yourself when a larger collection is legitimate (for example, run a `GROUP BY` per slice of ids and merge the groups in Go). Pipeline operations never chunk any statement (see above).

**Statements that are never chunked** (two or more collections, a collection used twice, a `kind: one` statement, a composed `sqlgen.Query`, `sqlgen.Order` / `sqlgen.Seek`, a collection inside an optional block) run as one statement of whatever size. When their bound parameters pass the wire limit (65,535 on the `$N` dialects, 32,766 on the `?` ones: SQLite's, applied to the whole MySQL family as well so that a statement fails alike on every engine of its dialect), the call returns a `*sqlgen.CollectionTooLargeError` (`Params` true: `Items` is the parameter count and `Limit` the wire limit; `Reason` says why the statement is not chunked, e.g. `a kind: one statement is never chunked`) **before anything is sent**, on every driver and path: `database/sql` drivers, `pgxwire` and `mysqlwire`, sequential calls and pipelines (inside `Try` and `If` too), never the driver's own error (`driver: bad connection`, `extended protocol limited to 65535 parameters`, MySQL's 1390, SQLite's `too many SQL variables`) and never a success on one path where another fails.

**How Adaptive Chunking (`PlanBatchChunk`) Works**:
- When a collection of size $N$ exceeds the driver's wire parameter limit (`MaxRowsPerBatch`), `sqlgen` automatically splits the slice into wire-safe chunks.
- **Repeated elements.** A repeat changes nothing within one `IN` list (or `VALUES` rows joined into an `UPDATE` / `DELETE`), but each chunk it lands in would match it again: `UPDATE ... SET n = n + 1 WHERE id IN (...)` would add 1 per chunk holding the id, and a `SELECT` would return the row once per chunk. So such a collection that does not fit one statement first loses its repeats (Go's `==`; the first copy is kept, in order, and the caller's slice is not modified; what is left runs as one statement, without a transaction, when it fits one), and `RowsAffected`, the rows returned and the rows changed are those of the one statement. An element of a nullable list (`[]*int64`) compares by the value it points to (nil only to nil). Go's `==` is narrower than the database's equality: strings equal under a case-insensitive or padding collation, one instant as `time.Time` values of two locations, two pointers to equal values inside a tuple, NaN, and the elements of a type `==` cannot compare (one holding a slice, a map or an interface) are not merged, and each chunk holding such a value matches it: normalise the keys first where that matters. The rows of an `INSERT` are all inserted, repeats included; on PostgreSQL two rows with one key fail one `INSERT ... ON CONFLICT DO UPDATE` (`cannot affect row a second time`) but are both applied when they land in different chunks. A stream is one call per batch, so a value repeated in two batches is matched by each.
- **A collection that fits runs as ONE statement.** When all $N$ rows fit one statement under the limit, the method sends exactly one statement of exactly $N$ rows: one round trip, statement-level atomicity, no implicit transaction, and identical behaviour on the first call with a size and on every later call (`3` rows are one 3-row statement, never `2 + 1`). Only a collection above the limit is chunked: full-limit chunks, then the remainder as one exact chunk, all inside the implicit transaction (or the caller's). **On a pool whose connections run batches** (pgxwire, mysqlwire, `sqlgen.WrapConnector`) the chunks of an `exec` statement go out together: `BEGIN`, the chunks and `COMMIT` are ONE network round trip while the chunks fit one group: at most 16 chunks and about 4 MiB of payload (each value counts 8 bytes plus the text or bytes it holds, whatever its type: strings and byte slices, pointers to them, arrays and slices of them, nullable and named types; a value that cannot be measured counts 256 bytes). The group is closed before the chunk that would pass either bound is queued, from the size of the arguments and before anything is rendered, so an oversized batch is never built (a chunk larger than the bound on its own is a group of one chunk). This bounds the memory a call holds beyond its arguments to a few times one group's payload, whatever the size of the values: the default 16 chunks of 16384 small values take a few tens of MB of heap while they are in flight (the driver encodes every parameter into the batch), and values of megabytes go two or three to a batch. A call of more groups is one round trip per group and the `COMMIT`, in the same transaction, whose `BEGIN` goes with the first group on `pgxwire` and is a round trip of its own (`START TRANSACTION`) on `mysqlwire`. The results, the errors and the rows left by a failure are those of the sequential path (a failing chunk fails the call, and the transaction is rolled back, whichever chunk it is; in a transaction `InTx` manages it also dooms that transaction, as a failed pipeline does, whichever way the chunks ran, so that a callback that swallows the error cannot commit the chunks before it), and a batch the connection declines (larger than the server's packet limit) runs sequentially, counted in `CacheStats.FallbackReasons`. The batches count in `CacheStats.WirePipelines` (a declined one in `SequentialPipelines`), but this is no pipeline: `WithWire(WireRequired)` does not apply to it, and `WithWire(WireOff)` turns it off. A `many` statement that only reads (a `SELECT` without a data-modifying CTE or `RETURNING`) does the same in its slice form `<Name>`. Everything else still runs one round trip per chunk: the `Seq` form (it reads its chunks lazily, so that stopping early skips the rest), the `many` Streams, and a `many` that writes (`INSERT ... RETURNING`: a batch commits before its rows are read, so a row that cannot be scanned would leave the writes committed, which the sequential path rolls back).
- **Heavy-Hitter Promotion**: When a batch size (e.g., `500` rows or `400` rows) recurs (`>= promoteThreshold`), `StmtCache` promotes that exact size to a Tier-2 prepared statement on its next miss. A size that does not recur stays a plain Tier-1 SQL string under the usual admission filter, so one-off sizes (a `1400`-row spike) run as one exact statement without displacing prepared statements.

#### $O(1)$-Memory Streaming Ingestion (`*Stream` & `*StreamSeq`)

When a statement is chunked (it is decomposable, see above), whether its collection parameter is a tuple slice (`[]Tuple`) or a 1D slice (`[]T`, say the ids of `DELETE ... WHERE id IN (:ids:[]int64)`), `sqlgen` also generates `<Name>Stream` (and, for `many` statements, `<Name>StreamSeq`). They take the lazy `iter.Seq2[<Elem>, error]` (`<Elem>` is the tuple type or `T`) **in place of** the collection parameter (same position in the argument list), so an arbitrarily large or lazy source is ingested in $O(1)$ memory. An empty source fails like an empty `IN` list (`sqlgen.ErrEmptySliceParam`; only an empty `INSERT ... VALUES` source is a no-op), and each chunk is presorted on its own when the collection has `ASC` / `DESC`:

- `kind: exec`:
  - `q.<Name>Stream(ctx, ..., seq iter.Seq2[<Elem>, error], ...) (sql.Result, error)` — pulls items from `seq` into a pooled buffer, runs each full buffer (`4096` rows, or about 4 MiB of payload, whichever comes first) as one call of `<Name>` (so, on a pool whose connections run batches, as one network round trip while the chunks fit one group, see above), and returns the summed result (`res.RowsAffected()` is the total).
- `kind: many`:
  - `q.<Name>Stream(ctx, ..., seq iter.Seq2[<Elem>, error], ...) ([]<RowType>, error)`
  - `q.<Name>StreamSeq(ctx, ..., seq iter.Seq2[<Elem>, error], ...) iter.Seq2[<RowType>, error]`
  - they pull items into a pooled chunk buffer of `256` items (or `MaxRowsPerBatch`, whichever is smaller) and flush each chunk via `<Name>Seq`.

`seq` is the only source of rows. With the struct argument style (`q.<Name>Stream(ctx, p, seq)`) the collection field of `p` must be empty: setting it returns an error matching `sqlgen.ErrInvalidArgument` that names the field (it used to be silently ignored). Emptiness follows the same structural rule as the plain method: an empty `seq` for an `INSERT ... VALUES` statement is a successful no-op, for a tuple `IN (...)` list it is `sqlgen.ErrEmptySliceParam` (nothing is sent).

**Atomicity.** `<Name>` of more than one chunk runs in its own transaction (all or nothing, unless called on a `WithTx`/`InTx` query, which uses the caller's): when a later chunk fails, the earlier ones are rolled back. A stream is not one transaction: every batch it runs (up to `4096` items for an `exec` statement, `256` for a `many` one, and about 4 MiB of payload for either) is atomic, but an error or a cancelled context part-way leaves the earlier batches committed. Run the stream inside `q.InTx` for all-or-nothing ingestion. Nothing is sent while a batch fills, and no timer flushes it: a slow source holds up to a batch of rows, uncommitted and unsent, until the batch is full or the source ends. The size of a batch has no option; to commit sooner, feed the stream a source that ends sooner, or call the slice form on batches you cut yourself. An error yielded by `seq` stops the stream and is returned (or yielded) as-is. A nil `seq` (and a nil callback passed to `InTx` or `PipelineTx`) returns `sqlgen.ErrNilArgument` instead of panicking. A stream of an empty iterator inserts nothing (section 2.3).

**Iterator Adapters in `sqlgen`** (all return plain `iter.Seq2[T, error]`):
- `sqlgen.FromSlice(items []T) iter.Seq2[T, error]` — wraps an in-memory slice.
- `sqlgen.FromSeq(seq iter.Seq[T]) iter.Seq2[T, error]` — wraps a non-error `iter.Seq[T]`.
- `sqlgen.MapSeq2(seq iter.Seq2[In, error], fn func(In) (Out, error)) iter.Seq2[Out, error]` — transforms a streaming query (`q.StreamOrdersSeq(...)`) directly into the input stream of a `<Name>Stream` or `<Name>StreamSeq` in $O(1)$ memory; the first error from `seq` or `fn` ends the stream.

```go
// Insert a slice through the streaming path:
res, err := q.InsertArchivedOrdersStream(ctx, sqlgen.FromSlice(orders))
```

```go
// Example: Stream fulfilled orders, transform them via MapSeq2, and stream-insert into archive!
orderStream := q.StreamFulfilledOrdersSeq(ctx, cutoffTimestamp)
archiveStream := sqlgen.MapSeq2(orderStream, func(o FulfilledOrderRow) (NewArchivedOrder, error) {
    return NewArchivedOrder{
        OrderID:    o.ID,
        CustomerID: o.CustomerID,
        TotalCents: o.TotalCents,
        ArchivedAt: nowUnix,
    }, nil
})
res, err := q.InsertArchivedOrdersStream(ctx, archiveStream)
insertedCount, _ := res.RowsAffected()
```

---

### 3.3. Transactions & Automatic Retries (`WithTx`, `InTx`, `Tx`, `WithTxRetry`)

#### Manual `*sql.Tx` Binding

```go
tx, err := db.BeginTx(ctx, nil)
if err != nil {
    return err
}
defer tx.Rollback()

txQ := q.WithTx(tx)
defer txQ.Close() // deterministically releases transaction-scoped prepared statements
```

#### Managed Closure Transactions (`InTx`) & Serialization Retries

`q.InTx` manages `BeginTx`, `txQ.Close()`, panic recovery (guaranteed `Rollback` before re-panicking), and `Commit`:

```go
err := q.InTx(ctx, nil, func(txQ *Queries) error {
    // All queries on txQ run inside the transaction and reuse q's Tier-2 prepared statements!
    return txQ.DebitAccount(ctx, senderID, amountCents)
}, sqlgen.WithTxRetry(sqlgen.DefaultRetryPolicy()))
```

- `sqlgen.WithTxRetry(policy sqlgen.TxRetryPolicy)` automatically retries the entire transaction closure with exponential backoff + full jitter when the database returns a transient serialization failure (`SQLSTATE 40001`), deadlock (`SQLSTATE 40P01`, MySQL `1213`), a TiDB optimistic write conflict (`9007`, `8022`), or lock timeout (`SQLSTATE 55P03`, MySQL `1205`, SQLite `SQLITE_BUSY` / `SQLITE_LOCKED`).
- **Only the database can ask for a retry.** An error is retried when it carries the typed code of a driver for one of the failures above (`SQLState()` of `pgx` / `lib/pq`, the number of a `go-sql-driver/mysql` `MySQLError`, the code of a `modernc.org/sqlite` error), wherever it came from, or when it is (or wraps, with `%w`) what the attempt's own `BEGIN`, sqlgen statements (preparing them included) or `COMMIT` returned, in which case lost connections (before the `COMMIT` only; `go-sql-driver/mysql`'s `invalid connection` and `pgx`'s `conn closed` among them) and message texts count too. Everything else is your application's and is final: an `io.EOF`, a `net.Error` (a failed HTTP call is a `*url.Error`, which is one) or a message quoting a database never re-runs the callback, so its effects outside the transaction are not repeated for them. A connection error of a statement you ran yourself on `Tx()` is not retried either. The callback still runs again after a conflict: keep effects outside the transaction idempotent.
- **A COMMIT that may have happened is never retried** (below).

#### A COMMIT whose outcome is unknown

A COMMIT that fails has not necessarily failed to commit. Every transaction sqlgen commits itself (`InTx`, `PipelineTx`, `Pipeline` / `Flush` outside any transaction, the transaction around a statement that runs in several chunks), on every path, sequential or single-round-trip, returns an error matching `sqlgen.ErrCommitOutcomeUnknown` (`errors.Is`) **when the transaction may or may not have been committed**, and never retries it:

```go
err := d.PipelineTx(ctx, queueTransfer, sqlgen.WithTxRetry(sqlgen.DefaultRetryPolicy()))
switch {
case errors.Is(err, sqlgen.ErrCommitOutcomeUnknown):
    // it may or may not have committed: look up the idempotency key queueTransfer wrote
case errors.Is(err, sqlgen.ErrCommittedResultUnreadable):
    // it committed and its results are lost: read back what you need; running it again would apply it twice
case err != nil:
    // nothing was committed
}
```

The error unwraps to its cause, so `errors.Is` / `errors.As` still reach the driver's error (`io.ErrUnexpectedEOF`, `context.Canceled`, a `*pgconn.PgError`). Both `ErrCommitOutcomeUnknown` and `ErrCommittedResultUnreadable` speak of the transaction whose call returned them, not of one around it: a callback of `d.InTx` that runs an independent transaction (`d.PipelineTx`, `d.Pipeline`) and returns its error rolls its own transaction back, although the error still matches. Where that difference matters, handle the inner error inside the callback and return one that does not wrap it (`%v`). `InTx` never returns `ErrCommittedResultUnreadable` for its own transaction. Short of `ErrCommittedResultUnreadable`, an error without `ErrCommitOutcomeUnknown` is returned only with positive proof that nothing was committed:

- the failure preceded the `COMMIT`: `BEGIN`, a statement, an assertion or your callback failed, nothing was sent (a context that had already ended, a connection the driver found closed before writing), or, in a single-round-trip batch, the server named an earlier statement as the failed one;
- or the server answered the `COMMIT` with an error that means it rolled the transaction back. Everything `WithTxRetry` retries is of this kind. By SQLSTATE (PostgreSQL, CockroachDB, YugabyteDB): `40001`, `40P01`, `40002`, `40000`, `55P03`, `25P02`, `25006`, `0A000`, and the classes `21`, `22`, `23` (deferred constraints), `27`, `09`, `2F`, `38`, `39`, `42`, `44`, `54`, `P0` (what deferred triggers raise). By error number (MySQL, MariaDB, TiDB): `1213`, `1205`, `1020`, `9007`, `8022`, `8028`, `8004`, `1062`, `1451`, `1452`, `3819`, `4025`, `1206`, `1614`, `1290`, `1792`, `3101`. SQLite: `BUSY`, `LOCKED`, `FULL`, `READONLY`, `CONSTRAINT`.

Everything else is unknown: a connection or context error once the `COMMIT` may have been sent (`driver.ErrBadConn` included), CockroachDB's `40003` (`statement_completion_unknown`, its "result is ambiguous") and `XXA00` (committed, but a schema change in it failed), the classes `08`, `57` (the backend terminated or the query canceled), `58` and `XX` (YugabyteDB reports timed out calls this way), MySQL's `1105`, `1180`, `3100`, `1053`, `1317`, and any code not listed above. TiDB closes the connection when it does not know the result. The codes are read from the typed errors of `pgx`, `lib/pq`, `go-sql-driver/mysql` and `modernc.org/sqlite`; An error of several codes is unknown unless each of them is on the list; an error without a code is unknown unless it is exactly `pgx.ErrTxCommitRollback`, `pq.ErrInFailedTransaction` or `mattn/go-sqlite3`'s `database is locked` / `database table is locked`.

What to do with it is your application's decision: sqlgen cannot know whether the work is safe to repeat. An inner error that matches either of the two and is returned out of an enclosing `InTx` never makes that one retry. A statement that runs outside any transaction commits by itself and its errors are the driver's own, unmarked; a `Commit` you call on your own transaction is yours to judge.

#### When the callback returns

The moment an `InTx` callback returns, or leaves by panicking, its transaction takes no more work: a statement, pipeline run or nested transaction started later fails with an error wrapping `sql.ErrTxDone`. What is already in progress (a goroutine the callback did not wait for) is waited for before `InTx` decides to commit or roll back, so a run that fails then still rolls the whole transaction back:

- a statement that returns no rows, or a pipeline run (`Flush`, `tx.Run`, a nested `PipelineTx`), completes, and counts: a nested `PipelineTx` that fails then rolls back the level around it too, whose callback never heard of the failure;
- a nested `InTx` still running is not waited for: it aborts the whole transaction (`sqlgen.ErrTxAborted`, which its own error matches too), since whatever it had left to do is refused and it must not be half committed;
- the wait ends when the transaction's context ends (the transaction is then rolled back), so give goroutines a context with a deadline, or better, wait for them inside the callback;
- a statement that returns rows and has not read them all yet (a `Seq`, `StreamSeq` or slice-returning method, an iterator you pulled from and did not stop included, a single-row method that has not returned) aborts the transaction too, and ending it closes the rows. MySQL, MariaDB and TiDB can roll a transaction back (a deadlock) while they are still sending rows, after which a `COMMIT` succeeds and commits nothing;
- a statement sqlgen runs as several (a collection split into chunks, a `Stream` method) that is still under way is not waited for either: it aborts the transaction, since only some of it may have run.

For the same reason, on MySQL, MariaDB and TiDB (and for a statement that names no engine) a transaction of `InTx` becomes rollback-only when reading the rows a statement returned ends in an error that no database sent (`sql.ErrNoRows` and `sql.ErrTxDone` apart): a single-row statement whose row cannot be scanned (a `NULL` into a field that takes none, a failing `Scanner`), a row the driver cannot decode, a statement context that ends while rows are read, also when a single row was scanned without an error but the context had ended by then. `database/sql` may then close the rows and discard what reading the rest of the result says. A statement that failed without returning rows (an argument `database/sql` refused, so nothing was sent) is not one of these.

#### Nested transactions

`tx.InTx(ctx, fn)` on a `*sqlgen.Tx`, and `InTx` / `PipelineTx` on a view that already runs in a transaction (the callback's `*Queries` of an enclosing `InTx`, a `WithTx` view of any package), run a **nested transaction**: a savepoint that sqlgen manages. What it does becomes part of the transaction around it, or is undone alone (a `Try` block inside a pipeline, section 3.4, is the same savepoint decided without leaving the pipeline):

```go
err := d.InTx(ctx, func(tx *sqlgen.Tx) error {
    err := tx.InTx(ctx, func(in *sqlgen.Tx) error { // a savepoint
        return in.Run(ctx, func(p *sqlgen.Pipeline) { vouchers.WrapPipeline(p).Redeem(code).AssertRows(1) })
    })
    if errors.Is(err, sqlgen.ErrTxAborted) {
        return err // the whole transaction is gone: only the outermost InTx can run it again
    }
    redeemed := err == nil // otherwise the voucher is untouched and tx is as usable as before
    return tx.Run(ctx, func(p *sqlgen.Pipeline) { orders.WrapPipeline(p).Insert(id, redeemed) })
}, sqlgen.WithTxRetry(sqlgen.DefaultRetryPolicy()))
```

| What happens inside | What the nested transaction does | What its `InTx` returns |
| :--- | :--- | :--- |
| the callback returns `nil` and nothing failed | keeps its work, as part of the level around it | `nil` |
| the callback returns an error | rolls back to its savepoint | that error, as it is |
| the callback panics | rolls back to its savepoint; the panic goes on (recover it and the outer callback may carry on) | |
| something failed in it, and the callback returns `nil` | rolls back to its savepoint | a `*sqlgen.TxFailedError` (`sqlgen.ErrTxRollbackOnly`, **not** `ErrTxAborted`) |
| a failure no savepoint can undo | nothing more is sent in the transaction | an error matching `sqlgen.ErrTxAborted` that reaches the cause and the callback's own error |

*Something failed in it*: one rule for every level. A failed statement or `Run` leaves of a nested transaction what it leaves of the transaction itself ("A transaction that can only be rolled back", below): a `Run` / `Flush` / nested `PipelineTx` that failed for whatever reason (a failed assertion or `Abort` included) dooms its level, and so does a server error behind which the level takes nothing more (every server error on PostgreSQL, CockroachDB and YugabyteDB). Where an error only undoes its statement (a duplicate key, a lock wait timeout or a canceled query on MySQL, MariaDB and TiDB; the same on SQLite as long as it stays in the transaction), the callback may go on, and the level is kept when it returns `nil`, with what the other statements wrote (also the earlier chunks of a statement run in several). A `sql.ErrNoRows` dooms nothing.

*A failure no savepoint can undo* ends the whole transaction, at whatever depth it happens:

| Engine | Failures that end the whole transaction from inside a nested one |
| :--- | :--- |
| PostgreSQL, CockroachDB, YugabyteDB | the SQLSTATE class `40` (serialization failures `40001`, CockroachDB's retry errors among them; deadlocks `40P01`): PostgreSQL and YugabyteDB would let the transaction commit behind a rolled back savepoint, and the same conflict would come up again |
| CockroachDB | `57014`, a canceled query (`statement_timeout`, `transaction_timeout`, `CANCEL QUERY`): a rollback to the savepoint is refused, or leaves the transaction aborted. PostgreSQL's and YugabyteDB's `57014` is undone by the savepoint. A YugabyteDB limitation: after a timeout on a lock wait it may refuse a `COMMIT` sent while that wait is still under way (`XX000`; the wait may outlast the lock by a few seconds), and `InTx`, which cannot tell YugabyteDB from PostgreSQL, reports `ErrCommitOutcomeUnknown` although nothing was committed |
| MySQL, MariaDB, TiDB | the errors of the table below, after which the server has rolled everything back, savepoints included: nothing more is sent, since it would run in autocommit |
| SQLite | whatever left the connection outside a transaction (`RAISE(ROLLBACK)`, `INSERT OR ROLLBACK`) |
| all | a lost connection (an error that ends the session included: `57P01` and its class, `25P03`, `25P04`), a `SAVEPOINT`, `RELEASE` or `ROLLBACK TO SAVEPOINT` that fails or whose driver panics, and a statement, the reading of rows or a nested transaction of the callback's still under way when it returns |

Rules:

- **Only the outermost `InTx` retries.** A nested one takes no options: a retry inside a savepoint is useless or impossible, and isolation and read-only mode are the transaction's. Return the `ErrTxAborted` error and the outermost `WithTxRetry` runs everything again. (The generated `InTx` and `PipelineTx` on a view in a transaction refuse `txOpts` with `sqlgen.ErrInvalidArgument` and ignore retry options.)
- **While a nested transaction runs, work through it**: the `*Tx` or `*Queries` its callback is given, and views made inside. A statement or nested transaction on the level around it is refused (`sqlgen.ErrInvalidArgument`), and a `Run` / `Flush` on that level makes it rollback-only. A view belongs to the level current when it was made, and expires with it.
- A nested transaction **cannot start** while a statement, a run or the reading of rows is under way on the level around it. A statement still running, rows still unread, a chunked statement or `Stream` still under way, or a nested transaction left running in a goroutine, when it ends, **abort the whole** transaction (`ErrTxAborted`): nothing of it can be undone on its own, and a transaction you began must be rolled back too. Nesting is bounded at 64 levels.
- **Raw statements**: inside a nested transaction call `SQL()` / `Tx()` on *its* `*Tx` / `*Queries`; that sends its savepoint, so that what you run is part of it. A `*sql.Tx` variable you obtained before it began (your own, with `Join`) is not enough: statements on it before the nested transaction sent anything are part of the level around it. Savepoints of your own do not collide with sqlgen's (`sqlgen_sp…`). One ends with the nested transaction it was set in (release or roll it back within that level); sqlgen releases no savepoint of its own that is older than one you may have set. Handing out the `*sql.Tx` sends at most the missing `SAVEPOINT`, so it can be done while rows are being read.
- **Concurrency**: one level is current at a time, so sibling nested transactions run one after the other.

**What it costs.** The `SAVEPOINT` is sent with the first statement of the nested transaction (on `pgxwire`, in the same round trip as its first `Run`); one that sends nothing costs nothing. A kept one is not released at once: the `RELEASE` travels with a later run on `pgxwire`, is sent ahead of the next `SAVEPOINT` once 16 are owed, or is left to the `COMMIT`. A rolled back one costs a round trip. On CockroachDB, when a savepoint was rolled back and the whole transaction then is too, a reader of rows it wrote waits until the transaction's record expires, about 5 s (as for any client; seen on v25.2). Once the `*sql.Tx` is out of sqlgen's hands (`Join`, `SQL()`, `Tx()`, `WithTx`: every transaction of the generated `InTx` whose callback asks for it, for the rest of that transaction) every kept nested transaction costs an immediate `RELEASE`, a round trip of its own; savepoints still owed at the hand-out are left to the `COMMIT`. On MySQL, MariaDB and TiDB a lock wait timeout (`1205`) costs one more round trip, which asks for `@@innodb_rollback_on_timeout`. Network round trips of one transaction that writes two rows, once warm:

| | `pgxwire` | `mysqlwire` |
| :--- | :--- | :--- |
| flat `InTx`, one `Run` | 2 | 4 |
| one nested transaction around the `Run` | 2 | 5 |
| two nested transactions, one `Run` of one row each | 3 | 6 |
| one nested transaction, rolled back | 3 | 6 |
| one nested transaction in a transaction you began (`BEGIN`, `COMMIT` included) | 3 | 6 |

Use **dozens, not thousands, of nested transactions per transaction**: every one that wrote is a subtransaction until the `COMMIT`, and PostgreSQL slows down, for other sessions too, once a transaction has more than 64.

#### A transaction that can only be rolled back

Besides the failures of a nested transaction (above), two things doom a transaction as a whole. From then on every sqlgen statement, pipeline and nested transaction on it is refused before anything is sent, `InTx` does not commit it, and the error (a `*sqlgen.TxFailedError`, matching `sqlgen.ErrTxRollbackOnly`) unwraps to the first cause, so `errors.Is` / `errors.As` still reach the driver's error or yours:

1. **A pipeline failed in a transaction `InTx` manages.** A failed pipeline has no results, so what it wrote before failing, and what came before it, must not be committed because the callback carried on. Any error returned by `Flush` or `Run` on that transaction (the callback's `*Queries` or `*Tx`, a view of any package) makes it rollback-only: a failed assertion, an `Abort`, an unresolved value, a statement or server error, a canceled context, and also a failure found before anything was sent (an invalid argument, `Flush` on an `If` arm, an operation queued after `Flush`); one rule for all, because what has reached the server differs between execution paths. To try one thing and else do another, branch with `If` inside the pipeline, queue the attempt in a `Try` block (section 3.4), or put it in a nested transaction. A transaction you began yourself (`db.BeginTx` with `WithTx` or `Join`) is yours to commit: a failed `Flush` in it follows "Who rolls back" (section 3.4); a nested transaction in it is sqlgen's and is rolled back to its savepoint.
2. **The database aborted it** (`errors.Is(err, sqlgen.ErrTxAborted)`): a statement failed with an error after which the server has rolled the transaction back, so that later statements would commit one by one, or accepts nothing more. Outside a nested transaction:

| Engine | Errors that abort the whole transaction | Errors that only undo their statement |
| :--- | :--- | :--- |
| PostgreSQL, CockroachDB, YugabyteDB | every error the server raises (a unique violation too), and a lost connection | errors raised before anything was sent |
| MySQL, MariaDB, TiDB | deadlock `1213`; lock table full `1206`; MariaDB `1020` (`innodb_snapshot_isolation`); TiDB `9007`, `8022`, `8028`; lock wait timeout `1205` **only** with `innodb_rollback_on_timeout=ON` (the runtime reads the variable when it sees a `1205`); a lost connection | everything else: duplicate key, `1205` by default (MariaDB reports `NOWAIT` as one), `NOWAIT` `3572` |
| SQLite | whatever left the connection outside a transaction: `ON CONFLICT ROLLBACK`, `RAISE(ROLLBACK)`, a write interrupted because its context ended (the error is the context's, and is never retried), and possibly `SQLITE_FULL`, `IOERR`, `NOMEM`, `BUSY`, `INTERRUPT` (the runtime asks SQLite after the failed statement) | the rest, a typical `SQLITE_BUSY` included |

A statement canceled by its context needs no row of its own on the server engines, at any level: its error is the context's, which says nothing about the transaction, but `pgx` and `go-sql-driver/mysql` close the connection, so the next statement of the transaction fails on it (and aborts it) and nothing can run outside it. A callback that swallows the cancellation and sends nothing more leaves that to the `COMMIT`, which fails (possibly as an unknown outcome). Preparing a promoted statement happens on another connection of the pool: its failure says nothing about the transaction, and a transient one is retried like the statement's. On a pool with a limit (`SetMaxOpenConns`) it is prepared in the background (section 3.5), where a failure only leaves it for another time.

Swallowing the error of a failed pipeline or of an abort therefore changes nothing: when the callback returns `nil`, `InTx` rolls back and returns the `*sqlgen.TxFailedError`, and a transient cause (a deadlock, a serialization failure) drives the retry as if the callback had returned it. When the callback returns an error of its own that does not wrap the database's, that error is final and returned as is.

What sqlgen cannot cover:

- **Statements you run on the `*sql.Tx` yourself** (`Tx()`, or the transaction you passed to `WithTx`) are invisible: their errors doom nothing, and after a doomed transaction they still reach the server, on MySQL and MariaDB in autocommit. Return every error of such a statement. A `Commit` you call on your own transaction is not intercepted either: check the errors and roll back (`sqlgen.ErrTxRollbackOnly`).
- **A savepoint of your own does not recover a failed sqlgen statement.** sqlgen does not see your savepoints: after an error that dooms the level (on PostgreSQL, CockroachDB and YugabyteDB, any server error) it refuses everything further on it even after your `ROLLBACK TO SAVEPOINT`. Use a nested transaction, avoid the error (`ON CONFLICT`, a conditional statement, `If`), or run the statement that may fail on the `*sql.Tx` yourself, between your savepoints.
- **Concurrent use of one transaction**: a statement already waiting for the connection when another one fails may still be sent.

#### Several generated packages in one transaction (`Tx`)

Packages generated separately (section 3.4, "Several generated packages in one pipeline") share one retried transaction scope: one package's `InTx` owns it, and the others join it with `WithTx` on the transaction that `Tx()` returns (the `*sql.Tx` of an `InTx` callback's `*Queries` or of a `WithTx` view; `nil` outside a transaction).

```go
err := ordersQ.InTx(ctx, nil, func(o *orders.Queries) error { // orders: the outermost scope, owns commit, rollback and retries
    cat := catalogQ.WithTx(o.Tx())                               // catalog joins it
    defer cat.Close()                                            // releases the view's statements
    if _, err := cat.Reserve(ctx, 2, "SKU-1"); err != nil {      // plain methods of every package
        return err
    }
    var order *sqlgen.RowFuture[int64]
    err := o.PipelineTx(ctx, nil, func(p *orders.Pipeline) error { // steps of any package, flushed inside the scope
        order = p.CreateOrder(buyerID).AssertFound()
        catalog.WrapPipeline(p.Runtime()).Reserve(1, "SKU-2").AssertRows(1)
        return nil
    })
    if err != nil {
        return err
    }
    id, _ := order.Get() // Go reads the answer and decides what the scope does next
    return recordAudit(ctx, o.Tx(), id)
}, sqlgen.WithTxRetry(sqlgen.DefaultRetryPolicy()))
```

A serialization failure or deadlock anywhere in the callback, from any package, re-runs the callback as a whole in a new transaction: the first attempt's work of every package is rolled back and nothing is done twice. `InTx` and `PipelineTx` of a package that joined the scope (`WithTx`, or the `*Queries` of an enclosing `InTx`) run as nested transactions of it ("Nested transactions", above). A joined view holds the statements it prepared until its `Close` (or until it is garbage collected), so close each one when the callback is done with it; a view used after the transaction ended returns `sql.ErrTxDone`. A pipeline flushed in the scope runs in it, and if it fails the whole transaction can only be rolled back (above): one round trip per flush on `pgxwire` and `mysqlwire` (the transaction's `BEGIN` and `COMMIT` are the scope's). When every step of the transaction can be queued without reading an answer in Go, `PipelineTx` on the owner is the cheaper form: one round trip for the whole transaction.

#### One handle for every package (`sqlgen.Open`)

`sqlgen.Open(db, opts...)` returns a `*sqlgen.DB`: one statement cache, one wire mode and one `CacheStats` for everything that runs on `db`, and the place where batches and transactions start. Make one per `*sql.DB`; `Close` closes its cache, not the `*sql.DB`. It takes the same options as a generated `New`. Operations of any generated package of one engine are queued on its pipelines through the package's `WrapPipeline`:

```go
d := sqlgen.Open(db)
defer d.Close()

// one atomic batch, one round trip on pgxwire / mysqlwire (Pipeline: no retry)
var item *sqlgen.RowFuture[catalog.Item]
err := d.PipelineTx(ctx, func(p *sqlgen.Pipeline) error {
    orders.WrapPipeline(p).Insert(id, sku).AssertRows(1)
    item = catalog.WrapPipeline(p).Get(sku)
    return nil
}, sqlgen.WithTxRetry(sqlgen.DefaultRetryPolicy()))

// a transaction with Go logic between the batches
q := orders.New(db)
err = d.InTx(ctx, func(tx *sqlgen.Tx) error {
    var stock *sqlgen.RowFuture[int64]
    if err := tx.Run(ctx, func(p *sqlgen.Pipeline) { stock = catalog.WrapPipeline(p).Stock(sku) }); err != nil {
        return err
    }
    n, err := stock.Get()
    if err != nil {
        return err
    }
    view := q.WithTx(tx.SQL()) // generated methods, same transaction
    defer view.Close()
    return view.Reserve(ctx, sku, min(n, want))
}, sqlgen.Isolation(sql.LevelSerializable), sqlgen.WithTxRetry(sqlgen.DefaultRetryPolicy()))
```

| Call | What runs |
| :--- | :--- |
| `d.Pipeline(ctx, fn)` | The operations `fn` queues, atomically, when `fn` returns `nil`; nothing when it returns an error. No retry. |
| `d.PipelineTx(ctx, fn, opts...)` | `BEGIN`, the operations, `COMMIT`; `WithTxRetry` re-runs `fn` and the batch. |
| `d.InTx(ctx, fn, opts...)` | `fn` in a transaction sqlgen begins, commits and rolls back. |
| `tx.Run(ctx, fn)` | One batch inside the transaction; its futures are readable when `Run` returns. |
| `tx.InTx(ctx, fn)` | `fn` in a nested transaction (a savepoint) of `tx`: kept when it returns `nil`, undone alone otherwise ("Nested transactions", above). |
| `d.Join(sqlTx)` | A `*sqlgen.Tx` for a transaction you began on the same `*sql.DB` and end yourself; `Close` releases its statements. |

The options are `sqlgen.ReadOnly()`, `sqlgen.Isolation(level)` and `sqlgen.WithTxRetry(policy)`, each at most once (`sqlgen.ErrInvalidArgument` otherwise); there is no `*sql.TxOptions`. The generated `InTx` and `PipelineTx` accept `ReadOnly` and `Isolation` too, with a `nil` `txOpts`.

Transactions behave as described above ("Nested transactions", "A transaction that can only be rolled back"): in `InTx`, a `Run` that fails or whose callback panics, and a statement the database aborts the transaction with, make it rollback-only, and it is never committed whatever the callback returns. On a `Join`ed `Tx` a failed `Run` leaves the decision to you, as a failed flush on a `WithTx` view of your transaction does. In addition:
- A `*sqlgen.Tx` expires when its `InTx` callback returns (or, joined, at its `Close`): every statement, `Run` or generated view's call made through it later fails with an error wrapping `sql.ErrTxDone` ("When the callback returns" above). `SQL()` still returns the `*sql.Tx`: that of an `InTx` is finished once the outermost `InTx` returned (its methods return `sql.ErrTxDone`; after a nested one only, the transaction is still open); that of a joined `Tx` is your transaction, still open and no longer guarded by the closed handle. Closing a joined `Tx` (or a `WithTx` view) while a run or statement on it is in progress keeps what that one finds out about the transaction.
- `Join` takes a transaction of the `*sql.DB` the handle was opened on, and panics on one begun on another pool (a replica, a second `sql.Open` of the same server): the handle's prepared statements belong to its own pool.
- `d.InTx` inside a callback begins an independent transaction. Pass the `*sqlgen.Tx` to the functions that must be part of it; one whose work must be able to fail alone runs it in `tx.InTx`.
- A pipeline's engine is that of the first statement queued on it; a statement of another engine fails with `sqlgen.ErrInvalidArgument`. A pipeline with no statement (only `Abort`s and empty multi-row inserts) does not touch the database.
- Statements you run on `tx.SQL()` yourself are invisible to the scope: return their errors. Generated views made of it (`WithTx(tx.SQL())`) share the scope; each keeps its own statement cache, wire mode and `CacheStats`.
- `d.Pipeline`, `d.PipelineTx` and a `tx.Run` are single round trips on `pgxwire` and `mysqlwire`.

`sqlgen.WithWire(sqlgen.WireOff)` forces the sequential path everywhere (counted under `FallbackWireOff`), with the same results and the same errors for what the server answers about a statement or its `COMMIT`. The paths differ when reading the single round trip's answers fails behind a confirmed `COMMIT` (an unreadable result, or a connection or server failure there): it returns `ErrCommittedResultUnreadable` with the writes committed. Sequentially an unreadable result rolls back, and a connection failure at that point is `ErrCommitOutcomeUnknown` (`pgxwire`) or does not arise, `COMMIT` having already returned success (`mysqlwire`). A connection lost earlier in a sent batch is `ErrCommitOutcomeUnknown` and never retried; sequentially no `COMMIT` was sent, so the transaction rolls back and `WithTxRetry` may retry it. See "Known divergences", row 10. Compare the two to measure what the single round trip saves.

---

### 3.4. Single-Roundtrip Speculative Pipelining (`Pipeline` & `PipelineTx`)

`Pipeline` and `PipelineTx` allow you to queue multiple reads, writes, row-count assertions, and data-dependent `If` / `ElseIf` / `Else` chains and flush them together.
- With the `pgxwire` driver (below) on PostgreSQL, CockroachDB or YugabyteDB, or the `mysqlwire` driver (below) on MySQL, MariaDB or TiDB, the entire conditional workflow, `BEGIN` and `COMMIT` included, is sent to the server in **one network round-trip** (PostgreSQL protocol: one write, one `Sync`; MySQL protocol: one multi-statement text). On `pgxwire`, a statement shape whose single-round-trip form needs the server's parameter types (a forwarded value, the rows of a gated multi-row `INSERT`) is described in one more round trip the first time it is seen (see "Server-typed placeholders" below).
- On every other driver and engine (plain `*sql.DB`, SQLite, ...), and for any batch a wire driver declines (see "Falling back" below), `Pipeline` seamlessly falls back to sequential execution while preserving identical branching, assertion, and rollback semantics. Nothing to configure, and nothing silently pretends to be faster than it is: see "Verifying which path ran" below.

**Engine support.** The CI matrix runs the full suite against PostgreSQL 15 and 18, CockroachDB, MySQL 8.4 and 9.7, MariaDB 10.11 and 12.3, TiDB 8.5, YugabyteDB 2025.2 and SQLite per push, with real drivers (`pgx`, `go-sql-driver/mysql`). The two single-roundtrip batch renderings are different programs for the same contract: on PostgreSQL, CockroachDB and YugabyteDB (`$N` dialect) one statement per operation built on `set_config` / `current_setting` and data-modifying CTEs (`pgxwire`); on MySQL, MariaDB and TiDB (`?` dialect) a short statement sequence per operation over session user variables, `ROW_COUNT()` and a conditional `COMMIT` / `ROLLBACK`, with the arguments inlined as literals (`mysqlwire`, see "The MySQL and MariaDB path" below). SQLite has neither and always runs through the sequential fallback (same semantics, one round trip per statement).

#### Wiring the single-round-trip path (`pgxwire`)

`pgxwire` is a separate Go module (`github.com/CAFxX/sqlgen/wire/pgxwire`, depends on `pgx/v5`), so the main `sqlgen` module keeps depending only on `yaml` and `sqlite`. It returns an ordinary `*sql.DB`; everything that is not a sqlgen pipeline behaves exactly as with pgx's stdlib driver.

```go
import (
    "github.com/CAFxX/sqlgen/wire/pgxwire"
    "github.com/CAFxX/sqlgen"
)

db, err := pgxwire.OpenDB("postgres://user:pass@host:5432/app?sslmode=require")
if err != nil { ... }
db.SetMaxOpenConns(16) // any limit works, 1 included
db.SetMaxIdleConns(16) // as many idle as open: see "Pool sizing" below
q := store.New(db)

err = q.PipelineTx(ctx, nil, func(p *store.Pipeline) error {
    p.AddScore(-5, from).AssertRows(1)
    p.AddScore(5, to).AssertRows(1)
    return nil
}, sqlgen.WithTxRetry(sqlgen.DefaultRetryPolicy()))

fmt.Println(q.CacheStats().WirePipelines) // 1: the whole transaction was one network round-trip
```

**Pool sizing.** `database/sql` keeps 2 idle connections unless told otherwise (`SetMaxIdleConns`), so a service with more than 2 concurrent callers closes and re-opens connections all the time, and every new connection pays the turns of connecting before its first pipeline (counted below) and, on MySQL, one more turn for each hot statement a method call prepares on it again. `pgxwire.OpenDB`, `pgxwire.OpenDBConfig` and `mysqlwire.OpenDB` keep `wire.DefaultMaxIdleConns()` idle: `max(4, GOMAXPROCS)` (measured with GOMAXPROCS 16, 8 workers running 20 `PipelineTx` each on a warm pool: 193 turns with 2 idle on PostgreSQL 18 and 182 on MySQL 8.4, 160 with the default on both, one per pipeline). With more concurrent callers than that, or a `SetMaxOpenConns` limit, set `SetMaxIdleConns` to the same value as `SetMaxOpenConns`; every idle connection holds a server backend (`max_connections`, 100 by default on PostgreSQL, is shared by every instance of the service).

**Reusing a pooled connection.** pgx's stdlib driver pings (one network turn) a connection unused for more than a second, and on the first reuse of every new one, before handing it out again. `pgxwire` does not: as `database/sql` takes a connection from the pool it looks at the connection's socket without blocking or writing (`MSG_PEEK`), and discards it, before anything is written on it, when the server closed it (a restart, `pg_terminate_backend`, `idle_session_timeout`, a proxy's idle timeout: an end of stream, a reset, or the FATAL error the server sends as it closes). `database/sql` then takes another connection, so the caller sees nothing. Pending data that is not that error (a notice, a `NOTIFY`) costs a ping, as does a TLS connection the server closed (its alert is encrypted data). So does the reuse after a write pgx found slow (over 15 ms: a stalled CPU, a full send buffer): pgx then started its background reader, which can stay blocked on the socket, where the peek cannot look, until a ping ends it (`pgconn.SyncConn`). What the peek cannot see is a path that died silently: a NAT or load balancer that dropped the flow without a reset, a server host that lost power, a partition. The first request then fails or times out after it was written (for a pipeline with a `COMMIT`: `ErrCommitOutcomeUnknown`). pgx's ping does not see that either on a connection unused for less than its second, and costs a turn on every reuse after it; `pgxwire` keeps the ping only for a connection last handed out more than `pgxwire.DefaultPingAfterIdle` ago, one minute, well under the default idle timeouts of the middleboxes that drop flows silently (Azure load balancer and NAT gateway: 4 minutes; AWS NAT gateway and NLB: 350 s; Google Cloud NAT: 20 minutes). `pgxwire.WithPingAfterIdle(d)` changes the bound (0 pings on every reuse): set it below the shortest idle timeout configured on the path, where one is set lower than these defaults. Where the socket cannot be looked at (Windows, a `DialFunc` whose `net.Conn` wraps another without a `NetConn() net.Conn` method as `*tls.Conn` has) pgx's rule applies: a ping after a second.

Use `pgxwire.OpenDBConfig(cfg *pgx.ConnConfig, opts ...pgxwire.Option)` when you build the `pgx.ConnConfig` yourself (custom dialer, TLS, ...), and `pgxwire.Connector` with `sql.OpenDB` to wrap the connector (it keeps `database/sql`'s pool defaults). `pgxwire.WithStdlib(...)` passes options to `stdlib.GetConnector` (`AfterConnect`, ...); a `stdlib.OptionShouldPing` among them adds pgx's ping on top of the check above. The connector is already wrapped with `sqlgen.WrapConnector` (wrapping a wrapped connector again returns it unchanged).

**When the single-round-trip path is used.** The condition is always the same: the *pool* hands out a pgxwire connection, and sqlgen owns (or is told about) the transaction boundary.

| How the pipeline runs | Network round-trips on pgxwire | Notes |
| :--- | :--- | :--- |
| `q.PipelineTx(ctx, txOpts, fn)` | **1**: `BEGIN` (with the isolation level and read-only mode of `txOpts`) + every operation + `Sync` + `COMMIT` + `Sync`, failure included (CockroachDB, without `Try` blocks: one `Sync`, see "Failure semantics") | `fn` only *queues*: the transaction begins when the batch is sent, so a failing `fn` never touches the database. Retries (`WithTxRetry`) re-run `fn` and cost one round-trip per attempt, failed ones included (CockroachDB, without `Try` blocks: 2 per attempt a statement failed in; one the `COMMIT` failed costs 1). |
| `q.Pipeline(ctx)` ... `p.Flush()` (no transaction) | **1**: as `PipelineTx`, atomic: all or nothing | |
| `q.WithTx(tx).Pipeline(ctx)` ... `p.Flush()` (a `*sql.Tx` you began) | **1** for the operations, and your transaction's `BEGIN` when nothing was sent in it before | `COMMIT`/`ROLLBACK` is yours (`tx.Commit`): 1 more round-trip you chose to make. `db.BeginTx` sends nothing (below, "Transactions on pgxwire"). A failed assertion or `Abort` leaves the transaction usable, exactly as on the sequential path (see "Who rolls back" below); a database error of one of your statements aborts it, as PostgreSQL does on every path: roll it back. (In a transaction `InTx` manages, any failed `Flush` makes it rollback-only, and in a nested one it undoes that one: section 3.3.) |
| `q.InTx(ctx, txOpts, fn)` | **1** per statement or `Run` of `fn`, its `BEGIN` riding with the first, **+1** for the `COMMIT` or `ROLLBACK`; **0** when `fn` sends nothing | `InTx` cannot know which statement is its last, so its `COMMIT` cannot ride: `PipelineTx` is the transaction of one round trip. Plain query methods run one at a time ("Sequential calls on `pgxwire`" below). |
| `db.SetMaxOpenConns(1)` (pgxwire) | **1**, as above | The batch takes the only connection; nothing else is asked of the pool until it gave it back, so it cannot wait for itself. |
| any other driver, or a `*sql.DB` not opened through pgxwire | sequential fallback (`BEGIN`, one per statement, `COMMIT`) | `CacheStats().SequentialPipelines` counts these. |

An empty pipeline, or one whose `fn` returned an error, sends nothing. Calling `Flush()` inside a `PipelineTx` callback returns `sqlgen.ErrFlushInPipelineTx`; the transaction flushes the pipeline itself.

**Failure semantics.** A failure before the `COMMIT` (a failed assertion, an `Abort`, a server error in the middle of the batch, a serialization failure or deadlock) rolls the transaction back and surfaces the same error the sequential path returns (`sqlgen.ErrAssertionFailed`, your `Abort` error, the `*pgconn.PgError`). When a statement fails the server skips the rest of its segment, up to the `Sync` in front of the `COMMIT`; the `COMMIT`, which then finds the transaction aborted, rolls it back in the same round trip, and the connection goes back to the pool clean. On CockroachDB a batch without `Try` blocks (which have `Sync`s of their own) keeps a single `Sync`, because CockroachDB stops running a transaction again by itself (on a serialization failure at `COMMIT`, for one) once it has answered a `Sync` of it: there a failure skips the `COMMIT` too, and pgxwire sends one extra `ROLLBACK` round-trip (error path only); if even that fails the connection is closed and the pool replaces it. A failure raised by the `COMMIT` itself that proves a rollback (a deferred constraint, a serialization failure under `SERIALIZABLE`) is reported like any other and is retried by `WithTxRetry` when it is a transient conflict. A connection or context error once the batch was sent has an unknown outcome (the `COMMIT` may have been processed): it matches `sqlgen.ErrCommitOutcomeUnknown` and is never retried (section 3.3, "A COMMIT whose outcome is unknown"). Two failures do not roll back. The answers of the batch are read into Go (your scan targets, type conversions) once the whole batch has answered, so when reading one fails after the batch's own `COMMIT` succeeded, the writes **are committed**. The same holds when the server answered the `COMMIT` and then failed before the batch was over (a backend terminated there, a connection lost). Such an error wraps `sqlgen.ErrCommittedResultUnreadable` (match it with `errors.Is`; it also wraps the failure), does not match `sqlgen.ErrCommitOutcomeUnknown` (the outcome is known) and is never retried, whatever code it carries. The sequential path cannot see whether a failing `COMMIT` had been answered, so there such a connection loss is `ErrCommitOutcomeUnknown`. The sequential path reads each result before `COMMIT`, so there the same failure rolls back ("Known divergences", row 10; in a transaction you began, both paths return the plain read error and leave the transaction open).

**Results and session settings.** The plain pgx driver reads numbers, times and `bytea` in the binary format; a pipeline reads everything as text. pgxwire never changes a session setting (that would change what your own SQL does): a batch that returns rows is either decoded exactly or declined with nothing of it left behind, and then runs sequentially (`FallbackSession`; with `sqlgen.WireRequired` the flush fails instead). It is declined when `DateStyle` is not ISO (the server reports it, so this costs nothing), when `extra_float_digits` is 0 or below (before PostgreSQL 12, below 3: floats would be rounded) or `bytea_output` is CockroachDB's `base64` (the server reports neither: a statement ahead of the batch's own checks them in the same round trip; in your transaction behind a savepoint, so it stays usable), and when the text of a statement names `DateStyle`, `extra_float_digits` or `bytea_output`. `SET` and `LOCK` statements at the head of a batch are the only ones of yours that run before the check; declining rolls them back (in your transaction to a savepoint taken ahead of them), so only the sequential run takes effect. CockroachDB is the exception: a rollback does not undo a `SET` without `LOCAL` there, so it is in effect even when `WireRequired` fails the flush. Under `REPEATABLE READ` or `SERIALIZABLE`, when the check was the first query of your transaction, declining a batch behind a `LOCK` releases the lock but leaves your transaction the snapshot taken while it was held, so the sequential run, which takes the lock again, does not see what another transaction committed in between. In a transaction you began, a batch that returns rows and starts with a `SET` of the transaction's mode (`SET TRANSACTION`, `SET transaction_read_only`, any `SET` there whose text mentions `transaction`) is sent down the sequential path before anything is sent (`FallbackStatement`), whatever the settings: a mode cannot be set behind a savepoint. A batch in which a statement that returns rows follows another one repeats the check at its end: if something the text does not show (a function calling `set_config`) changed a setting, the flush fails, a transaction sqlgen began commits nothing, and yours is left aborted. Not seen: a function that changes a setting and puts it back, or changes it inside the very statement whose rows are formatted under it. `bytea_output = 'escape'` is decoded; under any `IntervalStyle`, `TimeZone` or `client_encoding` the values are the plain driver's.

**Ordered `SELECT`s keep their order.** The PostgreSQL flavor wraps a `SELECT` inside an `If` branch in a derived table (`SELECT * FROM (<statement>) AS _sqlgen_if WHERE <gates>`), and one with an assertion, a condition read by a later `If`, or a forwarded value in a CTE (`WITH _sqlgen_op AS (<statement>) ...`). SQL leaves the order of a derived table's or a CTE's rows unspecified (CockroachDB does not keep it), so a statement with a top-level `ORDER BY` also returns its sort keys as hidden last columns (`<key> AS _sqlgen_k0, ...`), and the wrapper sorts by them with the statement's own directions. The statement itself still sorts and limits as written (an index or a top-N sort for `ORDER BY ... LIMIT` is used as before); the wrapper only re-sorts the rows it returns. sqlgen derives the keys when it generates the code (a bare output alias becomes its expression, since names in the select list are input columns); when it cannot prove them equivalent (an ordinal position such as `ORDER BY 1`, a parameter, `DISTINCT`, a `UNION`, an `ORDER BY` inside an optional block, or `sqlgen.Order` mixed with other items), a pipeline that would wrap that statement runs on the sequential path instead (`CacheStats().SequentialPipelines`), never with its rows in another order. Rows that tie on every key may come back in another order than sequentially ("Known divergences", row 8).

**How a first-seen pipeline stays at one round-trip.** pgx's usual query modes (`QueryExecModeCacheStatement`, the default, and `CacheDescribe`) first *describe* every statement text they have not seen, which is a separate round-trip, before running the batch. pgxwire therefore sends each pipeline statement the way `pgx.QueryExecModeExec` does (a hot statement prepared in the same write, see below): unnamed Parse/Bind/Describe/Execute messages, parameters in text format with no declared types (the server infers them from context), results in text format decoded locally into the same Go values pgx's stdlib driver produces. Consequences, all measured below:
- A first-seen pipeline costs exactly as many round-trips as a warmed one: one. The exception is a pipeline with a statement whose single-round-trip form needs the server's parameter types (a forwarded value, the rows of a gated multi-row `INSERT`, a number whose meaning depends on its placeholder's type; see "Server-typed placeholders" below): the statement shapes a flush has not seen are described together in one extra round trip (one more the first time the connector meets a user-defined type, such as an enum or a domain), counted in `CacheStats.WireDescribes`; a warm shape never (the cache keeps up to 4096 shapes).
- pgx's statement cache is not involved: a hot statement is prepared by `pgxwire` itself, in the write that runs it (next paragraph); a cold one is sent unnamed and parsed by the server each time (server CPU, never a round trip).
- Parameter types are inferred by the server from the SQL, as a describe would have inferred them. A placeholder the server cannot type from context (a bare `SELECT $1`) fails with "could not determine data type of parameter" on either path. Where sqlgen's rewrite of a statement takes a placeholder out of the context that typed it, the placeholder gets the type the server gives it in the plain statement (see "Server-typed placeholders" below). Because the server, not pgx, decides the type, the Go arguments are encoded so that they mean the same as on a prepared statement; see "Argument types on the single-round-trip path" below.
- pgx query tracers do not see pipeline batches (they run below `pgx.Conn`); use the counters below.
- If your connection goes through a transaction-pooling proxy that does not track prepared statements (PgBouncer in transaction mode before 1.21, or without `max_prepared_statements`), set pgx's `DefaultQueryExecMode` to `QueryExecModeCacheDescribe`, `QueryExecModeExec` or `QueryExecModeSimpleProtocol`, as pgx itself requires there: nothing is prepared in those modes (below).

**Prepared statements on `pgxwire`.** A statement the statement cache finds hot (section 3.5: its second use, within `WithMaxPreparedStmts`) is prepared by `pgxwire` on the connection that runs it, in the write that runs it, on every path: a pipeline of any kind, a sequential call, a transaction, a stream. There is no round trip of its own, no `*sql.Stmt` and no second connection. Only a connection with pgx's default `DefaultQueryExecMode`, `QueryExecModeCacheStatement`, prepares anything: every other mode is that of a statement-unaware pooler, where a name may not be found on the next transaction's server connection. Nor does a connection to CockroachDB: it keeps describing a prepared statement with the result types it had when it was prepared while it returns the values of the types a later schema change gave its columns, without an error (a column widened from `INT4` to `BIGINT` would fail to decode, one changed from `REAL` to `DOUBLE PRECISION` would decode rounded). On CockroachDB every statement `pgxwire` runs in-band is sent unnamed, as a cold one is: the server parses it each time, and `CacheStats.InbandPrepares` stays 0. A call of sqlgen's that it leaves to pgx ("Sequential calls" below) runs there in pgx's `QueryExecModeDescribeExec`, described afresh in one more round trip, as pgx's statement cache would keep the stale types alike.
- **First use on a connection**: `Close`, `Parse` and `Describe` of a named statement (`sqlgen_` and a 128-bit hash of its text) go right before its `Bind`, after the statements ahead of it in the batch (so a `CREATE TEMP TABLE` or a `SET search_path` before it has run when the server resolves its names). Every later use sends `Bind` alone: the text is neither sent nor parsed. A statement is bound by name only once the server confirmed (its `ParseComplete`) that it holds that very text under that name on this connection, so wrong SQL cannot run, not even on a hash collision.
- **Bounds**: a connection holds at most `WithMaxPreparedStmts` statements (not the pool). To make room, the least recently used one the batch does not use is closed at the head of the batch that needs the room, ahead of any `Parse`. With no room (every statement held is in use, or as many closes are pending) the statement goes unnamed that time.
- **Which operations**: every operation of the batch. A statement sent as written is counted by its cache key; an operation whose text the runtime renders for the batch (gated by an `If`, with an assertion, a condition read by a later `If` or forwarded values) is a statement of its own, counted by that text, which is the same on every call of the same pipeline shape (its gates and records are numbered by their place in the pipeline, and its values are bound): it is hot from its second use like any other, and the plain statement it starts from is counted apart. A rendered text that changes with the values (an assertion whose count is a value) is a new statement each time, which no single use makes hot: it is sent unnamed, and it can make neither the cache hold more than `WithMaxSQLVariants` texts nor a connection more than `WithMaxPreparedStmts` statements. The statements the runtime adds around the operations are sent unnamed: the check ahead of an operation with forwarded values that they were resolved, the reads of conditions, the steps of `Try` blocks and savepoints. A cold statement is sent unnamed. Rendered texts and statements as written share the bounds: a pipeline with many rendered operations takes as many places among the hot statements.
- **Plan**: a prepared statement uses the server's `plan_cache_mode` (by default a generic plan after five custom ones when it is estimated no worse); set `plan_cache_mode=force_custom_plan` in the connection's `RuntimeParams` to plan every execution with its values (this still saves the parse and the bytes).
- **When the server no longer holds what the connection believes** (`DEALLOCATE ALL`, `DISCARD ALL`: SQLSTATE 26000) **or a schema change altered the result type** (0A000 from the plan cache): the connection forgets every name and prepares again on the next use, and the statement that failed, as written or rendered, gets a new text (section 3.5, "Schema changes under a running process"), which no other connection holds either. This fails at most once per connection: a batch in a transaction of its own, which was rolled back, is sent once more; in a transaction you began the error is yours, and the next call prepares the statement again.
- **Counting**: `CacheStats.InbandPrepares` counts the prepares the server confirmed (section 3.5).

Measured on the marketplace example's pages (`BenchmarkPreparedReadPages`, PostgreSQL 18, `examples/marketplace` DOGFOOD 6): preparing cut the bytes written per call by 87 to 90% and the call by 19 to 64% on the search pages, the most for the filtered search, where planning was most of the work, and by 68% and 46% on the product page, whose statements all run rendered.

**Sequential calls on `pgxwire`.** A statement sqlgen runs on its own (a generated method, inside `InTx` or a transaction you began or not, a stream, a pipeline that runs on the sequential path) goes out the way a pipeline's does: in one write, one round trip whether it is cold, hot for the first time on the connection or warm, its arguments encoded as above and its rows read as text as they arrive. A hot statement is prepared on the connection that runs it, in that same write, inside a transaction too (no statement is ever prepared on the pool, and no second connection is taken); a connection keeps at most `WithMaxPreparedStmts` of them and closes the ones it lets go in the write of the call that lets them go; `Close` of a `DB` or `Queries` sends nothing, and the statements stay prepared on their connections, at no cost to anyone else, until let go or until the connection closes. The settings check above runs in the write of a connection's first query, and again only after something the driver does not see into ran on the connection (your own SQL, a statement you prepared, the end of a transaction in which such a thing ran); while the settings would make text results inexact, a query runs as below. Failures behave as in a pipeline ("A statement the server no longer holds" above, and section 3.5, "Schema changes under a running process"): a write that may have run is never sent twice. pgx's stdlib driver runs, exactly as without `pgxwire`: your own SQL (`db.QueryContext`, `tx.ExecContext`, statements you prepare), a transaction's `COMMIT` and `ROLLBACK` (its `BEGIN`: below), savepoints, and these calls of sqlgen's: under a `DefaultQueryExecMode` other than `QueryExecModeCacheStatement`; an `exec` statement without arguments (pgx's simple protocol, one round trip); one with an argument of a type outside the list below, or whose meaning depends on its placeholder's type (a `float32`, a float pgx would bind otherwise than its text, on CockroachDB other floats and integers beyond ±2^24: "Server-typed placeholders" below), which pgx binds for the type it describes (its usual first-time round trip, through its own statement cache; on CockroachDB on every call, see "Prepared statements" above); a query while the settings do not allow exact text results, and a statement whose text names one of them; any call in a failed transaction. A `*sql.Tx` of another driver is not `pgxwire`'s, and runs as that driver does. A call runs in-band only when every argument is of a type whose text a test proves to store what pgx binds (`TestSequentialArgumentsStoreWhatPgxStores`): `nil`, `string`, `bool`, the integer and float types, `time.Time`, `[16]byte`, the `database/sql` Null types, a string type of your own without a `Value` or `TextValue` method, pointers to these, and unnamed slices of the plain types (not bytes), of the Null types and of pointers to them. Anything else runs on pgx's path: `[]byte` and named byte slices (`json.RawMessage`), other named types (pgx binds their underlying type, or calls a `Value` method only when it has no encoding of its own), `time.Duration`, `netip` and `net` types, `driver.Valuer`s of your own (a UUID type included), maps, structs, arrays, and lists of named strings. Not seen: a function that changes a setting, SQL you run on the `*pgx.Conn` itself (`sql.Conn.Raw`), and a session reset (`OptionResetSession`) that changes one.

**Transactions on `pgxwire`: the `BEGIN` rides with the first statement.** A transaction `database/sql` begins on a `pgxwire` connection (`db.BeginTx`, and with it `InTx` and the implicit transaction of a chunked statement) sends nothing at `BeginTx`: its `BEGIN`, with the isolation level and read-only mode of the options, goes in the write of the first statement sent in it, ahead of it. A pipeline (`Run`, `Flush`) and a statement of sqlgen's run in-band carry it at no cost; anything that pgx sends (your SQL through `tx.ExecContext` / `tx.QueryContext`, `tx.PrepareContext` and the statements you prepared, a statement of sqlgen's left to pgx as listed above) sends it on its own first, one round trip, as `BeginTx` did. So `InTx` costs one round trip per statement or `Run` plus its `COMMIT` (or `ROLLBACK`), and a transaction that sends nothing costs nothing: no `BEGIN`, no `COMMIT` or `ROLLBACK`. Nothing of a transaction ever runs outside it, whatever sends first (`TestTransactionNeverRunsOutsideIt`). What changes against a `BEGIN` sent at `BeginTx`:

- A failure of the `BEGIN` surfaces as the error of the first statement, not of `BeginTx`. The transaction then has no `BEGIN` on the server: every later statement of it fails with that error before anything is sent, its `Commit` commits nothing and returns an error matching `pgx.ErrTxCommitRollback`, and its `Rollback` sends nothing. Under `WithTxRetry` a transient failure of the `BEGIN` runs the callback again, as before.
- A connection that died between `database/sql` handing it out and the first statement (the server closed it after the check of a reused connection, below) fails that statement: `database/sql` can no longer take another connection for it, as it did for a `BEGIN` that failed with nothing sent. `InTx` returns the failure (`driver.ErrBadConn`, or the connection's loss), nothing is committed, the pool discards the connection, and `WithTxRetry` runs the callback again on another one.
- A context that ended before the first statement sends nothing at all.

`sql.Conn.Raw` on a `pgxwire` connection offers no `*pgx.Conn`: `COPY`, `LISTEN` and anything else that needs pgx's own API need a connection of their own (`pgx.Connect`, a `pgxpool.Pool`, or a pool of pgx's stdlib driver).

**Writing a driver for another engine or protocol.** The interfaces a driver connection implements live in `github.com/CAFxX/sqlgen/wire` (`wire.Pipeliner`, `wire.TxPipeliner`, `wire.Flavored`, plus the helper `wire.RowsFromDriverRows`); the runtime finds them by structural type assertion, and applications never import that package. The data a driver receives and fills in (`genrt.PipelineOp`, `genrt.ProducedCond`, `genrt.CommitError`, `genrt.ErrWireNotApplicable`, `genrt.TranslateWireError`, `genrt.RenderMySQLBatch` and friends) is owned by the pipeline core and stays in the package `github.com/CAFxX/sqlgen/genrt`, which generated code shares and which has no API promise: a driver is built against the sqlgen version it ships with. Implement `wire.Pipeliner` (`ExecPipeline(ctx, ops)`: the operations only, in a transaction you were handed or one of your own), `wire.TxPipeliner` (`ExecTxPipeline(ctx, txOpts, ops)`: `BEGIN`, the operations and `COMMIT` together), or both; pgxwire and mysqlwire implement both. First decide the *flavor*: a connection that also implements `wire.Flavored` (`WireFlavor() genrt.WireFlavor`) tells the runtime how its batch must be rendered. `WireFlavorPostgres` (the default, and what a connection without `wire.Flavored` is): the runtime renders one self-contained statement per operation into `ops[i].SQL` / `ops[i].Args`, as described next. `WireFlavorMySQL`: the runtime does not pre-render; your connection calls `genrt.RenderMySQLBatch(ops, genrt.MySQLRenderOptions{Flavor: &genrt.MySQLFlavor{Loc, Charset, Returning}, InTx, TxOpts})` (it needs to know the time zone and character set of the inlined literals, whether the caller's transaction is open (`InTx`; with it `Preamble`, the statements of a nested transaction's savepoint, and `Batch`, which names the batch's savepoints apart from those of the connection's earlier batches), and whether the server has `RETURNING`; a driver for another MySQL-protocol server, TiDB for instance, fills `MySQLFlavor` accordingly), sends the one multi-statement text `MySQLBatch.SQL`, reads the answer as laid out by `MySQLBatch.ResultSetOps()` (result set k belongs to that operation; the summary row follows) and hands the summary row to `MySQLBatch.Apply`, which fills in counts and conditions and builds the assertion / `Abort` error. `wire/mysqlwire/mysqlwire.go` is the complete example of that flavor. Either way, a driver that finds out BEFORE sending anything that it cannot run this particular batch in one round-trip (it is larger than the server's packet limit, an argument cannot be represented, a capability probe failed) returns an error wrapping `genrt.ErrWireNotApplicable`; the runtime then runs the whole pipeline sequentially and counts it in `SequentialPipelines`. For the PostgreSQL flavor: per op, `op.WireResult()` says how to read the answer: set `op.RowCount` from the command tag, from a guarded `(affected, ok)` row, or by feeding result rows to `op.ScanWireRows` (wrap a `driver.Rows` with `wire.RowsFromDriverRows`); for ops with `Decorators.ProduceCond` (and each `ExtraConds` entry) read the condition back with `SELECT current_setting('sqlgen.c<CondID>', true)` inside the same batch into `CondVal`/`CondSet`; map server errors with `genrt.TranslateWireError(op, err)`; wrap in `*genrt.CommitError` an error raised by the `COMMIT`, and any failure that leaves it unconfirmed although it may have reached the server (a transport or context error once the batch was sent): the runtime reports it as `sqlgen.ErrCommitOutcomeUnknown` unless it proves a rollback (do not wrap a statement's error, a failure before anything was sent, or one after the server confirmed the `COMMIT`, such as a result that cannot be read: wrap `genrt.ErrCommittedResultUnreadable` in that one); and leave no transaction open on the connection when you return an error. A PostgreSQL-flavor connection should also implement `wire.ParamDescriber` (`DescribeParams(ctx, sqls)`: the server's type of every parameter of each statement, as a name a cast can use, without executing anything and leaving a caller's transaction usable; and `RoundsFloat4OnlyInBinary()`: whether the server is one, like CockroachDB, that keeps a `real` unrounded unless it arrives as a binary `float4`): the runtime asks it, once per statement shape, for the statements whose single-round-trip form needs the types (see "Server-typed placeholders"); without it, such a pipeline runs sequentially, and so does one with a number that a `float32` does not hold exactly (`0.1`, an integer beyond ±16777216), because the server is then assumed to keep a `real` unrounded. A `wire.Pipeliner` that should also serve user-managed transactions needs its connector wrapped with `sqlgen.WrapConnector` (that is how a `*sql.Tx` reaches `ExecPipeline`); a `wire.TxPipeliner` is found on any pooled connection. `wire/pgxwire/pgxwire.go` is a complete example.

**Verifying which path ran.** `q.CacheStats()` has two counters, incremented once per flushed pipeline (once per `PipelineTx` attempt):
- `WirePipelines`: the flush went out in a single round-trip through a `wire.Pipeliner` / `wire.TxPipeliner` connection (first-seen on `pgxwire`, possibly after a describe, counted by `WireDescribes`: see "Server-typed placeholders").
- `SequentialPipelines`: the flush executed statement by statement. `FallbackReasons[r]` (index it with a `sqlgen.FallbackReason`; `NumFallbackReasons` entries, no allocation, nothing counted on the wire path) says why: the entries add up to `SequentialPipelines` ("Falling back" below lists every reason).

A flush that fails while being built or that queued nothing counts as neither; a flush that fails on the server still counts on the path it ran. A `Queries` made with `sqlgen.WithWire(sqlgen.WireRequired)` fails the flush that would fall back instead of counting it (see "Making the fast path mandatory" below), which is how a service or a test makes sure a `*sql.DB` opened with plain `sql.Open("pgx", ...)` does not silently lose the fast path. To see one flush rather than counters (its statements, its path, its network turns), observe it: "Observing what ran" in 3.5.

With the default, `WirePreferred`, the first fallback of each reason on a `DB` or `Queries` is also logged, once, at Warn through `log/slog`'s default logger (`slog.SetDefault` chooses where it goes): the message names the reason (`reason`), what the driver or the runtime found (`detail`) and what to change (`fix`). Later fallbacks of that reason are only counted, and the check costs one atomic load per fallback and nothing on the wire path. A pipeline that ran on SQLite is never logged (it has no single round trip), nor is `WireOff`, which asks for the sequential path.

`CacheStats` counts pipelines and the path each took, not network turns. The turns around a pipeline are not fallbacks and are not counted: a new pooled connection (before its first batch: 3 turns on PostgreSQL 18, 2 on MySQL 8.4, 6 for the first connection of a MySQL connector), the ping of a connection idle for over a minute or reused after a slow write (above), the describes of statement shapes beyond `WireDescribes`, and the `COMMIT` or `ROLLBACK` of `InTx` (its own turn; its `BEGIN` rides with its first statement).

To count real network turns instead of trusting a counter, wrap the dialer: a *turn* is the server's answer to what you wrote. Count it when the `Read` that brings the answer returns, not when it starts: pgx reads in the background when a `Write` takes over 15 ms (a loaded machine), so that `Read` may be waiting before the request goes out.

```go
type turnConn struct {
    net.Conn
    turns *atomic.Int64
    wrote atomic.Bool
}
func (c *turnConn) NetConn() net.Conn { return c.Conn } // pgxwire looks at the socket under it
func (c *turnConn) Write(p []byte) (int, error) { c.wrote.Store(true); return c.Conn.Write(p) }
func (c *turnConn) Read(p []byte) (int, error) {
    n, err := c.Conn.Read(p)
    if n > 0 && c.wrote.Swap(false) { c.turns.Add(1) }
    return n, err
}

cfg, _ := pgx.ParseConfig(dsn)
cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
    c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
    return &turnConn{Conn: c, turns: &turns}, err
}
db := pgxwire.OpenDBConfig(cfg)
```

`internal/testdb/turns.go` is this counter, and `internal/integration/wire_roundtrip_test.go` runs it against PostgreSQL 15, 18 and CockroachDB. Warm the connections first (the startup/authentication handshake is turns too: 3 on PostgreSQL 18, so the first `PipelineTx` on a new `pgxwire` connection costs 4), then take them from the pool once more without using them, so that the ping a slow warm-up write leaves (above) is not measured. A connection unused for over a minute is pinged before reuse (above): one extra turn, so such a `PipelineTx` costs 2; within the minute it costs 1, also after more than a second idle (`TestReadmeTraces` checks it).

**Measured round-trips** (network turns per `PipelineTx`, established connections; `internal/integration/wire_roundtrip_test.go`):

| Workload | Sequential (plain pgx) first-seen / warmed | pgxwire first-seen / warmed |
| :--- | :--- | :--- |
| 1 guarded update | 4 / 5 | **1 / 1** on all three |
| 3 guarded updates | 5 / 5 | **1 / 1** on all three |
| 10 guarded updates | 12 / 12 | **1 / 1** on all three |
| read + `If`/`Else` + 3 assertions | 8 / 10 | **1 / 1** on all three |
| standalone `Flush()` | n/a | **1** on all three |
| `Flush()` in a user-managed tx | n/a | **1** (+1 for your `COMMIT`) on all three |
| failure (assertion, `Abort`, server error) | n/a | **1** on PG 18 and YugabyteDB, 2 on CockroachDB without `Try` blocks (the batch + the `ROLLBACK`); the pipeline after it is 1 |
| `WithTxRetry`, one conflict then success | n/a | **2** on PG 18 (one per attempt; `wire_failure_test.go`) |
| forwarded values (`Arg[T]`, 2 consumers) | 10 / 14 | **2 / 1** on PG 18, CockroachDB, YugabyteDB (first-seen: the describe of the consumers' statement shapes, `CacheStats.WireDescribes`) |
| every form of `INSERT` and of forwarded value over 22 column types, enum and domain included (`internal/integration/wire_types_test.go`) | n/a | **3 / 1** on PG 18, CockroachDB, YugabyteDB (first-seen: the describe, the names of user-defined types the connector meets for the first time, the batch) |

The sequential figures include the extra `Prepare` round-trips of statement-cache promotion; the lower bound is `BEGIN` + one per executed statement + `COMMIT`. CockroachDB reaches the same single round-trip as PostgreSQL. Wall-clock effect, measured with `go test -bench PipelineTx` on a loopback server (`ENGINES=postgres18`, 10 guarded updates): about 2.5 ms for pgxwire against 16 ms sequential; with 5 ms of simulated network latency per turn 5.7 ms against 69 ms. The win is the round-trips removed, so it grows with the latency to your database and with the number of statements.

#### The MySQL and MariaDB path (`mysqlwire`)

`mysqlwire` (`github.com/CAFxX/sqlgen/wire/mysqlwire`, a nested module that depends on `go-sql-driver/mysql`) gives MySQL 8.4 / 9.7, MariaDB 10.11 / 12.3 and TiDB 8.5 the same single-round-trip `Pipeline` / `PipelineTx`: `START TRANSACTION`, every operation and `COMMIT` go out as ONE multi-statement text. Wiring and call sites are identical to `pgxwire`:

```go
db, err := mysqlwire.OpenDB("user:pass@tcp(host:3306)/app?parseTime=true")   // or sql.OpenDB(mysqlwire.Connector(cfg)), with database/sql's pool defaults
if err != nil { ... }
defer db.Close()
q := store.New(db)
err = q.PipelineTx(ctx, nil, func(p *store.Pipeline) error {
    p.AddScore(-5, from).AssertRows(1)
    p.AddScore(5, to).AssertRows(1)
    return nil
})
fmt.Println(q.CacheStats().WirePipelines) // 1
```

The table above ("When the single-round-trip path is used") applies with `START TRANSACTION` for `BEGIN`, a pipeline in a transaction you began (`q.WithTx(tx).Pipeline(ctx)`, `InTx`, `tx.Run`, a nested transaction) included: see "In a transaction you began" below. The measured numbers are below.

**The batches run on your pool's connections; your own statements stay single statements.**
- **The `*sql.DB` is a go-sql-driver pool with your configuration** (`loc`, `charset` / `collation`, `clientFoundRows`, `maxAllowedPacket`, TLS, session `params` ... all kept; the `*mysql.Config` you pass is copied, not modified), whose connections also negotiate several statements per text, which sqlgen's batches need. A pipeline runs its batch on the pooled connection it holds, the one of your transaction when it runs in one: the server sees `MaxOpenConns` connections from this `*sql.DB`, and session state you set by hand (`SET @x`, `SET SESSION ...`, temporary tables) is the batches' too. Nothing in the driver is specific to one server: the capability probe decides, so another MySQL-protocol server that passes it, TiDB for instance, works the same way, without `RETURNING`.
- **A hand-written query still cannot carry a second, stacked statement** (unless your DSN turns `multiStatements` on): a text of yours with a `;` anywhere but at its end (and, with `interpolateParams`, a call whose string or `[]byte` argument holds a `;`, or whose argument is of a type the driver does not know) is sent through the prepared-statement protocol, where the server runs one statement and refuses a second one (`...; DROP TABLE ...` fails with 1064 on MySQL and MariaDB, 8115 or 8130 on TiDB, and nothing of it runs), exactly as on `sql.Open("mysql", ...)`. Such a text costs a prepare turn more when it has no arguments. **The limit:** a statement that holds a `;` (or, with `interpolateParams`, an argument that does) and that the server does not prepare fails with 1295, as a `*mysqlwire.UnpreparableError` that names the way out and unwraps to the server's `*mysql.MySQLError`. On MySQL that is every `CREATE PROCEDURE`, `FUNCTION`, `TRIGGER` or `EVENT` with a body, and also `LOCK TABLES` with a comment holding `;` and `LOAD DATA ... FIELDS TERMINATED BY ';'` (MariaDB prepares routines; TiDB has none). This is inherent in running the batches on your pool's connections. Run such statements, and migrations that share the pool, on a separate `sql.DB` opened with plain go-sql-driver/mysql (with `multiStatements` if a migration file holds several statements), or on a `mysqlwire` pool whose DSN turns `multiStatements` on (then nothing of yours is checked). Every other statement of yours is sent exactly as by go-sql-driver.
- **What the batches leave in your session**: user variables `@sqlgen_...` keep the values the last batch gave them (do not use the names yourself). Savepoints `sqlgen_...` are released and the prepared statement `sqlgen_s` is deallocated, on success and after a failure alike. `LAST_INSERT_ID()` is what the statements one by one would leave: the key the last `INSERT` that generated one generated, or the value it had (the batch resets it around each `INSERT` to read the key, and restores it behind the statement and in the recovery turn of a failed batch; the probe leaves it alone). `ROW_COUNT()`, `FOUND_ROWS()` and `SHOW WARNINGS` after a pipeline are those of the batch's last statement: not specified.
- **Per connection**, before its first batch, the driver reads `@@max_allowed_packet` and the connection character set in one extra turn: the first pipeline on a new pooled connection costs 3 turns on MySQL 8.4 (the connection handshake, this read, the batch) and the next ones 1. **Per connector**, once, it probes (4 more turns on MySQL 8.4: the first pipeline on a cold pool costs 7) that the server (or a proxy in front of it) runs what the batches are made of (user variables, `ROW_COUNT()`, `FOUND_ROWS()`, a server-side `PREPARE` / `EXECUTE` / `DEALLOCATE`, several statements per text); a server that refuses it (some proxies and sharding layers) keeps every pipeline on the sequential path. It probes `SAVEPOINT` / `RELEASE SAVEPOINT` too, which only the pipelines in a transaction you began need: a server that refuses them, or does not tie them to a transaction (the `RELEASE` fails with 1305 outside one, both succeed inside one), keeps those pipelines sequential. The probe also learns whether the server prepares `ROLLBACK TO SAVEPOINT` (MariaDB and TiDB do, MySQL refuses with 1295: "Try blocks" below); any error the server answers to that one question, once it has passed the others, means that it does not. Only the errors of a server that cannot run it are verdicts, kept for the connector's lifetime: it does not parse it (1064), run it as a prepared statement (1295), know the statement or variable (1235, 1193) or the prepared statement (1243, a proxy), or the account may not run it (1044, 1045, 1142, 1227), wherever in the probe's answer the error arrives. Every other error of the rest of the probe is none, a transport error as well as what a healthy server answers for a moment (1053, shutting down; 1317, 1927, 4031, a killed query or session; 1969, 3024, a time limit; 1226, a quota; 1461, `max_prepared_stmt_count` reached; 1037, out of memory; 1047, a Galera node not ready; 1105, the catch-all of TiDB and Vitess ...): that pipeline runs sequentially, and no probe runs for the next 5 s (a server that keeps failing is not probed by every pipeline), after which the next one probes again. One pipeline at a time probes: those that start meanwhile wait for its verdict (one probe at most, not counting one that ended because its own pipeline's context ended meanwhile, and no longer than their context) rather than probe too; in the 5 s they run sequentially at once (`FallbackProbing`).

**How a batch works** (full description in docs/SPEC.md, "Wire flavors"). Per operation: `SET @sqlgen_p=<i>`, the statement (gated on `@sqlgen_f<0 AND` the `If` branch conditions `@sqlgen_c<ID>=1|0` where needed), `SET @sqlgen_n<i>=ROW_COUNT()` (`FOUND_ROWS()` after a SELECT); an assertion is `SET @sqlgen_f=IF(...)`, a condition `SET @sqlgen_c<ID>=COALESCE(...)`; the batch ends with `COMMIT` (or, when an assertion / `Abort` can fail, a `COMMIT` or `ROLLBACK` chosen server-side through `PREPARE`) and one summary row. Every variable is assigned in the same batch before it is read, so nothing depends on what a previous batch left in the session.

**Failure semantics.** Same observable contract as the PostgreSQL path (`sqlgen.ErrAssertionFailed` with `Statement` / `Want` / `Got`, your `Abort` error, the `*mysql.MySQLError`), with two mechanical differences. A failed assertion or `Abort` is not a server error: the rest of the batch is gated off, the transaction rolls back, the summary row says which operation failed and with how many rows, and no extra round-trip is needed (1 turn). A database error of one of the statements (a duplicate key, a deadlock, ...) is the real driver error: the connection then runs `ROLLBACK; SELECT @sqlgen_p` (one extra turn, error path only) to leave the transaction closed and to learn which operation it was; deadlock (1213) and lock-wait-timeout (1205) pass through unchanged, so `WithTxRetry` retries them as on the sequential path. An error of the `COMMIT` itself counts as on the sequential path; a transport or context error once the batch was sent has an unknown outcome, matches `sqlgen.ErrCommitOutcomeUnknown` and is never retried. As on pgxwire, a result that cannot be read into Go after the batch committed (no guard failed) is reported wrapping `sqlgen.ErrCommittedResultUnreadable`, and so is a failure once the server began to answer what follows a confirmed `COMMIT`: the writes are committed; when a guard failed the batch rolled back and the read error is returned as is. When the recovery turn cannot tell what happened, the connection is closed, which rolls its transaction back.

**In a transaction you began** (`q.WithTx(tx).Pipeline(ctx)`, a pipeline in `InTx`, `tx.Run`, a nested transaction, whose savepoint travels in the batch) the batch runs on the transaction's connection, in one round trip, with the sequential path's results, and nothing of it ever runs outside that transaction:
- It has no `COMMIT` or `ROLLBACK`, and it starts with `SAVEPOINT sqlgen_sp_tx; RELEASE SAVEPOINT sqlgen_sp_tx`, which the server refuses (1305) when no transaction is open: when the server has ended the transaction on its own (a deadlock or a lock wait timeout with `innodb_rollback_on_timeout` rolled it back), nothing of the batch runs, the connection is closed and the error wraps `driver.ErrBadConn`. A session with `autocommit=0` (from the DSN or set later) would open a new transaction at that `SAVEPOINT`, so the batch refuses such a session first (`@@autocommit`), before anything runs, and the pipeline runs sequentially (`FallbackServer`), as without `mysqlwire`.
- An operation with an assertion runs behind a savepoint of its own, released at the end of the batch. A failed assertion undoes that operation, rolling back to its savepoint (MariaDB and TiDB inside the batch; MySQL, which cannot prepare `ROLLBACK TO SAVEPOINT`, in one more turn), so the transaction keeps the work of the operations before it and stays usable; sequentially the failing operation's own effect stays ("Known divergences", row 1). An `Abort` has nothing to undo: one turn.
- A database error of an operation is the real driver error, attributed by the recovery turn `SELECT @sqlgen_p`; the transaction is what the server left, as on the sequential path (the statement undone, or, for a deadlock, the whole transaction rolled back: sqlgen then refuses further work on it, section 3.3).
- When what the batch left is unknown (a transport or context error once it was sent, a recovery turn that cannot tell, an end of the batch that failed), the connection is closed, which rolls the transaction back on the server, and the error wraps `driver.ErrBadConn`: the transaction is over, and its next statement fails rather than run on its own.
- A DDL statement of yours in the pipeline (`CREATE`, `ALTER`, `DROP`, `TRUNCATE`, `RENAME`) commits the transaction implicitly, there as on the sequential path: the rest of the batch then runs in autocommit mode, as the rest of the sequential path would.
- A pipeline with `Try` blocks there runs sequentially (`FallbackTry`). So does one whose text TiDB refuses as a whole before running any of it (a syntax error in a hand-written statement): the recovery turn tells, and the operations then run one by one, failing where they would (`FallbackServer`).

**Prepared statements on `mysqlwire`.** A statement the statement cache finds hot (section 3.5) is prepared on the connection that runs it, never on the pool, and a connection holds at most `WithMaxPreparedStmts` of each kind below (the least recently used one makes room); `CacheStats.InbandPrepares` counts the prepares.
- **A call through `database/sql`** (a generated method, in a transaction or not, a pipeline that runs sequentially) runs as a binary-protocol prepared statement of the connection: prepared the first time, as `database/sql` prepares any call with arguments, then only executed, in a transaction too.
- **A batch on TiDB** runs a hot operation (a `SELECT`, `INSERT`, `UPDATE` or `DELETE`) as `EXECUTE sqlgen_stmt<nonce>_<n> USING` session variables set to its arguments, preceded the first time by `PREPARE sqlgen_stmt<nonce>_<n> FROM '<text>'`, at the operation's own place in the batch: still one round trip, and TiDB reuses the plan. The nonce is random per connection, so the names never meet your own prepared statements. A name is executed without its `PREPARE` only once a batch proved that `PREPARE` ran, so wrong SQL cannot run. A text with a backslash, in a character set where a quote may hide in a multi-byte character, or with more than 65535 placeholders stays literal. When a `PREPARE` fails (the server refuses the text; 1461: it holds `max_prepared_stmt_count` statements) or a name is gone (you ran `DEALLOCATE PREPARE` on it: 1243, TiDB 8111), the batch reads where it stopped (one more turn) and goes on from that operation with literals (one more), nothing that ran sent again. A refused text runs literal from then on; after a 1461 the connection prepares no more in its batches and executes what it holds. The batch ends, and so does its recovery after a failure, by setting the session variables that held its arguments and forwarded values back to `NULL`, in the same round trip: no value stays in the session of a pooled connection. TiDB's processlist shows such a statement as its `EXECUTE`.
- **A batch on MySQL and MariaDB** keeps its literals. On MySQL a value bound through a session variable does not always behave as the literal: a `[]byte` that is not valid UTF-8 (sent as `_binary 0x...`) compared with a text column fails as a literal (3854, cannot convert from binary to utf8mb4) but silently matches nothing through `EXECUTE ... USING` (TiDB and MariaDB fail both ways). Both are also slower prepared (1.3x to 2.9x the time of the literal batch on `BenchmarkMySQLPipelineTx`, loopback, MySQL 8.4 and MariaDB 12.3), for at most 7% fewer bytes; on TiDB the time was 0.65x to 1.04x.
- **The bound is per connection**: up to `WithMaxPreparedStmts` statements of calls (256 by default) and as many of batches (TiDB). MySQL's `max_prepared_stmt_count` (16382 by default) counts every session's together, so with `SetMaxOpenConns(n)` keep `WithMaxPreparedStmts` at most `max_prepared_stmt_count / n` (about 250 for 64 connections) when the pool is the server's main client. Past it the server answers 1461: the connection closes the statements of its calls, giving their room back, prepares no more (its batches keep executing the statements they hold), and runs every call and batch correctly without them.

**Measured round-trips** (network turns per `PipelineTx`, established connections, identical on MySQL 8.4, 9.7 and MariaDB 10.11, 12.3; `internal/integration/wire_my_roundtrip_test.go`):

| Workload | Sequential (plain go-sql-driver) | mysqlwire |
| :--- | :--- | :--- |
| 1 guarded update + read + `If`/`Else` + assertion | 11 first-seen / 10 warmed | **1** |
| 3 / 8 / 25 guarded updates (same shape) | 8 / 13 / 30 | **1 / 1 / 1** |
| standalone `Flush()` | 4 | **1** |
| `Flush()` in a user-managed tx (the pipeline alone) | 2 | **1** |
| a transaction with one pipeline, `BEGIN` and `COMMIT` included (`WithTx` with 2 / 5 operations; `InTx`; `tx.Run` of 5; a nested `InTx` around it) | 4 / 7; 4; 9; 5 | **3** |
| `InTx{Run; nested InTx{Run}; Run}`, `BEGIN` and `COMMIT` included | 12 | **5** |
| failed assertion or `Abort` (own transaction) | 4 | **1** (no server error, no recovery turn) |
| failed assertion in a user-managed tx | 2 | **2** on MySQL (the undo turn), **1** on MariaDB and TiDB |
| database error (duplicate key) in `PipelineTx` / `Flush` / user tx | 6 / 4 / 2 | 2 / 2 / 2 (the batch + the recovery turn; the next pipeline is back to 1) |

The sequential figures are lower bounds that include statement-cache promotion turns. Wall clock (`make bench-engines ENGINES=mysql84,mariadb1011`, `BenchmarkMySQLPipelineTx`, loopback server in a VM, milliseconds per `PipelineTx`, sequential -> mysqlwire, turns in brackets; the server is fsync-bound so the 1 ms simulated latency per turn adds less than it would on a real network):

| Workload | MySQL 8.4 | MariaDB 10.11 |
| :--- | :--- | :--- |
| 1 statement | 5.0 (3) -> 1.3 (1) | 4.0 (3) -> 1.4 (1) |
| 5 guarded updates | 8.7 (7) -> 1.8 (1) | 9.8 (7) -> 1.7 (1) |
| 25 guarded updates | 34 (27) -> 4.1 (1) | 36 (27) -> 3.4 (1) |
| read-heavy (reads + `If` + assertions) | 27 (15) -> 2.6 (1) | 22 (15) -> 2.6 (1) |
| 25 guarded updates, +1 ms per turn | 37 (27) -> 4.2 (1) | 85 (27) -> 7.0 (1) |

Count turns the same way as above, with a custom dialer registered through `mysql.RegisterDialContext` (`internal/integration/wire_my_roundtrip_test.go`).

**Falling back.** A pipeline runs sequentially (same results; `SequentialPipelines` counts it, `FallbackReasons` says why) in exactly these cases, and nowhere else. The list is closed: each row is one `sqlgen.FallbackReason`.

| Reason (`sqlgen.`) | When | What to do |
| :--- | :--- | :--- |
| `FallbackNotWireConn` (`not-wire-connection`) | The `*sql.DB` was not opened through `pgxwire.OpenDB` / `mysqlwire.OpenDB` (or `sqlgen.WrapConnector` over a wire connector): a plain `sql.Open("pgx" / "mysql", ...)`, SQLite, any other driver; or a connector wrapper (`otelsql`, `sqlhooks`, ...) between `sql.OpenDB` and the wire connector, which hides its connections (`sqlgen.WrapConnector` around the wrapper does not bring them back). | Open the pool through the wire driver, with no connector wrapper around it. |
| `FallbackStatement` (`statement`) | A statement has no single-round-trip form: a condition declared in `conds:` over a `RETURNING` statement or over a statement that is not a `SELECT` (it would run the write twice); a gated statement that has no place for its gates (gated: inside an `If` arm, and on the MySQL flavor also inside a `Try` block or after an assertion; see "Writes that cannot be gated" below); an ordered `SELECT` whose `ORDER BY` the wrapper cannot keep (an ordinal position, a parameter, `DISTINCT`, a `UNION`, a clause in an optional block); a statement with a data-modifying `WITH` whose CTE list the wrapper cannot hoist (a CTE named `_sqlgen_...`, an optional block among the CTEs); a batch that returns rows and starts with a `SET` of the transaction's mode in a transaction you began (`pgxwire`, section 3.4, "Results and session settings"); a forwarded value whose producer is not one statement with one result column; an operation with nothing to send (an empty `VALUES` collection) that a later assertion or condition depends on; on MySQL, MariaDB and TiDB any statement that reads `LAST_INSERT_ID()` itself. | Rewrite the statement; the error names which. |
| `FallbackArgument` (`argument`) | `mysqlwire` only: an argument cannot be inlined (a Go type with no literal form, a `NaN` / `Inf` float, a year outside 0..9999, on TiDB a string that would need the `_<charset> 0x...` form). | Pass a representable value. |
| `FallbackTxOptions` (`tx-options`) | `mysqlwire` only: the isolation level has no MySQL equivalent (`LevelSnapshot`, `LevelLinearizable`; the four standard levels and `ReadOnly` map to `SET TRANSACTION ISOLATION LEVEL ...` and `START TRANSACTION READ ONLY` inside the batch). | Use a standard level. |
| `FallbackPacketSize` (`packet-size`) | `mysqlwire` only: the rendered batch is larger than the connection's `max_allowed_packet` (the server would drop the connection; the statements individually still fit, so each is sent on its own: one turn per statement, not one per packet). | Raise `max_allowed_packet` (and the DSN's `maxAllowedPacket`) or queue less per flush. |
| `FallbackServer` (`server`) | The server cannot run what the batch is made of: `mysqlwire`'s capability probe failed, or the connection was lost before the batch was sent; a `RETURNING` on a MySQL (MariaDB has it for `INSERT` and `DELETE`) or forwarded values on a server that does not run them; `pgxwire` cannot describe the parameter types a statement shape needs, or a connection wrapper of yours does not forward `wire.ParamDescriber` and a statement binds a number a `float32` does not hold exactly (see "Server-typed placeholders"). | Run a server version that has it; forward the whole `wire.ParamDescriber` from your wrapper. |
| `FallbackSession` (`session-settings`) | `pgxwire`: the batch returns rows and the session's settings would keep them from being read exactly (`DateStyle` not ISO, `extra_float_digits` 0 or below, CockroachDB's `bytea_output = 'base64'`), or the text of a statement names one of those settings (section 3.4, "Results and session settings"). | Keep the settings' defaults on the pool's connections. |
| `FallbackWireOff` (`wire-off`) | The `DB` or `Queries` was made with `sqlgen.WithWire(sqlgen.WireOff)`. | Remove the option. |
| `FallbackTry` (`try-block`) | The pipeline has a `Try` block ("Try blocks" below) and the wire driver does not run blocks in its batch (a third-party driver without `wire.TryPipeliner`); or a block of it could not start then (its level of the transaction is busy: the sequential run then refuses it as well); or, on the PostgreSQL flavor, the batch is rendered with `?` placeholders (blocks need the `$N` dialect there); or, on the MySQL flavor, the pipeline runs in a transaction the caller began; or, on `pgxwire`, a statement that sets a mode of the transaction (`SET TRANSACTION ...`, `SET transaction_isolation`, ...) comes after a block, where the blocks' own statements would have run ahead of it (only a statement that starts with `SET` is detected: one that sets such a mode through `set_config`, in a `SELECT`, is not, and the server refuses it there). | Use a driver that runs blocks in its batch (`pgxwire`, `mysqlwire`), or accept the round trips. |
| `FallbackProbing` (`probing`) | `mysqlwire` only: the driver does not know yet what the server runs: the last probe was inconclusive (the server was shutting down, killing sessions or short of a resource) and the next is at least 5 s later, or the pipeline waited for one probe and another is still running. Transient: the pipelines run on the wire again once a probe decides. | Nothing; with `WireRequired`, retry. |
| `FallbackOther` (`other`) | A third-party wire driver declined without naming a reason. | Ask the driver. |

**Data-modifying CTEs.** A statement that starts with `WITH x AS (INSERT / UPDATE / DELETE ... RETURNING ...)` runs the same on every path, including with an assertion, a condition or a forwarded value. PostgreSQL, CockroachDB and YugabyteDB accept a data-modifying `WITH` only at the top level of a statement, so on `pgxwire` the wrapper does not nest such a statement in a CTE of its own: it hoists the statement's CTE list (`WITH <your CTEs>, _sqlgen_op AS (<your statement>), <the guards> ...`), still one round trip. `WITH RECURSIVE`, column lists, `MATERIALIZED` hints, comments and parameters of every kind inside the CTEs are carried over unchanged, and a `WITH` that only reads (`WITH s AS (SELECT ...) ...`) or sits inside a subquery stays where it is. The generator reads the list from the SQL text, so a CTE named like one of the wrapper's own (`_sqlgen_...`) or an optional block `{?Flag: ...}` among the CTEs cannot be hoisted. A data-modifying CTE runs whether or not anything reads it, so the statement cannot sit behind a gate either: queued inside an `If` arm it, and the pipeline with it, runs sequentially. Both are `FallbackStatement` (counted, and an error under `WireRequired`), never SQL the server refuses and never a write that an arm that did not run still performs.

**Making the fast path mandatory.** `store.New(db, sqlgen.WithWire(sqlgen.WireRequired))` turns every row of the list into an error: the flush executes nothing (no statement, and no transaction begun) and returns a `*sqlgen.WireRequiredError` (it wraps `sqlgen.ErrWireNotApplicable`; `Reason` is the `FallbackReason` and `Detail` what is wrong), for example `sqlgen: pipeline not applicable to the single-round-trip path (WireRequired; reason try-block): Try blocks in a transaction the caller began on the MySQL flavor`. The queued futures report it too. The default, `sqlgen.WirePreferred`, runs the fallback as before. The option belongs to the `Queries` (and the views `WithTx` / `WithPrepared` make from it): it is a property of how the `*sql.DB` was opened, so it is stated once where the pool is wired; a pipeline that is allowed to fall back belongs to a `Queries` made with another `New`. A refused flush counts as neither `WirePipelines` nor `SequentialPipelines`. The single-round-trip path is unchanged by it (no allocation, no extra work); a fallback adds one counter increment.

**Differences from the PostgreSQL path** (each is asserted by a test, not hidden):
- **`RETURNING`:** none on MySQL (no statement can have it); on MariaDB `INSERT ... RETURNING` and `DELETE ... RETURNING` work, including assertions and row-count conditions over them (an extra counter column is added and hidden); a condition declared in `conds:` over them falls back as above.
- **A condition declared in `conds:` runs the `SELECT` once.** The statement's `_sqlgen_wc<k>` column is folded, while the rows are returned, into `@sqlgen_w<k>` (`SELECT _sqlgen_op.*, (@sqlgen_w<k> := @sqlgen_w<k> AND _sqlgen_op._sqlgen_wc<k>) FROM (<select>) AS _sqlgen_op`, the extra column hidden), and the condition is "at least one row and `@sqlgen_w<k>` is still 1", so it comes from exactly the rows the client got (also after an `ORDER BY ... LIMIT`). It uses the in-expression assignment that forwarded values probe for; a server without it keeps such a pipeline sequential (`FallbackServer`). The derived table needs unique column names, which the generator guarantees: a repeated output column is a generate-time error.
- **`LastInsertId` of an `ExecFuture`** is the same on both paths. On the MySQL family (MySQL, MariaDB, TiDB) it is the key the `INSERT` generated, read back in the batch's summary row (for a multi-row `INSERT` the first generated key, as MySQL defines it; 0 when the statement generated none, and for an `UPDATE` / `DELETE`). The `$N` dialects (PostgreSQL, CockroachDB, YugabyteDB) have no generated-key result: `LastInsertId()` returns `sqlgen.ErrLastInsertIDNotAvailable` on every path (use `INSERT ... RETURNING`). A statement that itself reads `LAST_INSERT_ID()` cannot share a batch with the key capture, so a MySQL-family pipeline containing it runs sequentially (counted; see "Falling back").
- **A gated `SELECT` carries its gates in its own `HAVING` clause.** A `SELECT` inside an `If` branch, or after an assertion or a forwarded value's check, is sent as the statement itself with `HAVING <gates>` added (or `HAVING (<gates>) AND (<its own HAVING>)`), before its `WINDOW` / `ORDER BY` / `LIMIT` / `FOR UPDATE`: MySQL applies a `HAVING` without `GROUP BY` to every row (and to the single row of an aggregate), so a closed gate returns no row and an open one returns exactly the statement's rows, in the order of its own `ORDER BY` (a derived table would not keep it: MariaDB drops the `ORDER BY` of a derived table without `LIMIT`, and SQL leaves the order of its rows unspecified). A `SELECT` with a top-level `UNION` / `INTERSECT` / `EXCEPT`, or whose `HAVING`, `ORDER BY`, `LIMIT`, ... sits in an optional block, is wrapped in a derived table instead when it has no top-level `ORDER BY`, and runs on the sequential path when it has one.
- **A gated multi-row `INSERT`** becomes `SELECT ... FROM DUAL WHERE <gates> UNION ALL SELECT ...` (MySQL has no filterable `VALUES` table constructor), so the gate text is repeated per row.
- **Text protocol results:** the batch is a text query, so values come back in the text protocol (go-sql-driver then scans them exactly as it scans a prepared statement's, except that a single-precision `FLOAT` column is read as its shortest decimal, `0.1`, instead of the widened `float32`, `0.10000000149011612`). Use `DOUBLE` or `DECIMAL` where the exact value matters.
- **`FOUND_ROWS()`** (deprecated by MySQL 8.0.17 but present in every tested version, and the only way to count the rows a SELECT returned inside the same batch) is what the row count of a SELECT assertion uses.
- Prepared statements: the batch uses one server-side prepared statement name (`sqlgen_s`) per connection, only when a guard can fail, and deallocates it in the same batch; a failed `COMMIT` leaves it until the recovery turn removes it, so `Prepared_stmt_count` returns to its baseline after every path.

**Argument literals.** The protocol cannot bind parameters of a multi-statement text, so the arguments are inlined as literals by the renderer, which knows exactly where each placeholder is (it never searches text for `?`; quotes, comments and `?` inside your values are inert). The rules were verified against the prepared-statement path on all four engines and nine session variants (default, `NO_BACKSLASH_ESCAPES`, `ANSI_QUOTES`, non-strict `sql_mode`, `latin1`, `gbk`, `binary`, a non-UTC `loc` with a different `time_zone`, `utf8mb4_bin`):

| Go argument | Rendered as |
|---|---|
| integers | decimal; `bool` as `1` / `0`; `uint64` full range |
| `float32` / `float64` | shortest round-tripping exponent form (`float32` widened first, like the driver); `NaN` / `Inf` fall back |
| `string` | `'...'` with each `'` doubled; **as `_<charset> 0x<hex>` instead when it contains a backslash or the connection character set is `big5`, `cp932`, `gb2312`, `gbk`, `sjis` or `gb18030`** (escape rules there depend on `sql_mode` or on multi-byte characters), the empty string as `''`. On TiDB, which reads `_<charset> 0x<hex>` as a number in a numeric, temporal or JSON context, such a string is not inlined: the pipeline runs sequentially |
| `[]byte` | in a UTF-8 connection, valid UTF-8 bytes like a `string` (the prepared path sends them as text, so `[]byte("12")` stores 12 in a `BIGINT` and JSON text is accepted by a `JSON` column; a bare `0x3132` would be the number 12594); any other bytes `_binary 0x<hex>`; empty `''`, nil `NULL` |
| `time.Time` | `'YYYY-MM-DD HH:MM:SS[.fffffffff]'` in the connection's `loc` with every fractional digit (the server rounds or truncates to the column precision exactly as for a prepared statement); a time at exactly midnight as the bare date `'YYYY-MM-DD'` and the zero time as `'0000-00-00'` (what go-sql-driver sends, which matters for text and blob columns) |
| `nil`, nil pointers, `sql.Null*` | `NULL` or the value; `driver.Valuer` is resolved first, pointers are followed, named types follow their kind |
| anything else (structs, maps, slices other than `[]byte`) | not applicable: the pipeline runs sequentially |

Residual differences, each pinned by `TestRealEngineMySQLPipelineArgumentLiterals` (it compares stored bytes and error-ness against the prepared path on all four engines and nine session variants, and the hostile-string test `TestRealEngineMySQLPipelineArgumentsNeverTravelUnescaped` shows that quotes, backslashes, comment markers and stacked statements in values are stored verbatim): text written as `_<charset> 0x...` is refused (error 1300) when the character set cannot hold it (invalid UTF-8, or non-GBK text in a `gbk` session) where the prepared path stores the raw bytes in a BLOB; bytes in a `latin1` session written into a `utf8mb4` text column are refused (1366) where the prepared path converts them; a string such as `'-0.000001'` bound to a `BIGINT UNSIGNED` is rounded to 0 by the literal while the parameter is refused (1264); and server error numbers can differ between the two paths for the same rejected value. A pipeline fails in each of these cases, never stores something else.

Caveat of the hex form: `_utf8mb4 0x...` has the default collation of its character set, so comparing it with a column of another collation of the same set can fail with error 1267 (illegal mix of collations); it only arises for strings that contain a backslash (or the listed character sets), which the plain form cannot carry safely.

#### Argument types on the single-round-trip path

Pipeline statements carry no declared parameter types, so the type the server reads an argument as is the type of the column or expression its placeholder meets. pgxwire resolves the Go values first so that the stored data is the same as on a prepared statement (the `integration` suite compares both paths on PostgreSQL 15, 18 and CockroachDB):

| Go argument | Sent as | Works for |
|---|---|---|
| `time.Time`, `*time.Time`, `sql.NullTime`, a `driver.Valuer` returning a time | text keeping the value's **own** UTC offset (`2024-03-01 22:30:00-05:00:00`; years before 1 as `... BC`) | `timestamp` / `date` / `time` columns store the Go wall clock (PostgreSQL ignores the offset for them, exactly as a prepared statement stores it); `timestamptz` stores the instant. pgx's own mode converts to UTC first, which would store `22:30-05:00` into a `timestamp` column as `03:30` of the next day. |
| `[]time.Time` | an array literal with the same element format | `timestamp[]`, `timestamptz[]` |
| `[]byte` | raw bytes, binary format | `bytea`, `text`, `varchar`, `uuid` (16 bytes). **Not `json`/`jsonb`** (the server expects a version prefix): the statement fails with the server's error, to which pgxwire adds a hint naming the `[]byte` argument the server could not read (PostgreSQL names it; on CockroachDB, which does not, every `[]byte` argument of the statement is named as a possible cause, and no hint is added when PostgreSQL names another parameter); write `$N::text::jsonb` in the SQL, or pass a `string`, `json.RawMessage` or a map/struct instead. A nil slice is `NULL`. |
| `[16]byte` (a UUID) | canonical `xxxxxxxx-xxxx-...` text | `uuid`, `text` |
| a non-empty slice or array of `database/sql` Null values (`[]sql.NullFloat64`, `[]sql.Null[T]`, `[]*sql.NullInt64`, a `[]driver.Valuer` holding only such values or `nil`) whose elements all resolve to one of `int64`, `float64`, `bool`, `string` (a time resolves to its text) or `NULL` | an array literal of the resolved values (`{0.1,NULL}`) | array columns (`real[]`, `text[]`, `= ANY($1)`, ...), as a prepared statement binds it; **not** `json` / `jsonb`, nor a scalar `text` (divergence 6). An empty list, and a list of `driver.Valuer`s of your own (which may mean anything: pgx binds what their `Value` returns for the parameter's type), are JSON (next row): `[]` and the JSON of the Go values, as pgx stores them in `json` / `jsonb`; an array placeholder refuses them. |
| `map`, `struct`, pointer to struct, other slices of structs/maps (anything pgx cannot encode) | JSON text | `json`, `jsonb`, `text` |
| `driver.Valuer` (`sql.Null*`, `uuid.UUID`, ...) | the resolved `driver.Value`, then as above | as for the resolved value |
| everything else (`string`, integers, floats, `bool`, `[]string`, `[]int64`, `json.RawMessage`, ...) | pgx's default text encoding | as before |

A value no rule can encode, or whose `driver.Valuer` fails, is rejected before anything is sent. The error names the argument (`argument $2 (chan int)`), suggests a cast in the SQL (`$2::text`) or converting the value yourself, matches `sqlgen.ErrInvalidArgument` as well as the `Valuer`'s own error, and is never retried. Numbers whose text the server reads as another value than a prepared statement binds are bound as there by the runtime ("Server-typed placeholders" below). Known differences from a prepared statement that are deliberately not emulated: a `time.Time` bound to a `text` column is stored in PostgreSQL's date-time syntax rather than Go's `Time.String()` form; a number bound to a `text` placeholder is stored as its text where a prepared statement refuses it; a float that is not an integer bound to an integer placeholder is refused by the server (`22P02`) where pgx truncates it (`1.5` stored as `1`); on CockroachDB a number bound to a `numeric` placeholder is stored with the exponent of its text rather than of pgx's binary form (`10000` rather than `1E+4`, `1000000000000000` rather than `1.000E+15`): the same value, which compares equal, written otherwise by `::text`.

#### Server-typed placeholders (`$N` dialect)

The single-round-trip path rewrites some statements, and the rewrite must not change which type a placeholder has: the type is always the one the server gives it in the plain statement, the one the sequential path's prepared statement has. No cast is written in the SQL for it, and none is derived from the Go type.
- An `INSERT` queued inside a `p.If` arm, one row: sent as `INSERT ... SELECT <values> FROM (SELECT 1) AS _sqlgen_dual WHERE <gates>`. PostgreSQL, CockroachDB and YugabyteDB type an untyped value of a one-row `INSERT ... SELECT` list by its target column, exactly as in `VALUES`: nothing to add.
- An `INSERT` queued inside a `p.If` arm, several rows (`VALUES :rows:[]T(...)`): sent as `WITH _sqlgen_v AS (VALUES ...) SELECT * FROM _sqlgen_v WHERE <gates>`, whose rows the server types by themselves. Each placeholder is cast to the type the server describes for it in the plain statement (`$1::timestamp`, `$2::my_enum`, never with a length or precision, so the column still checks and rounds the value as in the plain `INSERT`).
- A forwarded value (`Arg[T]`, anywhere in the statement): it reaches the statement as text and is cast to the server's type of its parameter.
- A number whose text means another value than what the sequential path binds for its placeholder's type. A `float32` (also of a named type, behind a pointer, in a `sql.Null[float32]`, or the elements of a slice or array, themselves possibly pointers or `sql.Null` values, a `NULL` element staying `NULL`) is sent as the `float64` it widens to for a `double precision` or `numeric` placeholder (or an array of them): its shortest decimal (`0.1`) would be another number than the exact `0.10000000149011612` a prepared statement binds; for a `json`, `jsonb` or `text` placeholder it stays its shortest decimal, as there. A float bound to a `real` placeholder is sent as the `float32` pgx binds: `1e300` as `Infinity` and `1e-50` as zero, which PostgreSQL would refuse as text, and a float exactly halfway between two `float32`s rounded to even as pgx rounds it (`1 + 2^-24` as `1`), where PostgreSQL rounds its shortest decimal (`1.0000000596046448`), which is not exactly halfway, to the nearer one (`1.0000001`); PostgreSQL reads any other float's text as the `float32` pgx binds. On **CockroachDB**, which keeps a `REAL` as a `float64` and rounds only a value that arrives as a binary `float4`, so that the text `0.1` would be stored and compared unrounded (no row found, and the two paths storing different values), every number bound to a `real` placeholder, or element bound to a `real[]` one (`v = ANY($1)`), is sent as that `float32`: a `float64` (`0.1` as `0.10000000149011612`), an integer beyond 2^24 (`16777217` as `16777216`), a named number type, `sql.NullFloat64`, `sql.NullInt64`, `sql.Null[T]`. CockroachDB is recognised by the server itself (its `crdb_version` parameter status, reported by `wire.ParamDescriber`), whatever the dialect the code was generated for. The runtime describes a statement for this only when an argument needs it (a `float32`; a float beyond `float32`'s range or exactly halfway between two `float32`s; on CockroachDB, a float that is not a `float32` or an integer beyond ±2^24): other arguments never cost a describe. A `driver.Valuer` of your own is sent as it resolves, not rounded. A forwarded value bound to a `real` placeholder on CockroachDB cannot be rounded (it arrives as text, and no CockroachDB cast rounds): that pipeline runs on the sequential path (`FallbackReasons[FallbackServer]`).

The types are described once per statement shape (every row count of a multi-row `INSERT`, and every length of an `IN` list, shares one description) with `DescribeParams` on the pipeline's own connection, before the batch: one extra round trip for all the shapes a flush has not seen, counted in `CacheStats.WireDescribes`, then cached by the `*Queries` (up to 4096 shapes). Because the description is taken (or was cached) before the batch runs, a statement that needs it, queued in the same flush after one that may change a column's type or what a name resolves to, sends its pipeline down the sequential path (`FallbackReasons[FallbackStatement]`; with `WireRequired` the error names both statements): `CREATE TABLE t (v real)` and an `INSERT` of a `float32` into `t` in one flush take one round trip per statement; flush the schema change on its own first to keep the single round trip for what follows. Such a statement is told by its first keyword, past comments and parentheses (`/* note */ CREATE TEMP TABLE ...` is one), and only a statement that provably cannot change what a name resolves to or a column's type, nor end the transaction or undo part of it, keeps the single round trip: a query or a write (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `WITH`, `VALUES`, `TABLE`, `SHOW`), `SET` / `RESET` (also `SESSION` / `LOCAL`) of any setting but `search_path`, `SCHEMA`, `ROLE`, `SESSION AUTHORIZATION` (also written `session_authorization`) and `database` (`SET LOCAL app.tenant = ...` for row-level security, `SET CONSTRAINTS`, ...; a name that cannot be told, such as `U&"search\005fpath"`, counts as one of them), `LOCK`, `TRUNCATE`, `NOTIFY`, `ANALYZE`, `COMMENT`, `REFRESH`, `GRANT`, `REVOKE`, `SAVEPOINT`, `RELEASE` and `CREATE [UNIQUE] INDEX`. Every other statement, one this list does not know included, sends it down the sequential path: `CREATE` (a temporary table, view, type, function or sequence may shadow what a name resolved to), `ALTER`, `DROP`, `IMPORT`, `DISCARD`, `DO`, `CALL`, `EXECUTE`, `USE`, `RESET ALL`, and what ends the transaction or undoes what an earlier flush of it did: `COMMIT`, `END`, `ROLLBACK`, `ABORT`, `PREPARE TRANSACTION`, `ROLLBACK TO SAVEPOINT` (which undoes a `CREATE TEMP TABLE`, and the settings, of an earlier flush). On CockroachDB only a query, a write, `SET`, `RESET` and `SHOW` keep it: it commits the transaction before any other schema statement (`TRUNCATE`, `COMMENT`, `ANALYZE`, `CREATE INDEX`, `GRANT`, ...: `autocommit_before_ddl`), which ends the transaction-local settings forwarded values travel in. What a statement does through a function or a clause is not told: `SELECT set_config('search_path', ...)`, a function that runs DDL, `SELECT ... INTO TEMP` (which creates a table) and `GRANT` / `REVOKE USAGE ON SCHEMA` (which shows or hides a schema on the `search_path`) keep the single round trip; flush such a statement on its own, before the ones that need the types. A connection that cannot describe (a driver without `wire.ParamDescriber`), a failed description, or a type the driver cannot name sends that pipeline down the sequential path (`SequentialPipelines`). A wrapper around a driver connection must forward `wire.ParamDescriber`: without it the server is assumed to keep a `real` unrounded, so even a plain `bigint` id beyond ±16777216 or a `0.1` bound to a `double precision` column costs the single round trip.

**Limit: a cached description may be of another column.** Parameter types are cached per statement shape, for the life of the `*Queries`, and shared by every connection of the pool. A name that comes to resolve to a column of another type, later or on another connection, is not seen: a temporary table shadowing a table (the description taken inside its transaction also outlives it, however it ends), a `search_path` or role switched per tenant, DDL run in an earlier flush or transaction or by another process. It is noticed only when it makes something fail: after a batch that cast with cached descriptions fails with a data or type error (SQLSTATE class 22 or 42, or a stale statement), they are dropped, so the next flush describes again. When the operation that failed is one that cast with such a description, it is also looked up at once (on the error path only), and only if it now differs is the batch run again: at once when it ran on its own connection, as another attempt in `InTx` / `PipelineTx` with `WithTxRetry` (as on any retry, what a rollback does not undo, such as a sequence advance, happens again). The failure of any other operation never runs the batch again. In a transaction you began the error is returned. When nothing fails, the old type is used, and the value stored or compared may differ from the sequential path's. For floats:

- A forwarded value and the rows of a gated multi-row `INSERT` use the described type whatever their value. With a cached `real` for what is now a `double precision` column, on PostgreSQL a forwarded `0.1` is stored as `0.10000000149011612` and `16777217` as `16777216` (on CockroachDB a value forwarded into `real` runs sequentially, so it is not rounded).
- Any other argument uses it only if it is one of the values described above (a `float32`; a float beyond `float32`'s range or halfway between two `float32`s; on CockroachDB also any other float, and an integer beyond ±2^24). With a cached `real` for a `double precision` column, `1e300` is stored as `Infinity`, `1e-50` as zero, and on CockroachDB every such number is rounded to `float32`. On CockroachDB with a cached `double precision` for a `real` column, the number is not rounded.

Other types lose in the same way (`DATE` to `TIMESTAMP`: the time of day is dropped). To avoid it, give tables that share a name (temporary, per tenant, per role) the same column types, or different names; or write the type in the statement (`CAST(:v:float64 AS double precision)`), which fixes the parameter's type whatever the name resolves to; or use one `*Queries` per schema or role. After DDL that changes a column's type, build a new `*Queries` (restart the processes). Statements that need no description are not affected.

```go
err := q.PipelineTx(ctx, nil, func(p *Pipeline) error {
    // 1. Claim the idempotency key first: an INSERT ... ON CONFLICT DO NOTHING on a unique key,
    //    which changes no row when an earlier submission took it. A replay ends right here, whatever
    //    has happened to the accounts since.
    claim := p.ClaimTransfer(idempotencyKey, orgID, senderID, receiverID, transferAmount)
    p.If(claim.NotFound(), func(p *Pipeline) {
        p.Abort(ErrKeyUsed)
    })

    // 2. Queue a read or update and attach assertions:
    senderFut := p.GetAccount(orgID, senderID).AssertFound()

    // 3. Branch on the future's result and columns: the conditions GetAccount declares in sqlgen.yaml
    //    (see "Conditions on a statement's rows"). Each arm's closure queues on the handle it
    //    receives (p here shadows the outer one); at most one arm runs.
    sender := GetAccountWhere(senderFut)
    p.If(sender.Frozen(), func(p *Pipeline) {
        p.Abort(ErrAccountFrozen) // aborts the pipeline: everything rolls back, the claim included
    }).ElseIf(sender.CanDebit(currency, transferAmount), func(p *Pipeline) {
        p.DebitAccount(orgID, senderID, transferAmount).AssertRows(1)
        p.CreditAccount(orgID, receiverID, transferAmount).AssertRows(1)
    }).Else(func(p *Pipeline) {
        // Not debitable (funds, currency or status): record the refusal with the claim and commit.
        p.RefuseTransfer(orgID, idempotencyKey).AssertRows(1)
    })
    return nil
}, sqlgen.WithTxRetry(sqlgen.DefaultRetryPolicy()))
```

[examples/ledger](examples/ledger) is a transfer of this shape as a program that runs.

#### Writes that cannot be gated

A statement queued inside a `p.If` arm runs on the single-round-trip path behind gates: conditions written into the statement itself, so that it changes nothing when the arm is not taken. On the MySQL flavor every statement inside a `Try` block or after an assertion is gated the same way (on the batch's failure flag). The generator classifies each statement by where its gates can go (`QueryDescriptor.Ungatable`): an `UPDATE` or `DELETE` takes them in its `WHERE` (added when it has none, before `ORDER BY`, `LIMIT` and `RETURNING`), an `INSERT` with one `VALUES` list becomes `INSERT ... SELECT <row> ... WHERE <gates>`, a `SELECT` is filtered or wrapped. A gated statement with no such place sends its pipeline down the sequential path instead (`SequentialPipelines`, reason `FallbackStatement`, an error under `WireRequired`; ungated, it keeps the single round trip):
- a statement whose first word (after a `WITH` list) is not `SELECT`, `INSERT`, `UPDATE` or `DELETE`: `REPLACE`, `MERGE`, CockroachDB's `UPSERT`, `TRUNCATE`, `CALL`, `SET`, `DO`, `LOCK`, `NOTIFY`, `CREATE TABLE ... AS SELECT`, `EXPLAIN`, and reads such as `VALUES ...`, `TABLE t` or `(SELECT ...) UNION (SELECT ...)`;
- an `INSERT` whose rows are not exactly one `VALUES` (MySQL: `VALUE`) list: rows from a query (`INSERT ... SELECT`, `(SELECT ...)`, `... UNION ALL VALUES (...)`, `WITH`, `TABLE`; with or without `VALUES(col)` in its `ON DUPLICATE KEY UPDATE`), MySQL's `INSERT ... SET` and `VALUES ROW(...)`, `DEFAULT VALUES`, several `VALUES` rows written out in the SQL (a set operator inside a value's subquery is fine);
- an `INSERT` with a `DEFAULT` or `DEFAULT(col)` value (an `INSERT ... SELECT` has none); on the MySQL flavor one whose value names a column of the row (`VALUES (:id, id * 2)`; a word the generator does not know as a keyword counts as one, while a subquery's own names do not); and on the `$N` dialect a value that is only a string literal or `NULL` in a `VALUES :rows:[]T(...)` row (the plain statement types it by its column, the gated rows as text);
- an `INSERT` whose `VALUES` list is followed by anything but `ON CONFLICT` / `ON DUPLICATE KEY UPDATE` or `RETURNING`: MySQL's row alias (`VALUES (...) AS new ON DUPLICATE KEY UPDATE n = new.n`; write `VALUES(n)` instead, which gates), or an optional block;
- an `UPDATE` or `DELETE` whose `WHERE`, `ORDER BY`, `LIMIT` or `RETURNING` is inside an optional block;
- a statement with a data-modifying `WITH` (the CTE would run whether or not the gates hold).
- a statement with a MySQL executable comment (`/*! ... */`, `/*M! ... */`, `/*T! ... */`: SQL the generator does not read, such as `/*!80000 LIMIT 1 */`; an optimizer hint `/*+ ... */` is fine);
- a `SELECT ... INTO` (PostgreSQL's new table, MySQL's variables).

On the MySQL flavor this costs the single round trip of every pipeline that queues such a statement after an assertion: queue it before the assertions, or in a pipeline of its own.

A gated statement whose gates are false changes no row, but it is still executed: PostgreSQL fires its `FOR EACH STATEMENT` triggers and unconditional `DO ALSO` rules and takes its table lock. A gated `INSERT ... VALUES` runs as `INSERT ... SELECT`, which MySQL treats as a multi-row insert: under a non-strict `sql_mode` a `NULL` for a `NOT NULL` column stores the column's implicit default with a warning where the plain single-row statement fails (error 1048). Strict mode, the default, gives the same error on both paths.

#### Pipeline Futures, Assertions & Branch Combinators

1. **Future Types**:
   - `*sqlgen.ExecFuture`: returned by `kind: exec` pipeline methods.
     - `.AssertRows(n int64) *ExecFuture`: fails the pipeline with an error matching `sqlgen.ErrAssertionFailed` if rows affected $\ne n$.
     - `.AssertFound() *ExecFuture`: fails the pipeline with an error matching `sqlgen.ErrAssertionFailed` if rows affected $\ne 1$.
     - `.RowsEq(n)`, `.RowsGt(n)`, `.RowsGe(n)`, `.RowsLt(n)`, `.RowsLe(n)`, `.Found()`, `.NotFound()`: returns a `PipelineCond` for `p.If(...)` / `.ElseIf(...)`.
     - The `Rows*` / `AssertRows` family is the same on every future (`ExecFuture`, `RowFuture`, `SliceFuture`): the count is rows affected for an exec statement and rows returned for a query.
     - `.Label(s string)` (every future, chainable): tags the operation; a failed assertion on it reports the label in `AssertionError.Label` and in the message (see *Assertion errors* below).
     - `.Result() (sql.Result, error)` and `.RowsAffected() (int64, error)` (valid after `Flush` / `PipelineTx` completes).
   - `*sqlgen.RowFuture[T]`: returned by `kind: one` pipeline methods.
     - `.AssertFound() *RowFuture[T]`: fails the pipeline with an error matching `sqlgen.ErrAssertionFailed` if no row was found.
     - `.AssertRows(n int64) *RowFuture[T]`: fails the pipeline with an error matching `sqlgen.ErrAssertionFailed` if row count $\ne n$.
     - The row count of a `kind: one` operation is 0 or 1 on every path, whatever its statement matches (the future holds the first row, as `q.<Name>` does): assertions, `Rows*` / `Found` conditions and `AssertionError.Got` see that. To count or require several rows, declare the statement `kind: many`. Conditions on a statement's rows (`conds:`) still require every matched row to satisfy them, and a forwarded value still requires the statement to match exactly one.
     - `.Found()`, `.NotFound()`, `.RowsEq(n)`, `.RowsGt(n)`, `.RowsGe(n)`, `.RowsLt(n)`, `.RowsLe(n)`: returns a `PipelineCond`.
     - `GetAccountWhere(fut).Frozen()` and the other conditions the statement declares in `conds:`: each returns a `PipelineCond` that is true when the row was found and the declared SQL expression is `TRUE` for it, and for every other row the statement matches (see "Conditions on a statement's rows").
     - `.Get() (T, error)` (valid after flush).
   - `*sqlgen.SliceFuture[T]`: returned by `kind: many` pipeline methods.
     - `.AssertRows(n int64) *SliceFuture[T]`, `.AssertFound() *SliceFuture[T]`
     - `.Found()`, `.NotFound()`, `.RowsEq(n)`, `.RowsGt(n)`, `.RowsGe(n)`, `.RowsLt(n)`, `.RowsLe(n)`
     - The conditions the statement declares in `conds:` (`NameWhere(fut).Cond(...)`): true when at least one row was returned and the declared SQL expression is `TRUE` for every row.
     - `.Get() ([]T, error)` (valid after flush; no rows is an empty slice, not an error).
   - Reading any future's result (`Result`, `RowsAffected`, `Get`) before its pipeline has flushed (`Flush`, or the end of `PipelineTx`) returns `sqlgen.ErrFutureNotReady`, never a result that could be mistaken for a real one; after the flush a `*RowFuture` whose statement matched no row returns `sql.ErrNoRows`. **A failed pipeline has no results**: when `Flush` / `PipelineTx` returns an error (a failed assertion, `Abort`, a database error, a build error such as `ErrCollectionTooLarge`, a failed commit), the failing operation's future returns its own error and every other future returns the pipeline's error, also those of the operations that ran before the failure (nothing was committed, unless the error matches `sqlgen.ErrCommitOutcomeUnknown` or `sqlgen.ErrCommittedResultUnreadable`, section 3.3; the single-round-trip paths do not deliver the results of a failed batch); the same on every path. Read what you need for an error message after the failure, in a new query.
   - **A pipeline runs once**: an operation (or `If`, `Abort`) queued on a pipeline that already ran, after its `Flush` or after the `PipelineTx` callback that received it returned, is not executed: its future returns a `*sqlgen.PipelineRanError` (`errors.Is(err, sqlgen.ErrPipelineRan)`, naming the statement and its queue position), so an assertion on it cannot pass unnoticed, and every later `Flush` of that pipeline returns the same error (`Flush` is otherwise idempotent: called again it returns the outcome of the run). Start a new `q.Pipeline(ctx)` for a second batch. A standalone pipeline that is never flushed sends nothing; Go cannot detect that it was dropped, but its futures keep returning `sqlgen.ErrFutureNotReady`, never a result. `PipelineTx` runs the pipeline when its callback returns, so it cannot be forgotten; when the callback returns an error, the futures it queued return that error.
2. **Boolean Combinators & Control Flow**:
   - `condA.And(condB)`, `condA.Or(condB)`, `condA.Not()` combine `PipelineCond` values.
     The operands may come from different futures (`del.NotFound().And(get.Found())`): every leaf is evaluated over its own operation's rows, also on the single-round-trip path, where each earlier operation records its leaf server-side and the latest one combines the records, still in one network round-trip. A leaf over an operation that did not run (its branch was not taken) is false, so `Not` of it is true, identically on both paths.
   - **If chains**: `ch := p.If(cond, func(p *Pipeline) { ... }).ElseIf(cond2, func(p *Pipeline) { ... }).Else(func(p *Pipeline) { ... })` (any number of `ElseIf`, `Else` optional; a nil closure is an arm with no operations). The arms are mutually exclusive and evaluated in order: an arm runs when its own condition holds and no earlier arm's did, the `Else` arm when none did; an `ElseIf` condition matters only when the earlier arms did not run. After a successful flush `ch.Taken(i)` reports whether arm `i` ran: 0 is the `If` arm, 1 the first `ElseIf`, and so on; the `Else` arm is the index after the last `ElseIf` (an index that names no arm panics). Before the flush, after a failed one, and for a chain inside an enclosing arm that did not run (`ch.Skipped()`), `Taken` is false for every arm. The value is a `*sqlgen.IfChain[*Pipeline]`.
   - **Arm handles are scoped**: each closure receives its own `*Pipeline` handle, valid only while the closure runs, and while it runs only that handle can queue. Queuing (or `If`, `Abort`, `Flush`) on the outer handle inside a closure, or on an arm's handle kept after its closure returned, fails the pipeline with `sqlgen.ErrInvalidArgument` naming the statement and its queue position, before anything is sent; so does an `ElseIf` / `Else` that does not directly follow its chain's previous arm (something queued in between, or a second `Else`). Name the parameter like the outer handle (`func(p *Pipeline)`) so the outer one is out of reach.
   - **Conditions come from futures of the same pipeline**: a zero `PipelineCond{}`, a nil future's condition or one over another pipeline's future fails the pipeline with `sqlgen.ErrInvalidArgument` instead of being silently false.
   - **One mechanism for "this operation did not run"**: reading a future whose operation sits in an untaken `If`/`Else` branch returns `sqlgen.ErrBranchNotTaken` (test it with `errors.Is`); there is no separate `Skipped()` on futures. `ch.Skipped()` is about the chain (it is inside an outer untaken branch), which has no error to carry the answer.
   - **Empty `VALUES` operations**: queuing an `INSERT ... VALUES` statement with an empty collection (section 2.3) queues an operation that sends no SQL: its future reports zero rows affected / no rows (a `Found()`/`RowsGt(0)` condition over it is false, `NotFound()` is true; `AssertRows(0)` holds), it is never handed to `pgxwire` / `mysqlwire`, and the other operations of the pipeline still run in one round trip. A pipeline in which an empty operation carries an assertion or a condition runs on the sequential path (counted in `CacheStats.SequentialPipelines`) so that the assertion and condition are evaluated in order; a pipeline made only of empty operations sends nothing at all (an assertion in a `Try` block is the exception: see "Try blocks"). A failing assertion on an empty operation (say `AssertFound()`) outside any `If` arm and `Try` block fails the pipeline with a `*sqlgen.AssertionError` (got 0) before anything is sent, and the operation's own future reports that same error, like the future of any other failing operation; inside an arm or a block it counts only when that part runs, and a block catches it like any assertion.
   - `p.Abort(err)`: when reached inside an active branch, aborts the pipeline, returning `err` from `PipelineTx` / `Flush` (the transaction is rolled back inside `PipelineTx`, `InTx` or a standalone `Pipeline`, never when you began it; see below). Inside a `Try` block it rolls that block back instead.
3. **Assertion errors**: a failed assertion returns a `*sqlgen.AssertionError` (`errors.Is(err, sqlgen.ErrAssertionFailed)` is true; use `errors.As` to read the fields `Statement`, `Package`, `Op`, `Label`, `Want`, `Got`, `GotKnown`). `Statement` is the statement's name as in the YAML and `Package` the name of the generated package that owns it (its `package:` key), so a failure in a pipeline that queues the statements of several packages says which one failed: `Package` and `Statement` together are the machine-readable identity, and the message prints them as `package.Statement`. (`ArgError` has the same pair for the consuming statement and `ProducerPackage` next to `Producer`; `PipelineRanError` and `CollectionTooLargeError` have `Package` too, and every other message that quotes a statement quotes `"package.Statement"`.) Two generated packages with the same `package:` name and a statement of the same name have the same identity in an error; name each package after its module. `Op` says *which* queued operation failed when one pipeline queues the same statement several times: it is the operation's 0-based position in the pipeline's queue (every `p.<Stmt>(...)` call and every `p.Abort` counts, in queue order, inside `If` branches too, taken or not). `Label` is an optional caller tag set with `.Label("...")` on any future (chainable: `p.Reserve(sku, qty).Label("cart line 3").AssertFound()`). The message names the statement, the operation, its label if any and the expected count, for example `sqlgen: pipeline assertion failed on statement "catalog.Reserve", operation 3 ("cart line 3"): expected 1 rows affected, got 0`. `Op` and `Label` are the same on the single-round-trip and the sequential path. On the single-roundtrip wire path the guard's error carries the actual row count too, so `Got` / `GotKnown` and the message are the same on both paths. Only the guard's own, marked error is translated: a genuine database error of one of your statements (an integer overflow, a unique violation, ...) that happens to carry an assertion is returned as that database error, identically on both paths.
4. **Who rolls back**:
   - `PipelineTx(ctx, opts, fn)` and a standalone `q.Pipeline(ctx)` (which runs in its own implicit transaction): a failed assertion, `Abort`, or any other error rolls the transaction back automatically; nothing the pipeline wrote is committed. The exceptions: a `COMMIT` whose outcome is unknown (`sqlgen.ErrCommitOutcomeUnknown`: it may or may not have happened, section 3.3), and, on the single-round-trip path, an error reading a result into Go, or a failure of the server or the connection, after the batch's `COMMIT` succeeded (it wraps `sqlgen.ErrCommittedResultUnreadable`; the writes are committed, see "Failure semantics" above and "Known divergences", row 10).
   - A pipeline in a transaction **`InTx` manages** (`o.Pipeline(ctx).Flush()` in the callback, or on a view of it): `Flush` returns the error and the transaction becomes rollback-only, so `InTx` rolls it back even if the callback handles the error (section 3.3, "A transaction that can only be rolled back"). In a nested transaction only that one is rolled back, to its savepoint.
   - A pipeline on a **user-managed transaction** (`q.WithTx(tx).Pipeline(ctx).Flush()`): the pipeline never rolls the transaction back, and a failed assertion or `Abort` leaves it **usable on both paths** (not inside a `Try` block, where a failure no block catches leaves it rollback-only: see "Try blocks" below). `Flush` returns the error; the writes of the operations *before* the failing one (and everything else done on `tx`) stay in the open transaction; the operations after it never run; the caller then calls `tx.Rollback()` or deliberately `tx.Commit()`. One difference remains, by construction ("Known divergences", row 1): sequentially the failing operation has already run when its assertion is checked in Go, so its own effect (say an update that touched 2 rows where 1 was asserted) also stays; on the single-round-trip path the guard fails that statement on the server, whose effect is therefore discarded. To keep the transaction alive the single-round-trip path takes a `SAVEPOINT` before each guarded operation (inside the same batch, so no extra round-trip on success), releases it at the end of the batch, and on a guard failure rolls back to it, which costs one extra round-trip on that error path only (none on MariaDB and TiDB, where the batch does it itself). A *database* error raised by one of your own statements (a unique violation, a deadlock, ...) is not a guard failure: when it aborted the transaction (section 3.3, "A transaction that can only be rolled back"), sqlgen refuses everything further on it with a `*sqlgen.TxFailedError` until you roll back; otherwise the transaction stays open. `q.WithTx(tx).PipelineTx(...)` is not this case: it is a nested transaction, and a failure of it undoes it alone, unless no savepoint can undo it (section 3.3, "Nested transactions").

#### Try blocks (`Try` / `Else`)

A **Try block** is a part of a pipeline whose writes stand only if all of it succeeds, with an optional alternative that runs only after it was undone:

```go
var reserve *sqlgen.Try[*orders.Pipeline]
err := q.PipelineTx(ctx, nil, func(p *orders.Pipeline) error {
    reserve = p.Try(func(p *orders.Pipeline) {
        catalog.WrapPipeline(p.Runtime()).Reserve(2, "SKU-1").AssertRows(1) // out of stock fails the block
        p.Insert(id, "reserved")
    }).Else(func(p *orders.Pipeline) {
        p.Insert(id, "backordered")
    }).Label("reserve")
    p.If(reserve.Committed(), func(p *orders.Pipeline) { p.QueueShipment(id) })
    return nil
})
// err == nil either way; reserve.Err() is nil, or matches sqlgen.ErrRolledBack
```

- **What a block catches** is what sqlgen itself decides: a failed assertion, a `p.Abort`, and a forwarded value whose producer did not yield exactly one row (`ArgError`). The rest of the body does not run, what it wrote is rolled back, the `Else` runs, and the pipeline goes on. **Every other failure** (an error of the database, a canceled context, a result that cannot be read) fails the pipeline as it would outside a block, and one met inside a body, a panic or a `Goexit` of the goroutine included, leaves the transaction rollback-only, also one you began: roll it back. (What the blocks around it wrote is already undone then, and the database accepts more statements: rollback-only is sqlgen's rule, not the database's. Except on `pgxwire` for a result that cannot be read, which happens once the server ran the whole batch: the blocks' writes are in place, until you roll back in a transaction you began, and committed in a `PipelineTx` or standalone `Pipeline` ("Known divergences", row 10).) A serialization failure or a deadlock is retried by the outermost `InTx` / `PipelineTx` only.
- **`Else`** runs outside the block: its failure is that of what is around the `Try`, the pipeline or an enclosing block. It must directly follow its `Try`, on the same handle, and there is at most one. Closures receive scoped handles, as the arms of an `If` do. `Try` blocks and `If` chains nest freely, up to 64 levels of `Try`, counted with the nested transactions around the pipeline.
- **After a successful run** `t.Err()` is `nil` when the block's writes stand (as far as the pipeline goes), the `*sqlgen.RolledBackError` (`errors.Is(err, sqlgen.ErrRolledBack)`; its `Cause`, reached by `errors.As`, is the `AssertionError`, `ArgError` or your `Abort` error) of the block, or of one around it, that undid them, and `sqlgen.ErrBranchNotTaken` when it did not run. **Every future of a rolled back block**, also of a step that had succeeded or never ran, returns the error of the innermost rolled back block around it, and its `If` chains report `Skipped`. The futures of an `Else` that did not run return `ErrBranchNotTaken`. After a failed run `Err` is the pipeline's error, and a block does not make a failed pipeline have results.
- **Deciding on the outcome in the pipeline**: `t.Committed()` and `t.RolledBack()` are conditions for an `If` queued after the block and its `Else`; both are false for a block that did not run.
- **What a block produced** (a forwarded value, or a condition over one of its operations) can be used inside it, and **after it only in an `If` arm that says it stands**: for a body, a condition that implies `t.Committed()` (`t.Committed()` itself, an `And` with it, the `Else` arm of `t.Committed().Not()`; not `t.RolledBack().Not()`, which also holds for a block that did not run); for an `Else`, one that implies `t.RolledBack()`. The same applies to the outcome of a nested block outside the one around it. The gate must be one `If` arm that implies it by itself: `outer.Committed().And(inner.RolledBack())` is refused, nest two `If`s instead. Values from before a block are usable in its body and its `Else`. A violation fails the pipeline with `sqlgen.ErrInvalidArgument`, naming the block, before anything is sent.
- **How it runs.** Sequentially, each body is a nested transaction (section 3.3): a savepoint sent with its first statement (a body that sends nothing costs nothing), `ROLLBACK TO SAVEPOINT` when it is undone, `RELEASE` as for every nested transaction; one round trip per statement, per `SAVEPOINT` and per rollback: 8 for a `PipelineTx` of three writes, two of them in blocks of which one is rolled back. **On `pgxwire`** (PostgreSQL, CockroachDB, YugabyteDB) the whole pipeline, blocks and `Else`s included, is still **one round trip**, and so are a standalone `Pipeline` and a run in a transaction you began: the batch is cut into segments, each ended by a `Sync`, and the blocks become savepoints the server itself rolls back to after a verdict. A verdict is first recorded in the outcome of the block, then raised on purpose by a trivial `SELECT` next to the operation (behind it for a failed assertion or an `Abort`, ahead of it for an unresolved forwarded value): the rest of the segment is skipped, then a `ROLLBACK TO SAVEPOINT` that exists only on that path undoes the body; a statement behind it checks that a verdict was recorded. Any other error leaves those savepoints missing, or fails that check, so that nothing behind it runs, the `COMMIT` included, as without blocks. What the futures, outcomes and conditions then report is decided from the results exactly as on the sequential path. In a transaction you began, an error of a statement in a body is undone at the database as far as the outermost block around it, as the nested transactions do sequentially, before the pipeline reports it. The savepoints are named `sqlgen_sp_t<n>o`/`b`/`m`/`e` (section 3.3), and the outcomes are recorded in the transaction-local setting `sqlgen.t<n>`. One case differs, as it can only in a batch the server runs on its own: when a statement that raises a verdict, or skips an `Else`, on purpose fails in another way exactly where it was to raise its error (in practice only a `statement_timeout` or a cancellation arriving then), the server recovers from it as from that error and ends where the sequential run does, but the pipeline fails with that error, which in a `PipelineTx` matches `ErrCommittedResultUnreadable`, because the `COMMIT` ran ("Known divergences", row 14). **On `mysqlwire`** (MySQL, MariaDB, TiDB) a `PipelineTx` or standalone `Pipeline` with blocks is still one batch, and uses no stored code. A verdict is recorded, not raised, as it is without blocks: it goes to the state of the innermost block around it (the session variable `@sqlgen_t<n>`), and every statement of the body is gated on that state, so nothing after the verdict runs. When the block ends, a prepared statement rolls back to its savepoint `sqlgen_sp_t<n>b` if a verdict was recorded. The `Else` is gated on the same state. MariaDB and TiDB run all of this in **one round trip**. MySQL refuses to prepare `ROLLBACK TO SAVEPOINT` (error 1295), so on MySQL the end of a block that must be undone stops the batch on purpose: it prepares a text that is not SQL, `sg:<random>:<n>` (short, because the server cuts a translated error message at 512 bytes), and gets error 1064. The driver then sends the `ROLLBACK TO SAVEPOINT` and the rest of the batch. That costs **one more round trip for each block rolled back**: 2 for the example above, against 1 on MariaDB and TiDB. A context that ends between those round trips fails the pipeline with its error, and nothing is committed: the driver rolls the transaction back before it returns, with a timeout of 5 s of its own, since the caller's context has ended: against a slow or hung server the pipeline can return up to 5 s after the caller's deadline. Any other error fails the pipeline as it does without blocks. In a transaction you began, `mysqlwire` runs a pipeline with blocks sequentially (`FallbackTry`); one without blocks is one batch there too. A pipeline with nothing to send (no operation, or only operations without SQL, such as an empty `VALUES`) sends nothing, and is neither counted nor refused; but an assertion on such an operation inside a block is decided only when the block runs, so a pipeline of a generated package with one begins its transaction and is counted and refused like any other with a block. It works in `PipelineTx`, a standalone `Pipeline`, `InTx`, a nested transaction and a transaction you began; a block needs its level of the transaction to itself, so it cannot start while rows are being read or another statement or run is under way there. Do not use the same transaction from another goroutine while such a pipeline runs: a view made meanwhile (`Join`, `WithTx`) belongs to the level of the block under way, so a block that is rolled back undoes its work too. As with nested transactions, use dozens, not thousands, of writing blocks in one transaction.
- **DDL in a block commits the transaction on MySQL, MariaDB and TiDB.** These servers commit implicitly at a statement such as `CREATE`, `ALTER`, `DROP`, `TRUNCATE` or `RENAME` (a `kind: exec` statement may be one), which also discards every savepoint: what the transaction wrote up to there is committed, whatever the blocks and the rest of the pipeline then decide, and no block around it can be undone (a `ROLLBACK TO SAVEPOINT` or `RELEASE` of its savepoint fails with error 1305). This is so on the sequential path and in `mysqlwire`'s batch alike, and sqlgen does not detect it: keep DDL out of pipelines with blocks on these servers.

#### Conditions on a statement's rows (`conds:`)

A pipeline often has to decide on the exact row an earlier statement returned: whether the account it read (and locked) is frozen, whether it covers the amount. A `kind: one` or `kind: many` statement declares such questions in its `conds:` key, in the module's `sqlgen.yaml`, and the generator turns each into a typed method. SQL text lives only in the YAML: no function of `sqlgen` or of a generated package takes SQL text, or `any` for a value.

```yaml
statements:
  - name: GetAccount
    kind: one
    result_type: Account
    sql: |
      SELECT org_id:int64, id:int64, currency:string, balance_cents:int64, status:string
      FROM accounts
      WHERE org_id = :org_id:int64 AND id = :account_id:int64
    conds:
      - name: Frozen
        doc: The account is frozen, so nothing may move in or out of it.
        sql: status = 'frozen'
      - name: CanDebit
        doc: The account is active, held in the currency, and covers the amount.
        sql: status = 'active' AND currency = :currency:string AND balance_cents >= :amount_cents:int64
```

The package gets the type of the statement's conditions, the function that binds it to the future of the statement, and one method per condition. Each method takes the condition's own parameters, typed, and returns a `sqlgen.PipelineCond`:

```go
type GetAccountConds struct{ ... }
func GetAccountWhere(f *sqlgen.RowFuture[Account]) GetAccountConds // a `many` statement: *sqlgen.SliceFuture[T]
func (c GetAccountConds) Frozen() sqlgen.PipelineCond
func (c GetAccountConds) CanDebit(currency string, amountCents int64) sqlgen.PipelineCond
```

```go
err := q.PipelineTx(ctx, nil, func(p *Pipeline) error {
    from := GetAccountWhere(p.GetAccount(orgID, fromID).AssertFound())
    to := GetAccountWhere(p.GetAccount(orgID, toID).AssertFound())
    p.If(from.Frozen().Or(to.Frozen()), func(p *Pipeline) {
        p.Abort(ErrAccountFrozen)
    }).ElseIf(from.CanDebit("EUR", amountCents), func(p *Pipeline) {
        p.DebitAccount(amountCents, orgID, fromID).AssertRows(1)
        p.CreditAccount(amountCents, orgID, toID).AssertRows(1)
    })
    return nil
}, sqlgen.WithTxRetry(sqlgen.DefaultRetryPolicy()))
```

A condition combines with `And`, `Or` and `Not` and feeds `If` / `ElseIf` like `Found()` and `RowsEq(n)`, also together with the conditions of other futures. Passing the wrong number or type of arguments does not compile.

**What a condition says.** The server decides it on the rows the statement returned, in the same round trip as the statement, identically on the sequential path, `pgxwire` and `mysqlwire`.
- `kind: one`: true when the row was returned and the expression is `TRUE` for it and for every other row the statement matches.
- `kind: many`: true when at least one row was returned and the expression is `TRUE` for every row.
- `NULL` counts as false. An operation that never ran (its arm was not taken) is false, so its `Not` is true.
- The expression is added to the statement's select list as one more column, `CASE WHEN (<expression>) THEN 1 ELSE 0 END`, that no row, no `SelectCols` projection and no forwarded value carries. Its parameters are bound, never spliced into the SQL: placeholders on the sequential path and on `pgxwire`, literals written by the same rules as the statement's own arguments on `mysqlwire` ("Argument literals"). The SQL is a constant of the generated code: a call builds no string for it.

**Scope.** A condition is evaluated in the scope of the statement's output column list, as if it were one more output column: the statement's tables, its columns and, in a grouped or aggregate `SELECT`, its aggregates. It does not see:
- the statement's own parameters, even by name (it is decided on rows that are already returned, whatever the arguments were; give the condition a parameter of its own);
- the output aliases of the select list: write the expression the alias stands for (`SUM(qty) > :min_qty:int64`, not `total > ...`, for `SUM(qty) AS total`);
- the columns of an optional `{?Name: ...}` block, which may be off.

**Grammar.** `conds:` is a list of entries with these keys (strict YAML: any other key is an error):

| Key | Meaning |
| :--- | :--- |
| `name` | Required. An exported Go identifier, unique in the statement, and none of `And`, `Or`, `Not`, `Found`, `NotFound`, `RowsEq`, `RowsGt`, `RowsGe`, `RowsLt`, `RowsLe`, `AssertRows`, `AssertFound`, `Label`, `Get`, `Arg`, `Result` (the names of the futures and of a `PipelineCond`). It is the method's name. |
| `doc` | Optional free text: the Go doc comment of the method. The method's comment also quotes the SQL. |
| `sql` | Required. One boolean expression. |

The `sql` is one expression with these rules:
- Its parameters are its own, written like any other: `:currency:string` at the first use, `:currency` after. Only plain scalar types are accepted: no slice, tuple, `Arg[T]` (a value forwarded from another operation is not supported in a condition: pass a plain value), `sqlgen.Query`, `sqlgen.Order` / `sqlgen.Seek` or optional block. The method takes one parameter per distinct name, in order of first use.
- No `;`, no comment (describe the condition in `doc:`), parentheses and quotes balanced. At the top level: no comma, no `SELECT`, `UNION`, `INTERSECT`, `EXCEPT`, `ORDER`, `GROUP`, `HAVING`, `LIMIT`, `OFFSET`, `RETURNING`, `WINDOW`, `VALUES`, `INTO`, `FOR` or `FROM` (a subquery goes in parentheses; `IS DISTINCT FROM` and `WITHIN GROUP` are fine; a column with one of these names is written quoted or qualified), and not a lone number or string.
- An aggregate (`COUNT`, `SUM`, `MAX`, ...) only on a statement that aggregates (its select list calls one, or it has `GROUP BY` / `HAVING`): on any other statement the added column would collapse the rows the statement returns into one. A subquery in parentheses and a window function (`OVER`) are fine anywhere.
- No `?` outside quotes on MySQL, MariaDB and SQLite, no `$N` and (SQLite) no `@name` or `$name`: values are written `:name:type`. A `$` is accepted only in a PostgreSQL dollar-quoted string. A PostgreSQL `jsonb` operator spelled `?` is fine: the generator marks where each argument goes, and the runtime never searches the text for `?`.
- The statement has an output column list to add the column to: a `SELECT` that is neither `DISTINCT` nor a `UNION` / `INTERSECT` / `EXCEPT`, or a `RETURNING` clause. `exec` and `subquery` statements declare none.

Every violation is a generate-time error at the configuration line of the condition's key (section 1, "Errors") that names the statement and the condition, for example `sqlgen.yaml:14: statement GetAccount: cond "CanDebit": it uses :org_id, a parameter of the statement; a condition cannot (...)` or `statement GetAccount: cond "Late": it names the output alias "total" of Total: write the expression it stands for (SUM(balance_cents))`. A name that is not exported, reserved or declared twice, a statement that is not `one` / `many`, and a result type spelled `<Stmt>Conds` or `<Stmt>Where` (the generated names) are errors too.

**One statement's conditions, another statement's future.** `GetAccountWhere(f)` takes a `*sqlgen.RowFuture[Account]`, so the future of a statement with another row type does not compile there. Two statements that share a `result_type` have the same future type: a condition applied to the future of the other statement fails the pipeline with `sqlgen.ErrInvalidArgument`, which names both `package.Statement`s, before anything is sent.

**Choosing between a condition and the statement's own `WHERE`.** When the guard can be part of the statement, put it in the statement's own `WHERE` clause and branch on `RowsEq(1)` or `Found()` of that statement: there is no extra read and no extra surface. Declare a condition when the decision is about the exact row an earlier statement returned (and possibly locked), or about the row a write returned with `RETURNING`.

**Verifying.** `sqlgen-verify` prepares every condition as a variant of its statement (`cond <Name>`), so a wrong column or a non-boolean expression (on engines that reject it) is reported with the file and the statement.

**`mysqlwire`.** A condition over a `RETURNING` statement, or over a statement that is not a `SELECT`, would run the write twice on the single-round-trip path: such a pipeline runs sequentially (`FallbackStatement`, see "Falling back"). Over a `SELECT` the statement still runs once (see "Differences from the PostgreSQL path").

#### Forwarding values between operations (`Arg[T]`)

A later operation of a pipeline can use, as an argument, a value an earlier operation produces on the server: the id an `INSERT ... RETURNING` generated, a `COUNT(*)`, a MySQL `AUTO_INCREMENT` id. The whole pipeline still travels in **one network round trip** on `pgxwire` and `mysqlwire` (the value never comes back to Go in between; on `pgxwire` the first pipeline with a new consumer statement shape costs one more, which describes it: see "Server-typed placeholders"), and runs identically on the sequential path. A parameter opts in with the type `Arg[T]`:

```yaml
package: store
dialect: postgres
statements:
  - name: InsertOrder
    kind: one
    sql: INSERT INTO orders (customer_id, total) VALUES (:customer_id:int64, :total:int64) RETURNING id:int64

  - name: InsertOrderLine
    kind: exec
    sql: INSERT INTO order_lines (order_id, sku, qty) VALUES (:order_id:Arg[int64], :sku:string, :qty:int32)

  - name: InsertOrderPlain       # MySQL / MariaDB / TiDB / SQLite: an AUTO_INCREMENT id instead of RETURNING
    kind: exec
    sql: INSERT INTO orders (customer_id, total) VALUES (:customer_id:int64, :total:int64)
```

```go
err := q.PipelineTx(ctx, nil, func(p *store.Pipeline) error {
    order := p.InsertOrder(cust, total)                  // *sqlgen.RowFuture[int64]
    p.InsertOrderLine(order.Arg(), "sku-1", 2).AssertRows(1)
    p.InsertOrderLine(order.Arg(), "sku-2", 1).AssertRows(1)
    p.InsertOrderLine(sqlgen.Val(existingOrderID), "sku-3", 1) // a plain value
    // MySQL family: id := p.InsertOrderPlain(cust, total).LastInsertIDArg()
    return nil
})
```

**What is generated.** Only the statement's **Pipeline** method changes: `func (pl *Pipeline) InsertOrderLine(orderID sqlgen.Arg[int64], sku string, qty int32) *sqlgen.ExecFuture`. The `*Queries` method and `<Name>Query` keep the plain type (`q.InsertOrderLine(ctx, orderID int64, ...)`): there is nothing to forward outside a pipeline. With `args: struct` the Pipeline method takes `<Name>PipelineParams`, which is `<Name>Params` with `sqlgen.Arg[T]` fields for the `Arg` parameters. An `Arg[T]` used only inside an optional block travels in its option: `Name(v T)`, or `NameArg(v sqlgen.Arg[T])` which only `Pipeline` methods accept (`<Stmt>PipelineOption`). A `sqlgen.Arg[T]` is **unset** (its zero value) or one of:
- `sqlgen.Val(v)`: a value, the zero value of `T` included (no allocation beyond the usual boxing); a nil pointer is SQL `NULL`;
- `sqlgen.Null[T]()`: SQL `NULL` for a nullable parameter, one declared `Arg[*T]`. It is a `sqlgen.Arg[*T]`, so it does not compile for a parameter declared `Arg[T]` with a non-pointer `T`;
- `fut.Arg()` on a `*sqlgen.RowFuture[T]` of a statement with exactly **one output column** (`RETURNING id:int64`, `SELECT COUNT(*) AS n:int64`): that column's value (calling it twice returns the same value; a statement with several columns fails the pipeline with `sqlgen.ErrInvalidArgument`);
- `fut.LastInsertIDArg()` on a `*sqlgen.ExecFuture` (MySQL, MariaDB, TiDB, SQLite): the `AUTO_INCREMENT` id the `INSERT` generated, as an `Arg[int64]`. The `$N` dialect has none (use `RETURNING` and `Arg()`); queuing it there fails the pipeline with `sqlgen.ErrInvalidArgument`.

Unset is not a value and not `NULL`. Queuing an unset `Arg` (a field left out of `<Name>PipelineParams`, the `.Arg()` of a nil future, a `<Name>Arg` option given the zero value) fails the pipeline with `sqlgen.ErrInvalidArgument` naming the statement and the parameter: nothing of the pipeline is sent. It does so wherever the operation is queued, in an `If` arm that would not be taken too, and for an empty `VALUES` operation, which binds nothing.

The runtime tells a forwarded value from a plain one itself: there is nothing to call. The producer's type must be the consumer's `T`: the compiler checks it.

**Semantics** (the same on the sequential and on both single-round-trip paths, asserted by a differential test on every engine):

| Situation | Result |
| :--- | :--- |
| The producer returned exactly one row (`Arg`) / affected exactly one row and generated an id (`LastInsertIDArg`) | the consumer runs with that value; a SQL `NULL` forwards as `NULL` (representable when `T` is a pointer or `sql.Null*`) |
| The producer returned 0 rows or more than one; an `INSERT IGNORE` that inserted nothing; a multi-row `INSERT` (`LastInsertIDArg`) | the consumer fails, when (and only when) it would run, with a `*sqlgen.ArgError` (`errors.Is(err, sqlgen.ErrArgUnresolved)`): `Statement`, `Op`, `Label` name the consumer as in an `AssertionError`, `Producer`, `ProducerOp`, `ProducerLabel` the producer, `Got` its row count. The pipeline fails and rolls back like a failed assertion; with several unresolved values the first in argument order is reported |
| The consumer sits in an `If` branch that is not taken | silent, as for any skipped operation. To skip instead of failing, branch on the producer: `p.If(order.Found(), func(p *Pipeline) { p.InsertOrderLine(order.Arg(), ...) })` |
| The producer has an assertion (`AssertFound()`) | the assertion fails first, at the producer; with `AssertFound()` and a statement that matches at most one row the value is always resolved when the consumer runs |
| The consumer is queued outside the `If` arm its producer is in (or in another arm of the chain) | build error before anything is sent (`sqlgen.ErrInvalidArgument`, naming the consumer and the parameter): the consumer must be in the producer's branch or in one nested in it, so "the producer did not run" cannot happen |
| A value from another pipeline (an earlier `Pipeline`, `Flush`, or a `PipelineTx` attempt captured in a closure) | build error (`sqlgen.ErrInvalidArgument`, naming the consumer and the parameter); a retried `PipelineTx` closure creates new futures and values |
| The `Arg` is unset | build error (`sqlgen.ErrInvalidArgument`, naming the consumer and the parameter), as above |
| A pipeline in a transaction you began (`q.WithTx(tx).Pipeline(ctx)`) | an unresolved value leaves the transaction usable, on every path (the consumer did not run) |
| A pipeline flushed in a transaction `InTx` manages | an unresolved value, like any failure, makes the transaction rollback-only (section 3.3) |
| An empty `VALUES` operation (section 3.4, "Empty `VALUES` operations") as the producer of `LastInsertIDArg` | unresolved (no id); such a pipeline runs on the sequential path |

**Checked when the code is generated.** `Arg[T]` takes a scalar `T` (any type a scalar parameter takes, `[]byte` included; not a slice, tuple, `sqlgen.*` directive or another `Arg`), in a statement that has a Pipeline method (not `kind: subquery`); a parameter is `Arg` at every occurrence or at none. No cast is needed in the SQL on any dialect: on the `$N` dialect a forwarded value reaches the statement as text and is cast to the type the server gives its parameter (see "Server-typed placeholders" above).

**How it runs.**
- Sequential path: the producer runs first and its value is bound to the consumer's statement (the same SQL text and prepared statement as a call with a plain value). A `kind: one` producer whose value is forwarded reads past its first row, so that "more than one row" is detected as on the wire paths (`ArgError.Got` is the number of rows matched).
- `pgxwire` (PostgreSQL, CockroachDB, YugabyteDB): the producer's statement records `'v' || value::text` (or a marker for "not exactly one row") with the transaction-local `set_config('sqlgen.v<ID>', ..., true)`, in the same CTE shape as the assertion guards; the consumer is preceded, in the same batch, by a one-row check statement that fails with a marked error when its branch gates are open and a value is unresolved (translated to the `*sqlgen.ArgError`), and its slot reads `current_setting('sqlgen.v<ID>')`, cast to the parameter's server type (described once per statement shape; see "Server-typed placeholders"), instead of a `$N` placeholder. Inside your transaction the check runs after the operation's savepoint, so a failure leaves the transaction usable (one extra round trip, error path only).
- `mysqlwire` (MySQL, MariaDB, TiDB): a `SELECT` producer assigns `@sqlgen_v<ID>` while its rows are returned (`SELECT _sqlgen_op.*, (@sqlgen_v<ID>:=_sqlgen_op.col) FROM (<select>) AS _sqlgen_op`; the extra column is hidden), a MariaDB `INSERT ... RETURNING` producer adds the assignment to its `RETURNING` list, a `LastInsertIDArg` producer is preceded by `SET @sqlgen_lid=LAST_INSERT_ID();DO LAST_INSERT_ID(IF(@sqlgen_lid<>0,<max int64>,@sqlgen_lid))` (TiDB ignores 0, and evaluates the call inside an `IF` whatever the condition) and followed by `SET @sqlgen_v<ID>=IF(LAST_INSERT_ID()=<max int64>,0,LAST_INSERT_ID())` and `DO LAST_INSERT_ID(IF(LAST_INSERT_ID()=<max int64>,@sqlgen_lid,LAST_INSERT_ID()))`; the consumer is preceded by `SET @sqlgen_f=IF(... NOT <resolved> ...)` (a failure gate like an assertion's, nothing of the consumer runs) and reads the variable where the literal would be.

**Caveats** (each pinned by a test):
- MySQL deprecates assigning a user variable inside an expression (warning 1287, still accepted by 8.4 and 9.7; MariaDB does not warn). The connector's capability probe checks it, and `DO LAST_INSERT_ID(LAST_INSERT_ID())` (which leaves the value alone), once per connector: a server that refuses either keeps the pipelines that forward values on the sequential path (`SequentialPipelines`); every other pipeline is unaffected.
- `LastInsertIDArg` forwards an id the `INSERT` **generated**. When the `INSERT` sets the `AUTO_INCREMENT` column itself, the sequential path forwards that explicit value (go-sql-driver reports it as the last insert id) while the single-round-trip path reports `ErrArgUnresolved` (the server's `LAST_INSERT_ID()` does not change): you know the value then, pass it with `sqlgen.Val`.
- MariaDB ignores the `ORDER BY` of a derived table without `LIMIT`: when a `SELECT` producer returns several rows (a failure for its consumers), which one its own `Get()` reports can differ between the paths. The forwarded value, which needs exactly one row, cannot.
- PostgreSQL family: the forwarded text is cast back in the same session, so `DateStyle`, `IntervalStyle` and `TimeZone` round-trip; a `float` keeps every digit (a batch that returns rows does not run under an `extra_float_digits` that rounds, "Results and session settings"). CockroachDB: a `timestamp` / `timestamptz` of `infinity` / `-infinity` fails to forward under a non-UTC `TimeZone` (a bounds error, not a wrong value).
- MySQL family: the value travels in a session variable, which keeps the column's collation with implicit coercibility (a literal is coercible), so a comparison with a column of another collation of the same character set can fail with error 1267 where the literal would not; a `TIMESTAMP` in the hour a DST `time_zone` repeats loses which of the two instants it was (the sequential path loses it too when the driver's `loc` is that zone).
- Not in this version: forwarding one column of a multi-column row (a `ColArg` taking the column and a getter) and an exec's affected-row count (`RowsAffectedArg`); select a single column, or use a condition (`If`) on the row count.

#### Several generated packages in one pipeline (`WrapPipeline`)

Independently generated packages (each with its own `sqlgen.yaml`, generated at different times) can share **one** pipeline and so one transaction and, with `pgxwire` / `mysqlwire`, one round trip. Every generated package has:

```go
func WrapPipeline(p *sqlgen.Pipeline) *Pipeline     // this package's view of another package's pipeline
func (pl *Pipeline) Runtime() *sqlgen.Pipeline      // the pipeline to hand to another package's WrapPipeline
```

A view queues this package's typed operations on the pipeline it wraps, in queue order, with every pipeline rule: futures, `Arg[T]` forwarding between packages, assertions, `If` / `ElseIf` / `Else` (wrap the arm's handle to queue another package's operations in that arm), `Abort`, the check that a value is not forwarded from another pipeline, and `ErrPipelineRan` after the pipeline ran.

**The shared handle.** `sqlgen.Pipeline` is the one pipeline handle every package agrees on, so code that belongs to none of them (an application layer composing several modules' steps, or a module's own multi-statement step) holds a `*sqlgen.Pipeline` and needs no generated type: it has `If(cond, fn func(*sqlgen.Pipeline)) *sqlgen.IfChain[*sqlgen.Pipeline]` (with `ElseIf`, `Else`, `Taken`, `Skipped`), `Try(fn func(*sqlgen.Pipeline)) *sqlgen.Try[*sqlgen.Pipeline]` and `Abort(err)`, with the rules of the typed ones, and the arm's closure receives a `*sqlgen.Pipeline` again. The generated `Pipeline.If` stays for code written against one package: its arms receive that package's typed `Pipeline`, so the arm calls the package's statements directly.

| You are writing | Hold | Branch with |
| :--- | :--- | :--- |
| statements of one package (a module's own queries, a single-package program) | the generated `*Pipeline` | `pl.If(cond, func(pl *Pipeline) {...})` |
| a step that other packages' steps run beside (an orchestrator, a module's step taking the pipeline as an argument) | `*sqlgen.Pipeline` | `p.If(cond, func(p *sqlgen.Pipeline) {...})`, with `pkg.WrapPipeline(p)` to queue a package's statements |

The two spellings are one chain: the same misuse is refused with the same errors (a closed arm's handle, the outer handle while an arm runs, a condition of another pipeline, a statement of another engine), whichever you use, and a condition made by one package's future works on the other's `If`. The shared handle cannot flush: whoever made the pipeline (`PipelineTx`, or the `Pipeline` whose `Runtime()` it is) runs it. A nil or zero `*sqlgen.Pipeline` panics on `If`, `Try` and `Abort`, as `WrapPipeline` does. The view has no database, transaction or cache of its own: the package that made the pipeline owns them, its `PipelineTx` (or `Flush`) runs everything, and the view's `Flush` returns `sqlgen.ErrInvalidArgument`. An operation of a package generated for another engine than the pipeline's (a `mysql` package on a `sqlite` pipeline) fails the pipeline with `sqlgen.ErrInvalidArgument` before anything is sent.

Two packages, `catalog` and `orders`, generated separately for `postgres`:

```yaml
# catalog/sqlgen.yaml
package: catalog
dialect: postgres
statements:
  - name: InStock
    kind: subquery
    sql: SELECT sku FROM products WHERE stock >= :min:int64
  - name: Reserve
    kind: exec
    sql: UPDATE products SET stock = stock - :qty:int64 WHERE sku = :sku:string AND stock >= :qty:int64
```

```yaml
# orders/sqlgen.yaml
package: orders
dialect: postgres
statements:
  - name: OpenLinesFor
    kind: many
    sql: SELECT order_id:int64, sku:string, qty:int64 FROM order_lines WHERE sku IN (:skus:sqlgen.Query) ORDER BY order_id, sku
  - name: CreateOrder
    kind: one
    sql: INSERT INTO orders (buyer) VALUES (:buyer:int64) RETURNING id:int64
  - name: AddLine
    kind: exec
    sql: INSERT INTO order_lines (order_id, sku, qty) VALUES (:order_id:Arg[int64], :sku:string, :qty:int64)
```

```go
ordersQ := orders.New(db)

// orders composes catalog's query into its own statement.
lines, err := ordersQ.OpenLinesFor(ctx, catalog.InStockQuery(1))

// One transaction (and, with pgxwire, one round trip) across both packages.
err = ordersQ.PipelineTx(ctx, nil, func(p *orders.Pipeline) error {
    reserved := catalog.WrapPipeline(p.Runtime()).Reserve(2, "SKU-1")
    p.If(reserved.Found(), func(p *orders.Pipeline) {
        order := p.CreateOrder(buyerID).AssertFound()
        p.AddLine(order.Arg(), "SKU-1", 2).AssertRows(1)
    }).Else(func(p *orders.Pipeline) {
        p.Abort(ErrOutOfStock)
    })
    return nil
})
```

The same transaction written as a step of an application layer that holds only the shared handle (`orders.WrapPipeline` and `catalog.WrapPipeline` queue each package's statements; the arm's closure receives the shared handle again):

```go
func PlaceOrder(p *sqlgen.Pipeline, buyerID int64) {
    reserved := catalog.WrapPipeline(p).Reserve(2, "SKU-1")
    p.If(reserved.Found(), func(p *sqlgen.Pipeline) {
        o := orders.WrapPipeline(p)
        order := o.CreateOrder(buyerID).AssertFound()
        o.AddLine(order.Arg(), "SKU-1", 2).AssertRows(1)
    }).Else(func(p *sqlgen.Pipeline) { p.Abort(ErrOutOfStock) })
}

err = ordersQ.PipelineTx(ctx, nil, func(pl *orders.Pipeline) error { PlaceOrder(pl.Runtime(), buyerID); return nil })
```

**Cache identity.** Every generated statement gets a process-wide id when its package is initialised (a call in the generated file), and the cache keys and the shape tags of composed queries are built from it. Statements of different packages therefore never share a cache entry, even when they have the same name, position and parameters. An operation queued on a view is cached in the owner's statement cache under that same exact key. It does not use the prepared-statement fast slot of its own package, which belongs to another cache. A statement whose key cannot be packed exactly is looked up by its rendered SQL: one that composes a query that itself composes queries, a shape too large to pack, or more than 32767 registered statements in one process (16383 for a composed query's tag). `CacheStats.SQLKeyed` counts these lookups. No hash is ever treated as an identity.

**Module boundaries.** A generated package exports every statement in its YAML. To expose only some, generate the package under `internal/` (for example `catalog/internal/catalogdb`), and export from the module's public package only the constructors and functions you choose: functions returning `sqlgen.Query` for composition, and functions that take a `*sqlgen.Pipeline` and queue operations on `catalogdb.WrapPipeline(p)`. Go's `internal/` rule then keeps the other statements private to the module.

**Generator versions.** Generated code carries a version guard on the plumbing package `genrt`, so a package generated for a different runtime contract fails to compile (an older one does not compile either). Regenerate every package with the sqlgen version that matches the `github.com/CAFxX/sqlgen` module you require.

---

### 3.5. Cache Tuning & Observability (`StmtCache`)

`sqlgen` includes a 16-shard, Two-Tier W-TinyLFU + Segmented LRU (`StmtCache`) that caches rendered SQL strings in Tier 1 (bounded by both variant count and byte budget) and only promotes recurring heavy-hitter shapes to Tier-2 database prepared statements (`*sql.Stmt`, or, on a `pgxwire` pool, statements the driver prepares in-band; there Tier 1 also counts the texts rendered for pipeline batches, section 3.4).

| Option | Default | Description |
| :--- | :--- | :--- |
| `sqlgen.WithMaxPreparedStmts(n)` | `256` (`16`/shard) | Maximum Tier-2 `*sql.Stmt` handles across all 16 shards, or, on a `pgxwire` pool, statements prepared per connection (`n <= 0` is ignored; to switch prepared statements off use `sqlgen.WithPrepared(false)`). |
| `sqlgen.WithPrepared(enabled)` | `true` | `false`: this `DB` or `Queries` never prepares statements, whatever a view asks for. |
| `sqlgen.WithMaxSQLVariants(n)` | `4096` (`256`/shard) | Maximum Tier-1 rendered SQL strings cached across all 16 shards (`0` disables Tier 1+2). |
| `sqlgen.WithMaxBatchParams(params)` | `16384` | Maximum parameters per batch chunk. It is always clamped to the wire limit of the placeholder style: `65535` for `$N` (PostgreSQL, CockroachDB) and `32766` for `?` (SQLite, MySQL, MariaDB: the SQLite-safe value, below MySQL's own 65535, because the runtime only knows the placeholder style). With the default the limit never binds. |

The Tier-1 byte budget (16 MiB, 1 MiB per shard) and the promotion threshold (a Tier-1 variant, or a recurring batch size, is promoted to a Tier-2 `*sql.Stmt` once its frequency sketch reaches `2`) are fixed. On a `pgxwire` or `mysqlwire` pool no `*sql.Stmt` is made: a promoted statement is prepared on each connection that runs it (on `pgxwire` in the write that runs it; section 3.4, "Prepared statements on `pgxwire`" and "on `mysqlwire`"), `WithMaxPreparedStmts` bounds each connection's prepared statements, `ActivePrepared` counts the statements found hot, not handles, and `InbandPrepares` counts the prepares; the rest of this paragraph is about other drivers. A statement is prepared on the pool (`db.PrepareContext`), which inside a transaction takes a second connection. On a pool with a limit (`db.SetMaxOpenConns(n)`) nothing waits for that connection, which maybe only the transaction itself can free: in any transaction, yours or one sqlgen begins, the statement runs as text and is prepared in the background (at most 16 prepares at a time, each given 5 s; `Close` cancels and awaits them), and the calls after that find it prepared. On a pool of one connection the statements of a transaction always run as text. `q.WithPrepared(false)` returns a view of `q` that never prepares (statements always go through `db.QueryContext` / `ExecContext`); `WithPrepared(true)` turns it back on.

Every `New` creates its own cache. The views of a `*Queries` (`q.WithTx(tx)`, `q.WithPrepared(...)`, the `*Queries` an `InTx` callback receives) share the cache of `q`, so make one `*Queries` per `*sql.DB` and derive the views from it.

**Schema changes under a running process.** A statement that fails because its prepared statement or cached plan went stale (PostgreSQL's `cached plan must not change result type`, SQLSTATE 0A000, or a vanished prepared statement, 26000) is evicted from the cache, with the cached parameter types, and the next call prepares it anew. The failed call itself is run again, once, only when the error proves that nothing of it ran: it names the PostgreSQL routine that rejects a statement while looking it up (`RevalidateCachedQuery`, `FetchPreparedStatement`, `exec_bind_message`) and has no context. Outside a transaction you then see nothing; in `InTx` with `WithTxRetry` it is another attempt; in a transaction you began the error is returned. Without that proof (CockroachDB, whose errors do not name the check, or a proxy that drops these fields) the error is returned once: a procedure that had already committed must not run twice. A standalone sequential `Flush` also returns it once.

Inspect live cache telemetry at any time via `stats := q.CacheStats()`:
- `stats.PreparedHits`: Tier-2 `*sql.Stmt` cache hits.
- `stats.PartialHits`: Tier-1 SQL string cache hits (0 SQL formatting overhead).
- `stats.Misses`: Cold cache misses.
- `stats.Promotions`: Number of variants promoted from Tier 1 to Tier 2 `*sql.Stmt`.
- `stats.Demotions`: Number of Tier-2 `*sql.Stmt` handles demoted back to Tier 1.
- `stats.Evictions`: Number of Tier-1 SQL strings evicted.
- `stats.Invalidations`: Stale statements evicted after a schema change (above).
- `stats.RejectedAdmits`: Tier-1 admissions refused by the TinyLFU admission filter.
- `stats.ActivePrepared`: Current Tier-2 `*sql.Stmt` count.
- `stats.ActivePartial`: Current Tier-1 SQL string count.
- `stats.PartialBytes`: Exact byte sum of all Tier-1 SQL strings currently in cache.
- `stats.WirePipelines`: Pipeline flushes (one per `Pipeline.Flush`, one per `PipelineTx` attempt) that ran in a single network round-trip through a `wire.Pipeliner` / `wire.TxPipeliner` connection (see section 3.4).
- `stats.SequentialPipelines`: Pipeline flushes that executed one statement at a time (the portable fallback). A flush that fails while being built, or that queued nothing, counts as neither.
- `stats.FallbackReasons`: `SequentialPipelines` by `sqlgen.FallbackReason` (`stats.FallbackReasons[sqlgen.FallbackPacketSize]`); the entries add up to `SequentialPipelines`. A flush refused by `sqlgen.WireRequired` is in none of them.
- `stats.InbandPrepares`: statements a driver that prepares in-band (`pgxwire`, `mysqlwire`) prepared on a connection, confirmed by the server: once per statement per connection that runs it, and again after the connection let it go, the server lost it or a schema change made it stale (section 3.4, "Prepared statements on `pgxwire`" and "on `mysqlwire`"). 0 on other drivers, and on a `pgxwire` pool whose `DefaultQueryExecMode` is not `QueryExecModeCacheStatement`.
- `stats.WireDescribes`: single-round-trip flushes that first described the parameter types of statement shapes they had not seen (forwarded values, gated multi-row `INSERT`s, numbers whose meaning depends on their placeholder's type; section 3.4, "Server-typed placeholders"): each cost one extra round trip (two the first time the connector meets a user-defined type). A warm pipeline never describes.

**Observing what ran.** `sqlgen.WithObserver(fn)` (an option of `Open` and `New`) hands `fn` a `*sqlgen.Trace` for every unit of work once it ended, and `sqlgen.TraceTo(w)` is an `fn` that prints them (`Trace.String`, as in the README):

| Unit (`Trace.Kind`) | One trace per | It holds |
| :--- | :--- | :--- |
| `TraceCall` | call of a generated method outside a pipeline (`Name` is `pkg.Method`) | its statement; one per chunk of a chunked statement, one per batch of a stream |
| `TracePipeline` | flushed pipeline (`Flush`, `DB.Pipeline`, `Tx.Run`) | one entry per queued operation, in order |
| `TracePipelineTx` | attempt of a `PipelineTx` (`Attempt` counts from 1) | the same, plus the transaction's outcome |
| `TraceInTx` | attempt of an `InTx` transaction (`DB.InTx`, generated `InTx`) | the units run in it, in `Units` (they are not reported on their own), and the outcome |

- **Rendering.** `Trace.String` (and so `TraceTo`) writes the unit as the SQL script that was sent, annotated with block comments, never shortened, so that it reads as SQL. A comment heads the unit: its kind and name, `one batch` or `sequential (reason)`, the statement count, the network turns when counted, the transaction's outcome, the duration, the error. A transaction of the unit's own shows as `BEGIN;` and `COMMIT;` (`ROLLBACK;`, or `COMMIT; /* outcome unknown */`) at the unit's indentation; below it, indented, each statement follows a comment with its method and what is known of it (`Try > ElseIf`, `skipped`, `1 row`, `prepared`, `rolled back`, `error: ...`), then its full text ended with `;` (on a line of its own when the last line holds a `--` or `#` that would hide it), and, with `WithObservedArgs`, a comment `/* args: $1=5, $2="x" */` (`$n` is the n-th argument, whatever the engine's placeholder; a `[]byte` shows as its size). A statement that did not run (`Skipped`) is written like any other when it was sent: in one batch (pgxwire, mysqlwire) every statement is sent and the server runs the ones whose gate is closed as no-ops, so its comment says `skipped (gate false)` (the text is the statement's own, so on MySQL, which gates a statement with session variables around its text, the gate is not in it). One that was never sent, on the sequential path (SQLite, `WireOff`, a fallback), which skips before it sends, shows as its comment only, `skipped, not sent`; so does a statement that failed before it was sent (`not sent, error: ...`). The units of an `InTx` transaction are indented below it. The text of a statement is the only thing not in a comment, and is not altered but for the white space around it, its line ends (all `\n`) and the indentation of its lines (not meant for a multi-line string literal); anything else in a comment (names, errors, arguments) is put on one line and has `*/` and `/*` written `* /` and `/ *`, so that none can end or open one (PostgreSQL nests them). A trace that holds more than `MaxTraceEntries` ends with `/* ... N more */`. The savepoints of a `Try` or of a nested `InTx` are not statements the trace records: the `Try` shows as the branch of its statements.
- **Statements.** `TraceStatement.SQL` is the text as sent, after rendering (optional blocks, slices, sort, cursors) and, on the single round trip, in the form the batch carries (a guarded statement's `WITH _sqlgen_op AS (...)`), except on `mysqlwire`, whose batch carries the arguments inlined as literals: there it is the statement with its placeholders, without the gate of its `If` arm. `Name` is the generated method. `Prepared` says it ran as a prepared statement (a cached `*sql.Stmt`, a named statement of `pgxwire`'s batch, or the in-band hint the runtime gave the driver). `Skipped` marks an operation a condition, an assertion, a rolled back `Try` block or an error before it kept from running; `Branch` says where it sits in the pipeline (`Try`, `Try Else`, `If`, `ElseIf`, `Else`, outermost first, joined by ` > `: `Try > ElseIf`), so that of the arms of a chain the ones that ran are the statements not skipped; `RolledBack` marks a statement that ran in a `Try` block that was then undone, its `Err` the failure the block caught; `Rows` is what it affected or returned (`-1` unknown, as for every statement of a single round trip that failed: the batch's error is the trace's), `Err` its error. A statement that went stale under a schema change and was sent again shows twice in a call's trace.
- **Path and turns.** `Wire` is set when the statements went in one batch of `pgxwire` or `mysqlwire`; otherwise `Fallback` says why a pipeline ran one statement at a time (the `CacheStats.FallbackReasons` index). `Turns` is the number of network turns the unit took (the client wrote, then the server answered), counted by connections that implement `wire.TurnCounting` (`pgxwire`; `-1` elsewhere: `mysqlwire`, SQLite, plain drivers). A unit that had to open a connection counts its startup too. An `InTx` trace counts its own `BEGIN` and `COMMIT` (or `ROLLBACK`) and the turns of its units.
- **Transactions.** `Tx` is the outcome of the transaction the unit began: `TxCommitted`, `TxRolledBack`, or `TxUnknown` when the `COMMIT` outcome is unknown (`ErrCommitOutcomeUnknown`); `TxNone` for a unit that began none (a call, a pipeline in your transaction). A standalone pipeline runs in a transaction of its own, so it reports one. A nested `InTx` is a savepoint of its parent: its units are in the parent's trace.
- **Arguments.** Argument values can be sensitive: no statement text of a trace carries them, and `TraceStatement.Args` is left out unless `sqlgen.WithObservedArgs()` is passed too (then it holds copies, which the runtime never reuses). Errors are not covered: `Trace.Err` and `TraceStatement.Err` are the errors the call returns, and a server's message can quote a value (MySQL's `Duplicate entry 'x' for key ...`, PostgreSQL's `Key (email)=(x) already exists` in the error's detail).
- **Contract.** `fn` runs synchronously on the goroutine of the unit, after the unit gave back its connection and ended its transaction, and never under a lock of the runtime; it may run concurrently for concurrent units, so it must be safe for that. It may run statements through a handle it does not observe; through an observed one each would be a unit, observed in turn, without end. It cannot change a result or an error: a panic in `fn` is recovered and dropped (the first one is logged at Warn through `log/slog`'s default logger). A slow `fn` delays only the call that ran the unit. A trace keeps at most `sqlgen.MaxTraceEntries` statements and as many units, and the units of a transaction hold at most `sqlgen.MaxTraceEntries` statements between them (a unit past that keeps its line, its statements counted in its `Omitted`); `Omitted` counts what was left out, and arguments are copied only for what is kept. The trace is `fn`'s to keep.
- **Cost.** Without an observer the runtime checks one atomic flag per unit and per statement, and allocates nothing more. With one, each unit allocates its trace.
- **Not traced.** A `PipelineTx` whose callback fails or panics before anything was sent, and a single-row read whose scan panics (a custom `Scanner`). A chunked statement is one call, its transaction (if it begins one) included. A panic in the body of a loop over a `Seq` iterator ends that call as if the loop had stopped there: its trace has no error.

---

### 3.6. Reserved Identifiers

Every generated file declares the same fixed set of exported top-level names in your package, so no statement, `result_type` or tuple struct may use them. Its other top-level names are unexported (`sqlDialect`, `sqlEngine`, `desc<Name>`, `params<Name>`, ...), which is why statement names, `result_type`s and tuple struct names must be exported identifiers (an unexported one is a generate-time error).

**Package-level names declared in every generated file** (`reservedTypeNames` in `internal/gen/generator.go`):

| Kind | Names |
| :--- | :--- |
| Types | `Queries`, `Pipeline` |
| Functions | `New`, `WrapPipeline` |

Statements add their own names: among them one constructor per optional block, named like the block (`{?ByTag: ...}` declares `ByTag`, and `ByTagArg` when it holds an `Arg[T]`), and the types `<Stmt>Option` / `<Stmt>PipelineOption`.

The generated file never re-declares runtime symbols: everything user-facing from the runtime (`sqlgen.Query`, `sqlgen.WithTxRetry`, `sqlgen.DefaultRetryPolicy`, `sqlgen.PipelineCond`, `sqlgen.ExecFuture`, `sqlgen.IfChain`, `sqlgen.Try`, ...) is spelled `sqlgen.X` in application code, which imports `github.com/CAFxX/sqlgen` itself. For example `q.InTx(ctx, nil, fn, sqlgen.WithTxRetry(sqlgen.DefaultRetryPolicy()))` (the mask, order and cursor of a statement are not runtime types: they are the statement's own `<Stmt>Cols`, `<Stmt>Order` and `<Stmt>Seek`, section 2.6).

**Method names generated on `*Queries` and `*Pipeline`** that a statement name must avoid (`reservedStatementNames`): `CacheStats`, `Close`, `If`, `InTx`, `Pipeline`, `PipelineTx`, `WithPrepared`, `WithTx`, `Tx`, `Abort`, `Flush`, `Runtime` and `Try`. A statement becomes a method with its own name on both `*Queries` and `*Pipeline`, so it must not shadow any of them. (The generated `Pipeline` keeps the pipeline it queues on in an unexported field: no runtime method is promoted onto it.)

**What happens on a clash.** Generation fails with a clear error instead of emitting code that does not compile:

- a block whose constructor is a name above, another statement's generated name, a `result_type` or a tuple struct name, or that another statement declares with other parameters (section 2.5): the error names both places;
- a statement named like one of the methods above: `statement name "Close" collides with a method generated on *Queries / *Pipeline; rename it`;
- a `result_type` (or a tuple struct name such as `[]Queries(...)`) equal to a package-level name above: `statement Q: result_type "Queries" collides with a type or function declared in every generated file; rename it`.
- a `result_type` or tuple struct name equal to a name generated for a statement (`<Stmt>Cols`, `<Stmt>Order`, `<Stmt>Seek`, and for a statement with `conds:` the type `<Stmt>Conds` and the function `<Stmt>Where`): `sqlgen: result_type "GetAccountConds" collides with a name generated for statement GetAccount; rename the result_type`;
- a tuple struct named like a row struct (`result_type: Key` and `[]Key(...)`, or `[]GetAccountRow(...)`), or two statements whose names spell one generated helper (`A` with an `Arg[T]` and `APipeline`);
- a column, parameter or tuple field **type** spelled like something the file declares that is not a row or tuple struct (`:x:New`, `[]GetAccountCols`). The generated file would resolve the type to its own declaration, not to yours: `sqlgen: statement GetAccount: parameter "x" has type "New", and New is also the name of a declaration of every generated file; ...: rename one of the two`;
- a row or tuple struct that holds itself by value, directly or through others (`SELECT parent:Account` with `result_type: Account`). Row and tuple structs are otherwise usable as types (`parent:*Account`, `members:[]Account`).

Rename the statement, `result_type`, tuple struct or your type (for example `Queries` to `QueryRecord`).

## 4. Known divergences

The contract is that the sequential path, both single-round-trip paths (`pgxwire`, `mysqlwire`) and every engine return the same rows, in the same order, with the same errors and the same commit outcome; only the number of round trips differs. A wire path that cannot keep the contract for a batch declines it before sending anything and the batch runs sequentially (counted in `CacheStats.SequentialPipelines`; see "Falling back" and "Verifying which path ran" in 3.4). This register lists every remaining documented difference, and the only places where a test compares less than everything. A difference that is not listed here is a bug. Each row was accepted by the owner; wording that asks the reader to compensate for the implementation ("keep ... in sync", "remember to", "add an explicit cast", "do not ... again") appears nowhere else in this manual (a test enforces it).

| # | What differs | Why | How to avoid it |
|---|---|---|---|
| 1 | A failed assertion or `Abort` in a pipeline on a **user-managed transaction** (`q.WithTx(tx).Pipeline(ctx)`): sequentially the failing operation's own effect stays in the open transaction; on the single-round-trip path the guard failed that statement on the server (`mysqlwire`: rolled it back to its savepoint), so its effect is discarded. | Sequentially the assertion is checked in Go after the statement ran; the wire guard runs inside the statement. | Roll the transaction back after an assertion error (or use `PipelineTx` / a standalone `Pipeline`, which roll back on both paths). |
| 2 | `mysqlwire`: an `INSERT` that sets the `AUTO_INCREMENT` column itself (and, on TiDB, an `INSERT IGNORE` of an explicit key that was ignored), an `INSERT ... ON DUPLICATE KEY UPDATE` that updates, a `REPLACE`: `LastInsertId()` is the key of the row sequentially and 0 on the single-round-trip path; `LastInsertIDArg()` of it forwards the explicit value sequentially and fails with `ErrArgUnresolved` on the wire path. | The driver reports the key the statement stored or updated; the server's `LAST_INSERT_ID()`, which the batch reads, only changes for a key the statement generated. | You know the value then: pass it with `sqlgen.Val`. |
| 3 | Retired: no difference remains. A `mysqlwire` condition or forwarded value's producer `SELECT` runs in a derived table, which MySQL requires to have unique column names, and the generator rejects a select list that repeats a column name (`duplicate output column`). The numbers of retired rows stay so that the other rows keep theirs. | | |
| 4 | `mysqlwire`: a single-precision `FLOAT` column is read as its shortest decimal (`0.1`) instead of the widened `float32` (`0.10000000149011612`). | The batch is a text query, so results come back in the text protocol. | Use `DOUBLE` or `DECIMAL` where the exact value matters. |
| 5 | `mysqlwire` argument literals: invalid UTF-8 (or non-GBK text in a `gbk` session) written as `_<charset> 0x...` is refused (1300) where a prepared statement stores the bytes; `latin1` session bytes into a `utf8mb4` column are refused (1366); a string such as `'-0.000001'` bound to `BIGINT UNSIGNED` is rounded to 0 where the parameter is refused (1264); server error numbers can differ for the same rejected value. Pinned by `TestRealEngineMySQLPipelineArgumentLiterals`. | Arguments are inlined as literals in one text batch. | Send valid text in the session's character set and values of the column's type. |
| 6 | `pgxwire` arguments, in a pipeline and in a sequential call on a `pgxwire` pool (section 3.4, "Sequential calls on `pgxwire`"), against pgx's stdlib driver: a `time.Time` bound to a `text` column is stored in PostgreSQL's date-time syntax rather than Go's `Time.String()`; a number bound to a `text` column is stored as its text where pgx's stdlib driver refuses it, and so is a list (as an array literal); a float that is not an integer bound to an integer column fails (`22P02`) where pgx truncates it; a `[]byte` bound to `json` / `jsonb` fails (in a pipeline: a sequential call with a `[]byte` runs on pgx's driver); on CockroachDB a number bound to `numeric` is written otherwise by `::text` (`10000` rather than `1E+4`; the same value); a `uint64` beyond `math.MaxInt64` bound to `real` is stored (about 9.22e18) where pgx refuses it; a non-empty list of `database/sql` Null values (`[]sql.NullFloat64`, ...) is sent as an array literal: bound to `json` / `jsonb` it is refused where pgx stores the JSON of the Go structs (`[{"Float64":0.1,"Valid":true}]`), bound to a scalar `text` it is stored as the literal (`{a}`) where pgx refuses it; an empty one, and a list of `driver.Valuer`s of your own (judged by the type of its elements: a list of nil pointers to your type too), are sent as JSON: bound to an array they are refused where pgx stores the array (`{}`, `{0.1}`). A `driver.Valuer` of your own returning a number is not bound for its placeholder's type (see "Server-typed placeholders"). A statement whose arguments need the server's parameter types, queued after a statement that may change a column's type or what a name resolves to in the same flush (`CREATE`, `ALTER`, `DROP`, `COMMIT`, `ROLLBACK`, `SET search_path`, ...; any statement that is not known to leave the schema and the transaction as they are; on CockroachDB any schema statement), runs its pipeline sequentially (section 3.4, "Server-typed placeholders"). | Pipeline statements carry no declared parameter types; pgxwire encodes the Go values itself (see "Argument types on the single-round-trip path"). | Bind a `string` for text, an integer for integer columns, an `int64` or a `float64` for `real`, and `string` / `json.RawMessage` for JSON; flush a schema change on its own. |
| 7 | Retired: part of row 8. | | |
| 8 | Rows of an `UPDATE` / `DELETE ... RETURNING`, of any statement without `ORDER BY`, and rows that tie on every `ORDER BY` key (or are sorted by a volatile expression such as `random()`) can come back in a different order on the two paths (so, when a forwarded value's `SELECT` producer returns several rows, a failure for its consumers, the row its own `Get()` reports can differ); the differential fuzz compares the unordered ones as a set. | SQL leaves their order unspecified, and the PostgreSQL flavor may wrap the statement in a derived table or a CTE and re-sort its rows by their sort keys ("Ordered `SELECT`s keep their order" in 3.4). | Sort in Go, or end the `ORDER BY` with a unique key (`..., id`); give a producer `ORDER BY ... LIMIT 1`, which also makes it a single row. |
| 9 | Engine semantics that sqlgen does not emulate: isolation and locking (YugabyteDB `SERIALIZABLE` read locks, TiDB pessimistic transactions and refused isolation levels), collation (TiDB `utf8mb4_bin`), `RETURNING` availability, `time.Time` handling (MySQL `parseTime`, SQLite text ordering). See "Engine support" in section 1. | Each engine behaves as it does without sqlgen. | Follow the per-engine notes in "Engine support". |
| 10 | A result that cannot be read into Go (a scan target that does not fit the column, a decoding error). In a `PipelineTx` or standalone `Pipeline` whose batch then committed, the single-round-trip path has committed the writes and returns an error wrapping `sqlgen.ErrCommittedResultUnreadable` (and the read error; it does not match `sqlgen.ErrCommitOutcomeUnknown` and is never retried); sequentially the read fails before `COMMIT` and the transaction rolls back. In a transaction you began both paths return the plain read error and leave the transaction open, but the single-round-trip path has also run the operations queued after the unreadable one. When a later operation of the same batch fails as well, the single-round-trip path may report that later failure instead (both paths roll back). A failure of the server or connection behind a confirmed `COMMIT` is reported the same way on the single-round-trip path (writes committed, never retried). | The wire path reads the answers once the whole batch, its `COMMIT` included, has answered. | Use scan targets that fit the columns' types; treat `ErrCommittedResultUnreadable` as committed; in your own transaction, roll back after a read error. |
| 11 | Retired: `mysqlwire` runs a pipeline in a transaction you began in one round trip, on that transaction's connection (section 3.4). | | |
| 12 | `pgxwire`: the server-described parameter types used by gated multi-row `INSERT`s, forwarded `Arg[T]` values and numbers bound for their placeholder's type are cached per statement shape for the life of the `*Queries` and shared by the pool: a name that comes to resolve to a column of another type may be bound as the old one, silently (section 3.4, "Server-typed placeholders", **Limit**). | The description is taken once per shape so that a warm pipeline stays at one round-trip. | Keep the column types of same-named tables equal, or cast in the statement; build a new `*Queries` (or restart) after a schema change that alters a parameter's type. |
| 13 | `pgxwire` on YugabyteDB: a statement that violates a unique key and also fails its assertion reports the failed assertion on the single-round-trip path and the unique violation sequentially (both paths roll back). | YugabyteDB checks the key after the other CTEs of the batched statement ran, and the assertion guard is one of them; PostgreSQL and CockroachDB raise the violation first. Pinned by `TestRealEnginePipelineDataModifyingCTE`, which compares every other mode. | Treat any error of the pipeline as a failed one; a statement that succeeds is not affected. |
| 14 | `pgxwire`, a pipeline with `Try` blocks: when a statement that raises an error on purpose, the verdict of a block (a trivial `SELECT` next to the operation) or the skip of an `Else`, fails in another way exactly where it was to raise that error (in practice a `statement_timeout` or a cancellation of the backend arriving then), the server recovers from it as from that error: the database ends as the sequential run leaves it (the block undone and its `Else` run, or the `Else` skipped), but the pipeline fails with that error, and in a `PipelineTx` or standalone `Pipeline` the `COMMIT` ran (the error wraps `sqlgen.ErrCommittedResultUnreadable`, never retried); in a transaction you began, the transaction stays usable. A failure of any other statement of the blocks, these included where they were not to raise, is never recovered from: nothing after it runs, the `COMMIT` included; in a transaction you began, one in a body is undone as a failed operation there is (the blocks around it rolled back, the transaction usable). Pinned by `TestRealEngineTryWireFaults`, which fails every statement of the blocks in turn, and `TestTryBatchInOwnTransaction` (pgxwire). | The batch is sent whole; a later statement sees whether a savepoint exists and what an earlier one recorded, and a statement that fails records nothing, so the error it failed with cannot be told from the one it was to raise. | Treat `ErrCommittedResultUnreadable` as committed, as for row 10. |

