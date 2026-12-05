# Ledger

Moving money between accounts without losing or inventing any. It teaches:

- **A transaction described up front** (`PipelineTx`): the Go function only queues statements, and
  `If` / `ElseIf` / `Else` choose between them while the transaction runs.
- **Conditions** (`conds:` in the YAML): typed questions about a row the pipeline read, here whether an
  account is frozen and whether its balance covers an amount.
- **Guarded writes**: the rule is in the `WHERE` clause and the caller asserts that one row changed
  (`AssertRows(1)`). If the guard refuses, nothing of the transaction commits.
- **Ending a transaction on purpose** (`Abort`) with your own error, or committing a different outcome
  (a transfer refused for lack of funds is recorded).
- **A transaction with Go code between the statements** (`InTx`), reusing the same queued writes.
- **Retries** of serialization failures and deadlocks (`runtime.WithTxRetry`).

## Read it in this order

1. [schema.sql](schema.sql): three tables.
2. [sqlgen.yaml](sqlgen.yaml): every statement, commented.
3. [ledger.go](ledger.go): the service. `Transfer` is the pipeline, `Sweep` the `InTx`.
4. [example_test.go](example_test.go): the story, with the output it must print.

`ledger_gen.go` is generated from `sqlgen.yaml`; read it only for signatures.

## Run it

From the root of the repository:

```sh
go test -v ./examples/ledger    # the story, on an in-memory SQLite database
go generate ./examples/ledger   # regenerate ledger_gen.go after editing sqlgen.yaml
```

On SQLite a pipeline runs its statements one after the other inside the transaction. Which drivers
send it in one network round trip, on which databases, is in [DOCS.md](../../DOCS.md), section 3.4.
