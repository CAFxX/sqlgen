# Ledger

Moving money between accounts without losing or inventing any. It teaches:

- **A transaction described up front** (`PipelineTx`): the Go function only queues statements, and
  `If` / `ElseIf` / `Else` choose between them while the transaction runs.
- **Conditions** (`conds:` in the YAML): typed questions about a row the pipeline read, here
  whether an account is frozen and whether its balance covers an amount.
- **Guarded writes**: the rule is in the `WHERE` clause and the caller asserts that one row changed
  (`AssertRows(1)`). If the guard refuses, nothing of the transaction commits.
- **Ending a transaction on purpose** (`Abort`) with your own error, or committing a different
  outcome (a transfer refused for lack of funds is recorded).
- **A transaction with Go code between the statements** (`InTx`), reusing the same queued writes.
- **Retries** of serialization failures and deadlocks (`runtime.WithTxRetry`).

## Idempotency

Every submission carries a key, and the ledger decides each key once per organization.

- The transaction that decides a submission claims its key: an `INSERT ... ON CONFLICT DO
  NOTHING` on the primary key of `transfers`, so of any number of concurrent submissions one
  gets it.
- A submission that finds the key taken is a replay: `ErrKeyUsed`, nothing written, whatever
  the balances and the accounts' status are by now. The error does not say how the first one
  went; its row in `transfers` does.
- A transfer refused for lack of funds spends its key like one that moved money, and so does a
  sweep that found nothing (it writes to neither account, so it checks neither the receiver nor
  whether one is frozen). To try again, submit under a new key.
- A submission that fails (frozen or unknown account, a guard that refuses, a database error)
  rolls its claim back: the key is still free.
- When nobody knows whether the `COMMIT` went through (`runtime.ErrCommitOutcomeUnknown`),
  submit again under the same key: it is decided now, or it was already (`ErrKeyUsed`). The
  ledger does not compare the two requests, so a key must belong to one request only.

## Read it in this order

1. [schema.sql](schema.sql): two tables.
2. [sqlgen.yaml](sqlgen.yaml): every statement, commented.
3. [ledger.go](ledger.go): the service. `Transfer` is the pipeline, `Sweep` the `InTx`.
4. [example_test.go](example_test.go): the story, with the output it must print.
5. [idempotency_test.go](idempotency_test.go): replays, random and concurrent, against a model.

`ledger_gen.go` is generated from `sqlgen.yaml`; read it only for signatures.

## Run it

From the root of the repository:

```sh
go test -v ./examples/ledger    # the story, on an in-memory SQLite database
go generate ./examples/ledger   # regenerate ledger_gen.go after editing sqlgen.yaml
```

On SQLite a pipeline runs its statements one after the other inside the transaction. Which drivers
send it in one network round trip, on which databases, is in [DOCS.md](../../DOCS.md), section 3.4.
