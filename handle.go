package sqlgen

import (
	"context"
	"database/sql"

	"github.com/CAFxX/sqlgen/genrt"
)

// DB is sqlgen's handle on a *sql.DB, shared by every generated package that runs on it: one statement
// cache, one wire mode, one CacheStats, and the place where transactions and pipelines start. Make it with
// Open, once per *sql.DB. It is safe for concurrent use. The zero DB is invalid (using it panics).
type DB struct{ dbCore }

// Tx is the scope of one transaction: the one DB.InTx gives its callback, or DB.Join makes for a transaction
// you began. Every package that is handed the Tx runs in the transaction and shares what sqlgen knows about
// it: when it can only be rolled back (TxFailedError), every further statement is refused. The zero Tx is
// invalid (using it panics).
type Tx struct{ txCore }

// The runtime's state of a DB and of a Tx, embedded (under unexported names) to seal Handle. The genrt types
// have no exported methods: DB and Tx declare their whole method set here.
type (
	dbCore = genrt.DB
	txCore = genrt.Tx
)

// Handle is what the statements of a generated package can run on: a *DB, outside any transaction, or a *Tx,
// inside its transaction. It is sealed: no other type implements it.
type Handle interface{ genrt.Handle }

// Open returns the handle on db, configured by opts (WithWire, WithPrepared, WithMaxPreparedStmts,
// WithMaxSQLVariants, WithMaxBatchParams). Statements of any generated package of db's engine run on it.
// It panics on a nil db. Close it when done; that does not close db.
func Open(db *sql.DB, opts ...CacheOption) *DB { return &DB{genrt.OpenDB(db, opts)} }

// CacheStats returns the telemetry of the handle's statement cache: of everything every package ran on it.
func (d *DB) CacheStats() CacheStats { return genrt.DBStats(&d.dbCore) }

// Close closes the handle's statement cache. It does not close the *sql.DB.
func (d *DB) Close() error { return genrt.DBClose(&d.dbCore) }

// Pipeline runs one batch: fn queues operations (of any generated package of one engine, through its
// WrapPipeline) on the pipeline it is given, and when it returns nil they run, outside any transaction of
// yours but atomically (all or nothing), in a single round trip where the connection allows it. The futures
// are readable once Pipeline returned. When fn returns an error, nothing is sent and Pipeline returns it. The
// pipeline expires when fn returns. There is no retry: use PipelineTx for that. An error matching
// ErrCommitOutcomeUnknown says that the batch may have been committed.
func (d *DB) Pipeline(ctx context.Context, fn func(p *Pipeline) error) error {
	if fn == nil {
		return ErrNilArgument
	}
	return genrt.DBPipeline(ctx, &d.dbCore, func(p *genrt.Pipeline) error { return fn((*Pipeline)(p)) })
}

// PipelineTx runs one batch in a transaction of its own, configured by opts (ReadOnly, Isolation,
// WithTxRetry): fn queues the operations, and when it returns nil BEGIN, the operations and COMMIT run, in a
// single round trip where the connection allows it. Under WithTxRetry a transient conflict runs the whole
// attempt, fn included, again. The pipeline expires when fn returns. An error matching
// ErrCommitOutcomeUnknown says that the transaction may have been committed; it is never retried.
func (d *DB) PipelineTx(ctx context.Context, fn func(p *Pipeline) error, opts ...TxOption) error {
	if fn == nil {
		return ErrNilArgument
	}
	return genrt.DBPipelineTx(ctx, &d.dbCore, opts, func(p *genrt.Pipeline) error { return fn((*Pipeline)(p)) })
}

// InTx runs fn in a transaction, configured by opts (ReadOnly, Isolation, WithTxRetry), that it begins, and
// commits when fn returns nil; it rolls back when fn returns an error or panics. Under WithTxRetry a
// transient conflict runs fn again in a new transaction. A transaction that can only be rolled back (a
// statement aborted it, or a Run in it failed) is never committed, whatever fn returns. An error matching
// ErrCommitOutcomeUnknown says that the transaction may have been committed; it is never retried.
//
// On pgxwire the BEGIN rides with the first statement or Run of fn, in its round trip, and an fn that sends
// nothing costs nothing: a failure of the BEGIN, or a connection lost before that first statement, is then that
// statement's error rather than InTx's own before fn runs (DOCS 3.4, "Transactions on pgxwire"). Only the
// COMMIT costs a round trip of its own; PipelineTx is the transaction of one round trip.
//
// The Tx expires the moment fn returns or panics: anything started on it afterwards fails (sql.ErrTxDone).
// Statements and Runs already in progress (of a goroutine fn did not wait for) are waited for, until ctx ends,
// before InTx decides whether to commit. A nested InTx still running, a chunked statement or Stream still under
// way, and a statement whose rows are not all read yet (a Seq not run to its end or stopped, a single-row method
// that has not returned), abort the transaction instead (ErrTxAborted): it must not be half committed, and the
// server may already have ended it while sending rows.
//
// Calling d.InTx inside fn begins an independent transaction. A function that needs to be part of its
// caller's transaction takes the *Tx, and nests with tx.InTx.
func (d *DB) InTx(ctx context.Context, fn func(tx *Tx) error, opts ...TxOption) error {
	if fn == nil {
		return ErrNilArgument
	}
	return genrt.DBInTx(ctx, &d.dbCore, opts, func(t genrt.Tx) error { return fn(&Tx{t}) })
}

// InTx runs fn in a nested transaction of t, a savepoint: what fn does becomes part of t when it returns nil,
// and is undone, leaving t usable, when it returns an error or panics. The error is returned as it is. A failed
// statement or Run leaves of a nested transaction what it leaves of the outermost one: after a failed Run, and
// after a statement behind which the server takes nothing more (any error of PostgreSQL and CockroachDB), it can
// only be rolled back, and is, whatever fn returns: InTx returns fn's error, or the *TxFailedError when fn
// returns nil. Where an error only undoes its statement (a duplicate key on MySQL, MariaDB, TiDB and SQLite), fn
// may go on. It takes no options: isolation, read-only and retries are the outermost transaction's.
//
// Some failures end the whole transaction: a deadlock or serialization failure, a lost connection (canceling
// ctx while a statement runs loses it with most drivers), a savepoint statement that fails, or a statement,
// the reading of rows or a nested transaction of fn's still under way when fn returns. InTx then returns an
// error matching ErrTxAborted, and nothing more is sent in the transaction: return the error, and a WithTxRetry
// of the outermost InTx runs all of it again. A transaction you began (DB.Join) must be rolled back.
//
// While fn runs, only the *Tx it is given (and views made inside it, from its SQL) may be used: a statement on
// t is refused, and a Run on t makes t rollback-only. InTx cannot start while a statement, a Run or the reading
// of rows is under way on t. The *Tx given to fn expires when fn returns, as DB.InTx's does. fn runs in the
// caller's goroutine; ctx bounds it as it bounds the statements it is passed to.
//
// The SAVEPOINT is sent with fn's first statement (in the same round trip as its first Run where the driver
// can), and a nested transaction that sends nothing costs nothing. On a transaction you began (DB.Join) and
// after SQL (or a view's WithTx) handed out the *sql.Tx, every savepoint is released as soon as its level ends,
// in a round trip of its own; otherwise the release travels with a later Run, or the COMMIT covers it.
func (t *Tx) InTx(ctx context.Context, fn func(tx *Tx) error) error {
	if fn == nil {
		return ErrNilArgument
	}
	return genrt.TxInTx(ctx, &t.txCore, func(inner genrt.Tx) error { return fn(&Tx{inner}) })
}

// Join returns the scope of tx, a transaction you began on the handle's *sql.DB (and no other: a *sql.Tx of
// another pool, even to the same server, panics) and will commit or roll back yourself. Every Join of one *sql.Tx, and every WithTx view of it, shares the scope. sqlgen never commits,
// rolls back or retries it; after a statement the server aborts it with, every sqlgen call on it is refused,
// while a Run that fails otherwise leaves the decision to you. Close the Tx to release its statements. It
// panics on a nil tx.
func (d *DB) Join(tx *sql.Tx) *Tx { return &Tx{genrt.JoinTx(&d.dbCore, tx)} }

// Run runs one batch inside the transaction: fn queues operations on the pipeline it is given, and they run
// when fn returns, in a single round trip where the connection allows it inside a transaction. The futures are
// readable once Run returned; a value cannot be forwarded from one Run to another (read it with Get). In a
// transaction of InTx a Run that fails for whatever reason, or that fn leaves by panicking, makes the
// transaction rollback-only: its partial work must not be committed.
func (t *Tx) Run(ctx context.Context, fn func(p *Pipeline)) error {
	if fn == nil {
		return genrt.TxRun(ctx, &t.txCore, nil) // a Run that fails, and counts as one
	}
	return genrt.TxRun(ctx, &t.txCore, func(p *genrt.Pipeline) { fn((*Pipeline)(p)) })
}

// SQL returns the underlying *sql.Tx, for what sqlgen does not cover. Called while a nested transaction is open,
// it sends that one's savepoint, so that what you run from then on is part of it: inside a nested transaction
// call SQL rather than reuse a *sql.Tx you obtained before. A savepoint of your own ends with the nested
// transaction it was set in; sqlgen releases no savepoint of its own that is older than one you may have set.
// Statements you run on it are invisible
// to the scope: their errors doom nothing, and after a doomed transaction they still reach the server (on
// MySQL and MariaDB in autocommit), so return every error of theirs. A generated package's WithTx view of it
// shares the scope. SQL returns the *sql.Tx even once the Tx expired: after the outermost InTx returned it is
// finished (its methods return sql.ErrTxDone); that of Join is still yours, and that of a nested transaction is
// the one around it, still open.
func (t *Tx) SQL() *sql.Tx { return genrt.TxSQL(&t.txCore) }

// Close releases the statements a Tx made by Join holds, and expires it. It does not end the transaction. The
// Tx of an InTx callback cannot be closed (ErrInvalidArgument): InTx ends it.
func (t *Tx) Close() error { return genrt.TxClose(&t.txCore) }

// ReadOnly makes InTx and PipelineTx of a DB begin a read-only transaction.
func ReadOnly() TxOption { return genrt.TxReadOnly() }

// Isolation sets the isolation level of the transaction InTx and PipelineTx of a DB begin.
func Isolation(level sql.IsolationLevel) TxOption { return genrt.TxIsolation(level) }
