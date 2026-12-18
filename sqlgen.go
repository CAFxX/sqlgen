// Package sqlgen is what applications import next to a sqlgen-generated package: the handles (Open, DB,
// Tx), the errors to check, the options to pass to Open, New, InTx and PipelineTx, the pipeline futures,
// conditions, If
// chains and Try blocks that a generated Pipeline hands out, the Query values that compose statements, and a few
// iterator helpers.
//
// The plumbing that generated code and the wire drivers share (statement cache, descriptors, pipeline
// engine) is in the package genrt, which has no API promise and is not for applications.
//
// Most data types here are aliases of types of package genrt, where their fields are documented. The
// types with behaviour (the futures, IfChain, Try, PipelineCond and Pipeline) are defined here and declare
// exactly the methods an application may call, and nothing else.
package sqlgen

import (
	"database/sql/driver"
	"io"
	"sync"

	"github.com/CAFxX/sqlgen/genrt"
)

// Errors matched with errors.Is. The errors that carry details (AssertionError, ArgError,
// CollectionTooLargeError, PipelineRanError) are matched with errors.As and unwrap to their
// sentinel.
var (
	// ErrEmptySliceParam is matched (errors.Is) by the error of an active 1D slice or tuple-slice parameter of
	// length 0. It matches ErrInvalidArgument.
	ErrEmptySliceParam = genrt.ErrEmptySliceParam
	// ErrUninitializedQuery is matched (errors.Is) by the error of an active composed Query parameter that is
	// uninitialized (the zero Query). It matches ErrInvalidArgument.
	ErrUninitializedQuery = genrt.ErrUninitializedQuery
	// ErrAssertionFailed is matched (errors.Is) by every pipeline row-count assertion failure. The returned
	// error is an *AssertionError naming the statement and the expected count.
	ErrAssertionFailed = genrt.ErrAssertionFailed
	// ErrNilArgument is returned by the entry points that take an iterator or a callback (the generated
	// <Name>Stream / <Name>StreamSeq sequence, InTx and PipelineTx, and AppendTo) when it is nil.
	ErrNilArgument = genrt.ErrNilArgument
	// ErrFutureNotReady is returned when a future (ExecFuture, RowFuture, SliceFuture) is read before the
	// pipeline that queued it has been flushed (Flush, or the end of PipelineTx). It is distinct from
	// sql.ErrNoRows, which a flushed RowFuture returns for a statement that matched no row.
	ErrFutureNotReady = genrt.ErrFutureNotReady
	// ErrPipelineRan is matched (errors.Is) by the error of an operation queued on a pipeline that already
	// ran: after its Flush, or after the PipelineTx callback that received it returned. The operation is
	// not executed; its future and every later Flush of the pipeline report a *PipelineRanError.
	ErrPipelineRan = genrt.ErrPipelineRan
	// ErrBranchNotTaken is returned when reading a future from an untaken If/Else branch, or from the Else of a
	// Try block that did not run.
	ErrBranchNotTaken = genrt.ErrBranchNotTaken
	// ErrRolledBack is matched (errors.Is) by every *RolledBackError: what was asked for belongs to a Try block
	// of a pipeline that was rolled back.
	ErrRolledBack = genrt.ErrRolledBack
	// ErrInvalidArgument is matched (errors.Is) by the errors of generated methods called with arguments that
	// are unset, invalid or contradict each other: an unset Arg, an empty collection (ErrEmptySliceParam), a
	// zero Query (ErrUninitializedQuery), a nil or repeated option, a column mask with bits the statement does
	// not have, an order that repeats a column or names one the statement does not have, a cursor used with
	// another order than the one it was built under, a <Name>Stream whose params struct also carries the
	// collection; and by pipeline misuse such as a zero PipelineCond. The message of an argument error is
	// "sqlgen: invalid argument: <package>.<Statement>: <field or option>: <problem>"; nothing is sent to the
	// database.
	ErrInvalidArgument = genrt.ErrInvalidArgument
	// ErrCollectionTooLarge is matched (errors.Is) by the error of a statement that does not fit one statement
	// and is not chunked: one whose result cannot be split into chunks (an aggregate, GROUP BY, DISTINCT, ORDER
	// BY, LIMIT, ... over its collection, see DOCS section 3.2) when its collection does not fit, and any call
	// or pipeline operation whose bound parameters pass the engine's limit (two collections, a kind: one
	// statement, ...), on every driver and path. Nothing is sent. The returned error is a
	// *CollectionTooLargeError naming the statement and the limit.
	ErrCollectionTooLarge = genrt.ErrCollectionTooLarge
	// ErrArgUnresolved is matched (errors.Is) by every *ArgError: a forwarded argument whose producer did
	// not yield exactly one row.
	ErrArgUnresolved = genrt.ErrArgUnresolved
	// ErrCommittedResultUnreadable is wrapped (with errors.Is) by the error of a single-round-trip pipeline
	// whose own transaction COMMITTED, as the server confirmed, while reading its answers failed: the result of
	// an operation could not be read into Go (a scan or decoding error: the batch's answers are read once it is
	// complete), or the connection or the server failed behind the confirmation. Everything the pipeline wrote is
	// durable and its futures have no results; the error also wraps the failure, it is not ErrCommitOutcomeUnknown
	// (the outcome is known) and it is never retried. The sequential path reads each result before its COMMIT, so
	// a result that cannot be read there rolls the transaction back (DOCS, Known divergences).
	ErrCommittedResultUnreadable = genrt.ErrCommittedResultUnreadable
	// ErrCommitOutcomeUnknown is matched (errors.Is) by the error of a COMMIT that sqlgen sent and that may or
	// may not have happened: the connection broke, the context ended while the commit was under way, or the
	// server answered with an error that does not prove a rollback. It is returned by every transaction sqlgen
	// commits itself (InTx, PipelineTx, a pipeline outside any transaction, the transaction of a statement run
	// in several chunks), on every path, and such a failure is never retried: find out what happened (an
	// idempotency key, a read) before running the work again. The error unwraps to its cause, so errors.Is and
	// errors.As reach the driver's error. A COMMIT that failed without this mark committed nothing.
	ErrCommitOutcomeUnknown = genrt.ErrCommitOutcomeUnknown
	// ErrTxRollbackOnly is matched (errors.Is) by every *TxFailedError: the transaction, or the nested one it
	// speaks of, can only be rolled back, because the transaction is aborted or something sqlgen ran in it failed
	// (a pipeline in a transaction InTx manages). sqlgen sends nothing more in it and does not commit it.
	ErrTxRollbackOnly = genrt.ErrTxRollbackOnly
	// ErrTxAborted is matched (errors.Is) by the *TxFailedError of an aborted transaction, of which nothing but a
	// rollback of the whole is left: the database rolled it back or refuses to go on, its connection is lost, or
	// sqlgen can no longer tell what it holds.
	ErrTxAborted = genrt.ErrTxAborted
	// ErrFlushInPipelineTx is returned by the Flush of a Pipeline when called from inside a PipelineTx
	// callback: the transaction flushes the pipeline itself once the callback returns.
	ErrFlushInPipelineTx = genrt.ErrFlushInPipelineTx
	// ErrLastInsertIDNotAvailable is what LastInsertId of the sql.Result of an ExecFuture reports on the $N
	// dialects (PostgreSQL, CockroachDB, YugabyteDB), on every path: they have no generated-key result. Use
	// INSERT ... RETURNING, or read the key back with a SELECT. The MySQL family reports the key.
	ErrLastInsertIDNotAvailable = genrt.ErrLastInsertIDNotAvailable
	// ErrWireNotApplicable is what the flush of a pipeline returns (as a *WireRequiredError, with the reason)
	// on a Queries made with WithWire(WireRequired) when the pipeline could not run in a single round trip.
	// Nothing was executed.
	ErrWireNotApplicable = genrt.ErrWireNotApplicable
)

// AssertionError is the error returned when AssertRows/AssertFound fails; errors.Is(err,
// ErrAssertionFailed) is true for it. Its fields are Statement, Op (the failing operation's position in
// the pipeline's queue), Label, Want, Got and GotKnown.
type AssertionError = genrt.AssertionError

// ArgError is the error of an operation whose forwarded argument has no value: its producer did not
// yield exactly one row (RowFuture.Arg) or did not affect exactly one row with a generated id
// (ExecFuture.LastInsertIDArg). errors.Is(err, ErrArgUnresolved) is true for it. Its fields name the
// consuming operation (Statement, Op, Label) and the producing one (Producer, ProducerOp,
// ProducerLabel), the producer's row count (Got, GotKnown) and LastInsertID.
type ArgError = genrt.ArgError

// CollectionTooLargeError is the error a non-decomposable statement returns when its collection holds more
// items than one statement can carry (Limit, see WithMaxBatchParams), and any call or pipeline operation whose
// bound parameters pass the engine's limit (Params: Items and Limit count parameters); errors.Is(err,
// ErrCollectionTooLarge) is true for it. Its fields are Statement, Package, Items, Limit, Reason, Pipeline and
// Params.
type CollectionTooLargeError = genrt.CollectionTooLargeError

// TxFailedError is the error of a transaction that can only be rolled back: every sqlgen statement refused
// in it returns it, and so does the InTx that would otherwise have committed. Aborted says that the whole
// transaction is aborted (ErrTxAborted); otherwise something sqlgen ran failed, and of a nested transaction the error
// speaks of that one only: it was rolled back to its savepoint and the one around it goes on. It unwraps to the
// first cause.
type TxFailedError = genrt.TxFailedError

// PipelineRanError is the error of an operation queued on a pipeline that already ran;
// errors.Is(err, ErrPipelineRan) is true for it. Its fields are Statement and Op.
type PipelineRanError = genrt.PipelineRanError

// RolledBackError says why a Try block of a pipeline was rolled back: Try.Err returns it, and so does every
// future of an operation of the block, also of one that had succeeded or never ran; errors.Is(err,
// ErrRolledBack) is true for it. Its fields are Label (the block's) and Cause, the failure, which it unwraps
// to: errors.As finds the *AssertionError or *ArgError of the failing step.
type RolledBackError = genrt.RolledBackError

// CacheStats is the telemetry of a generated Queries' statement cache (Queries.CacheStats): PreparedHits,
// PartialHits, Misses, Promotions, Demotions, Evictions and RejectedAdmits count the cache's decisions;
// ActivePrepared, ActivePartial and PartialBytes are its current size; WirePipelines, SequentialPipelines,
// FallbackReasons (why the sequential ones were) and SQLKeyed report which path pipelines took and how many
// statements were looked up by rendered SQL (DOCS, "Verifying which path ran"). Each field is documented in package genrt, where the type is declared.
type CacheStats = genrt.CacheStats

// CacheOption configures a DB (Open) or a generated Queries (New): its statement cache (WithMaxPreparedStmts,
// WithMaxSQLVariants, WithMaxBatchParams, WithPrepared) and which path its pipelines take (WithWire).
type CacheOption = genrt.CacheOption

// WithMaxPreparedStmts bounds the number of prepared statements the cache keeps open.
func WithMaxPreparedStmts(n int) CacheOption { return genrt.WithMaxPreparedStmts(n) }

// WithMaxSQLVariants bounds the number of distinct rendered SQL texts the cache remembers.
func WithMaxSQLVariants(n int) CacheOption { return genrt.WithMaxSQLVariants(n) }

// WithPrepared(false) makes a DB or Queries that never prepares statements: each goes to the database as SQL
// text, whatever a view asks for. true is the default: a statement seen often enough is prepared.
func WithPrepared(enabled bool) CacheOption { return genrt.WithPrepared(enabled) }

// WithMaxBatchParams bounds the number of bind parameters of one statement of a chunked batch (the
// default is the engine's limit).
func WithMaxBatchParams(n int) CacheOption { return genrt.WithMaxBatchParams(n) }

// WireMode says which path the pipelines of a DB or Queries take: the single network round trip where it is
// possible, only the single round trip, or never.
type WireMode = genrt.WireMode

const (
	// WirePreferred (the default): run the pipeline in a single round trip when the connection and the batch
	// allow it, otherwise statement by statement with identical results; the fallback is counted
	// (CacheStats.SequentialPipelines, CacheStats.FallbackReasons) and the first one of each reason is logged
	// at Warn through log/slog's default logger, with the fix (not on SQLite, which has no single round trip).
	WirePreferred = genrt.WirePreferred
	// WireRequired: a pipeline that would fall back runs nothing and its flush returns an error that wraps
	// ErrWireNotApplicable and says why.
	WireRequired = genrt.WireRequired
	// WireOff: run every pipeline statement by statement, also where a single round trip is available, with
	// the same results and errors, counted under FallbackWireOff and not logged: the way to say that this is
	// intended, or to measure what the round trip saves.
	WireOff = genrt.WireOff
)

// WireRequiredError is the error the flush of a pipeline returns on a Queries made with WireRequired when
// the pipeline would have run statement by statement; nothing was executed. errors.Is(err,
// ErrWireNotApplicable) is true for it. Reason is the FallbackReason it would have been counted under and
// Detail says what is wrong.
type WireRequiredError = genrt.WireRequiredError

// WithWire sets the WireMode of a DB (Open) or a Queries (New): a pipeline-heavy service passes WireRequired
// to fail where it would otherwise silently lose the single round trip (a *sql.DB opened with a plain driver, a
// pipeline in a transaction the driver cannot batch in, a statement the single-round-trip form cannot carry),
// and WireOff measures what the round trip saves. It applies to every pipeline of the DB, or of the Queries and
// its views (WithTx, WithPrepared).
func WithWire(mode WireMode) CacheOption { return genrt.WithWire(mode) }

// WithObserver makes a DB (Open) or a Queries (New) hand fn a Trace of every unit of work once it ended: a
// method call, a pipeline run, an attempt of a PipelineTx or InTx transaction (whose Trace holds the units that
// ran in it). It is what the statements sent were, how (one batch or one at a time, prepared or not), in how
// many network turns, with which outcome. fn runs synchronously on the goroutine of the unit, after it gave back
// its connection, and concurrently for concurrent units; its panics are recovered and dropped. Without it, the
// runtime looks for nothing (DOCS.md, "Observing what ran").
func WithObserver(fn func(*Trace)) CacheOption { return genrt.WithObserver(fn) }

// WithObservedArgs makes the Traces of an observed DB or Queries carry the arguments of every statement. They
// may be sensitive: they are left out unless asked for.
func WithObservedArgs() CacheOption { return genrt.WithObservedArgs() }

// TraceTo returns an observer (WithObserver) that writes each Trace to w as Trace.String renders it: the SQL
// script the unit sent, whole, annotated with comments (DOCS.md, "Observing what ran"). Writes are serialized; a
// failed write is dropped.
func TraceTo(w io.Writer) func(*Trace) {
	var mu sync.Mutex
	return func(t *Trace) {
		s := t.String()
		mu.Lock()
		defer mu.Unlock()
		_, _ = io.WriteString(w, s)
	}
}

// Trace is what an observer (WithObserver) is told about one unit of work: what kind of unit (Kind, the method
// of a call in Name), how its statements went (Wire, Fallback, Turns), the transaction it began (Tx, Attempt),
// its statements and, for an InTx transaction, the units that ran in it, when, how long, and its error. Each
// field is documented in package genrt, where the type is declared.
type Trace = genrt.Trace

// MaxTraceEntries bounds the statements, and the units, one Trace holds; Trace.Omitted counts the rest.
const MaxTraceEntries = genrt.MaxTraceEntries

// TraceStatement is one statement of a Trace: the method, the text as sent, the arguments when asked for,
// whether it ran prepared, was skipped, its rows and its error.
type TraceStatement = genrt.TraceStatement

// TraceKind is the kind of unit a Trace reports.
type TraceKind = genrt.TraceKind

const (
	TraceCall       = genrt.TraceCall       // a generated method's call outside a pipeline
	TracePipeline   = genrt.TracePipeline   // a pipeline flushed by the caller (Flush, DB.Pipeline, Tx.Run)
	TracePipelineTx = genrt.TracePipelineTx // an attempt of a PipelineTx
	TraceInTx       = genrt.TraceInTx       // an attempt of an InTx transaction, with the units run in it
)

// TxOutcome is how the transaction a unit began ended.
type TxOutcome = genrt.TxOutcome

const (
	TxNone       = genrt.TxNone       // the unit began no transaction
	TxCommitted  = genrt.TxCommitted  // committed
	TxRolledBack = genrt.TxRolledBack // rolled back
	TxUnknown    = genrt.TxUnknown    // the outcome of its COMMIT is unknown (ErrCommitOutcomeUnknown)
)

// FallbackReason says why a pipeline ran statement by statement; index CacheStats.FallbackReasons with it.
type FallbackReason = genrt.FallbackReason

const (
	// FallbackOther: a wire driver declined the batch without saying why.
	FallbackOther = genrt.FallbackOther
	// FallbackNotWireConn: the connections are not sqlgen wire connections (a plain database/sql driver,
	// SQLite, a *sql.DB not opened through pgxwire or mysqlwire).
	FallbackNotWireConn = genrt.FallbackNotWireConn
	// FallbackStatement: a statement of the batch has no single-round-trip form.
	FallbackStatement = genrt.FallbackStatement
	// FallbackArgument: an argument cannot be sent in the batch.
	FallbackArgument = genrt.FallbackArgument
	// FallbackTxOptions: the isolation level has no equivalent on the server.
	FallbackTxOptions = genrt.FallbackTxOptions
	// FallbackPacketSize: the batch is larger than the connection's max_allowed_packet.
	FallbackPacketSize = genrt.FallbackPacketSize
	// FallbackServer: the server cannot run what the batch is made of (no RETURNING, no forwarded values,
	// parameter types that cannot be described, a capability probe that failed).
	FallbackServer = genrt.FallbackServer
	// FallbackSession: the connection's session settings would keep the batch's results from being read
	// exactly, or a statement of the batch names one of them.
	FallbackSession = genrt.FallbackSession
	// FallbackWireOff: the single-round-trip path is switched off (WithWire(WireOff)).
	FallbackWireOff = genrt.FallbackWireOff
	// FallbackTry: the pipeline has a Try block that the wire driver does not run in its batch (a driver without
	// wire.TryPipeliner), that could not start then (its transaction is busy with other work), or that the
	// batch cannot hold: on the PostgreSQL flavor rendered with ? placeholders, or (pgxwire) followed by a
	// statement that sets a mode of the transaction; on the MySQL flavor in a transaction the caller began
	// (RenderMySQLBatch with InTx, which only a third-party driver asks for: mysqlwire runs every pipeline there
	// sequentially).
	FallbackTry = genrt.FallbackTry
	// FallbackProbing: the wire driver does not know yet what the server runs (mysqlwire: the last probe was
	// inconclusive and the next waits a few seconds, or the pipeline waited for one probe and another is still
	// running). Transient.
	FallbackProbing = genrt.FallbackProbing
	// NumFallbackReasons is the length of CacheStats.FallbackReasons.
	NumFallbackReasons = genrt.NumFallbackReasons
)

// TxOption configures InTx and PipelineTx; see WithTxRetry, ReadOnly and Isolation. Each may be given once.
// The InTx and PipelineTx of a generated Queries take their *sql.TxOptions argument or ReadOnly / Isolation,
// not both.
type TxOption = genrt.TxOption

// TxRetryPolicy configures the automatic retries of a transaction that fails with a transient conflict:
// MaxRetries, BaseDelay and MaxDelay (exponential backoff).
type TxRetryPolicy = genrt.TxRetryPolicy

// DefaultRetryPolicy returns the standard production retry policy for serialization failures and deadlocks.
func DefaultRetryPolicy() TxRetryPolicy { return genrt.DefaultRetryPolicy() }

// WithTxRetry makes InTx and PipelineTx retry the whole transaction when it fails with a transient
// conflict, according to policy.
func WithTxRetry(policy TxRetryPolicy) TxOption { return genrt.WithTxRetry(policy) }

// Query is a composable SQL query with bound typed parameters, made by a generated <Name>Query
// constructor and passed to a :name:sqlgen.Query parameter of a statement of any generated package of
// the same engine. It is immutable and cannot be built by hand: the zero Query is invalid
// (ErrUninitializedQuery), which its IsValid method reports.
type Query = genrt.Query

// Arg is the value of a parameter declared :name:Arg[T]. It is in one of three states: unset (the zero Arg,
// which is refused with ErrInvalidArgument before anything is sent), a value (Val, Null), or a value forwarded
// from an earlier operation of the same pipeline (RowFuture.Arg, ExecFuture.LastInsertIDArg).
type Arg[T any] = genrt.Arg[T]

// Val returns the Arg that holds v. Every v is a value, the zero value of T included.
func Val[T any](v T) Arg[T] { return genrt.Val(v) }

// Null returns the Arg of a nullable parameter (:name:Arg[*T]) that is SQL NULL. It is an Arg[*T], so it does
// not compile where the parameter is not nullable.
func Null[T any]() Arg[*T] { return genrt.Val[*T](nil) }

// WrapConnector wraps a database/sql/driver.Connector so that transactions (*sql.Tx) can flush
// PipelineTx batches in a single network round-trip when the underlying driver.Conn implements the
// single-round-trip contract of package wire. Wrapping a connector it returned again returns it
// unchanged.
func WrapConnector(base driver.Connector) driver.Connector { return genrt.WrapConnector(base) }
