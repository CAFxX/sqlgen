// Package runtime is what applications import next to a sqlgen-generated package: the errors to
// check, the options to pass to New, InTx and PipelineTx, the pipeline futures, conditions and If
// chains that a generated Pipeline hands out, the Query values that compose statements, and a few
// iterator helpers.
//
// The plumbing that generated code and the wire drivers share (statement cache, descriptors, pipeline
// engine) is in the package runtime/rt, which has no API promise and is not for applications.
//
// Most data types here are aliases of types of package rt, where their fields are documented. The
// types with behaviour (the futures, IfChain, PipelineCond and Pipeline) are defined here and declare
// exactly the methods an application may call, and nothing else.
package runtime

import (
	"database/sql/driver"

	"github.com/CAFxX/sqlgen/runtime/rt"
)

// Errors matched with errors.Is. The errors that carry details (AssertionError, ArgError,
// CollectionTooLargeError, CommitError, PipelineRanError) are matched with errors.As and unwrap to their
// sentinel.
var (
	// ErrEmptySliceParam is returned when an active 1D slice or tuple-slice parameter has length 0.
	ErrEmptySliceParam = rt.ErrEmptySliceParam
	// ErrUninitializedQuery is returned when an active composed Query parameter is uninitialized (the zero Query).
	ErrUninitializedQuery = rt.ErrUninitializedQuery
	// ErrAssertionFailed is matched (errors.Is) by every pipeline row-count assertion failure. The returned
	// error is an *AssertionError naming the statement and the expected count.
	ErrAssertionFailed = rt.ErrAssertionFailed
	// ErrNilArgument is returned by the entry points that take an iterator or a callback (the generated
	// <Name>Stream / <Name>StreamSeq sequence, InTx and PipelineTx, and AppendTo) when it is nil.
	ErrNilArgument = rt.ErrNilArgument
	// ErrFutureNotReady is returned when a future (ExecFuture, RowFuture, SliceFuture) is read before the
	// pipeline that queued it has been flushed (Flush, or the end of PipelineTx). It is distinct from
	// sql.ErrNoRows, which a flushed RowFuture returns for a statement that matched no row.
	ErrFutureNotReady = rt.ErrFutureNotReady
	// ErrPipelineRan is matched (errors.Is) by the error of an operation queued on a pipeline that already
	// ran: after its Flush, or after the PipelineTx callback that received it returned. The operation is
	// not executed; its future and every later Flush of the pipeline report a *PipelineRanError.
	ErrPipelineRan = rt.ErrPipelineRan
	// ErrBranchNotTaken is returned when reading a future from an untaken If/Else branch.
	ErrBranchNotTaken = rt.ErrBranchNotTaken
	// ErrInvalidArgument is matched (errors.Is) by the errors of generated methods called with arguments that
	// are invalid or contradict each other: a <Name>Stream whose params struct also carries the collection, a
	// column mask with bits the statement does not have, an order that repeats a column or names one the
	// statement does not have, a cursor used with another order than the one it was built under, a zero
	// PipelineCond. The message names the statement and the offending value; nothing is sent to the database.
	ErrInvalidArgument = rt.ErrInvalidArgument
	// ErrCollectionTooLarge is matched (errors.Is) by the error a statement whose result cannot be split
	// into chunks (an aggregate, GROUP BY, DISTINCT, ORDER BY, LIMIT, ... over its collection, see DOCS
	// section 3.2) returns when its collection does not fit one statement. Nothing is sent. The returned
	// error is a *CollectionTooLargeError naming the statement and the limit.
	ErrCollectionTooLarge = rt.ErrCollectionTooLarge
	// ErrArgUnresolved is matched (errors.Is) by every *ArgError: a forwarded argument whose producer did
	// not yield exactly one row.
	ErrArgUnresolved = rt.ErrArgUnresolved
	// ErrCommittedResultUnreadable is wrapped (with errors.Is) by the error of a single-round-trip pipeline
	// whose own transaction COMMITTED, as the server confirmed, while the result of one of its operations
	// could not be read into Go afterwards (a scan or decoding error: the batch's answers are read once it
	// is complete). Everything the pipeline wrote is durable; the error also wraps the read error, it is not
	// a *CommitError (the outcome is known) and it is never retried. The sequential path reads each result
	// before its COMMIT, so the same failure there rolls the transaction back (DOCS, Known divergences).
	ErrCommittedResultUnreadable = rt.ErrCommittedResultUnreadable
	// ErrFlushInPipelineTx is returned by the Flush of a Pipeline when called from inside a PipelineTx
	// callback: the transaction flushes the pipeline itself once the callback returns.
	ErrFlushInPipelineTx = rt.ErrFlushInPipelineTx
	// ErrLastInsertIDNotAvailable is what LastInsertId of the sql.Result of an ExecFuture reports when the
	// operation ran on the single-round-trip path: the wire drivers read the affected-row count of every
	// operation, not the generated key. Use RETURNING (PostgreSQL, MariaDB), or read the key back with a
	// SELECT, or run the statement outside a pipeline.
	ErrLastInsertIDNotAvailable = rt.ErrLastInsertIDNotAvailable
)

// AssertionError is the error returned when AssertRows/AssertFound fails; errors.Is(err,
// ErrAssertionFailed) is true for it. Its fields are Statement, Op (the failing operation's position in
// the pipeline's queue), Label, Want, Got and GotKnown.
type AssertionError = rt.AssertionError

// ArgError is the error of an operation whose forwarded argument has no value: its producer did not
// yield exactly one row (RowFuture.Arg) or did not affect exactly one row with a generated id
// (ExecFuture.LastInsertIDArg). errors.Is(err, ErrArgUnresolved) is true for it. Its fields name the
// consuming operation (Statement, Op, Label) and the producing one (Producer, ProducerOp,
// ProducerLabel), the producer's row count (Got, GotKnown) and LastInsertID.
type ArgError = rt.ArgError

// CollectionTooLargeError is the error a non-decomposable statement, or any one-collection statement
// queued on a pipeline, returns when its collection holds more items than one statement can carry (Limit,
// see WithMaxBatchParams); errors.Is(err, ErrCollectionTooLarge) is true for it. Its fields are
// Statement, Items, Limit and Pipeline.
type CollectionTooLargeError = rt.CollectionTooLargeError

// CommitError wraps an error returned by the COMMIT of a single-round-trip transaction. It unwraps to the
// driver error (its field Err), so errors.As and errors.Is keep working.
type CommitError = rt.CommitError

// PipelineRanError is the error of an operation queued on a pipeline that already ran;
// errors.Is(err, ErrPipelineRan) is true for it. Its fields are Statement and Op.
type PipelineRanError = rt.PipelineRanError

// BatchExecResult is the sql.Result of a chunked exec statement: the sum of RowsAffected over the chunks
// and the LastInsertId of the final one.
type BatchExecResult = rt.BatchExecResult

// CacheStats is the telemetry of a generated Queries' statement cache (Queries.CacheStats): hits, misses,
// promotions, evictions and the number of single-round-trip and sequential pipelines. The fields are
// documented where the type is declared, in package rt.
type CacheStats = rt.CacheStats

// CacheOption configures the statement cache of a generated Queries (New); see WithMaxPreparedStmts,
// WithMaxSQLVariants and WithMaxBatchParams.
type CacheOption = rt.CacheOption

// WithMaxPreparedStmts bounds the number of prepared statements the cache keeps open.
func WithMaxPreparedStmts(n int) CacheOption { return rt.WithMaxPreparedStmts(n) }

// WithMaxSQLVariants bounds the number of distinct rendered SQL texts the cache remembers.
func WithMaxSQLVariants(n int) CacheOption { return rt.WithMaxSQLVariants(n) }

// WithMaxBatchParams bounds the number of bind parameters of one statement of a chunked batch (the
// default is the engine's limit).
func WithMaxBatchParams(n int) CacheOption { return rt.WithMaxBatchParams(n) }

// TxOption configures InTx and PipelineTx; see WithTxRetry.
type TxOption = rt.TxOption

// TxRetryPolicy configures the automatic retries of a transaction that fails with a transient conflict:
// MaxRetries, BaseDelay and MaxDelay (exponential backoff).
type TxRetryPolicy = rt.TxRetryPolicy

// DefaultRetryPolicy returns the standard production retry policy for serialization failures and deadlocks.
func DefaultRetryPolicy() TxRetryPolicy { return rt.DefaultRetryPolicy() }

// WithTxRetry makes InTx and PipelineTx retry the whole transaction when it fails with a transient
// conflict, according to policy.
func WithTxRetry(policy TxRetryPolicy) TxOption { return rt.WithTxRetry(policy) }

// IsRetryableTxError reports whether err is a transient deadlock, lock timeout, or serialization
// failure safe to retry. Transport drops during Commit are never retried.
func IsRetryableTxError(err error, duringCommit bool) bool {
	return rt.IsRetryableTxError(err, duringCommit)
}

// Query is a composable SQL query with bound typed parameters, made by a generated <Name>Query
// constructor and passed to a :name:sqlgen.Query parameter of a statement of any generated package of
// the same engine. It is immutable and cannot be built by hand: the zero Query is invalid
// (ErrUninitializedQuery), which its IsValid method reports.
type Query = rt.Query

// Arg is a pipeline argument: a plain value (Val) or a value forwarded from an earlier operation of the
// same pipeline (RowFuture.Arg, ExecFuture.LastInsertIDArg). The zero Arg is the plain zero value of T.
type Arg[T any] = rt.Arg[T]

// Val returns a plain-value Arg.
func Val[T any](v T) Arg[T] { return rt.Val(v) }

// WrapConnector wraps a database/sql/driver.Connector so that transactions (*sql.Tx) can flush
// PipelineTx batches in a single network round-trip when the underlying driver.Conn implements the
// single-round-trip contract of package runtime/wire. Wrapping a connector it returned again returns it
// unchanged.
func WrapConnector(base driver.Connector) driver.Connector { return rt.WrapConnector(base) }
