// Package wire is the contract a database driver implements to run a sqlgen pipeline in a single
// network round trip. Applications never import it: the user-facing API lives in package sqlgen and the
// plumbing shared with generated code in genrt; this package is for the authors of wire drivers
// (pgxwire, mysqlwire and your own). DefaultMaxIdleConns is the one exception: it states the pool default of
// pgxwire.OpenDB and mysqlwire.OpenDB.
//
// A driver connection implements Pipeliner, TxPipeliner or both, and optionally Flavored (a Pipeliner
// that also serves user-managed transactions sits behind a connector wrapped with sqlgen.WrapConnector;
// a TxPipeliner is found on any pooled connection). The runtime discovers them by
// structural type assertion, so the interfaces below are the documentation of the contract rather than
// a dependency of the runtime: a connection that has the methods is used, whichever package declared
// the interface. The data a driver receives and fills in (genrt.PipelineOp, genrt.ProducedCond,
// genrt.WireResultKind, genrt.WireFlavor, genrt.CommitError, genrt.ErrWireNotApplicable,
// genrt.TranslateWireError, genrt.RenderMySQLBatch, ...) is owned by the pipeline core and stays in
// package genrt (which has no API promise), because the core mutates it and cannot import this package.
package wire

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"runtime"

	"github.com/CAFxX/sqlgen/genrt"
)

// DefaultMaxIdleConns is the number of idle connections the pools a wire driver opens keep (pgxwire.OpenDB,
// mysqlwire.OpenDB): max(4, GOMAXPROCS), a default that grows with the machine, where database/sql keeps 2. Each
// connection a pool closes and opens again costs the turns of connecting, and of whatever the driver reads or
// prepares per connection, before its next statement. Callers waiting on the database are not bounded by it;
// SetMaxIdleConns overrides it, and SetMaxOpenConns below it lowers it too.
func DefaultMaxIdleConns() int { return max(4, runtime.GOMAXPROCS(0)) }

// Pipeliner is implemented by driver connections capable of executing a batch of
// genrt.PipelineOp statements in a single network round-trip.
//
// ExecPipeline runs the operations in the transaction the connection is in (a user-managed
// *sql.Tx; the caller commits or rolls back) or, on an idle connection, atomically in a transaction of
// its own. In a user-managed transaction a failed assertion or Abort (the errors genrt.TranslateWireError
// maps) must leave the transaction usable, with the work of the operations before the failing one
// kept, as the sequential path does; a database error of the caller's own statement need not. The
// conditions recorded by set_config(..., true) need an explicit transaction block on some engines
// (CockroachDB), so an implementation should open one itself rather than rely on the implicit
// transaction of a Sync. It returns genrt.ErrWireNotApplicable, before sending anything, when it
// cannot run this batch: the runtime then falls back to the sequential path. Connections that can also
// fold BEGIN and COMMIT into the same round-trip should implement TxPipeliner too.
type Pipeliner interface {
	ExecPipeline(ctx context.Context, ops []genrt.PipelineOp) error
}

// PreamblePipeliner is implemented by a Pipeliner that can run utility statements ahead of the operations in
// the same round trip: the SAVEPOINT and RELEASE SAVEPOINT statements of nested transactions, in a transaction
// the connection is in. Without it the runtime sends the savepoints on their own, one round trip each, before
// ExecPipeline.
//
// ExecPipelineAfter is ExecPipeline with pre.SQL run first, in order. A statement of pre that fails fails the
// batch: nothing after it runs. The implementation sets pre.Sent before anything of the batch can reach the
// server and clears it again when it knows that nothing did, and sets pre.Done to the number of statements of
// pre.SQL the server completed, whatever happens afterwards (a failing operation, or a batch declined with
// genrt.ErrWireNotApplicable, which then must leave those statements in effect). A batch that was sent without all
// of pre completing dooms the transaction.
type PreamblePipeliner interface {
	Pipeliner
	ExecPipelineAfter(ctx context.Context, pre *genrt.Preamble, ops []genrt.PipelineOp) error
}

// TxPipeliner is implemented by driver connections that can run a complete transaction -- BEGIN
// (with the isolation level and read-only mode of txOpts), every queued operation, COMMIT -- in a single
// network round-trip. The runtime prefers it over Pipeliner whenever it owns the transaction
// (PipelineTx, and a standalone Pipeline.Flush), because with a Pipeliner alone BEGIN and COMMIT are
// two more round-trips.
//
// ExecTxPipeline must deliver op results exactly as Pipeliner.ExecPipeline does. When it returns an
// error the transaction must no longer be open on the connection (the implementation rolls it back, which
// may cost one extra round-trip on this error path only) and the connection must be reusable or report
// itself invalid so the pool discards it. An error raised by the COMMIT itself (for example a
// serialization failure), and any failure that leaves the COMMIT unconfirmed although it may have reached the
// server (a transport or context error once the batch was sent, a server error that cannot be placed before
// the COMMIT), must be wrapped in a *genrt.CommitError: the runtime then reports it as
// sqlgen.ErrCommitOutcomeUnknown, and never retries it, unless the wrapped error proves that nothing was
// committed; a driver that knows the outcome is open although the error's code would prove a rollback wraps one
// that already matches genrt.ErrCommitOutcomeUnknown. A statement's error, and a failure before anything was sent,
// must not be wrapped; neither must a failure after the server confirmed the COMMIT (a result that cannot be
// read, a connection lost behind the confirmation), which wraps genrt.ErrCommittedResultUnreadable. Only an error
// of a batch of which nothing was sent may match driver.ErrBadConn without being wrapped in either. Any other
// lost connection left unwrapped says that no COMMIT can have reached the server, and WithTxRetry runs the
// transaction again. The same holds for a Pipeliner that begins and commits a transaction of its own because the
// connection was in none. A failure to convert an argument ahead of sending also matches genrt.ErrInvalidArgument,
// so that what a driver.Valuer says is never taken for the database's.
type TxPipeliner interface {
	ExecTxPipeline(ctx context.Context, txOpts *sql.TxOptions, ops []genrt.PipelineOp) error
}

// ParamDescriber is implemented by a genrt.WireFlavorPostgres Pipeliner / TxPipeliner to tell the
// runtime which type the server gives each parameter ($1, $2, ...) of each statement in sqls, as a SQL type
// name usable in a cast ("int8", "timestamp", "my_enum", "int4[]"; "" for a type it cannot name). The
// statements are the plain statements of operations whose single-round-trip rendering needs those types:
// a forwarded value (genrt.Arg) reaches its statement as text, and the rows of a gated multi-row INSERT
// are a CTE's VALUES, which the server does not type by the target columns; both are cast. A number whose
// text means another value than a prepared statement binds for its type (a float32 for a double precision
// parameter, a float beyond float32 for a real one) is bound as there. The
// runtime asks once per statement shape and caches the answer. DescribeParams must not execute anything,
// and must leave a transaction the connection is in usable when it fails. An error, or a connection without
// this interface when the types are needed, makes the runtime run that pipeline sequentially. A batch is
// sent once more when the operation that failed it (the one the driver passed to genrt.TranslateWireError,
// which records the error on it) cast with a cached description that, asked again, differs.
//
// RoundsFloat4OnlyInBinary says whether the server rounds a float4 parameter to float32 precision only when
// it arrives in the binary format (CockroachDB, which keeps a REAL as a float64; PostgreSQL rounds every
// float4). Where it does, the runtime binds a number for a float4 parameter as the float64 of the float32
// the sequential path sends, and runs on the sequential path a pipeline that forwards a value into one. A
// connection without this interface is assumed to be of such a server: a wrapper forwards both methods or
// loses the single round trip for every pipeline with a number that float32 does not hold exactly.
type ParamDescriber interface {
	DescribeParams(ctx context.Context, sqls []string) ([][]string, error)
	RoundsFloat4OnlyInBinary() bool
}

// TryPipeliner is implemented by a Pipeliner / TxPipeliner that runs the Try blocks of a pipeline in its batch;
// RunsTryBlocks reports whether this connection does. Without it a pipeline with a Try block runs sequentially
// (genrt.FallbackTry).
//
// On the genrt.WireFlavorMySQL flavor the blocks are part of the text genrt.RenderMySQLBatch renders. On a server that
// cannot prepare ROLLBACK TO SAVEPOINT (genrt.MySQLFlavor.PreparesSavepoints false), the end of a block that is
// rolled back stops the batch with an error, and the driver goes on with the text genrt.MySQLBatch.TryResume
// returns. Between those round trips the transaction is open on the connection: a driver that does not go on (its
// context ended, the next round trip failed) rolls it back, or closes the connection, before it reports the error,
// so that the next batch's START TRANSACTION does not commit it.
//
// On the genrt.WireFlavorPostgres flavor the runtime renders the blocks into statements that travel with the
// operations (genrt.PipelineOp.Try, genrt.WireTry, genrt.TryStep): the driver sends them in place, ends each segment of
// the batch with a Sync where a genrt.TryStepSync says so (one write, one round trip; the server skips the rest of
// a segment after an error), and reads the results in order. An error that genrt.TryStep.Caught accepts, and the
// failure of the statement that starts a segment while the batch recovers from one because its savepoint does
// not exist (SQLSTATE 3B001), are expected; the first other error fails the batch as a statement's error does,
// and the operations the server skipped are not delivered.
// In a transaction the caller began, a failure of an operation or a step in a block's body that leaves the
// transaction aborted is undone as far as genrt.WireTry.Undo (genrt.TryStep.Undo), and a failed assertion or Abort no block catches releases the outermost block savepoint
// still open when the driver has no savepoint of its own before it (genrt.TryStepOpen).
type TryPipeliner interface {
	RunsTryBlocks() bool
}

// Flavored is optionally implemented by a Pipeliner / TxPipeliner to tell the runtime which rendering
// it needs. A connection without it is genrt.WireFlavorPostgres.
type Flavored interface {
	WireFlavor() genrt.WireFlavor
}

// TurnCounting is optionally implemented by a connection that counts its network turns for sqlgen's observer
// (sqlgen.WithObserver, Trace.Turns): it makes a genrt.TurnCounter with the context of its connect and counts its
// network connection through it (TurnCounter.Conn). A connection behind sqlgen.WrapConnector has the counter
// pointed at the unit of work that uses it, at every call that has a context. Without it, Traces of its units
// say that their turns are unknown.
type TurnCounting interface {
	TurnCounter() *genrt.TurnCounter
}

// RowsFromDriverRows wraps a low-level driver.Rows in a standard *sql.Rows, so a Pipeliner can hand a
// result set to a future's scanner. The *sql.Rows must be closed by the caller.
func RowsFromDriverRows(ctx context.Context, dRows driver.Rows) (*sql.Rows, error) {
	return rowsDB.QueryContext(context.WithValue(ctx, rowsCtxKey{}, dRows), "wire")
}

type rowsCtxKey struct{}

type rowsConnector struct{}

func (rowsConnector) Connect(context.Context) (driver.Conn, error) { return rowsConn{}, nil }
func (rowsConnector) Driver() driver.Driver                        { return nil }

type rowsConn struct{}

func (rowsConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (rowsConn) Close() error                        { return nil }
func (rowsConn) Begin() (driver.Tx, error)           { return nil, driver.ErrSkip }

func (rowsConn) QueryContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	r, ok := ctx.Value(rowsCtxKey{}).(driver.Rows)
	if !ok || r == nil {
		return nil, driver.ErrSkip
	}
	return r, nil
}

var rowsDB = sql.OpenDB(rowsConnector{})
