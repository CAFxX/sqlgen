package genrt

// The futures of queued operations: their results, and the assertions and conditions over them.

import (
	"database/sql"
	"errors"
	"strconv"
)

// ExecFuture represents the pending result of an exec statement queued in a Pipeline.
type ExecFuture struct {
	pl      *Pipeline
	op      *PipelineOp
	res     sql.Result
	skipped bool
	err     error
	ref     *argRef // LastInsertIDArg
}

// AssertRows requires the operation to affect exactly n rows (rows affected for an exec, rows returned for a query), rolling back with ErrAssertionFailed otherwise.
func (f *ExecFuture) AssertRows(n int64) *ExecFuture {
	f.op.Decorators.AssertRows = n
	return f
}

// Label names the operation for error reports: a failed assertion on it returns an *AssertionError whose
// Label field (and message) carry label, next to the operation's queue position (AssertionError.Op).
func (f *ExecFuture) Label(label string) *ExecFuture {
	f.op.label = label
	return f
}

// AssertFound requires the operation to affect exactly 1 row.
func (f *ExecFuture) AssertFound() *ExecFuture {
	f.op.Decorators.AssertRows = 1
	return f
}

func (f *ExecFuture) RowsEq(n int64) PipelineCond {
	return PipelineCond{kind: condRowsEq, op: f.op, threshold: n}
}

func (f *ExecFuture) RowsGt(n int64) PipelineCond {
	return PipelineCond{kind: condRowsGt, op: f.op, threshold: n}
}

func (f *ExecFuture) RowsGe(n int64) PipelineCond {
	return PipelineCond{kind: condRowsGe, op: f.op, threshold: n}
}

func (f *ExecFuture) RowsLt(n int64) PipelineCond {
	return PipelineCond{kind: condRowsLt, op: f.op, threshold: n}
}

func (f *ExecFuture) RowsLe(n int64) PipelineCond {
	return PipelineCond{kind: condRowsLe, op: f.op, threshold: n}
}

func (f *ExecFuture) Found() PipelineCond {
	return PipelineCond{kind: condRowsGt, op: f.op, threshold: 0}
}

func (f *ExecFuture) NotFound() PipelineCond {
	return PipelineCond{kind: condRowsEq, op: f.op, threshold: 0}
}

// futureErr is what a future reports instead of a result: ErrFutureNotReady before its pipeline has
// flushed, the *RolledBackError of a Try block that was rolled back (ErrBranchNotTaken in an Else that did not
// run) and, when the flush failed, the operation's own error or else the pipeline's. A failed pipeline
// committed nothing, and the single-round-trip paths do not deliver the results of a failed batch, so no
// future of it reports a result (the same on every path).
//
// An operation queued after its pipeline ran reports its own *PipelineRanError (ErrPipelineRan) instead.
func futureErr(pl *Pipeline, op *PipelineOp, own error) error {
	switch {
	case pl == nil:
		return nil
	case op != nil && op.queueErr != nil:
		return op.queueErr
	case !pl.flushed:
		return ErrFutureNotReady
	case pl.failErr != nil && own != nil:
		return own
	case pl.failErr != nil:
		return pl.failErr
	case pl.tries == nil || op == nil:
		return nil
	}
	return pl.placeOf(op.opIdx).fate()
}

// Result returns the sql.Result of the operation after the pipeline has flushed (ErrFutureNotReady before).
func (f *ExecFuture) Result() (sql.Result, error) {
	if err := futureErr(f.pl, f.op, f.err); err != nil {
		return nil, err
	}
	if f.skipped {
		return nil, ErrBranchNotTaken
	}
	if f.err != nil {
		return nil, f.err
	}
	if f.res != nil {
		return f.res, nil
	}
	if f.pl.engine == 0 && f.op.noOp { // nothing ever said which engine: no key to report, whichever it is
		return BatchExecResult{lastInsertIDErr: ErrLastInsertIDNotAvailable}, nil
	}
	id, err := f.op.wireLastInsertID(f.pl.dialect)
	return BatchExecResult{rowsAffected: f.op.RowCount, lastInsertID: id, lastInsertIDErr: err}, nil
}

// wireLastInsertID is the LastInsertId of an operation that ran on a single-round-trip path (or had nothing
// to run): the key the MySQL-family batch read back, 0 for a statement that generates none, and
// ErrLastInsertIDNotAvailable where there is none to report (the $N dialects, whichever way the statement
// ran).
func (op *PipelineOp) wireLastInsertID(d Dialect) (int64, error) {
	switch {
	case d == DialectDollar:
		return 0, ErrLastInsertIDNotAvailable
	case op.lastIDKnown:
		return op.lastID, nil
	case op.noOp:
		return 0, nil
	}
	return 0, ErrLastInsertIDNotAvailable
}

// noLastInsertID is the sql.Result of an exec the sequential path ran on a $N dialect: the driver's own
// LastInsertId error (pgx: "not supported") is replaced by ErrLastInsertIDNotAvailable, which the wire path
// reports as well.
type noLastInsertID struct{ sql.Result }

func (noLastInsertID) LastInsertId() (int64, error) { return 0, ErrLastInsertIDNotAvailable }

// ErrLastInsertIDNotAvailable is what LastInsertId of the sql.Result of an ExecFuture reports when there is
// no generated key to report: the $N dialects (PostgreSQL, CockroachDB, YugabyteDB) have none, on every path.
// Use INSERT ... RETURNING, or read the key back with a SELECT.
var ErrLastInsertIDNotAvailable = errors.New("sqlgen: LastInsertId is not available on the $N dialects (PostgreSQL, CockroachDB, YugabyteDB); use INSERT ... RETURNING")

// RowsAffected returns the number of rows affected by the operation after the pipeline has flushed
// (ErrFutureNotReady before).
func (f *ExecFuture) RowsAffected() (int64, error) {
	if err := futureErr(f.pl, f.op, f.err); err != nil {
		return 0, err
	}
	if f.skipped {
		return 0, ErrBranchNotTaken
	}
	if f.err != nil {
		return 0, f.err
	}
	return f.op.RowCount, nil
}

// RowFuture represents the pending result of a single-row ("one") statement queued in a Pipeline.
type RowFuture[T any] struct {
	pl      *Pipeline
	op      *PipelineOp
	val     T
	found   bool
	skipped bool
	err     error
	ref     *argRef // Arg
}

// AssertFound requires the query to return a row, rolling back with ErrAssertionFailed otherwise. The row
// count of a one operation is 0 or 1 whatever its statement matches (the future holds the first row); to
// count rows, declare the statement kind: many.
func (f *RowFuture[T]) AssertFound() *RowFuture[T] {
	f.op.Decorators.AssertRows = 1
	return f
}

// AssertRows requires the query to return n rows (0 or 1, see AssertFound).
func (f *RowFuture[T]) AssertRows(n int64) *RowFuture[T] {
	f.op.Decorators.AssertRows = n
	return f
}

// Label names the operation for error reports: a failed assertion on it returns an *AssertionError whose
// Label field (and message) carry label, next to the operation's queue position (AssertionError.Op).
func (f *RowFuture[T]) Label(label string) *RowFuture[T] {
	f.op.label = label
	return f
}

func (f *RowFuture[T]) RowsEq(n int64) PipelineCond {
	return PipelineCond{kind: condRowsEq, op: f.op, threshold: n}
}

func (f *RowFuture[T]) RowsGt(n int64) PipelineCond {
	return PipelineCond{kind: condRowsGt, op: f.op, threshold: n}
}

func (f *RowFuture[T]) RowsGe(n int64) PipelineCond {
	return PipelineCond{kind: condRowsGe, op: f.op, threshold: n}
}

func (f *RowFuture[T]) RowsLt(n int64) PipelineCond {
	return PipelineCond{kind: condRowsLt, op: f.op, threshold: n}
}

func (f *RowFuture[T]) RowsLe(n int64) PipelineCond {
	return PipelineCond{kind: condRowsLe, op: f.op, threshold: n}
}

func (f *RowFuture[T]) Found() PipelineCond {
	return PipelineCond{kind: condRowsGt, op: f.op, threshold: 0}
}

func (f *RowFuture[T]) NotFound() PipelineCond {
	return PipelineCond{kind: condRowsEq, op: f.op, threshold: 0}
}

// CondOf is what the method of a condition declared in a statement's sqlgen.yaml calls: true when the
// operation returned its row and sqlPred is TRUE for it (NULL counts as false). sqlPred is a boolean SQL
// expression the generator wrote as a constant, evaluated by the server in the scope of the statement's
// output column list, with a PredMarker byte where each entry of args goes (the generator placed them;
// SQL text never holds that byte, and the renderer never searches the text for anything else).
// The statement returns it as one more (hidden) column on every path, so the condition is decided in the
// same round trip as the statement. desc is the descriptor of the statement the condition was declared on:
// a future of another statement fails the pipeline's build with ErrInvalidArgument naming both
// statements, before anything is sent.
func (f *RowFuture[T]) CondOf(desc *QueryDescriptor, sqlPred string, args ...any) PipelineCond {
	if f == nil {
		return PipelineCond{kind: condColPred}
	}
	if !condFuture(f.pl, f.op, desc) {
		return PipelineCond{kind: condColPred, op: f.op}
	}
	return colPredCond(f.pl, f.op, sqlPred, args)
}

// condFuture reports whether op is an operation of the statement desc (a condition of one statement
// applied to the future of another is recorded as the pipeline's build error). A multi-row NoOp stands
// for its statement: whether a call is refused does not depend on whether its collection was empty.
func condFuture(pl *Pipeline, op *PipelineOp, desc *QueryDescriptor) bool {
	if op == nil {
		return true
	}
	of := op.Desc
	if op.noOp {
		of = op.noOpDesc
	}
	if of == nil || of == desc {
		return true
	}
	if pl != nil {
		pl.setBuildError(invalidArgument("a condition declared on statement " + strconv.Quote(qualify(desc.Package, desc.Name)) +
			" was applied to a future of statement " + strconv.Quote(qualify(of.Package, of.Name)) + "; use the conditions of the statement that produced the future"))
	}
	return false
}

// Get returns the scanned row after the pipeline has flushed (ErrFutureNotReady before, sql.ErrNoRows
// when the flushed statement matched no row).
func (f *RowFuture[T]) Get() (T, error) {
	var zero T
	if err := futureErr(f.pl, f.op, f.err); err != nil {
		return zero, err
	}
	if f.skipped {
		return zero, ErrBranchNotTaken
	}
	if f.err != nil {
		return zero, f.err
	}
	if !f.found {
		return zero, sql.ErrNoRows
	}
	return f.val, nil
}

// SliceFuture represents the pending result of a multi-row ("many") statement queued in a Pipeline.
type SliceFuture[T any] struct {
	pl      *Pipeline
	op      *PipelineOp
	vals    []T
	skipped bool
	err     error
}

// AssertFound requires the query to return 1 row.
func (f *SliceFuture[T]) AssertFound() *SliceFuture[T] {
	f.op.Decorators.AssertRows = 1
	return f
}

// AssertRows requires the query to return exactly n rows.
func (f *SliceFuture[T]) AssertRows(n int64) *SliceFuture[T] {
	f.op.Decorators.AssertRows = n
	return f
}

// Label names the operation for error reports: a failed assertion on it returns an *AssertionError whose
// Label field (and message) carry label, next to the operation's queue position (AssertionError.Op).
func (f *SliceFuture[T]) Label(label string) *SliceFuture[T] {
	f.op.label = label
	return f
}

func (f *SliceFuture[T]) RowsEq(n int64) PipelineCond {
	return PipelineCond{kind: condRowsEq, op: f.op, threshold: n}
}

func (f *SliceFuture[T]) RowsGt(n int64) PipelineCond {
	return PipelineCond{kind: condRowsGt, op: f.op, threshold: n}
}

func (f *SliceFuture[T]) RowsGe(n int64) PipelineCond {
	return PipelineCond{kind: condRowsGe, op: f.op, threshold: n}
}

func (f *SliceFuture[T]) RowsLt(n int64) PipelineCond {
	return PipelineCond{kind: condRowsLt, op: f.op, threshold: n}
}

func (f *SliceFuture[T]) RowsLe(n int64) PipelineCond {
	return PipelineCond{kind: condRowsLe, op: f.op, threshold: n}
}

func (f *SliceFuture[T]) Found() PipelineCond {
	return PipelineCond{kind: condRowsGt, op: f.op, threshold: 0}
}

func (f *SliceFuture[T]) NotFound() PipelineCond {
	return PipelineCond{kind: condRowsEq, op: f.op, threshold: 0}
}

// CondOf is RowFuture.CondOf for the rows of a "many" statement: true when the operation returned at least
// one row and the condition holds for every row.
func (f *SliceFuture[T]) CondOf(desc *QueryDescriptor, sqlPred string, args ...any) PipelineCond {
	if f == nil {
		return PipelineCond{kind: condColPred}
	}
	if !condFuture(f.pl, f.op, desc) {
		return PipelineCond{kind: condColPred, op: f.op}
	}
	return colPredCond(f.pl, f.op, sqlPred, args)
}

// Get returns the scanned slice of rows after the pipeline has flushed (ErrFutureNotReady before).
func (f *SliceFuture[T]) Get() ([]T, error) {
	if err := futureErr(f.pl, f.op, f.err); err != nil {
		return nil, err
	}
	if f.skipped {
		return nil, ErrBranchNotTaken
	}
	if f.err != nil {
		return nil, f.err
	}
	return f.vals, nil
}
