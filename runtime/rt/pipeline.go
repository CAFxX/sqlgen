package rt

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// CondKind identifies the type of boolean predicate in a PipelineCond AST.
type CondKind uint8

const (
	CondRowsEq CondKind = iota
	CondRowsGt
	CondRowsGe
	CondRowsLt
	CondRowsLe
	CondColPred
	CondAnd
	CondOr
	CondNot
	CondTryCommitted
	CondTryRolledBack
)

// PipelineCond represents a composable boolean condition over a pipelined operation's result.
// Constructing PipelineCond values never performs string formatting or heap string builder allocations.
type PipelineCond struct {
	kind      CondKind
	op        *PipelineOp
	threshold int64
	// col is the condition predicate of a CondColPred leaf: the 1-based index into Op.Input.ColPreds,
	// whose value the operation's statement returns as its column _sqlgen_wc<col> (0: none, false).
	col   int
	left  *PipelineCond
	right *PipelineCond
	// block is the Try block of a CondTryCommitted or CondTryRolledBack leaf. No operation produces a
	// condition with such a leaf (OpDecorators.ProduceCond): its gates carry it, and its other leaves are
	// recorded by their operations.
	block *tryBlock
	// recorded is set only on the leaves of a condition bound by Pipeline.If whose operation is NOT the
	// operation that evaluates the condition (the latest one of a compound): it is the ID under which
	// that leaf's own operation recorded the leaf's value server-side (OpDecorators.LeafRecs). The
	// evaluating statement reads the recorded value instead of looking at its own rows.
	recorded int
}

// And combines c and other with a logical AND.
func (c PipelineCond) And(other PipelineCond) PipelineCond {
	l := c
	r := other
	return PipelineCond{
		kind:  CondAnd,
		op:    latestOp(l.op, r.op),
		left:  &l,
		right: &r,
	}
}

// Or combines c and other with a logical OR.
func (c PipelineCond) Or(other PipelineCond) PipelineCond {
	l := c
	r := other
	return PipelineCond{
		kind:  CondOr,
		op:    latestOp(l.op, r.op),
		left:  &l,
		right: &r,
	}
}

// Not negates c.
func (c PipelineCond) Not() PipelineCond {
	l := c
	return PipelineCond{
		kind: CondNot,
		op:   l.op,
		left: &l,
	}
}

func latestOp(a, b *PipelineOp) *PipelineOp {
	if a == nil {
		return b
	}
	if b == nil || a.opIdx >= b.opIdx {
		return a
	}
	return b
}

// eval evaluates the condition in Go for sequential fallback mode and post-scan wire mode.
func (c *PipelineCond) eval() bool {
	if c == nil {
		return false
	}
	switch c.kind {
	case CondRowsEq:
		return c.op != nil && !c.op.Skipped && c.op.RowCount == c.threshold
	case CondRowsGt:
		return c.op != nil && !c.op.Skipped && c.op.RowCount > c.threshold
	case CondRowsGe:
		return c.op != nil && !c.op.Skipped && c.op.RowCount >= c.threshold
	case CondRowsLt:
		return c.op != nil && !c.op.Skipped && c.op.RowCount < c.threshold
	case CondRowsLe:
		return c.op != nil && !c.op.Skipped && c.op.RowCount <= c.threshold
	case CondColPred:
		return c.op != nil && !c.op.Skipped && c.op.colPredHolds(c.col)
	case CondAnd:
		return c.left.eval() && c.right.eval()
	case CondOr:
		return c.left.eval() || c.right.eval()
	case CondNot:
		return !c.left.eval()
	case CondTryCommitted:
		return c.block.outcome == blockCommitted
	case CondTryRolledBack:
		return c.block.outcome == blockRolledBack
	default:
		return false
	}
}

// ValidPipeline reports whether p is a pipeline made by NewPipeline or RunPipelineTx (or an If arm handle of
// one): neither nil nor the zero value. Used by generated WrapPipeline.
func ValidPipeline(p *Pipeline) bool { return p != nil && p.pipelineState != nil }

// EvalCond evaluates c in Go, for a wire driver (or a test double of one) that has to decide a condition
// itself, as the sequential path does.
func EvalCond(c *PipelineCond) bool { return c.eval() }

// ProducedCond represents an additional boolean condition evaluated after a PipelineOp completes.
type ProducedCond struct {
	CondID int
	Cond   *PipelineCond
	// Val and Set are filled in by a wire driver that read the condition back from the server (as
	// PipelineOp.CondVal / CondSet are for the first condition). When Set is false the condition is
	// evaluated in Go after the results were scanned.
	Val, Set bool
}

// PipelineOp represents a single queued operation inside a Pipeline or PipelineTx.
type PipelineOp struct {
	opIdx int    // position in the pipeline's queue (AssertionError.Op)
	label string // set by the future's Label (AssertionError.Label)
	// argsRewritten is set when renderPipelineBatch replaced Args for the wire (condition arguments appended,
	// forwarded values removed); origArgs are the operation's own arguments, restored by dropCondArgs.
	argsRewritten bool
	origArgs      []any
	// nRefs is the number of forwarded values among Args (BindForwarded); countRows is set on a producer
	// whose value is forwarded (RowFuture.Arg): the sequential path then counts every row it returns, so
	// that "more than one row" is detected as on the single-round-trip paths.
	nRefs     int
	countRows bool
	// described is the cached description of the parameter types the operation was last rendered with, nil
	// when it needed none or they were described for that very batch.
	described  *paramShape
	StmtID     uint32
	Desc       *QueryDescriptor
	Input      RenderInput
	Decorators OpDecorators
	ExtraConds []ProducedCond
	Key        VariantKey
	FastSlot   *atomic.Pointer[ManagedStmt]
	SQL        string
	Args       []any
	// CheckSQL, set by renderPipelineBatch (PostgreSQL flavor) on an operation that uses forwarded values,
	// is a statement the driver must send right before SQL, inside the same batch: it fails with a marked
	// error (TranslateWireError makes an *ArgError of it) when the operation would run and a forwarded value
	// is unresolved. Inside a transaction the caller began, take the operation's savepoint before it.
	CheckSQL string
	// Try is set by renderPipelineBatch (PostgreSQL flavor) in a pipeline with Try blocks, on an operation the
	// statements of the blocks travel with or whose verdicts a block catches (see WireTry); nil otherwise.
	Try *WireTry
	// tries are the Try blocks of the pipeline, set on every operation of one that has any when it runs:
	// RenderMySQLBatch lowers them (mysql_try.go). nil without blocks.
	tries *tries
	// colFail[k] is set when a row the statement returned had a value other than 1 in its condition column
	// _sqlgen_wc<k+1> (Input.ColPreds[k]); reset whenever the statement's rows are scanned again.
	colFail       []bool
	argBuf        *[]any
	HasResultCols bool
	IsSingleRow   bool
	// NoOp marks an operation that has nothing to send: a statement whose multi-row VALUES collection was
	// empty (see QueueExecNoop). It never reaches a wire driver; its result is zero rows, no error.
	NoOp bool
	// noOpDesc is the statement a multi-row NoOp stands for (Desc is nil: nothing is sent); conditions
	// declared on another statement are refused on it.
	noOpDesc     *QueryDescriptor
	ExecSeq      func(ctx context.Context, p *Pipeline, op *PipelineOp) error
	ScanWireRows func(rows *sql.Rows) (int64, error)
	OnSkipped    func()
	OnDone       func(rowCount int64, err error)
	AbortErr     error
	RowCount     int64
	// matched is, on the sequential path, the number of rows the statement of a producer matched (RowCount
	// of a one operation is at most 1): its value is forwarded only when that is exactly one.
	matched int64
	// lastID / lastIDKnown: the generated key of an INSERT that ran on the MySQL-family single-round-trip
	// path (read back in the batch's summary row), or 0 for a statement that generates none. Unknown (false)
	// where the path has no such value (the $N dialects).
	lastID      int64
	lastIDKnown bool
	Skipped     bool
	CondVal     bool
	CondSet     bool
	Err         error
	// overflowGuard is set by renderPipelineBatch for an operation whose guard was rendered for the
	// question dialect (SQLite, which the example suites use to simulate a wire driver): that dialect
	// cannot carry a marker in an error message, its guard is a constant integer overflow, and
	// TranslateWireError recognises that overflow instead of a marker.
	overflowGuard bool
	// queueErr is set on an operation queued after its pipeline ran (ErrPipelineRan): it never runs and
	// its future reports this error.
	queueErr error
}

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
	return PipelineCond{kind: CondRowsEq, op: f.op, threshold: n}
}

func (f *ExecFuture) RowsGt(n int64) PipelineCond {
	return PipelineCond{kind: CondRowsGt, op: f.op, threshold: n}
}

func (f *ExecFuture) RowsGe(n int64) PipelineCond {
	return PipelineCond{kind: CondRowsGe, op: f.op, threshold: n}
}

func (f *ExecFuture) RowsLt(n int64) PipelineCond {
	return PipelineCond{kind: CondRowsLt, op: f.op, threshold: n}
}

func (f *ExecFuture) RowsLe(n int64) PipelineCond {
	return PipelineCond{kind: CondRowsLe, op: f.op, threshold: n}
}

func (f *ExecFuture) Found() PipelineCond {
	return PipelineCond{kind: CondRowsGt, op: f.op, threshold: 0}
}

func (f *ExecFuture) NotFound() PipelineCond {
	return PipelineCond{kind: CondRowsEq, op: f.op, threshold: 0}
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
	if f.pl.engine == 0 && f.op.NoOp { // nothing ever said which engine: no key to report, whichever it is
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
	case op.NoOp:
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
	return PipelineCond{kind: CondRowsEq, op: f.op, threshold: n}
}

func (f *RowFuture[T]) RowsGt(n int64) PipelineCond {
	return PipelineCond{kind: CondRowsGt, op: f.op, threshold: n}
}

func (f *RowFuture[T]) RowsGe(n int64) PipelineCond {
	return PipelineCond{kind: CondRowsGe, op: f.op, threshold: n}
}

func (f *RowFuture[T]) RowsLt(n int64) PipelineCond {
	return PipelineCond{kind: CondRowsLt, op: f.op, threshold: n}
}

func (f *RowFuture[T]) RowsLe(n int64) PipelineCond {
	return PipelineCond{kind: CondRowsLe, op: f.op, threshold: n}
}

func (f *RowFuture[T]) Found() PipelineCond {
	return PipelineCond{kind: CondRowsGt, op: f.op, threshold: 0}
}

func (f *RowFuture[T]) NotFound() PipelineCond {
	return PipelineCond{kind: CondRowsEq, op: f.op, threshold: 0}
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
		return PipelineCond{kind: CondColPred}
	}
	if !condFuture(f.pl, f.op, desc) {
		return PipelineCond{kind: CondColPred, op: f.op}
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
	if op.NoOp {
		of = op.noOpDesc
	}
	if of == nil || of == desc {
		return true
	}
	if pl != nil {
		pl.SetBuildError(InvalidArgument("a condition declared on statement " + strconv.Quote(qualify(desc.Package, desc.Name)) +
			" was applied to a future of statement " + strconv.Quote(qualify(of.Package, of.Name)) + "; use the conditions of the statement that produced the future"))
	}
	return false
}

// PredMarker is the byte that stands for a placeholder in the predicate of a condition (CondOf): the
// generator writes one at the position of each of the condition's parameters, the renderer replaces each with
// the placeholder (or, on the MySQL flavor, the literal) of the next argument. The generator refuses SQL
// text that holds it (a control character), so a value can only be placed where the generator put a marker.
const PredMarker = '\x00'

// colPredCond adds sqlPred as a condition column of op and returns the CondColPred leaf that reads it. A
// statement without a place for the column fails the pipeline's build (ErrInvalidArgument from Flush /
// PipelineTx). The generator has already matched the markers of sqlPred (PredMarker) with args.
func colPredCond(pl *Pipeline, op *PipelineOp, sqlPred string, args []any) PipelineCond {
	if op == nil || op.NoOp {
		// A NoOp sends no statement and returns no row: the condition is false, as for any empty result.
		return PipelineCond{kind: CondColPred, op: op}
	}
	if !op.Desc.hasColPredSlot() {
		if pl != nil {
			pl.SetBuildError(InvalidArgument("condition: statement " + strconv.Quote(op.qualName()) +
				" has no output column list a predicate column can be added to (a SELECT that is neither DISTINCT nor a UNION / INTERSECT / EXCEPT, or a RETURNING clause)"))
		}
		return PipelineCond{kind: CondColPred, op: op}
	}
	op.Input.ColPreds = append(op.Input.ColPreds, ColPred{SQL: sqlPred, Args: args})
	op.colFail = append(op.colFail, false)
	return PipelineCond{kind: CondColPred, op: op, col: len(op.Input.ColPreds)}
}

// colPredHolds reports whether the condition column col (1-based) of op was 1 in every row of a non-empty
// result.
func (op *PipelineOp) colPredHolds(col int) bool {
	return col > 0 && col <= len(op.colFail) && op.RowCount > 0 && !op.colFail[col-1]
}

// hasColPredSlot reports whether the statement has the place condition columns are rendered at.
func (d *QueryDescriptor) hasColPredSlot() bool {
	if d == nil {
		return false
	}
	for i := range d.Slots {
		if d.Slots[i].Kind == SlotColPreds {
			return true
		}
	}
	return false
}

// writePred writes the predicate s, calling ph for its k-th placeholder instead of writing its PredMarker,
// and returns how many it wrote.
func writePred(b *strings.Builder, s string, ph func(k int)) int {
	k := 0
	for {
		i := strings.IndexByte(s, PredMarker)
		if i < 0 {
			break
		}
		b.WriteString(s[:i])
		ph(k)
		k++
		s = s[i+1:]
	}
	b.WriteString(s)
	return k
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
	return PipelineCond{kind: CondRowsEq, op: f.op, threshold: n}
}

func (f *SliceFuture[T]) RowsGt(n int64) PipelineCond {
	return PipelineCond{kind: CondRowsGt, op: f.op, threshold: n}
}

func (f *SliceFuture[T]) RowsGe(n int64) PipelineCond {
	return PipelineCond{kind: CondRowsGe, op: f.op, threshold: n}
}

func (f *SliceFuture[T]) RowsLt(n int64) PipelineCond {
	return PipelineCond{kind: CondRowsLt, op: f.op, threshold: n}
}

func (f *SliceFuture[T]) RowsLe(n int64) PipelineCond {
	return PipelineCond{kind: CondRowsLe, op: f.op, threshold: n}
}

func (f *SliceFuture[T]) Found() PipelineCond {
	return PipelineCond{kind: CondRowsGt, op: f.op, threshold: 0}
}

func (f *SliceFuture[T]) NotFound() PipelineCond {
	return PipelineCond{kind: CondRowsEq, op: f.op, threshold: 0}
}

// CondOf is RowFuture.CondOf for the rows of a "many" statement: true when the operation returned at least
// one row and the condition holds for every row.
func (f *SliceFuture[T]) CondOf(desc *QueryDescriptor, sqlPred string, args ...any) PipelineCond {
	if f == nil {
		return PipelineCond{kind: CondColPred}
	}
	if !condFuture(f.pl, f.op, desc) {
		return PipelineCond{kind: CondColPred, op: f.op}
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

// ifResult records which arm of an If chain ran; executePipelineOps resolves it after a successful run.
type ifResult struct {
	base     []BranchGate   // the gates of the scope the chain was queued in
	arms     [][]BranchGate // each arm's gates: base, the earlier arms' conditions false, its own true
	taken    int            // the arm that ran (-1: none); valid once resolved
	skipped  bool
	resolved bool
}

// IfChain is an If block of a pipeline: If starts it with its first arm, ElseIf adds an arm, Else adds
// the final arm and ends the chain. At most one arm runs: the first whose condition holds, else the Else
// arm. Each arm's closure receives a handle scoped to that arm (see Pipeline). Once the pipeline ran,
// Taken reports which arm ran.
type IfChain[P any] struct {
	res    *ifResult
	p      *Pipeline // the handle If was called on
	handle func(*Pipeline) P
	negs   []BranchGate // the earlier arms' conditions, false
	end    int          // the pipeline's mark when the last arm's closure returned
	done   bool         // Else was added
}

// Taken reports whether arm i ran: 0 is the If arm, 1 the first ElseIf, and so on; the Else arm (if any)
// is the index after the last ElseIf. It is false for every arm before the pipeline ran successfully, and
// when the chain sits inside an enclosing arm that did not run (Skipped). An i that names no arm of the
// chain panics.
func (c *IfChain[P]) Taken(i int) bool {
	r := c.res
	if i < 0 || i >= len(r.arms) {
		panic("sqlgen: IfChain.Taken(" + strconv.Itoa(i) + "): the chain has " + strconv.Itoa(len(r.arms)) + " arms")
	}
	return r.resolved && r.taken == i
}

// Skipped reports whether the chain sat inside an enclosing If arm that did not run, so that none of its
// conditions was considered (false before the pipeline ran successfully).
func (c *IfChain[P]) Skipped() bool {
	return c.res.resolved && c.res.skipped
}

// If is used by generated code: it queues the first arm of an If chain on p, gated on cond, and runs fn
// with a handle scoped to that arm (handle wraps the runtime handle in the generated Pipeline type).
func If[P any](p *Pipeline, cond PipelineCond, fn func(P), handle func(*Pipeline) P) *IfChain[P] {
	c := &IfChain[P]{res: &ifResult{base: p.cloneGates(), taken: -1}, p: p, handle: handle}
	p.checkHandle("If")
	p.ifResults = append(p.ifResults, c.res)
	c.arm("If", &cond, fn)
	return c
}

// ElseIf adds an arm that runs when no earlier arm of the chain ran and cond holds. It must directly follow
// the chain's previous arm, on the same pipeline handle.
func (c *IfChain[P]) ElseIf(cond PipelineCond, fn func(P)) *IfChain[P] {
	if c.follows("ElseIf") {
		c.arm("ElseIf", &cond, fn)
	}
	return c
}

// Else adds the final arm, which runs when no other arm of the chain ran, and ends the chain: adding
// another arm afterwards fails the pipeline with ErrInvalidArgument.
func (c *IfChain[P]) Else(fn func(P)) *IfChain[P] {
	if c.follows("Else") {
		c.arm("Else", nil, fn)
		c.done = true
	}
	return c
}

// follows checks that an ElseIf / Else is added right after the chain's previous arm.
func (c *IfChain[P]) follows(what string) bool {
	p := c.p
	p.checkHandle(what)
	switch {
	case c.done:
		p.SetBuildError(InvalidArgument(what + " after the chain's Else"))
		return false
	case p.cur != p.scope || p.mark() != c.end:
		p.SetBuildError(InvalidArgument(what + " must directly follow the previous arm of its If chain: nothing may be queued in between"))
		return false
	}
	return true
}

// arm queues one arm: its gates are the chain's scope, every earlier arm's condition false and (except
// for Else) its own condition true; fn runs with a handle scoped to the arm.
func (c *IfChain[P]) arm(what string, cond *PipelineCond, fn func(P)) {
	p := c.p
	n := len(p.branchStack)
	p.branchStack = append(p.branchStack, c.negs...)
	if cond != nil {
		cc := *cond
		id := p.produceCond(what, &cc)
		p.branchStack = append(p.branchStack, BranchGate{CondID: id, WantTrue: true, Cond: &cc})
		c.negs = append(c.negs, BranchGate{CondID: id, WantTrue: false, Cond: &cc})
	}
	c.res.arms = append(c.res.arms, p.cloneGates())
	if fn != nil {
		queueScoped(p, scopeArm, fn, c.handle)
	}
	p.branchStack = p.branchStack[:n]
	c.end = p.mark()
}

// queueScoped runs fn with a handle of a new scope of kind, the only one that can queue while fn runs.
func queueScoped[P any](p *Pipeline, kind scopeKind, fn func(P), handle func(*Pipeline) P) {
	s := &branchScope{kind: kind}
	prev := p.cur
	p.cur = s
	fn(handle(&Pipeline{pipelineState: p.pipelineState, scope: s}))
	s.closed = true
	p.cur = prev
}

// mark grows with everything that is queued on the pipeline: an operation, an If chain, a Try block.
func (p *Pipeline) mark() int { return len(p.opPtrs) + len(p.ifResults) + len(p.blocks()) }

// wirePipeliner and wireTxPipeliner are the method sets of the wire.Pipeliner and wire.TxPipeliner
// contracts (package runtime/wire documents them); the runtime finds a driver connection's
// implementation by structural type assertion, so it does not import that package.
type wirePipeliner interface {
	ExecPipeline(ctx context.Context, ops []PipelineOp) error
}

type wireTxPipeliner interface {
	ExecTxPipeline(ctx context.Context, txOpts *sql.TxOptions, ops []PipelineOp) error
}

// CommitError is how a wire driver reports that a batch carrying its own COMMIT failed at it, or in a way
// after which the COMMIT may have reached the server (a transport or context error once the batch was sent).
// It unwraps to the driver error. The runtime never returns it: the caller gets the driver error, marked with
// ErrCommitOutcomeUnknown unless that error proves that nothing was committed (commitFailure).
type CommitError struct{ Err error }

func (e *CommitError) Error() string { return e.Err.Error() }
func (e *CommitError) Unwrap() error { return e.Err }

// ErrCommittedResultUnreadable is wrapped (with errors.Is) by the error of a single-round-trip pipeline
// whose own transaction COMMITTED, as the server confirmed, while reading its answers failed: the result of an
// operation could not be read into Go (a scan or decoding error: the batch's answers are read once it is
// complete), or the connection or the server failed behind the confirmation. Everything the pipeline wrote is
// durable and its futures have no results; the error also wraps the failure, it does not match
// ErrCommitOutcomeUnknown (the outcome is known) and it is never retried, whatever code the failure carries. The
// sequential path reads each result before its COMMIT, so a result that cannot be read there rolls the
// transaction back (DOCS, Known divergences).
var ErrCommittedResultUnreadable = errors.New("sqlgen: the pipeline's transaction committed, but reading its results failed")

// ErrFlushInPipelineTx is returned by Pipeline.Flush when called from inside a PipelineTx
// callback: the transaction flushes the pipeline itself once the callback returns.
var ErrFlushInPipelineTx = errors.New("sqlgen: Flush must not be called inside PipelineTx; the transaction flushes the pipeline itself")

// ErrWireNotApplicable is returned by a wire.Pipeliner or wire.TxPipeliner BEFORE it sent anything to the
// server, to say that it cannot run this particular batch in one round-trip (a batch larger than the
// server's packet limit, an argument it cannot represent, a transaction option it has no equivalent for,
// a server that failed the capability probe, ...). The runtime then runs the pipeline on the sequential
// path, counts it in CacheStats.SequentialPipelines (by reason, in CacheStats.FallbackReasons), and the
// results are identical; on a Queries made with WireRequired the flush returns an error wrapping it
// instead. A driver builds the error with NotApplicable, which names the reason. Nothing may have been
// executed when it is returned; any other error means the batch was (at least partly) sent.
var ErrWireNotApplicable = errors.New("sqlgen: pipeline not applicable to the single-round-trip path")

// WireFlavor selects how the statements of a pipeline are rendered for a wire pipeliner.
type WireFlavor uint8

const (
	// WireFlavorPostgres (the default for a pipeliner that does not implement wire.Flavored): one statement
	// per operation, built on WITH _sqlgen_op CTEs and transaction-local set_config conditions, with
	// numbered placeholders. The runtime renders the SQL (renderPipelineBatch) into PipelineOp.SQL before
	// it calls the pipeliner.
	WireFlavorPostgres WireFlavor = iota
	// WireFlavorMySQL: a statement SEQUENCE per operation built on session user variables (@sqlgen_*),
	// ROW_COUNT() / FOUND_ROWS() and conditional COMMIT / ROLLBACK, with the arguments inlined as
	// literals. Rendering needs per-connection knowledge (the time zone and character set of the
	// literals, whether a transaction is open), so the runtime does NOT pre-render: the pipeliner calls
	// RenderMySQLBatch itself.
	WireFlavorMySQL
)

// wireFlavored is the method set of wire.Flavored. A pipeliner without it is WireFlavorPostgres.
type wireFlavored interface {
	WireFlavor() WireFlavor
}

// prerenders reports whether the runtime must render op.SQL (renderPipelineBatch) before handing ops to
// the pipeliner p.
func prerenders(p any) bool {
	if f, ok := p.(wireFlavored); ok {
		return f.WireFlavor() == WireFlavorPostgres
	}
	return true
}

// preamblePipeliner is wire.PreamblePipeliner.
type preamblePipeliner interface {
	ExecPipelineAfter(ctx context.Context, pre *Preamble, ops []PipelineOp) error
}

type pipelineCtxKey struct{}

type pipelineCtxPayload struct {
	dialect Dialect
	cache   *StmtCache
	ops     []PipelineOp
	handled bool
	// declined is the ErrWireNotApplicable error the connection answered instead of running the batch.
	declined error
	unsent   bool      // the error is from before the batch (rendering it): nothing of it was sent
	pre      *Preamble // what a batch inside a transaction needs sent ahead of it, nil when nothing
	tries    *tries    // the batch's Try blocks, nil when it has none
	tryBusy  bool      // one of them could not start now: its transaction is busy with other work
}

// withPipelineOps attaches ops to ctx for driver-level wire.Pipeliner interception.
func withPipelineOps(ctx context.Context, ops []PipelineOp) context.Context {
	return context.WithValue(ctx, pipelineCtxKey{}, &pipelineCtxPayload{ops: ops})
}

func withPipelinePayload(ctx context.Context, payload *pipelineCtxPayload) context.Context {
	return context.WithValue(ctx, pipelineCtxKey{}, payload)
}

// pipelineOpsFromContext extracts a queued []PipelineOp slice from ctx.
func pipelineOpsFromContext(ctx context.Context) ([]PipelineOp, bool) {
	if p, ok := ctx.Value(pipelineCtxKey{}).(*pipelineCtxPayload); ok && p != nil {
		return p.ops, true
	}
	return nil, false
}

type wrappedDriver struct {
	base driver.Driver
}

func (d *wrappedDriver) Open(name string) (driver.Conn, error) {
	c, err := d.base.Open(name)
	if err != nil {
		return nil, err
	}
	return &pipelineConnWrapper{Conn: c}, nil
}

type wrappedConnector struct {
	base driver.Connector
	drv  driver.Driver
}

func (c *wrappedConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.base.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &pipelineConnWrapper{Conn: conn}, nil
}

func (c *wrappedConnector) Driver() driver.Driver {
	return c.drv
}

// WrapConnector wraps a database/sql/driver.Connector so that transactions (*sql.Tx)
// can flush PipelineTx batches in a single network round-trip when the underlying
// driver.Conn implements wire.Pipeliner. Wrapping a connector it returned again returns it unchanged.
func WrapConnector(base driver.Connector) driver.Connector {
	if w, ok := base.(*wrappedConnector); ok {
		return w
	}
	return &wrappedConnector{
		base: base,
		drv:  &wrappedDriver{base: base.Driver()},
	}
}

type pipelineConnWrapper struct {
	driver.Conn
}

// wirePipelinerOf returns the connection's wire.Pipeliner, or nil. A connection produced by
// WrapConnector always has an ExecPipeline method (it must intercept the transactional sentinel), so
// merely type-asserting it would claim wire support even when the wrapped driver has none.
func wirePipelinerOf(driverConn any) wirePipeliner {
	if w, ok := driverConn.(*pipelineConnWrapper); ok {
		wp, _ := w.Conn.(wirePipeliner)
		return wp
	}
	wp, _ := driverConn.(wirePipeliner)
	return wp
}

// wireTxPipelinerOf is wirePipelinerOf for wire.TxPipeliner.
func wireTxPipelinerOf(driverConn any) wireTxPipeliner {
	if w, ok := driverConn.(*pipelineConnWrapper); ok {
		tp, _ := w.Conn.(wireTxPipeliner)
		return tp
	}
	tp, _ := driverConn.(wireTxPipeliner)
	return tp
}

func (w *pipelineConnWrapper) ExecTxPipeline(ctx context.Context, txOpts *sql.TxOptions, ops []PipelineOp) error {
	if tp, ok := w.Conn.(wireTxPipeliner); ok {
		return tp.ExecTxPipeline(ctx, txOpts, ops)
	}
	return driver.ErrSkip
}

// DescribeParams forwards wire.ParamDescriber to the wrapped connection, so that a connection obtained
// through database/sql (sql.Conn.Raw) still describes; the runtime itself unwraps it (paramDescriberOf).
func (w *pipelineConnWrapper) DescribeParams(ctx context.Context, sqls []string) ([][]string, error) {
	if d, ok := w.Conn.(paramDescriber); ok {
		return d.DescribeParams(ctx, sqls)
	}
	return nil, driver.ErrSkip
}

// RoundsFloat4OnlyInBinary forwards wire.Float4Rounder to the wrapped connection (false without it).
func (w *pipelineConnWrapper) RoundsFloat4OnlyInBinary() bool {
	return float4OnlyBinary(paramDescriberOf(w))
}

// RunsTryBlocks forwards wire.TryPipeliner to the wrapped connection.
func (w *pipelineConnWrapper) RunsTryBlocks() bool { return runsTryBlocks(w.Conn) }

func (w *pipelineConnWrapper) ExecPipeline(ctx context.Context, ops []PipelineOp) error {
	if wp, ok := w.Conn.(wirePipeliner); ok {
		return wp.ExecPipeline(ctx, ops)
	}
	return driver.ErrSkip
}

func (w *pipelineConnWrapper) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if query == "--sqlgen:pipeline" {
		if payload, ok := ctx.Value(pipelineCtxKey{}).(*pipelineCtxPayload); ok && payload != nil {
			if wp, ok := w.Conn.(wirePipeliner); ok {
				switch {
				case payload.tries != nil && !runsTryBlocks(wp):
					payload.declined = errTryUnsupported
					return driver.RowsAffected(0), nil
				case payload.tryBusy:
					payload.declined = errTryBusy
					return driver.RowsAffected(0), nil
				}
				ahead, canGoAhead := wp.(preamblePipeliner)
				if payload.pre != nil && !canGoAhead {
					payload.pre.refused = true
					return driver.RowsAffected(0), nil
				}
				payload.handled = true
				var err error
				if prerenders(wp) {
					err = renderPipelineBatch(ctx, paramDescriberOf(w.Conn), payload.dialect, payload.cache, payload.tries, payload.ops)
					payload.unsent = err != nil
				}
				switch {
				case err != nil:
				case payload.pre != nil:
					err = ahead.ExecPipelineAfter(ctx, payload.pre, payload.ops)
				default:
					err = wp.ExecPipeline(ctx, payload.ops)
				}
				if err != nil {
					if errors.Is(err, ErrWireNotApplicable) {
						// Nothing was sent: the caller runs the operations sequentially.
						dropCondArgs(payload.ops)
						payload.handled = false
						payload.declined = err
						return driver.RowsAffected(0), nil
					}
					return nil, err
				}
				return driver.RowsAffected(1), nil
			}
			// Underlying connection does not support wire.Pipeliner; leave payload.handled = false
			// and return without sending sentinel SQL to the database server.
			return driver.RowsAffected(0), nil
		}
	}
	if execer, ok := w.Conn.(driver.ExecerContext); ok {
		return execer.ExecContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func (w *pipelineConnWrapper) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if queryer, ok := w.Conn.(driver.QueryerContext); ok {
		return queryer.QueryContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func (w *pipelineConnWrapper) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if prep, ok := w.Conn.(driver.ConnPrepareContext); ok {
		return prep.PrepareContext(ctx, query)
	}
	return w.Conn.Prepare(query)
}

func (w *pipelineConnWrapper) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if bt, ok := w.Conn.(driver.ConnBeginTx); ok {
		return bt.BeginTx(ctx, opts)
	}
	return w.Conn.Begin()
}

func (w *pipelineConnWrapper) Ping(ctx context.Context) error {
	if p, ok := w.Conn.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

func (w *pipelineConnWrapper) ResetSession(ctx context.Context) error {
	if rs, ok := w.Conn.(driver.SessionResetter); ok {
		return rs.ResetSession(ctx)
	}
	return nil
}

func (w *pipelineConnWrapper) IsValid() bool {
	if v, ok := w.Conn.(driver.Validator); ok {
		return v.IsValid()
	}
	return true
}

func (w *pipelineConnWrapper) CheckNamedValue(nv *driver.NamedValue) error {
	if cnv, ok := w.Conn.(driver.NamedValueChecker); ok {
		return cnv.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

// WireResultKind tells a wire driver what the server answers for an operation whose SQL was rendered
// by renderPipelineBatch, and therefore how to read it.
type WireResultKind uint8

const (
	// WireResultCommandTag: a plain statement without result columns; the command tag's row count is the
	// number of affected rows (op.RowCount).
	WireResultCommandTag WireResultKind = iota
	// WireResultRows: the statement returns the operation's result columns; feed them to op.ScanWireRows,
	// which returns the number of rows (op.RowCount).
	WireResultRows
	// WireResultGuarded: an exec carrying an assertion and/or a recorded condition. The statement returns
	// one row whose first column is the number of affected rows (op.RowCount); the second column is the
	// guard's value and carries no further information.
	WireResultGuarded
	// WireResultDiscard: an Abort bail-out. It returns one row that is ignored; its only effect is the
	// marked error raised when the branch gates are open, which TranslateWireError maps to op.AbortErr.
	WireResultDiscard
)

// WireResult reports how a wire driver must read the rows (if any) the server returns for op.
func (op *PipelineOp) WireResult() WireResultKind {
	switch {
	case op.Decorators.IsAbort:
		return WireResultDiscard
	case op.HasResultCols:
		return WireResultRows
	case op.Decorators.guarded():
		return WireResultGuarded
	default:
		return WireResultCommandTag
	}
}

func (op *PipelineOp) stmtName() string {
	if op.Desc == nil {
		return ""
	}
	return op.Desc.Name
}

// pkgName is the name of the generated package that owns the operation's statement ("" for an Abort).
func (op *PipelineOp) pkgName() string {
	if op.Desc == nil {
		return ""
	}
	return op.Desc.Package
}

// qualName is the statement as an error message names it: "pkg.Name".
func (op *PipelineOp) qualName() string { return qualify(op.pkgName(), op.stmtName()) }

// TranslateWireError maps the error a guard raised on the server back to what the caller expects:
// op.AbortErr for an Abort operation, an *AssertionError (with the actual row count) for an operation
// with an assertion. A guard fails its statement with invalid_text_representation (22P02) and an
// unmistakable marker in the message (see writeGuardRaise); nothing else is translated, in particular a
// genuine integer overflow (22003) raised by the caller's own statement passes through unchanged, as on
// the sequential path.
func TranslateWireError(op *PipelineOp, err error) error {
	if err == nil || op == nil {
		return err
	}
	if op.overflowGuard {
		return translateOverflowGuard(op, err)
	}
	var st interface{ SQLState() string }
	if errors.As(err, &st) && st.SQLState() != "22P02" {
		op.Err = err
		return err
	}
	msg := err.Error()
	if op.nRefs > 0 {
		if aerr := translateRefError(op, msg); aerr != nil {
			op.Err = aerr
			return aerr
		}
	}
	if op.Decorators.IsAbort && op.AbortErr != nil && strings.Contains(msg, wireAbortMarker) {
		op.Err = op.AbortErr
		return op.AbortErr
	}
	if op.Decorators.AssertRows >= 0 {
		if i := strings.Index(msg, wireAssertMarker); i >= 0 {
			aerr := &AssertionError{Statement: op.stmtName(), Package: op.pkgName(), Op: op.opIdx, Label: op.label, Want: op.Decorators.AssertRows}
			// The marker carries the row count the statement produced.
			rest := msg[i+len(wireAssertMarker):]
			n := 0
			for n < len(rest) && rest[n] >= '0' && rest[n] <= '9' {
				n++
			}
			if got, perr := strconv.ParseInt(rest[:n], 10, 64); perr == nil {
				aerr.Got, aerr.GotKnown = got, true
			}
			op.Err = aerr
			return aerr
		}
	}
	op.Err = err
	return err
}

// translateRefError builds the *ArgError of the marker sqlgen:ref:<ID>:<record> that the check of op
// (CheckSQL) raised, or returns nil when msg carries no such marker. The record is 'x<rows>' for a
// producer that did not yield exactly one row.
func translateRefError(op *PipelineOp, msg string) *ArgError {
	i := strings.Index(msg, wireRefMarker)
	if i < 0 {
		return nil
	}
	rest := msg[i+len(wireRefMarker):]
	n := 0
	for n < len(rest) && rest[n] >= '0' && rest[n] <= '9' {
		n++
	}
	id, err := strconv.Atoi(rest[:n])
	if err != nil {
		return nil
	}
	r := op.refByID(id)
	if r == nil {
		return nil
	}
	rest = rest[n:]
	var got int64
	known := false
	if strings.HasPrefix(rest, ":x") {
		rest = rest[2:]
		n = 0
		for n < len(rest) && rest[n] >= '0' && rest[n] <= '9' {
			n++
		}
		got, err = strconv.ParseInt(rest[:n], 10, 64)
		known = err == nil
	}
	return r.argError(op, got, known)
}

// translateOverflowGuard is TranslateWireError for guards rendered for the question dialect, whose only
// possible failure is the constant integer overflow ABS(-9223372036854775808): there is no marker, so an
// overflow of that class on a guarded operation is taken to be the guard.
func translateOverflowGuard(op *PipelineOp, err error) error {
	isOverflow := false
	var st interface{ SQLState() string }
	if errors.As(err, &st) && st.SQLState() == "22003" {
		isOverflow = true
	} else {
		msg := strings.ToLower(err.Error())
		isOverflow = strings.Contains(msg, "sqlstate 22003") ||
			strings.Contains(msg, "integer overflow") ||
			strings.Contains(msg, "bigint out of range")
	}
	if isOverflow {
		if op.Decorators.IsAbort && op.AbortErr != nil {
			op.Err = op.AbortErr
			return op.AbortErr
		}
		if op.Decorators.AssertRows >= 0 {
			op.Err = &AssertionError{Statement: op.stmtName(), Package: op.pkgName(), Op: op.opIdx, Label: op.label, Want: op.Decorators.AssertRows}
			return op.Err
		}
	}
	op.Err = err
	return err
}

// Pipeline queues SQL operations for single-roundtrip wire execution or sequential fallback.
//
// A *Pipeline is a handle on the queue. The handle the closure of an If arm, a Try block or its Else receives
// is scoped to it: it can queue only while the closure runs, and while it runs no other handle can queue (doing
// so fails the pipeline with ErrInvalidArgument), so every operation lands in the branch its code is written in.
type Pipeline struct {
	*pipelineState
	scope *branchScope // the arm or block this handle belongs to; nil for the pipeline itself
}

// branchScope is one If arm, Try block or Else of one; closed once its closure returned.
type branchScope struct {
	closed bool
	kind   scopeKind
}

type scopeKind uint8

const (
	scopeArm scopeKind = iota
	scopeTry
	scopeTryElse
)

func (k scopeKind) String() string {
	switch k {
	case scopeTry:
		return "a Try block"
	case scopeTryElse:
		return "the Else of a Try block"
	}
	return "an If arm"
}

// pipelineState is the queue the handles of one pipeline share.
type pipelineState struct {
	cur         *branchScope // the arm or block whose closure is running (nil: none)
	ctx         context.Context
	db          *sql.DB
	cache       *StmtCache
	txCache     *TxStmtCache
	usePrepared bool
	dialect     Dialect
	engine      Engine // every operation's statement must be generated for it
	ops         []PipelineOp
	opPtrs      []*PipelineOp
	branchStack []BranchGate
	ifResults   []*ifResult // every If chain, resolved after the run
	tries       *tries      // the Try blocks; nil while there is none
	condSeq     int
	valSeq      int // ValRec IDs
	buildErr    error
	noOps       int // number of NoOp operations queued
	flushed     bool
	failErr     error // the error of a failed flush (futureErr)
	lateErr     error // the first operation queued after the pipeline ran (noteLate)
	ownsTx      bool  // PipelineTx: the runtime begins, commits and (on error) rolls back the transaction
	txOpts      *sql.TxOptions
	// lazyEngine: made without an engine (a runtime.DB's pipelines). With nothing to send, such a pipeline does
	// not touch the database, even once an empty multi-row statement has said which engine it is for.
	lazyEngine bool
	// noWire is set once a wire pipeliner answered ErrWireNotApplicable: the pipeline then runs entirely on
	// the sequential path instead of being offered to another wire attempt inside the fallback transaction.
	noWire bool
	// atCommit: the run ended at its own COMMIT (or a failure after which it may have reached the server).
	atCommit bool
	// fbSet / fbReason / fbDetail: why this pipeline cannot run in a single round trip, once something
	// found out (flushWireConn, the wire connection of a transaction); runSequential uses it.
	fbSet    bool
	fbReason FallbackReason
	fbDetail string // the runtime's words for the reason
	fbErr    error  // or the driver's decline, whose text is built only when somebody asks
	dbErr    error  // the error one of this pipeline's database calls returned (dbFailed)
}

// NewPipeline creates a new Pipeline for engine. A zero engine (the pipelines of a runtime.DB, which serves
// every generated package) is fixed by the first operation queued with a statement. Used by generated code.
func NewPipeline(ctx context.Context, db *sql.DB, cache *StmtCache, txCache *TxStmtCache, usePrepared bool, engine Engine) *Pipeline {
	p := &Pipeline{pipelineState: &pipelineState{
		ctx:         ctx,
		db:          db,
		cache:       cache,
		txCache:     txCache,
		usePrepared: usePrepared,
		dialect:     engine.Dialect(),
		engine:      engine,
		lazyEngine:  engine == 0,
		ops:         make([]PipelineOp, 0, 8),
		opPtrs:      make([]*PipelineOp, 0, 8),
	}}
	if cache != nil && cache.wireOff {
		p.noWire = true
		p.noteNoWireWhy(FallbackWireOff)
	}
	return p
}

// checkHandle fails the pipeline when handle p cannot queue now (what names the call): the pipeline
// already ran, p belongs to an If arm or a Try block whose closure returned, or another one's closure is running.
func (p *Pipeline) checkHandle(what string) {
	switch {
	case p.flushed:
		p.noteLate(&PipelineRanError{Statement: what, Op: len(p.opPtrs)})
	case p.scope != nil && p.scope.closed:
		p.SetBuildError(InvalidArgument(what + " was queued on the handle of " + p.scope.kind.String() + " whose closure has returned; " +
			"queue it on the handle in scope (the parameter of the enclosing closure, or the pipeline)"))
	case p.scope != p.cur:
		p.SetBuildError(InvalidArgument(what + " was queued on an outer pipeline handle while the closure of " + p.cur.kind.String() +
			" is running; queue it on the handle the closure received"))
	}
}

// noteLate records the first misuse of a pipeline that already ran (an operation or If queued after Flush
// or after the PipelineTx callback returned): every later Flush returns it.
func (p *Pipeline) noteLate(err error) {
	if p.lateErr == nil {
		p.lateErr = err
	}
}

// finish marks a pipeline whose PipelineTx callback failed as done with err: its futures report err and
// anything queued on it afterwards fails with ErrPipelineRan.
func (p *Pipeline) finish(err error) {
	p.flushed = true
	p.failErr = err
	p.releaseArgBufs()
}

// SetBuildError records an argument validation error discovered while queuing an operation.
func (p *Pipeline) SetBuildError(err error) {
	if p.buildErr == nil && err != nil {
		p.buildErr = err
	}
}

func (p *Pipeline) cloneGates() []BranchGate {
	if len(p.branchStack) == 0 {
		return nil
	}
	cp := make([]BranchGate, len(p.branchStack))
	copy(cp, p.branchStack)
	return cp
}

func (p *Pipeline) appendOp(op PipelineOp) *PipelineOp {
	op.opIdx = len(p.opPtrs)
	if p.flushed {
		op.queueErr = &PipelineRanError{Statement: op.stmtName(), Package: op.pkgName(), Op: op.opIdx}
		p.noteLate(op.queueErr)
	} else if p.scope != p.cur {
		what := "Abort"
		if !op.Decorators.IsAbort {
			what = "statement " + strconv.Quote(op.qualName())
		}
		p.checkHandle(what + " (operation " + strconv.Itoa(op.opIdx) + ")")
	}
	p.holdToEngine(op.Desc, op.opIdx)
	opPtr := new(PipelineOp)
	*opPtr = op
	p.opPtrs = append(p.opPtrs, opPtr)
	p.ops = append(p.ops, *opPtr)
	return opPtr
}

// holdToEngine holds a statement queued on p (operation opIdx) to the engine of the pipeline, which the first
// statement fixes when p was made without one. A pipeline that ran is left as it is: what it reported stands.
func (p *Pipeline) holdToEngine(desc *QueryDescriptor, opIdx int) {
	switch {
	case p.flushed || desc == nil || desc.engine == 0 || desc.engine == p.engine:
	case p.engine == 0:
		p.engine, p.dialect = desc.engine, desc.engine.Dialect()
	default:
		p.SetBuildError(InvalidArgument("statement " + strconv.Quote(qualify(desc.Package, desc.Name)) + " (operation " + strconv.Itoa(opIdx) +
			") was generated for " + desc.engine.String() + " and cannot run on a pipeline for " + p.engine.String()))
	}
}

// onlyClientSide reports whether no operation of p has a statement to send.
func (p *Pipeline) onlyClientSide() bool {
	for i := range p.ops {
		if op := &p.ops[i]; !op.NoOp && !op.Decorators.IsAbort {
			return false
		}
	}
	return true
}

func (p *Pipeline) syncOpsFromPtrs() {
	for i, ptr := range p.opPtrs {
		p.ops[i] = *ptr
	}
}

// QueueExec queues an exec operation on p and returns its *ExecFuture.
func (p *Pipeline) QueueExec(
	stmtID uint32,
	desc *QueryDescriptor,
	in RenderInput,
	key VariantKey,
	fastSlot *atomic.Pointer[ManagedStmt],
	argBuf *[]any,
	expandErr error,
) *ExecFuture {
	if expandErr != nil {
		p.SetBuildError(expandErr)
	}
	in.BranchGates = p.cloneGates()
	fut := &ExecFuture{pl: p}
	var args []any
	if argBuf != nil {
		args = *argBuf
	}
	opPtr := p.appendOp(PipelineOp{
		StmtID:        stmtID,
		Desc:          desc,
		Input:         in,
		Decorators:    OpDecorators{AssertRows: -1},
		Key:           key,
		FastSlot:      fastSlot,
		Args:          args,
		argBuf:        argBuf,
		HasResultCols: false,
		OnSkipped: func() {
			fut.skipped = true
			if fut.op != nil {
				fut.op.Skipped = true
			}
		},
		OnDone: func(rowCount int64, err error) {
			fut.err = err
			if fut.op != nil {
				fut.op.RowCount = rowCount
			}
		},
		ExecSeq: func(ctx context.Context, pl *Pipeline, op *PipelineOp) error {
			shapeTag := ComputeBatchShapeTag(op.Input.ColMask, op.Input.FlagMask)
			res, err := pl.cache.exec(ctx, pl.db, pl.txCache, pl.usePrepared, op.Key, op.StmtID, shapeTag, 0, op.FastSlot, pl.dialect, op.Desc, &op.Input, op.Args...)
			if err != nil {
				fut.err = err
				op.Err = err
				return err
			}
			if res != nil && pl.dialect == DialectDollar {
				res = noLastInsertID{res}
			}
			fut.res = res
			if res != nil {
				if n, err := res.RowsAffected(); err == nil {
					op.RowCount = n
				}
			}
			return nil
		},
	})
	fut.op = opPtr
	return fut
}

// QueueExecNoop queues an exec operation that has nothing to execute (the statement's multi-row VALUES
// collection is empty) and returns its *ExecFuture. No SQL is sent for it, on any path: the future
// resolves to zero rows affected and no error, a condition over it sees zero rows, and inside an untaken
// If branch it is skipped like any other operation.
func (p *Pipeline) QueueExecNoop() *ExecFuture {
	fut := &ExecFuture{pl: p}
	fut.op = p.queueNoop(func() { fut.skipped = true }, func(err error) { fut.err = err })
	return fut
}

// QueueSliceNoop is QueueExecNoop for a multi-row statement, desc: the SliceFuture resolves to no rows.
func QueueSliceNoop[T any](p *Pipeline, desc *QueryDescriptor) *SliceFuture[T] {
	fut := &SliceFuture[T]{pl: p}
	fut.op = p.queueNoop(func() { fut.skipped = true }, func(err error) { fut.err = err })
	fut.op.noOpDesc = desc
	p.holdToEngine(desc, fut.op.opIdx)
	return fut
}

// queueNoop queues a NoOp. onDone receives the operation's error (a failing assertion on it), so its
// future reports that error like the future of any other failing operation.
func (p *Pipeline) queueNoop(onSkipped func(), onDone func(err error)) *PipelineOp {
	var in RenderInput
	in.BranchGates = p.cloneGates()
	p.noOps++
	var opPtr *PipelineOp
	opPtr = p.appendOp(PipelineOp{
		Input:      in,
		Decorators: OpDecorators{AssertRows: -1},
		NoOp:       true,
		OnSkipped: func() {
			onSkipped()
			opPtr.Skipped = true
		},
		OnDone:  func(_ int64, err error) { onDone(err) },
		ExecSeq: func(context.Context, *Pipeline, *PipelineOp) error { return nil },
	})
	return opPtr
}

// plainNoOp reports whether op is a NoOp nothing else depends on: no assertion, and no condition recorded
// over it (those need the operation to run, which only the sequential path can do without SQL).
func (op *PipelineOp) plainNoOp() bool {
	d := &op.Decorators
	return op.NoOp && d.AssertRows < 0 && d.ProduceCond == nil && len(d.ExtraConds) == 0 && len(d.LeafRecs) == 0 &&
		len(d.ValRecs) == 0
}

// wireOps returns the operations a wire driver is handed: p.ops without the NoOp operations (there is no
// statement for them). restore copies what the driver wrote (row counts, conditions, SQL) back into p.ops
// and must be called once the driver returned having run the batch.
func (p *Pipeline) wireOps() (ops []PipelineOp, restore func()) {
	if p.noOps == 0 {
		return p.ops, func() {}
	}
	idx := make([]int, 0, len(p.ops)-p.noOps)
	ops = make([]PipelineOp, 0, len(p.ops)-p.noOps)
	for i := range p.ops {
		if !p.ops[i].NoOp {
			idx = append(idx, i)
			ops = append(ops, p.ops[i])
		}
	}
	return ops, func() {
		for k, i := range idx {
			p.ops[i] = ops[k]
		}
	}
}

// prepareNoOps decides how a pipeline with NoOp operations runs. done is true when nothing is left to
// send, so the operations are resolved without touching the database (no connection, no transaction).
//
// A NoOp's row count is known client-side (0), so an assertion on a NoOp outside any If branch and Try block is
// decided here: a passing one is dropped (the NoOp becomes plain and the pipeline keeps its single round trip), a
// failing one fails the pipeline before anything is sent (err, the same *AssertionError the sequential path
// returns; nothing is committed either way). A NoOp that something else depends on (an assertion inside an
// If branch, which applies only if the branch is taken, or a condition) makes the pipeline run on the
// sequential path instead, which resolves it exactly like any other operation.
func (p *Pipeline) prepareNoOps() (done bool, err error) {
	if p.noOps == 0 {
		return false, nil
	}
	allPlain := true
	for i := range p.ops {
		op := &p.ops[i]
		if op.NoOp && op.Decorators.AssertRows >= 0 && len(op.Input.BranchGates) == 0 && p.placeOf(i).b == nil {
			if op.Decorators.AssertRows != 0 {
				aerr := &AssertionError{Statement: op.stmtName(), Package: op.pkgName(), Op: op.opIdx, Label: op.label, Want: op.Decorators.AssertRows, Got: 0, GotKnown: true}
				op.Err = aerr
				*p.opPtrs[i] = *op
				if op.OnDone != nil {
					op.OnDone(0, aerr)
				}
				return false, aerr
			}
			op.Decorators.AssertRows = -1
		}
		if op.NoOp && !op.plainNoOp() {
			p.noWire = true
			p.noteNoWireDetail(FallbackStatement, "an operation with nothing to send that a later assertion or condition depends on")
		}
		if !op.plainNoOp() {
			allPlain = false
		}
	}
	return allPlain, nil
}

// RowScanner is what a generated scan function reads one row from: *sql.Row, *sql.Rows, or the reader of a
// row that also carries condition columns.
type RowScanner interface{ Scan(dest ...any) error }

// colPredScanner reads the rows of a statement with condition columns: the caller's destinations, then one
// integer per column (Input.ColPreds order), recorded in op.colFail, then the sort-key columns a wrapped
// ordered SELECT carries on the wire path (see QueryDescriptor.SortKeys), dropped.
type colPredScanner struct {
	rows *sql.Rows
	op   *PipelineOp
	dest []any
	vals []sql.NullInt64
	keys []any
}

// newRowScanner returns the scanner of rows for op: rows itself unless op has condition columns. It resets
// what the columns recorded (the statement may run again: a retried transaction, a fallback).
func newRowScanner(rows *sql.Rows, op *PipelineOp) RowScanner {
	if op == nil || len(op.Input.ColPreds) == 0 {
		return rows
	}
	clear(op.colFail)
	return &colPredScanner{rows: rows, op: op, vals: make([]sql.NullInt64, len(op.Input.ColPreds))}
}

// newWireRowScanner is newRowScanner for the rows the wire path returns: the rows of an ordered SELECT
// end with its sort-key columns when the flavor wrapped the statement.
func newWireRowScanner(rows *sql.Rows, op *PipelineOp) RowScanner {
	if op != nil && op.Desc != nil && len(op.Desc.SortKeys) > 0 {
		n := len(op.Desc.SortKeys)
		if cols, err := rows.Columns(); err == nil && len(cols) > n && cols[len(cols)-1] == sortKeyPrefix+strconv.Itoa(n-1) {
			clear(op.colFail)
			return &colPredScanner{rows: rows, op: op, vals: make([]sql.NullInt64, len(op.Input.ColPreds)), keys: make([]any, n)}
		}
	}
	return newRowScanner(rows, op)
}

func (s *colPredScanner) Scan(dest ...any) error {
	s.dest = append(s.dest[:0], dest...)
	for k := range s.vals {
		s.dest = append(s.dest, &s.vals[k])
	}
	for k := range s.keys {
		s.dest = append(s.dest, &s.keys[k])
	}
	if err := s.rows.Scan(s.dest...); err != nil {
		return err
	}
	for k, v := range s.vals {
		if (!v.Valid || v.Int64 != 1) && k < len(s.op.colFail) {
			s.op.colFail[k] = true
		}
	}
	return nil
}

// querySeq runs a query operation on the sequential path. A statement with condition columns is rendered
// on its own (the predicates and their arguments are not part of the cached variants).
func (p *Pipeline) querySeq(ctx context.Context, op *PipelineOp) (*sql.Rows, *ManagedStmt, error) {
	if len(op.Input.ColPreds) == 0 {
		shapeTag := ComputeBatchShapeTag(op.Input.ColMask, op.Input.FlagMask)
		return p.cache.query(ctx, p.db, p.txCache, p.usePrepared, op.Key, op.StmtID, shapeTag, 0, op.FastSlot, p.dialect, op.Desc, &op.Input, op.Args...)
	}
	sqlStr, args := renderColPredSQL(p.dialect, op)
	var rows *sql.Rows
	var err error
	if p.txCache != nil {
		if err := p.txCache.refusal(); err != nil {
			return nil, nil, err
		}
		if err := p.txCache.materialize(ctx); err != nil {
			return nil, nil, err
		}
		rows, err = p.txCache.tx.QueryContext(ctx, sqlStr, args...)
	} else {
		rows, err = p.db.QueryContext(ctx, sqlStr, args...)
	}
	return rows, nil, err
}

// readRows reads the result of a one operation and returns the number of rows in it. The first row is the
// future's value; the others are scanned only when the operation has condition columns, which they all have
// to satisfy.
func (f *RowFuture[T]) readRows(rows *sql.Rows, sc RowScanner, op *PipelineOp, scan func(RowScanner, *T) error) (n int64, err error) {
	for ; rows.Next(); n++ {
		if n > 0 && len(op.Input.ColPreds) == 0 {
			continue
		}
		var item T
		if err := scan(sc, &item); err != nil {
			return n, err
		}
		if n == 0 {
			f.val, f.found = item, true
		}
	}
	return n, rows.Err()
}

// QueueRow queues a single-row ("one") operation on p and returns its *RowFuture[T].
func QueueRow[T any](
	p *Pipeline,
	stmtID uint32,
	desc *QueryDescriptor,
	in RenderInput,
	key VariantKey,
	fastSlot *atomic.Pointer[ManagedStmt],
	argBuf *[]any,
	expandErr error,
	scan func(RowScanner, *T) error,
) *RowFuture[T] {
	if expandErr != nil {
		p.SetBuildError(expandErr)
	}
	in.BranchGates = p.cloneGates()
	fut := &RowFuture[T]{pl: p}
	var args []any
	if argBuf != nil {
		args = *argBuf
	}
	opPtr := p.appendOp(PipelineOp{
		StmtID:        stmtID,
		Desc:          desc,
		Input:         in,
		Decorators:    OpDecorators{AssertRows: -1},
		Key:           key,
		FastSlot:      fastSlot,
		Args:          args,
		argBuf:        argBuf,
		HasResultCols: true,
		IsSingleRow:   true,
		OnSkipped: func() {
			fut.skipped = true
			if fut.op != nil {
				fut.op.Skipped = true
			}
		},
		OnDone: func(rowCount int64, err error) {
			if err != nil {
				fut.err = err
			}
			if fut.op != nil {
				fut.op.RowCount = rowCount
			}
		},
		ScanWireRows: func(rows *sql.Rows) (int64, error) {
			matched, err := fut.readRows(rows, newWireRowScanner(rows, fut.op), fut.op, scan)
			fut.err = err
			return min(matched, 1), err
		},
		ExecSeq: func(ctx context.Context, pl *Pipeline, op *PipelineOp) error {
			if op.countRows || len(op.Input.ColPreds) > 0 {
				// A producer of a forwarded value, which must know whether it matched one row, or a statement
				// with condition columns, which every matched row must satisfy.
				rows, ms, err := pl.querySeq(ctx, op)
				if err != nil {
					fut.err = err
					op.Err = err
					return err
				}
				op.matched, err = fut.readRows(rows, newRowScanner(rows, op), op, scan)
				closeRows(rows, ms)
				if err != nil {
					fut.err = err
					op.Err = err
					return err
				}
				op.RowCount = min(op.matched, 1)
				return nil
			}
			shapeTag := ComputeBatchShapeTag(op.Input.ColMask, op.Input.FlagMask)
			row, ms, err := pl.cache.queryRow(ctx, pl.db, pl.txCache, pl.usePrepared, op.Key, op.StmtID, shapeTag, 0, op.FastSlot, pl.dialect, op.Desc, &op.Input, op.Args...)
			if err != nil {
				fut.err = err
				op.Err = err
				return err
			}
			var item T
			scanErr := scan(row, &item)
			_ = ms.Release()
			if scanErr == nil && pl.txCache != nil {
				pl.txCache.observeScanned(ctx, op.Desc.dbEngine())
			}
			if scanErr != nil {
				if errors.Is(scanErr, sql.ErrNoRows) {
					op.RowCount = 0
					fut.found = false
					return nil
				}
				fut.err = scanErr
				op.Err = scanErr
				return scanErr
			}
			fut.val = item
			fut.found = true
			op.RowCount = 1
			return nil
		},
	})
	fut.op = opPtr
	return fut
}

// QueueSlice queues a multi-row ("many") operation on p and returns its *SliceFuture[T].
func QueueSlice[T any](
	p *Pipeline,
	stmtID uint32,
	desc *QueryDescriptor,
	in RenderInput,
	key VariantKey,
	fastSlot *atomic.Pointer[ManagedStmt],
	argBuf *[]any,
	expandErr error,
	scan func(RowScanner, *T) error,
) *SliceFuture[T] {
	if expandErr != nil {
		p.SetBuildError(expandErr)
	}
	in.BranchGates = p.cloneGates()
	fut := &SliceFuture[T]{pl: p}
	var args []any
	if argBuf != nil {
		args = *argBuf
	}
	opPtr := p.appendOp(PipelineOp{
		StmtID:        stmtID,
		Desc:          desc,
		Input:         in,
		Decorators:    OpDecorators{AssertRows: -1},
		Key:           key,
		FastSlot:      fastSlot,
		Args:          args,
		argBuf:        argBuf,
		HasResultCols: true,
		IsSingleRow:   false,
		OnSkipped: func() {
			fut.skipped = true
			if fut.op != nil {
				fut.op.Skipped = true
			}
		},
		OnDone: func(rowCount int64, err error) {
			if err != nil {
				fut.err = err
			}
			if fut.op != nil {
				fut.op.RowCount = rowCount
			}
		},
		ScanWireRows: func(rows *sql.Rows) (int64, error) {
			var count int64
			sc := newWireRowScanner(rows, fut.op)
			for rows.Next() {
				var item T
				if err := scan(sc, &item); err != nil {
					fut.err = err
					return count, err
				}
				fut.vals = append(fut.vals, item)
				count++
			}
			err := rows.Err()
			fut.err = err
			return count, err
		},
		ExecSeq: func(ctx context.Context, pl *Pipeline, op *PipelineOp) error {
			rows, ms, err := pl.querySeq(ctx, op)
			if err != nil {
				fut.err = err
				op.Err = err
				return err
			}
			var count int64
			sc := newRowScanner(rows, op)
			for rows.Next() {
				var item T
				if err := scan(sc, &item); err != nil {
					closeRows(rows, ms)
					fut.err = err
					op.Err = err
					return err
				}
				fut.vals = append(fut.vals, item)
				count++
			}
			err = rows.Err()
			closeRows(rows, ms)
			if err != nil {
				fut.err = err
				op.Err = err
				return err
			}
			op.RowCount = count
			return nil
		},
	})
	fut.op = opPtr
	return fut
}

// Abort queues a conditional or unconditional server-side bail-out that aborts the transaction with err.
func (p *Pipeline) Abort(err error) {
	if err == nil {
		err = ErrAssertionFailed
	}
	var in RenderInput
	in.BranchGates = p.cloneGates()
	p.appendOp(PipelineOp{
		Input: in,
		Decorators: OpDecorators{
			AssertRows: -1,
			IsAbort:    true,
		},
		AbortErr: err,
	})
}

// produceCond makes cond's latest operation produce its value under a new condition ID, which it
// returns. A condition over the outcome of a Try block is produced by no operation (PipelineCond.block): it is
// bound in place, for the gates that carry it. Every leaf of a compound condition is evaluated over ITS OWN operation's rows: only the root
// (latest) operation's statement can see its own rows, so the earlier operations record their leaves
// server-side and the bound condition reads those records. A zero PipelineCond, or one over an operation
// of another pipeline, fails the pipeline with ErrInvalidArgument.
func (p *Pipeline) produceCond(what string, cond *PipelineCond) int {
	p.condSeq++
	condID := p.condSeq
	if err := p.checkCond(cond); err != "" {
		p.SetBuildError(InvalidArgument(what + ": " + err))
		return condID
	}
	if cond.overBlocks() {
		*cond = *p.bindCond(cond, nil)
		return condID
	}
	rootOp := cond.op
	bound := p.bindCond(cond, rootOp)
	if rootOp.Decorators.ProduceCond == nil {
		rootOp.Decorators.ProduceCond = bound
		rootOp.Decorators.CondID = condID
	} else {
		pc := ProducedCond{CondID: condID, Cond: bound}
		rootOp.ExtraConds = append(rootOp.ExtraConds, pc)
		rootOp.Decorators.ExtraConds = append(rootOp.Decorators.ExtraConds, pc)
	}
	return condID
}

// overBlocks reports whether a leaf of c is over the outcome of a Try block.
func (c *PipelineCond) overBlocks() bool {
	return c != nil && (c.block != nil || c.left.overBlocks() || c.right.overBlocks())
}

// checkCond returns why c cannot be a condition of p ("" when it can): every leaf must be over an
// operation or a Try block queued on p (a zero PipelineCond has none), and over one whose work the code
// being queued can count on (try.go).
func (p *Pipeline) checkCond(c *PipelineCond) string {
	switch {
	case c == nil:
		return "a missing operand"
	case c.kind == CondAnd || c.kind == CondOr:
		if e := p.checkCond(c.left); e != "" {
			return e
		}
		return p.checkCond(c.right)
	case c.kind == CondNot:
		return p.checkCond(c.left)
	case c.block != nil:
		return p.checkBlockCond(c.block)
	case c.op == nil:
		return "the condition is a zero PipelineCond; build conditions from a future (f.Found(), f.RowsEq(n), a condition of the statement)"
	case c.op.opIdx >= len(p.opPtrs) || p.opPtrs[c.op.opIdx] != c.op:
		return "the condition is over an operation of another pipeline; use the futures of this pipeline"
	}
	return p.checkBlockUse("the condition is over", c.op)
}

// bindCond returns a copy of c in which every leaf over an operation other than root refers to the
// server-side record its own operation makes of it. c itself is never modified (it may be reused by the
// caller in other conditions).
func (p *Pipeline) bindCond(c *PipelineCond, root *PipelineOp) *PipelineCond {
	if c == nil {
		return nil
	}
	out := *c
	switch c.kind {
	case CondAnd, CondOr, CondNot:
		out.left = p.bindCond(c.left, root)
		out.right = p.bindCond(c.right, root)
	default:
		if c.op != nil && c.op != root {
			out.recorded = p.recordLeaf(c)
		}
	}
	return &out
}

// recordLeaf makes leaf's own operation record the leaf's value and returns the record's ID. Equal
// leaves of one operation share a record.
func (p *Pipeline) recordLeaf(leaf *PipelineCond) int {
	op := leaf.op
	for _, r := range op.Decorators.LeafRecs {
		if r.Cond.kind == leaf.kind && r.Cond.threshold == leaf.threshold && r.Cond.col == leaf.col {
			return r.CondID
		}
	}
	p.condSeq++
	own := *leaf
	own.recorded = 0
	op.Decorators.LeafRecs = append(op.Decorators.LeafRecs, ProducedCond{CondID: p.condSeq, Cond: &own})
	return p.condSeq
}

func (p *Pipeline) releaseArgBufs() {
	for i := range p.ops {
		if p.ops[i].argBuf != nil {
			ReleaseArgs(p.ops[i].argBuf)
			p.ops[i].argBuf = nil
		}
	}
}

func evalGatesGo(gates []BranchGate, condVals map[int]bool) bool {
	for _, g := range gates {
		val, ok := condVals[g.CondID]
		if !ok && g.Cond != nil {
			val = g.Cond.eval()
		}
		if val != g.WantTrue {
			return false
		}
	}
	return true
}

// dbFailed notes that err came from one of p's database calls (begin, a statement, the batch or the commit):
// only such errors can ask for a retry, and in a transaction p was given (not one it began itself) they may
// doom the transaction.
func (p *Pipeline) dbFailed(err error) error {
	if !p.isAbortError(err) {
		if isDatabaseError(err) {
			p.dbErr = err
		}
		_ = p.txCache.Observe(p.engine, err) // which also looks into a canceled context on SQLite
	}
	return err
}

// isAbortError reports whether err is the application's own error of one of p's Abort operations.
func (p *Pipeline) isAbortError(err error) bool {
	for i := range p.ops {
		if op := &p.ops[i]; op.Decorators.IsAbort && op.AbortErr != nil && errors.Is(err, op.AbortErr) {
			return true
		}
	}
	return false
}

// executePipelineOps resolves the queued operations in order: it decides which run (If arms, Try blocks), runs
// each on the sequential path, or reads what a wire driver brought back (wireMode), checks its assertion and
// evaluates its conditions.
func (p *Pipeline) executePipelineOps(ctx context.Context, wireMode bool) error {
	x := opRun{wireMode: wireMode, conds: make(map[int]bool, len(p.ifResults))}
	if f := p.runSpan(ctx, x, 0, len(p.ops), 0, len(p.blocks())); f.err != nil {
		if f.verdict { // no Try block caught it: it is the operation's own error
			if op := &p.ops[f.op]; !op.Decorators.IsAbort && op.OnDone != nil {
				op.OnDone(op.RowCount, f.err)
			}
		}
		return f.err
	}
	for _, r := range p.ifResults {
		r.resolved = true
		if r.skipped || !evalGatesGo(r.base, x.conds) {
			r.skipped = true
			continue
		}
		for i, g := range r.arms {
			if evalGatesGo(g, x.conds) {
				r.taken = i
				break
			}
		}
	}
	return nil
}

// opRun is what one execution of a pipeline's operations carries along. It is passed beside the pipeline, not
// holding it, which keeps the map of a pipeline off the heap.
type opRun struct {
	wireMode bool
	conds    map[int]bool // the values of the conditions produced so far, by ID
}

// opFailure is how running operations ended; the zero value is success.
type opFailure struct {
	err error
	// verdict says that sqlgen itself found the failure (a failed assertion, an Abort, an unresolved forwarded
	// argument), the only kind a Try block catches. The future of the operation, op, has not been told yet.
	verdict bool
	op      int
}

// runSpan runs the operations [i, end) and the Try blocks queued among them: p's blocks [k, kEnd), each with
// the blocks nested in it.
func (p *Pipeline) runSpan(ctx context.Context, x opRun, i, end, k, kEnd int) opFailure {
	for {
		if k < kEnd {
			if b := p.tries.blocks[k]; b.ops.begin == i {
				if f := p.runBlock(ctx, x, b); f.err != nil {
					return f
				}
				i, k = b.ops.end, b.blocks.end
				continue
			}
		}
		if i >= end {
			return opFailure{}
		}
		if f := p.runOp(ctx, x, i); f.err != nil {
			return f
		}
		i++
	}
}

// skip resolves the operations [i, end) as not run.
func (p *Pipeline) skip(i, end int) {
	for ; i < end; i++ {
		p.skipOp(i)
	}
}

func (p *Pipeline) skipOp(i int) {
	op := &p.ops[i]
	op.Skipped = true
	*p.opPtrs[i] = *op
	if op.OnSkipped != nil {
		op.OnSkipped()
	}
}

// skipIfs resolves the If chains [i, end) as not considered.
func (p *Pipeline) skipIfs(i, end int) {
	for _, r := range p.ifResults[i:end] {
		r.skipped = true
	}
}

// runOp runs operation i, unless the If arms around it are not taken.
func (p *Pipeline) runOp(ctx context.Context, x opRun, i int) opFailure {
	op, wireMode := &p.ops[i], x.wireMode
	if !evalGatesGo(op.Input.BranchGates, x.conds) {
		p.skipOp(i)
		return opFailure{}
	}
	verdict := func(err error) opFailure {
		op.Err = err
		*p.opPtrs[i] = *op
		return opFailure{err: err, verdict: true, op: i}
	}
	if op.Decorators.IsAbort {
		return opFailure{err: op.AbortErr, verdict: true, op: i}
	}
	if op.nRefs > 0 {
		if !wireMode {
			if err := resolveRefs(op); err != nil {
				return verdict(err)
			}
		} else if aerr, ok := op.Err.(*ArgError); ok { // a Try block caught it in the batch (TryStepVerdict)
			return verdict(aerr)
		}
	}
	if !wireMode && op.ExecSeq != nil {
		op.Input.BranchGates = nil
		if err := op.ExecSeq(ctx, p, op); err != nil {
			*p.opPtrs[i] = *op
			return opFailure{err: p.dbFailed(err)}
		}
	}
	*p.opPtrs[i] = *op
	if op.Decorators.AssertRows >= 0 && op.RowCount != op.Decorators.AssertRows {
		return verdict(&AssertionError{Statement: op.stmtName(), Package: op.pkgName(), Op: op.opIdx, Label: op.label, Want: op.Decorators.AssertRows, Got: op.RowCount, GotKnown: true})
	}
	if op.Decorators.ProduceCond != nil {
		if wireMode && op.CondSet {
			x.conds[op.Decorators.CondID] = op.CondVal
		} else {
			val := op.Decorators.ProduceCond.eval()
			op.CondVal = val
			op.CondSet = true
			x.conds[op.Decorators.CondID] = val
		}
	}
	for _, ec := range op.ExtraConds {
		if wireMode && ec.Set {
			x.conds[ec.CondID] = ec.Val
		} else {
			x.conds[ec.CondID] = ec.Cond.eval()
		}
	}
	*p.opPtrs[i] = *op
	if op.OnDone != nil {
		op.OnDone(op.RowCount, op.Err)
	}
	return opFailure{}
}

// Flush executes all queued operations in the pipeline. In a transaction InTx manages, a Flush that fails, for
// whatever reason and whether or not anything was sent, makes the transaction rollback-only (TxFailedError).
func (p *Pipeline) Flush() error {
	if p.ownsTx {
		return ErrFlushInPipelineTx
	}
	if tc := p.txCache; tc != nil && !p.flushed {
		if err := tc.enter(); err != nil { // nothing is sent
			tc.runRefused(err)
			p.syncOpsFromPtrs()
			p.finish(err)
			return err
		}
		defer tc.leave() // after flush recorded how it ended
	}
	return p.flush()
}

// flush is Flush of a pipeline whose transaction, if it has one, already admitted the run.
func (p *Pipeline) flush() (err error) {
	returned := false
	defer func() {
		if err != nil || !returned {
			p.txCache.pipelineFailed(err)
		}
	}()
	if p.scope != nil || p.cur != nil {
		s := p.scope
		if s == nil {
			s = p.cur
		}
		what := "an If arm's handle or while an If arm's closure is running; flush the pipeline itself, after its If chains"
		if s.kind != scopeArm {
			what = "the handle of " + s.kind.String() + " or while its closure is running; flush the pipeline itself, after its Try blocks"
		}
		err = InvalidArgument("Flush was called on " + what)
		p.SetBuildError(err)
	} else {
		err = p.run()
	}
	returned = true
	return err
}

func (p *Pipeline) run() (err error) {
	if p.flushed {
		// Flush is idempotent: it reports the outcome of the run, unless something was queued after it.
		if p.lateErr != nil {
			return p.lateErr
		}
		return p.failErr
	}
	defer func() { p.failErr = err }()
	p.flushed = true
	p.syncOpsFromPtrs()
	if p.tries != nil {
		for i := range p.ops {
			p.ops[i].tries = p.tries
		}
	}
	defer p.releaseArgBufs()

	if p.buildErr != nil {
		return p.buildErr
	}
	if len(p.ops) == 0 {
		if p.tries == nil {
			return nil
		}
		return p.executePipelineOps(p.ctx, true) // blocks with nothing in them: they commit, and nothing is sent
	}
	if p.tries != nil && p.txCache != nil && p.txCache.scope.depth+p.tries.depth > maxNesting {
		return tooDeep()
	}
	if done, err := p.prepareNoOps(); err != nil {
		return err
	} else if done {
		return p.executePipelineOps(p.ctx, true)
	}
	if err := p.txCache.refusal(); err != nil {
		return err
	}
	if p.lazyEngine && p.onlyClientSide() { // only Abort and operations with nothing to send: no database
		return p.executePipelineOps(p.ctx, false)
	}
	switch {
	case p.txCache != nil:
		return p.flushInTx()
	case p.ownsTx:
		return p.flushOwnTx()
	default:
		return p.flushStandalone()
	}
}

// RefuseViewFlush is Flush on a view of p made by WrapPipeline, which cannot run the pipeline. It is a failed
// Flush like any other for the transaction. Used by generated code.
func RefuseViewFlush(p *Pipeline) error {
	err := InvalidArgument("Flush was called on a view made by WrapPipeline; the pipeline's owner flushes it")
	p.txCache.pipelineFailed(err)
	return err
}

// flushInTx runs the pipeline inside a transaction somebody else began (a user-managed *sql.Tx, or the
// portable PipelineTx path): ops only, in one round-trip when the connection is a wire.Pipeliner behind
// WrapConnector, otherwise one statement at a time.
func (p *Pipeline) flushInTx() error {
	if p.db != nil {
		if _, isWrapped := p.db.Driver().(*wrappedDriver); isWrapped && !p.noWire {
			ops, restore := p.wireOps()
			payload := &pipelineCtxPayload{
				dialect: p.dialect,
				cache:   p.cache,
				ops:     ops,
				tries:   p.tries,
				tryBusy: p.tries != nil && !p.txCache.blockFree(),
			}
			err := p.sendInTx(payload)
			if payload.handled {
				var doubted *paramShape
				if err != nil && !payload.unsent {
					doubted = p.cache.doubtParamTypes(ops, err)
				}
				restore()
				p.cache.noteWire()
				if err != nil {
					if payload.unsent {
						return err // rendering failed (a failed description declines the batch instead)
					}
					err = p.dbFailed(err)
					if doubted != nil && (p.ownsTx || p.txCache.managed()) {
						err = &doubtError{error: err, db: p.db, cache: p.cache, doubted: doubted}
					}
					return err
				}
				return p.executePipelineOps(p.ctx, true)
			}
			if payload.declined != nil {
				p.noteNoWire(payload.declined)
			}
		}
	}
	return p.runSequential()
}

// sendInTx hands the batch of payload to the connection of p's transaction, with the savepoint statements its
// level needs ahead of it.
func (p *Pipeline) sendInTx(payload *pipelineCtxPayload) error {
	send := func() error {
		_, err := p.txCache.tx.ExecContext(withPipelinePayload(p.ctx, payload), "--sqlgen:pipeline")
		return err
	}
	level := p.txCache.scope
	pre := level.beforeBatch()
	if pre == nil {
		return send()
	}
	payload.pre = pre
	err := func() (err error) {
		returned := false
		defer func() { // also when the driver panics, which leaves unknown what of the batch reached the server
			pre.Sent = pre.Sent || !returned
			pre.finish(level, err)
		}()
		err = send()
		returned = true
		return err
	}()
	if !pre.refused {
		return err
	}
	// The connection runs batches but no preamble: the savepoints go ahead on their own.
	payload.pre = nil
	if err := p.txCache.materialize(p.ctx); err != nil {
		payload.handled, payload.unsent = true, true
		return err
	}
	return send()
}

// noteNoWire records that a wire driver declined the batch (err wraps ErrWireNotApplicable).
func (p *Pipeline) noteNoWire(err error) {
	p.fbSet = true
	p.fbReason, p.fbErr = fallbackReasonOf(err), err
}

// noteNoWireDetail records a reason the runtime itself found, with its own words.
func (p *Pipeline) noteNoWireDetail(reason FallbackReason, detail string) {
	if !p.fbSet {
		p.fbSet, p.fbReason, p.fbDetail = true, reason, detail
	}
}

// requiredError is the error a WireRequired flush ends with (its text is built here, not on the counted path).
func (p *Pipeline) requiredError() error {
	detail := p.fbDetail
	if p.fbErr != nil {
		detail = fallbackText(p.fbErr)
	}
	return &WireRequiredError{Reason: p.fbReason, Detail: detail}
}

// noteNoWireWhy records a reason the runtime itself found, unless a driver's is known already.
func (p *Pipeline) noteNoWireWhy(reason FallbackReason) {
	p.noteNoWireDetail(reason, reason.detail())
}

// refuseSequential is the check before the sequential fallback begins a transaction of its own: on a
// Queries made with WireRequired, when no wire connection can carry the pipeline (the *sql.DB is not
// opened through a wire driver, or a driver declined it), it returns the error the flush ends with, before
// anything was sent. (A wrapped connector may still take the batch inside the transaction: flushInTx.)
func (p *Pipeline) refuseSequential() error {
	if !p.cache.requiresWire() {
		return nil
	}
	if p.db != nil {
		if _, wrapped := p.db.Driver().(*wrappedDriver); wrapped && !p.noWire {
			return nil
		}
	}
	if !p.fbSet {
		p.noteNoWireWhy(p.unwiredReason())
	}
	return p.requiredError()
}

// runSequential runs the pipeline statement by statement (the portable fallback), counting why, or, on a
// Queries made with WireRequired, refuses to: nothing has been sent when this is called.
func (p *Pipeline) runSequential() error {
	if !p.fbSet {
		p.noteNoWireWhy(p.unwiredReason())
	}
	if p.cache.requiresWire() {
		return p.requiredError()
	}
	p.cache.noteSequential(p.fbReason)
	return p.executePipelineOps(p.ctx, false)
}

// unwiredReason says why a pipeline that no driver declined has no wire connection: the *sql.DB is not
// opened through a wire driver, or it is and the pipeline runs in a transaction the caller began.
func (p *Pipeline) unwiredReason() FallbackReason {
	if p.db != nil {
		if _, ok := p.db.Driver().(markedDriver); ok {
			return FallbackUserTx
		}
	}
	return FallbackNotWireConn
}

// flushWireConn tries the single-round-trip paths on a pooled connection obtained through db.Conn and
// conn.Raw. handled reports whether a wire pipeliner executed the batch (err is then its outcome, as
// commitOutcome returns it, when the driver reported a *CommitError); when it is false nothing was sent and
// the caller falls back.
// A wire.TxPipeliner (BEGIN + ops + COMMIT) is always preferred; a plain wire.Pipeliner is used only when
// allowPlain is set, because it cannot begin or commit a transaction by itself.
func (p *Pipeline) flushWireConn(txOpts *sql.TxOptions, allowPlain bool) (handled bool, err error) {
	if p.db == nil || p.noWire {
		return false, nil
	}
	// Until it gives conn back, the run takes no other connection of the pool: conn may be its only one.
	conn, cerr := p.db.Conn(p.ctx)
	if cerr != nil {
		if p.cache.requiresWire() {
			return true, p.dbFailed(cerr) // the real error, not a reason: nothing is wrong with the wiring
		}
		return false, nil
	}
	var wireErr error
	canPipeline, tryRefused := false, false
	// send runs the pipeline's operations through exec, a method of pipeliner. A batch whose failed operation
	// cast with a cached parameter description the server now contradicts was rolled back as a whole: it is
	// sent once more.
	send := func(pipeliner, driverConn any, exec func(ops []PipelineOp) error) {
		handled = true
		ops, restore := p.wireOps()
		for retried := false; ; retried = true {
			wireErr = nil
			if prerenders(pipeliner) {
				wireErr = renderPipelineBatch(p.ctx, paramDescriberOf(driverConn), p.dialect, p.cache, p.tries, ops)
			}
			if wireErr == nil {
				wireErr = exec(ops)
			}
			doubted := p.cache.doubtParamTypes(ops, wireErr)
			if retried || doubted == nil || !p.cache.lookAgain(p.ctx, paramDescriberOf(driverConn), doubted) {
				break
			}
			for i := range ops {
				ops[i].Err = nil
			}
		}
		if !errors.Is(wireErr, ErrWireNotApplicable) {
			restore()
		} else {
			dropCondArgs(ops)
		}
	}
	rawErr := conn.Raw(func(driverConn any) error {
		tp, wp := wireTxPipelinerOf(driverConn), wirePipelinerOf(driverConn)
		canPipeline = tp != nil || wp != nil
		if p.tries != nil && !runsTryBlocks(driverConn) {
			tryRefused = canPipeline
			return nil
		}
		if tp != nil {
			send(tp, driverConn, func(ops []PipelineOp) error { return tp.ExecTxPipeline(p.ctx, txOpts, ops) })
			return nil
		}
		if allowPlain && wp != nil {
			send(wp, driverConn, func(ops []PipelineOp) error { return wp.ExecPipeline(p.ctx, ops) })
		}
		return nil
	})
	_ = conn.Close()
	if rawErr != nil {
		if p.cache.requiresWire() {
			return true, p.dbFailed(rawErr)
		}
		return false, nil
	}
	if !handled {
		switch {
		case !canPipeline:
			// the connection runs no batches at all (a wrapped plain driver): nothing else will either
			p.noWire = true
			p.noteNoWireWhy(FallbackNotWireConn)
		case tryRefused:
			p.noWire = true
			p.noteNoWire(errTryUnsupported)
		}
		return false, nil
	}
	if errors.Is(wireErr, ErrWireNotApplicable) {
		p.noWire = true
		p.noteNoWire(wireErr)
		return false, nil
	}
	p.cache.noteWire()
	if wireErr != nil {
		var ce *CommitError
		if errors.As(wireErr, &ce) {
			if wireErr == error(ce) {
				wireErr = ce.Err // the marker itself never reaches the caller
			}
			return true, p.commitFailed(wireErr)
		}
		return true, p.dbFailed(wireErr)
	}
	return true, p.executePipelineOps(p.ctx, true)
}

// commitFailed notes err, the failure of p's own COMMIT or of a batch carrying it, and returns the error the
// run ends with (commitFailure).
func (p *Pipeline) commitFailed(err error) error {
	p.atCommit = true
	return commitFailure(p.dbFailed(err))
}

// flushStandalone runs a Pipeline that is not bound to any transaction: atomically (all or nothing),
// in one round-trip when the connection supports it.
func (p *Pipeline) flushStandalone() error {
	if handled, err := p.flushWireConn(nil, true); handled {
		return err
	}

	// Sequential fallback inside an implicit transaction.
	if err := p.refuseSequential(); err != nil {
		return err
	}
	tx, err := p.db.BeginTx(p.ctx, nil)
	if err != nil {
		return err
	}
	return p.runInPrivateTx(tx, func() error { return CommitTx(p.ctx, tx) })
}

// flushOwnTx runs a PipelineTx attempt: the runtime owns the transaction. With a wire.TxPipeliner
// connection BEGIN, every operation and COMMIT travel in one round-trip; otherwise it falls back to
// BeginTx + flushInTx + Commit. A failure at the COMMIT sets atCommit (commitFailed).
func (p *Pipeline) flushOwnTx() error {
	if handled, err := p.flushWireConn(p.txOpts, false); handled {
		return err
	}
	if err := p.refuseSequential(); err != nil {
		return err
	}
	tx, err := p.db.BeginTx(p.ctx, p.txOpts)
	if err != nil {
		return p.dbFailed(err)
	}
	return p.runInPrivateTx(tx, func() error {
		if err := p.ctx.Err(); err != nil { // no COMMIT is sent: not a failure of one
			_ = tx.Rollback()
			return err
		}
		if err := tx.Commit(); err != nil {
			return p.commitFailed(err)
		}
		return nil
	})
}

// runInPrivateTx runs p's operations in tx, which the run began for itself, then ends it with finish, which
// commits or rolls it back. A run that leaves any other way, by a panic or runtime.Goexit (t.FailNow in a result's
// scan function), rolls tx back, so that its connection is given back, before the exit goes on.
func (p *Pipeline) runInPrivateTx(tx *sql.Tx, finish func() error) error {
	tc := newPrivateTxStmtCache(tx)
	ended := false
	defer func() {
		_ = tc.Close()
		if !ended {
			_ = tx.Rollback()
		}
	}()
	p.txCache = tc
	err := p.flushInTx()
	if err != nil {
		_ = tx.Rollback()
	} else {
		err = finish()
	}
	ended = true
	tc.awaitPromotions() // tx gave its connection back
	return err
}

// TxRetryPolicy configures automatic exponential-backoff retries on transient transaction conflicts.
type TxRetryPolicy struct {
	MaxRetries int
	BaseDelay  time.Duration
	MaxDelay   time.Duration
}

// DefaultRetryPolicy returns the standard production retry policy for serialization/deadlock errors.
func DefaultRetryPolicy() TxRetryPolicy {
	return TxRetryPolicy{
		MaxRetries: 5,
		BaseDelay:  2 * time.Millisecond,
		MaxDelay:   100 * time.Millisecond,
	}
}

// txCfg holds transaction execution options. It is passed by value, so that applying options allocates
// nothing.
type txCfg struct {
	RetryPolicy TxRetryPolicy
	isolation   sql.IsolationLevel
	set, twice  txOptionSet
}

// txOptionSet says which options were given.
type txOptionSet uint8

const (
	txOptionRetry txOptionSet = 1 << iota
	txOptionIsolation
	txOptionReadOnly
)

func (c txCfg) with(o txOptionSet) txCfg {
	c.twice |= c.set & o
	c.set |= o
	return c
}

// TxOption configures InTx and PipelineTx execution. Each option may be given once.
type TxOption func(txCfg) txCfg

// WithTxRetry enables automatic retries with exponential backoff and full jitter according to policy.
func WithTxRetry(policy TxRetryPolicy) TxOption {
	return func(cfg txCfg) txCfg {
		cfg.RetryPolicy = policy
		return cfg.with(txOptionRetry)
	}
}

// TxIsolation is runtime.Isolation: the isolation level of the transaction.
func TxIsolation(level sql.IsolationLevel) TxOption {
	return func(cfg txCfg) txCfg {
		cfg.isolation = level
		return cfg.with(txOptionIsolation)
	}
}

// TxReadOnly is runtime.ReadOnly: a read-only transaction.
func TxReadOnly() TxOption {
	return func(cfg txCfg) txCfg { return cfg.with(txOptionReadOnly) }
}

// neverRetried: errors after which running the work again is wrong whatever else they carry.
func neverRetried(err error) bool {
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, ErrAssertionFailed) ||
		errors.Is(err, ErrCommittedResultUnreadable) ||
		errors.Is(err, ErrCommitOutcomeUnknown)
}

// IsRetryableTxError classifies err, which a database call returned: whether it is a transient deadlock, lock
// timeout, serialization failure or (before the commit) lost connection (go-sql-driver's ErrInvalidConn and pgx's
// ErrConnClosed included). Transport drops during Commit are never retried. It reads message texts and treats
// every net.Error as the database connection's, so it must not be given an application's error; InTx and
// PipelineTx apply it only to what their own calls returned.
func IsRetryableTxError(err error, duringCommit bool) bool {
	if err == nil || neverRetried(err) {
		return false
	}
	// Ahead of the COMMIT a lost connection takes the transaction with it and nothing of it is kept; a COMMIT may
	// have been processed before the connection broke.
	if isConnectionError(err) {
		return !duringCommit
	}

	// Structured codes first (errors.As walks wrapped errors, e.g. fmt.Errorf("...: %w", err)).
	var st interface{ SQLState() string }
	if errors.As(err, &st) {
		switch st.SQLState() {
		case "40001", "40P01", "55P03":
			return true
		}
	}
	var cd interface{ Code() int }
	if errors.As(err, &cd) {
		code := cd.Code()
		if retryableMySQLNumber(code) {
			return true
		}
		if lowByte := code & 0xFF; lowByte == 5 || lowByte == 6 { // SQLITE_BUSY / SQLITE_LOCKED (+ extended codes)
			return true
		}
	}
	var num interface{ Number() uint16 }
	if errors.As(err, &num) {
		if retryableMySQLNumber(int(num.Number())) {
			return true
		}
	}

	// Drivers that expose codes as struct fields rather than methods (go-sql-driver/mysql's
	// MySQLError.Number / .SQLState) are recognised by their stable message text.
	// Only unambiguous driver phrasing: a bare "40001" or "deadlock" would also match data values in
	// permanent errors (e.g. "Duplicate entry '40001' for key ...") and make RunTxWithRetry re-run a
	// transaction that can never succeed.
	msg := strings.ToLower(err.Error())
	for _, marker := range transientErrorMarkers {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

// retryableMySQLNumber: MySQL/MariaDB error numbers that are transient and safe to retry: 1213 deadlock,
// 1205 lock wait timeout, MariaDB's 1020 (record changed since last read), and TiDB's 9007 (write conflict, "try again later") and 8022 ("KV error safe to
// retry", raised at commit).
func retryableMySQLNumber(n int) bool {
	switch n {
	case 1213, 1205, 1020, 9007, 8022:
		return true
	}
	return false
}

var transientErrorMarkers = []string{
	"sqlstate 40001", "sqlstate 40p01", "sqlstate 55p03", // PostgreSQL / CockroachDB
	"deadlock detected", "could not serialize access", "restart transaction", // PostgreSQL / CockroachDB
	"error 1213 (", "error 1205 (", // MySQL / MariaDB: deadlock, lock wait timeout
	"error 9007 (", "error 8022 (", "[try again later]", // TiDB: write conflict, KV error safe to retry
	"deadlock found when trying to get lock", "lock wait timeout exceeded",
	"record has changed since last read",                                             // MariaDB 11.6+ (innodb_snapshot_isolation): error 1020, "try restarting transaction"
	"sqlite_busy", "sqlite_locked", "database is locked", "database table is locked", // SQLite
}

// txOptions returns the options to begin the transaction with: given (the *sql.TxOptions of the generated
// InTx and PipelineTx), or what Isolation and ReadOnly ask for, nil for neither. Both at once are refused.
func (c txCfg) txOptions(given *sql.TxOptions) (*sql.TxOptions, error) {
	if c.set&(txOptionIsolation|txOptionReadOnly) == 0 {
		return given, nil
	}
	if given != nil {
		return nil, InvalidArgument("both a *sql.TxOptions and a runtime.Isolation or runtime.ReadOnly option were passed; use the options")
	}
	return &sql.TxOptions{Isolation: c.isolation, ReadOnly: c.set&txOptionReadOnly != 0}, nil
}

// joinedTxOptions refuses transaction options for work that joins a transaction somebody else began: the
// isolation level and the read-only mode of that transaction are fixed, so asking for others would be ignored.
// (A retry policy is accepted and not used: the outermost scope owns the retries.)
func joinedTxOptions(txOpts *sql.TxOptions) error {
	if txOpts != nil {
		return InvalidArgument("transaction options (isolation level, read-only) were passed to InTx or PipelineTx on a view that already runs in a transaction; they are fixed by the transaction's owner, so pass nil")
	}
	return nil
}

// RunTxWithRetry executes attemptFn inside a transaction managed by db, applying opts (such as WithTxRetry).
// With a non-nil existingTxCache the attempt is a nested transaction of that one (a savepoint; nested.go): no
// retry, no commit, and a failure undoes the attempt's work only. A transaction, nested or not, that can only
// be rolled back is never kept, whatever attemptFn returns.
func RunTxWithRetry(
	ctx context.Context,
	db *sql.DB,
	existingTxCache *TxStmtCache,
	txOpts *sql.TxOptions,
	opts []TxOption,
	attemptFn func(txCache *TxStmtCache) error,
) error {
	cfg, txOpts, err := txSettings(txOpts, opts)
	if err != nil {
		return err
	}
	if existingTxCache != nil {
		if err := joinedTxOptions(txOpts); err != nil {
			return err
		}
		return existingTxCache.nest(ctx, nestScope, attemptFn)
	}
	return runManaged(ctx, db, txOpts, cfg.RetryPolicy, newRegisteredTxStmtCache, attemptFn)
}

// runManaged runs attemptFn in a transaction of db that it begins, commits and rolls back, with the scope
// newScope makes for it, again under policy when the database asks for it. Once attemptFn returned, or left
// by panicking, the scope admits nothing more, and what it had admitted (a statement or a pipeline run of a
// goroutine attemptFn did not wait for) is waited for before the scope is read and the transaction ends.
func runManaged(
	ctx context.Context,
	db *sql.DB,
	txOpts *sql.TxOptions,
	policy TxRetryPolicy,
	newScope func(*sql.Tx) *TxStmtCache,
	attemptFn func(txCache *TxStmtCache) error,
) error {
	return retryTx(ctx, policy, func() (failure attemptFailure) {
		tx, err := db.BeginTx(ctx, txOpts)
		if err != nil {
			return attemptFailure{err: err, own: []error{err}}
		}
		tc := newScope(tx)
		returned := false
		defer func() {
			if !returned { // attemptFn panicked (or Goexit)
				_ = tc.scope.close(ctx)
			}
			tc.end()
			if !returned {
				_ = tx.Rollback()
				return
			}
			tc.awaitPromotions() // tx was committed or rolled back: it gave its connection back
		}()
		err = attemptFn(tc)
		unfinished := tc.scope.close(ctx)
		if err == nil {
			err = unfinished
		}
		if err == nil {
			err = tc.refusal() // attemptFn swallowed what doomed the transaction
		}
		if err == nil {
			err = ctx.Err() // no COMMIT is sent: not a failure of one
		}
		returned = true
		if err != nil {
			_ = tx.Rollback()
			return attemptFailure{err: err, own: tc.scope.ownErrors()}
		}
		if err = tx.Commit(); err != nil {
			return attemptFailure{err: commitFailure(err), duringCommit: true, own: []error{err}}
		}
		return attemptFailure{}
	})
}

// RunPipelineTx implements PipelineTx. build queues the operations on the pipeline it is given; the
// runtime then executes them in one transaction, retrying the whole attempt (build included) under
// WithTxRetry. When the pooled connection is a wire.TxPipeliner the attempt costs a single network
// round-trip, BEGIN and COMMIT included; otherwise it is BeginTx, the portable execution of the queued
// operations, Commit. When existingTxCache is non-nil the pipeline runs as a nested transaction of that one (a
// savepoint; no retry, no commit): a failure undoes its work only.
func RunPipelineTx(
	ctx context.Context,
	db *sql.DB,
	cache *StmtCache,
	existingTxCache *TxStmtCache,
	usePrepared bool,
	engine Engine,
	txOpts *sql.TxOptions,
	opts []TxOption,
	build func(p *Pipeline) error,
) error {
	cfg, txOpts, err := txSettings(txOpts, opts)
	if err != nil {
		return err
	}
	if existingTxCache != nil {
		if err := joinedTxOptions(txOpts); err != nil {
			return err
		}
		return existingTxCache.nest(ctx, nestRun, func(tc *TxStmtCache) error {
			p := NewPipeline(ctx, db, cache, tc, usePrepared, engine)
			if err := p.buildWith(build); err != nil {
				return err
			}
			return p.flush() // admitted with the nested transaction: one run, which completes
		})
	}
	return retryTx(ctx, cfg.RetryPolicy, func() attemptFailure {
		p := NewPipeline(ctx, db, cache, nil, usePrepared, engine)
		p.ownsTx = true
		p.txOpts = txOpts
		if err := p.buildWith(build); err != nil {
			return attemptFailure{err: err}
		}
		failure := attemptFailure{err: p.run()}
		failure.duringCommit = p.atCommit
		if p.dbErr != nil {
			failure.own = []error{p.dbErr}
		}
		return failure
	})
}

// buildWith runs build over p. A build that fails, or does not return, leaves p expired: nothing it queued is
// sent, and anything queued on it afterwards fails with ErrPipelineRan.
func (p *Pipeline) buildWith(build func(p *Pipeline) error) (err error) {
	returned := false
	defer func() {
		if !returned {
			p.finish(errDidNotReturn)
		}
	}()
	err = build(p)
	returned = true
	if err != nil {
		p.finish(err)
	}
	return err
}

// txSettings applies opts, which must each be non-nil and given once, and returns them with the options to
// begin the transaction with (txCfg.txOptions).
func txSettings(given *sql.TxOptions, opts []TxOption) (txCfg, *sql.TxOptions, error) {
	cfg, err := txConfig(opts)
	if err != nil {
		return cfg, nil, err
	}
	txOpts, err := cfg.txOptions(given)
	return cfg, txOpts, err
}

func txConfig(opts []TxOption) (txCfg, error) {
	var cfg txCfg
	for _, opt := range opts {
		if opt == nil {
			return cfg, InvalidArgument("a nil transaction option was passed")
		}
		cfg = opt(cfg)
	}
	switch {
	case cfg.twice&txOptionRetry != 0:
		return cfg, InvalidArgument("the transaction option WithTxRetry was passed twice")
	case cfg.twice&txOptionIsolation != 0:
		return cfg, InvalidArgument("the transaction option Isolation was passed twice")
	case cfg.twice&txOptionReadOnly != 0:
		return cfg, InvalidArgument("the transaction option ReadOnly was passed twice")
	}
	return cfg, nil
}

// attemptFailure is how a transaction attempt ended; err is nil when it succeeded.
type attemptFailure struct {
	err          error
	duringCommit bool    // a dropped connection there leaves the outcome unknown
	own          []error // what the attempt's own database calls returned
}

// retryTx runs attempt until it succeeds, fails permanently, or policy.MaxRetries is exhausted, sleeping
// an exponentially growing, fully jittered delay between attempts. retryableAttempt decides which failures
// the database itself asks to be run again.
func retryTx(ctx context.Context, policy TxRetryPolicy, attempt func() attemptFailure) error {
	for n := 0; ; n++ {
		f := attempt()
		err := f.err
		if err == nil {
			return nil
		}
		if n >= policy.MaxRetries || !retryableAttempt(err, f.duringCommit, f.own) && (f.duringCommit || neverRetried(err) || !describedAnew(ctx, err)) {
			return err
		}
		base := policy.BaseDelay
		if base <= 0 {
			base = 2 * time.Millisecond
		}
		maxD := policy.MaxDelay
		if maxD <= 0 {
			maxD = 100 * time.Millisecond
		}
		shift := n
		if shift > 20 {
			shift = 20
		}
		ceil := base << shift
		if ceil > maxD || ceil <= 0 {
			ceil = maxD
		}
		sleepDur := time.Duration(rand.Int64N(int64(ceil) + 1))
		timer := time.NewTimer(sleepDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
