package sqlgen

import (
	"database/sql"

	"github.com/CAFxX/sqlgen/genrt"
)

// Pipeline is the handle of a pipeline that is shared by every generated package queuing on it: the
// Runtime method of a generated Pipeline returns it, and each package's WrapPipeline turns it back into
// that package's typed view. Code that owns no generated package (an application layer composing the steps
// of several packages) holds this type, branches on it with If and Abort, and makes parts of it undoable with
// Try.
//
// The handle the closure of an If arm, a Try block or its Else receives is scoped to it: it can queue only
// while the closure runs, and while it runs no other handle can queue (doing so fails the pipeline with
// ErrInvalidArgument), so every operation lands in the branch its code is written in. A Pipeline cannot
// flush: the pipeline's owner (the generated Pipeline it came from, or the PipelineTx that made it) does.
// Like every pipeline handle it is not safe for concurrent use.
type Pipeline genrt.Pipeline

// If starts an If chain on p: fn queues the arm's operations (of any generated package, through its
// WrapPipeline) on the handle it receives, which runs them only when cond holds. That handle can queue only
// while fn runs, and no other handle can meanwhile. Add arms with ElseIf and Else (at most one arm runs);
// Taken(i) reports which one ran. It is the same chain as a generated Pipeline's If, for code that is not
// written against one package. It panics on a nil or zero *Pipeline, which has no pipeline to report the
// error on.
func (p *Pipeline) If(cond PipelineCond, fn func(*Pipeline)) *IfChain[*Pipeline] {
	return (*IfChain[*Pipeline])(genrt.If((*genrt.Pipeline)(p.valid("If")), genrt.PipelineCond(cond), fn, armHandle))
}

// Try queues a Try block on p: fn queues the operations of its body (of any generated package, through its
// WrapPipeline) on the handle it receives, and their writes stand only if all of them succeed. A failed
// assertion, an Abort or an unresolved forwarded argument in the body rolls the block back, and the pipeline
// goes on, with the alternative (Else) if there is one; any other error (a database error, a canceled context)
// fails the pipeline as it would anywhere, and leaves the transaction rollback-only. The values and conditions
// of the body's operations are usable inside it, and after it only in an If arm on Committed(). It is the same
// block as a generated Pipeline's Try. It panics on a nil or zero *Pipeline.
func (p *Pipeline) Try(fn func(*Pipeline)) *Try[*Pipeline] {
	return (*Try[*Pipeline])(genrt.QueueTry((*genrt.Pipeline)(p.valid("Try")), fn, armHandle))
}

// Abort fails the pipeline with err when the operation runs (inside an If arm: when the arm is taken); the
// transaction rolls back, or, inside a Try block, that block does. A nil err fails it with ErrAssertionFailed.
// It panics on a nil or zero *Pipeline.
func (p *Pipeline) Abort(err error) { (*genrt.Pipeline)(p.valid("Abort")).Abort(err) }

// armHandle makes the handle an If arm's closure receives. It captures nothing, so queuing an arm
// allocates no closure.
func armHandle(h *genrt.Pipeline) *Pipeline { return (*Pipeline)(h) }

func (p *Pipeline) valid(what string) *Pipeline {
	if !genrt.ValidPipeline((*genrt.Pipeline)(p)) {
		panic("sqlgen: " + what + " on a nil or zero *sqlgen.Pipeline: use the handle a generated Pipeline's Runtime() returns")
	}
	return p
}

// PipelineCond is a boolean condition over the results of operations queued on a pipeline, made by the
// Found, NotFound and Rows* methods of the futures, or by a condition that a statement declares in the
// conds: key of its sqlgen.yaml (generated as the methods of <Statement>Where(future)), and combined with
// And, Or and Not. It is passed to the If and ElseIf of a pipeline. The zero PipelineCond is invalid:
// using it fails the pipeline with ErrInvalidArgument.
type PipelineCond genrt.PipelineCond

// And combines c and other with a logical AND.
func (c PipelineCond) And(other PipelineCond) PipelineCond {
	return PipelineCond(genrt.PipelineCond(c).And(genrt.PipelineCond(other)))
}

// Or combines c and other with a logical OR.
func (c PipelineCond) Or(other PipelineCond) PipelineCond {
	return PipelineCond(genrt.PipelineCond(c).Or(genrt.PipelineCond(other)))
}

// Not negates c.
func (c PipelineCond) Not() PipelineCond { return PipelineCond(genrt.PipelineCond(c).Not()) }

// IfChain is an If block of a pipeline: If starts it with its first arm, ElseIf adds an arm, Else adds
// the final arm and ends the chain. At most one arm runs: the first whose condition holds, else the Else
// arm. Each arm's closure receives a handle scoped to that arm: it can queue only while the closure runs.
// Once the pipeline ran, Taken reports which arm ran.
type IfChain[P any] genrt.IfChain[P]

// ElseIf adds an arm that runs when no earlier arm of the chain ran and cond holds. It must directly follow
// the chain's previous arm, on the same pipeline handle.
func (c *IfChain[P]) ElseIf(cond PipelineCond, fn func(P)) *IfChain[P] {
	return (*IfChain[P])((*genrt.IfChain[P])(c).ElseIf(genrt.PipelineCond(cond), fn))
}

// Else adds the final arm, which runs when no other arm of the chain ran, and ends the chain: adding
// another arm afterwards fails the pipeline with ErrInvalidArgument.
func (c *IfChain[P]) Else(fn func(P)) *IfChain[P] {
	return (*IfChain[P])((*genrt.IfChain[P])(c).Else(fn))
}

// Taken reports whether arm i ran: 0 is the If arm, 1 the first ElseIf, and so on; the Else arm (if any)
// is the index after the last ElseIf. It is false for every arm before the pipeline ran successfully, and
// when the chain sits inside an enclosing arm that did not run (Skipped). An i that names no arm of the
// chain panics.
func (c *IfChain[P]) Taken(i int) bool { return (*genrt.IfChain[P])(c).Taken(i) }

// Skipped reports whether the chain sat inside an enclosing If arm that did not run, so that none of its
// conditions was considered (false before the pipeline ran successfully).
func (c *IfChain[P]) Skipped() bool { return (*genrt.IfChain[P])(c).Skipped() }

// Try is a Try block of a pipeline: Pipeline.Try starts it with its body, Else adds the alternative. Each
// closure receives a handle scoped to it. Once the pipeline ran, Err says what became of the block.
type Try[P any] genrt.Try[P]

// Else adds the alternative of the block, which runs only after the block was rolled back, and outside it: a
// failure of the alternative fails what is around the Try, the pipeline or an enclosing block. It must directly
// follow its Try, on the same pipeline handle. What the alternative produces is usable inside it, and after it
// only in an If arm on RolledBack().
func (t *Try[P]) Else(fn func(P)) *Try[P] { return (*Try[P])((*genrt.Try[P])(t).Else(fn)) }

// Label names the block in its *RolledBackError and in the errors of queuing.
func (t *Try[P]) Label(label string) *Try[P] { return (*Try[P])((*genrt.Try[P])(t).Label(label)) }

// Committed is the condition "the block ran and its writes stand", for an If queued after the block (and its
// Else). It is false when the block was rolled back, and when an If arm around the Try was not taken.
func (t *Try[P]) Committed() PipelineCond { return PipelineCond((*genrt.Try[P])(t).Committed()) }

// RolledBack is the condition "the block ran and was rolled back", for an If queued after the block (and its
// Else). It is false when the block committed, and when an If arm around the Try was not taken.
func (t *Try[P]) RolledBack() PipelineCond { return PipelineCond((*genrt.Try[P])(t).RolledBack()) }

// Err says what became of the block once the pipeline ran: nil when its writes stand (as far as the pipeline
// goes), the *RolledBackError (errors.Is ErrRolledBack) of the block, or of one around it, that undid them,
// ErrBranchNotTaken when the block did not run. Before the pipeline ran it is ErrFutureNotReady, and after a
// failed run the pipeline's error.
func (t *Try[P]) Err() error { return (*genrt.Try[P])(t).Err() }

// ExecFuture represents the pending result of an exec statement queued in a Pipeline.
type ExecFuture genrt.ExecFuture

// RowsEq is the condition "the operation affects exactly n rows".
func (f *ExecFuture) RowsEq(n int64) PipelineCond {
	return PipelineCond((*genrt.ExecFuture)(f).RowsEq(n))
}

// RowsGt is the condition "the operation affects more than n rows".
func (f *ExecFuture) RowsGt(n int64) PipelineCond {
	return PipelineCond((*genrt.ExecFuture)(f).RowsGt(n))
}

// RowsGe is the condition "the operation affects at least n rows".
func (f *ExecFuture) RowsGe(n int64) PipelineCond {
	return PipelineCond((*genrt.ExecFuture)(f).RowsGe(n))
}

// RowsLt is the condition "the operation affects fewer than n rows".
func (f *ExecFuture) RowsLt(n int64) PipelineCond {
	return PipelineCond((*genrt.ExecFuture)(f).RowsLt(n))
}

// RowsLe is the condition "the operation affects at most n rows".
func (f *ExecFuture) RowsLe(n int64) PipelineCond {
	return PipelineCond((*genrt.ExecFuture)(f).RowsLe(n))
}

// Found is the condition "the operation affects at least one row".
func (f *ExecFuture) Found() PipelineCond { return PipelineCond((*genrt.ExecFuture)(f).Found()) }

// NotFound is the condition "the operation affects no row".
func (f *ExecFuture) NotFound() PipelineCond { return PipelineCond((*genrt.ExecFuture)(f).NotFound()) }

// Label names the operation for error reports: a failed assertion on it returns an *AssertionError whose
// Label field (and message) carry label, next to the operation's queue position (AssertionError.Op).
func (f *ExecFuture) Label(label string) *ExecFuture {
	return (*ExecFuture)((*genrt.ExecFuture)(f).Label(label))
}

// AssertRows requires the operation to affect exactly n rows, rolling back with ErrAssertionFailed otherwise.
func (f *ExecFuture) AssertRows(n int64) *ExecFuture {
	return (*ExecFuture)((*genrt.ExecFuture)(f).AssertRows(n))
}

// AssertFound requires the operation to affect exactly 1 row, rolling back with ErrAssertionFailed otherwise.
func (f *ExecFuture) AssertFound() *ExecFuture {
	return (*ExecFuture)((*genrt.ExecFuture)(f).AssertFound())
}

// Result returns the sql.Result of the operation after the pipeline has flushed (ErrFutureNotReady before).
func (f *ExecFuture) Result() (sql.Result, error) { return (*genrt.ExecFuture)(f).Result() }

// RowsAffected returns the number of rows affected by the operation after the pipeline has flushed
// (ErrFutureNotReady before).
func (f *ExecFuture) RowsAffected() (int64, error) { return (*genrt.ExecFuture)(f).RowsAffected() }

// LastInsertIDArg forwards the id the INSERT generated to a later operation of the same pipeline, as an
// Arg. The later operation fails with an *ArgError unless this one affected exactly one row.
func (f *ExecFuture) LastInsertIDArg() Arg[int64] { return (*genrt.ExecFuture)(f).LastInsertIDArg() }

// RowFuture[T] represents the pending result of a single-row ("one") statement queued in a Pipeline.
type RowFuture[T any] genrt.RowFuture[T]

// RowsEq is the condition "the operation returns exactly n rows".
func (f *RowFuture[T]) RowsEq(n int64) PipelineCond {
	return PipelineCond((*genrt.RowFuture[T])(f).RowsEq(n))
}

// RowsGt is the condition "the operation returns more than n rows".
func (f *RowFuture[T]) RowsGt(n int64) PipelineCond {
	return PipelineCond((*genrt.RowFuture[T])(f).RowsGt(n))
}

// RowsGe is the condition "the operation returns at least n rows".
func (f *RowFuture[T]) RowsGe(n int64) PipelineCond {
	return PipelineCond((*genrt.RowFuture[T])(f).RowsGe(n))
}

// RowsLt is the condition "the operation returns fewer than n rows".
func (f *RowFuture[T]) RowsLt(n int64) PipelineCond {
	return PipelineCond((*genrt.RowFuture[T])(f).RowsLt(n))
}

// RowsLe is the condition "the operation returns at most n rows".
func (f *RowFuture[T]) RowsLe(n int64) PipelineCond {
	return PipelineCond((*genrt.RowFuture[T])(f).RowsLe(n))
}

// Found is the condition "the operation returns at least one row".
func (f *RowFuture[T]) Found() PipelineCond { return PipelineCond((*genrt.RowFuture[T])(f).Found()) }

// NotFound is the condition "the operation returns no row".
func (f *RowFuture[T]) NotFound() PipelineCond {
	return PipelineCond((*genrt.RowFuture[T])(f).NotFound())
}

// Label names the operation for error reports: a failed assertion on it returns an *AssertionError whose
// Label field (and message) carry label, next to the operation's queue position (AssertionError.Op).
func (f *RowFuture[T]) Label(label string) *RowFuture[T] {
	return (*RowFuture[T])((*genrt.RowFuture[T])(f).Label(label))
}

// AssertRows requires the operation to return exactly n rows, rolling back with ErrAssertionFailed otherwise.
func (f *RowFuture[T]) AssertRows(n int64) *RowFuture[T] {
	return (*RowFuture[T])((*genrt.RowFuture[T])(f).AssertRows(n))
}

// AssertFound requires the operation to return exactly 1 row, rolling back with ErrAssertionFailed otherwise.
func (f *RowFuture[T]) AssertFound() *RowFuture[T] {
	return (*RowFuture[T])((*genrt.RowFuture[T])(f).AssertFound())
}

// Get returns the scanned row after the pipeline has flushed (ErrFutureNotReady before, sql.ErrNoRows
// when the flushed statement matched no row).
func (f *RowFuture[T]) Get() (T, error) { return (*genrt.RowFuture[T])(f).Get() }

// Arg forwards the row's value to a later operation of the same pipeline, as an Arg. The later operation
// fails with an *ArgError unless this one returned exactly one row.
func (f *RowFuture[T]) Arg() Arg[T] { return (*genrt.RowFuture[T])(f).Arg() }

// SliceFuture[T] represents the pending result of a multi-row ("many") statement queued in a Pipeline.
type SliceFuture[T any] genrt.SliceFuture[T]

// RowsEq is the condition "the operation returns exactly n rows".
func (f *SliceFuture[T]) RowsEq(n int64) PipelineCond {
	return PipelineCond((*genrt.SliceFuture[T])(f).RowsEq(n))
}

// RowsGt is the condition "the operation returns more than n rows".
func (f *SliceFuture[T]) RowsGt(n int64) PipelineCond {
	return PipelineCond((*genrt.SliceFuture[T])(f).RowsGt(n))
}

// RowsGe is the condition "the operation returns at least n rows".
func (f *SliceFuture[T]) RowsGe(n int64) PipelineCond {
	return PipelineCond((*genrt.SliceFuture[T])(f).RowsGe(n))
}

// RowsLt is the condition "the operation returns fewer than n rows".
func (f *SliceFuture[T]) RowsLt(n int64) PipelineCond {
	return PipelineCond((*genrt.SliceFuture[T])(f).RowsLt(n))
}

// RowsLe is the condition "the operation returns at most n rows".
func (f *SliceFuture[T]) RowsLe(n int64) PipelineCond {
	return PipelineCond((*genrt.SliceFuture[T])(f).RowsLe(n))
}

// Found is the condition "the operation returns at least one row".
func (f *SliceFuture[T]) Found() PipelineCond {
	return PipelineCond((*genrt.SliceFuture[T])(f).Found())
}

// NotFound is the condition "the operation returns no row".
func (f *SliceFuture[T]) NotFound() PipelineCond {
	return PipelineCond((*genrt.SliceFuture[T])(f).NotFound())
}

// Label names the operation for error reports: a failed assertion on it returns an *AssertionError whose
// Label field (and message) carry label, next to the operation's queue position (AssertionError.Op).
func (f *SliceFuture[T]) Label(label string) *SliceFuture[T] {
	return (*SliceFuture[T])((*genrt.SliceFuture[T])(f).Label(label))
}

// AssertRows requires the operation to return exactly n rows, rolling back with ErrAssertionFailed otherwise.
func (f *SliceFuture[T]) AssertRows(n int64) *SliceFuture[T] {
	return (*SliceFuture[T])((*genrt.SliceFuture[T])(f).AssertRows(n))
}

// AssertFound requires the operation to return exactly 1 row, rolling back with ErrAssertionFailed otherwise.
func (f *SliceFuture[T]) AssertFound() *SliceFuture[T] {
	return (*SliceFuture[T])((*genrt.SliceFuture[T])(f).AssertFound())
}

// Get returns the scanned slice of rows after the pipeline has flushed (ErrFutureNotReady before).
func (f *SliceFuture[T]) Get() ([]T, error) { return (*genrt.SliceFuture[T])(f).Get() }
