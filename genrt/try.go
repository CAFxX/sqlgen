package genrt

// Try blocks: a part of a pipeline whose writes stand only if it succeeds, and an alternative (Else) that runs
// only after it was rolled back. A block catches sqlgen's own verdicts alone: a failed assertion, an Abort, an
// unresolved forwarded argument. Any other failure (a database error, a context that ended, a result that
// cannot be read) fails the pipeline and leaves the transaction rollback-only.
//
// A pipeline with blocks stays one flat queue of operations. Each block is three ranges of positions, in the
// operations, in the If chains and in the blocks queued after it: those of its body, followed by those of its
// Else. Nothing is stored in an operation, so a pipeline without Try pays nothing, and a whole pipeline can be
// lowered into one batch by walking the queue and opening and closing blocks at their positions. Nothing a
// block produces (a value, a condition over one of its operations) can be used where the block may have been
// rolled back, so a lowering may let the server forget it, or keep it, with the savepoint.
//
// The sequential executor runs a body as a nested transaction of the pipeline's level (nested.go): SAVEPOINT
// goes with its first statement, so a body that sends nothing costs nothing, and RELEASE travels as it does for
// every nested transaction. A wire driver of the PostgreSQL flavor runs the blocks in its one batch instead
// (try_wire.go); either way the outcome is decided here, by the same walk (runBlock), from what ran.

import (
	"context"
	"errors"
	"math"
	"slices"
	"sort"
	"strconv"
)

// ErrRolledBack is matched (errors.Is) by every *RolledBackError: what was asked for belongs to a Try block
// that was rolled back.
var ErrRolledBack = errors.New("sqlgen: the Try block was rolled back")

// RolledBackError says why a Try block of a pipeline was rolled back. Try.Err returns it, and so does every
// future of an operation of the block, also of one that had succeeded or never ran. It unwraps to the failure:
// the *AssertionError or *ArgError of the failing operation, or the error given to Abort.
type RolledBackError struct {
	Label string // the block's Label
	Cause error
}

func (e *RolledBackError) Error() string {
	name := ""
	if e.Label != "" {
		name = " " + strconv.Quote(e.Label)
	}
	return "sqlgen: try" + name + " rolled back: " + e.Cause.Error()
}

// Unwrap returns the failure that rolled the block back.
func (e *RolledBackError) Unwrap() error { return e.Cause }

// Is matches ErrRolledBack.
func (e *RolledBackError) Is(target error) bool { return target == ErrRolledBack }

// tries is what a pipeline knows of its Try blocks.
type tries struct {
	blocks []*tryBlock // in the order Try queued them: a block comes before those queued in it
	at     blockRef    // where the code being queued is
	depth  int         // the deepest nesting of Try among the blocks
}

// blockRef is a place in a pipeline: the body of a Try block, or its Else. The zero value is outside every block.
type blockRef struct {
	b   *tryBlock
	alt bool // the Else of b
}

// span is the positions [begin, alt) a block's body takes in one of the pipeline's queues, and [alt, end)
// those of its Else. end is spanOpen while one of the two is being queued.
type span struct{ begin, alt, end int }

const spanOpen = math.MaxInt

func openSpan(begin int) span { return span{begin, spanOpen, spanOpen} }

// close ends the part being queued at position n: the body, or (alt) the Else.
func (s *span) close(alt bool, n int) {
	if !alt {
		s.alt = n
	}
	s.end = n
}

type blockOutcome uint8

const (
	blockNotRun blockOutcome = iota // an If arm around it was not taken, or the run did not reach it
	blockCommitted
	blockRolledBack
)

// tryBlock is one Try of a pipeline.
type tryBlock struct {
	at    blockRef     // where its Try was queued
	num   int          // its index in tries.blocks
	depth int          // 1 for a Try in no other
	gates []BranchGate // the If arms around its Try, which decide whether it runs at all

	ops, ifs, blocks span

	label   string
	hasElse bool
	late    error // set on a block queued after the pipeline ran

	outcome blockOutcome
	err     *RolledBackError // of a block that was rolled back
}

// contains reports whether the code at r is part of the block b, in its body or its Else.
func (r blockRef) contains(b *tryBlock) bool {
	for ; r.b != nil; r = r.b.at {
		if r.b == b {
			return true
		}
	}
	return false
}

// within reports whether the code at r is part of outer: that part of its block, or one nested in it.
func (r blockRef) within(outer blockRef) bool {
	for ; r.b != nil; r = r.b.at {
		if r == outer {
			return true
		}
	}
	return false
}

// fate says how what was queued at r ended, in a pipeline that ran successfully: the *RolledBackError of the
// innermost block that undid it, or nil. That it never ran is not said here: what was queued reports that itself
// (skipped), as a block does (its outcome).
func (r blockRef) fate() error {
	for ; r.b != nil; r = r.b.at {
		if !r.alt && r.b.outcome == blockRolledBack {
			return r.b.err
		}
	}
	return nil
}

// describe names the block of r and says which of its outcomes lets what was queued at r be used outside it.
func (r blockRef) describe() (where, needs string) {
	where = "Try block " + strconv.Itoa(r.b.num)
	if r.b.label != "" {
		where += " (" + strconv.Quote(r.b.label) + ")"
	}
	if r.alt {
		return "the Else of " + where, "RolledBack()"
	}
	return where, "Committed()"
}

// placeOf returns where operation i of p was queued.
func (p *Pipeline) placeOf(i int) blockRef { return p.tries.placeOf(i) }

// placeOf returns where operation i of the pipeline of s was queued.
func (s *tries) placeOf(i int) blockRef {
	if s == nil {
		return blockRef{}
	}
	blocks := s.blocks
	// The block of i, if any, is the last one that starts at or before i, or one around that.
	n := sort.Search(len(blocks), func(k int) bool { return blocks[k].ops.begin > i })
	if n == 0 {
		return blockRef{}
	}
	for b := blocks[n-1]; b != nil; b = b.at.b {
		if i < b.ops.end {
			return blockRef{b, i >= b.ops.alt}
		}
	}
	return blockRef{}
}

// unreached returns the first place, from from outwards, whose work the code being queued cannot count on: the
// code is not part of it, and no If arm in force says that it ran and stands. The zero blockRef: none.
func (p *Pipeline) unreached(from blockRef) blockRef {
	for r := from; r.b != nil; r = r.b.at {
		if p.tries.at.within(r) {
			break // and so it is part of everything around r too
		}
		if !slices.ContainsFunc(p.branchStack, func(g BranchGate) bool { return implies(g.Cond, g.WantTrue, r) }) {
			return r
		}
	}
	return blockRef{}
}

// implies reports whether c being want says that what was queued at r ran and stands: that the block of r
// committed (its body) or was rolled back (its Else).
func implies(c *PipelineCond, want bool, r blockRef) bool {
	switch c.kind {
	case condTryCommitted:
		return want && c.block == r.b && !r.alt
	case condTryRolledBack:
		return want && c.block == r.b && r.alt
	case condNot:
		return implies(c.left, !want, r)
	case condAnd, condOr:
		if (c.kind == condAnd) == want { // both operands are want: one that says it is enough
			return implies(c.left, want, r) || implies(c.right, want, r)
		}
		return implies(c.left, want, r) && implies(c.right, want, r) // one of the two is want: both must say it
	}
	return false
}

// checkBlockCond returns why the outcome of block b cannot be used in a condition queued now ("" when it can).
func (p *Pipeline) checkBlockCond(b *tryBlock) string {
	if p.tries == nil || b.num >= len(p.tries.blocks) || p.tries.blocks[b.num] != b {
		return "the condition is over a Try block of another pipeline; use the blocks of this pipeline"
	}
	if p.tries.at.contains(b) {
		where, _ := blockRef{b: b}.describe()
		return "the condition is over the outcome of " + where + ", which is not known inside the block or its Else; use it in an If queued after them"
	}
	if r := p.unreached(b.at); r.b != nil {
		of, _ := blockRef{b: b}.describe()
		where, needs := r.describe()
		return "the condition is over the outcome of " + of + ", queued in " + where + ": outside it, use it only in an If arm on its " + needs
	}
	return ""
}

// checkBlockUse returns why a value or a condition of operation op cannot be used by code queued now ("" when
// it can); what says which of the two.
func (p *Pipeline) checkBlockUse(what string, op *PipelineOp) string {
	if p.tries == nil {
		return ""
	}
	r := p.unreached(p.placeOf(op.opIdx))
	if r.b == nil {
		return ""
	}
	name := "operation " + strconv.Itoa(op.opIdx)
	if stmt := op.qualName(); stmt != "" {
		name = "statement " + strconv.Quote(stmt) + ", " + name
	}
	where, needs := r.describe()
	return what + " " + name + ", queued in " + where + ": outside it, use it only in an If arm on its " + needs
}

// Try is a Try block of a pipeline: Pipeline.Try starts it with its body, Else adds the alternative. The body
// receives a handle scoped to it, as an If arm does, and so does the Else. Once the pipeline ran, Err says what
// became of the block.
type Try[P any] struct {
	b      *tryBlock
	p      *Pipeline // the handle Try was called on
	handle func(*Pipeline) P
	end    int // the pipeline's mark when the block's last closure returned
}

// QueueTry is used by generated code: it queues a Try block on p and runs fn with a handle scoped to its body
// (handle wraps the runtime handle in the generated Pipeline type).
func QueueTry[P any](p *Pipeline, fn func(P), handle func(*Pipeline) P) *Try[P] {
	p.checkHandle("Try")
	if p.tries == nil {
		p.tries = &tries{}
	}
	s := p.tries
	b := &tryBlock{
		at: s.at, num: len(s.blocks), depth: 1, gates: p.cloneGates(),
		ops: openSpan(len(p.opPtrs)), ifs: openSpan(len(p.ifResults)), blocks: openSpan(len(s.blocks) + 1),
	}
	if b.at.b != nil {
		b.depth = b.at.b.depth + 1
	}
	if p.flushed {
		b.late = &PipelineRanError{Statement: "Try", Op: len(p.opPtrs)}
	}
	s.blocks = append(s.blocks, b)
	s.depth = max(s.depth, b.depth)
	t := &Try[P]{b: b, p: p, handle: handle}
	if b.depth > maxNesting {
		p.setBuildError(tooDeep())
		fn = nil // a recursion that does not end is cut here
	}
	t.queue(false, fn)
	return t
}

func tooDeep() error {
	return invalidArgument("Try blocks, and the nested transactions around them, are more than " + strconv.Itoa(maxNesting) + " levels deep: the recursion does not end")
}

// queue runs fn, which queues the body of t's block or (alt) its Else.
func (t *Try[P]) queue(alt bool, fn func(P)) {
	p, b := t.p, t.b
	s := p.tries
	if alt {
		b.ops.end, b.ifs.end, b.blocks.end = spanOpen, spanOpen, spanOpen
	}
	s.at = blockRef{b, alt}
	returned := false
	defer func() { // also when fn panics, and an If arm around the Try recovers
		if !returned {
			p.setBuildError(invalidArgument("the function of a Try block or of its Else did not return: the pipeline cannot run"))
		}
		s.at = b.at
		b.ops.close(alt, len(p.opPtrs))
		b.ifs.close(alt, len(p.ifResults))
		b.blocks.close(alt, len(s.blocks))
		t.end = p.mark()
	}()
	if fn != nil {
		kind := scopeTry
		if alt {
			kind = scopeTryElse
		}
		queueScoped(p, kind, fn, t.handle)
	}
	returned = true
}

// Else adds the alternative, which runs only after the block was rolled back, and outside it: a failure of the
// alternative fails what is around the Try, the pipeline or an enclosing block. It must directly follow its
// Try, on the same pipeline handle.
func (t *Try[P]) Else(fn func(P)) *Try[P] {
	p := t.p
	p.checkHandle("Else")
	switch {
	case t.b.hasElse:
		p.setBuildError(invalidArgument("Else was called twice on a Try block"))
	case p.cur != p.scope || p.mark() != t.end:
		p.setBuildError(invalidArgument("Else must directly follow its Try: nothing may be queued in between"))
	default:
		t.b.hasElse = true
		if t.b.depth > maxNesting {
			fn = nil
		}
		t.queue(true, fn)
	}
	return t
}

// Label names the block in its *RolledBackError and in the errors of queuing.
func (t *Try[P]) Label(label string) *Try[P] {
	t.b.label = label
	return t
}

// Committed is the condition "the block ran and its writes stand". It is false when the block was rolled back,
// and when an If arm around the Try was not taken.
func (t *Try[P]) Committed() PipelineCond { return PipelineCond{kind: condTryCommitted, block: t.b} }

// RolledBack is the condition "the block ran and was rolled back". It is false when the block committed, and
// when an If arm around the Try was not taken.
func (t *Try[P]) RolledBack() PipelineCond { return PipelineCond{kind: condTryRolledBack, block: t.b} }

// Err says what became of the block: nil when its writes stand, the *RolledBackError (errors.Is
// ErrRolledBack) of the block, or of one around it, that undid them, ErrBranchNotTaken when the block did not
// run. Before the pipeline ran it is ErrFutureNotReady, and after a failed run the pipeline's error.
func (t *Try[P]) Err() error {
	b, p := t.b, t.p
	switch {
	case b.late != nil:
		return b.late
	case !p.flushed:
		return ErrFutureNotReady
	case p.failErr != nil:
		return p.failErr
	case b.outcome == blockRolledBack:
		return b.err
	}
	if err := b.at.fate(); err != nil {
		return err
	}
	if b.outcome == blockNotRun {
		return ErrBranchNotTaken
	}
	return nil
}

// blocks returns the Try blocks of p, nil when it has none.
func (p *Pipeline) blocks() []*tryBlock {
	if p.tries == nil {
		return nil
	}
	return p.tries.blocks
}

// runBlock runs b, whose operations are next, and its alternative if it is rolled back.
func (p *Pipeline) runBlock(ctx context.Context, x opRun, b *tryBlock) opFailure {
	if !evalGatesGo(b.gates, x.conds) {
		p.skip(b.ops.begin, b.ops.end)
		p.skipIfs(b.ifs.begin, b.ifs.end)
		return opFailure{}
	}
	f := p.runBody(ctx, x, b)
	switch {
	case f.err == nil:
		b.outcome = blockCommitted
		p.skip(b.ops.alt, b.ops.end)
		p.skipIfs(b.ifs.alt, b.ifs.end)
		return f
	case !f.verdict:
		return f
	}
	b.outcome, b.err = blockRolledBack, &RolledBackError{Label: b.label, Cause: f.err}
	p.skip(f.op+1, b.ops.alt) // what of the body did not run
	p.skipIfs(b.ifs.begin, b.ifs.alt)
	return p.runSpan(ctx, x, b.ops.alt, b.ops.end, b.blocks.alt, b.blocks.end)
}

// caughtVerdict is what the nested transaction of a body ends with when a verdict failed it.
type caughtVerdict struct{ error }

// runBody runs the body of b in a savepoint of its own. The failure it returns is a verdict only when the
// body's work was undone and the transaction goes on.
func (p *Pipeline) runBody(ctx context.Context, x opRun, b *tryBlock) opFailure {
	run := func() opFailure { return p.runSpan(ctx, x, b.ops.begin, b.ops.alt, b.num+1, b.blocks.alt) }
	if x.wireMode || p.txCache == nil { // nothing is sent: there is nothing to undo
		return run()
	}
	around := p.txCache
	var f opFailure
	var caught *caughtVerdict
	entered := false
	// lose dooms for err, a failure no block catches met with the body under way, the transaction around it, one the
	// caller began included. The runtime's own transaction around one pipeline is rolled back at once, so nothing
	// more is sent in it.
	lose := func(err error) {
		if root := around.scope.root(); root.private {
			root.fail(err, true)
		} else {
			around.scope.fail(err, false)
		}
	}
	returned := false
	defer func() {
		if !returned { // a panic or runtime.Goexit: the savepoint is undone, and the level around is doomed
			lose(errNoReturn)
		}
	}()
	err := around.nest(ctx, nestBlock, func(tc *TxStmtCache) error {
		entered = true
		p.txCache = tc
		defer func() { p.txCache = around }()
		f = run()
		switch {
		case f.err == nil:
			return nil
		case f.verdict:
			caught = &caughtVerdict{f.err}
			return caught
		}
		lose(f.err)
		return f.err
	})
	returned = true
	switch {
	case f.err == nil && err == nil:
		return f
	case f.err == nil: // the block could not start, or the work of its body was not kept
		if entered {
			lose(err)
		}
		return opFailure{err: p.dbFailed(err)}
	case !f.verdict:
		return f
	case err == error(caught):
		return f
	}
	return opFailure{err: p.dbFailed(err)} // rolling the block back failed
}
