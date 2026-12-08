package genrt

// Pipeline conditions: combining and evaluating them, the column predicates of CondOf, binding a condition to
// the operations that record it, and the branch gates.

import (
	"strconv"
	"strings"
)

// And combines c and other with a logical AND.
func (c PipelineCond) And(other PipelineCond) PipelineCond {
	l := c
	r := other
	return PipelineCond{
		kind:  condAnd,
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
		kind:  condOr,
		op:    latestOp(l.op, r.op),
		left:  &l,
		right: &r,
	}
}

// Not negates c.
func (c PipelineCond) Not() PipelineCond {
	l := c
	return PipelineCond{
		kind: condNot,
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
	case condRowsEq:
		return c.op != nil && !c.op.Skipped && c.op.RowCount == c.threshold
	case condRowsGt:
		return c.op != nil && !c.op.Skipped && c.op.RowCount > c.threshold
	case condRowsGe:
		return c.op != nil && !c.op.Skipped && c.op.RowCount >= c.threshold
	case condRowsLt:
		return c.op != nil && !c.op.Skipped && c.op.RowCount < c.threshold
	case condRowsLe:
		return c.op != nil && !c.op.Skipped && c.op.RowCount <= c.threshold
	case condColPred:
		return c.op != nil && !c.op.Skipped && c.op.colPredHolds(c.col)
	case condAnd:
		return c.left.eval() && c.right.eval()
	case condOr:
		return c.left.eval() || c.right.eval()
	case condNot:
		return !c.left.eval()
	case condTryCommitted:
		return c.block.outcome == blockCommitted
	case condTryRolledBack:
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

// PredMarker is the byte that stands for a placeholder in the predicate of a condition (CondOf): the
// generator writes one at the position of each of the condition's parameters, the renderer replaces each with
// the placeholder (or, on the MySQL flavor, the literal) of the next argument. The generator refuses SQL
// text that holds it (a control character), so a value can only be placed where the generator put a marker.
const PredMarker = '\x00'

// colPredCond adds sqlPred as a condition column of op and returns the condColPred leaf that reads it. A
// statement without a place for the column fails the pipeline's build (ErrInvalidArgument from Flush /
// PipelineTx). The generator has already matched the markers of sqlPred (PredMarker) with args.
func colPredCond(pl *Pipeline, op *PipelineOp, sqlPred string, args []any) PipelineCond {
	if op == nil || op.noOp {
		// A NoOp sends no statement and returns no row: the condition is false, as for any empty result.
		return PipelineCond{kind: condColPred, op: op}
	}
	if !op.Desc.hasColPredSlot() {
		if pl != nil {
			pl.setBuildError(invalidArgument("condition: statement " + strconv.Quote(op.qualName()) +
				" has no output column list a predicate column can be added to (a SELECT that is neither DISTINCT nor a UNION / INTERSECT / EXCEPT, or a RETURNING clause)"))
		}
		return PipelineCond{kind: condColPred, op: op}
	}
	op.Input.ColPreds = append(op.Input.ColPreds, ColPred{SQL: sqlPred, Args: args})
	op.colFail = append(op.colFail, false)
	return PipelineCond{kind: condColPred, op: op, col: len(op.Input.ColPreds)}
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
		p.setBuildError(invalidArgument(what + ": " + err))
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
	case c.kind == condAnd || c.kind == condOr:
		if e := p.checkCond(c.left); e != "" {
			return e
		}
		return p.checkCond(c.right)
	case c.kind == condNot:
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
	case condAnd, condOr, condNot:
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
