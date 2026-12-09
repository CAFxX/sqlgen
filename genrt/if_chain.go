package genrt

// If / ElseIf / Else chains: the branch scopes in which operations are queued.

import (
	"strconv"
)

// ifResult records which arm of an If chain ran; executePipelineOps resolves it after a successful run.
// ifArm is an arm of a chain: the gates its operations carry, and the positions [begin, end) in the pipeline's
// queue of the operations queued in it (those of the arms and blocks nested in it too).
type ifArm struct {
	gates      []BranchGate
	begin, end int
}

type ifResult struct {
	base     []BranchGate // the gates of the scope the chain was queued in
	arms     []ifArm      // each arm's gates: base, the earlier arms' conditions false, its own true; and its operations
	taken    int          // the arm that ran (-1: none); valid once resolved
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
		p.setBuildError(invalidArgument(what + " after the chain's Else"))
		return false
	case p.cur != p.scope || p.mark() != c.end:
		p.setBuildError(invalidArgument(what + " must directly follow the previous arm of its If chain: nothing may be queued in between"))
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
	arm := ifArm{gates: p.cloneGates(), begin: len(p.opPtrs)}
	if fn != nil {
		queueScoped(p, scopeArm, fn, c.handle)
	}
	arm.end = len(p.opPtrs)
	c.res.arms = append(c.res.arms, arm)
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
