package genrt

import (
	"context"
	"database/sql"
	"strconv"
)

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
	// lazyEngine: made without an engine (a sqlgen.DB's pipelines). With nothing to send, such a pipeline does
	// not touch the database, even once an empty multi-row statement has said which engine it is for.
	lazyEngine bool
	// optional: the single round trip is an optimisation of this pipeline, not a requirement (ChunkRun).
	optional bool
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

	trace pipelineTrace // what the observer is told about the run (observe.go); zero when not observed
}

// NewPipeline creates a new Pipeline for engine. A zero engine (the pipelines of a sqlgen.DB, which serves
// every generated package) is fixed by the first operation queued with a statement. Used by generated code.
func NewPipeline(ctx context.Context, db *sql.DB, cache *StmtCache, txCache *TxStmtCache, usePrepared bool, engine Engine) *Pipeline {
	p := &Pipeline{pipelineState: &pipelineState{
		ctx:         ctx,
		db:          db,
		cache:       cache,
		txCache:     txCache,
		usePrepared: usePrepared,
		dialect:     engine.dialect(),
		engine:      engine,
		lazyEngine:  engine == 0,
		ops:         make([]PipelineOp, 0, 8),
		opPtrs:      make([]*PipelineOp, 0, 8),
	}}
	if cache.inbandFor(db) { // the pipeline's connection renders its statements, and must know the cache's mode
		p.ctx = context.WithValue(ctx, inbandPreparesKey{}, &cache.inbandPrepares) // where the driver counts its prepares
	}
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
		p.setBuildError(invalidArgument(what + " was queued on the handle of " + p.scope.kind.String() + " whose closure has returned; " +
			"queue it on the handle in scope (the parameter of the enclosing closure, or the pipeline)"))
	case p.scope != p.cur:
		p.setBuildError(invalidArgument(what + " was queued on an outer pipeline handle while the closure of " + p.cur.kind.String() +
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

// setBuildError records an argument validation error discovered while queuing an operation.
func (p *Pipeline) setBuildError(err error) {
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
	op.unprepared = !p.usePrepared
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
		p.engine, p.dialect = desc.engine, desc.engine.dialect()
	default:
		p.setBuildError(invalidArgument("statement " + strconv.Quote(qualify(desc.Package, desc.Name)) + " (operation " + strconv.Itoa(opIdx) +
			") was generated for " + desc.engine.String() + " and cannot run on a pipeline for " + p.engine.String()))
	}
}

// onlyClientSide reports whether no operation of p has a statement to send.
func (p *Pipeline) onlyClientSide() bool {
	for i := range p.ops {
		if op := &p.ops[i]; !op.noOp && !op.Decorators.IsAbort {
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

func (p *Pipeline) releaseArgBufs() {
	for i := range p.ops {
		if p.ops[i].argBuf != nil {
			ReleaseArgs(p.ops[i].argBuf)
			p.ops[i].argBuf = nil
		}
	}
}
