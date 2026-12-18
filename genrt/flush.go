package genrt

// Flush strategies: one round trip through a wire driver or the sequential path, in the caller's transaction,
// in one of its own, or in none.

import (
	"database/sql"
	"errors"
)

// ErrFlushInPipelineTx is returned by Pipeline.Flush when called from inside a PipelineTx
// callback: the transaction flushes the pipeline itself once the callback returns.
var ErrFlushInPipelineTx = errors.New("sqlgen: Flush must not be called inside PipelineTx; the transaction flushes the pipeline itself")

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
		if !p.ops[i].noOp {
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

// keepCounted carries the counted marks of ops, the batch of a flush a driver declined (wireOps: a copy when the
// pipeline has NoOps), to the pipeline's operations, which run on the sequential path: a use is counted once.
func (p *Pipeline) keepCounted(ops []PipelineOp) {
	for i := range ops {
		if ops[i].counted {
			p.ops[ops[i].opIdx].counted = true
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
		if op.noOp && op.Decorators.AssertRows >= 0 && len(op.Input.BranchGates) == 0 && p.placeOf(i).b == nil {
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
		if op.noOp && !op.plainNoOp() {
			p.noWire = true
			p.noteNoWireDetail(FallbackStatement, "an operation with nothing to send that a later assertion or condition depends on")
		}
		if !op.plainNoOp() {
			allPlain = false
		}
	}
	return allPlain, nil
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
		err = invalidArgument("Flush was called on " + what)
		p.setBuildError(err)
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
	if !observing.Load() || !p.beginTrace() {
		return p.runOps()
	}
	returned := false
	defer func() { // before releaseArgBufs: the Trace copies the arguments it records
		if !returned {
			p.endTrace(errUnitPanicked) // the panic goes on
			return
		}
		p.endTrace(err)
	}()
	err = p.runOps()
	returned = true
	return err
}

// runOps is run once the pipeline is marked as run: it sends what was queued, by the path that applies.
func (p *Pipeline) runOps() error {
	if p.buildErr != nil {
		return p.buildErr
	}
	if err := p.checkParamLimits(); err != nil {
		return err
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

// checkParamLimits fails the pipeline, before anything is sent, with the *CollectionTooLargeError of the first
// operation whose arguments, with its conditions' (ColPreds), pass the engine's parameter limit. The count is
// the same on every path (the wire and the sequential ones, PostgreSQL and MySQL flavors), so a pipeline is
// refused or run alike everywhere; a pipeline operation is never chunked.
func (p *Pipeline) checkParamLimits() error {
	for i := range p.ops {
		op := &p.ops[i]
		n := len(op.Args)
		for _, cp := range op.Input.ColPreds {
			n += len(cp.Args)
		}
		if err := checkParamLimit(op.Desc, p.engine, n, true); err != nil {
			return err
		}
	}
	return nil
}

// RefuseViewFlush is Flush on a view of p made by WrapPipeline, which cannot run the pipeline. It is a failed
// Flush like any other for the transaction. Used by generated code.
func RefuseViewFlush(p *Pipeline) error {
	err := invalidArgument("Flush was called on a view made by WrapPipeline; the pipeline's owner flushes it")
	p.txCache.pipelineFailed(err)
	return err
}

// flushInTx runs the pipeline inside a transaction somebody else began (a user-managed *sql.Tx, or the
// portable PipelineTx path): ops only, in one round-trip when the connection is a wire.Pipeliner behind
// WrapConnector, otherwise one statement at a time.
func (p *Pipeline) flushInTx() error {
	if p.db != nil {
		if marksOf(p.db.Driver()).wrapped && !p.noWire {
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
					// The transaction is the caller's: the error is, and the next batch gets the new text.
					p.cache.replaceStaleWire(ops, p.dialect, err)
				}
				restore()
				p.cache.noteWire()
				if !payload.unsent {
					p.trace.wire = true
				}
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
				p.keepCounted(ops)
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

// requiresWire reports whether a flush that cannot run in a single round trip fails instead of running
// sequentially: the Queries was made with WireRequired, and the pipeline is the caller's. The chunks of one call
// of a collection statement (ChunkRun) are not: a method call is no pipeline, the batch only saves it turns.
func (p *Pipeline) requiresWire() bool { return !p.optional && p.cache.requiresWire() }

// fallbackWhy says why the pipeline cannot run in one round trip (its text is built here, not on the counted path).
func (p *Pipeline) fallbackWhy() string {
	if p.fbErr != nil {
		return fallbackText(p.fbErr)
	}
	return p.fbDetail
}

// requiredError is the error a WireRequired flush ends with.
func (p *Pipeline) requiredError() error {
	return &WireRequiredError{Reason: p.fbReason, Detail: p.fallbackWhy()}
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
	if !p.requiresWire() {
		return nil
	}
	if p.db != nil {
		if marksOf(p.db.Driver()).wrapped && !p.noWire {
			return nil
		}
	}
	if !p.fbSet {
		p.noteNoWireWhy(FallbackNotWireConn)
	}
	return p.requiredError()
}

// runSequential runs the pipeline statement by statement (the portable fallback), counting why, or, on a
// Queries made with WireRequired, refuses to: nothing has been sent when this is called.
func (p *Pipeline) runSequential() error {
	if !p.fbSet {
		p.noteNoWireWhy(FallbackNotWireConn)
	}
	if p.requiresWire() {
		return p.requiredError()
	}
	p.cache.noteSequential(p.fbReason)
	p.warnFallback()
	p.trace.seq = true
	return p.executePipelineOps(p.ctx, false)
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
		if p.requiresWire() {
			return true, p.dbFailed(cerr) // the real error, not a reason: nothing is wrong with the wiring
		}
		return false, nil
	}
	var wireErr error
	canPipeline, tryRefused := false, false
	// send runs the pipeline's operations through exec, a method of pipeliner. A batch whose failed operation
	// cast with a cached parameter description the server now contradicts, or ran a statement the driver had
	// prepared that went stale, was rolled back as a whole: it is sent once more.
	send := func(pipeliner, driverConn any, exec func(ops []PipelineOp) error) {
		handled = true
		ops, restore := p.wireOps()
		for retried := false; ; retried = true {
			wireErr = nil
			if prerenders(pipeliner) {
				wireErr = renderPipelineBatch(p.ctx, paramDescriberOf(driverConn), p.dialect, p.cache, p.tries, ops)
			} else {
				hintPipelineOps(p.cache, p.dialect, ops)
			}
			if wireErr == nil {
				p.trace.sent = true
				wireErr = exec(ops)
			}
			doubted := p.cache.doubtParamTypes(ops, wireErr)
			stale := p.cache.replaceStaleWire(ops, p.dialect, wireErr)
			if retried || !stale && (doubted == nil || !p.cache.lookAgain(p.ctx, paramDescriberOf(driverConn), doubted)) {
				break
			}
			for i := range ops {
				ops[i].Err = nil
			}
		}
		if !errors.Is(wireErr, ErrWireNotApplicable) {
			restore()
		} else {
			p.trace.sent = false // nothing of it was
			dropCondArgs(ops)
			p.keepCounted(ops)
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
		if p.requiresWire() {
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
	if p.trace.sent {
		p.trace.wire, p.trace.beganTx = true, true // BEGIN went with the batch
	}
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
	p.trace.beganTx = true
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
	p.trace.beganTx = true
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
	return err
}
