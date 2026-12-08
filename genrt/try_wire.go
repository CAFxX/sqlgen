package genrt

// Try blocks in one batch of the PostgreSQL flavor (pgxwire): PostgreSQL, CockroachDB and YugabyteDB.
//
// The client sends everything up front, so the server must undo a block, decide whether its Else runs, and tell
// a verdict the block catches from any other failure by itself. The one conditional primitive the protocol has is
// that after an error the server skips every message up to the next Sync, and that a failed transaction accepts
// ROLLBACK TO; whether a savepoint exists (the newest of a name wins) turns that into a branch. The batch is cut
// into segments, each ended by a Sync, and block n is sent as (names: trySavepoint):
//
//	SAVEPOINT o; set t<n> = 'r'; SAVEPOINT b
//	  <body>: an operation whose verdict n catches records it in t<n> instead of raising it ('f<rows>' for a
//	  failed assertion, 'a' for an Abort, 'u<value>' for an unresolved forwarded value), and right behind
//	  the record "SAVEPOINT m; raise the verdict t<n> records, if any; RELEASE m" raises it on purpose
//	set t<n> = 'ok' ('n' when the If arms around the block are not taken); SAVEPOINT b; SAVEPOINT m
//	-- Sync
//	ROLLBACK TO m; fail unless t<n> is 'ok', 'n' or a record; ROLLBACK TO b
//	SAVEPOINT e; raise "skip" unless t<n> = 'r'; RELEASE e     (only with an Else)
//	  <Else>
//	set t<n> = 'e'; SAVEPOINT e
//	-- Sync
//	ROLLBACK TO e; fail unless t<n> is 'ok', 'n' or 'e'
//	RELEASE o
//
// The body ran: the newer b and m make both ROLLBACK TO no-ops, and t<n> stays 'ok', so the Else is skipped on
// purpose, to the ROLLBACK TO e the raise left a savepoint for. A verdict: the deliberate error leaves m behind
// and the server skips to the Sync (the rest of the body is never even bound); ROLLBACK TO m leaves the failed
// state, ROLLBACK TO b undoes the body and puts t<n> back to 'r', and the Else runs, its end making ROLLBACK TO
// e a no-op. Any other error happens either where no m (or e) exists, so the ROLLBACK TO that starts every later
// segment fails too and nothing after it runs, the COMMIT included, as without blocks; or in one of the few
// statements where one does (a verdict or skip step that was not to raise, a RELEASE): the server recovers there
// too, but t<n> then holds no verdict ('r'), so the check behind the ROLLBACK TO fails, and so does everything
// after it. Only a step that was to raise its error and fails with another instead is recovered from as from
// that error, which leaves what the sequential run leaves (DOCS.md, Known divergences). Nesting composes: a
// segment a verdict of an outer block (or the skip of an outer Else) skips into starts with a ROLLBACK TO of an
// inner block's savepoint that does not exist, and fails, up to the outer block's own.
//
// t<n> is set when block n starts. A block never reached keeps what an earlier pipeline of the transaction may
// have left under its number, which nothing reads: the queue-time rules let a condition over its outcome be
// evaluated only where the blocks around it stand (or ran the Else it is in), that is, where it was reached.
//
// The runtime then decides every outcome from the results by the walk the sequential executor takes (runBlock):
// it reads the verdicts and conditions off the operations that ran, so both paths report alike.

import (
	"cmp"
	"errors"
	"strconv"
	"strings"
)

// TryStepKind says what a TryStep is to the wire driver that sends it.
type TryStepKind uint8

const (
	// TryStepPlain is a statement with nothing to read. Its error fails the batch like any other.
	TryStepPlain TryStepKind = iota
	// TryStepOpen is the SAVEPOINT that begins a block, and TryStepClose the RELEASE that ends it: releasing it
	// releases every savepoint set since. In a transaction the caller began, a driver that undoes a failed
	// assertion or Abort no block catches by rolling back to a savepoint of its own, and then releases the
	// earliest of its own, releases instead the outermost block savepoint still open at that operation when it
	// has none of its own before that.
	TryStepOpen
	TryStepClose
	// TryStepVerdict raises, on purpose, the verdict of Op that a block catches: its failed assertion, its Abort,
	// or (sent ahead of Op) an unresolved forwarded value of it. TryStepSkip raises, on purpose, the error that
	// skips an Else that is not to run. Their errors that Caught accepts are expected: the rest of the segment is
	// skipped, and a later one recovers.
	TryStepVerdict
	TryStepSkip
	// TryStepSync has no SQL: the driver ends the segment with a Sync there.
	TryStepSync
)

// TryStep is a statement that a wire driver of the PostgreSQL flavor sends for the Try blocks of a pipeline.
type TryStep struct {
	SQL       string
	Kind      TryStepKind
	Savepoint string      // of a TryStepOpen or TryStepClose: the savepoint it sets or releases
	Op        *PipelineOp // of a TryStepVerdict: the operation of the batch whose verdict it raises
	// Undo is, as for an operation (WireTry.Undo), the savepoint that begins the outermost block whose body the
	// statement is in (a statement of block n's own up to the end of its body counts as in its body).
	Undo string
}

// Caught reports whether err, the error of step s, is the one it raises on purpose (TryStepVerdict,
// TryStepSkip). For a verdict it also records the verdict in the operation (TranslateWireError).
func (s *TryStep) Caught(err error) bool {
	switch s.Kind {
	case TryStepVerdict:
		switch TranslateWireError(s.Op, err).(type) {
		case *AssertionError, *ArgError:
			return true
		}
		// An Abort's error is the caller's, of any type: it is not compared (== panics on some), its marker is.
		return s.Op.Decorators.IsAbort && s.Op.AbortErr != nil && raisedOnPurpose(err, wireAbortMarker)
	case TryStepSkip:
		return raisedOnPurpose(err, trySkipMarker)
	}
	return false
}

// raisedOnPurpose reports whether err is the error a statement of sqlgen's raises on purpose with marker.
func raisedOnPurpose(err error, marker string) bool {
	var st interface{ SQLState() string }
	return errors.As(err, &st) && st.SQLState() == "22P02" && strings.Contains(err.Error(), marker)
}

// WireTry is what an operation of a pipeline with Try blocks carries for its wire driver (PipelineOp.Try), when
// it implements wire.TryPipeliner. The driver sends the statements of Before ahead of the operation (and of
// anything of its own it sends ahead of it), and those of After behind the batch's last operation, ahead of
// anything of its own that ends the batch (a COMMIT), and ends the batch with a Sync. It reads the results of
// the segments in order: an error ends a segment (the server skips the rest of it), not the batch. The batch
// failed when an error other than one a step raises on purpose (TryStep.Caught) happened, or other than a missing
// savepoint (SQLSTATE 3B001) at the start of a segment while the batch recovers from one of those; the first such
// error is its failure. The results of the
// operations of a skipped part are not delivered: the runtime knows from the others that they did not run.
type WireTry struct {
	Before, After []TryStep
	// Caught: a Try block catches the verdicts of the operation, so neither its own statement nor CheckSQL
	// raises a guard error (TryStepVerdict steps do): a driver takes no savepoint of its own for it.
	Caught bool
	// Undo is the savepoint that begins the outermost block whose body the operation is in. In a transaction the
	// caller began, an error of the operation that fails the batch and leaves the transaction aborted is undone by
	// rolling back to it, and the savepoint released, as the sequential path rolls those blocks back: the
	// transaction stays usable. Empty when the operation is in no body. TryStep.Undo is the same for a step.
	Undo string
}

// tryPipeliner is the method set of wire.TryPipeliner.
type tryPipeliner interface{ RunsTryBlocks() bool }

// errTryUnsupported is why a pipeline with a Try block is not run by a wire driver that cannot run blocks.
var errTryUnsupported = NotApplicable(FallbackTry, "the pipeline has a Try block, which this wire driver does not run in its batch")

// errTryBusy is why a pipeline with a Try block is not run in one batch while its transaction is busy: on the
// sequential path the block refuses to start (errBlockBusy), and the batch must not have run anything ahead of it
// that the sequential run would not.
var errTryBusy = NotApplicable(FallbackTry, "a Try block cannot start while another statement, pipeline run or the reading of rows is under way in its transaction")

// runsTryBlocks reports whether the wire connection c runs a pipeline's Try blocks in its batch.
func runsTryBlocks(c any) bool {
	t, ok := c.(tryPipeliner)
	return ok && t.RunsTryBlocks()
}

// blockFree reports whether a Try block could start in the level of tc now, as nestBlock would (openNested):
// nothing but the run is under way in it. Nothing is held: the batch then takes the connection, which keeps
// every other statement of the transaction behind it.
func (tc *TxStmtCache) blockFree() bool {
	up := tc.scope
	if !up.claim(up.private) {
		return false
	}
	free := up.parts.Load() == 0
	up.gate.state.And(^gateNested)
	return free
}

// The values of t<n>: the outcome of block n as far as the batch has come.
const (
	tryNotRun    = "n"  // the If arms around it were not taken
	tryRunning   = "r"  // its body is running; after ROLLBACK TO b: rolled back
	tryCommitted = "ok" // its body ran, and its work stands
	tryElseRan   = "e"  // rolled back, and its Else ran
)

// The records of a verdict that block n catches, by their first byte, each read only by the verdict step right
// behind it: a failed assertion records 'f<rows>' (writeTryRecord), an Abort 'a', an unresolved forwarded value
// 'u<ID>:<record>' (writeCheckSQL).
const (
	tryFailed     = 'f'
	tryAborted    = 'a'
	tryUnresolved = 'u'
)

// trySkipMarker marks the error that skips an Else; tryStateMarker the one a block raises when t<n> holds what
// no run of the block that reaches the statement leaves there.
const (
	trySkipMarker  = "sqlgen:skip:"
	tryStateMarker = "sqlgen:try:"
)

// tryOutcomeBytes bounds what writeTryOutcome writes.
const tryOutcomeBytes = 80

// writeTryOutcome writes the condition "block n ended committed" (or, committed false, rolled back), which is
// never NULL.
func writeTryOutcome(b *strings.Builder, n int, committed bool) {
	b.WriteString("COALESCE(")
	writeTrySetting(b, n)
	if committed {
		b.WriteString(" = '" + tryCommitted + "', false)")
	} else {
		b.WriteString(" IN ('" + tryRunning + "', '" + tryElseRan + "'), false)")
	}
}

func writeTrySetting(b *strings.Builder, n int) {
	b.WriteString("current_setting('sqlgen.t")
	b.WriteString(strconv.Itoa(n))
	b.WriteString("', true)")
}

// writeTryRecord writes the expression an assertion that block n catches evaluates when it fails: it records the
// failure, with the row count rows, for the verdict step behind the statement, and is a non-NULL integer.
func writeTryRecord(b *strings.Builder, n int, rows string) {
	b.WriteString("length(set_config('sqlgen.t")
	b.WriteString(strconv.Itoa(n))
	b.WriteString("', '" + string(tryFailed) + "' || (")
	b.WriteString(rows)
	b.WriteString(")::text, true))")
}

// trySavepoint names savepoint kind ('o', 'b', 'm', 'e') of block n. The names start like every savepoint of
// sqlgen's (DOCS, nested transactions) and differ from the others; a batch releases those of a block before it
// goes on past the block.
func trySavepoint(kind byte, n int) string {
	return "sqlgen_sp_t" + strconv.Itoa(n) + string(kind)
}

// tryLowering attaches the statements of the Try blocks to the operations of a batch.
type tryLowering struct {
	tr      *tries
	ops     []PipelineOp
	next    int       // the next operation of the batch
	pending []TryStep // the statements ahead of it
	undo    string    // the Undo of what is lowered now
	b       strings.Builder
}

// prepareTries readies the operations of a batch (ops: the pipeline's, NoOps left out, in queue order) for
// rendering with the Try blocks of tr: a failed assertion that a block catches is recorded rather than raised.
func prepareTries(tr *tries, ops []PipelineOp) {
	for i := range ops {
		op := &ops[i]
		r := tr.placeOf(op.opIdx)
		c := r.catcher()
		if c == nil {
			continue
		}
		op.Try = &WireTry{Caught: true} // Undo: lowerTries
		if op.Decorators.AssertRows >= 0 && !op.Decorators.IsAbort {
			op.Decorators.tryRecord = c.num + 1
		}
	}
}

// catcher returns the block that catches a verdict of what was queued at r: the innermost one whose body r is in
// (an Else is outside its own block). nil: none, the verdict fails the pipeline.
func (r blockRef) catcher() *tryBlock {
	for ; r.b != nil; r = r.b.at {
		if !r.alt {
			return r.b
		}
	}
	return nil
}

// lowerTries attaches to ops (prepared by prepareTries, then rendered) the statements that run the Try blocks of
// tr in the batch (WireTry).
func lowerTries(tr *tries, ops []PipelineOp) {
	l := tryLowering{tr: tr, ops: ops}
	end := ops[len(ops)-1].opIdx + 1 // the pipeline's operations, or those of its blocks if more
	for _, b := range tr.blocks {
		end = max(end, b.ops.end)
	}
	l.span(0, end, 0, len(tr.blocks))
	if len(l.pending) > 0 {
		last := &ops[len(ops)-1]
		l.wireTry(last).After = l.pending
	}
}

// span lowers the operations [i, end) of the pipeline and the blocks [k, kEnd) among them, as runSpan runs them.
func (l *tryLowering) span(i, end, k, kEnd int) {
	for {
		if k < kEnd {
			if b := l.tr.blocks[k]; b.ops.begin == i {
				l.block(b)
				i, k = b.ops.end, b.blocks.end
				continue
			}
		}
		if i >= end {
			return
		}
		if l.next < len(l.ops) && l.ops[l.next].opIdx == i { // otherwise operation i is a NoOp: nothing is sent for it
			l.op(&l.ops[l.next])
			l.next++
		}
		i++
	}
}

func (l *tryLowering) block(b *tryBlock) {
	n := b.num
	o := trySavepoint('o', n)
	l.add(TryStep{SQL: "SAVEPOINT " + o, Kind: TryStepOpen, Savepoint: o})
	outer := l.undo
	l.undo = cmp.Or(outer, o)
	l.plain("SELECT set_config('sqlgen.t" + strconv.Itoa(n) + "', '" + tryRunning + "', true)")
	l.plain("SAVEPOINT " + trySavepoint('b', n))
	l.span(b.ops.begin, b.ops.alt, b.num+1, b.blocks.alt)

	// Reached only when nothing failed in the body.
	l.b.Reset()
	l.b.WriteString("SELECT set_config('sqlgen.t" + strconv.Itoa(n) + "', ")
	if len(b.gates) == 0 {
		l.b.WriteString("'" + tryCommitted + "'")
	} else {
		l.b.WriteString("CASE WHEN ")
		cur := streamCursor{dialect: DialectDollar}
		cur.writeBranchGates(&l.b, b.gates)
		l.b.WriteString(" THEN '" + tryCommitted + "' ELSE '" + tryNotRun + "' END")
	}
	l.b.WriteString(", true)")
	l.plain(l.b.String())
	l.plain("SAVEPOINT " + trySavepoint('b', n))
	l.recoverAt(trySavepoint('m', n))
	l.check(n, tryCommitted, tryNotRun, string(tryFailed), string(tryAborted), string(tryUnresolved))
	l.plain("ROLLBACK TO SAVEPOINT " + trySavepoint('b', n))
	l.undo = outer

	if b.hasElse {
		e := trySavepoint('e', n)
		l.b.Reset()
		l.b.WriteString("SELECT CASE WHEN ")
		writeTrySetting(&l.b, n)
		l.b.WriteString(" = '" + tryRunning + "' THEN 1 ELSE ('" + trySkipMarker + "' || COALESCE(")
		writeTrySetting(&l.b, n)
		l.b.WriteString(", ''))::int END")
		l.raise(e, TryStep{SQL: l.b.String(), Kind: TryStepSkip})
		l.span(b.ops.alt, b.ops.end, b.blocks.alt, b.blocks.end)
		l.plain("SELECT set_config('sqlgen.t" + strconv.Itoa(n) + "', '" + tryElseRan + "', true)")
		l.recoverAt(e)
		l.check(n, tryCommitted, tryNotRun, tryElseRan)
	}
	l.add(TryStep{SQL: "RELEASE SAVEPOINT " + o, Kind: TryStepClose, Savepoint: o})
}

// check queues the statement that fails, with an error no block raises on purpose, unless t<n> starts like one
// of firsts: what the runs of block n that reach it leave there.
func (l *tryLowering) check(n int, firsts ...string) {
	l.b.Reset()
	l.b.WriteString("SELECT CASE WHEN left(")
	writeTrySetting(&l.b, n)
	l.b.WriteString(", 1) IN (")
	for i, f := range firsts {
		if i > 0 {
			l.b.WriteString(", ")
		}
		l.b.WriteString("'" + f[:1] + "'")
	}
	l.b.WriteString(") THEN 1 ELSE ('" + tryStateMarker + strconv.Itoa(n) + ":' || COALESCE(")
	writeTrySetting(&l.b, n)
	l.b.WriteString(", ''))::int END")
	l.plain(l.b.String())
}

// recoverAt ends a segment where the error raised on purpose behind savepoint sp is recovered from: the
// SAVEPOINT makes the ROLLBACK TO a no-op when nothing failed.
func (l *tryLowering) recoverAt(sp string) {
	l.plain("SAVEPOINT " + sp)
	l.add(TryStep{Kind: TryStepSync})
	l.plain("ROLLBACK TO SAVEPOINT " + sp)
}

// op lowers operation op of the batch: what is pending goes ahead of it. A verdict of op that a block catches is
// recorded, and raised right behind the record: that of an unresolved forwarded value ahead of the statement, which
// then does not run; that of an Abort by the statement itself, which then only records it; that of a failed
// assertion behind the statement, which records it (prepareTries).
func (l *tryLowering) op(op *PipelineOp) {
	if op.Try == nil || !op.Try.Caught {
		l.attach(op)
		return
	}
	n := l.tr.placeOf(op.opIdx).catcher().num
	op.Try.Undo = l.undo
	if op.CheckSQL != "" {
		l.b.Reset()
		writeCheckSQL(&l.b, op, n+1)
		l.plain(l.b.String())
		l.verdict(op, n, tryUnresolved, wireRefMarker)
		op.CheckSQL = ""
	}
	if op.Decorators.IsAbort {
		record := "length(set_config('sqlgen.t" + strconv.Itoa(n) + "', '" + string(tryAborted) + "', true))"
		l.b.Reset()
		l.b.WriteString("SELECT ")
		if gates := op.Input.BranchGates; len(gates) > 0 {
			l.b.WriteString("CASE WHEN (")
			cur := streamCursor{dialect: DialectDollar}
			cur.writeBranchGates(&l.b, gates)
			l.b.WriteString(") THEN " + record + " ELSE 1 END")
		} else {
			l.b.WriteString(record)
		}
		op.SQL = l.b.String()
	}
	l.attach(op)
	switch {
	case op.Decorators.IsAbort:
		l.verdict(op, n, tryAborted, wireAbortMarker)
	case op.Decorators.tryRecord > 0:
		l.verdict(op, n, tryFailed, wireAssertMarker)
	}
}

// verdict queues the step that raises, on purpose, the verdict of op that block n catches if t<n> records one of
// kind (its first byte): marker followed by the rest of the record.
func (l *tryLowering) verdict(op *PipelineOp, n int, kind byte, marker string) {
	l.b.Reset()
	l.b.WriteString("SELECT CASE WHEN left(")
	writeTrySetting(&l.b, n)
	l.b.WriteString(", 1) = '" + string(kind) + "' THEN ('" + marker + "' || substr(")
	writeTrySetting(&l.b, n)
	l.b.WriteString(", 2))::int ELSE 1 END")
	l.raise(trySavepoint('m', n), TryStep{SQL: l.b.String(), Kind: TryStepVerdict, Op: op})
}

// raise queues step, which raises an error on purpose, behind the savepoint sp it leaves behind when it does.
func (l *tryLowering) raise(sp string, step TryStep) {
	l.plain("SAVEPOINT " + sp)
	l.add(step)
	l.plain("RELEASE SAVEPOINT " + sp)
}

func (l *tryLowering) plain(sql string) {
	l.add(TryStep{SQL: sql})
}

func (l *tryLowering) add(step TryStep) {
	step.Undo = l.undo
	l.pending = append(l.pending, step)
}

// attach makes what is pending the statements ahead of op.
func (l *tryLowering) attach(op *PipelineOp) {
	if len(l.pending) > 0 {
		l.wireTry(op).Before = l.pending
		l.pending = nil
	}
}

func (l *tryLowering) wireTry(op *PipelineOp) *WireTry {
	if op.Try == nil {
		op.Try = &WireTry{}
	}
	return op.Try
}
