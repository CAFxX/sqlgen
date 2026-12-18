package genrt

// The observer (WithObserver): one Trace per unit of work, built while the unit runs and handed over once it ended.
//
// A unit is a method call, a pipeline run (Flush, PipelineTx's attempt, a sqlgen.Tx's Run) or the attempt of an
// InTx transaction. A unit run inside an InTx transaction that is observed is part of that transaction's Trace
// (Units) instead of being reported on its own. Everything a unit learns travels in its context (unitOf), which
// the runtime makes only for an observed unit: an application never holds such a context, so nothing of the
// application's own is ever counted in a Trace.
//
// The cost when nothing is observed is one atomic load per call or run (observing), and none in the drivers.

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Trace is what the observer of a Queries or sqlgen.DB (WithObserver) is told about one unit of work, once it ended.
// It is the observer's to keep: the runtime keeps no reference to it, nor to anything in it.
type Trace struct {
	Kind TraceKind
	// Name is, for a TraceCall, the method that ran, qualified by its package ("store.GetItem").
	Name string
	// Wire is set when the statements went to the server in one batch of a wire driver (pgxwire, mysqlwire), BEGIN
	// and COMMIT included for a transaction of the unit's own; otherwise they went one at a time through
	// database/sql (or none was sent).
	Wire bool
	// Fallback is why a pipeline that could have been one batch ran statement by statement (Wire is false; see
	// CacheStats.FallbackReasons). Meaningless otherwise.
	Fallback FallbackReason
	// Tx is how the transaction the unit began ended; TxNone when it began none (it ran in the caller's
	// transaction, or sent nothing).
	Tx TxOutcome
	// Attempt numbers the attempts of a PipelineTx or InTx transaction, from 1 (WithTxRetry runs it again).
	Attempt int
	// Turns is the number of network turns the unit took (the client wrote, then read the server's answer;
	// connecting, a driver's ping and preparing included), or -1 when the connection's driver does not count
	// them (only pgxwire does).
	Turns int
	// Statements are the unit's statements in the order they were queued or sent, at most MaxTraceEntries.
	Statements []TraceStatement
	// Units are, for a TraceInTx, the calls and pipeline runs that ran in the transaction, nested transactions
	// included, in the order they ended, at most MaxTraceEntries.
	Units []*Trace
	// Omitted counts the statements and units beyond MaxTraceEntries, which are not recorded.
	Omitted int
	// Start is when the unit began; Duration how long it took: for a call whose rows are streamed (XSeq), until
	// the iteration ended.
	Start    time.Time
	Duration time.Duration
	// Err is what the unit returned to its caller (nil when it succeeded).
	Err error
}

// MaxTraceEntries bounds the Statements and the Units of one Trace (Trace.Omitted counts the rest).
const MaxTraceEntries = 1024

// TraceStatement is one statement of a Trace.
type TraceStatement struct {
	// Name is the generated method the statement belongs to, qualified by its package.
	Name string
	// SQL is the statement's text as it was sent, with placeholders: the runtime's rendering of the operation
	// (gated by an If, carrying a condition or a forwarded value) included. The MySQL wire driver inlines the
	// arguments into the multi-statement text of its batch; the text here is the statement's own. Empty for a
	// statement that was never sent.
	SQL string
	// Args are the statement's arguments when the observer asked for them (WithObservedArgs), nil otherwise: a
	// copy, the bytes of a []byte included.
	Args []any
	// Prepared is set when the statement ran as a statement prepared on the server: a prepared statement of the
	// statement cache, or one the wire driver bound by name (pgxwire); on a driver that prepares in-band, one the
	// statement cache asked it to prepare. A driver's own statement cache is not seen.
	Prepared bool
	// Skipped is set for an operation of a pipeline that did not run: its If arm was not taken, its Try block
	// was not reached, or the pipeline failed before it. In a wire batch the statement was sent all the same (SQL is
	// set) and the server ran it as a no-op, its gate closed; on the sequential path it was never sent (SQL is
	// empty).
	Skipped bool
	// Branch is where the statement sits in the pipeline's control flow, outermost first: "Try" (its body),
	// "Try Else", "If", "ElseIf" (with its position, from the second, as "ElseIf 2") and "Else", the nested ones
	// joined by " > " ("Try > ElseIf"). Empty outside every If chain and Try block. Which arm ran is told by the
	// statements of the others being Skipped.
	Branch string
	// RolledBack is set on a statement that ran in a Try block that was rolled back: its effects were undone.
	// Its Err, if any, is the failure the block caught.
	RolledBack bool
	// Rows is the number of rows the statement returned or changed, -1 when not known.
	Rows int64
	// Err is the statement's own error, if it failed.
	Err error
}

// TraceKind is the kind of unit of work a Trace reports.
type TraceKind uint8

const (
	// TraceCall is a call of a generated method outside a pipeline.
	TraceCall TraceKind = iota
	// TracePipeline is the run of a pipeline the caller flushed (Flush, sqlgen.DB's Pipeline, sqlgen.Tx's Run).
	TracePipeline
	// TracePipelineTx is one attempt of a PipelineTx.
	TracePipelineTx
	// TraceInTx is one attempt of an InTx transaction, with the units that ran in it.
	TraceInTx
)

var traceKindNames = [...]string{TraceCall: "call", TracePipeline: "Pipeline", TracePipelineTx: "PipelineTx", TraceInTx: "InTx"}

func (k TraceKind) String() string {
	if int(k) < len(traceKindNames) {
		return traceKindNames[k]
	}
	return "unknown"
}

// TxOutcome is how the transaction of a unit ended.
type TxOutcome uint8

const (
	// TxNone: the unit began no transaction of its own.
	TxNone TxOutcome = iota
	// TxCommitted: its COMMIT succeeded.
	TxCommitted
	// TxRolledBack: it was rolled back, or never committed.
	TxRolledBack
	// TxUnknown: whether its COMMIT took effect is unknown (ErrCommitOutcomeUnknown).
	TxUnknown
)

var txOutcomeNames = [...]string{TxNone: "none", TxCommitted: "committed", TxRolledBack: "rolled back", TxUnknown: "outcome unknown"}

func (o TxOutcome) String() string {
	if int(o) < len(txOutcomeNames) {
		return txOutcomeNames[o]
	}
	return "unknown"
}

// WithObserver makes the cache (and so the Queries or sqlgen.DB) hand a Trace of every unit of work to fn, once
// the unit ended: a method call, a pipeline run, the attempt of a PipelineTx or InTx transaction. A unit that runs
// in an InTx transaction of an observed Queries or sqlgen.DB is part of that transaction's Trace.
//
// fn is called synchronously, on the goroutine that ran the unit, after the unit gave back its connection (and,
// for a transaction, after it ended), never while the runtime holds a lock. It may run statements through a handle it does not observe (a
// statement of an observed one is a unit, observed in turn, without end). It is
// called concurrently by concurrent units and must be safe for that. Its time adds to the caller's, so a slow
// observer should hand the Trace to a goroutine of its own. A panic in fn is recovered and dropped (logged once
// through log/slog): the observer never changes what a call returns. Arguments are not recorded unless
// WithObservedArgs says so. A nil fn observes nothing.
func WithObserver(fn func(*Trace)) CacheOption {
	return func(cfg *cacheConfig) { cfg.Observer = fn }
}

// WithObservedArgs makes an observed cache (WithObserver) record the arguments of every statement in its Traces
// (TraceStatement.Args). They may be sensitive: only ask for them where the Traces are kept as safely as the data.
func WithObservedArgs() CacheOption {
	return func(cfg *cacheConfig) { cfg.ObservedArgs = true }
}

// observing is set, for good, once a cache with an observer was made: until then no unit is looked for anywhere.
var observing atomic.Bool

// observer is what WithObserver and WithObservedArgs configure.
type observer struct {
	fn   func(*Trace)
	args bool
}

// observerPanicked is set once a panic of an observer was logged.
var observerPanicked atomic.Bool

// emit hands t to the observer; a panic of the observer is recovered, and logged the first time.
func (o *observer) emit(t *Trace) {
	defer func() {
		if r := recover(); r != nil && !observerPanicked.Swap(true) {
			slog.Warn("sqlgen: an observer (WithObserver) panicked; its panics are dropped, this is logged once", "panic", r)
		}
	}()
	o.fn(t)
}

type unitKey struct{}

// errUnitPanicked is the Err of a unit that did not return: it panicked (the panic goes on), or its goroutine exited.
var errUnitPanicked = errors.New("sqlgen: the unit of work did not return: it panicked, or its goroutine exited")

// unit is a unit of work being observed.
type unit struct {
	t      Trace
	obs    *observer // where the Trace goes when it is not part of parent's
	parent *unit     // the observed transaction the unit runs in, nil when none
	argsOn bool      // the Trace records arguments (WithObservedArgs)
	turns  *turnSink
	// run is the pipeline run executing on the unit's statements, while its operations run sequentially (sent
	// records each operation's statement there).
	run *pipelineState

	mu     sync.Mutex // guards what units ending on other goroutines change: t.Units, t.Omitted, nested, ended
	ended  bool
	nested int // statements of the units in t.Units
}

// newUnit begins a unit of kind, part of parent (nil: reported to obs on its own).
func newUnit(kind TraceKind, obs *observer, parent *unit) *unit {
	u := &unit{obs: obs, parent: parent, turns: new(turnSink)}
	if parent != nil {
		u.argsOn = parent.argsOn
	} else {
		u.argsOn = obs != nil && obs.args
	}
	u.t.Kind, u.t.Start, u.t.Turns = kind, time.Now(), -1
	return u
}

// in returns ctx carrying u.
func (u *unit) in(ctx context.Context) context.Context { return context.WithValue(ctx, unitKey{}, u) }

// unitOf returns the unit ctx carries, nil when none (or nothing is observed).
func unitOf(ctx context.Context) *unit {
	if !observing.Load() {
		return nil
	}
	u, _ := ctx.Value(unitKey{}).(*unit)
	return u
}

// observerOf is the cache's observer, nil when it has none (safe on a nil cache).
func (c *StmtCache) observerOf() *observer {
	if c == nil {
		return nil
	}
	return c.obs
}

// beginUnit begins a unit of kind for work of cache c in tc's transaction (nil: none), unless nothing observes it
// or ctx already carries a unit (the runtime's own work inside one: a pipeline of a call's chunks, the statements of
// a pipeline that runs them one at a time), which the work is part of. It returns the context to do the work with.
func (c *StmtCache) beginUnit(ctx context.Context, kind TraceKind, tc *TxStmtCache) (context.Context, *unit) {
	if unitOf(ctx) != nil {
		return ctx, nil
	}
	parent, obs := tc.traceUnit(), c.observerOf()
	if parent == nil && obs == nil {
		return ctx, nil
	}
	u := newUnit(kind, obs, parent)
	return u.in(ctx), u
}

// beginCall is beginUnit for a call of the method desc runs (TraceCall).
func (c *StmtCache) beginCall(ctx context.Context, tc *TxStmtCache, desc *QueryDescriptor) (context.Context, *unit) {
	ctx, u := c.beginUnit(ctx, TraceCall, tc)
	if u != nil {
		u.t.Name = qualify(desc.Package, desc.Name)
	}
	return ctx, u
}

// traceUnit is the unit of the observed transaction tc belongs to (its root's), nil when there is none.
func (tc *TxStmtCache) traceUnit() *unit {
	if tc == nil || tc.scope == nil {
		return nil
	}
	return tc.scope.root().trace
}

// sentStmt is what a statement sent on the sequential path is recorded with.
type sentStmt struct {
	sql      string
	args     []any
	prepared bool
	sent     bool
}

// sent records, in the unit ctx carries (if any), the statement of desc the runtime sends with text and args;
// prepared tells whether it runs prepared (ms, or the in-band hint).
func sent(ctx context.Context, desc *QueryDescriptor, text string, ms *ManagedStmt, prepare int, args []any) {
	if observing.Load() {
		recordSent(ctx, desc, text, ms, prepare, args)
	}
}

func recordSent(ctx context.Context, desc *QueryDescriptor, text string, ms *ManagedStmt, prepare int, args []any) {
	u := unitOf(ctx)
	if u == nil {
		return
	}
	if ms != nil {
		text = ms.text
	}
	s := sentStmt{sql: text, prepared: ms != nil || prepare > 0, sent: true}
	r := u.run
	if r != nil && r.trace.op >= 0 {
		if u.argsOn && u.room(r.trace.op) { // copied only for an operation the Trace will hold
			s.args = copyArgs(args)
		}
		r.trace.traced[r.trace.op] = s
		return
	}
	if !u.room(0) {
		u.t.Omitted++
		return
	}
	if u.argsOn {
		s.args = copyArgs(args)
	}
	u.addStatement(TraceStatement{Name: qualify(desc.Package, desc.Name), SQL: s.sql, Args: s.args, Prepared: s.prepared, Rows: -1})
}

// sentAgain records text, sent unprepared after the statement recorded last failed with stale (a statement gone
// stale, replaceStale): a call's Trace shows both, a pipeline operation's the one that ran last.
func sentAgain(ctx context.Context, desc *QueryDescriptor, text string, stale error, args []any) {
	if !observing.Load() {
		return
	}
	if u := unitOf(ctx); u != nil && (u.run == nil || u.run.trace.op < 0) {
		// The failed send is the last statement unless the trace was full (it was omitted, as this one will be).
		if st := u.last(); st != nil && u.t.Omitted == 0 {
			st.Err = stale
		}
	}
	recordSent(ctx, desc, text, nil, 0, args)
}

// pipelineTrace is what a pipeline run records for its Trace (Pipeline.beginTrace).
type pipelineTrace struct {
	u       *unit
	joined  bool // u is the unit of the work the run is part of (a call's chunks), not the run's own
	tx      bool // the run is a PipelineTx's (RunPipelineTx)
	attempt int  // of a PipelineTx
	ownTx   bool // the run is in no transaction of the caller's: it begins its own
	wire    bool // the statements went in one batch
	seq     bool // they went one at a time (the sequential path)
	sent    bool // the wire batch was handed to the connection
	beganTx bool // the run's own transaction was begun (BEGIN sent)
	// op is the operation running on the sequential path (-1: none), and traced what each operation sent there.
	op     int
	traced []sentStmt
}

// opStarts notes that operation i of the n of the run starts on the sequential path.
func (t *pipelineTrace) opStarts(i, n int) {
	if t.u == nil {
		return
	}
	if t.traced == nil {
		t.traced = make([]sentStmt, n)
	}
	t.op = i
}

// beginTrace begins the Trace of the run, or joins the unit p's context carries; it reports whether the run is
// observed.
func (p *Pipeline) beginTrace() bool {
	t := &p.trace
	t.op, t.ownTx = -1, p.txCache == nil
	if u := unitOf(p.ctx); u != nil {
		t.u, t.joined = u, true
	} else {
		kind := TracePipeline
		if t.tx {
			kind = TracePipelineTx
		}
		ctx, u := p.cache.beginUnit(p.ctx, kind, p.txCache)
		if u == nil {
			return false
		}
		p.ctx, t.u = ctx, u
		u.t.Attempt = t.attempt
	}
	t.u.run = p.pipelineState
	return true
}

// endTrace records the run's statements, one per operation with one, and ends its unit with err (a joined unit
// goes on).
func (p *Pipeline) endTrace(err error) {
	t := &p.trace
	u := t.u
	u.run = nil
	for i := range p.ops {
		op := &p.ops[i]
		if op.noOp || op.Decorators.IsAbort {
			continue
		}
		if !u.room(0) {
			u.t.Omitted++
			continue
		}
		st := TraceStatement{Name: op.qualName(), Rows: -1, Err: op.Err}
		switch {
		case t.wire:
			// The MySQL flavor's text of an operation is its part of the batch, with the arguments inlined as
			// literals and sqlgen's bookkeeping around them: the Trace has the statement with its placeholders.
			st.SQL, st.Prepared, st.Skipped = op.SQL, op.Named, op.Skipped
			args := op.Args
			if p.dialect == DialectQuestion && op.Desc != nil {
				in := op.Input
				in.BranchGates = nil // the batch gates the statement with session variables, not what the text would show
				if len(in.ColPreds) == 0 {
					st.SQL = BuildComposedSQL(op.Desc, &in, p.dialect)
				} else {
					// The batch inlined the conditions' arguments too: they go back at their placeholders, as on the
					// sequential path.
					own := op.Args
					if op.argsRewritten { // a pipeliner that prerenders appended them already
						own = op.origArgs
					}
					st.SQL, args = RenderWithCondColumns(op.Desc, &in, p.dialect, own)
				}
			}
			if u.argsOn {
				st.Args = copyArgs(args)
			}
		case t.traced != nil && t.traced[i].sent:
			s := t.traced[i]
			st.SQL, st.Args, st.Prepared, st.Skipped = s.sql, s.args, s.prepared, op.Skipped
		default: // not reached, its If arm was not taken, or it failed before it was sent
			st.Skipped = op.Err == nil
		}
		st.Branch = p.branchOf(i)
		st.RolledBack = !st.Skipped && err == nil && p.placeOf(i).fate() != nil
		// A failed batch tells nothing of what each of its statements did: its error is the Trace's.
		if !st.Skipped && st.Err == nil && (!t.wire || err == nil) {
			st.Rows = op.RowCount
		}
		u.addStatement(st)
	}
	tx := TxNone
	if t.ownTx && t.beganTx {
		switch {
		case err == nil:
			tx = TxCommitted
		case errors.Is(err, ErrCommitOutcomeUnknown):
			tx = TxUnknown
		default:
			tx = TxRolledBack
		}
	}
	if t.joined {
		u.t.Wire = u.t.Wire || t.wire
		if tx != TxNone {
			u.t.Tx = tx
		}
		return
	}
	u.t.Wire, u.t.Tx = t.wire, tx
	if t.seq && p.fbSet {
		u.t.Fallback = p.fbReason
	}
	u.end(err)
}

// branchOf names where operation i sits in the control flow of the pipeline (TraceStatement.Branch).
func (p *Pipeline) branchOf(i int) string {
	if len(p.ifResults) == 0 && p.tries == nil {
		return ""
	}
	// Each enclosing part has the number of gates the code around it had when it began (level): a Try block the
	// gates of the If arms around it, an arm those of its chain's scope, the gates of its own condition and of the
	// arms before it too. The outermost part has the lowest level; an arm comes before a Try block queued in it.
	type part struct {
		level, order, depth int
		text                string
	}
	var parts []part
	for r := p.placeOf(i); r.b != nil; r = r.b.at {
		text := "Try"
		if r.alt {
			text += " Else"
		}
		parts = append(parts, part{len(r.b.gates), 1, r.b.depth, text})
	}
	for _, c := range p.ifResults {
		for j, a := range c.arms {
			if i < a.begin || i >= a.end {
				continue
			}
			text := "If"
			switch {
			case j == 0:
			case len(a.gates) == len(c.base)+j: // an Else arm has no condition of its own
				text = "Else"
			case j == 1:
				text = "ElseIf"
			default:
				text = "ElseIf " + strconv.Itoa(j)
			}
			parts = append(parts, part{len(a.gates), 0, 0, text})
			break
		}
	}
	slices.SortStableFunc(parts, func(a, b part) int {
		return cmp.Or(cmp.Compare(a.level, b.level), cmp.Compare(a.order, b.order), cmp.Compare(a.depth, b.depth))
	})
	texts := make([]string, len(parts))
	for k, pt := range parts {
		texts[k] = pt.text
	}
	return strings.Join(texts, " > ")
}

// observeSentinel is the statement a transaction's unit "sends" through a wrapped connection before its COMMIT or
// ROLLBACK, which database/sql sends without a context: the wrapper answers it itself, pointing the connection's
// turn counter at the unit, so that the turn of the COMMIT is the transaction's, not its last statement's.
const observeSentinel = "--sqlgen:observe"

// trackTx is that, for the transaction tx of db under ctx (a unit's context).
func trackTx(ctx context.Context, db *sql.DB, tx *sql.Tx) {
	if marksOf(db.Driver()).wrapped {
		_, _ = tx.ExecContext(ctx, observeSentinel)
	}
}

// addStatement appends st, within MaxTraceEntries. Only the unit's goroutine adds statements.
// room reports whether the Trace can hold k statements more than it holds (MaxTraceEntries).
func (u *unit) room(k int) bool { return len(u.t.Statements)+k < MaxTraceEntries }

func (u *unit) addStatement(st TraceStatement) {
	if len(u.t.Statements) >= MaxTraceEntries {
		u.t.Omitted++
		return
	}
	u.t.Statements = append(u.t.Statements, st)
}

// last is the statement recorded last, nil when there is none.
func (u *unit) last() *TraceStatement {
	if n := len(u.t.Statements); n > 0 {
		return &u.t.Statements[n-1]
	}
	return nil
}

// copyArgs copies args for a Trace: the slice (a pooled buffer of the runtime), the bytes of a []byte (the
// caller's, which it may reuse) and a forwarded value as the value its producer produced (nil if it produced none).
func copyArgs(args []any) []any {
	if args == nil {
		return nil
	}
	out := make([]any, len(args))
	for i, a := range args {
		if r, ok := a.(*argRef); ok { // a forwarded value that a wire batch resolves server-side: what it produced
			a, _ = r.resolved()
		}
		switch b := a.(type) {
		case []byte:
			if b != nil {
				a = bytes.Clone(b)
			}
		case nil, string, int64, float64, bool, time.Time:
		default: // a named []byte type (json.RawMessage) too
			if v := reflect.ValueOf(a); v.Kind() == reflect.Slice && v.Type().Elem().Kind() == reflect.Uint8 && !v.IsNil() {
				c := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
				reflect.Copy(c, v)
				a = c.Interface()
			}
		}
		out[i] = a
	}
	return out
}

// end ends the unit with err: its Trace goes into its parent's, or, when it has none (or the parent ended
// already), to its observer. Safe on a nil unit.
func (u *unit) end(err error) {
	if u == nil {
		return
	}
	u.t.Duration, u.t.Err = time.Since(u.t.Start), err
	if u.turns.counted.Load() {
		u.t.Turns = int(u.turns.n.Load())
	}
	u.mu.Lock()
	u.ended = true
	for _, child := range u.t.Units { // children ended before: their turns are the transaction's too
		if child.Turns >= 0 {
			u.t.Turns = max(u.t.Turns, 0) + child.Turns
		}
	}
	u.mu.Unlock()
	if u.parent != nil && u.parent.adopt(&u.t) {
		return
	}
	if u.obs != nil {
		u.obs.emit(&u.t)
	}
}

// endTx ends the unit of a transaction attempt that ended with outcome, with err. Safe on a nil unit.
func (u *unit) endTx(outcome TxOutcome, err error) {
	if u == nil {
		return
	}
	u.t.Tx = outcome
	u.end(err)
}

// txOutcomeOf is the outcome of a transaction attempt that ended with err, duringCommit if at its COMMIT.
func txOutcomeOf(err error, duringCommit bool) TxOutcome {
	switch {
	case err == nil:
		return TxCommitted
	case duringCommit && errors.Is(err, ErrCommitOutcomeUnknown):
		return TxUnknown
	}
	return TxRolledBack
}

// adopt takes t, the Trace of a unit that ran in u's transaction, unless u ended already.
func (u *unit) adopt(t *Trace) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.ended {
		return false
	}
	if len(u.t.Units) >= MaxTraceEntries {
		u.t.Omitted++
		return true
	}
	// The whole Trace is bounded too: the units of a transaction hold MaxTraceEntries statements between them.
	if n := len(t.Statements); u.nested+n > MaxTraceEntries {
		t.Omitted += n
		t.Statements = nil
	}
	u.nested += len(t.Statements)
	u.t.Units = append(u.t.Units, t)
	return true
}

// endCall ends the unit of a call whose statement returned or changed rows rows (-1: unknown), with err.
func (u *unit) endCall(rows int64, err error) {
	if u == nil {
		return
	}
	if st := u.last(); st != nil {
		st.Rows, st.Err = rows, err
	}
	u.end(err)
}

// endExec is endCall for an exec statement's result.
func (u *unit) endExec(res sql.Result, err error) {
	if u == nil {
		return
	}
	rows := int64(-1)
	if err == nil && res != nil {
		if n, rerr := res.RowsAffected(); rerr == nil { // read for the Trace only; drivers keep it with the result
			rows = n
		}
	}
	u.endCall(rows, err)
}

// Call is the state of a method call between its statement and the end of its rows (generated code): the
// prepared statement it holds, and its Trace when observed.
type Call struct {
	ms   *ManagedStmt
	u    *unit
	rows int64
}

// Row counts a row the call read.
func (c *Call) Row() { c.rows++ }

// EndRow ends the call of a statement that returns one row (QueryRow): err is the outcome of scanning row, which
// was run under ctx in tc's transaction (nil: none). It returns err, after the transaction observed it (a
// statement whose query failed returned no rows; the outcome of any other is one of reading them).
func (c *Call) EndRow(ctx context.Context, tc *TxStmtCache, engine Engine, row *sql.Row, err error) error {
	switch {
	case row.Err() != nil:
		err = tc.observe(engine, err)
	case err == nil:
		tc.observeScanned(ctx, engine)
	default:
		err = tc.observeRead(engine, err)
	}
	_ = c.ms.Release()
	c.ms = nil
	if u := c.u; u != nil {
		c.u = nil
		rows := int64(1)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			rows = 0
		case err != nil:
			rows = -1
		}
		u.endCall(rows, err)
	}
	return err
}

// TurnCounter counts the network turns of one connection: the client wrote, then read the server's answer,
// however many statements the write carried (as many as the server's answers arrive in one read or more). The
// turns go to the unit of work observed on the connection (WithObserver), which the runtime points it at.
//
// A driver whose connections count turns makes one per connection, with the context of the connect (whose unit
// the turns of connecting go to), counts the connection's network connection through Conn, and returns it from
// the connection's TurnCounter method (wire.TurnCounting). With no observer it costs an atomic load per read and
// per write.
type TurnCounter struct {
	sink  atomic.Pointer[turnSink]
	wrote atomic.Bool
}

// turnSink is where the turns of a unit are counted. It is apart from the unit so that a connection that counted
// for a unit that ended keeps nothing of its Trace alive.
type turnSink struct {
	n       atomic.Int64
	counted atomic.Bool // a connection that counts turns worked for the unit
}

// NewTurnCounter returns a TurnCounter for a connection being made under ctx.
func NewTurnCounter(ctx context.Context) *TurnCounter {
	t := new(TurnCounter)
	t.track(ctx)
	return t
}

// Conn returns c counting its turns into t.
func (t *TurnCounter) Conn(c net.Conn) net.Conn { return &turnConn{Conn: c, t: t} }

// track points t at the unit ctx carries (none: the turns are not counted).
func (t *TurnCounter) track(ctx context.Context) {
	var s *turnSink
	if u := unitOf(ctx); u != nil {
		s = u.turns
		s.counted.Store(true)
	}
	if t.sink.Load() != s {
		t.sink.Store(s)
	}
}

type turnConn struct {
	net.Conn
	t *TurnCounter
}

// NetConn returns the connection c counts, as *tls.Conn's does: a driver may look at the socket under it.
func (c *turnConn) NetConn() net.Conn { return c.Conn }

func (c *turnConn) Write(p []byte) (int, error) {
	if c.t.sink.Load() != nil {
		c.t.wrote.Store(true)
	}
	return c.Conn.Write(p)
}

// Read counts a turn when the answer arrives, not when the Read for it starts: a driver may wait for it before it
// writes (pgx's background reader).
func (c *turnConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		if s := c.t.sink.Load(); s != nil && c.t.wrote.Swap(false) {
			s.n.Add(1)
		}
	}
	return n, err
}

// turnCounting is wire.TurnCounting.
type turnCounting interface{ TurnCounter() *TurnCounter }

// turnCounterOf is the TurnCounter of a driver connection, nil when it counts no turns.
func turnCounterOf(c any) *TurnCounter {
	if tc, ok := c.(turnCounting); ok {
		return tc.TurnCounter()
	}
	return nil
}
