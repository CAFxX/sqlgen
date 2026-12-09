package genrt

// Nested transactions. A nested transaction is one more level of its transaction's scope stack (txscope.go),
// standing for a savepoint:
//
//   - SAVEPOINT is sent lazily, ahead of the first statement of the level (in the same round trip as a pipeline
//     run, where the driver can: Preamble), so a level that sends nothing costs nothing;
//   - a level whose work stands is not released at once: the RELEASE it owes travels with a later pipeline run,
//     is sent when too many are owed, or is covered by the COMMIT;
//   - a level whose work is undone is rolled back to its savepoint at once, and the one around it goes on;
//   - once the *sql.Tx is out of sqlgen's hands (handOut), whose holder may set savepoints of its own, what is
//     owed by then is never released, and a savepoint that ends later is released as it ends: releasing one
//     destroys every later one.
//
// A failed statement does to a nested level what it does to the transaction itself (damageOf). Some failures
// leave nothing to roll back to: then nothing more is sent, since on MySQL, MariaDB, TiDB and SQLite a later
// statement would run outside the transaction. The same holds when a savepoint statement fails, or its driver
// panics, and when work of a nested level is left running behind it.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
)

const (
	// maxNesting bounds the levels of nested transactions open in one another.
	maxNesting = 64
	// maxOwed bounds the savepoints of ended nested transactions a level leaves unreleased before it releases
	// them ahead of its next savepoint, in a round trip of its own where nothing else can carry the RELEASE.
	maxOwed = 16
)

var (
	errNestedOpen     = invalidArgument("a nested transaction is open in this one: until it ends, use the *sqlgen.Tx (or the *Queries) its InTx gave, and a view made inside it")
	errLevelBusy      = invalidArgument("a nested transaction cannot start while a statement, a pipeline run or the reading of rows is under way in the transaction around it: it would become part of the nested one")
	errBlockBusy      = invalidArgument("a Try block cannot start while another statement, pipeline run or the reading of rows is under way in its transaction: its savepoint would take them in")
	errNoReturn       = errors.New("sqlgen: a nested transaction did not return: it panicked, or its goroutine exited")
	errDriverPanicked = errors.New("the driver panicked")
	errAroundEnded    = fmt.Errorf("sqlgen: the transaction around a nested one ended while that one was running, so its work could not be settled: %w", errTxExpired)
)

// nestKind says how a nested transaction relates to the work admitted into the level around it.
type nestKind uint8

const (
	// nestScope (tx.InTx): it is admitted to open, and from then on is work that outlives that admission
	// (Parts): one still running when the level around it ends dooms it.
	nestScope nestKind = iota
	// nestRun (PipelineTx): it is one pipeline run, whose admission it keeps: the level around it waits for it.
	nestRun
	// nestBlock (the body of a Try block): it is part of a pipeline run of the level around it, which already
	// holds that level, or has it to itself: the runtime's own transaction around one pipeline.
	nestBlock
)

// nest runs fn in a nested transaction of tc's level, whose work stands, as part of that level, when fn returns
// nil and nothing in it failed, and is undone when fn fails or panics.
func (tc *TxStmtCache) nest(ctx context.Context, kind nestKind, fn func(*TxStmtCache) error) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	child, err := tc.openNested(kind)
	if err != nil {
		return err
	}
	returned := false
	defer func() {
		if returned {
			return
		}
		r := recover()
		_ = tc.closeNested(ctx, child, kind, errNoReturn, r == nil)
		if r != nil { // else it was runtime.Goexit, which goes on by itself
			panic(r)
		}
	}()
	err = child.run(kind, fn)
	returned = true
	return tc.closeNested(ctx, child, kind, err, false)
}

// run calls fn with the new level n. A pipeline run (nestRun, nestBlock) holds that level meanwhile, as it holds
// the one around: by that a Try block in it tells other work apart.
func (n *nestedLevel) run(kind nestKind, fn func(*TxStmtCache) error) error {
	if kind != nestScope {
		n.scope.admitUnit(0) // refuses nothing
		defer n.scope.leaveUnit(nil)
	}
	return fn(&n.tc)
}

// savepoint is what a level knows of savepoints: its own, if it is a nested one, and those of the nested
// transactions that ended in it. It is guarded by savepoints.mu, except where said otherwise.
type savepoint struct {
	inner atomic.Pointer[txScope] // the nested level open in this one (read without the lock)
	set   atomic.Bool             // SAVEPOINT was sent, ahead of the level's first statement (read without the lock)
	name  string                  // chosen when it is first to be sent
	// owed is the earliest savepoint of a nested transaction of this level that ended and was not released
	// ("" when there is none); releasing it releases every later one. owedN counts those savepoints.
	owed  string
	owedN int
}

// savepoints is the state of a transaction in which a nested transaction was opened.
type savepoints struct {
	mu   sync.Mutex // serialises the bookkeeping of every level, held while a batch carries savepoint statements
	seq  uint64     // numbers the savepoints
	root savepoint  // the root level's

	releasing func() // tests only: runs between the look and the release of leaveRun
}

// point returns what level s knows of savepoints. Of the root level it is there once a nested transaction was
// opened.
func (s *txScope) point() *savepoint {
	if s.up == nil {
		return &s.tree.Load().root
	}
	return s.sp
}

// nestedLevel is the allocation of one nested transaction.
type nestedLevel struct {
	tc       TxStmtCache
	scope    txScope
	sp       savepoint
	retained bool // it holds a reference to the transaction's scope in the registry
}

// openNested opens a nested transaction in tc's level and returns the cache of the new level. Nothing is sent.
func (tc *TxStmtCache) openNested(kind nestKind) (_ *nestedLevel, err error) {
	busy := errLevelBusy
	if kind == nestBlock { // the pipeline run it is part of was admitted
		busy = errBlockBusy
		if err := tc.refusal(); err != nil {
			return nil, err
		}
	} else {
		if err := tc.admit(); err != nil {
			return nil, err
		}
		defer func() {
			if err != nil || kind == nestScope {
				tc.leave() // a nestScope's admission ends once the level is open, which up.parts says by then
			}
		}()
	}
	up := tc.scope
	if up.depth == maxNesting {
		return nil, invalidArgument("nested transactions are " + strconv.Itoa(maxNesting) + " levels deep: the recursion does not end")
	}
	if !up.claim(kind == nestBlock && up.private) {
		return nil, busy
	}
	if up.parts.Load() > 0 { // looked at after the claim: from then on no statement is admitted into up
		up.gate.state.And(^gateNested)
		return nil, busy
	}
	root := up.root()
	if root.tree.Load() == nil {
		root.tree.Store(&savepoints{}) // only the holder of the root level's claim can find it missing
	}
	n := &nestedLevel{tc: TxStmtCache{tx: tc.tx, state: tc.state, owner: tc.stmts()}}
	n.scope.managed, n.scope.up, n.scope.top, n.scope.depth, n.scope.sp = true, up, root, up.depth+1, &n.sp
	n.tc.scope = &n.scope
	n.retained = retainScope(tc.tx, root)
	up.point().inner.Store(&n.scope)
	if kind == nestScope {
		up.parts.Add(1) // before the admission ends: a close of up that waited for it finds the level open
	}
	return n, nil
}

// claim marks s as holding a nested transaction, if the one unit of work in it is the caller's. That the caller
// was admitted is what counts: s may have been closed since, and then waits for it like for any other work. A
// caller that has s to itself without an admission (alone: a pipeline run in a level no one else can reach)
// claims it with no work in it.
func (s *txScope) claim(alone bool) bool {
	for {
		n := s.gate.state.Load()
		if work := n &^ (gateOrphaned | gateClosed); n&gateNested != 0 || work != gateWork && !(alone && work == 0) {
			return false
		}
		if s.gate.state.CompareAndSwap(n, n|gateNested) {
			return true
		}
	}
}

// closeNested ends child, the nested transaction opened in tc's level, whose callback returned err (or did not
// return, err saying so), and returns what its InTx returns. silent: nobody receives that error (the callback
// left through runtime.Goexit). The new level admits nothing more, what it had admitted is waited for, and then
// its savepoint is settled, while the level around it cannot end.
func (tc *TxStmtCache) closeNested(ctx context.Context, child *nestedLevel, kind nestKind, err error, silent bool) error {
	level, up, root := &child.scope, tc.scope, tc.scope.root()
	unfinished := level.close(ctx)
	child.tc.expired.Store(true)
	// With work still under way nothing can be undone on its own: what is left of it might run behind the
	// ROLLBACK TO SAVEPOINT, and rows that are not read yet may say the whole transaction is gone. Whoever ends
	// the transaction, which may be the caller's own, must roll all of it back.
	sound := true
	if unfinished != nil {
		root.fail(unfinished, true)
		sound = false
	}
	if level.outlived.Load() {
		root.fail(errOutlived, true)
		sound = false
	}
	cause := err
	if cause == nil {
		cause = unfinished
	}
	if cause == nil {
		if f := level.failed(); f != nil {
			cause = f // the callback swallowed what doomed the level, or one around it
		} else {
			cause = ctx.Err()
		}
	}
	// A run, and the run a block is part of, hold the level around them until here; any other asks to.
	held := kind != nestScope || up.hold()
	func() {
		defer func() { tc.detach(child, kind, held, cause) }() // also when the driver panics: nothing stays held
		switch {
		case !held: // the level around it ended meanwhile, with this one under way: the transaction is lost
			if cause == nil {
				cause = errTxExpired
			}
			root.fail(errAroundEnded, true)
		case sound:
			if serr := level.settle(ctx, tc.tx, cause == nil); cause == nil {
				cause = serr
			}
		}
		if silent { // the level around must not go on as if nothing was lost: doomed before it is let go of
			up.fail(errNoReturn, false)
		}
	}()
	if f := root.failure.Load(); f != nil && f.Aborted {
		return abortedBy(f, err)
	}
	if err != nil {
		return err
	}
	return cause
}

// detach lets go of child, the ended nested transaction of tc's level: the level around it, which held says is
// admitted to, is current again. lost is why the work of child was not kept, nil when it was.
func (tc *TxStmtCache) detach(child *nestedLevel, kind nestKind, held bool, lost error) {
	up, root := tc.scope, tc.scope.root()
	if held && kind == nestScope {
		up.leave(tc.tx)
	}
	up.point().inner.Store(nil)
	up.gate.state.And(^gateNested)
	switch kind {
	case nestRun:
		up.leaveRun(tc.tx, lost)
	case nestScope:
		Parts{up}.End()
	}
	if child.retained {
		releaseScope(tc.tx, root)
	}
}

// leaveRun is leave for the unit that a nested level which is one pipeline run held in s, a level of tx; lost is
// why the run's work was not kept, nil when it was. A close of s that has to wait for the unit came while the
// run was under way: the callback of s returned before it could hear of the failure, so s is doomed. The look at
// whether s is closed and the release are one step: a close that comes between them makes them start over.
func (s *txScope) leaveRun(tx *sql.Tx, lost error) {
	for lost != nil {
		n := s.gate.state.Load()
		if n&gateClosed != 0 {
			s.fail(lost, false)
			break
		}
		if releasing := s.root().tree.Load().releasing; releasing != nil {
			releasing()
		}
		if s.gate.state.CompareAndSwap(n, n-gateWork) {
			s.released(tx, n-gateWork)
			s.up.leave(tx)
			return
		}
	}
	s.leave(tx)
}

// abortedBy is what the InTx of a nested transaction returns once the whole transaction is aborted: an error
// matching ErrTxAborted that reaches both the abort's cause and err, what the callback returned.
func abortedBy(f *TxFailedError, err error) error {
	switch {
	case err == nil:
		return f
	case errors.Is(err, f.Cause):
		if errors.Is(err, ErrTxAborted) {
			return err
		}
		return &TxFailedError{Cause: err, Aborted: true}
	}
	return &TxFailedError{Cause: fmt.Errorf("%w; the nested transaction returned: %w", f.Cause, err), Aborted: true}
}

// settle ends the savepoint of s, a closed level with nothing under way, while the level around it is held: its
// work stands (keep) or is undone. The returned error is that of a level that could not be kept and was undone.
func (s *txScope) settle(ctx context.Context, tx *sql.Tx, keep bool) error {
	root, up, own := s.root(), s.up, s.sp
	tree := root.tree.Load()
	tree.mu.Lock()
	defer tree.mu.Unlock()
	if !own.set.Load() {
		return nil // it sent nothing
	}
	if f := root.failure.Load(); f != nil && f.Aborted {
		return nil // nothing more may be sent
	}
	var refused, had error // why a level to be kept is undone; what a failing statement of the undoing follows
	if keep && s.failed() == nil {
		up.owe(own.name, 1+own.owedN)
		if !root.exposed.Load() {
			return nil
		}
		if refused = up.releaseOwed(ctx, tx); refused == nil {
			return nil
		}
		// a statement of the caller's own failed in the level, which sqlgen cannot see: undo it instead
		had = refused
	} else if f := s.failure.Load(); f != nil {
		had = f.Cause
	}
	if err := root.control(ctx, tx, "ROLLBACK TO SAVEPOINT "+own.name); err != nil {
		root.lose("ROLLBACK TO SAVEPOINT", err, had)
		return nil
	}
	if refused == nil { // else it is owed already
		up.owe(own.name, 1) // it still exists; those it owed went with the rollback
	}
	if root.exposed.Load() {
		if err := up.releaseOwed(ctx, tx); err != nil {
			root.lose("RELEASE SAVEPOINT", err, had)
			return nil
		}
	}
	if refused != nil {
		return fmt.Errorf("sqlgen: the savepoint of a nested transaction could not be released, so its work was rolled back: %w", refused)
	}
	return nil
}

// lose dooms the transaction of the root level r: the savepoint statement what failed with err (after prior,
// which may be nil), so what the transaction holds, or whether there still is one, is unknown.
func (r *txScope) lose(what string, err, prior error) {
	r.remember(err)
	cause := fmt.Errorf("sqlgen: %s failed, so the whole transaction can only be rolled back: %w", what, err)
	if prior != nil {
		cause = fmt.Errorf("%w (after: %w)", cause, prior)
	}
	r.fail(cause, true)
}

// control runs a savepoint statement of the transaction of the root level r that must reach the server although
// ctx may have ended.
func (r *txScope) control(ctx context.Context, tx *sql.Tx, stmt string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), probeTimeout)
	defer cancel()
	return r.send(ctx, tx, stmt)
}

// send runs stmt, a savepoint statement of the transaction of the root level r. A driver that panics leaves
// unknown what reached the server: the transaction is lost.
func (r *txScope) send(ctx context.Context, tx *sql.Tx, stmt string) (err error) {
	returned := false
	defer func() {
		if !returned {
			r.lose(stmt, errDriverPanicked, nil)
		}
	}()
	if observing.Load() && unitOf(ctx) == nil {
		if u := r.root().trace; u != nil { // the statement's turn is the transaction's
			ctx = u.in(ctx)
		}
	}
	_, err = tx.ExecContext(ctx, stmt)
	returned = true
	return err
}

// owe records that the savepoint name of a nested transaction of s, and n savepoints with it, are not released.
func (s *txScope) owe(name string, n int) {
	sp := s.point()
	if sp.owed == "" {
		sp.owed = name
	}
	sp.owedN += n
}

// releaseOwed releases what s owes, which must be something. s is the innermost level with a savepoint:
// releasing destroys every later one.
func (s *txScope) releaseOwed(ctx context.Context, tx *sql.Tx) error {
	sp := s.point()
	if err := s.root().control(ctx, tx, "RELEASE SAVEPOINT "+sp.owed); err != nil {
		return err
	}
	sp.owed, sp.owedN = "", 0
	return nil
}

// nameSavepoint names the savepoint of s, once: unique in its transaction, so that neither another level nor a
// savepoint of the caller's own can be taken for it. The lock of the transaction's savepoints is held.
func (s *txScope) nameSavepoint() string {
	if s.sp.name == "" {
		tree := s.root().tree.Load()
		tree.seq++
		s.sp.name = "sqlgen_sp" + strconv.Itoa(s.depth) + "_" + strconv.FormatUint(tree.seq, 10)
	}
	return s.sp.name
}

// materialize sends, one statement per round trip, the savepoints that level s and the levels around it still
// lack, ahead of a statement of s run under ctx.
func (tc *TxStmtCache) materialize(ctx context.Context) error {
	if tc == nil || tc.scope == nil || tc.scope.up == nil || tc.scope.sp.set.Load() {
		return nil
	}
	tree := tc.scope.root().tree.Load()
	tree.mu.Lock()
	defer tree.mu.Unlock()
	return tc.scope.establish(ctx, tc.tx)
}

// establish is materialize with the lock of the transaction's savepoints held.
func (s *txScope) establish(ctx context.Context, tx *sql.Tx) error {
	if s.up == nil || s.sp.set.Load() {
		return nil
	}
	if err := s.up.establish(ctx, tx); err != nil {
		return err
	}
	root, up := s.root(), s.up
	if f := root.failure.Load(); f != nil {
		return f
	}
	if err := ctx.Err(); err != nil { // nothing is sent
		return err
	}
	if up.point().owedN >= maxOwed {
		if err := up.releaseOwed(ctx, tx); err != nil {
			root.lose("RELEASE SAVEPOINT", err, nil)
			return root.failure.Load()
		}
	}
	if err := root.send(ctx, tx, "SAVEPOINT "+s.nameSavepoint()); err != nil {
		root.lose("SAVEPOINT", err, nil)
		return root.failure.Load()
	}
	s.sp.set.Store(true)
	return nil
}

// handOut records that the *sql.Tx of the transaction of the root level r is out of sqlgen's hands. Its holder
// may set savepoints of its own, which releasing an older one of sqlgen's would destroy: what is owed by now is
// never released (the COMMIT covers it), and a savepoint that ends later is released as it ends. Nothing is
// sent: the connection may be busy with rows.
func (r *txScope) handOut() {
	r.exposed.Store(true) // before the look at the tree: a level that ends from now on releases its savepoint
	tree := r.tree.Load()
	if tree == nil {
		return
	}
	tree.mu.Lock()
	defer tree.mu.Unlock()
	for sp := &tree.root; ; {
		sp.owed, sp.owedN = "", 0
		inner := sp.inner.Load()
		if inner == nil {
			return
		}
		sp = inner.sp
	}
}

// expose is handOut for the *sql.Tx that tc's holder asks for. What it runs on it now is, as far as the server
// is concerned, part of the innermost nested transaction open: that one's savepoint is sent, so that this holds
// from the first statement. (A level whose rows are being read has sent it.) A failure dooms the transaction:
// there is nothing to return it to.
func (tc *TxStmtCache) expose() {
	root := tc.scope.root()
	root.handOut()
	tree := root.tree.Load()
	if tree == nil || tc.isExpired() {
		return
	}
	level := root.innermost()
	if !level.enter() {
		return // it is ending, or work was just started in a level inside it: that one is exposed when it settles
	}
	defer level.leave(tc.tx)
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	tree.mu.Lock()
	defer tree.mu.Unlock()
	// a level that can only be rolled back may still be asked for its *sql.Tx; only the transaction's failure,
	// or one around the level, can have left the server unable to take a savepoint
	if root.failure.Load() != nil || level.up != nil && level.up.failed() != nil {
		return
	}
	_ = level.establish(ctx, tc.tx) // a failure is recorded, and ctx is not the caller's
}

// innermost returns the level current in the transaction of the root level s: the one a view of its *sql.Tx,
// made now, belongs to.
func (s *txScope) innermost() *txScope {
	t := s.tree.Load()
	if t == nil {
		return s
	}
	for n := t.root.inner.Load(); n != nil; n = n.sp.inner.Load() {
		s = n
	}
	return s
}

// runRefused records a pipeline run that was refused with err. One refused because a nested transaction is open
// in its level is a failed run of that level: what it meant to write is missing from it. (One that comes after
// the level ended has nothing left to fail.)
func (tc *TxStmtCache) runRefused(err error) {
	if errors.Is(err, errNestedOpen) {
		tc.pipelineFailed(err)
	}
}

// stmts returns the cache that holds the transaction-bound statements tc uses.
func (tc *TxStmtCache) stmts() *TxStmtCache {
	if tc.owner != nil {
		return tc.owner
	}
	return tc
}

// Preamble is what a pipeline run inside a transaction with nested transactions needs sent ahead of its
// operations: SAVEPOINT and RELEASE SAVEPOINT statements. A wire driver that implements
// wire.PreamblePipeliner sends them in the same round trip and reports back in Sent and Done; for one that does
// not, the runtime sends the savepoints on their own first.
type Preamble struct {
	SQL  []string // the statements, in the order they must run
	Sent bool     // set by the driver: something of the batch may have reached the server
	Done int      // set by the driver: how many statements of SQL the server completed

	steps   []preambleStep // what each statement of SQL does
	refused bool           // the connection cannot send a preamble
}

type preambleStep struct {
	level     *txScope
	savepoint bool // SAVEPOINT of level; false: RELEASE of what level owes
}

// beforeBatch returns the preamble of a batch of level s, nil when it needs none. With one, the savepoints' lock is
// held until its finish: no other statement of the transaction sends or releases a savepoint meanwhile.
func (s *txScope) beforeBatch() *Preamble {
	tree := s.root().tree.Load()
	if tree == nil {
		return nil
	}
	tree.mu.Lock()
	pre := &Preamble{}
	if s.up == nil || s.sp.set.Load() {
		pre.release(s)
	} else {
		pre.establish(s)
	}
	if len(pre.SQL) == 0 {
		tree.mu.Unlock()
		return nil
	}
	return pre
}

func (p *Preamble) establish(s *txScope) {
	if s.up == nil || s.sp.set.Load() {
		return
	}
	p.establish(s.up)
	p.release(s.up)
	p.SQL = append(p.SQL, "SAVEPOINT "+s.nameSavepoint())
	p.steps = append(p.steps, preambleStep{s, true})
}

func (p *Preamble) release(s *txScope) {
	if owed := s.point().owed; owed != "" {
		p.SQL = append(p.SQL, "RELEASE SAVEPOINT "+owed)
		p.steps = append(p.steps, preambleStep{s, false})
	}
}

// finish applies to level s's transaction what the driver reported of p, the batch having ended with err, and
// releases the savepoints' lock.
func (p *Preamble) finish(s *txScope, err error) {
	root := s.root()
	defer root.tree.Load().mu.Unlock()
	if !p.Sent {
		return
	}
	done := max(0, min(p.Done, len(p.steps)))
	for _, step := range p.steps[:done] {
		if step.savepoint {
			step.level.sp.set.Store(true)
		} else {
			sp := step.level.point()
			sp.owed, sp.owedN = "", 0
		}
	}
	if done < len(p.steps) {
		if err == nil {
			err = errors.New("the driver did not report it as completed")
		}
		root.lose("a savepoint statement sent with a pipeline", err, nil)
	}
}
