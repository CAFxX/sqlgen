package rt

// A transaction scope is the state shared by everything sqlgen runs on one *sql.Tx: the *Queries of an InTx
// callback, the WithTx views of every generated package and their pipelines. It is a stack of levels: the
// transaction itself and, inside it, the nested transactions open at the moment (nested.go). Each level
// remembers that its work can only be rolled back; the transaction also remembers which errors sqlgen's own
// statements returned in it, so that a retry is only ever asked for by the database.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	stdruntime "runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"weak"
)

var (
	// ErrTxRollbackOnly is matched (errors.Is) by every *TxFailedError: the transaction can only be rolled
	// back. sqlgen sends nothing more in it and does not commit it.
	ErrTxRollbackOnly = errors.New("sqlgen: the transaction can only be rolled back")
	// ErrTxAborted is matched (errors.Is) by the *TxFailedError of an aborted transaction, of which nothing but a
	// rollback of the whole is left: the database rolled it back (MySQL deadlock) or refuses to go on (any
	// PostgreSQL error), its connection is lost, or sqlgen can no longer tell what it holds (a savepoint
	// statement failed, work was left under way behind a callback that returned).
	ErrTxAborted = errors.New("sqlgen: the transaction is aborted")
)

// TxFailedError is the error of a transaction, or of a nested transaction, that can only be rolled back: every
// sqlgen statement refused in it returns it, and so does the InTx that would otherwise have kept its work. It
// unwraps to the first cause, so errors.Is and errors.As reach it.
type TxFailedError struct {
	Cause error // the first error that doomed it
	// Aborted: the whole transaction is aborted (ErrTxAborted). False: something in it failed; in a nested
	// transaction that undoes the nested one only, and the one around it goes on.
	Aborted bool
	nested  bool
}

func (e *TxFailedError) Error() string {
	what, why := "transaction", "something in it failed"
	if e.nested {
		what = "nested transaction"
	}
	if e.Aborted {
		why = "it is aborted"
	}
	return "sqlgen: the " + what + " can only be rolled back, " + why + ": " + e.Cause.Error()
}

// Unwrap returns the first cause.
func (e *TxFailedError) Unwrap() error { return e.Cause }

// Is matches ErrTxRollbackOnly, and ErrTxAborted when the whole transaction is aborted.
func (e *TxFailedError) Is(target error) bool {
	return target == ErrTxRollbackOnly || (e.Aborted && target == ErrTxAborted)
}

// maxOwnErrors bounds the errors a scope remembers for retry classification; a callback that swallows more
// transient errors than this and then returns one of the oldest is not retried.
const maxOwnErrors = 8

// txScope is one level of a transaction's scope stack: the transaction itself (up is nil: the root level) or a
// nested transaction open in the level up, which stands for a savepoint. A level is current while no nested
// transaction is open in it; only then does it admit work of its own.
type txScope struct {
	failure atomic.Pointer[TxFailedError]
	managed bool // sqlgen ends the level (InTx, every nested one): a failed pipeline dooms it (set before use)

	gate     gate         // admits statements, pipeline runs and nested transactions into this level
	parts    atomic.Int32 // work under way that outlives its admission (Parts)
	outlived atomic.Bool  // such work was still under way when the level was closed

	// The place of a nested level; all zero in the root level.
	up, top *txScope   // the level around this one, and the root level
	depth   int        // how many levels are around this one
	sp      *savepoint // its savepoint

	// What follows is the transaction's, used in the root level only.
	refs    int  // registered TxStmtCaches and open nested transactions; guarded by txScopes.mu
	private bool // the runtime's own transaction around one pipeline: any error rolls it back at once
	expires bool // the TxStmtCache that InTx made for a runtime.Tx refuses all work once InTx ended

	tree    atomic.Pointer[savepoints] // made when the first nested transaction is opened
	exposed atomic.Bool                // the *sql.Tx is out of sqlgen's hands: savepoints are released as soon as they can be

	mu  sync.Mutex
	own []error // transient errors sqlgen's statements returned in this transaction, oldest first
}

// root returns the transaction's own level.
func (s *txScope) root() *txScope {
	if s.top == nil {
		return s
	}
	return s.top
}

// failed returns the failure for which work of level s is refused, nil while there is none: the transaction's,
// or that of s or of a level around it.
func (s *txScope) failed() *TxFailedError {
	if f := s.root().failure.Load(); f != nil {
		return f
	}
	for ; s.up != nil; s = s.up {
		if f := s.failure.Load(); f != nil {
			return f
		}
	}
	return nil
}

// gate admits work into one level of a transaction and lets the level be closed: from then on it admits
// nothing, and whoever closed it waits for the work it had admitted before it looks at what that work did.
// state counts the admitted work, that of nested levels included, in units of gateWork, above the flags.
type gate struct {
	state   atomic.Int64
	drained atomic.Pointer[chan struct{}] // made by a close that has to wait
}

const (
	gateClosed   int64 = 1 << iota // nothing more is admitted
	gateOrphaned                   // the registry let go of the scope while work was in it: the last to leave collects it
	gateNested                     // a nested transaction is open in the level: no work of its own is admitted
	gateWork                       // one admitted unit of work
)

// admitUnit counts one unit of work into s's own gate, unless one of the flags in refuse is set.
func (s *txScope) admitUnit(refuse int64) bool {
	for {
		n := s.gate.state.Load()
		if n&refuse != 0 {
			return false
		}
		if s.gate.state.CompareAndSwap(n, n+gateWork) {
			return true
		}
	}
}

// enter admits one unit of work of level s, unless s is not current (it is closed, or a nested transaction is
// open in it) or a level around it is closed. An admitted unit ends with leave.
func (s *txScope) enter() bool {
	if !s.admitUnit(gateClosed | gateNested) {
		return false
	}
	if s.up != nil && !s.up.hold() {
		s.leaveUnit(nil) // not the root level: no transaction to collect
		return false
	}
	return true
}

// hold admits one unit of work into s and every level around it, whether or not they are current, unless one of
// them is closed: none of them ends under it. It ends with leave.
func (s *txScope) hold() bool {
	for a := s; a != nil; a = a.up {
		if !a.admitUnit(gateClosed) {
			for b := s; b != a; b = b.up {
				b.leaveUnit(nil) // below the closed a, so not the root level
			}
			return false
		}
	}
	return true
}

// leave ends a unit of work that enter or hold admitted to s, a level of tx.
func (s *txScope) leave(tx *sql.Tx) {
	for ; s != nil; s = s.up {
		s.leaveUnit(tx)
	}
}

func (s *txScope) leaveUnit(tx *sql.Tx) { s.released(tx, s.gate.state.Add(-gateWork)) }

// released deals with state n, in which the release of a unit of work left the gate of s.
func (s *txScope) released(tx *sql.Tx, n int64) {
	if n != 0 && n < gateWork {
		s.idle(tx, n)
	}
}

// idle is released of the last unit of a level that has flags set.
func (s *txScope) idle(tx *sql.Tx, flags int64) {
	if flags&gateClosed != 0 {
		if ch := s.gate.drained.Load(); ch != nil {
			*ch <- struct{}{} // never blocks: a closed level empties once, and the channel holds one
		}
	}
	if flags&gateOrphaned != 0 { // only the root level is orphaned
		collectScope(tx, s)
	}
}

// close closes s and waits until the work it had admitted has left. It gives up, and reports why, when ctx
// ends first: the transaction must then be rolled back, since that work may still fail. Work under way that
// outlives its admission (Parts) is not waited for: it dooms s.
func (s *txScope) close(ctx context.Context) error {
	defer s.doomPartial()
	if s.gate.state.Or(gateClosed) < gateWork {
		return nil
	}
	ch := make(chan struct{}, 1)
	s.gate.drained.Store(&ch) // before the next look at the count, so that the last to leave sees one of the two
	for s.gate.state.Load() >= gateWork {
		select {
		case <-ch:
		case <-ctx.Done():
			return fmt.Errorf("sqlgen: the context ended while work was still running in the transaction: %w", ctx.Err())
		}
	}
	return nil
}

// doomPartial dooms s, which is closed, if work that outlives its admission is under way in it. One that
// ended meanwhile did so after s was closed or before: End dooms in the first case, and it ran as far as it
// ever will before the callback returned in the second.
func (s *txScope) doomPartial() {
	if s.parts.Load() > 0 {
		s.outlive()
	}
}

// outlive dooms s for work that was still under way when s was closed. Nothing of that work can be undone on its
// own, so it aborts the transaction: here when s is the root level, else when the nested one s is ends
// (closeNested).
func (s *txScope) outlive() {
	s.outlived.Store(true)
	s.fail(errOutlived, s.up == nil)
}

// Parts guards work in a transaction that is not over when the admission of its statement ends, in a
// transaction it does not end itself: an operation that sqlgen runs as several statements (a chunked
// statement, a Stream), and rows still to be read (a Seq, a single-row statement until it was scanned). A
// transaction whose InTx callback returns while such work is under way is rolled back, all of it also when the
// callback is a nested transaction's: it may hold only some of the statements, and what is left of the rows
// may say that the server already rolled the transaction back (MySQL deadlock met while sending them), after
// which a COMMIT succeeds and commits nothing. Unlike a statement or a run it is not waited for: what it has
// left to do is refused anyway, and it may be an iterator nobody advances any more. Used by generated code.
type Parts struct{ s *txScope }

// BeginParts guards work on tc, if it outlives the admission of its statement (outlives). It comes before that
// statement, and End after the last thing that can fail has been observed. With no transaction (a nil tc), or in
// one that already admits nothing, there is nothing to guard.
func BeginParts(tc *TxStmtCache, outlives bool) Parts {
	if tc == nil || !outlives {
		return Parts{}
	}
	tc.scope.parts.Add(1) // before the first statement is admitted: a close that misses this refuses that one
	if tc.scope.closed() {
		tc.scope.parts.Add(-1) // that statement will be refused: it must not doom what the callback did
		return Parts{}
	}
	return Parts{tc.scope}
}

// End ends the work, however it went.
func (p Parts) End() {
	if p.s == nil {
		return
	}
	if p.s.closed() {
		p.s.outlive() // before the count drops: close looks at the count, then at the failure
	}
	p.s.parts.Add(-1)
}

// closed reports whether s admits nothing more.
func (s *txScope) closed() bool { return s.gate.state.Load()&gateClosed != 0 }

// busy reports whether s has admitted work that has not left.
func (s *txScope) busy() bool { return s.gate.state.Load() >= gateWork }

// txScopes maps a transaction to its scope, so that views made separately on one *sql.Tx share it. The scope
// of a runtime.DB's InTx is a field of its Tx and enters only if the *sql.Tx is asked for (TxSQL).
var txScopes = struct {
	mu   sync.Mutex
	live map[*sql.Tx]*txScope // transactions with an open TxStmtCache
	// dead keeps the failure of a transaction whose views are all closed: a later view must not use it either.
	dead map[weak.Pointer[sql.Tx]]*TxFailedError
}{live: map[*sql.Tx]*txScope{}, dead: map[weak.Pointer[sql.Tx]]*TxFailedError{}}

// acquireScope returns the scope of tx, using fresh when tx has none yet.
func acquireScope(tx *sql.Tx, fresh *txScope) *txScope {
	txScopes.mu.Lock()
	defer txScopes.mu.Unlock()
	s := txScopes.live[tx]
	if s == nil {
		s = fresh
		if len(txScopes.dead) > 0 {
			s.failure.Store(txScopes.dead[weak.Make(tx)])
		}
		txScopes.live[tx] = s
	}
	s.refs++
	s.gate.state.And(^gateOrphaned) // in use again
	return s
}

// publishScope registers s as the scope of tx, a transaction that nothing else can have a scope of yet,
// holding one reference.
func publishScope(tx *sql.Tx, s *txScope) {
	txScopes.mu.Lock()
	defer txScopes.mu.Unlock()
	s.refs++
	txScopes.live[tx] = s
}

// retainScope takes a reference to s, the scope of tx, if it is registered, for the nested transaction about
// to open in it: views made meanwhile must find it. It reports whether it took one (releaseScope drops it).
func retainScope(tx *sql.Tx, s *txScope) bool {
	txScopes.mu.Lock()
	defer txScopes.mu.Unlock()
	if txScopes.live[tx] != s {
		return false
	}
	s.refs++
	return true
}

// releaseScope drops one reference to the registered scope s of tx.
func releaseScope(tx *sql.Tx, s *txScope) {
	txScopes.mu.Lock()
	defer txScopes.mu.Unlock()
	if s.refs--; s.refs > 0 {
		return
	}
	// Work still in the scope (a view closed under it) may yet find the transaction aborted: every view must
	// keep sharing the scope until it has left.
	if s.gate.state.Or(gateOrphaned) >= gateWork {
		return
	}
	dropScope(tx, s)
}

// collectScope drops the orphaned scope s of tx once its last unit of work has left, unless it is in use again.
func collectScope(tx *sql.Tx, s *txScope) {
	txScopes.mu.Lock()
	defer txScopes.mu.Unlock()
	if s.refs == 0 && !s.busy() && txScopes.live[tx] == s {
		dropScope(tx, s)
	}
}

// dropScope forgets s, the scope of tx that nothing refers to, keeping its failure. txScopes.mu is held.
func dropScope(tx *sql.Tx, s *txScope) {
	delete(txScopes.live, tx)
	if f := s.failure.Load(); f != nil {
		key := weak.Make(tx)
		if _, known := txScopes.dead[key]; !known {
			txScopes.dead[key] = f
			stdruntime.AddCleanup(tx, forgetDeadTx, key)
		}
	}
}

func forgetDeadTx(key weak.Pointer[sql.Tx]) {
	txScopes.mu.Lock()
	delete(txScopes.dead, key)
	txScopes.mu.Unlock()
}

// isExpired reports whether the handle on tc's level ended: the runtime.Tx over it, or the one it was nested
// from.
func (tc *TxStmtCache) isExpired() bool {
	return tc.expired.Load() || tc.owner != nil && tc.owner.expired.Load()
}

// refusal returns the error with which tc's transaction refuses further work, nil while it is usable.
func (tc *TxStmtCache) refusal() error {
	if tc == nil || tc.scope == nil {
		return nil
	}
	if tc.isExpired() {
		return errTxExpired
	}
	if f := tc.scope.failed(); f != nil {
		return f
	}
	return nil
}

// enter admits one unit of work (a pipeline run) into tc's level, whether or not it can only be rolled back:
// refused once the transaction's callback returned or the runtime.Tx expired, and while a nested transaction is
// open in the level. The unit ends with leave.
func (tc *TxStmtCache) enter() error {
	if tc.isExpired() {
		return errTxExpired
	}
	if tc.scope == nil || tc.scope.enter() {
		return nil
	}
	for s := tc.scope; s != nil; s = s.up {
		if s.closed() {
			return errTxExpired
		}
	}
	return errNestedOpen
}

// admit is enter for work that a transaction which can only be rolled back refuses too: a statement, a nested
// transaction.
func (tc *TxStmtCache) admit() error {
	if err := tc.enter(); err != nil {
		if f := tc.refusal(); f != nil {
			return f // more telling than which handle should have been used
		}
		return err
	}
	if err := tc.refusal(); err != nil {
		tc.leave()
		return err
	}
	return nil
}

// leave ends a unit of work that enter or admit let in.
func (tc *TxStmtCache) leave() {
	if tc.scope != nil {
		tc.scope.leave(tc.tx)
	}
}

// doomed returns the failure that made tc's level rollback-only, nil while there is none.
func (tc *TxStmtCache) doomed() error {
	if tc.scope != nil {
		if f := tc.scope.failed(); f != nil {
			return f
		}
	}
	return nil
}

// fail makes level s rollback-only, unless it is already. aborted: the whole transaction is (said of the root
// level only), which is also recorded over a failure that had only made it rollback-only.
func (s *txScope) fail(cause error, aborted bool) {
	f := &TxFailedError{Cause: cause, Aborted: aborted, nested: s.up != nil}
	if s.failure.CompareAndSwap(nil, f) || !aborted {
		return
	}
	if old := s.failure.Load(); !old.Aborted {
		f.Cause = fmt.Errorf("%w (the transaction could already only be rolled back: %w)", cause, old.Cause)
		s.failure.CompareAndSwap(old, f) // else another abort was recorded meanwhile
	}
}

// Observe records err, the outcome of a statement of engine run in tc's transaction, and returns it. When the
// error means that the transaction takes nothing more (damageOf), tc's scope refuses all further statements:
// the whole transaction, or the nested one alone where a rollback to its savepoint brings the transaction
// back. Generated code calls it where an error surfaces after the statement was sent (reading rows); tc may be
// nil.
func (tc *TxStmtCache) Observe(engine Engine, err error) error {
	if err != nil && tc != nil && tc.scope != nil {
		tc.scope.observe(tc.tx, engine, err)
	}
	return err
}

func (s *txScope) observe(tx *sql.Tx, engine Engine, err error) {
	r := s.root()
	if r.private {
		return
	}
	var off *offTxError
	offTx := errors.As(err, &off)
	if !isDatabaseError(err) {
		if offTx || !isContextError(err) {
			return
		}
		// SQLite rolls the whole transaction back when it interrupts a write, and the driver reports the
		// context's error: only SQLite can say. (The server drivers close the connection or keep the
		// transaction open, so a later statement cannot run outside it.)
		if engine == EngineSQLite && r.failure.Load() == nil && sqliteRolledBack(tx) {
			r.fail(err, true)
		}
		return
	}
	if IsRetryableTxError(err, false) || isRejectedUnexecuted(err) {
		r.remember(err)
	}
	if offTx || r.failure.Load() != nil {
		return
	}
	switch d := damageOf(tx, engine, err); {
	case d == transactionAborted, d == levelAborted && s == r:
		r.fail(err, true)
	case d == levelAborted:
		s.fail(err, false)
	}
}

// ObserveRow is Observe for err, the outcome of scanning row, the single row of a statement run under ctx. A
// statement whose query itself failed (row.Err: refused before it was sent, or answered with an error)
// returned no rows; the outcome of any other is one of reading them. Used by generated code.
func (tc *TxStmtCache) ObserveRow(ctx context.Context, engine Engine, row *sql.Row, err error) error {
	switch {
	case row.Err() != nil:
		return tc.Observe(engine, err)
	case err == nil:
		tc.observeScanned(ctx, engine)
		return nil
	}
	return tc.observeRead(engine, err)
}

// observeScanned deals with a single row that was scanned without an error from a statement run under ctx. If
// ctx has ended, database/sql may have closed the rows on its own between the scan and Row.Scan's own Close,
// which then reports success: what reading the rest of the result said is lost.
func (tc *TxStmtCache) observeScanned(ctx context.Context, engine Engine) {
	if err := ctx.Err(); err != nil && tc.managed() && mayRollBackBehindRows(engine) {
		tc.scope.fail(fmt.Errorf("sqlgen: the statement's context ended while its row was read, so whether the transaction survived the rest of the result is unknown: %w", err), false)
	}
}

// mayRollBackBehindRows reports whether engine (or one that is not named) may roll a transaction back while it
// sends rows and then accept its COMMIT; the PostgreSQL family and SQLite refuse that.
func mayRollBackBehindRows(engine Engine) bool {
	switch engine {
	case EnginePostgres, EngineCockroachDB, EngineSQLite:
		return false
	}
	return true
}

// observeRead is Observe for err, met while reading the rows a statement of engine returned. Unless the server
// sent it, database/sql may have closed the rows without a look at what reading the rest of them says (a row
// that cannot be scanned or that the driver cannot decode, the statement's context ending), and MySQL, MariaDB
// and TiDB can have rolled the whole transaction back while sending them: a transaction InTx manages then
// cannot be committed on the strength of a callback that carries on.
func (tc *TxStmtCache) observeRead(engine Engine, err error) error {
	_ = tc.Observe(engine, err) // first: it can tell that the database aborted the transaction
	if err != nil && tc.managed() && rowsUnread(engine, err) {
		tc.scope.fail(fmt.Errorf("sqlgen: reading a statement's rows failed, so whether the transaction survived the rest of the result is unknown: %w", err), false)
	}
	return err
}

// rowsUnread reports whether err, met while reading the rows of a statement of engine, leaves unknown what the
// rest of the result said, on an engine where that matters (mayRollBackBehindRows). Only a server's error says
// how the result ended; finding no row, or the transaction finished, leaves nothing to commit unseen.
func rowsUnread(engine Engine, err error) bool {
	if !mayRollBackBehindRows(engine) || errors.Is(err, sql.ErrNoRows) || errors.Is(err, sql.ErrTxDone) {
		return false
	}
	// database/sql's own complaints can wrap anything a Scanner returned.
	return strings.HasPrefix(err.Error(), "sql: ") || !isServerError(err)
}

// isServerError reports whether err carries the typed code of an error a database sent. Message texts are not
// enough: a driver's complaint about a row it cannot decode quotes the data.
func isServerError(err error) bool {
	return walkErrors(err, func(e error) bool {
		_, coded := serverCodeRefuses(e)
		return coded
	})
}

// offTxError is the failure of a database call made for a statement of a transaction on another connection of
// the pool (preparing it): the attempt's own, retried if transient, and no news about the transaction.
type offTxError struct{ err error }

func (e *offTxError) Error() string { return e.err.Error() }
func (e *offTxError) Unwrap() error { return e.err }

// offTx records err, the failure to prepare a statement for tc's transaction; tc may be nil.
func (tc *TxStmtCache) offTx(engine Engine, err error) error {
	if tc == nil {
		return err
	}
	return tc.Observe(engine, &offTxError{err})
}

// remember adds err to the scope's own errors, unless it is the latest one already.
func (s *txScope) remember(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n := len(s.own); n > 0 && sameError(s.own[n-1], err) {
		return
	}
	if len(s.own) == maxOwnErrors {
		s.own = append(s.own[:0], s.own[1:]...)
	}
	s.own = append(s.own, err)
}

func (s *txScope) ownErrors() []error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]error(nil), s.own...)
}

func sameError(a, b error) bool {
	t := reflect.TypeOf(a)
	return t == reflect.TypeOf(b) && t.Comparable() && a == b
}

// isDatabaseError reports whether err, returned by one of sqlgen's database calls, can be the database's: not
// an empty result, a use of a finished transaction, a canceled context (see observe), database/sql's own
// complaint about arguments and scan destinations (whose text quotes data) or one of the runtime's verdicts (a
// refusal, a failed assertion, an unresolved argument).
func isDatabaseError(err error) bool {
	if err == nil || errors.Is(err, sql.ErrNoRows) || errors.Is(err, sql.ErrTxDone) ||
		isContextError(err) || errors.Is(err, ErrInvalidArgument) ||
		errors.Is(err, ErrTxRollbackOnly) || errors.Is(err, ErrAssertionFailed) || errors.Is(err, ErrArgUnresolved) {
		return false
	}
	return !strings.HasPrefix(err.Error(), "sql: ")
}

func isContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// isConnectionError reports whether err means that the connection it was returned by is gone.
func isConnectionError(err error) bool {
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	// Drivers the runtime does not import, whose errors for this carry nothing but their exact text:
	// go-sql-driver/mysql's ErrInvalidConn and pgx's pgconn.ErrConnClosed.
	return walkErrors(err, func(e error) bool {
		return e.Error() == "invalid connection" || e.Error() == "conn closed"
	})
}

// damage is what a failed statement leaves of the transaction it ran in, whatever the level.
type damage uint8

const (
	statementUndone    damage = iota // the statement alone is gone: the level it ran in goes on
	levelAborted                     // the server takes nothing more until the transaction, or a savepoint, is rolled back
	transactionAborted               // nothing but a rollback of the whole transaction is left
)

// damageOf classifies err, a database's error of a statement of engine run on tx. The whole transaction is gone
// when the server rolled all of it back (so that later statements would run on their own), lost it or ends the
// session, or when
// rolling back to a savepoint would not do: PostgreSQL and YugabyteDB would let the transaction commit behind a
// serialization failure, and the same statement would fail again; CockroachDB cannot always return to a
// savepoint behind a canceled statement (query_canceled: a statement or transaction timeout, CANCEL QUERY).
func damageOf(tx *sql.Tx, engine Engine, err error) damage {
	if isConnectionError(err) {
		return transactionAborted
	}
	switch engine {
	case EngineSQLite:
		return abortedIf(sqliteRolledBack(tx))
	case EngineMySQL, EngineMariaDB:
		return abortedIf(mysqlAborted(tx, mysqlErrorNumber(err)))
	case EnginePostgres, EngineCockroachDB:
	default: // only a descriptor built by hand names no engine: nothing says what the transaction still holds
		return transactionAborted
	}
	state := sqlState(err)
	switch {
	case isTransactionRollback(err), endsSession(state), engine == EngineCockroachDB && state == "57014":
		return transactionAborted
	case state != "", // every error the server raises aborts the transaction block
		IsRetryableTxError(err, false): // a driver that only has the message
		return levelAborted
	}
	return statementUndone
}

// endsSession reports whether state is that of an error behind which PostgreSQL closes the connection: the
// backend was terminated or the server is shutting down (class 57P), or a transaction timeout.
func endsSession(state string) bool {
	return strings.HasPrefix(state, "57P") || state == "25P03" || state == "25P04"
}

func abortedIf(gone bool) damage {
	if gone {
		return transactionAborted
	}
	return statementUndone
}

// isTransactionRollback reports whether err is of PostgreSQL's class 40, "transaction rollback": serialization
// failures (CockroachDB's retry errors among them), deadlocks and statements of unknown completion.
func isTransactionRollback(err error) bool {
	if state := sqlState(err); state != "" {
		return strings.HasPrefix(state, "40")
	}
	msg := strings.ToLower(err.Error()) // a driver that only has the message
	for _, marker := range []string{"sqlstate 40", "deadlock detected", "could not serialize access", "restart transaction"} {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

// mysqlAborted: the MySQL-family errors after which InnoDB (or TiDB) has rolled back the whole transaction.
// Every other error undoes its statement only.
func mysqlAborted(tx *sql.Tx, number int) bool {
	switch number {
	case 1213, // deadlock
		1206,             // the lock table is full
		1614,             // XA branch rolled back: deadlock
		1020,             // MariaDB innodb_snapshot_isolation: record changed since last read
		9007, 8022, 8028: // TiDB: write conflict, retryable KV error, schema changed
		return true
	case 1205: // lock wait timeout: the statement, unless the server runs with innodb_rollback_on_timeout
		ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
		defer cancel()
		var whole string
		if err := tx.QueryRowContext(ctx, "SELECT @@innodb_rollback_on_timeout").Scan(&whole); err != nil {
			return true // cannot tell: assume the worst
		}
		return whole != "0" && !strings.EqualFold(whole, "OFF")
	}
	return false
}

const probeTimeout = 5 * time.Second

// sqliteRolledBack asks SQLite whether the failed statement took the transaction with it (SQLITE_FULL, IOERR,
// NOMEM, BUSY, INTERRUPT may, ON CONFLICT ROLLBACK and RAISE(ROLLBACK) do): BEGIN only succeeds outside a
// transaction. It leaves the connection as it found it.
func sqliteRolledBack(tx *sql.Tx) bool {
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	_, err := tx.ExecContext(ctx, "BEGIN")
	if err == nil {
		_, _ = tx.ExecContext(ctx, "ROLLBACK")
		return true
	}
	return !errors.Is(err, sql.ErrTxDone) && !strings.Contains(err.Error(), "within a transaction")
}

// walkErrors calls match on err and on everything it wraps until match returns true.
func walkErrors(err error, match func(error) bool) bool {
	if err == nil {
		return false
	}
	if match(err) {
		return true
	}
	switch w := err.(type) {
	case interface{ Unwrap() error }:
		return walkErrors(w.Unwrap(), match)
	case interface{ Unwrap() []error }:
		for _, e := range w.Unwrap() {
			if walkErrors(e, match) {
				return true
			}
		}
	}
	return false
}

func sqlState(err error) string {
	var st interface{ SQLState() string }
	if errors.As(err, &st) {
		return st.SQLState()
	}
	return ""
}

// driverField returns the integer field name of e when e is the type pkg.typ: the codes of a driver the
// runtime does not import. Only used on error paths.
func driverField(e error, pkg, typ, name string) (int, bool) {
	v := reflect.ValueOf(e)
	if v.Kind() != reflect.Pointer || v.IsNil() {
		return 0, false
	}
	v = v.Elem()
	if v.Kind() != reflect.Struct || v.Type().PkgPath() != pkg || v.Type().Name() != typ {
		return 0, false
	}
	f := v.FieldByName(name)
	if !f.IsValid() || !f.CanUint() {
		return 0, false
	}
	return int(f.Uint()), true
}

// typedMySQLNumber is the MySQL error number e itself carries, 0 when it has none.
func typedMySQLNumber(e error) int {
	if num, ok := e.(interface{ Number() uint16 }); ok {
		return int(num.Number())
	}
	n, _ := driverField(e, "github.com/go-sql-driver/mysql", "MySQLError", "Number")
	return n
}

// mysqlErrorNumber is the MySQL error number of an error a MySQL-family statement returned.
func mysqlErrorNumber(err error) (number int) {
	if walkErrors(err, func(e error) bool {
		if number = typedMySQLNumber(e); number == 0 {
			if cd, ok := e.(interface{ Code() int }); ok {
				number = cd.Code()
			}
		}
		return number != 0
	}) {
		return number
	}
	msg := err.Error()
	if i := strings.Index(msg, "Error "); i >= 0 {
		digits := msg[i+len("Error "):]
		if end := strings.IndexAny(digits, " :"); end > 0 {
			number, _ = strconv.Atoi(digits[:end])
		}
	}
	return number
}

// transientDatabaseCode reports whether err carries the typed code of a database driver for a transient
// failure. It is the only evidence accepted from an error sqlgen did not produce itself: message texts,
// connection errors and bare Code methods occur in errors that have nothing to do with the database.
func transientDatabaseCode(err error) bool {
	return walkErrors(err, func(e error) bool {
		if st, ok := e.(interface{ SQLState() string }); ok {
			switch st.SQLState() {
			case "40001", "40P01", "55P03":
				return true
			}
		}
		if retryableMySQLNumber(typedMySQLNumber(e)) {
			return true
		}
		cd, ok := e.(interface{ Code() int })
		if !ok || !isModernSQLite(e) {
			return false
		}
		low := cd.Code() & 0xFF
		return low == 5 || low == 6
	})
}

// isModernSQLite reports whether e is an error of modernc.org/sqlite.
func isModernSQLite(e error) bool {
	t := reflect.TypeOf(e)
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t.PkgPath() == "modernc.org/sqlite"
}

// retryableAttempt reports whether a transaction attempt that ended with err may be run again. Only the
// database can ask for that: err carries a driver's typed code of a transient failure, or reaches one of own,
// the errors the attempt's own begin, statements or commit returned, which IsRetryableTxError classifies,
// connection errors and message texts included. Everything else is the application's and is final.
func retryableAttempt(err error, duringCommit bool, own []error) bool {
	if err == nil || neverRetried(err) {
		return false
	}
	if transientDatabaseCode(err) {
		return true
	}
	for _, o := range own {
		if errors.Is(err, o) && (IsRetryableTxError(o, duringCommit) || isRejectedUnexecuted(o)) {
			return true
		}
	}
	return false
}

// managed reports whether sqlgen ends tc's level (InTx, a nested transaction).
func (tc *TxStmtCache) managed() bool { return tc != nil && tc.scope != nil && tc.scope.managed }

// pipelineFailed records a pipeline of tc's level that ended with err, nil when its run did not return. A
// failed pipeline has no results, so a level sqlgen ends must not keep what it did, or what came before it, on
// the strength of a caller that carries on. A transaction the caller began is theirs to commit.
func (tc *TxStmtCache) pipelineFailed(err error) {
	if !tc.managed() {
		return
	}
	if err == nil {
		err = errors.New("sqlgen: a pipeline run did not return")
	}
	tc.scope.fail(err, false)
}

// errOutlived dooms a transaction in which a nested transaction, or work that outlives its admission (Parts),
// was still under way when the callback around it returned: what was left to do is refused, and what was left
// to read may say that the server already rolled the transaction back, so it must not be committed.
var errOutlived = fmt.Errorf("sqlgen: a nested transaction, a multi-statement operation or the reading of a statement's rows was still under way when the transaction's callback returned: %w", sql.ErrTxDone)
