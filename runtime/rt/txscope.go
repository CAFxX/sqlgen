package rt

// A transaction scope is the state shared by everything sqlgen runs on one *sql.Tx: the *Queries of an InTx
// callback, the WithTx views of every generated package, their pipelines and the InTx / PipelineTx scopes
// joined to it. It remembers that the transaction can only be rolled back, either because the server aborted
// it or because a joined scope failed, and which errors sqlgen's own statements returned, so that a retry is
// only ever asked for by the database.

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
	// ErrTxAborted is matched (errors.Is) by the *TxFailedError of a transaction the database aborted: an error
	// after which the server has rolled it back (MySQL deadlock) or refuses to go on (any PostgreSQL error).
	ErrTxAborted = errors.New("sqlgen: the database aborted the transaction")
)

// TxFailedError is the error of a transaction that can only be rolled back: every sqlgen statement refused in
// it returns it, and so does the InTx that would otherwise have committed. It unwraps to the first cause, so
// errors.Is and errors.As reach it.
type TxFailedError struct {
	Cause   error // the first error that doomed the transaction
	Aborted bool  // the database aborted it; false: a pipeline or a joined InTx / PipelineTx in it failed
}

func (e *TxFailedError) Error() string {
	why := "a pipeline or a joined scope in it failed"
	if e.Aborted {
		why = "the database aborted it"
	}
	return "sqlgen: the transaction can only be rolled back, " + why + ": " + e.Cause.Error()
}

// Unwrap returns the first cause.
func (e *TxFailedError) Unwrap() error { return e.Cause }

// Is matches ErrTxRollbackOnly, and ErrTxAborted when the database aborted the transaction.
func (e *TxFailedError) Is(target error) bool {
	return target == ErrTxRollbackOnly || (e.Aborted && target == ErrTxAborted)
}

// maxOwnErrors bounds the errors a scope remembers for retry classification; a callback that swallows more
// transient errors than this and then returns one of the oldest is not retried.
const maxOwnErrors = 8

type txScope struct {
	failure atomic.Pointer[TxFailedError]
	refs    int  // registered TxStmtCaches; guarded by txScopes.mu
	private bool // the runtime's own transaction around one pipeline: any error rolls it back at once
	managed bool // InTx began the transaction and commits it: a failed pipeline dooms it (set before use)
	expires bool // the TxStmtCache that InTx made for a runtime.Tx refuses all work once InTx ended

	gate  gate         // admits statements, pipeline runs and joined scopes into this level of the transaction
	parts atomic.Int32 // work under way that outlives its admission (Parts)

	mu  sync.Mutex
	own []error // transient errors sqlgen's statements returned in this transaction, oldest first
}

// gate admits work into one level of a transaction and lets the level be closed: from then on it admits
// nothing, and whoever closed it waits for the work it had admitted before it looks at what that work did.
// state counts the admitted work in units of gateWork, above the two flags.
type gate struct {
	state   atomic.Int64
	drained atomic.Pointer[chan struct{}] // made by a close that has to wait
}

const (
	gateClosed   int64 = 1 << iota // nothing more is admitted
	gateOrphaned                   // the registry let go of the scope while work was in it: the last to leave collects it
	gateWork                       // one admitted unit of work
)

// enter admits one unit of work, unless s is closed. An admitted unit ends with leave.
func (s *txScope) enter() bool {
	for {
		n := s.gate.state.Load()
		if n&gateClosed != 0 {
			return false
		}
		if s.gate.state.CompareAndSwap(n, n+gateWork) {
			return true
		}
	}
}

// leave ends a unit of work enter admitted to s, the scope of tx.
func (s *txScope) leave(tx *sql.Tx) {
	if n := s.gate.state.Add(-gateWork); n != 0 && n < gateWork {
		s.idle(tx, n)
	}
}

// idle is leave of the last unit of a scope that is closed or orphaned (flags).
func (s *txScope) idle(tx *sql.Tx, flags int64) {
	if flags&gateClosed != 0 {
		if ch := s.gate.drained.Load(); ch != nil {
			*ch <- struct{}{} // never blocks: a closed scope empties once, and the channel holds one
		}
	}
	if flags&gateOrphaned != 0 {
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
		s.fail(errOutlived, false)
	}
}

// Parts guards work in a transaction that is not over when the admission of its statement ends, in a
// transaction it does not end itself: an operation that sqlgen runs as several statements (a chunked
// statement, a Stream), and rows still to be read (a Seq, a single-row statement until it was scanned). A
// transaction whose InTx callback returns while such work is under way is rolled back: it may hold only some of
// the statements, and what is left of the rows may say that the server already rolled it back (MySQL deadlock
// met while sending them), after which a COMMIT succeeds and commits nothing. Unlike a statement or a run it
// is not waited for: what it has left to do is refused anyway, and it may be an iterator nobody advances any
// more. Used by generated code.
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
		p.s.fail(errOutlived, false) // before the count drops: close looks at the count, then at the failure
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

// refusal returns the error with which tc's transaction refuses further work, nil while it is usable.
func (tc *TxStmtCache) refusal() error {
	if tc == nil || tc.scope == nil {
		return nil
	}
	if tc.expired.Load() {
		return errTxExpired
	}
	if f := tc.scope.failure.Load(); f != nil {
		return f
	}
	return nil
}

// enter admits one unit of work (a pipeline run) into tc's transaction, whether or not it can only be rolled
// back: refused once the transaction's callback returned or the runtime.Tx expired. The unit ends with leave.
func (tc *TxStmtCache) enter() error {
	if tc.expired.Load() || tc.scope != nil && !tc.scope.enter() {
		return errTxExpired
	}
	return nil
}

// admit is enter for work that a transaction which can only be rolled back refuses too: a statement, a joined
// scope.
func (tc *TxStmtCache) admit() error {
	if err := tc.enter(); err != nil {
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

// doomed returns the failure that made tc's transaction rollback-only, nil while there is none.
func (tc *TxStmtCache) doomed() error {
	if tc.scope != nil {
		if f := tc.scope.failure.Load(); f != nil {
			return f
		}
	}
	return nil
}

func (s *txScope) fail(cause error, aborted bool) {
	s.failure.CompareAndSwap(nil, &TxFailedError{Cause: cause, Aborted: aborted})
}

// Observe records err, the outcome of a statement of engine run in tc's transaction, and returns it. When the
// error means that the server aborted the transaction, tc's scope refuses all further statements. Generated
// code calls it where an error surfaces after the statement was sent (reading rows); tc may be nil.
func (tc *TxStmtCache) Observe(engine Engine, err error) error {
	if err != nil && tc != nil && tc.scope != nil {
		tc.scope.observe(tc.tx, engine, err)
	}
	return err
}

func (s *txScope) observe(tx *sql.Tx, engine Engine, err error) {
	if s.private {
		return
	}
	var off *offTxError
	offTx := errors.As(err, &off)
	if !isDatabaseError(err) {
		// SQLite rolls the whole transaction back when it interrupts a write, and the driver reports the
		// context's error: only SQLite can say. (The server drivers close the connection or keep the failed
		// transaction open, so a later statement cannot run outside it.)
		if engine == EngineSQLite && !offTx && isContextError(err) && s.failure.Load() == nil && sqliteRolledBack(tx) {
			s.fail(err, true)
		}
		return
	}
	if IsRetryableTxError(err, false) || isRejectedUnexecuted(err) {
		s.remember(err)
	}
	if !offTx && s.failure.Load() == nil && serverAbortedTx(tx, engine, err) {
		s.fail(err, true)
	}
}

// ObserveRow is Observe for err, the outcome of scanning row, the single row of a statement. A statement whose
// query itself failed (row.Err: refused before it was sent, or answered with an error) returned no rows; the
// outcome of any other is one of reading them. Used by generated code.
func (tc *TxStmtCache) ObserveRow(engine Engine, row *sql.Row, err error) error {
	if row.Err() != nil {
		return tc.Observe(engine, err)
	}
	return tc.observeRead(engine, err)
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
// rest of the result said, on an engine that may have rolled the transaction back there and still accept its
// COMMIT (the PostgreSQL family and SQLite refuse it). Only a server's error says how the result ended;
// finding no row, or the transaction finished, leaves nothing to commit unseen.
func rowsUnread(engine Engine, err error) bool {
	switch engine {
	case EnginePostgres, EngineCockroachDB, EngineSQLite:
		return false
	}
	if errors.Is(err, sql.ErrNoRows) || errors.Is(err, sql.ErrTxDone) {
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
// an empty result, a use of a finished transaction, a canceled context (see observe), database/sql's own complaint about arguments and scan destinations (whose text quotes
// data) or one of the runtime's verdicts (a refusal, a failed assertion, an unresolved argument).
func isDatabaseError(err error) bool {
	if err == nil || errors.Is(err, sql.ErrNoRows) || errors.Is(err, sql.ErrTxDone) ||
		isContextError(err) ||
		errors.Is(err, ErrTxRollbackOnly) || errors.Is(err, ErrAssertionFailed) || errors.Is(err, ErrArgUnresolved) {
		return false
	}
	return !strings.HasPrefix(err.Error(), "sql: ")
}

func isContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func isConnectionError(err error) bool {
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

// serverAbortedTx reports whether err means that the transaction tx is gone: rolled back by the server (so
// that later statements would run on their own), refusing further statements, or lost with its connection.
// Errors that only undo their statement report false.
func serverAbortedTx(tx *sql.Tx, engine Engine, err error) bool {
	if isConnectionError(err) {
		return true
	}
	switch engine {
	case EngineSQLite:
		return sqliteRolledBack(tx)
	case EngineMySQL, EngineMariaDB:
		return mysqlAborted(tx, mysqlErrorNumber(err))
	}
	// PostgreSQL and CockroachDB: every error the server raises aborts the transaction block.
	if sqlState(err) != "" {
		return true
	}
	if engine == EnginePostgres || engine == EngineCockroachDB {
		return IsRetryableTxError(err, false) // a driver that only has the message
	}
	return mysqlAborted(tx, mysqlErrorNumber(err)) // a descriptor without an engine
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

// managed reports whether sqlgen ends tc's transaction (InTx).
func (tc *TxStmtCache) managed() bool { return tc != nil && tc.scope != nil && tc.scope.managed }

// pipelineFailed records a pipeline of tc's transaction that ended with err, nil when its run did not return.
// A failed pipeline has no results, so a transaction InTx manages must not commit what it did, or what came
// before it, on the strength of a caller that carries on. A transaction the caller began is theirs to commit.
func (tc *TxStmtCache) pipelineFailed(err error) {
	if tc == nil || tc.scope == nil || !tc.scope.managed {
		return
	}
	if err == nil {
		err = errors.New("sqlgen: a pipeline run did not return")
	}
	tc.scope.fail(err, false)
}

// errOutlived dooms a transaction in which a joined scope, or work that outlives its admission (Parts), was
// still under way when the transaction's callback returned: what was left to do is refused, and what was left
// to read may say that the server already rolled the transaction back, so it must not be committed.
var errOutlived = fmt.Errorf("sqlgen: a joined transaction scope, a multi-statement operation or the reading of a statement's rows was still under way when the transaction's callback returned: %w", sql.ErrTxDone)

// runJoined runs fn as a scope that joins tc's transaction. A failure (an error or a panic) makes the whole
// transaction rollback-only: the scope has no savepoint, so its partial writes cannot be undone on their own.
// The transaction waits for it before it ends. whole says that fn's work is one pipeline run, which still
// runs in full when the transaction's callback has returned meanwhile; otherwise that dooms the transaction.
func (tc *TxStmtCache) runJoined(whole bool, fn func() error) (err error) {
	if err := tc.admit(); err != nil {
		return err
	}
	defer tc.leave() // after the failure below is recorded
	returned := false
	defer func() {
		if returned {
			return
		}
		r := recover()
		if r == nil { // runtime.Goexit
			tc.scope.fail(errors.New("sqlgen: a joined transaction scope did not return"), false)
			return
		}
		cause, ok := r.(error)
		if ok {
			cause = fmt.Errorf("sqlgen: a joined transaction scope panicked: %w", cause)
		} else {
			cause = fmt.Errorf("sqlgen: a joined transaction scope panicked: %v", r)
		}
		tc.scope.fail(cause, false)
		panic(r)
	}()
	err = fn()
	returned = true
	if err != nil {
		tc.scope.fail(err, false)
		return err
	}
	if !whole && tc.scope.closed() {
		tc.scope.fail(errOutlived, false)
	}
	return tc.doomed() // fn swallowed what doomed the transaction
}
