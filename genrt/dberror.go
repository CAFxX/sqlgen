package genrt

// What a database error says: the code a driver's error carries, and every decision taken from it (whether to
// run the transaction again, whether a failed COMMIT committed nothing, what is left of the transaction,
// whether a statement is stale). The runtime imports no driver: codes are read through the methods drivers
// have, and otherwise from the fields of their error types.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
)

// verdict is what the code of a database error says.
type verdict uint8

const (
	transient    verdict = 1 << iota // running the transaction again may not meet it
	notCommitted                     // answering a COMMIT, it proves that nothing was committed
	rollsBack                        // MySQL family: the server rolled the whole transaction back
	bareCode                         // read from a bare Code method, which errors of anything have
)

// mysqlVerdicts are the error numbers of MySQL, MariaDB and TiDB. Absent from the ones that prove a COMMIT did
// not happen, and therefore unknown: 1105 (TiDB's catch-all), 1180 "got error during COMMIT", 3100 (a
// replication hook failed, possibly after the commit), 1053 / 1317 / 1927 (shutdown, interrupted, killed). TiDB
// closes the connection when it does not know the result (pkg/server/conn.go, terror.ErrResultUndetermined),
// which is a transport error. Every error not marked rollsBack undoes its statement only (1205: see damageOf).
var mysqlVerdicts = map[int]verdict{
	1213: transient | notCommitted | rollsBack, // deadlock (Galera and group replication certification included)
	1205: transient | notCommitted,             // lock wait timeout
	1020: transient | notCommitted | rollsBack, // MariaDB innodb_snapshot_isolation: record changed since last read
	9007: transient | notCommitted | rollsBack, // TiDB: write conflict, "try again later"
	8022: transient | notCommitted | rollsBack, // TiDB: "KV error safe to retry", raised at commit
	1206: notCommitted | rollsBack,             // the lock table is full
	1614: notCommitted | rollsBack,             // XA branch rolled back: deadlock
	8028: notCommitted | rollsBack,             // TiDB: schema changed
	8004: notCommitted,                         // TiDB: transaction too large
	3101: notCommitted,                         // group replication: the plugin rolled the transaction back during COMMIT
	1290: notCommitted, 1792: notCommitted,     // read only
	// Constraints, which TiDB's optimistic transactions check at COMMIT.
	1062: notCommitted, 1451: notCommitted, 1452: notCommitted, 3819: notCommitted, 4025: notCommitted,
}

// stateVerdict is the verdict of an SQLSTATE of PostgreSQL (CockroachDB, YugabyteDB). Absent from the ones that
// prove a COMMIT did not happen, and therefore unknown: 40003 statement_completion_unknown, which CockroachDB
// reports for every ambiguous result (pkg/sql/pgwire/pgerror: ClientVisibleAmbiguousError); CockroachDB's XXA00
// (committed, but a schema change in it failed); class 08 (connection failures, as poolers report them); class
// 57 (the backend was terminated or the query canceled); class XX and 58 (internal and system errors, which
// YugabyteDB also uses for timed out calls).
func stateVerdict(state string) verdict {
	if len(state) != 5 {
		return 0
	}
	switch state {
	case "40001", "40P01", "55P03": // serialization failure, deadlock, lock_not_available
		return transient | notCommitted
	case "40000", "40002", // transaction rollback
		"25P02", "25006", // in a failed transaction, read only
		"0A000": // a deferred trigger doing something unsupported
		return notCommitted
	}
	switch state[:2] {
	case "21", "22", "23", "27", "09", "2F", "38", "39", "42", "44", "54", "P0":
		// cardinality, data, integrity (deferred constraints), triggered actions, routines, rules and
		// privileges, check options, program limits, PL/pgSQL RAISE: raised by what a COMMIT still runs
		// (deferred constraints and triggers), which aborts it
		return notCommitted
	}
	return 0
}

// sqliteVerdict is the verdict of an SQLite result code, extended or not. IOERR and the rest prove nothing.
func sqliteVerdict(code int) verdict {
	switch code & 0xFF {
	case 5, 6: // BUSY, LOCKED
		return transient | notCommitted
	case 8, 13, 19: // READONLY, FULL, CONSTRAINT (a deferred foreign key)
		return notCommitted
	}
	return 0
}

// codeVerdict is the verdict of the code e itself carries, without what it wraps; coded: it carries one.
func codeVerdict(e error) (v verdict, coded bool) {
	if n := typedMySQLNumber(e); n != 0 {
		return mysqlVerdicts[n], true
	}
	if st, ok := e.(interface{ SQLState() string }); ok && st.SQLState() != "" {
		return stateVerdict(st.SQLState()), true
	}
	cd, ok := e.(interface{ Code() int })
	if !ok || cd.Code() == 0 {
		return 0, false
	}
	if _, pkg := driverStruct(e); pkg == "modernc.org/sqlite" {
		return sqliteVerdict(cd.Code()), true
	}
	return bareVerdict(cd.Code()) | bareCode, true
}

// bareVerdict is the verdict of the Code of a driver the runtime does not know: a MySQL error number, or
// SQLITE_BUSY / SQLITE_LOCKED (extended ones included), which are below the 1000 where MySQL's numbers begin.
func bareVerdict(code int) verdict {
	if code < 1000 && sqliteVerdict(code)&transient != 0 {
		return transient | notCommitted
	}
	return mysqlVerdicts[code]
}

// driverStruct returns the struct behind e and the package that declares it; the zero Value if there is none.
func driverStruct(e any) (reflect.Value, string) {
	v := reflect.Indirect(reflect.ValueOf(e))
	if v.Kind() != reflect.Struct {
		return reflect.Value{}, ""
	}
	return v, v.Type().PkgPath()
}

// errorField returns the string field name of the driver error e (pgconn.PgError, pq.Error), "" when it has
// none.
func errorField(e any, name string) string {
	if v, _ := driverStruct(e); v.IsValid() {
		if f := v.FieldByName(name); f.Kind() == reflect.String {
			return f.String()
		}
	}
	return ""
}

// typedMySQLNumber is the MySQL error number e itself carries, 0 when it has none.
func typedMySQLNumber(e error) int {
	if num, ok := e.(interface{ Number() uint16 }); ok {
		return int(num.Number())
	}
	if v, pkg := driverStruct(e); pkg == "github.com/go-sql-driver/mysql" && v.Type().Name() == "MySQLError" {
		if f := v.FieldByName("Number"); f.CanUint() {
			return int(f.Uint())
		}
	}
	return 0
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

// sqlState is the first SQLSTATE err carries; ok: something in err has one to give.
func sqlState(err error) (state string, ok bool) {
	var st interface{ SQLState() string }
	if errors.As(err, &st) {
		return st.SQLState(), true
	}
	return "", false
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

// isServerError reports whether err carries the typed code of an error a database sent. Message texts are not
// enough: a driver's complaint about a row it cannot decode quotes the data.
func isServerError(err error) bool {
	return walkErrors(err, func(e error) bool {
		_, coded := codeVerdict(e)
		return coded
	})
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

// neverRetried: errors after which running the work again is wrong whatever else they carry.
func neverRetried(err error) bool {
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, ErrAssertionFailed) ||
		errors.Is(err, ErrCommittedResultUnreadable) ||
		errors.Is(err, ErrCommitOutcomeUnknown)
}

// IsRetryableTxError classifies err, which a database call returned: whether it is a transient deadlock, lock
// timeout, serialization failure or (before the commit) lost connection (go-sql-driver's ErrInvalidConn and pgx's
// ErrConnClosed included). Transport drops during Commit are never retried. It reads message texts and treats
// every net.Error as the database connection's, so it must not be given an application's error; InTx and
// PipelineTx apply it only to what their own calls returned.
func IsRetryableTxError(err error, duringCommit bool) bool {
	if err == nil || neverRetried(err) {
		return false
	}
	// Ahead of the COMMIT a lost connection takes the transaction with it and nothing of it is kept; a COMMIT may
	// have been processed before the connection broke.
	if isConnectionError(err) {
		return !duringCommit
	}

	// Structured codes first (errors.As walks wrapped errors, e.g. fmt.Errorf("...: %w", err)).
	if state, _ := sqlState(err); stateVerdict(state)&transient != 0 {
		return true
	}
	var cd interface{ Code() int }
	if errors.As(err, &cd) && bareVerdict(cd.Code())&transient != 0 {
		return true
	}
	if walkErrors(err, func(e error) bool { return mysqlVerdicts[typedMySQLNumber(e)]&transient != 0 }) {
		return true
	}

	// Drivers whose errors carry no code the runtime reads are recognised by their stable message text. Only unambiguous driver phrasing: a bare "40001" or "deadlock" would also match data values in
	// permanent errors (e.g. "Duplicate entry '40001' for key ...") and make RunTxWithRetry re-run a
	// transaction that can never succeed.
	msg := strings.ToLower(err.Error())
	return slices.ContainsFunc(transientErrorMarkers, func(marker string) bool { return strings.Contains(msg, marker) })
}

var transientErrorMarkers = []string{
	"sqlstate 40001", "sqlstate 40p01", "sqlstate 55p03", // PostgreSQL / CockroachDB
	"deadlock detected", "could not serialize access", "restart transaction", // PostgreSQL / CockroachDB
	"error 1213 (", "error 1205 (", // MySQL / MariaDB: deadlock, lock wait timeout
	"error 9007 (", "error 8022 (", "[try again later]", // TiDB: write conflict, KV error safe to retry
	"deadlock found when trying to get lock", "lock wait timeout exceeded",
	"record has changed since last read",                                             // MariaDB 11.6+ (innodb_snapshot_isolation): error 1020, "try restarting transaction"
	"sqlite_busy", "sqlite_locked", "database is locked", "database table is locked", // SQLite
}

// retryableOwn reports whether err, which one of sqlgen's own database calls returned, asks for the
// transaction to be run again.
func retryableOwn(err error, duringCommit bool) bool {
	return IsRetryableTxError(err, duringCommit) || isRejectedUnexecuted(err)
}

// retryableAttempt reports whether a transaction attempt that ended with err may be run again. Only the
// database can ask for that: err carries a driver's typed code of a transient failure, or reaches one of own,
// the errors the attempt's own begin, statements or commit returned (retryableOwn: connection errors, bare
// codes and message texts included, which occur in errors that have nothing to do with the database).
// Everything else is the application's and is final.
func retryableAttempt(err error, duringCommit bool, own []error) bool {
	if err == nil || neverRetried(err) {
		return false
	}
	if transientDatabaseCode(err) {
		return true
	}
	return slices.ContainsFunc(own, func(o error) bool { return errors.Is(err, o) && retryableOwn(o, duringCommit) })
}

// transientDatabaseCode reports whether err carries the typed code of a database driver for a transient
// failure.
func transientDatabaseCode(err error) bool {
	return walkErrors(err, func(e error) bool {
		v, _ := codeVerdict(e)
		return v&(transient|bareCode) == transient
	})
}

// commitRefused reports whether err proves that the COMMIT did not happen: no COMMIT was sent, or the server
// answered it with a code that means the transaction was rolled back. Anything else, an unknown code
// included, proves nothing.
func commitRefused(err error) bool {
	if errors.Is(err, sql.ErrTxDone) {
		return true // database/sql sent no COMMIT: the transaction had ended
	}
	var unsent interface{ SafeToRetry() bool } // pgconn: guaranteed to precede sending anything
	if errors.As(err, &unsent) && unsent.SafeToRetry() {
		return true
	}
	if isConnectionError(err) || isContextError(err) {
		return false
	}
	// Every code of the chain has to refuse: with several, nothing says which one answered the COMMIT.
	coded, refused := false, true
	walkErrors(err, func(e error) bool {
		if v, ok := codeVerdict(e); ok {
			coded, refused = true, refused && v&notCommitted != 0
		}
		return !refused
	})
	if coded {
		return refused
	}
	// No code at all: only errors that are, to the letter, ones a driver returns for a COMMIT that did not
	// happen. A text that merely mentions a conflict proves nothing.
	return walkErrors(err, func(e error) bool {
		switch e.Error() {
		case "commit unexpectedly resulted in rollback", // pgx.ErrTxCommitRollback
			"pq: Could not complete operation in a failed transaction", // pq.ErrInFailedTransaction
			"database is locked", "database table is locked": // mattn/go-sqlite3: SQLITE_BUSY, SQLITE_LOCKED
			return true
		}
		return false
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
	state, _ := sqlState(err)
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
	if state, _ := sqlState(err); state != "" {
		return strings.HasPrefix(state, "40")
	}
	msg := strings.ToLower(err.Error()) // a driver that only has the message
	return slices.ContainsFunc([]string{"sqlstate 40", "deadlock detected", "could not serialize access", "restart transaction"},
		func(marker string) bool { return strings.Contains(msg, marker) })
}

// mysqlAborted reports whether InnoDB (or TiDB) has rolled back the whole transaction behind the error number.
func mysqlAborted(tx *sql.Tx, number int) bool {
	if number != 1205 {
		return mysqlVerdicts[number]&rollsBack != 0
	}
	// A lock wait timeout undoes the statement, unless the server runs with innodb_rollback_on_timeout.
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	var whole string
	if err := tx.QueryRowContext(ctx, "SELECT @@innodb_rollback_on_timeout").Scan(&whole); err != nil {
		return true // cannot tell: assume the worst
	}
	return whole != "0" && !strings.EqualFold(whole, "OFF")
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

// staleRoutines names, per SQLSTATE of a stale statement (stale.go), the PostgreSQL routines that raise it
// while looking a statement or its plan up, before anything of it runs.
var staleRoutines = map[string][]string{
	"0A000": {"RevalidateCachedQuery"},                       // the plan cache: the result type changed
	"26000": {"FetchPreparedStatement", "exec_bind_message"}, // the prepared statement is gone
}

// staleStatement classifies err. stale: it looks like the complaint about a stale statement (the SQLSTATE,
// and for 0A000, which covers many things, the plan cache's own), so that the statement is not to be used
// again. unexecuted: it also proves that the server rejected the statement before running it, which takes
// the routine that raised it. The code and message alone do not: a procedure that committed some work may
// raise them (CockroachDB reports nothing that tells the two apart). An error raised inside a function (it
// has a context) is neither: the statement did start.
func staleStatement(err error) (stale, unexecuted bool) {
	var st interface{ SQLState() string }
	if !errors.As(err, &st) {
		return false, false
	}
	state := st.SQLState()
	routines, ok := staleRoutines[state]
	if !ok || errorField(st, "Where") != "" {
		return false, false
	}
	unexecuted = slices.Contains(routines, errorField(st, "Routine")) // unlike the message, never translated
	stale = unexecuted || state == "26000" || strings.Contains(err.Error(), "cached plan must not change result type")
	return stale, unexecuted
}

// isRejectedUnexecuted reports whether err proves that a stale statement was rejected before running.
func isRejectedUnexecuted(err error) bool {
	_, unexecuted := staleStatement(err)
	return unexecuted
}
