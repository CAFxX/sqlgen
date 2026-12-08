package genrt

// What a failed COMMIT says about the transaction. The rule: unknown unless there is positive proof that
// nothing was committed. An unknown outcome is marked with ErrCommitOutcomeUnknown and never retried.

import (
	"context"
	"database/sql"
	"errors"
)

// ErrCommitOutcomeUnknown is matched (errors.Is) by the error of a COMMIT that may or may not have happened:
// the connection broke, the context ended while the commit was under way, or the server answered with an error
// that does not prove a rollback. The error unwraps to its cause. It is never retried.
var ErrCommitOutcomeUnknown = errors.New("sqlgen: commit outcome unknown: the transaction may or may not have been committed")

// commitUnknownError marks cause, the failure of a COMMIT, as one that leaves the outcome unknown.
type commitUnknownError struct{ cause error }

func (e *commitUnknownError) Error() string {
	return ErrCommitOutcomeUnknown.Error() + ": " + e.cause.Error()
}

func (e *commitUnknownError) Unwrap() error { return e.cause }

func (e *commitUnknownError) Is(target error) bool { return target == ErrCommitOutcomeUnknown }

// commitFailure returns err, the failure of a COMMIT (or of a batch whose COMMIT may have reached the
// server), marked with ErrCommitOutcomeUnknown unless it proves that nothing was committed.
func commitFailure(err error) error {
	if err == nil || errors.Is(err, ErrCommitOutcomeUnknown) || commitRefused(err) {
		return err // marked already: a driver that knows more than the error's code does
	}
	return &commitUnknownError{err}
}

// CommitTx commits tx, a transaction begun with ctx that sqlgen owns; its error is the one commitFailure
// returns. A context that already ended commits nothing: tx is rolled back and the context's error returned.
// Used by generated code (the implicit transaction of a chunked statement).
func CommitTx(ctx context.Context, tx *sql.Tx) error {
	if err := ctx.Err(); err != nil {
		_ = tx.Rollback()
		return err
	}
	return commitFailure(tx.Commit())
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
		if r, ok := serverCodeRefuses(e); ok {
			coded, refused = true, refused && r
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

// serverCodeRefuses reports whether e itself carries a code of the database (coded) and, if it does, whether
// that code proves that the transaction was not committed.
func serverCodeRefuses(e error) (refused, coded bool) {
	if n := typedMySQLNumber(e); n != 0 {
		return mysqlRefusesCommit(n), true
	}
	if st, ok := e.(interface{ SQLState() string }); ok {
		if state := st.SQLState(); state != "" {
			return sqlStateRefusesCommit(state), true
		}
	}
	if cd, ok := e.(interface{ Code() int }); ok && cd.Code() != 0 {
		n := cd.Code()
		if isModernSQLite(e) {
			return sqliteRefusesCommit(n), true
		}
		// Another driver's code: a MySQL error number, or SQLITE_BUSY / SQLITE_LOCKED (extended ones included).
		return mysqlRefusesCommit(n) || n < 1000 && (n&0xFF == 5 || n&0xFF == 6), true
	}
	return false, false
}

// sqlStateRefusesCommit: the SQLSTATEs that, answering a COMMIT, mean PostgreSQL (CockroachDB, YugabyteDB)
// rolled the transaction back. Absent, and therefore unknown: 40003 statement_completion_unknown, which
// CockroachDB reports for every ambiguous result (pkg/sql/pgwire/pgerror: ClientVisibleAmbiguousError);
// CockroachDB's XXA00 (committed, but a schema change in it failed); class 08 (connection failures, as
// poolers report them); class 57 (the backend was terminated or the query canceled); class XX and 58
// (internal and system errors, which YugabyteDB also uses for timed out calls).
func sqlStateRefusesCommit(state string) bool {
	if len(state) != 5 {
		return false
	}
	switch state {
	case "40000", "40001", "40002", "40P01", // transaction rollback, but not 40003
		"55P03",          // lock_not_available
		"25P02", "25006", // in a failed transaction, read only
		"0A000": // a deferred trigger doing something unsupported
		return true
	}
	switch state[:2] {
	case "21", "22", "23", "27", "09", "2F", "38", "39", "42", "44", "54", "P0":
		// cardinality, data, integrity (deferred constraints), triggered actions, routines, rules and
		// privileges, check options, program limits, PL/pgSQL RAISE: raised by what a COMMIT still runs
		// (deferred constraints and triggers), which aborts it
		return true
	}
	return false
}

// mysqlRefusesCommit: the error numbers of MySQL, MariaDB and TiDB that, answering a COMMIT, mean the
// transaction was not committed. Absent, and therefore unknown: 1105 (TiDB's catch-all), 1180 "got error
// during COMMIT", 3100 (a replication hook failed, possibly after the commit), 1053 / 1317 / 1927 (shutdown,
// interrupted, killed). TiDB closes the connection when it does not know the result (pkg/server/conn.go,
// terror.ErrResultUndetermined), which is a transport error.
func mysqlRefusesCommit(n int) bool {
	if retryableMySQLNumber(n) {
		return true // deadlock (Galera and group replication certification included), lock timeouts, TiDB conflicts
	}
	switch n {
	case 1062, 1451, 1452, 3819, 4025, // constraints, which TiDB's optimistic transactions check at COMMIT
		1206, 1614, // lock table full, XA rolled back
		1290, 1792, // read only
		3101,       // group replication: the plugin rolled the transaction back during COMMIT
		8004, 8028: // TiDB: transaction too large, schema changed
		return true
	}
	return false
}

// sqliteRefusesCommit: BUSY, LOCKED, FULL, READONLY and CONSTRAINT (a deferred foreign key). IOERR and the
// rest are unknown.
func sqliteRefusesCommit(code int) bool {
	switch code & 0xFF {
	case 5, 6, 8, 13, 19:
		return true
	}
	return false
}
