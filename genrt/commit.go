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
