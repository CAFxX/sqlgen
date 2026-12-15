package pgxwire

// A transaction database/sql begins on a connection (db.BeginTx, sqlgen's InTx) sends no BEGIN of its own: the BEGIN
// rides in the write of the first statement sent in the transaction, ahead of it, so that it costs no round trip.
// What rides is a pipeline's batch (exec) or a statement of sqlgen's run in-band (start); anything else that sends
// (the application's SQL, a statement it prepared, a statement pgx runs for sqlgen) sends the BEGIN on its own first,
// as pgx would have at BeginTx (sendBegin). A transaction that sends nothing costs nothing: its COMMIT or ROLLBACK is
// not sent either.
//
// The invariants:
//   - Nothing runs in the transaction outside it: every path that sends a statement while the BEGIN is pending sends
//     the BEGIN first, in the same write or a turn ahead.
//   - A BEGIN that failed (the server refused it, or its answer was lost) leaves the transaction without a BEGIN on the
//     server: every later statement of it fails with that error before anything is sent, and its COMMIT fails (with
//     pgx.ErrTxCommitRollback: nothing was committed). Only a failure before anything was sent (pgconn.SafeToRetry: a
//     context that had ended, a connection found closed) leaves the BEGIN pending.
//   - The transaction ends (Commit, Rollback) with the connection outside any transaction of database/sql's, so that
//     the next one starts afresh; a connection handed out again while one is open is discarded (ResetSession).
//
// What changes for the caller, against a BEGIN sent at BeginTx: a failure of the BEGIN, and a connection that died
// between database/sql handing it out and the first statement, surface at the first statement, as its error
// (driver.ErrBadConn when nothing was sent), instead of at BeginTx, where database/sql would have taken another
// connection without the caller seeing it. The isolation level and read-only mode go in the BEGIN, as before.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// txState is the transaction database/sql began on the connection (BeginTx), until it ends.
type txState struct {
	open   bool            // begun by BeginTx, not ended yet
	ctx    context.Context // BeginTx's: its COMMIT and ROLLBACK run under it, as with pgx's stdlib driver
	begin  string          // the BEGIN still to send, ahead of the transaction's first statement; "" once sent
	failed error           // the BEGIN that was sent failed: the transaction never began on the server
}

// errBeginFailed wraps the failure of a BEGIN in the errors of the statements behind it.
var errBeginFailed = errors.New("pgxwire: the transaction did not begin: its BEGIN failed")

// BeginTx begins a transaction without sending anything: its BEGIN rides with the first statement sent in it. Options
// pgx's stdlib driver refuses are refused here, before anything is sent; the transaction under way before, if any, has
// ended.
func (c *conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if c.Conn.Conn().IsClosed() {
		return nil, driver.ErrBadConn
	}
	if c.tx.open {
		return nil, errors.New("pgxwire: BeginTx on a connection whose transaction has not ended")
	}
	begin, err := beginSQL(&sql.TxOptions{Isolation: sql.IsolationLevel(opts.Isolation), ReadOnly: opts.ReadOnly})
	if err != nil {
		return nil, err
	}
	c.settings.at('I')
	c.tx = txState{open: true, ctx: ctx, begin: begin}
	return lazyTx{c}, nil
}

// pendingBegin returns the BEGIN still to send ahead of the next statement ("" when there is none), or the failure of
// the BEGIN sent already, which fails every statement of the transaction.
func (c *conn) pendingBegin() (string, error) {
	if c.tx.failed != nil {
		return "", fmt.Errorf("%w: %w", errBeginFailed, c.tx.failed)
	}
	return c.tx.begin, nil
}

// beginSent records the outcome of sending begin, the transaction's BEGIN, ahead of a statement: confirmed when the
// server answered it without an error, otherwise err is why it was not. Nothing is recorded for an empty begin (none
// rode), so that it can be called on every path out of a send.
func (c *conn) beginSent(begin string, confirmed bool, err error) {
	switch {
	case begin == "" || c.tx.begin != begin:
	case confirmed:
		c.tx.begin = ""
	case err != nil && pgconn.SafeToRetry(err): // nothing was sent: the BEGIN is still to be
	case err == nil:
		c.tx.begin, c.tx.failed = "", errors.New("pgxwire: the server did not answer the BEGIN")
	default:
		// A server error, or one of the connection, which closed it. An error of neither kind (an answer out of
		// protocol) leaves unknown whether the BEGIN ran: the transaction sends nothing more, and the connection,
		// whose status then is not idle, is discarded by ResetSession before it is handed out again.
		c.tx.begin, c.tx.failed = "", err
	}
}

// sendBegin sends the transaction's pending BEGIN on its own, ahead of a statement that cannot carry it (one pgx runs):
// one turn, as pgx's BeginTx takes. It returns the error the statement is to fail with.
func (c *conn) sendBegin(ctx context.Context) error {
	begin, err := c.pendingBegin()
	if err != nil || begin == "" {
		return err
	}
	_, err = c.Conn.Conn().Exec(ctx, begin)
	c.beginSent(begin, err == nil, err)
	if err != nil {
		return c.failed(err)
	}
	return nil
}

// lazyTx is a transaction BeginTx began.
type lazyTx struct{ c *conn }

func (t lazyTx) Commit() error   { return t.c.endTx(true) }
func (t lazyTx) Rollback() error { return t.c.endTx(false) }

// endTx ends the transaction: with a COMMIT when commit is set, else a ROLLBACK, sent only when its BEGIN was. Their
// errors are pgx's: a COMMIT the server answered with ROLLBACK is pgx.ErrTxCommitRollback, and a failure leaves the
// connection closed where pgx closes it.
func (c *conn) endTx(commit bool) error {
	t := c.tx
	c.tx = txState{}
	if !t.open {
		return errors.New("pgxwire: the transaction has ended already")
	}
	switch {
	case t.failed != nil:
		if commit {
			// %v: the BEGIN's error is not the COMMIT's, whose outcome is known (nothing was committed)
			return fmt.Errorf("pgxwire: nothing to commit, the transaction's BEGIN failed (%v): %w", t.failed, pgx.ErrTxCommitRollback)
		}
		return nil
	case t.begin != "":
		return nil // nothing was sent in the transaction: there is nothing to end
	}
	pc := c.Conn.Conn()
	if commit {
		tag, err := pc.Exec(t.ctx, "commit")
		if err != nil {
			if pc.PgConn().TxStatus() != 'I' {
				closeNow(pc.PgConn())
			}
			return err
		}
		if tag.String() == "ROLLBACK" {
			return pgx.ErrTxCommitRollback
		}
		return nil
	}
	if _, err := pc.Exec(t.ctx, "rollback"); err != nil {
		closeNow(pc.PgConn()) // a failed ROLLBACK leaves the connection in an unknown state
		return err
	}
	return nil
}

// closeNow closes pg at once, without waiting for the server, as pgx does with a connection it gives up on.
func closeNow(pg *pgconn.PgConn) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = pg.Close(ctx)
}

// txStatus is the transaction status the statements of the connection run under: the server's, or 'T' while the
// BEGIN of a transaction database/sql began is still to be sent.
func (c *conn) txStatus() byte {
	if c.tx.begin != "" {
		return 'T'
	}
	return c.Conn.Conn().PgConn().TxStatus()
}
