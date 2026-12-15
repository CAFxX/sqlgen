package pgxwire

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/CAFxX/sqlgen/genrt"
)

// The states of a transaction BeginTx began (tx.go) that refuse a call before anything is sent: a BEGIN that failed,
// a BEGIN still to be sent where a transaction of the batch's own is asked for, a connection found closed, a
// transaction not ended where database/sql hands the connection out again. The stand-in server records nothing but
// the connection's end.
func TestTransactionStatesSendNothing(t *testing.T) {
	t.Parallel()
	cause := errors.New("the BEGIN's failure")
	ops := []genrt.PipelineOp{write("UPDATE t SET v = v + $1 WHERE id = $2", int64(5), int64(7))}
	var failures []string
	check := func(what string, ok bool, err error) {
		if !ok {
			failures = append(failures, what+": "+errString(err))
		}
	}
	recorded := captureBatch(t, idleServer, 1, func(ctx context.Context, c *conn) error {
		failed := func() { c.tx = txState{open: true, ctx: ctx, failed: cause} }
		refused := func(err error) bool { return errors.Is(err, errBeginFailed) && errors.Is(err, cause) }

		failed()
		err := c.ExecPipeline(ctx, ops)
		check("a batch behind a failed BEGIN", refused(err), err)
		_, err = c.ExecContext(ctx, "UPDATE t SET v = 1", nil)
		check("the application's statement behind a failed BEGIN", refused(err), err)
		_, err = c.QueryContext(ctx, "SELECT 1", nil)
		check("the application's query behind a failed BEGIN", refused(err), err)
		err = inBand("UPDATE t SET v = v + $1 WHERE id = $2", int64(5), int64(7))(ctx, c)
		check("a statement of sqlgen's behind a failed BEGIN", refused(err), err)
		_, err = c.BeginTx(ctx, driver.TxOptions{})
		check("BeginTx while a transaction is open", err != nil, err)
		err = lazyTx{c}.Commit()
		check("the COMMIT behind a failed BEGIN", errors.Is(err, pgx.ErrTxCommitRollback) && c.tx == txState{}, err)
		err = lazyTx{c}.Rollback()
		check("ending an ended transaction", err != nil, err)
		failed()
		err = lazyTx{c}.Rollback()
		check("the ROLLBACK behind a failed BEGIN", err == nil && c.tx == txState{}, err)

		if _, err := c.BeginTx(ctx, driver.TxOptions{}); err != nil {
			return err
		}
		err = c.ExecTxPipeline(ctx, nil, ops)
		check("a transaction of the batch's own inside the caller's",
			err != nil && strings.Contains(err.Error(), "already in a transaction") && c.tx.begin == "BEGIN", err)
		err = c.ResetSession(ctx)
		check("a connection handed out again inside a transaction",
			errors.Is(err, driver.ErrBadConn) && c.tx == txState{}, err)

		c.tx = txState{open: true, ctx: ctx, begin: "BEGIN"}
		c.beginSent("BEGIN", false, nil)
		check("a BEGIN without an answer", c.tx.failed != nil && c.tx.begin == "", c.tx.failed)

		c.tx = txState{}
		if _, err := c.BeginTx(ctx, driver.TxOptions{}); err != nil {
			return err
		}
		closeNow(c.Conn.Conn().PgConn())
		_, err = c.ExecContext(ctx, "UPDATE t SET v = 1", nil)
		check("a BEGIN on a closed connection", errors.Is(err, driver.ErrBadConn) && c.tx.begin == "BEGIN", err)
		err = lazyTx{c}.Rollback()
		check("the ROLLBACK of a transaction that sent nothing", err == nil, err)
		_, err = c.BeginTx(ctx, driver.TxOptions{})
		check("BeginTx on a closed connection", errors.Is(err, driver.ErrBadConn), err)
		return nil
	})
	for _, f := range failures {
		t.Error(f)
	}
	for _, m := range recorded { // the connection's end, closed by the test
		if m != "*pgproto3.Terminate" && !strings.HasPrefix(m, "receive: ") {
			t.Errorf("the server received %q", recorded)
		}
	}
}

func errString(err error) string {
	if err == nil {
		return "<nil>"
	}
	return err.Error()
}

// No path to the pgx connection is offered (sql.Conn.Raw hands out conn, whose field Conn hides stdlib.Conn's method
// of that name): a statement sent there would bypass the BEGIN still to be sent, and run outside the transaction.
// Offering one must send that BEGIN first.
func TestThePgxConnectionIsNotOffered(t *testing.T) {
	t.Parallel()
	var dc any = &conn{}
	if _, ok := dc.(interface{ Conn() *pgx.Conn }); ok {
		t.Fatal("conn offers its *pgx.Conn: send the pending BEGIN before handing it out")
	}
}
