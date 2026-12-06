package pgxwire

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/CAFxX/sqlgen/runtime"
	"github.com/CAFxX/sqlgen/runtime/rt"
)

// tryBatch is a batch with one block, x, lowered as the runtime lowers one (rt.WireTry): its body is body,
// running bodySQL, whose verdict step runs verdict, and the operation after it reads nothing back. The body
// records 'body' in sqlgen_test.v, which undoing the block takes away again.
func tryBatch(bodySQL, verdict string) (body, after *rt.PipelineOp, ops []rt.PipelineOp) {
	plain := func(sql string) rt.TryStep { return rt.TryStep{SQL: sql} }
	ops = []rt.PipelineOp{
		{SQL: bodySQL, Decorators: rt.OpDecorators{AssertRows: 4}},
		{SQL: "SELECT 1", Decorators: rt.OpDecorators{AssertRows: -1}},
	}
	body, after = &ops[0], &ops[1]
	body.Try = &rt.WireTry{Caught: true, Undo: "x_o", Before: []rt.TryStep{
		{SQL: "SAVEPOINT x_o", Kind: rt.TryStepOpen, Savepoint: "x_o"},
		plain("SAVEPOINT x_b"),
	}}
	after.Try = &rt.WireTry{Before: []rt.TryStep{
		plain("SAVEPOINT x_m"),
		{SQL: verdict, Kind: rt.TryStepVerdict, Op: body},
		plain("RELEASE SAVEPOINT x_m"),
		plain("SAVEPOINT x_b"),
		plain("SAVEPOINT x_m"),
		{Kind: rt.TryStepSync},
		plain("ROLLBACK TO SAVEPOINT x_m"),
		plain("ROLLBACK TO SAVEPOINT x_b"),
		{SQL: "RELEASE SAVEPOINT x_o", Kind: rt.TryStepClose, Savepoint: "x_o"},
	}}
	return body, after, ops
}

const (
	tryBody   = "SELECT length(set_config('sqlgen_test.v', 'body', true))"
	tryPass   = "SELECT 1"
	tryAssert = "SELECT ('sqlgen:assert:' || length(current_setting('sqlgen_test.v')))::int" // the verdict: 4 rows, not 4
	// division_by_zero: in the body, an error no block catches; in the verdict step, one that is no verdict
	tryRefuse = "SELECT 1 / (length(set_config('sqlgen_test.v', 'body', true)) - 4)"
)

// In a transaction the caller began: a caught verdict undoes the body and the batch goes on; any other error
// fails the batch, and is undone as far as the block, so the transaction stays usable.
func TestTryBatchInCallersTransaction(t *testing.T) {
	t.Parallel()
	c, done := rawConn(t)
	defer done()
	pg := c.Conn.Conn().PgConn()
	ctx := context.Background()
	setting := func() string {
		t.Helper()
		res, err := pg.Exec(ctx, "SELECT COALESCE(current_setting('sqlgen_test.v', true), '')").ReadAll()
		if err != nil {
			t.Fatal(err)
		}
		return string(res[0].Rows[0][0])
	}
	for _, tc := range []struct {
		body, verdict, want string
		code                string // of the error that fails the batch, "" for none
	}{
		{tryBody, tryPass, "body", ""},
		{tryBody, tryAssert, "", ""},
		{tryRefuse, tryPass, "", "22012"},
		// The server cannot tell this error from the verdict the step raises on purpose: it recovers as from
		// that, and the batch fails with it (DOCS.md: Try blocks, single round trip).
		{tryBody, tryRefuse, "", "22012"},
	} {
		if _, err := pg.Exec(ctx, "BEGIN").ReadAll(); err != nil {
			t.Fatal(err)
		}
		body, after, ops := tryBatch(tc.body, tc.verdict)
		err := c.ExecPipeline(ctx, ops)
		var pgErr *pgconn.PgError
		switch {
		case tc.code == "" && err != nil, tc.code != "" && (!errors.As(err, &pgErr) || pgErr.Code != tc.code):
			t.Errorf("%s: err = %v, want %q", tc.verdict, err, tc.code)
		case tc.code == "" && (body.RowCount != 4 || after.RowCount != 1):
			t.Errorf("%s: row counts %d, %d", tc.verdict, body.RowCount, after.RowCount)
		}
		if got := setting(); got != tc.want || pg.TxStatus() != 'T' {
			t.Errorf("%s: the block left %q (want %q), transaction status %c", tc.verdict, got, tc.want, pg.TxStatus())
		}
		// no savepoint of the batch outlives it
		if _, err := pg.Exec(ctx, "SAVEPOINT probe; ROLLBACK TO SAVEPOINT x_o").ReadAll(); err == nil {
			t.Errorf("%s: the block's savepoint is still there", tc.verdict)
		}
		if _, err := pg.Exec(ctx, "ROLLBACK").ReadAll(); err != nil {
			t.Fatal(err)
		}
	}
}

// In the driver's own transaction: a caught verdict commits the rest; any other error rolls the whole back, but
// one of a verdict step, which the server recovers from as from the verdict, is reported with the commit.
func TestTryBatchInOwnTransaction(t *testing.T) {
	t.Parallel()
	c, done := rawConn(t)
	defer done()
	pg := c.Conn.Conn().PgConn()
	ctx := context.Background()
	for _, tc := range []struct{ body, verdict string }{{tryBody, tryAssert}, {tryRefuse, tryPass}, {tryBody, tryRefuse}} {
		_, after, ops := tryBatch(tc.body, tc.verdict)
		err := c.ExecTxPipeline(ctx, nil, ops)
		var pgErr *pgconn.PgError
		switch {
		case tc.verdict == tryAssert:
			if err != nil || after.RowCount != 1 {
				t.Errorf("a caught verdict: %v, %d", err, after.RowCount)
			}
		case !errors.As(err, &pgErr) || pgErr.Code != "22012" || errors.Is(err, runtime.ErrCommittedResultUnreadable) != (tc.verdict == tryRefuse):
			t.Errorf("%s, %s: %v", tc.body, tc.verdict, err)
		}
		if pg.TxStatus() != 'I' {
			t.Errorf("%s, %s: transaction status %c", tc.body, tc.verdict, pg.TxStatus())
		}
	}
}

// A verdict that nothing recovers from (the runtime never lowers one) fails the batch instead of passing for
// success with its end skipped.
func TestTryBatchWithoutRecovery(t *testing.T) {
	t.Parallel()
	c, done := rawConn(t)
	defer done()
	ctx := context.Background()
	_, after, ops := tryBatch(tryBody, tryAssert)
	after.Try.Before = after.Try.Before[:2] // up to the verdict: the batch ends in its segment
	err := c.ExecTxPipeline(ctx, nil, ops)
	if err == nil || !strings.Contains(err.Error(), "did not recover") {
		t.Fatalf("err = %v", err)
	}
	if pg := c.Conn.Conn().PgConn(); pg.TxStatus() != 'I' {
		t.Errorf("transaction status %c", pg.TxStatus())
	}
}

// A failed assertion no block catches, in an Else (inside its block's savepoint): undoing it in the caller's
// transaction releases the block's savepoint too, as the end of the batch would have.
func TestTryBatchGuardInAnElse(t *testing.T) {
	t.Parallel()
	c, done := rawConn(t)
	defer done()
	pg := c.Conn.Conn().PgConn()
	ctx := context.Background()
	if _, err := pg.Exec(ctx, "BEGIN").ReadAll(); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = pg.Exec(ctx, "ROLLBACK").ReadAll() }()
	ops := []rt.PipelineOp{{SQL: "SELECT ('sqlgen:assert:' || 0)::int", Decorators: rt.OpDecorators{AssertRows: 1},
		Try: &rt.WireTry{Before: []rt.TryStep{{SQL: "SAVEPOINT x_o", Kind: rt.TryStepOpen, Savepoint: "x_o"}},
			After: []rt.TryStep{{SQL: "RELEASE SAVEPOINT x_o", Kind: rt.TryStepClose, Savepoint: "x_o"}}}}}
	if err := c.ExecPipeline(ctx, ops); !errors.Is(err, runtime.ErrAssertionFailed) {
		t.Fatalf("err = %v", err)
	}
	if pg.TxStatus() != 'T' {
		t.Fatalf("transaction status %c", pg.TxStatus())
	}
	if _, err := pg.Exec(ctx, "SAVEPOINT probe; ROLLBACK TO SAVEPOINT x_o").ReadAll(); err == nil {
		t.Error("the block's savepoint is still there")
	}
}

// A settings check behind a SET, in a block, in the caller's transaction: its savepoint is kept to the end of the
// batch, so that the block's are, and released then, with every other.
func TestTryBatchSettingsCheckInABlock(t *testing.T) {
	t.Parallel()
	c, done := rawConn(t)
	defer done()
	pg := c.Conn.Conn().PgConn()
	ctx := context.Background()
	if _, err := pg.Exec(ctx, "BEGIN").ReadAll(); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = pg.Exec(ctx, "ROLLBACK").ReadAll() }()
	var got []string
	ops := []rt.PipelineOp{
		{SQL: "SET LOCAL statement_timeout = '60s'", Decorators: rt.OpDecorators{AssertRows: -1}},
		{SQL: "SELECT 7", HasResultCols: true, Decorators: rt.OpDecorators{AssertRows: -1}, ScanWireRows: func(rows *sql.Rows) (n int64, err error) {
			for ; rows.Next(); n++ {
				var v string
				err = cmp.Or(err, rows.Scan(&v))
				got = append(got, v)
			}
			return n, cmp.Or(err, rows.Err())
		},
			Try: &rt.WireTry{Caught: true, Undo: "x_o", Before: []rt.TryStep{
				{SQL: "SAVEPOINT x_o", Kind: rt.TryStepOpen, Savepoint: "x_o"},
				{SQL: "SAVEPOINT x_b"},
			}, After: []rt.TryStep{
				{SQL: "SAVEPOINT x_m"},
				{Kind: rt.TryStepSync},
				{SQL: "ROLLBACK TO SAVEPOINT x_m"},
				{SQL: "ROLLBACK TO SAVEPOINT x_b"},
				{SQL: "RELEASE SAVEPOINT x_o", Kind: rt.TryStepClose, Savepoint: "x_o"},
			}}},
	}
	if err := c.ExecPipeline(ctx, ops); err != nil || len(got) != 1 || got[0] != "7" {
		t.Fatalf("err = %v, rows %q", err, got)
	}
	if _, err := pg.Exec(ctx, "SAVEPOINT probe; ROLLBACK TO SAVEPOINT "+settingsSavepoint).ReadAll(); err == nil {
		t.Error("the settings savepoint is still there")
	}
}

// A batch with Try blocks puts its own copy of what is in front of the settings check first, in pipeline mode.
func TestTryBatchFront(t *testing.T) {
	t.Parallel()
	c := &conn{}
	if !c.RunsTryBlocks() {
		t.Fatal("pgxwire runs Try blocks in its batch")
	}
	for begin, want := range map[string][]string{
		"BEGIN": {"BEGIN", checkSettings},
		"":      {"SAVEPOINT " + settingsSavepoint, checkSettings, "RELEASE SAVEPOINT " + settingsSavepoint},
	} {
		b := batchBuilder{segmented: true}
		b.front(c, begin)
		var got []string
		for _, s := range b.stmts {
			got = append(got, s.sql)
		}
		if !slices.Equal(got, want) {
			t.Errorf("begin %q: %q", begin, got)
		}
	}
}
