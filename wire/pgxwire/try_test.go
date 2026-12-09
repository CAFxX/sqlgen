package pgxwire

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
)

// tryBatch is a batch with one block, x, lowered as the runtime lowers one (genrt.WireTry): its body is body,
// running bodySQL, whose verdict step runs verdict, and the operation after it reads nothing back. The body
// records 'body' in sqlgen_test.v, which undoing the block takes away again.
func tryBatch(bodySQL, verdict string) (body, after *genrt.PipelineOp, ops []genrt.PipelineOp) {
	plain := func(sql string) genrt.TryStep { return genrt.TryStep{SQL: sql} }
	ops = []genrt.PipelineOp{
		{SQL: bodySQL, Decorators: genrt.OpDecorators{AssertRows: 4}},
		{SQL: "SELECT 1", Decorators: genrt.OpDecorators{AssertRows: -1}},
	}
	body, after = &ops[0], &ops[1]
	body.Try = &genrt.WireTry{Caught: true, Undo: "x_o", Before: []genrt.TryStep{
		{SQL: "SAVEPOINT x_o", Kind: genrt.TryStepOpen, Savepoint: "x_o"},
		plain("SAVEPOINT x_b"),
	}}
	after.Try = &genrt.WireTry{Before: []genrt.TryStep{
		plain("SAVEPOINT x_m"),
		{SQL: verdict, Kind: genrt.TryStepVerdict, Op: body},
		plain("RELEASE SAVEPOINT x_m"),
		plain("SAVEPOINT x_b"),
		plain("SAVEPOINT x_m"),
		{Kind: genrt.TryStepSync},
		plain("ROLLBACK TO SAVEPOINT x_m"),
		plain("ROLLBACK TO SAVEPOINT x_b"),
		{SQL: "RELEASE SAVEPOINT x_o", Kind: genrt.TryStepClose, Savepoint: "x_o"},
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
		// A verdict step that fails in another way where it was to raise the verdict (this batch, unlike the
		// runtime's, does not check what was recorded): the server recovers as from the verdict, and the batch
		// fails with the error (DOCS.md, Known divergences, row 14).
		{tryBody, tryRefuse, "", "22012"},
		// A missing savepoint (3B001) is a recovery's only where a recovery starts a segment: an operation's
		// fails the batch.
		{"RELEASE SAVEPOINT sqlgen_test_none", tryPass, "", "3B001"},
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
// one of a verdict step, which the server recovers from as from the verdict (row 14), is reported with the commit.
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
		case !errors.As(err, &pgErr) || pgErr.Code != "22012" || errors.Is(err, sqlgen.ErrCommittedResultUnreadable) != (tc.verdict == tryRefuse):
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
	ops := []genrt.PipelineOp{{SQL: "SELECT ('sqlgen:assert:' || 0)::int",
		Decorators: genrt.OpDecorators{AssertRows: 1},
		Try: &genrt.WireTry{Before: []genrt.TryStep{{SQL: "SAVEPOINT x_o", Kind: genrt.TryStepOpen, Savepoint: "x_o"}},
			After: []genrt.TryStep{{SQL: "RELEASE SAVEPOINT x_o", Kind: genrt.TryStepClose, Savepoint: "x_o"}}}}}
	if err := c.ExecPipeline(ctx, ops); !errors.Is(err, sqlgen.ErrAssertionFailed) {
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
	ops := []genrt.PipelineOp{
		{SQL: "SET LOCAL statement_timeout = '60s'", Decorators: genrt.OpDecorators{AssertRows: -1}},
		{SQL: "SELECT 7", HasResultCols: true, Decorators: genrt.OpDecorators{AssertRows: -1}, ScanWireRows: func(rows *sql.Rows) (n int64, err error) {
			for ; rows.Next(); n++ {
				var v string
				err = cmp.Or(err, rows.Scan(&v))
				got = append(got, v)
			}
			return n, cmp.Or(err, rows.Err())
		},
			Try: &genrt.WireTry{Caught: true, Undo: "x_o", Before: []genrt.TryStep{
				{SQL: "SAVEPOINT x_o", Kind: genrt.TryStepOpen, Savepoint: "x_o"},
				{SQL: "SAVEPOINT x_b"},
			}, After: []genrt.TryStep{
				{SQL: "SAVEPOINT x_m"},
				{Kind: genrt.TryStepSync},
				{SQL: "ROLLBACK TO SAVEPOINT x_m"},
				{SQL: "ROLLBACK TO SAVEPOINT x_b"},
				{SQL: "RELEASE SAVEPOINT x_o", Kind: genrt.TryStepClose, Savepoint: "x_o"},
			}}},
	}
	if err := c.ExecPipeline(ctx, ops); err != nil || len(got) != 1 || got[0] != "7" {
		t.Fatalf("err = %v, rows %q", err, got)
	}
	if _, err := pg.Exec(ctx, "SAVEPOINT probe; ROLLBACK TO SAVEPOINT "+settingsSavepoint).ReadAll(); err == nil {
		t.Error("the settings savepoint is still there")
	}
}

// reuseValuer returns the same buffer on every call, with new contents (as an encoder with a scratch buffer does).
type reuseValuer struct {
	buf []byte
	n   int
}

func (v *reuseValuer) Value() (driver.Value, error) {
	v.buf = append(v.buf[:0], byte('A'+v.n))
	v.n++
	return v.buf, nil
}

// A batch with Try blocks is sent once it is built: it keeps copies of the values of its statements, which a
// driver.Valuer (or the encoder) may write over for the next statement, as a batch without blocks, encoded at
// once, needs none.
func TestTryBatchKeepsItsValues(t *testing.T) {
	t.Parallel()
	c, done := rawConn(t)
	defer done()
	pg := c.Conn.Conn().PgConn()
	ctx := context.Background()
	for _, tries := range []bool{false, true} {
		if _, err := pg.Exec(ctx, "BEGIN").ReadAll(); err != nil {
			t.Fatal(err)
		}
		v := &reuseValuer{}
		record := func(name string) genrt.PipelineOp {
			return genrt.PipelineOp{SQL: "SELECT length(set_config('sqlgen_test." + name + "', encode($1::bytea, 'escape') || '|' || ($2::bytea IS NULL)::text || '|' || length($3::bytea), true))",
				Args: []any{v, []byte(nil), []byte{}}, Decorators: genrt.OpDecorators{AssertRows: -1}}
		}
		ops := []genrt.PipelineOp{record("a"), record("b")}
		if tries {
			ops[1].Try = &genrt.WireTry{
				Before: []genrt.TryStep{{SQL: "SAVEPOINT x_o", Kind: genrt.TryStepOpen, Savepoint: "x_o"}},
				After:  []genrt.TryStep{{SQL: "RELEASE SAVEPOINT x_o", Kind: genrt.TryStepClose, Savepoint: "x_o"}},
			}
		}
		if err := c.ExecPipeline(ctx, ops); err != nil {
			t.Fatal(err)
		}
		res, err := pg.Exec(ctx, "SELECT current_setting('sqlgen_test.a') || ' ' || current_setting('sqlgen_test.b')").ReadAll()
		if err != nil {
			t.Fatal(err)
		}
		// nil is sent as NULL, an empty value as one
		if got, want := string(res[0].Rows[0][0]), "A|true|0 B|true|0"; got != want {
			t.Errorf("Try blocks %v: the statements got %q, want %q", tries, got, want)
		}
		if _, err := pg.Exec(ctx, "ROLLBACK").ReadAll(); err != nil {
			t.Fatal(err)
		}
	}
}

// A statement that sets a mode of the transaction behind a block is declined (genrt.FallbackTry): the block's
// statements would run ahead of it, where the sequential path may run none (an empty block, one in an If arm not
// taken), and the server refuses it after them.
func TestTryBatchDeclinesTransactionModeAfterABlock(t *testing.T) {
	t.Parallel()
	c, done := rawConn(t)
	defer done()
	ctx := context.Background()
	for _, set := range []string{"SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", "SET LOCAL transaction_read_only = on"} {
		ops := []genrt.PipelineOp{
			{SQL: "SELECT 1", Decorators: genrt.OpDecorators{AssertRows: -1}, Try: &genrt.WireTry{
				Before: []genrt.TryStep{{SQL: "SAVEPOINT x_o", Kind: genrt.TryStepOpen, Savepoint: "x_o"}, {SQL: "RELEASE SAVEPOINT x_o", Kind: genrt.TryStepClose, Savepoint: "x_o"}}}},
			{SQL: set, Decorators: genrt.OpDecorators{AssertRows: -1}},
		}
		err := c.ExecTxPipeline(ctx, nil, ops)
		if !errors.Is(err, genrt.ErrWireNotApplicable) || !strings.Contains(err.Error(), "behind a Try block") {
			t.Errorf("%s: err = %v", set, err)
		}
		// ahead of every block it runs as without blocks
		ops[0], ops[1] = ops[1], ops[0]
		if err := c.ExecTxPipeline(ctx, nil, ops); err != nil {
			t.Errorf("%s ahead of the block: %v", set, err)
		}
	}
}

// A batch keeps copies of its statements' arguments, which the caller writes over for the next
// statement: NULL stays NULL, an empty value empty, and no copy changes when a later one moves the room.
func TestBatchCopiesArguments(t *testing.T) {
	t.Parallel()
	b := batchBuilder{}
	values, formats := [][]byte{[]byte("a"), nil, {}}, []int16{1, 0, 1}
	b.exec("SELECT 1", values, formats)
	big := [][]byte{make([]byte, 4096), []byte("b")} // moves bytes and values to larger arrays
	b.exec("SELECT 2", big, nil)
	b.exec("SELECT 3", nil, nil)
	values[0][0], formats[0] = 'z', 9
	big[1][0] = 'z'
	first, second, third := b.stmts[0], b.stmts[1], b.stmts[2]
	if string(first.values[0]) != "a" || first.values[1] != nil || first.values[2] == nil ||
		len(first.values[2]) != 0 || !slices.Equal(first.formats, []int16{1, 0, 1}) {
		t.Fatalf("first: %q %v", first.values, first.formats)
	}
	if len(second.values) != 2 || len(second.values[0]) != 4096 || string(second.values[1]) != "b" ||
		second.formats != nil {
		t.Fatalf("second: %d values, %v", len(second.values), second.formats)
	}
	if third.values != nil || third.formats != nil {
		t.Fatalf("third: %v %v", third.values, third.formats)
	}
}

// A connection keeps the room of a batch builder for the next batch, emptied and with nothing of the batch reachable,
// unless the batch took more than a connection keeps.
func TestBatchRecycle(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		stmts int
		bytes int
		kept  bool
	}{
		{"small", 3, 10, true},
		{"many statements", maxKeptStmts / 2, 10, true},
		{"too many statements", maxKeptStmts + 1, 10, false},
		{"too many bytes", 3, 64<<10 + 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var b batchBuilder
			for range tc.stmts {
				b.exec("SELECT $1", [][]byte{make([]byte, tc.bytes/tc.stmts+1)}, []int16{1})
			}
			room, bytesRoom := b.stmts[:cap(b.stmts)], b.bytes[:cap(b.bytes)]
			r := b.recycle()
			if len(r.stmts)+len(r.bytes)+len(r.values)+len(r.formats) != 0 {
				t.Fatalf("recycled builder is not empty: %d statements", len(r.stmts))
			}
			if got := cap(r.stmts) > 0; got != tc.kept {
				t.Fatalf("room kept: %v, want %v", got, tc.kept)
			}
			if !tc.kept {
				return
			}
			for i, st := range room[:tc.stmts] {
				if st.sql != "" || st.values != nil || st.formats != nil {
					t.Errorf("statement %d stays reachable: %+v", i, st)
				}
			}
			if !slices.Equal(bytesRoom[:tc.bytes/tc.stmts], make([]byte, tc.bytes/tc.stmts)) {
				t.Error("the arguments of the batch stay in the room")
			}
		})
	}
}

// What a batch puts in front of its first operation when the settings check goes there: begin and the check, or the
// check between a SAVEPOINT and its RELEASE.
func TestBatchFront(t *testing.T) {
	t.Parallel()
	c := &conn{}
	if !c.RunsTryBlocks() {
		t.Fatal("pgxwire runs Try blocks in its batch")
	}
	for begin, want := range map[string][]string{
		"BEGIN": {"BEGIN", checkSettings},
		"":      {"SAVEPOINT " + settingsSavepoint, checkSettings, "RELEASE SAVEPOINT " + settingsSavepoint},
	} {
		var b batchBuilder
		b.front(begin)
		var got []string
		for _, s := range b.stmts {
			got = append(got, s.sql)
		}
		if !slices.Equal(got, want) {
			t.Errorf("begin %q: %q", begin, got)
		}
	}
}
