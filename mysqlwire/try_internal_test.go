package mysqlwire

// Hermetic tests of Try blocks on a server that cannot prepare ROLLBACK TO SAVEPOINT (MySQL): the end of a block
// that is to be undone stops the batch, and the driver goes on with the rest of it (rt.MySQLBatch.TryResume).

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/CAFxX/sqlgen/runtime"
	"github.com/CAFxX/sqlgen/runtime/rt"
)

// tryDesc is a statement gated in its WHERE clause, as generated code renders every one.
var tryDesc = &rt.QueryDescriptor{Name: "Upd", StmtID: 1, StmtVerb: rt.VerbUpdate, Segments: []string{"UPDATE t SET v = 1", ""},
	Slots: []rt.Slot{{Kind: rt.SlotBranchGuardWhere}}}

// endOfBlock is the error with which the end of block n asks to be undone.
func endOfBlock(n string) error { return syntaxErrorNear("sqlgen:try:" + n) }

// syntaxErrorNear is MySQL's error for a statement that is not SQL from fragment on.
func syntaxErrorNear(fragment string) error {
	return &mysql.MySQLError{Number: 1064, Message: "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near '" + fragment + "' at line 1"}
}

// summaryOf answers the summary SELECT at the end of q: each variable gets its value in vals, 0 if it has none.
func summaryOf(q string, vals map[string]int64) driver.Rows {
	stmts := strings.Split(strings.TrimSuffix(q, ";"), ";")
	cols := strings.Split(strings.TrimPrefix(stmts[len(stmts)-1], "SELECT "), ",")
	row := make([]driver.Value, len(cols))
	for i, c := range cols {
		row[i] = vals[c]
	}
	return rowsOf(fset{cols: cols, rows: [][]driver.Value{row}})
}

// tryRun runs, on a companion of a MySQL server that route answers, a PipelineTx of two blocks, each with an
// assertion, and a statement behind them; it returns the pipeline's error, the blocks', the companion's queries
// behind the probes, and the companion.
func tryRun(t *testing.T, ctx context.Context, route func(q string) (driver.Rows, error, bool)) (err error, blocks [2]error, batches []string, comp *validConn) {
	t.Helper()
	comp = &validConn{minConn: capableConn(), valid: true}
	comp.sp = func() (driver.Rows, error) { return nil, myErr(1295) } // MySQL
	comp.route = route
	multi := &seqConnector{conns: []driver.Conn{comp}}
	db := sql.OpenDB(fakeConnector{conn: &userConn{Conn: &minConn{}, c: &connector{loc: time.UTC, multi: multi}}})
	t.Cleanup(func() { _ = db.Close() })
	cache := rt.NewStmtCache()
	t.Cleanup(func() { _ = cache.Close() })
	var tries [2]*rt.Try[*rt.Pipeline]
	same := func(p *rt.Pipeline) *rt.Pipeline { return p }
	queue := func(p *rt.Pipeline) *rt.ExecFuture {
		return p.QueueExec(1, tryDesc, rt.RenderInput{}, rt.MakeVariantKey(1, 0, 0, 0), nil, nil, nil)
	}
	err = rt.RunPipelineTx(ctx, db, cache, nil, false, rt.EngineMySQL, nil, nil, func(p *rt.Pipeline) error {
		for i := range tries {
			tries[i] = rt.QueueTry(p, func(p *rt.Pipeline) { queue(p).AssertRows(1) }, same)
		}
		queue(p)
		return nil
	})
	for i, b := range tries {
		blocks[i] = b.Err()
	}
	for _, q := range comp.log() {
		if !strings.HasPrefix(q, "SELECT @@max_allowed_packet") && !strings.Contains(q, "sqlgen_probe") {
			batches = append(batches, q)
		}
	}
	return err, blocks, batches, comp
}

// The probe asks whether the server prepares ROLLBACK TO SAVEPOINT: an error of the server says it does not, any
// other error is no verdict.
func TestProbeOfSavepoints(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name       string
		sp         func() (driver.Rows, error)
		savepoints bool
		state      capState
	}{
		{"prepared (MariaDB, TiDB)", func() (driver.Rows, error) { return rowsOf(fset{}), nil }, true, capYes},
		{"refused (MySQL)", func() (driver.Rows, error) { return nil, myErr(1295) }, false, capYes},
		{"refused when closed", func() (driver.Rows, error) { r := rowsOf(fset{}); r.closeErr = myErr(1295); return r, nil }, false, capYes},
		{"another refusal (a proxy)", func() (driver.Rows, error) { return nil, myErr(1064) }, false, capYes},
		{"transport error", func() (driver.Rows, error) { return nil, errTransport }, false, capUnknown},
		{"short of prepared statements (MariaDB's max_prepared_stmt_count)", func() (driver.Rows, error) { return nil, myErr(1461) }, false, capUnknown},
		{"short of memory", func() (driver.Rows, error) { return nil, myErr(1037) }, false, capUnknown},
		{"transport error when closed", func() (driver.Rows, error) { r := rowsOf(fset{}); r.closeErr = errTransport; return r, nil }, false, capUnknown},
	} {
		conn, cn, mc := probeConn(func() (driver.Rows, error) { return goodProbe(), nil })
		mc.sp = c.sp
		err := conn.probe(context.Background(), cn, "8.4.0")
		_, _, _, _, savepoints := conn.capable()
		if (err != nil) != (c.state == capUnknown) || conn.state != c.state || savepoints != c.savepoints {
			t.Errorf("%s: err = %v, state %v, savepoints %v", c.name, err, conn.state, savepoints)
		}
	}
}

// Each block rolled back costs one more round trip, which sends the ROLLBACK TO SAVEPOINT and the rest of the
// batch; the outcomes are those of the sequential path.
func TestTryBlocksResumeBehindTheEndOfEachBlockUndone(t *testing.T) {
	t.Parallel()
	counts := map[string]int64{"@sqlgen_f": -1, "@sqlgen_n0": 0, "@sqlgen_n1": 0, "@sqlgen_n2": 1, "@sqlgen_t0": 0, "@sqlgen_t1": 1}
	turn := 0
	err, blocks, batches, _ := tryRun(t, context.Background(), func(q string) (driver.Rows, error, bool) {
		if !strings.HasPrefix(q, "SET @sqlgen_p=-1;") && !strings.HasPrefix(q, "ROLLBACK TO SAVEPOINT") {
			return nil, nil, false
		}
		turn++
		if turn <= 2 {
			return nil, endOfBlock(string(rune('0' + turn - 1))), true
		}
		return summaryOf(q, counts), nil, true
	})
	if err != nil || !errors.Is(blocks[0], runtime.ErrRolledBack) || !errors.Is(blocks[1], runtime.ErrRolledBack) {
		t.Fatalf("err = %v, blocks %v", err, blocks)
	}
	if len(batches) != 3 {
		t.Fatalf("%d turns, want 3: %q", len(batches), batches)
	}
	for n, q := range batches[1:] {
		sp := "sqlgen_sp_t" + string(rune('0'+n)) + "b"
		at := strings.Index(batches[0], "RELEASE SAVEPOINT "+sp+";")
		if at < 0 || q != "ROLLBACK TO SAVEPOINT "+sp+";"+batches[0][at:] {
			t.Fatalf("turn %d = %q, want the rest of the batch from block %d's end", n+2, q, n)
		}
	}
}

// An error that is not the end of a block, in the first round trip or a later one, fails the pipeline as without
// blocks: the transaction is rolled back, and the prepared statement deallocated.
func TestTryBlocksFailOnAnyOtherError(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name  string
		turns []error // what each round trip answers
	}{
		{"another error first", []error{myErr(1062)}},
		{"another error behind the end of a block", []error{endOfBlock("0"), myErr(1062)}},
		{"the end of a block that does not exist", []error{endOfBlock("2")}},
		{"an earlier end behind a later one", []error{endOfBlock("1"), endOfBlock("0")}},
		{"the same end twice", []error{endOfBlock("0"), endOfBlock("0")}},
		{"a syntax error that is not an end", []error{&mysql.MySQLError{Number: 1064, Message: "near 'x'"}}},
		// a statement that is not SQL whose text quotes the marker: only the whole fragment is an end
		{"a fragment that begins with an end", []error{syntaxErrorNear("sqlgen:try:0 x")}},
		{"a fragment that ends with an end", []error{syntaxErrorNear("x sqlgen:try:0")}},
		{"a fragment that quotes an end", []error{syntaxErrorNear("SELECT 'sqlgen:try:0' FROM t")}},
		{"an end not quoted", []error{&mysql.MySQLError{Number: 1064, Message: "near sqlgen:try:0 at line 1"}}},
		{"an end with a leading zero", []error{syntaxErrorNear("sqlgen:try:00")}},
		{"an end without a number", []error{syntaxErrorNear("sqlgen:try:")}},
		{"an end with a sign", []error{syntaxErrorNear("sqlgen:try:+0")}},
		{"an end beyond any int", []error{syntaxErrorNear("sqlgen:try:99999999999999999999")}},
		{"another error naming an end", []error{&mysql.MySQLError{Number: 1146, Message: "Table 'sqlgen:try:0' doesn't exist"}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			turn := 0
			var recovery string
			err, _, batches, _ := tryRun(t, context.Background(), func(q string) (driver.Rows, error, bool) {
				if strings.HasPrefix(q, "ROLLBACK;SELECT @sqlgen_p;") {
					recovery = q
					return rowsOf(one(int64(0))), nil, true
				}
				if !strings.HasPrefix(q, "SET @sqlgen_p=-1;") && !strings.HasPrefix(q, "ROLLBACK TO SAVEPOINT") {
					return nil, nil, false
				}
				turn++
				return nil, c.turns[turn-1], true
			})
			last := c.turns[len(c.turns)-1]
			var me *mysql.MySQLError
			if !errors.As(err, &me) || me != last {
				t.Fatalf("err = %v, want %v", err, last)
			}
			if turn != len(c.turns) || recovery != "ROLLBACK;SELECT @sqlgen_p;DEALLOCATE PREPARE sqlgen_s;" || len(batches) != turn+1 {
				t.Fatalf("%d turns, recovery %q, queries %q", turn, recovery, batches)
			}
		})
	}
}

// A batch that ends between its round trips (behind the end of a block to be undone) leaves no transaction open on
// the companion, which the next batch's START TRANSACTION would commit: it is rolled back, or the companion closed.
// Only a context that ended before the next round trip was sent says that nothing was committed; nothing is sent
// again.
func TestTryBlocksEndedBetweenTurns(t *testing.T) {
	t.Parallel()
	recovered := func() (driver.Rows, error) { return rowsOf(one(int64(2))), nil }
	for _, c := range []struct {
		name     string
		second   error                       // what the second round trip answers; nil: the context ends before it
		recovery func() (driver.Rows, error) // what the recovery answers
		unknown  bool                        // the outcome is unknown, not known to be uncommitted
		turns    int                         // round trips sent, the recovery included
		closed   bool                        // the companion is closed
	}{
		{"the context ends", nil, recovered, false, 2, false},
		{"the context ends, the rollback fails", nil, func() (driver.Rows, error) { return nil, errTransport }, false, 2, true},
		{"the driver sees the context end before it sends", context.Canceled, recovered, true, 3, false},
		{"the connection is lost", errTransport, recovered, true, 2, true},
		{"the driver finds the connection gone", driver.ErrBadConn, recovered, true, 2, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			turn := 0
			err, _, batches, comp := tryRun(t, ctx, func(q string) (driver.Rows, error, bool) {
				switch {
				case strings.HasPrefix(q, "ROLLBACK;SELECT @sqlgen_p;"):
					r, err := c.recovery()
					return r, err, true
				case !strings.HasPrefix(q, "SET @sqlgen_p=-1;") && !strings.HasPrefix(q, "ROLLBACK TO SAVEPOINT"):
					return nil, nil, false
				}
				turn++
				if turn == 1 {
					if c.second == nil {
						cancel()
					}
					return nil, endOfBlock("0"), true
				}
				return nil, c.second, true
			})
			want := c.second
			if want == nil {
				want = context.Canceled
			}
			if !errors.Is(err, want) || errors.Is(err, runtime.ErrCommitOutcomeUnknown) != c.unknown {
				t.Fatalf("err = %v, want %v, outcome unknown: %v", err, want, c.unknown)
			}
			if len(batches) != c.turns || comp.closed != c.closed {
				t.Fatalf("queries %q, companion closed: %v", batches, comp.closed)
			}
			if c.turns > 2 && !strings.HasPrefix(batches[2], "ROLLBACK;SELECT @sqlgen_p;") || c.second == nil && !strings.HasPrefix(batches[1], "ROLLBACK;SELECT @sqlgen_p;") {
				t.Fatalf("no rollback: %q", batches)
			}
		})
	}
}
