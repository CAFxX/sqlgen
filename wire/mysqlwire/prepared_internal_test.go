package mysqlwire

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"math/rand/v2"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/genrt"
)

// heldByName is what a session holds prepared by name, as the server runs a batch's PREPAREs and EXECUTEs.
type heldByName map[string]string

// TestSlotsModel drives the slots of one connection through random batches against a model of the server: every
// batch's plan is run in order (PREPARE replaces what the name held, EXECUTE runs what it holds), and stops at a
// random failure (a statement's error after its PREPARE ran, a PREPARE refused, a transport error, a batch never
// sent), and the application sometimes deallocates a name. Whatever happens, an EXECUTE never runs another text
// than its operation's (wrong SQL), never names a statement the server does not hold unless the application
// deallocated one since, a slot the connection holds confirmed is on the server with its text, the server never
// holds more than the largest limit, a text the connection holds confirmed is not prepared again, a text whose
// PREPARE the server refused is not planned in the next batch, and after 1461 nothing is prepared again, while what
// is held confirmed still runs.
func TestSlotsModel(t *testing.T) {
	t.Parallel()
	for seed := range uint64(300) {
		rng := rand.New(rand.NewPCG(seed, 7))
		s, srv := newSlots(), heldByName{}
		texts := []string{"A", "B", "C", "D", "E"}
		limit := 1 + rng.IntN(3)
		lost := map[string]bool{} // deallocated by the application, which the connection has not noticed
		refused := ""             // the text whose PREPARE the server refused in the previous batch
		for batch := range 40 {
			if rng.IntN(15) == 0 { // the application deallocates one
				for name := range srv {
					delete(srv, name)
					lost[name] = true
					break
				}
			}
			n := 1 + rng.IntN(5)
			ops := make([]string, n)
			for i := range ops {
				ops[i] = texts[rng.IntN(len(texts))]
			}
			type step struct {
				name    string
				prepare bool
				text    string
			}
			s.begin()
			plan := make([]*step, n)
			for i, text := range ops {
				e := s.byText[text]
				held := e != nil && e.confirmed // and not taken over by another text of the batch
				name, prepare, ok := s.Plan(i, text, limit)
				switch {
				case !ok:
				case text == refused:
					t.Fatalf("seed %d batch %d: %s was refused but planned", seed, batch, text)
				case prepare && held:
					t.Fatalf("seed %d batch %d: %s is held confirmed but prepared again", seed, batch, text)
				case prepare && s.off && !slices.ContainsFunc(plan[:i], func(st *step) bool {
					return st != nil && st.name == name
				}):
					t.Fatalf("seed %d batch %d: %s prepared after 1461", seed, batch, text)
				case !prepare && s.off && !held && !slices.ContainsFunc(plan[:i], func(st *step) bool {
					return st != nil && st.name == name
				}):
					t.Fatalf("seed %d batch %d: %s executed after 1461 without being held", seed, batch, text)
				}
				if ok {
					plan[i] = &step{name, prepare, text}
				}
			}
			refused = ""
			// run it
			// 0: a statement fails, 1: a PREPARE is refused (1461 or the text), 2: transport, 3: not sent, else none
			fault := rng.IntN(6)
			at := rng.IntN(n)
			if fault == 3 {
				continue // nothing settles: the next begin drops it
			}
			ran, stopped := n, false
			for i, st := range plan {
				if fault < 3 && i == at {
					// a PREPARE that fails drops what the name held (MySQL deallocates it first)
					switch {
					case fault == 1 && st != nil && st.prepare && rng.IntN(2) == 0: // 1461: nothing of op i ran
						delete(srv, st.name)
						s.off = true
					case fault == 1 && st != nil && st.prepare: // the server refuses the text
						delete(srv, st.name)
						s.refuse(i)
						refused = st.text
					case st != nil && st.prepare:
						srv[st.name] = st.text // the PREPARE ran, the statement failed
					}
					ran, stopped = i, true
					break
				}
				if st == nil {
					continue
				}
				if st.prepare {
					srv[st.name] = st.text
					delete(lost, st.name)
				}
				got, ok := srv[st.name]
				switch {
				case !ok && !lost[st.name]:
					t.Fatalf("seed %d batch %d op %d: EXECUTE %s, which the server does not hold",
						seed, batch, i, st.name)
				case !ok: // 1243: the driver forgets, and the batch goes on literally from there
					s.forget()
					ran, stopped = i, true
					clear(lost)
				case got != st.text:
					t.Fatalf("seed %d batch %d op %d: EXECUTE %s runs %q, want %q",
						seed, batch, i, st.name, got, st.text)
				}
				if stopped {
					break
				}
			}
			if fault == 2 && stopped {
				continue // the outcome is unknown: nothing settles
			}
			s.settle(ran)
			for _, e := range s.all {
				if e.confirmed && srv[e.name] != e.text && !lost[e.name] {
					t.Fatalf("seed %d batch %d: %s confirmed with %q, the server holds %q",
						seed, batch, e.name, e.text, srv[e.name])
				}
			}
			if len(srv) > limit || len(s.all) > limit {
				t.Fatalf("seed %d batch %d: the server holds %d, the connection %d slots, limit %d",
					seed, batch, len(srv), len(s.all), limit)
			}
		}
	}
}

// Once settled, a batch's plans are history: a later settle (after a resume, say) confirms nothing more, and the
// next batch's begin drops what an unsettled batch planned.
func TestSlotsSettleOnce(t *testing.T) {
	t.Parallel()
	s := newSlots()
	s.begin()
	if _, prepare, ok := s.Plan(0, "A", 2); !ok || !prepare {
		t.Fatal("want a PREPARE")
	}
	s.settle(0) // op 0 did not run
	s.settle(1)
	if s.all[0].confirmed {
		t.Fatal("a second settle confirmed what the first did not")
	}
	s.begin()
	s.Plan(0, "A", 2)
	s.begin() // the batch was never settled (transport error)
	s.settle(1)
	if s.all[0].confirmed {
		t.Fatal("a settle confirmed what an earlier batch planned")
	}
	if name, prepare, ok := s.Plan(0, "A", 2); !ok || !prepare || name != s.prefix+"0" {
		t.Fatalf("got %s %v %v, want %s0 prepared again", name, prepare, ok, s.prefix)
	}
	if _, _, ok := s.Plan(1, "B", 0); ok {
		t.Fatal("a cold operation was planned")
	}
	if _, _, ok := s.Plan(1, "B", 1); ok {
		t.Fatal("the batch's own slot was taken over by another text")
	}
	s.settle(1) // A is held
	s.off = true
	s.begin()
	if name, prepare, ok := s.Plan(0, "A", 2); !ok || prepare || name != s.prefix+"0" {
		t.Fatalf("after 1461: got %s %v %v, want the held statement executed", name, prepare, ok)
	}
	if _, _, ok := s.Plan(1, "B", 2); ok {
		t.Fatal("a connection that stopped preparing planned a statement it does not hold")
	}
}

// A text the server refuses to PREPARE runs literal; the texts remembered stay within the largest limit, and the
// refusal frees its slot.
func TestSlotsRememberRefusedTexts(t *testing.T) {
	t.Parallel()
	s := newSlots()
	for i, text := range []string{"A", "B", "C"} {
		s.begin()
		if _, prepare, ok := s.Plan(0, text, 2); !ok || !prepare {
			t.Fatalf("%s: want a PREPARE", text)
		}
		s.refuse(0)
		s.settle(0)
		if len(s.refused) != min(i+1, 2) || len(s.byText) != 0 {
			t.Fatalf("after %s: %d refused, %d held", text, len(s.refused), len(s.byText))
		}
		s.begin()
		if _, _, ok := s.Plan(0, text, 2); ok {
			t.Fatalf("%s was refused but planned again", text)
		}
	}
	if len(s.all) != 1 {
		t.Fatalf("%d slots, want the refused texts' one reused", len(s.all))
	}
	s.begin()
	s.refuse(5) // no operation 5 in the batch: nothing changes
	if len(s.refused) != 2 {
		t.Fatal("a refusal of an operation the batch does not prepare was remembered")
	}
}

// The slots of two connections have names of their own, apart from any the application gives its statements.
func TestSlotNamesAreTheConnections(t *testing.T) {
	t.Parallel()
	a, b := newSlots(), newSlots()
	a.begin()
	b.begin()
	na, _, _ := a.Plan(0, "A", 1)
	nb, _, _ := b.Plan(0, "A", 1)
	if na == nb || !regexp.MustCompile(`^sqlgen_stmt[0-9a-f]{16}_0$`).MatchString(na) {
		t.Fatalf("names %q and %q", na, nb)
	}
}

// ---- the statements of calls through database/sql ----

type fakeStmt struct {
	query    string
	closed   *[]string
	closeErr *error // the connection's, read at Close
}

func (s *fakeStmt) Close() error {
	*s.closed = append(*s.closed, s.query)
	return *s.closeErr
}
func (s *fakeStmt) NumInput() int                              { return -1 }
func (s *fakeStmt) Exec([]driver.Value) (driver.Result, error) { return driver.RowsAffected(1), nil }
func (s *fakeStmt) Query([]driver.Value) (driver.Rows, error)  { return rowsOf(one(int64(1))), nil }
func (s *fakeStmt) ExecContext(context.Context, []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(3), nil
}
func (s *fakeStmt) QueryContext(context.Context, []driver.NamedValue) (driver.Rows, error) {
	return rowsOf(one(s.query)), nil
}

type prepConn struct {
	*minConn
	prepared, closed []string
	prepErr          error
	closeErr         error
}

func (c *prepConn) PrepareContext(_ context.Context, q string) (driver.Stmt, error) {
	if c.prepErr != nil {
		return nil, c.prepErr
	}
	c.prepared = append(c.prepared, q)
	return &fakeStmt{query: q, closed: &c.closed, closeErr: &c.closeErr}, nil
}

// The statements of hot calls: each prepared once, the least recently used one closed beyond the limit, and none
// prepared any more once the server refused one (1461) or a close failed (the count would no longer be bounded):
// then every statement held is closed, which gives its room back to the batches' PREPAREs and other sessions'. Any
// other failure to prepare leaves the call to run as any other.
func TestStmtsBoundedLRU(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pc := &prepConn{minConn: &minConn{}}
	var s stmts
	for _, q := range []string{"a", "b", "a", "c", "a", "b"} {
		if s.get(ctx, pc, q, 2) == nil {
			t.Fatalf("%s not prepared", q)
		}
	}
	if fmt.Sprint(pc.prepared, pc.closed) != "[a b c b] [b c]" {
		t.Fatalf("prepared %v, closed %v", pc.prepared, pc.closed)
	}
	if s.get(ctx, pc, "z", 0) != nil {
		t.Fatal("a cold call was prepared")
	}

	pc.prepErr = errors.New("unsupported")
	if s.get(ctx, pc, "d", 2) != nil || s.off {
		t.Fatal("a statement that fails to prepare is not prepared, and does not stop the others")
	}
	pc.prepErr = nil
	if s.get(ctx, pc, "d", 2) != nil || len(pc.prepared) != 4 {
		t.Fatalf("a text that failed to prepare was tried again: %v", pc.prepared)
	}
	if s.get(ctx, pc, "f", 2) == nil || len(s.byText) != 2 {
		t.Fatalf("the failed text does not count towards the limit: %d held", len(s.byText))
	}
	pc.prepErr = myErr(errTooManyPrepared)
	before := len(pc.closed)
	if s.get(ctx, pc, "e", 8) != nil || !s.off {
		t.Fatal("1461 must stop preparing")
	}
	if closed := pc.closed[before:]; len(closed) != 1 || closed[0] != "f" || len(s.byText) != 0 {
		t.Fatalf("1461 must close what is held: closed %v, %d held", closed, len(s.byText))
	}
	if s.get(ctx, pc, "a", 8) != nil {
		t.Fatal("a connection that stopped preparing returned a statement")
	}

	pc2 := &prepConn{minConn: &minConn{}}
	var s2 stmts
	s2.get(ctx, pc2, "a", 2)
	s2.get(ctx, pc2, "b", 2)
	pc2.closeErr = errors.New("busy")
	if s2.get(ctx, pc2, "c", 2) != nil || !s2.off || fmt.Sprint(pc2.closed) != "[a b]" {
		t.Fatalf("a failed close must stop preparing and close the rest: closed %v", pc2.closed)
	}
	// a connection without PrepareContext
	var s3 stmts
	mc := &minConn{prepE: myErr(errTooManyPrepared)}
	if s3.get(ctx, mc, "a", 1) != nil || !s3.off {
		t.Fatal("Prepare's 1461 must stop preparing")
	}
}

// ---- batches ----

// newPreparingConn is newConn on a TiDB, whose batches prepare their hot statements.
func newPreparingConn(mc *minConn) *conn {
	c := newConn(mc)
	c.c.tidb, c.c.savepoints = true, true
	return c
}

// hot marks every operation hot, with room for limit statements.
func hot(ops []genrt.PipelineOp, limit int) []genrt.PipelineOp {
	for i := range ops {
		ops[i].Prepare = limit
	}
	return ops
}

// A hot operation is prepared in the batch that first runs it and only executed by the next ones, once the batch
// that prepared it was answered; MySQL and MariaDB batches keep the literal statements.
func TestBatchesPrepareHotStatements(t *testing.T) {
	t.Parallel()
	mc := &minConn{}
	c := newPreparingConn(mc)
	ctx := context.Background()
	for round := range 3 {
		answer := rowsOf(selSet([]driver.Value{int64(1), int64(5)}), sumSet(int64(-1), int64(1)))
		mc.script = append(mc.script, resp{rows: answer})
		ops := hot(selUpdOps(nil, nil), 8)
		if err := c.ExecTxPipeline(ctx, nil, ops); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		q := mc.log()[len(mc.log())-1]
		prepares, executes := strings.Count(q, "PREPARE sqlgen_stmt"), strings.Count(q, "EXECUTE sqlgen_stmt")
		if want := map[bool]int{true: 2, false: 0}[round == 0]; prepares != want || executes != 2 {
			t.Fatalf("round %d: %d PREPAREs, %d EXECUTEs, want %d and 2:\n%s", round, prepares, executes, want, q)
		}
		if !ops[0].Named || !ops[1].Named {
			t.Fatalf("round %d: the operations are not marked Named", round)
		}
	}
	// on MySQL, literal
	mc2 := &minConn{script: []resp{{rows: rowsOf(selSet(), sumSet(int64(-1), int64(1)))}}}
	if err := newConn(mc2).ExecTxPipeline(ctx, nil, hot(selUpdOps(nil, nil), 8)); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(mc2.log()[0], "EXECUTE sqlgen_stmt") {
		t.Fatalf("a MySQL batch was prepared:\n%s", mc2.log()[0])
	}
}

// A batch that does not fit in a packet once prepared (the first time, its PREPAREs carry the text) is sent with
// literals, and what it would have prepared stays unprepared.
func TestPreparedBatchThatDoesNotFitIsSentLiteral(t *testing.T) {
	t.Parallel()
	mc := &minConn{script: []resp{{rows: rowsOf(selSet(), sumSet(int64(-1), int64(1)))}}}
	c := newPreparingConn(mc)
	lit, err := genrt.RenderMySQLBatch(selUpdOps(nil, nil), genrt.MySQLRenderOptions{Flavor: c.flavor(), TxOpts: nil})
	if err != nil {
		t.Fatal(err)
	}
	c.maxPacket = len(lit.SQL) + 1
	ops := hot(selUpdOps(nil, nil), 8)
	if err := c.ExecTxPipeline(context.Background(), nil, ops); err != nil {
		t.Fatal(err)
	}
	if q := mc.log()[0]; strings.Contains(q, "sqlgen_stmt") || ops[0].Named {
		t.Fatalf("not sent literal:\n%s", q)
	}
	if held := slices.ContainsFunc(c.slots.all, func(e *slot) bool { return e.confirmed }); held {
		t.Fatal("a statement the batch did not prepare is held")
	}
}

// markAt is what @sqlgen_m holds when a resumeRoute batch stops.
type markAt int

const (
	markNone   markAt = iota // what an earlier batch left: the batch stopped ahead of op 1's PREPARE
	markBefore               // the PREPARE failed
	markAfter                // the PREPARE ran
)

// positionQuery is what the driver reads when a batch with prepared statements stopped.
const positionQuery = "SELECT @sqlgen_p,@sqlgen_b,@sqlgen_m"

var (
	markRe  = regexp.MustCompile(`@sqlgen_m='([^']*)'`)
	batchRe = regexp.MustCompile(`SET @sqlgen_b=(\d+)`)
)

// resumeRoute answers a connection whose batches select (op 0, literal) then update (op 1, prepared): with warm,
// the first batch runs whole (the update's statement is then held, and the next batch only EXECUTEs it); the next
// one stops at op 1's statement with code. @sqlgen_p then reads pos, and @sqlgen_m what mark says: the value the
// batch sets right ahead of its PREPARE, right behind it, or none (the batch stopped ahead of both). final answers
// the literal rest of the batch.
func resumeRoute(t *testing.T, code uint16, inTx, warm bool, mark markAt, pos driver.Value, final driver.Rows) (
	*minConn, *[]string) {
	t.Helper()
	var sent []string
	var markVal driver.Value
	batchNum := driver.Value(int64(-1)) // in a transaction of the caller's: @sqlgen_b of the batch that failed
	mc := &minConn{}
	mc.route = func(q string) (driver.Rows, error, bool) {
		switch {
		case q == positionQuery:
			return rowsOf(one(pos, batchNum, markVal)), nil, true
		case strings.Contains(q, "sqlgen_stmt"):
			sent = append(sent, q)
			if warm {
				warm = false
				return rowsOf(selSet([]driver.Value{int64(1), int64(5)}), sumSet(int64(-1), int64(1))), nil, true
			}
			// the batch sets @sqlgen_m right ahead of its PREPARE, and again right behind it
			if m := markRe.FindAllStringSubmatch(q, -1); len(m) == 2 && mark != markNone {
				markVal = []byte(m[mark-markBefore][1])
			}
			if m := batchRe.FindStringSubmatch(q); m != nil && inTx {
				n, _ := strconv.ParseInt(m[1], 10, 64)
				batchNum = n
			}
			// the select (op 0) answered its rows, op 1's prepared statement failed
			return rowsOf(selSet([]driver.Value{int64(1), int64(5)}), fset{nextErr: myErr(code)}), nil, true
		case strings.HasPrefix(q, "UPDATE"):
			sent = append(sent, q)
			return final, nil, true
		}
		return nil, nil, false
	}
	return mc, &sent
}

// runSelUpd runs the select and the update of resumeRoute (the update hot) in a transaction of its own or in the
// caller's, and returns the error and the rows the select scanned.
func runSelUpd(c *conn, inTx bool) (error, int64) {
	var scanned int64
	ops := hot(selUpdOps(nil, &scanned), 8)
	ops[0].Prepare = 0 // the select runs literal, the update prepared
	if inTx {
		c.inTx = true
		return c.ExecPipeline(context.Background(), ops), scanned
	}
	return c.ExecTxPipeline(context.Background(), nil, ops), scanned
}

// A prepared statement that stopped the batch before its operation ran: its PREPARE failed (1461, the server holds as
// many prepared statements as it may; or any other refusal of the text), or its EXECUTE found the statement gone
// (1243 / 8111: the application deallocated it). The batch goes on from that operation's statement, with literals,
// in the transaction it is in. The operation ahead of the failed one is never sent again (no write twice), and its
// rows are read once. After 1461 the connection prepares no more, after a refusal it runs that text literal, after
// 1243 it forgets what it held.
func TestPreparedStatementFailureResumesLiteral(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		code uint16
		warm bool // the failing batch only EXECUTEs
	}{{errTooManyPrepared, false}, {1105, false}, {errUnknownStmt, true}, {errTiDBStmtNotFound, true}} {
		for _, inTx := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d/inTx=%v", tc.code, inTx), func(t *testing.T) {
				t.Parallel()
				mc, sent := resumeRoute(t, tc.code, inTx, tc.warm, markBefore, int64(1),
					rowsOf(sumSet(int64(-1), int64(1))))
				c := newPreparingConn(mc)
				if tc.warm {
					if err, _ := runSelUpd(c, inTx); err != nil {
						t.Fatal(err)
					}
					*sent = (*sent)[1:]
				}
				err, scanned := runSelUpd(c, inTx)
				if err != nil {
					t.Fatal(err)
				}
				if len(*sent) != 2 || strings.Contains((*sent)[0], "PREPARE sqlgen_stmt") == tc.warm {
					t.Fatalf("sent %d batches, want the batch and its rest:\n%s", len(*sent), strings.Join(*sent, "\n"))
				}
				rest := (*sent)[1]
				if strings.Contains(rest, "SELECT id, v FROM t") || strings.Contains(rest, "sqlgen_stmt") ||
					!strings.HasPrefix(rest, "UPDATE t SET v = 5 WHERE id = 1;") {
					t.Fatalf("the rest must begin at the failed operation's statement, literal:\n%s", rest)
				}
				if scanned != 1 {
					t.Fatalf("scanned %d", scanned)
				}
				if c.slots.off != (tc.code == errTooManyPrepared) {
					t.Fatalf("off = %v", c.slots.off)
				}
				if slices.ContainsFunc(c.slots.all, func(e *slot) bool { return e.confirmed }) {
					t.Fatal("the statement whose PREPARE failed, or that the server lost, is held")
				}
				// the next batch: the refused text runs literal; a lost one is prepared again
				mc.route = nil
				mc.script = []resp{{rows: rowsOf(selSet(), sumSet(int64(-1), int64(1)))}}
				if err, _ := runSelUpd(c, inTx); err != nil {
					t.Fatal(err)
				}
				q := mc.log()[len(mc.log())-1]
				if prepares := strings.Contains(q, "PREPARE sqlgen_stmt"); prepares != tc.warm {
					t.Fatalf("the next batch prepares %v:\n%s", prepares, q)
				}
			})
		}
	}
}

// What does not prove that a prepared statement stopped the batch before its operation ran is the batch's failure,
// as without preparing: @sqlgen_p names an operation that is not prepared, or cannot be read; the PREPARE ran
// (@sqlgen_m), so the failure is the statement's; a statement of the operation ahead of its PREPARE failed
// (@sqlgen_m was not set); 1243 from a batch that prepared the statement itself; a KILL QUERY.
func TestPreparedStatementFailureWithoutProof(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		code uint16
		mark markAt
		pos  driver.Value
	}{
		{"not prepared", errTooManyPrepared, markBefore, int64(0)},
		{"unknown position", errTooManyPrepared, markBefore, nil},
		{"the statement failed", 1062, markAfter, int64(1)},
		{"ahead of the PREPARE", 1105, markNone, int64(1)},
		{"1243 behind its own PREPARE", errUnknownStmt, markAfter, int64(1)},
		{"interrupted", errInterrupted, markBefore, int64(1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mc, sent := resumeRoute(t, tc.code, false, false, tc.mark, tc.pos, nil)
			mc.script = []resp{{rows: rowsOf(one(int64(0)))}} // the recovery: ROLLBACK, @sqlgen_p
			c := newPreparingConn(mc)
			err, _ := runSelUpd(c, false)
			if !isMySQL(err, tc.code) || len(*sent) != 1 {
				t.Fatalf("err %v, %d batches sent", err, len(*sent))
			}
			if len(c.slots.refused) != 0 || c.slots.off {
				t.Fatal("a failure that is not the PREPARE's made the connection refuse the text or stop preparing")
			}
		})
	}
}

// The round trips of a resume fail as the batch's own would: the reading of @sqlgen_p (the batch's failure is
// returned, nothing more is sent, and the connection's recovery reads it in vain too), the rest of the batch on a
// lost connection or after the caller gave up (the connection is closed: what the batch left is in a transaction no
// longer usable); and a rest that no longer fits in a packet is not sent.
func TestPreparedStatementResumeFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		// hook changes what resumeRoute answers, given the connection, the query and the cancel of the call
		hook func(c *conn, q string, cancel func()) (driver.Rows, error, bool)
		want func(err error) bool
		sent int  // batches sent: 1, or 2 with the rest
		lost bool // the connection was closed
	}{
		{"@sqlgen_p unreadable", func(_ *conn, q string, _ func()) (driver.Rows, error, bool) {
			if q == positionQuery {
				return nil, errors.New("fake: no answer"), true
			}
			return nil, nil, false
		}, // the recovery cannot read it either
			func(err error) bool { return isMySQL(err, errTooManyPrepared) }, 1, true},
		{"the rest does not fit", func(c *conn, q string, _ func()) (driver.Rows, error, bool) {
			if q == positionQuery {
				c.maxPacket = 8
			}
			return nil, nil, false
		}, func(err error) bool { return isMySQL(err, errTooManyPrepared) }, 1, false},
		{"the rest on a lost connection", func(_ *conn, q string, _ func()) (driver.Rows, error, bool) {
			if strings.HasPrefix(q, "UPDATE") {
				return nil, driver.ErrBadConn, true
			}
			return nil, nil, false
		}, func(err error) bool { return errors.Is(err, driver.ErrBadConn) }, 1, true},
		{"the caller gave up", func(_ *conn, q string, cancel func()) (driver.Rows, error, bool) {
			if q == positionQuery {
				cancel() // the read of the position goes on regardless, and its answer is used
			}
			return nil, nil, false
		}, func(err error) bool {
			return errors.Is(err, context.Canceled) && errors.Is(err, driver.ErrBadConn)
		}, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			summary := rowsOf(sumSet(int64(-1), int64(1)))
			mc, sent := resumeRoute(t, errTooManyPrepared, true, false, markBefore, int64(1), summary)
			c := newPreparingConn(mc)
			c.inTx = true
			next := mc.route
			mc.route = func(q string) (driver.Rows, error, bool) {
				if r, err, ok := tc.hook(c, q, cancel); ok {
					return r, err, ok
				}
				return next(q)
			}
			mc.script = []resp{{rows: rowsOf(one(int64(0), int64(0)))}} // a recovery reads where the batch stopped
			ops := hot(selUpdOps(nil, nil), 8)
			ops[0].Prepare = 0
			err := c.ExecPipeline(ctx, ops)
			if !tc.want(err) || len(*sent) != tc.sent || mc.closed != tc.lost {
				t.Fatalf("err %v, %d batches sent, closed %v", err, len(*sent), mc.closed)
			}
		})
	}
}

// A failed batch that prepares nothing costs no turn to read where it stopped, unless its error says that a statement
// it executes is gone (1243 / 8111); a batch that prepares one does, unless no PREPARE raises its error.
func TestPreparedStatementPositionOnlyWhenItMayTell(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		code     uint16
		hot      bool
		position bool
	}{
		{1062, false, false}, {errTooManyPrepared, false, false}, {errUnknownStmt, false, true},
		{1105, true, true}, {1062, true, false}, // a duplicate key is never a PREPARE's
	} {
		t.Run(fmt.Sprint(tc), func(t *testing.T) {
			t.Parallel()
			positions := 0
			mc := &minConn{}
			mc.route = func(q string) (driver.Rows, error, bool) {
				switch {
				case q == positionQuery:
					positions++
					return rowsOf(one(nil, int64(-1), nil)), nil, true
				case strings.Contains(q, "UPDATE"):
					return rowsOf(selSet([]driver.Value{int64(1), int64(5)}), fset{nextErr: myErr(tc.code)}), nil, true
				}
				return nil, nil, false
			}
			mc.script = []resp{{rows: rowsOf(one(int64(0)))}} // the recovery
			c := newPreparingConn(mc)
			ops := hot(selUpdOps(nil, nil), 8)
			ops[0].Prepare = 0
			if !tc.hot {
				ops[1].Prepare = 0
			}
			if err := c.ExecTxPipeline(context.Background(), nil, ops); !isMySQL(err, tc.code) {
				t.Fatalf("err %v", err)
			}
			if (positions > 0) != tc.position {
				t.Fatalf("%d position reads, want any: %v", positions, tc.position)
			}
		})
	}
}

// After a 1461 the connection's batches keep executing the statements it holds, and prepare no other.
func TestPreparedStatementsHeldAfterTooMany(t *testing.T) {
	t.Parallel()
	ok := func() resp {
		return resp{rows: rowsOf(selSet([]driver.Value{int64(1), int64(5)}), sumSet(int64(-1), int64(1)))}
	}
	mc := &minConn{script: []resp{ok(), ok()}}
	c := newPreparingConn(mc)
	if err, _ := runSelUpd(c, false); err != nil {
		t.Fatal(err)
	}
	c.slots.off = true // the server refused a statement since
	var scanned int64
	ops := hot(selUpdOps(nil, &scanned), 8) // the select is not held: it runs literal
	if err := c.ExecTxPipeline(context.Background(), nil, ops); err != nil {
		t.Fatal(err)
	}
	q := mc.log()[len(mc.log())-1]
	if strings.Contains(q, "PREPARE sqlgen_stmt") || !strings.Contains(q, "EXECUTE sqlgen_stmt") ||
		!strings.Contains(q, "SELECT id, v FROM t WHERE id = 1") || !ops[1].Named || ops[0].Named {
		t.Fatalf("the batch after 1461:\n%s", q)
	}
}
