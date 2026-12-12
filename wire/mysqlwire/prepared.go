package mysqlwire

// Hot statements prepared on the connection, without a round trip of their own. The runtime marks the hot ones
// (genrt.MarkInbandPreparer: genrt.PipelineOp.Prepare in a pipeline, genrt.PrepareHint in the context of a call
// through database/sql), each with the most statements a connection may keep prepared; the connection prepares them
// itself:
//
//   - A call through database/sql (sequential, in a transaction, a stream) runs as a statement prepared with the
//     binary protocol on the connection (stmts): the first time it is prepared and executed, as database/sql would
//     do for any call with arguments, and later only executed. This is the statement cache's second tier, per
//     connection: it needs no *sql.Stmt, no turn of its own, and no preparing again in a transaction.
//   - A pipeline's batch is one text, which the binary protocol cannot carry: a hot operation runs there as
//     PREPARE sqlgen_stmt<nonce>_<n> FROM '<text>' (only when the connection does not hold it yet), SET of the values
//     into session variables, and EXECUTE sqlgen_stmt<nonce>_<n> USING them (slots, genrt.MySQLPreparer). The server
//     parses the text once per connection, and the batch carries the values alone; TiDB also reuses the plan. The
//     nonce, random per connection, keeps the names apart from any the application prepares itself.
//
// Both keep at most the hint's number of statements, evicting the least recently used one: a statement of stmts is
// closed (COM_STMT_CLOSE, which has no answer), a slot is prepared again with another text (PREPARE replaces
// what the name held), so the server never holds more than twice the hint per connection. A text the server refuses
// to prepare is remembered (within the same bound) and runs as any other. When the server refuses to hold one more
// statement (1461: max_prepared_stmt_count, which counts every session's), stmts closes what it holds, to give the
// room back, and prepares no more; slots keeps executing what it holds but prepares no more.

import (
	"context"
	"crypto/rand"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"slices"
	"strconv"

	"github.com/go-sql-driver/mysql"

	"github.com/CAFxX/sqlgen/genrt"
)

// MySQL errors of a statement prepared in a batch that ran nothing of it, and of an interrupted one.
const (
	errTooManyPrepared  = 1461 // ER_MAX_PREPARED_STMT_COUNT_REACHED: the PREPARE failed (max_prepared_stmt_count)
	errUnknownStmt      = 1243 // ER_UNKNOWN_STMT_HANDLER: the EXECUTE names a statement the session does not hold
	errTiDBStmtNotFound = 8111 // TiDB's ErrStmtNotFound, its 1243
	errInterrupted      = 1317 // ER_QUERY_INTERRUPTED: KILL QUERY, which stops the batch wherever it is
)

// executionOnly are errors of running a statement that a PREPARE raises only where the literal statement would raise
// them too (a metadata lock wait, TiDB's plan-time evaluation of constants): a batch that fails with one goes straight
// to its recovery, without the turn that would ask whether a PREPARE failed (conn.resume), and reports the error as
// its literal form would. The common failures of a batch are among them, so they cost the same as without preparing.
var executionOnly = map[uint16]bool{
	1048: true, // ER_BAD_NULL_ERROR
	1062: true, // ER_DUP_ENTRY
	1205: true, // ER_LOCK_WAIT_TIMEOUT
	1213: true, // ER_LOCK_DEADLOCK
	1242: true, // ER_SUBQUERY_NO_1_ROW
	1264: true, // ER_WARN_DATA_OUT_OF_RANGE
	1265: true, // WARN_DATA_TRUNCATED
	1292: true, // ER_TRUNCATED_WRONG_VALUE
	1366: true, // ER_TRUNCATED_WRONG_VALUE_FOR_FIELD
	1406: true, // ER_DATA_TOO_LONG
	1451: true, // ER_ROW_IS_REFERENCED_2
	1452: true, // ER_NO_REFERENCED_ROW_2
	1586: true, // ER_DUP_ENTRY_WITH_KEY_NAME
	1644: true, // ER_SIGNAL_EXCEPTION
	1690: true, // ER_DATA_OUT_OF_RANGE
	3819: true, // ER_CHECK_CONSTRAINT_VIOLATED
	8002: true, // TiDB: SELECT ... FOR UPDATE write conflict
	9007: true, // TiDB: write conflict
}

// slots are the statements a connection keeps prepared for its batches, one name per slot (sqlgen_stmt<nonce>_<n>). The
// connection is used by one goroutine at a time. Invariants:
//   - a slot is executed without a PREPARE ahead of it only when confirmed: the server answered every statement of a
//     batch up to past its PREPARE of exactly that text, and nothing prepared another text under its name since. Every
//     PREPARE the connection sends under a name first unconfirms that slot (Plan), and a batch whose outcome is not
//     known confirms nothing (settle), so the server holds at least what is confirmed. Wrong SQL cannot run: an
//     unconfirmed slot is always prepared in the batch, right before it runs.
//   - there are never more slots than the largest limit a plan was given, so never more statements on the server.
type slots struct {
	byText map[string]*slot
	all    []*slot // by number
	batch  uint64  // numbers the batches: a slot the current one uses is not taken over by another text
	tick   uint64  // orders the uses, for eviction
	// pending are the slots the current batch prepares; settle confirms those whose PREPARE ran.
	pending []*slot
	// off: the server refused to hold one more prepared statement (max_prepared_stmt_count, which counts every
	// session's): the connection prepares nothing more in its batches, and executes what it holds.
	off bool
	// refused are texts the server would not prepare (at most as many as the largest limit, max): they run as
	// literals.
	refused map[string]struct{}
	max     int
	prefix  string // sqlgen_stmt<nonce>_
}

type slot struct {
	name      string
	text      string // "" while free
	confirmed bool
	batch     uint64 // the last batch that used it
	prepOp    int    // in that batch: the operation whose PREPARE defines it
	used      uint64
}

func newSlots() *slots {
	var nonce [8]byte
	_, _ = rand.Read(nonce[:]) // never fails (crypto/rand)
	return &slots{byText: map[string]*slot{}, refused: map[string]struct{}{},
		prefix: "sqlgen_stmt" + hex.EncodeToString(nonce[:]) + "_"}
}

// begin starts planning a batch.
func (s *slots) begin() {
	s.batch++
	s.pending = s.pending[:0]
}

// Plan implements genrt.MySQLPreparer.
func (s *slots) Plan(op int, text string, limit int) (name string, prepare, ok bool) {
	s.max = max(s.max, limit)
	if _, refused := s.refused[text]; refused || limit <= 0 {
		return "", false, false
	}
	e := s.byText[text]
	if s.off && (e == nil || !e.confirmed && e.batch != s.batch) {
		return "", false, false // only what it holds
	}
	if e == nil {
		if e = s.take(limit); e == nil {
			return "", false, false
		}
		delete(s.byText, e.text)
		e.text, e.confirmed = text, false
		s.byText[text] = e
	}
	s.tick++
	e.used = s.tick
	switch {
	case e.batch == s.batch: // prepared earlier in this batch, or held before it
		return e.name, false, true
	case e.confirmed:
		e.batch = s.batch
		return e.name, false, true
	}
	e.batch, e.prepOp = s.batch, op
	s.pending = append(s.pending, e)
	return e.name, true, true
}

// take returns a slot for a text the connection does not hold: a free one (a refused text's), else a new one below
// limit, else the least recently used one the batch does not use; nil when every slot is the batch's.
func (s *slots) take(limit int) *slot {
	if i := slices.IndexFunc(s.all, func(e *slot) bool { return e.text == "" && e.batch != s.batch }); i >= 0 {
		return s.all[i]
	}
	if len(s.all) < limit {
		e := &slot{name: s.prefix + strconv.Itoa(len(s.all))}
		s.all = append(s.all, e)
		return e
	}
	var lru *slot
	for _, e := range s.all {
		if e.batch != s.batch && (lru == nil || e.used < lru.used) {
			lru = e
		}
	}
	return lru
}

// settle records how far the current batch ran: the operations before ran are known to have run (their PREPAREs
// with them), the others not. It confirms the slots the batch prepared ahead of ran; the rest stay unconfirmed, and
// are prepared again where they are used next. Only the first call of a batch counts. It returns how many it
// confirmed.
func (s *slots) settle(ran int) (confirmed int) {
	for _, e := range s.pending {
		if e.prepOp < ran {
			e.confirmed = true
			confirmed++
		}
	}
	s.pending = s.pending[:0]
	return confirmed
}

// refuse remembers that the server would not prepare the text of the batch's operation op (its PREPARE failed):
// the text runs as a literal from now on, and its slot is free. A failure that would pass (a schema change, a memory
// quota) costs the same: the text runs literal until max later refusals push it out.
func (s *slots) refuse(op int) {
	for _, e := range s.pending {
		if e.prepOp != op || e.text == "" {
			continue
		}
		if len(s.refused) >= s.max {
			for t := range s.refused { // any one: a text refused again costs one more refusal
				delete(s.refused, t)
				break
			}
		}
		s.refused[e.text] = struct{}{}
		delete(s.byText, e.text)
		e.text, e.confirmed = "", false
	}
}

// forget unconfirms every slot: the server no longer holds one the connection thought it did (the application
// deallocated it), so it may hold none.
func (s *slots) forget() {
	for _, e := range s.all {
		e.confirmed = false
	}
	s.pending = s.pending[:0]
}

// stmts are the statements the connection prepared with the binary protocol for the calls through database/sql
// that the runtime found hot, by text.
type stmts struct {
	byText map[string]*hotStmt
	tick   uint64
	off    bool // a statement could not be prepared or closed as it should: none is prepared any more
}

// hotStmt is a statement prepared for a text, or nil for a text that failed to prepare (other than with 1461: an
// unsupported statement, say), which then runs as any other call, without a failed prepare's turn each time. Both
// count towards the limit.
type hotStmt struct {
	stmt driver.Stmt
	used uint64
}

// get returns the statement prepared for query on dc, preparing it, after evicting the least recently used one when
// limit are held; nil when it is not prepared (preparing failed, or the connection prepares no more: the call
// then runs as any other, which surfaces a failure the statement itself has).
func (s *stmts) get(ctx context.Context, dc driver.Conn, query string, limit int) driver.Stmt {
	if s.off || limit <= 0 {
		return nil
	}
	s.tick++
	if e := s.byText[query]; e != nil {
		e.used = s.tick
		return e.stmt
	}
	for len(s.byText) >= limit {
		var lruText string
		var lru *hotStmt
		for t, e := range s.byText {
			if lru == nil || e.used < lru.used {
				lruText, lru = t, e
			}
		}
		delete(s.byText, lruText)
		if lru.stmt != nil && lru.stmt.Close() != nil {
			// The server may still hold it: preparing more would no longer be bounded.
			s.shut()
			return nil
		}
	}
	if s.byText == nil {
		s.byText = map[string]*hotStmt{}
	}
	st, err := prepareOn(ctx, dc, query)
	if err != nil {
		if myErrNumber(err) == errTooManyPrepared {
			s.shut()
		} else {
			s.byText[query] = &hotStmt{used: s.tick}
		}
		return nil
	}
	s.byText[query] = &hotStmt{stmt: st, used: s.tick}
	genrt.NoteInbandPrepare(ctx)
	return st
}

// shut closes every statement held, which gives their room on the server back to every session's statements (the
// batches' own PREPAREs among them), and prepares no more on the connection. A statement is used only between get
// and the end of its call, on the connection's one goroutine: none is in use here.
func (s *stmts) shut() {
	for _, e := range s.byText {
		if e.stmt != nil {
			_ = e.stmt.Close() // a failure leaves it to the server, which drops it with the connection
		}
	}
	s.byText, s.off = nil, true
}

// myErrNumber is the server's error number of err, 0 when it is not a server error.
func myErrNumber(err error) uint16 {
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		return me.Number
	}
	return 0
}

func prepareOn(ctx context.Context, dc driver.Conn, query string) (driver.Stmt, error) {
	if p, ok := dc.(driver.ConnPrepareContext); ok {
		return p.PrepareContext(ctx, query)
	}
	return dc.Prepare(query)
}
