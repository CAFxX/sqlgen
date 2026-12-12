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
//     PREPARE sqlgen_stmt<n> FROM '<text>' (only when the connection does not hold it yet), SET of the values into
//     session variables, and EXECUTE sqlgen_stmt<n> USING them (slots, genrt.MySQLPreparer). The server parses the
//     text once per connection, and the batch carries the values alone; TiDB also reuses the plan.
//
// Both keep at most the hint's number of statements, evicting the least recently used one: a statement of stmts is
// closed (COM_STMT_CLOSE, which has no answer), a slot is prepared again with another text (PREPARE replaces
// what the name held), so the server never holds more than twice the hint per connection.

import (
	"context"
	"database/sql/driver"
	"errors"
	"strconv"

	"github.com/go-sql-driver/mysql"

	"github.com/CAFxX/sqlgen/genrt"
)

// MySQL errors of a statement prepared in a batch that ran nothing of it.
const (
	errTooManyPrepared  = 1461 // ER_MAX_PREPARED_STMT_COUNT_REACHED: the PREPARE failed (max_prepared_stmt_count)
	errUnknownStmt      = 1243 // ER_UNKNOWN_STMT_HANDLER: the EXECUTE names a statement the session does not hold
	errTiDBStmtNotFound = 8111 // TiDB's ErrStmtNotFound, its 1243
)

// slots are the statements a connection keeps prepared for its batches, one name per slot (sqlgen_stmt<n>). The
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
	// session's): the connection prepares nothing more in its batches.
	off bool
}

type slot struct {
	name      string
	text      string // "" while free
	confirmed bool
	batch     uint64 // the last batch that used it
	prepOp    int    // in that batch: the operation whose PREPARE defines it
	used      uint64
}

func newSlots() *slots { return &slots{byText: map[string]*slot{}} }

// begin starts planning a batch.
func (s *slots) begin() {
	s.batch++
	s.pending = s.pending[:0]
}

// Plan implements genrt.MySQLPreparer.
func (s *slots) Plan(op int, text string, limit int) (name string, prepare, ok bool) {
	if s.off || limit <= 0 {
		return "", false, false
	}
	e := s.byText[text]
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

// take returns a slot for a text the connection does not hold: a new one below limit, else the least recently used
// one the batch does not use; nil when every slot is the batch's.
func (s *slots) take(limit int) *slot {
	if len(s.all) < limit {
		e := &slot{name: "sqlgen_stmt" + strconv.Itoa(len(s.all))}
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
			s.off = true
			return nil
		}
	}
	if s.byText == nil {
		s.byText = map[string]*hotStmt{}
	}
	st, err := prepareOn(ctx, dc, query)
	if err != nil {
		if myErrNumber(err) == errTooManyPrepared {
			s.off = true
		} else {
			s.byText[query] = &hotStmt{used: s.tick}
		}
		return nil
	}
	s.byText[query] = &hotStmt{stmt: st, used: s.tick}
	genrt.NoteInbandPrepare(ctx)
	return st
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
