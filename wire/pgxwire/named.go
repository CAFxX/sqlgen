package pgxwire

// Hot statements as named prepared statements. The runtime tells which statements of a batch are hot
// (genrt.PipelineOp.Prepare, also the number of statements a connection may keep prepared); the driver sends
// such a statement prepared, in the batch's one write and without a round trip of its own: on its first use on
// a connection as Close(name) Parse(name) Describe(name) right before its Bind (placed there, never hoisted to the
// head of the batch, so that the statements ahead of it, a CREATE TEMP TABLE or a SET search_path, have run
// when the server resolves its names), and afterwards as Bind(name) alone. The Close makes the Parse succeed
// whatever the server holds under the name.
//
// namedStmts is what a connection holds, and the invariants every change keeps:
//   - the name is a hash of the exact text, but a statement is only bound by name when the server confirmed
//     holding that very text under it on this connection: its ParseComplete was read and no Close of it since.
//     Wrong SQL can therefore not run, a hash collision included (byName then holds the other text, which the
//     Parse replaces).
//   - every name the server may hold is in byName or closing, and byName never holds more than the hint: the
//     names evicted from it are closed at the head of the batch that evicts them, ahead of any Parse.
//   - an answer that was not read changes nothing that is relied upon: a statement whose Parse went unanswered
//     is not confirmed (it is sent with Close and Parse again), a Close that went unanswered is sent again.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/CAFxX/sqlgen/genrt"
)

// namedStmts is a connection's state of named statements (one goroutine at a time uses a connection).
type namedStmts struct {
	// unnamed sends every statement unnamed: the server may answer for a prepared statement with the result types it
	// had when it was prepared while it returns the values of a later schema's types, without an error (CockroachDB:
	// a column widened from INT4 to BIGINT is still described as INT4, a REAL turned DOUBLE PRECISION as REAL, which
	// decodes rounded), so only a statement parsed and described afresh has the types of its values.
	unnamed bool
	byText  map[string]*namedStmt
	byName  map[string]*namedStmt
	closing []string // names to close at the head of the next batch
	batch   uint64   // numbers the batches: a statement the current one uses is not evicted
	tick    uint64   // orders the uses, for eviction
	// nameOf names a text; a field so that tests can make names collide.
	nameOf func(text string) string
}

// namedStmt is a statement the connection prepares under name.
type namedStmt struct {
	name, text string
	confirmed  bool   // the server holds text under name: its ParseComplete was read, and no CloseComplete since
	batch      uint64 // the last batch that used it
	parseSeg   int    // in that batch: the segment of its latest Parse, or -1 when it was only bound
	used       uint64 // when it was last used
}

// newNamedStmts returns the state of a connection that has prepared nothing yet; with unnamed it never prepares.
func newNamedStmts(unnamed bool) *namedStmts {
	return &namedStmts{unnamed: unnamed, byText: map[string]*namedStmt{}, byName: map[string]*namedStmt{}, nameOf: stmtName}
}

// stmtName names the statement text: a 128-bit hash, so that a name stands for its text across connections and
// statement caches, a stale replacement text (genrt) gets a new one, and it fits in NAMEDATALEN.
func stmtName(text string) string {
	sum := sha256.Sum256([]byte(text))
	return "sqlgen_" + hex.EncodeToString(sum[:16])
}

// begin starts planning a batch.
func (s *namedStmts) begin() {
	if s != nil {
		s.batch++
	}
}

// plan decides how the batch being planned sends text, in its segment seg, for an operation with the hint
// prepare: name is empty to send it unnamed, and parse tells whether Close and Parse of name go right before its
// Bind. A statement is sent unnamed when it is not hot, when the connection prepares nothing (unnamed), when the hint
// leaves no room (every statement held is used by the batch, or too many Closes are still pending), or when another
// text of the batch has its name.
func (s *namedStmts) plan(text string, prepare, seg int) (name string, parse bool) {
	if s == nil || s.unnamed || prepare <= 0 {
		return "", false
	}
	e := s.byText[text]
	if e == nil {
		n := s.nameOf(text)
		if e = s.byName[n]; e != nil { // a collision: another text has the name, which the Parse takes over
			if e.batch == s.batch {
				return "", false
			}
			delete(s.byText, e.text)
			e.text, e.confirmed = text, false
		} else {
			if !s.makeRoom(prepare) {
				return "", false
			}
			e = &namedStmt{name: n, text: text}
			s.byName[n] = e
		}
		s.byText[text] = e
	}
	s.tick++
	e.used = s.tick
	switch {
	case e.batch != s.batch: // its first use in the batch
		e.batch = s.batch
		if e.confirmed {
			e.parseSeg = -1
			return e.name, false
		}
	case e.parseSeg == -1 || e.parseSeg == seg:
		// Held before the batch and only bound since, or parsed ahead of it in the same segment, which an error
		// would have skipped to its end. A Parse in an earlier segment may have been skipped: parse it again.
		return e.name, false
	}
	e.parseSeg = seg
	return e.name, true
}

// makeRoom evicts the least recently used statements the batch does not use until fewer than limit are held,
// unless as many Closes are pending already. It reports whether there is room for one more.
func (s *namedStmts) makeRoom(limit int) bool {
	for len(s.byName) >= limit {
		if len(s.closing) >= limit {
			return false
		}
		var lru *namedStmt
		for _, e := range s.byName {
			if e.batch != s.batch && (lru == nil || e.used < lru.used) {
				lru = e
			}
		}
		if lru == nil {
			return false
		}
		s.drop(lru)
	}
	return true
}

// drop forgets e and closes its name at the head of the next batch.
func (s *namedStmts) drop(e *namedStmt) {
	delete(s.byName, e.name)
	delete(s.byText, e.text)
	s.closing = append(s.closing, e.name)
}

// forget drops every statement: the server may have lost them (DEALLOCATE ALL, DISCARD ALL) or holds one whose
// plan no longer fits (a changed result type). Closing a name the server does not hold is no error.
func (s *namedStmts) forget() {
	for _, e := range s.byName {
		s.drop(e)
	}
}

// takeClosing returns the names to close at the head of the batch being sent; those whose CloseComplete is not
// read go back with closeFailed.
func (s *namedStmts) takeClosing() []string {
	if s == nil {
		return nil
	}
	// A name the connection uses again (plan took it back after a Close of it failed) is not closed: its
	// Parse, if any, is preceded by its own Close.
	names := slices.DeleteFunc(s.closing, func(name string) bool { return s.byName[name] != nil })
	s.closing = nil
	return names
}

func (s *namedStmts) closeFailed(names ...string) { s.closing = append(s.closing, names...) }

// closed records the CloseComplete of the Close sent ahead of the Parse of name.
func (s *namedStmts) closed(name string) {
	if e := s.byName[name]; e != nil {
		e.confirmed = false
	}
}

// parsed records the ParseComplete of text under name, and counts it (CacheStats.InbandPrepares) for the call whose
// context is ctx. The statement is one the batch uses, which nothing evicts or takes over before the batch's
// answers are read (forget waits for them).
func (s *namedStmts) parsed(ctx context.Context, name, text string) {
	if e := s.byName[name]; e != nil && e.text == text {
		e.confirmed = true
		genrt.NoteInbandPrepare(ctx)
	}
}

// staleNamed reports whether err, the failure of a named statement, says that the server no longer holds what
// the connection believes: the name is unknown (26000, after DEALLOCATE ALL or DISCARD ALL), or its plan no
// longer fits (0A000 from the plan cache, "cached plan must not change result type", after a schema change).
// It is the classification of genrt's staleStatement: an error raised inside a function (it has a context) is
// the function's, and any other 0A000 is a feature the statement uses, which preparing it again cannot fix.
func staleNamed(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Where != "" {
		return false
	}
	return pgErr.Code == "26000" || pgErr.Code == "0A000" && (pgErr.Routine == "RevalidateCachedQuery" ||
		strings.Contains(pgErr.Message, "cached plan must not change result type"))
}
