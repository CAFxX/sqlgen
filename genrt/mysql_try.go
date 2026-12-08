package genrt

// Try blocks in a batch of the MySQL flavor (mysqlwire): MySQL, MariaDB and TiDB.
//
// A verdict is never a server error on this flavor (mysql_wire.go): it is recorded in a session variable, and
// what may not run after it is gated off. A Try block gets a variable of its own, @sqlgen_t<n>, which says how
// far block n has come, and its body records the verdicts it catches there instead of in @sqlgen_f:
//
//	SET @sqlgen_p=-1; SET @sqlgen_t<n>=IF(<the block runs>,-1,-2); [SET @sqlgen_u<n>=0;] SAVEPOINT sqlgen_sp_t<n>b;
//	  <body>: every statement gated on @sqlgen_t<n>=-1; a verdict sets @sqlgen_t<n> to the operation's index
//	  (len(ops) + its index for an unresolved forwarded value, whose ID goes to @sqlgen_u<n>)
//	SET @sqlgen_p=-1; SET @sqlgen_q=IF(@sqlgen_t<n>>=0,'ROLLBACK TO SAVEPOINT sqlgen_sp_t<n>b','DO 0');
//	PREPARE sqlgen_s FROM @sqlgen_q; EXECUTE sqlgen_s; DEALLOCATE PREPARE sqlgen_s;
//	RELEASE SAVEPOINT sqlgen_sp_t<n>b;
//	<Else>: every statement gated on @sqlgen_t<n>>=0
//
// After the block @sqlgen_t<n> is -1 when it committed, -2 when it did not run, and >= 0 when it was rolled
// back, which is what a condition over its outcome reads. A statement is gated on the blocks around it
// (mysqlScope): on each Else up to the innermost body, and on that body: a verdict that body catches can
// only come from the statements it contains, so the blocks around it have not changed since it began. User
// variables are not transactional: what the body recorded keeps its value after ROLLBACK TO, which nothing
// reads where the block may have been rolled back (try.go). A block whose body has no verdict to catch has no
// savepoint and no end: only its state.
//
// MySQL cannot prepare a savepoint statement (1295), so there the end prepares, when the block is to be undone,
// a text that is not SQL, the end's marker sg:<nonce>:<n> (mysqlTryMarker): the server answers 1064,
// quoting it, and stops the batch, leaving the transaction as it is. The driver recognises the error
// (MySQLBatch.TryResume: a quoted fragment is exactly the marker, and the batch stopped at the end of block n) and
// sends, in one more round trip, ROLLBACK TO SAVEPOINT and the rest of the batch from the RELEASE on. A batch
// therefore takes one round trip on MariaDB and TiDB, and on MySQL one more for each block that is rolled back. Any
// other error stops the batch as without blocks: the driver rolls the transaction back, and the pipeline fails
// with the error.
//
// No other error may be taken for an end. A 1064 of any other statement quotes up to 80 characters of the batch
// from where it failed, so the marker is never in the batch's text: the end builds it with
// CONCAT('sg:<nonce>:',<n>), where the nonce's colon is followed by a quote, not a digit. The nonce is
// random per batch (64 bits), so no value the batch carries and no statement of the caller's holds a marker
// either: the only text that is one is the value of @sqlgen_q, which only the end's PREPARE parses. The driver
// reports no count of the statements that ran (it skips those that return no rows), so the position TryResume
// checks is the result sets read and how far the batch has gone on: a second guard, not the first.
//
// The runtime then decides every outcome from the results by the walk the sequential executor takes
// (runBlock), as on the PostgreSQL flavor (try_wire.go).

import (
	"crypto/rand"
	"encoding/base64"
	"strconv"
	"strings"
)

// The states of a block in @sqlgen_t<n> other than a verdict (the index of the operation that failed).
const (
	tryRunningState = -1 // running, and after the block: committed
	tryNotRunState  = -2 // the If arms around it, or the blocks around it, did not let it run
)

// mysqlTryMarker begins the marker that the end of block n prepares, on a server that cannot prepare ROLLBACK TO
// SAVEPOINT, to stop the batch when the block is to be undone: sg:<nonce>:<n>, which is not SQL.
//
// The marker must stay short, 18 characters up to block 999: the server quotes up to 80 of them, but cuts the whole
// message at 512 bytes, and what comes before the quote can take nearly all of that: Russian messages
// (lc_messages) in a results' character set without Cyrillic (latin1, ascii) spell every letter as \04XX.
const mysqlTryMarker = "sg:"

// newMySQLTryMarker returns what the markers of a batch begin with: mysqlTryMarker, a nonce of the batch's own
// (64 random bits as 11 characters of URL-safe base64: no quote, no colon, no backslash) and a colon.
func newMySQLTryMarker() string {
	var nonce [8]byte
	_, _ = rand.Read(nonce[:]) // never fails (crypto/rand)
	return mysqlTryMarker + base64.RawURLEncoding.EncodeToString(nonce[:]) + ":"
}

// mysqlErrSyntax is the error number of a statement that is not SQL (ER_PARSE_ERROR).
const mysqlErrSyntax = 1064

// mysqlTryVar names the session variable kind ('t': the state, 'u': the ID of an unresolved forwarded value
// the block caught) of block n.
func mysqlTryVar(kind byte, n int) string {
	return "@sqlgen_" + string(kind) + strconv.Itoa(n)
}

// mysqlScope returns the condition under which what was queued at r runs as far as the Try blocks around it say
// ("" outside every block): each Else around it, up to the innermost body around it, says that its block was
// rolled back, and that body that it has not failed so far.
func mysqlScope(r blockRef) string {
	var b strings.Builder
	for ; r.b != nil; r = r.b.at {
		if b.Len() > 0 {
			b.WriteString(" AND ")
		}
		b.WriteString(mysqlTryVar('t', r.b.num))
		if !r.alt {
			b.WriteString("=" + strconv.Itoa(tryRunningState))
			break
		}
		b.WriteString(">=0")
	}
	return b.String()
}

// mysqlScopeTerms bounds the number of terms of the scope of op (mysqlScope).
func mysqlScopeTerms(op *PipelineOp) int {
	n := 0
	for r := op.tries.placeOf(op.opIdx); r.b != nil; r = r.b.at {
		n++
	}
	return n
}

// writeMySQLBlockCond writes c, a condition over the outcome of a Try block bound by no operation (produceCond),
// as an expression over the blocks' states and the records of its other leaves.
func writeMySQLBlockCond(b *strings.Builder, c *PipelineCond, numBuf []byte) {
	switch c.kind {
	case CondAnd, CondOr:
		b.WriteByte('(')
		writeMySQLBlockCond(b, c.left, numBuf)
		if c.kind == CondAnd {
			b.WriteString(" AND ")
		} else {
			b.WriteString(" OR ")
		}
		writeMySQLBlockCond(b, c.right, numBuf)
		b.WriteByte(')')
	case CondNot:
		b.WriteString("NOT (")
		writeMySQLBlockCond(b, c.left, numBuf)
		b.WriteByte(')')
	case CondTryCommitted:
		b.WriteString(mysqlTryVar('t', c.block.num) + "=" + strconv.Itoa(tryRunningState))
	case CondTryRolledBack:
		b.WriteString(mysqlTryVar('t', c.block.num) + ">=0")
	default:
		// Every other leaf of a condition bound by no operation is recorded by its own (bindCond).
		b.WriteString("COALESCE(@sqlgen_")
		b.WriteByte(mysqlLeafKind)
		b.Write(strconv.AppendInt(numBuf, int64(c.recorded), 10))
		b.WriteString(",0)")
	}
}

// estimateMySQLTryBytes bounds what renderTries writes beyond the operations: the start and end of every block.
func estimateMySQLTryBytes(tr *tries) int {
	n := 0
	for _, b := range tr.blocks {
		n += 400 + 56*(gateUnits(b.gates)+b.depth+1)
	}
	return n
}

// The kinds of verdict a Try block catches (mysqlBatchRender.catches).
const (
	tryCatchesVerdict uint8 = 1 << iota // a failed assertion, an Abort or an unresolved forwarded value
	tryCatchesRef                       // an unresolved forwarded value
)

// renderTries renders the operations of the batch and the Try blocks among them, as runSpan runs them.
func (r *mysqlBatchRender) renderTries() error {
	if !r.o.Flavor.PreparesSavepoints {
		r.batch.tryEnds = make([]mysqlTryEnd, len(r.tr.blocks))
		r.batch.tryMarker = newMySQLTryMarker()
	}
	r.catches = make([]uint8, len(r.tr.blocks))
	for i := range r.ops {
		op := &r.ops[i]
		if !op.Decorators.IsAbort && op.Decorators.AssertRows < 0 && op.nRefs == 0 {
			continue
		}
		if c := r.tr.placeOf(op.opIdx).catcher(); c != nil {
			r.catches[c.num] |= tryCatchesVerdict
			if op.nRefs > 0 {
				r.catches[c.num] |= tryCatchesRef
			}
		}
	}
	end := r.ops[len(r.ops)-1].opIdx + 1 // the pipeline's operations, or those of its blocks if more
	for _, b := range r.tr.blocks {
		end = max(end, b.ops.end)
	}
	return r.span(0, end, 0, len(r.tr.blocks))
}

// span renders the operations [i, end) of the pipeline and the blocks [k, kEnd) among them.
func (r *mysqlBatchRender) span(i, end, k, kEnd int) error {
	for {
		if k < kEnd {
			if b := r.tr.blocks[k]; b.ops.begin == i {
				if err := r.block(b); err != nil {
					return err
				}
				i, k = b.ops.end, b.blocks.end
				continue
			}
		}
		if i >= end {
			return nil
		}
		if r.next < len(r.ops) && r.ops[r.next].opIdx == i { // otherwise operation i is a NoOp: nothing is sent for it
			if err := r.op(r.next); err != nil {
				return err
			}
			r.next++
		}
		i++
	}
}

// block renders block b, whose operations are next.
func (r *mysqlBatchRender) block(b *tryBlock) error {
	n, catches := b.num, r.catches[b.num]
	state, sp := mysqlTryVar('t', n), trySavepoint('b', n)
	r.b.WriteString("SET @sqlgen_p=-1;SET " + state + "=IF(")
	if m := (mysqlCursor{failGate: r.failGate, scope: r.scope}); m.failGate || m.scope != "" || len(b.gates) > 0 {
		m.writeGates(&r.b, b.gates, r.numBuf[:0])
	} else {
		r.b.WriteByte('1')
	}
	r.b.WriteString("," + strconv.Itoa(tryRunningState) + "," + strconv.Itoa(tryNotRunState) + ");")
	if catches&tryCatchesRef != 0 {
		r.b.WriteString("SET " + mysqlTryVar('u', n) + "=0;")
		r.batch.sum = append(r.batch.sum, sumCol{kind: sumTryFail, op: n}, sumCol{kind: sumTryRef, op: n})
	}
	if catches != 0 {
		r.b.WriteString("SAVEPOINT " + sp + ";")
	}
	at, scope := r.at, r.scope
	defer func() { r.at, r.scope = at, scope }()

	r.at = blockRef{b, false}
	r.scope = mysqlScope(r.at)
	if err := r.span(b.ops.begin, b.ops.alt, b.num+1, b.blocks.alt); err != nil {
		return err
	}
	if catches != 0 {
		undo := "'ROLLBACK TO SAVEPOINT " + sp + "'"
		if r.batch.tryEnds != nil {
			undo = "CONCAT('" + r.batch.tryMarker + "'," + strconv.Itoa(n) + ")" // never the marker itself: see above
		}
		r.b.WriteString("SET @sqlgen_p=-1;SET @sqlgen_q=IF(" + state + ">=0," + undo + ",'DO 0');" +
			"PREPARE sqlgen_s FROM @sqlgen_q;EXECUTE sqlgen_s;DEALLOCATE PREPARE sqlgen_s;")
		if r.batch.tryEnds != nil {
			r.batch.tryEnds[n] = mysqlTryEnd{sets: len(r.batch.sets), resume: r.b.Len()}
		}
		r.b.WriteString("RELEASE SAVEPOINT " + sp + ";")
	}

	r.at = blockRef{b, true}
	r.scope = mysqlScope(r.at)
	return r.span(b.ops.alt, b.ops.end, b.blocks.alt, b.blocks.end)
}

// TryResume reports whether the MySQL error (number, message) that stopped the batch, after sets of its result
// sets had been read, is the one with which the end of a Try block asks to be undone on a server that cannot
// prepare ROLLBACK TO SAVEPOINT (MySQLFlavor.PreparesSavepoints). If so it returns the text of the next round
// trip: the ROLLBACK TO SAVEPOINT that undoes the block, and the rest of the batch, which is shorter than the
// batch. at is where in SQL the batch went on in the round trip that failed (0 for the first), and next where it
// goes on in the returned one: a batch goes on at most once past each block.
func (m *MySQLBatch) TryResume(number uint16, message string, sets, at int) (sql string, next int, ok bool) {
	if number != mysqlErrSyntax || m.tryEnds == nil {
		return "", 0, false
	}
	n, ok := mysqlTryEndOf(message, m.tryMarker)
	if !ok || n >= len(m.tryEnds) {
		return "", 0, false
	}
	e := m.tryEnds[n]
	if e.resume <= at || e.sets != sets {
		return "", 0, false // not where the batch stopped: not raised by the end of block n
	}
	return "ROLLBACK TO SAVEPOINT " + trySavepoint('b', n) + ";" + m.SQL[e.resume:], e.resume, true
}

// mysqlTryEndOf returns the block n whose end raised the syntax error message, in a batch whose markers begin with
// marker: the server quotes the text it could not parse (MySQL: near 'text'; TiDB: near "text"), in the language
// of the session (lc_messages: a translation may quote more, and put the fragment anywhere), so the end is the
// first quoted text that is exactly marker and n as the end renders it, wherever in the message. No other text
// the server could quote holds that (see the top of this file); the position is checked too (TryResume).
func mysqlTryEndOf(message, marker string) (n int, ok bool) {
	if marker == "" {
		return 0, false
	}
	for rest := message; ; {
		i := strings.Index(rest, marker)
		if i < 0 {
			return 0, false
		}
		start := i + len(marker)
		digits := rest[start:]
		digits = digits[:len(digits)-len(strings.TrimLeft(digits, "0123456789"))]
		end := start + len(digits)
		if i > 0 && end < len(rest) && (rest[i-1] == '\'' || rest[i-1] == '"') && rest[end] == rest[i-1] {
			n, err := strconv.Atoi(digits)
			if err == nil && strconv.Itoa(n) == digits {
				return n, true // as rendered: no leading zero, in range
			}
		}
		rest = rest[start:]
	}
}
