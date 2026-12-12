package genrt

// A statement goes stale when the server no longer accepts what it, or the driver, keeps for its text: a
// schema change altered the result type of a prepared plan (the PostgreSQL family; MySQL, MariaDB, TiDB and
// SQLite plan again by themselves), or the prepared statement is gone (a pooler, DEALLOCATE ALL). Such a
// plan is kept per connection, by the runtime (Tier 2) and by drivers that cache by text (pgx), so the
// statement is given a new text, which no connection holds anything for.

import (
	"cmp"
	"errors"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
)

const replanMarker = "\n/* sqlgen:replan "

// replans numbers the replacement texts: caches can share a connection, directly or through a pooler, so no
// two of them may produce the same text. It starts anywhere for the sake of other processes, and of the
// ones before this one, behind such a pooler.
var replans = func() *atomic.Uint64 {
	n := new(atomic.Uint64)
	n.Store(rand.Uint64() >> 1)
	return n
}()

// replanText returns a new replacement text for the statement sql. The text is only ever made from the
// statement itself and never taken apart: whatever it contains, a comment like the marker included, is the
// caller's.
func replanText(sql string) string {
	return sql + replanMarker + strconv.FormatUint(replans.Add(1), 10) + " */"
}

// maxReplaced bounds cacheShard.replaced; a full map is emptied (a variant that then leaves the cache and
// goes stale again is replaced again).
const maxReplaced = 128

// textLocked is what to send for the statement sql: sql itself, or its replacement once it went stale. It
// is kept apart from the cache entries, which come and go.
func (s *cacheShard) textLocked(sql string) string {
	if text, ok := s.replaced[sql]; ok {
		return text
	}
	return sql
}

// replaceStale deals with err, the failure of the statement variant key (rendered by desc, dialect and in),
// run as text (the prepared statement ms, or unprepared when ms is nil). When err says the statement is
// stale, its prepared statement is evicted, the variant gets a new text and every cached parameter
// description is dropped. Outside a transaction, and when err proves that nothing ran, it returns that text:
// the call is to be made again with it, once. Otherwise the error is the caller's; a transaction (tc) lets
// go of the stale statement.
func (c *StmtCache) replaceStale(tc *TxStmtCache, key VariantKey, ms *ManagedStmt, text string, err error,
	desc *QueryDescriptor, dialect Dialect, in *RenderInput,
) (string, bool) {
	stale, unexecuted := staleStatement(err)
	if c == nil || c.closed.Load() || !stale {
		return "", false
	}
	if ms != nil {
		text = ms.text
	}
	next := c.replaceText(key, BuildComposedSQL(desc, in, dialect), ms, text)
	if tc != nil {
		tc.forget(ms)
		return "", false
	}
	return next, unexecuted
}

// replaceText gives the statement sql, keyed by key (by sql itself when key is not exact), that went stale as text
// (or as the prepared statement ms) a new text and returns it: its prepared statement is evicted and every cached
// parameter description is dropped.
func (c *StmtCache) replaceText(key VariantKey, sql string, ms *ManagedStmt, text string) string {
	c.invalidations.Add(1)
	c.forgetParamTypes()

	var h uint64
	exact := key.isExact()
	if exact {
		h = key.hash()
	} else {
		h = hashString(sql)
	}
	sh := &c.shards[h&(numCacheShards-1)]
	var demoted *ManagedStmt
	sh.mu.Lock()
	e := sh.lookupLocked(exact, key, sql)
	next := sh.textLocked(sql)
	if e != nil {
		next = e.text
	}
	replacing := next == text || next == sql // else a concurrent call replaced it already
	if replacing {
		next = replanText(sql)
		if sh.replaced == nil || len(sh.replaced) >= maxReplaced {
			sh.replaced = make(map[string]string)
		}
		sh.replaced[sql] = next
	}
	if e != nil {
		e.text = next
		// The stale statement is demoted, its *sql.Stmt or its in-band mark alike: the new text is a statement
		// nobody prepared, promoted again by the policy like any other, so both modes keep the same stats. (What
		// a concurrent call that replaced it already promoted again for the new text stays.)
		cur := e.ms.Load()
		if cur != nil && (cur == ms || cur.text != next) || cur == nil && e.hot() && replacing {
			demoted = sh.demoteToPartialLocked(e, c)
		}
	}
	sh.mu.Unlock()
	_ = demoted.Release()
	return next
}

// replaceStaleWire deals with err, the failure of a batch a wire driver ran: when the operation that failed was
// sent prepared (PipelineOp.Prepare) and err says that its statement went stale, the statement gets a new text
// (replaceStale; for a text rendered for the batch, that text's own, see hintRendered), for which no connection
// holds anything, and it reports true. A batch that failed in a transaction of the driver's own, ahead of its
// COMMIT, was rolled back as a whole (an outcome the COMMIT may have changed comes as a *CommitError or
// ErrCommittedResultUnreadable, never here): it may be sent once more.
func (c *StmtCache) replaceStaleWire(ops []PipelineOp, dialect Dialect, err error) bool {
	var commit *CommitError
	if c == nil || err == nil || errors.As(err, &commit) || errors.Is(err, ErrCommittedResultUnreadable) {
		return false
	}
	if stale, _ := staleStatement(err); !stale {
		return false
	}
	for i := range ops {
		op := &ops[i]
		if op.Err == nil || op.Prepare <= 0 {
			continue
		}
		switch {
		case op.plain():
			c.replaceStale(nil, op.key, nil, op.SQL, err, op.Desc, dialect, &op.Input)
		case !c.closed.Load(): // the rendering, a slice of its batch's text, is kept as a key of the shard's replacements
			c.replaceText(renderedKey, strings.Clone(cmp.Or(op.renderedSQL, op.SQL)), nil, op.SQL)
		}
		return true
	}
	return false
}

// forgetFailed forgets the transaction's handle of ms after a statement of a nested transaction failed on it:
// the handle may have failed to be prepared, which database/sql remembers, and the transaction may go on.
func (tc *TxStmtCache) forgetFailed(ms *ManagedStmt) {
	if tc.scope.up != nil {
		tc.forget(ms)
	}
}

// forget releases tc's hold on the stale statement ms, so that it can be closed before the transaction ends
// (database/sql keeps it open for as long as the transaction's own handle of it is).
func (tc *TxStmtCache) forget(ms *ManagedStmt) {
	if ms == nil {
		return
	}
	tc = tc.stmts()
	tc.mu.Lock()
	defer tc.mu.Unlock()
	if _, ok := tc.byBase[ms]; !ok {
		return
	}
	delete(tc.byBase, ms)
	tc.unhold(ms)
}

// unhold releases one acquisition of ms that tc's transaction holds, if it still holds one.
func (tc *TxStmtCache) unhold(ms *ManagedStmt) {
	tc.state.mu.Lock()
	held := false
	for i, h := range tc.state.heldMS {
		if h == ms {
			tc.state.heldMS = slices.Delete(tc.state.heldMS, i, i+1)
			held = true
			break
		}
	}
	tc.state.mu.Unlock()
	if held {
		_ = ms.Release()
	}
}
