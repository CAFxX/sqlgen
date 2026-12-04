package rt

// A statement goes stale when the server no longer accepts what it, or the driver, keeps for its text: a
// schema change altered the result type of a prepared plan (the PostgreSQL family; MySQL, MariaDB, TiDB and
// SQLite plan again by themselves), or the prepared statement is gone (a pooler, DEALLOCATE ALL). Such a
// plan is kept per connection, by the runtime (Tier 2) and by drivers that cache by text (pgx), so the
// statement is given a new text, which no connection holds anything for.

import (
	"errors"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
)

// staleRoutines names, per SQLSTATE of a stale statement, the PostgreSQL routines that raise it while
// looking a statement or its plan up, before anything of it runs.
var staleRoutines = map[string][]string{
	"0A000": {"RevalidateCachedQuery"},                       // the plan cache: the result type changed
	"26000": {"FetchPreparedStatement", "exec_bind_message"}, // the prepared statement is gone
}

// staleStatement classifies err. stale: it looks like the complaint about a stale statement (the SQLSTATE,
// and for 0A000, which covers many things, the plan cache's own), so that the statement is not to be used
// again. unexecuted: it also proves that the server rejected the statement before running it, which takes
// the routine that raised it. The code and message alone do not: a procedure that committed some work may
// raise them (CockroachDB reports nothing that tells the two apart). An error raised inside a function (it
// has a context) is neither: the statement did start.
func staleStatement(err error) (stale, unexecuted bool) {
	var st interface{ SQLState() string }
	if !errors.As(err, &st) {
		return false, false
	}
	state := st.SQLState()
	routines, ok := staleRoutines[state]
	if !ok || errorField(st, "Where") != "" {
		return false, false
	}
	unexecuted = slices.Contains(routines, errorField(st, "Routine")) // unlike the message, never translated
	stale = unexecuted || state == "26000" || strings.Contains(err.Error(), "cached plan must not change result type")
	return stale, unexecuted
}

// isRejectedUnexecuted reports whether err proves that a stale statement was rejected before running.
func isRejectedUnexecuted(err error) bool {
	_, unexecuted := staleStatement(err)
	return unexecuted
}

// errorField returns the string field name of the driver error e (pgconn.PgError, pq.Error: types the
// runtime does not import), "" when it has none. Only used on error paths.
func errorField(e any, name string) string {
	v := reflect.ValueOf(e)
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return ""
	}
	if f := v.FieldByName(name); f.IsValid() && f.Kind() == reflect.String {
		return f.String()
	}
	return ""
}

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
	sql := BuildComposedSQL(desc, in, dialect)
	c.invalidations.Add(1)
	c.forgetParamTypes()

	var h uint64
	exact := key.IsExact()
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
	if next == text || next == sql { // else a concurrent call replaced it already
		next = replanText(sql)
		if sh.replaced == nil || len(sh.replaced) >= maxReplaced {
			sh.replaced = make(map[string]string)
		}
		sh.replaced[sql] = next
	}
	if e != nil {
		e.text = next
		if cur := e.ms.Load(); cur != nil && (cur == ms || cur.text != next) {
			demoted = sh.demoteToPartialLocked(e, c)
		}
	}
	sh.mu.Unlock()
	_ = demoted.Release()

	if tc != nil {
		tc.forget(ms)
		return "", false
	}
	return next, unexecuted
}

// forgetFailed forgets the transaction's handle of ms after a statement of a nested transaction failed on it:
// the handle may have failed to be prepared, which database/sql remembers, and the transaction goes on behind
// the rollback to the savepoint.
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
