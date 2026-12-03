package rt

// A statement goes stale when the server no longer accepts what it, or the driver, keeps for its text: a
// schema change altered the result type of a prepared plan (the PostgreSQL family; MySQL, MariaDB, TiDB and
// SQLite plan again by themselves), or the prepared statement is gone (a pooler, DEALLOCATE ALL). Such a
// plan is kept per connection, by the runtime (Tier 2) and by drivers that cache by text (pgx), so the
// statement is given a new text, which no connection holds anything for.

import (
	"errors"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

// isStaleStatement reports whether err says that the server rejected a stale statement before running it.
// An error raised inside a function (it has a context) is not one: the statement did start.
func isStaleStatement(err error) bool {
	var st interface{ SQLState() string }
	if !errors.As(err, &st) {
		return false
	}
	switch st.SQLState() {
	case "26000": // invalid_sql_statement_name
	case "0A000": // feature_not_supported covers many things: only the plan cache's own complaint
		if errorField(st, "Routine") != "RevalidateCachedQuery" && // not translated, unlike the message
			!strings.Contains(err.Error(), "cached plan must not change result type") {
			return false
		}
	default:
		return false
	}
	return errorField(st, "Where") == ""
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

// replanText returns text with the marker of the n-th replacement, in place of an earlier one.
func replanText(text string, n uint64) string {
	return unplannedText(text) + replanMarker + strconv.FormatUint(n, 10) + " */"
}

// unplannedText returns text without a replacement marker.
func unplannedText(text string) string {
	if i := strings.LastIndex(text, replanMarker); i >= 0 && strings.HasSuffix(text, " */") {
		return text[:i]
	}
	return text
}

// replaceStale deals with err, the failure of the statement variant key, run as text (the prepared statement
// ms, or unprepared when ms is nil). When err says the statement is stale, its prepared statement is evicted,
// the variant gets a new text and every cached parameter description is dropped. Outside a transaction it
// returns that text: nothing ran, and the call is to be made again with it, once. In a transaction (tc) the
// error is the caller's; tc lets go of the stale statement.
func (c *StmtCache) replaceStale(tc *TxStmtCache, key VariantKey, ms *ManagedStmt, text string, err error) (string, bool) {
	if c == nil || c.closed.Load() || !isStaleStatement(err) {
		return "", false
	}
	if ms != nil {
		text = ms.text
	}
	next := replanText(text, c.invalidations.Add(1))
	c.forgetParamTypes()

	var h uint64
	exact := key.IsExact()
	var mapText string
	if exact {
		h = key.hash()
	} else {
		mapText = unplannedText(text)
		h = hashString(mapText)
	}
	sh := &c.shards[h&(numCacheShards-1)]
	var demoted *ManagedStmt
	sh.mu.Lock()
	if e := sh.lookupLocked(exact, key, mapText); e != nil {
		if e.text == text {
			e.text = next
		} else {
			next = e.text // a concurrent call replaced it already
		}
		if cur := e.ms.Load(); cur != nil && (cur == ms || cur.text != e.text) {
			demoted = sh.demoteToPartialLocked(e, c)
		}
	}
	sh.mu.Unlock()
	_ = demoted.Release()

	if tc != nil {
		tc.forget(ms)
		return "", false
	}
	return next, true
}

// forget releases tc's hold on the stale statement ms, so that it can be closed before the transaction ends
// (database/sql keeps it open for as long as the transaction's own handle of it is).
func (tc *TxStmtCache) forget(ms *ManagedStmt) {
	if ms == nil {
		return
	}
	tc.mu.Lock()
	defer tc.mu.Unlock()
	if _, ok := tc.byBase[ms]; !ok {
		return
	}
	delete(tc.byBase, ms)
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
