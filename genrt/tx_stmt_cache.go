package genrt

// Prepared statement handles: ManagedStmt, the reference-counted statement of the cache, and TxStmtCache, the
// statements one view of a transaction derives from them.

import (
	"context"
	"database/sql"
	"errors"
	stdruntime "runtime"
	"sync"
	"sync/atomic"
)

// ManagedStmt wraps a *sql.Stmt with atomic reference counting so concurrent
// callers and open transactions never observe a closed statement on demotion.
type ManagedStmt struct {
	stmt *sql.Stmt
	text string // the SQL stmt was prepared from
	refs atomic.Int32
}

func newManagedStmt(stmt *sql.Stmt, initialRefs int32) *ManagedStmt {
	m := &ManagedStmt{stmt: stmt}
	m.refs.Store(initialRefs)
	return m
}

// acquire increments the reference count if the statement is still alive (refs > 0).
func (m *ManagedStmt) acquire() bool {
	for {
		cur := m.refs.Load()
		if cur <= 0 {
			return false
		}
		if m.refs.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// Release decrements the reference count and closes the underlying *sql.Stmt when it hits 0.
// Release is a no-op if m is nil.
func (m *ManagedStmt) Release() error {
	if m == nil {
		return nil
	}
	next := m.refs.Add(-1)
	if next == 0 && m.stmt != nil {
		return m.stmt.Close()
	}
	return nil
}

// closeRows closes rows (if non-nil) and releases ms (if non-nil).
func closeRows(rows *sql.Rows, ms *ManagedStmt) {
	if rows != nil {
		_ = rows.Close()
	}
	if ms != nil {
		_ = ms.Release()
	}
}

// ReleaseRows ends the call whose rows *rows are (call: its state, Query's): it closes them and releases the call's
// prepared statement, then clears both, so that a later call is a no-op. err is what ended the iteration (a row
// that could not be scanned), nil when the rows did. Generated iterators defer it (covering a panic in the caller's
// loop body) and also call it explicitly to release the connection before an error is handed to the caller. In a
// transaction (tc, nil outside one) it observes what ended the iteration, or what closing the rows early surfaced
// (see observeRead).
func ReleaseRows(tc *TxStmtCache, engine Engine, rows **sql.Rows, call *Call, err error) {
	r, m, u := *rows, call.ms, call.u
	*rows, call.ms, call.u = nil, nil, nil
	if r != nil && (tc != nil || u != nil) {
		closeErr, readErr := r.Close(), r.Err()
		if tc != nil {
			_ = tc.observeRead(engine, closeErr)
			_ = tc.observeRead(engine, readErr)
		}
		if err == nil {
			err = readErr
		}
	}
	closeRows(r, m)
	if u != nil {
		u.endCall(call.rows, err)
	}
}

type txState struct {
	mu     sync.Mutex
	heldMS []*ManagedStmt
	closed bool

	tx    *sql.Tx
	scope *txScope // own, or the one every TxStmtCache of tx shares in the registry (txScopes)
	own   txScope
	// registered: this TxStmtCache holds a reference to scope in the registry. Guarded by mu.
	registered bool
}

func (st *txState) releaseAll() {
	st.mu.Lock()
	if st.closed {
		st.mu.Unlock()
		return
	}
	st.closed = true
	held, registered := st.heldMS, st.registered
	st.heldMS = nil
	st.mu.Unlock()

	for _, ms := range held {
		_ = ms.Release()
	}
	if registered {
		releaseScope(st.tx, st.scope)
	}
}

// TxStmtCache caches transaction-scoped *sql.Stmt handles bound via tx.StmtContext
// and holds a reference to each underlying ManagedStmt until the transaction ends.
type TxStmtCache struct {
	tx     *sql.Tx
	mu     sync.Mutex
	byBase map[*ManagedStmt]*sql.Stmt
	state  *txState
	scope  *txScope // the level its work belongs to: state.scope, or a nested one
	// owner holds the statements of the cache of a nested transaction, which keeps none of its own: nil
	// otherwise.
	owner *TxStmtCache
	// expired: the sqlgen.Tx over this cache ended (its InTx attempt, or its Close): refuse all work.
	expired atomic.Bool
}

// NewTxStmtCache creates a transaction statement cache for tx and registers a GC
// cleanup fallback in case the caller used WithTx manually without InTx. Its work belongs to the level current
// in the transaction now: the innermost nested transaction open in it.
func NewTxStmtCache(tx *sql.Tx) *TxStmtCache {
	if tx == nil {
		panic("sqlgen: WithTx of a nil *sql.Tx (Tx() is nil on a *Queries that is not in a transaction)")
	}
	tc := registerTxStmtCache(tx)
	tc.scope.root().handOut() // whoever passed tx has it
	return tc
}

// registerTxStmtCache makes a cache whose scope is the one the registry holds for tx.
func registerTxStmtCache(tx *sql.Tx) *TxStmtCache {
	state := &txState{tx: tx, registered: true}
	state.scope = acquireScope(tx, &state.own)
	tc := newTxStmtCache(state)
	tc.scope = state.scope.innermost()
	return tc
}

// newRegisteredTxStmtCache is the cache of a transaction the generated InTx begins and ends. Its scope is in
// the registry, where the views other packages make with WithTx find it.
func newRegisteredTxStmtCache(tx *sql.Tx) *TxStmtCache {
	tc := registerTxStmtCache(tx)
	tc.scope.managed = true // before the callback can see it
	return tc
}

// newFieldTxStmtCache is the cache of a transaction sqlgen.DB's InTx begins and ends. Its scope is its own:
// whoever shares the transaction is handed the Tx that holds it (or gets the *sql.Tx from it, see publish).
func newFieldTxStmtCache(tx *sql.Tx) *TxStmtCache {
	state := &txState{tx: tx}
	state.own.managed = true
	state.own.expires = true
	state.scope = &state.own
	return newTxStmtCache(state)
}

// newPrivateTxStmtCache is NewTxStmtCache for a transaction the runtime began around one pipeline and shows
// to nobody: whatever fails rolls it back at once, so there is nothing to remember or to share.
func newPrivateTxStmtCache(tx *sql.Tx) *TxStmtCache {
	state := &txState{tx: tx}
	state.own.private = true
	state.scope = &state.own
	return newTxStmtCache(state)
}

func newTxStmtCache(state *txState) *TxStmtCache {
	tc := &TxStmtCache{
		tx:     state.tx,
		byBase: make(map[*ManagedStmt]*sql.Stmt, 8),
		state:  state,
		scope:  state.scope,
	}
	stdruntime.AddCleanup(tc, (*txState).releaseAll, state)
	return tc
}

// publish puts tc's scope in the registry, once, unless tc was closed.
func (tc *TxStmtCache) publish() {
	st := tc.state
	st.mu.Lock()
	defer st.mu.Unlock()
	if !st.closed && !st.registered {
		publishScope(st.tx, st.scope)
		st.registered = true
	}
}

// end closes the cache of a transaction the runtime is about to end. A sqlgen.Tx expires with it.
func (tc *TxStmtCache) end() {
	if tc.scope.expires {
		tc.expired.Store(true)
	}
	_ = tc.Close()
}

// Tx returns the underlying *sql.Tx, handing it out: while a nested transaction is open, its savepoint is sent
// first, so that what the caller runs on it is part of that one.
func (tc *TxStmtCache) Tx() *sql.Tx {
	if tc.scope != nil {
		tc.expose()
	}
	return tc.tx
}

// stmtFromManaged returns a transaction-bound *sql.Stmt for ms, acquiring a reference
// on ms for the lifetime of tc on first use within the transaction.
func (tc *TxStmtCache) stmtFromManaged(ctx context.Context, ms *ManagedStmt) (*sql.Stmt, error) {
	tc = tc.stmts()
	tc.mu.Lock()
	defer tc.mu.Unlock()

	tc.state.mu.Lock()
	if tc.state.closed {
		tc.state.mu.Unlock()
		return nil, errors.New("sqlgen: transaction statement cache is closed")
	}
	if txStmt, ok := tc.byBase[ms]; ok {
		tc.state.mu.Unlock()
		return txStmt, nil
	}
	if !ms.acquire() {
		tc.state.mu.Unlock()
		return nil, errors.New("sqlgen: managed statement already released")
	}
	tc.state.heldMS = append(tc.state.heldMS, ms)
	tc.state.mu.Unlock()

	txStmt := tc.tx.StmtContext(ctx, ms.stmt)
	if ctx.Err() != nil { // it may carry the context's error for good: it is this call's own
		tc.unhold(ms) // the caller holds ms for as long as it uses the statement
		return txStmt, nil
	}
	tc.byBase[ms] = txStmt
	return txStmt, nil
}

// Close deterministically releases all held ManagedStmt references for this transaction.
func (tc *TxStmtCache) Close() error {
	if tc == nil || tc.state == nil || tc.owner != nil { // a nested transaction's holds nothing

		return nil
	}
	tc.state.releaseAll()
	tc.mu.Lock()
	clear(tc.byBase)
	tc.mu.Unlock()
	return nil
}
