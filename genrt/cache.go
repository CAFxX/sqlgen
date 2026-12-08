package genrt

import (
	"context"
	"database/sql"
	"errors"
	stdruntime "runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	numCacheShards        = 16
	maxSinglePartialBytes = 256 * 1024 // 256 KB
)

// EntryState describes the cache residency tier of a statement variation.
type EntryState uint8

const (
	// StateAbsent indicates the variation is not present in either cache tier.
	StateAbsent EntryState = iota
	// StatePartial indicates the variation's rendered SQL string is cached in Tier 1.
	StatePartial
	// StatePrepared indicates the variation has an open *sql.Stmt cached in Tier 2.
	StatePrepared
)

type entryTier uint8

const (
	tierNone entryTier = iota
	tierPartialProb
	tierPartialProt
	tierPreparedProb
	tierPreparedProt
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

// ReleaseRows closes *rows and releases *ms, then clears both so that a later call is a no-op. Generated
// iterators defer it (covering a panic in the caller's loop body) and also call it explicitly to release the
// connection before an error is handed to the caller. In a transaction (tc, nil outside one) it observes what
// ended the iteration, or what closing the rows early surfaced (see observeRead).
func ReleaseRows(tc *TxStmtCache, engine Engine, rows **sql.Rows, ms **ManagedStmt) {
	r, m := *rows, *ms
	*rows, *ms = nil, nil
	if r != nil && tc != nil {
		_ = tc.observeRead(engine, r.Close())
		_ = tc.observeRead(engine, r.Err())
	}
	closeRows(r, m)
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

// tinyLFUSketch is a 4-bit Count-Min Sketch with 4,096 counters (256 uint64 words = 2 KB inline).
type tinyLFUSketch struct {
	table        [256]uint64
	additions    uint32
	sampleWindow uint32
}

func (s *tinyLFUSketch) init(sampleWindow uint32) {
	if sampleWindow < 512 {
		sampleWindow = 4096
	}
	s.sampleWindow = sampleWindow
}

func (s *tinyLFUSketch) increment(h uint64) uint8 {
	s.additions++
	if s.additions >= s.sampleWindow {
		for i := range s.table {
			s.table[i] = (s.table[i] >> 1) & 0x7777777777777777
		}
		s.additions = 0
	}
	var minVal uint8 = 15
	for i := uint(0); i < 4; i++ {
		idx := ((h >> (i * 12)) ^ (h * (uint64(i)*0x517cc1b727220a95 + 1))) & 4095
		wordIdx := idx >> 4
		shift := (idx & 15) << 2
		val := uint8((s.table[wordIdx] >> shift) & 0xF)
		if val < 15 {
			val++
			s.table[wordIdx] = (s.table[wordIdx] & ^(uint64(0xF) << shift)) | (uint64(val) << shift)
		}
		if val < minVal {
			minVal = val
		}
	}
	return minVal
}

func (s *tinyLFUSketch) estimate(h uint64) uint8 {
	var minVal uint8 = 15
	for i := uint(0); i < 4; i++ {
		idx := ((h >> (i * 12)) ^ (h * (uint64(i)*0x517cc1b727220a95 + 1))) & 4095
		wordIdx := idx >> 4
		shift := (idx & 15) << 2
		val := uint8((s.table[wordIdx] >> shift) & 0xF)
		if val < minVal {
			minVal = val
		}
	}
	return minVal
}

type cacheEntry struct {
	key       VariantKey
	sqlStr    string // the rendered variant
	text      string // what is sent for it: sqlStr, or a replacement once it went stale (replaceStale)
	hash      uint64
	stmtID    uint32
	shapeTag  uint64
	batchSize int
	exact     bool
	inMap     bool
	preparing bool
	tier      entryTier
	prev      *cacheEntry
	next      *cacheEntry
	ms        atomic.Pointer[ManagedStmt]
	fastSlot  *atomic.Pointer[ManagedStmt]
}

type entryList struct {
	head *cacheEntry
	tail *cacheEntry
	len  int
}

func (l *entryList) pushFront(e *cacheEntry, tier entryTier) {
	e.tier = tier
	e.prev = nil
	e.next = l.head
	if l.head != nil {
		l.head.prev = e
	} else {
		l.tail = e
	}
	l.head = e
	l.len++
}

func (l *entryList) remove(e *cacheEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		l.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		l.tail = e.prev
	}
	e.prev = nil
	e.next = nil
	e.tier = tierNone
	l.len--
}

type cacheShard struct {
	mu               sync.Mutex
	sketch           tinyLFUSketch
	byKey            map[VariantKey]*cacheEntry
	bySQL            map[string]*cacheEntry
	replaced         map[string]string // rendered statement -> its replacement text (replaceStale)
	partialProb      entryList
	partialProt      entryList
	preparedProb     entryList
	preparedProt     entryList
	maxPartial       int
	maxPartialProt   int
	maxPartialBytes  int
	partialBytes     int
	maxPrepared      int
	maxPreparedProt  int
	promoteThreshold uint8
	// preparingInBackground: a statement of the shard is being prepared in the background (tryPromoteLocked).
	preparingInBackground bool

	preparedHits   uint64
	partialHits    uint64
	misses         uint64
	promotions     uint64
	demotions      uint64
	evictions      uint64
	rejectedAdmits uint64
}

func (s *cacheShard) lookupLocked(exact bool, key VariantKey, sqlStr string) *cacheEntry {
	if exact {
		return s.byKey[key]
	}
	return s.bySQL[sqlStr]
}

func (s *cacheShard) insertMapLocked(e *cacheEntry) {
	if e.exact {
		s.byKey[e.key] = e
	} else {
		s.bySQL[e.sqlStr] = e
	}
	e.inMap = true
}

func (s *cacheShard) removeMapLocked(e *cacheEntry) {
	if !e.inMap {
		return
	}
	if e.exact {
		delete(s.byKey, e.key)
	} else {
		delete(s.bySQL, e.sqlStr)
	}
	e.inMap = false
}

// partialVictim returns the least-recently-used Tier-1 entry that may be evicted, or nil if there is none.
//
// Entries with preparing == true are skipped: tryPromoteLocked drops the shard lock while
// PrepareContext runs and keeps using the *cacheEntry afterwards, so that entry must neither be
// unlinked nor recycled in place for another variant in the meantime.
func (s *cacheShard) partialVictim() *cacheEntry {
	for _, l := range [2]*entryList{&s.partialProb, &s.partialProt} {
		for e := l.tail; e != nil; e = e.prev {
			if !e.preparing {
				return e
			}
		}
	}
	return nil
}

func (s *cacheShard) preparedVictim() *cacheEntry {
	if s.preparedProb.tail != nil {
		return s.preparedProb.tail
	}
	return s.preparedProt.tail
}

func (s *cacheShard) touchPartialLocked(e *cacheEntry) {
	switch e.tier {
	case tierPartialProt:
		if s.partialProt.head != e {
			s.partialProt.remove(e)
			s.partialProt.pushFront(e, tierPartialProt)
		}
	case tierPartialProb:
		s.partialProb.remove(e)
		if s.maxPartialProt > 0 {
			s.partialProt.pushFront(e, tierPartialProt)
			if s.partialProt.len > s.maxPartialProt {
				stepDown := s.partialProt.tail
				s.partialProt.remove(stepDown)
				s.partialProb.pushFront(stepDown, tierPartialProb)
			}
		} else {
			s.partialProb.pushFront(e, tierPartialProb)
		}
	}
}

func (s *cacheShard) touchPreparedLocked(e *cacheEntry) {
	switch e.tier {
	case tierPreparedProt:
		if s.preparedProt.head != e {
			s.preparedProt.remove(e)
			s.preparedProt.pushFront(e, tierPreparedProt)
		}
	case tierPreparedProb:
		s.preparedProb.remove(e)
		if s.maxPreparedProt > 0 {
			s.preparedProt.pushFront(e, tierPreparedProt)
			if s.preparedProt.len > s.maxPreparedProt {
				stepDown := s.preparedProt.tail
				s.preparedProt.remove(stepDown)
				s.preparedProb.pushFront(stepDown, tierPreparedProb)
			}
		} else {
			s.preparedProb.pushFront(e, tierPreparedProb)
		}
	}
}

func (s *cacheShard) removeFromPartialListLocked(e *cacheEntry) {
	switch e.tier {
	case tierPartialProb:
		s.partialProb.remove(e)
		s.partialBytes -= len(e.sqlStr)
	case tierPartialProt:
		s.partialProt.remove(e)
		s.partialBytes -= len(e.sqlStr)
	}
}

func (s *cacheShard) removeFromPreparedListLocked(e *cacheEntry) {
	switch e.tier {
	case tierPreparedProb:
		s.preparedProb.remove(e)
	case tierPreparedProt:
		s.preparedProt.remove(e)
	}
}

func (s *cacheShard) evictPartialEntryLocked(victim *cacheEntry) *cacheEntry {
	s.removeFromPartialListLocked(victim)
	s.removeMapLocked(victim)
	s.evictions++
	return victim
}

func (s *cacheShard) demoteToPartialLocked(victim *cacheEntry, c *StmtCache) *ManagedStmt {
	s.removeFromPreparedListLocked(victim)
	demotedMS := victim.ms.Swap(nil)
	if victim.fastSlot != nil && demotedMS != nil {
		victim.fastSlot.CompareAndSwap(demotedMS, nil)
	}
	s.demotions++
	c.totalPrepared.Add(-1)

	sqlLen := len(victim.sqlStr)
	if s.maxPartial > 0 && sqlLen <= maxSinglePartialBytes && sqlLen <= s.maxPartialBytes {
		for (s.partialProb.len+s.partialProt.len >= s.maxPartial || s.partialBytes+sqlLen > s.maxPartialBytes) && s.partialVictim() != nil {
			pv := s.partialVictim()
			s.evictPartialEntryLocked(pv)
		}
		if s.partialProb.len+s.partialProt.len < s.maxPartial && s.partialBytes+sqlLen <= s.maxPartialBytes {
			if s.maxPartialProt > 0 {
				s.partialProt.pushFront(victim, tierPartialProt)
				if s.partialProt.len > s.maxPartialProt {
					stepDown := s.partialProt.tail
					s.partialProt.remove(stepDown)
					s.partialProb.pushFront(stepDown, tierPartialProb)
				}
			} else {
				s.partialProb.pushFront(victim, tierPartialProb)
			}
			s.partialBytes += sqlLen
			return demotedMS
		}
	}
	s.removeMapLocked(victim)
	return demotedMS
}

func (s *cacheShard) initEntry(e *cacheEntry, exact bool, key VariantKey, sqlStr string, h uint64, stmtID uint32, shapeTag uint64, batchSize int, fastSlot *atomic.Pointer[ManagedStmt]) {
	e.key = key
	e.sqlStr = sqlStr
	e.text = s.textLocked(sqlStr)
	e.hash = h
	e.stmtID = stmtID
	e.shapeTag = shapeTag
	e.batchSize = batchSize
	e.exact = exact
	e.inMap = false
	e.preparing = false
	e.tier = tierNone
	e.prev = nil
	e.next = nil
	e.ms.Store(nil)
	e.fastSlot = fastSlot
}

// cacheConfig is what the CacheOptions configure.
type cacheConfig struct {
	MaxSQLVariants   int
	MaxPartialBytes  int
	MaxPreparedStmts int
	PromoteThreshold uint8
	MaxBatchParams   int
	Wire             WireMode
	Unprepared       bool
}

// WireMode says what a Queries does with a pipeline that cannot run in a single network round trip.
type WireMode uint8

const (
	// WirePreferred (the default) runs a pipeline in a single round trip when the connection and the
	// batch allow it and otherwise statement by statement, with identical results. The fallback is counted
	// in CacheStats.SequentialPipelines and, by reason, in CacheStats.FallbackReasons.
	WirePreferred WireMode = iota
	// WireRequired turns every fallback into an error: the flush runs nothing and returns an error that
	// wraps ErrWireNotApplicable and says why. Use it where the single round trip is the point (a
	// latency budget, a service that must not silently lose it) and a test or a deployment that opened
	// the *sql.DB through the wrong driver should fail instead of running slower.
	WireRequired
	// WireOff runs every pipeline statement by statement, on the sequential path and with its results, also
	// where a single round trip is available, and counts each under FallbackWireOff: the way to measure what
	// the single round trip saves.
	WireOff
)

// WithWire sets the WireMode of a Queries (New). It applies to every pipeline of the Queries and of the
// views made from it (WithTx, WithPrepared); a pipeline that must be allowed to fall back belongs to a
// Queries made with another New.
func WithWire(mode WireMode) CacheOption {
	if mode > WireOff {
		panic("sqlgen: WithWire: unknown WireMode " + strconv.Itoa(int(mode)))
	}
	return func(cfg *cacheConfig) {
		cfg.Wire = mode
	}
}

// CacheOption configures a StmtCache (and, through the generated New, a Queries).
type CacheOption func(*cacheConfig)

// WithPrepared(false) makes a cache that never prepares: every statement goes to the database as SQL text,
// whatever a view asks for. true, the default, leaves it to the cache's frequency-based promotion.
func WithPrepared(enabled bool) CacheOption {
	return func(cfg *cacheConfig) {
		cfg.Unprepared = !enabled
	}
}

// WithMaxSQLVariants sets the maximum number of Tier-1 SQL strings cached across all shards.
func WithMaxSQLVariants(n int) CacheOption {
	return func(cfg *cacheConfig) {
		cfg.MaxSQLVariants = n
	}
}

// WithMaxPreparedStmts sets the maximum number of Tier-2 prepared *sql.Stmt handles across all shards.
// A non-positive n is ignored: prepared statements are switched off with WithPrepared(false) (or, for one
// view, the generated (*Queries).WithPrepared(false)).
func WithMaxPreparedStmts(n int) CacheOption {
	return func(cfg *cacheConfig) {
		if n > 0 {
			cfg.MaxPreparedStmts = n
		}
	}
}

// WithMaxBatchParams sets the maximum number of bind parameters per batch chunk statement.
func WithMaxBatchParams(n int) CacheOption {
	return func(cfg *cacheConfig) {
		if n > 0 {
			cfg.MaxBatchParams = n
		}
	}
}

// CacheStats reports cumulative and current telemetry across all StmtCache shards.
type CacheStats struct {
	PreparedHits   uint64
	PartialHits    uint64
	Misses         uint64
	Promotions     uint64
	Demotions      uint64
	Evictions      uint64
	RejectedAdmits uint64
	ActivePrepared int
	ActivePartial  int
	PartialBytes   int

	// WirePipelines counts pipeline flushes (one per Pipeline.Flush, and one per PipelineTx attempt) that
	// ran through a wire.Pipeliner / wire.TxPipeliner connection: every queued statement was sent to the
	// server in a single network round-trip. SequentialPipelines counts the flushes that executed their
	// operations one statement at a time (the portable fallback). A flush that fails while being built
	// or that queued no operations counts as neither. Compare the two to verify which path ran.
	WirePipelines       uint64
	SequentialPipelines uint64

	// FallbackReasons breaks SequentialPipelines down by FallbackReason (index it with one): why each
	// flush ran statement by statement. The entries add up to SequentialPipelines. A flush that WireRequired
	// refused ran nothing and is in neither.
	FallbackReasons [NumFallbackReasons]uint64

	// WireDescribes counts the single-round-trip flushes that first described the parameter types of
	// statement shapes they had not seen before (an operation that uses a forwarded value, or the rows of a
	// gated multi-row INSERT): each cost one extra round trip before the batch (two when the connection
	// also named a user-defined type for the first time). The types are cached per statement shape, so a
	// warm pipeline never describes. A failed describe is not counted (the flush runs sequentially).
	WireDescribes uint64

	// SQLKeyed counts the statements looked up by their rendered SQL instead of their structural key: a
	// statement that composes a query which itself composes queries, a shape too large to pack, or a
	// statement beyond the process-wide id budget. Each such lookup renders the SQL first.
	SQLKeyed uint64

	// Invalidations counts the statements the server rejected as stale (a schema change altered a result
	// type, a prepared statement disappeared): each was evicted and given a new text.
	Invalidations uint64
}

type batchShapeKey struct {
	stmtID   uint32
	shapeTag uint64
}

type batchShapeTracker struct {
	sketch        tinyLFUSketch
	promotedSizes map[int]struct{}
}

// StmtCache is a 16-way sharded, two-tier adaptive statement cache (W-TinyLFU + SLRU).
type StmtCache struct {
	shards        [numCacheShards]cacheShard
	fastHits      atomic.Uint64
	sqlKeyed      atomic.Uint64
	invalidations atomic.Uint64
	wirePipelines atomic.Uint64
	seqPipelines  atomic.Uint64
	fallbacks     [NumFallbackReasons]atomic.Uint64
	wireRequired  bool
	wireOff       bool
	unprepared    bool
	// slots is the fast-slot table of a sqlgen.DB's cache, indexed by StmtID (slot); nil otherwise.
	slots          []atomic.Pointer[ManagedStmt]
	wireDescribes  atomic.Uint64
	totalPrepared  atomic.Int64
	globalMaxPrep  int
	promoteThresh  uint8
	maxBatchParams int
	closed         atomic.Bool

	// The background prepares (prepareInBackground): Close cancels closing, then waits for them.
	closing       context.Context
	cancelClosing context.CancelFunc
	background    sync.WaitGroup

	batchMu       sync.RWMutex
	batchTrackers map[batchShapeKey]*batchShapeTracker

	// paramTypes caches, by the plain SQL text of a statement shape, the parameter types the server
	// described for it (see describeParamTypes).
	paramTypesMu sync.Mutex
	paramTypes   map[string]*paramShape
	paramEpoch   uint64 // advanced whenever descriptions are dropped (see storeParamTypes)
}

// NewStmtCache creates a new 16-shard two-tier adaptive statement cache.
func NewStmtCache(opts ...CacheOption) *StmtCache {
	cfg := cacheConfig{
		MaxSQLVariants:   defaultMaxSQLVariants,
		MaxPartialBytes:  defaultMaxPartialBytes,
		MaxPreparedStmts: defaultMaxPreparedStmts,
		PromoteThreshold: defaultPromoteThreshold,
		MaxBatchParams:   defaultMaxBatchParams,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	c := &StmtCache{
		globalMaxPrep:  cfg.MaxPreparedStmts,
		promoteThresh:  cfg.PromoteThreshold,
		maxBatchParams: cfg.MaxBatchParams,
		batchTrackers:  make(map[batchShapeKey]*batchShapeTracker),
		wireRequired:   cfg.Wire == WireRequired,
		wireOff:        cfg.Wire == WireOff,
		unprepared:     cfg.Unprepared,
	}
	c.closing, c.cancelClosing = context.WithCancel(context.Background())

	perShardPartial := 0
	if cfg.MaxSQLVariants > 0 {
		perShardPartial = (cfg.MaxSQLVariants + numCacheShards - 1) / numCacheShards
		if cfg.MaxSQLVariants < numCacheShards {
			perShardPartial = cfg.MaxSQLVariants
		}
	}
	perShardBytes := 0
	if cfg.MaxPartialBytes > 0 {
		perShardBytes = (cfg.MaxPartialBytes + numCacheShards - 1) / numCacheShards
		if cfg.MaxPartialBytes < numCacheShards {
			perShardBytes = cfg.MaxPartialBytes
		}
	}
	perShardPrep := 0
	if cfg.MaxPreparedStmts > 0 {
		perShardPrep = cfg.MaxPreparedStmts / numCacheShards
		if perShardPrep < 1 {
			perShardPrep = 1
		}
	}

	for i := range c.shards {
		sh := &c.shards[i]
		sh.maxPartial = perShardPartial
		sh.maxPartialProt = (perShardPartial * 4) / 5
		if sh.maxPartialProt == 0 && perShardPartial > 1 {
			sh.maxPartialProt = 1
		}
		sh.maxPartialBytes = perShardBytes
		sh.maxPrepared = perShardPrep
		sh.maxPreparedProt = (perShardPrep * 4) / 5
		if sh.maxPreparedProt == 0 && perShardPrep > 1 {
			sh.maxPreparedProt = 1
		}
		sh.promoteThreshold = cfg.PromoteThreshold
		sh.byKey = make(map[VariantKey]*cacheEntry, 32)
		sh.bySQL = make(map[string]*cacheEntry, 8)
		sh.sketch.init(uint32(max(perShardPartial+perShardPrep, 64) * 8))
	}

	return c
}

// batchParamLimit returns the configured maximum bind parameters per batch chunk.
func (c *StmtCache) batchParamLimit() int {
	if c == nil || c.maxBatchParams <= 0 {
		return defaultMaxBatchParams
	}
	return c.maxBatchParams
}

// wireParamLimit is the most placeholders one statement may carry in dialect.
func wireParamLimit(dialect Dialect) int {
	if dialect == DialectQuestion {
		return 32766
	}
	return 65535
}

// MaxRowsPerStatement is the most items of a collection one statement can carry at all: the dialect's wire
// parameter limit (65535 placeholders for $N, 32766 for ?) less the statement's scalarCount other
// parameters, over the tuple arity (1 for a 1D slice). A pipeline operation, which is never chunked, may not
// exceed it (the generated pipeline methods check it before queuing anything that would be sent).
func MaxRowsPerStatement(dialect Dialect, scalarCount, tupleFields int) int {
	return max(1, (wireParamLimit(dialect)-scalarCount)/max(1, tupleFields))
}

// MaxRowsPerBatch computes the maximum rows per statement given dialect wire limits,
// WithMaxBatchParams, scalar parameter count S, and tuple arity F.
func (c *StmtCache) MaxRowsPerBatch(dialect Dialect, scalarCount, tupleFields int) int {
	wireLimit := wireParamLimit(dialect)
	budget := c.batchParamLimit()
	if budget > wireLimit {
		budget = wireLimit
	}
	avail := budget - scalarCount
	if avail < 1 {
		return 1
	}
	if tupleFields < 1 {
		tupleFields = 1
	}
	maxRows := avail / tupleFields
	if maxRows < 1 {
		return 1
	}
	if maxRows > maxRowsPerChunk {
		maxRows = maxRowsPerChunk
	}
	return maxRows
}

// FastSlot returns slot for a call that renders the statement's default SQL (colMask 0, every column) and
// nil for a projected call, whose SQL differs from the one the slot caches.
func FastSlot(colMask uint64, slot *atomic.Pointer[ManagedStmt]) *atomic.Pointer[ManagedStmt] {
	if colMask != 0 {
		return nil
	}
	return slot
}

// ComputeBatchShapeTag computes a compact shape tag for batch size tracking.
func ComputeBatchShapeTag(colMask, flagMask uint64) uint64 {
	return (colMask << 32) ^ flagMask
}

func (c *StmtCache) isPromotedBatchSize(stmtID uint32, shapeTag uint64, batchSize int) bool {
	c.batchMu.RLock()
	tr := c.batchTrackers[batchShapeKey{stmtID: stmtID, shapeTag: shapeTag}]
	if tr == nil {
		c.batchMu.RUnlock()
		return false
	}
	_, ok := tr.promotedSizes[batchSize]
	c.batchMu.RUnlock()
	return ok
}

func (c *StmtCache) recordPreparedBatchSize(stmtID uint32, shapeTag uint64, batchSize int) {
	c.batchMu.Lock()
	defer c.batchMu.Unlock()
	key := batchShapeKey{stmtID: stmtID, shapeTag: shapeTag}
	tr := c.batchTrackers[key]
	if tr == nil {
		tr = &batchShapeTracker{
			promotedSizes: make(map[int]struct{}),
		}
		tr.sketch.init(512)
		c.batchTrackers[key] = tr
	}
	tr.promotedSizes[batchSize] = struct{}{}
}

// PlanBatchChunk selects the next chunk size for a collection-slice statement.
//
// A collection that fits one statement under the wire limit (remainingRows <= maxRowsPerStmt, and at most
// maxRowsPerChunk) is always planned as ONE chunk of exactly remainingRows rows, whether the size is new or
// recurring: one round trip, statement-level atomicity, no implicit transaction. A larger collection is planned
// as full-limit chunks (a single, bounded statement shape) followed by the remainder as one exact chunk.
//
// The cache is not consulted to pick a size; it only decides which sizes are worth preparing. For the first
// chunk of a call the size is counted in a small per-shape sketch, and once it has recurred promoteThreshold
// times it is marked promoted so the statement cache prepares it on its next miss. A size that never recurs
// stays a Tier-1 SQL string subject to the usual admission filter, so arbitrary sizes cannot displace prepared
// statements (Tier 2).
func (c *StmtCache) PlanBatchChunk(stmtID uint32, colMask, flagMask uint64, remainingRows, maxRowsPerStmt int, isFirstChunk bool) int {
	if remainingRows <= 0 {
		return 0
	}
	capRows := remainingRows
	if maxRowsPerStmt > 0 && capRows > maxRowsPerStmt {
		capRows = maxRowsPerStmt
	}
	if capRows > maxRowsPerChunk {
		capRows = maxRowsPerChunk
	}
	if c == nil || !isFirstChunk {
		return capRows
	}

	shapeTag := ComputeBatchShapeTag(colMask, flagMask)
	key := batchShapeKey{stmtID: stmtID, shapeTag: shapeTag}

	c.batchMu.Lock()
	defer c.batchMu.Unlock()
	tr := c.batchTrackers[key]
	if tr == nil {
		tr = &batchShapeTracker{
			promotedSizes: make(map[int]struct{}),
		}
		tr.sketch.init(512)
		c.batchTrackers[key] = tr
	}
	if _, ok := tr.promotedSizes[capRows]; !ok {
		h := mix64(uint64(stmtID)<<32 ^ shapeTag ^ uint64(capRows)*0x9e3779b97f4a7c15)
		if tr.sketch.increment(h) >= c.promoteThresh {
			tr.promotedSizes[capRows] = struct{}{}
		}
	}
	return capRows
}

// evictGlobalPreparedVictim demotes one prepared statement from another shard when globalMaxPrep < numCacheShards.
func (c *StmtCache) evictGlobalPreparedVictim(skipShardIdx int) *ManagedStmt {
	for i := 0; i < numCacheShards; i++ {
		idx := (skipShardIdx + 1 + i) & (numCacheShards - 1)
		if idx == skipShardIdx {
			continue
		}
		sh := &c.shards[idx]
		sh.mu.Lock()
		if v := sh.preparedVictim(); v != nil {
			dms := sh.demoteToPartialLocked(v, c)
			sh.mu.Unlock()
			return dms
		}
		sh.mu.Unlock()
	}
	return nil
}

// lookupSQL checks whether an exact VariantKey already has a rendered SQL string cached in Tier 1 or Tier 2.
func (c *StmtCache) lookupSQL(key VariantKey) (string, bool) {
	if c == nil || !key.isExact() || c.closed.Load() {
		return "", false
	}
	h := key.hash()
	sh := &c.shards[h&(numCacheShards-1)]
	sh.mu.Lock()
	e := sh.byKey[key]
	if e != nil && e.sqlStr != "" {
		s := e.sqlStr
		sh.mu.Unlock()
		return s, true
	}
	sh.mu.Unlock()
	return "", false
}

// admitToTier1Locked inserts a new or recycled entry into Tier 1 (partialProb) under sh.mu.
// Returns the inserted *cacheEntry, or nil if rejected by W-TinyLFU admission.
func (s *cacheShard) admitToTier1Locked(
	exact bool,
	key VariantKey,
	sqlStr string,
	h uint64,
	freq uint8,
	stmtID uint32,
	shapeTag uint64,
	batchSize int,
	fastSlot *atomic.Pointer[ManagedStmt],
	forceAdmit bool,
) *cacheEntry {
	sqlLen := len(sqlStr)
	if s.maxPartial <= 0 || sqlLen > maxSinglePartialBytes || sqlLen > s.maxPartialBytes {
		return nil
	}

	atCap := s.partialProb.len+s.partialProt.len >= s.maxPartial || s.partialBytes+sqlLen > s.maxPartialBytes
	if atCap {
		victim := s.partialVictim()
		if victim == nil {
			// Every resident entry is mid-Prepare; nothing can be evicted to make room.
			s.rejectedAdmits++
			return nil
		}
		if !forceAdmit {
			victimFreq := s.sketch.estimate(victim.hash)
			if freq < victimFreq {
				s.rejectedAdmits++
				return nil
			}
		}
		recycled := s.evictPartialEntryLocked(victim)
		for s.partialBytes+sqlLen > s.maxPartialBytes && s.partialVictim() != nil { // the victim made room in entries
			s.evictPartialEntryLocked(s.partialVictim())
		}
		s.initEntry(recycled, exact, key, sqlStr, h, stmtID, shapeTag, batchSize, fastSlot)
		s.insertMapLocked(recycled)
		s.partialProb.pushFront(recycled, tierPartialProb)
		s.partialBytes += sqlLen
		return recycled
	}

	e := &cacheEntry{}
	s.initEntry(e, exact, key, sqlStr, h, stmtID, shapeTag, batchSize, fastSlot)
	s.insertMapLocked(e)
	s.partialProb.pushFront(e, tierPartialProb)
	s.partialBytes += sqlLen
	return e
}

// tryPromoteLocked attempts to promote entry (currently in sh.byKey/sh.bySQL) to Tier 2.
// Caller must hold sh.mu, which tryPromoteLocked unlocks before Returning.
//
// The statement is prepared on the pool, db.PrepareContext, which takes a connection of it. txCache is set when
// the caller holds one, its transaction's: on a pool with a limit (SetMaxOpenConns) every other connection
// may be taken, by work that may itself wait for this call or this transaction, so neither ever waits for one:
// the caller runs the statement as text and it is prepared in the background (prepareInBackground), at most one
// per shard, hence per statement, at a time. A pool of one connection leaves the statements of its transactions
// as text.
func (c *StmtCache) tryPromoteLocked(
	ctx context.Context,
	db *sql.DB,
	txCache *TxStmtCache,
	sh *cacheShard,
	shardIdx int,
	entry *cacheEntry,
	freq uint8,
	stmtID uint32,
	shapeTag uint64,
	batchSize int,
	fastSlot *atomic.Pointer[ManagedStmt],
) (*ManagedStmt, string, error) {
	s := entry.text
	maxOpen := 0
	if txCache != nil {
		maxOpen = db.Stats().MaxOpenConnections
	}
	background := maxOpen > 0
	// closed is read under sh.mu, which Close takes after setting it: every background.Go precedes its Wait.
	skip := background && (maxOpen == 1 || sh.preparingInBackground || c.closed.Load())
	if skip || sh.preparedProb.len+sh.preparedProt.len >= sh.maxPrepared && sh.victimOutranks(freq) {
		if entry.tier == tierNone {
			// Standalone entry (Tier-1 admission was refused): it is on no list, so nothing
			// else would ever remove it from the map and the map would grow without bound.
			sh.removeMapLocked(entry)
		}
		sh.partialHits++
		sh.mu.Unlock()
		return nil, s, nil
	}

	entry.preparing = true
	if background {
		sh.preparingInBackground = true
		c.background.Go(func() {
			c.prepareInBackground(ctx, db, sh, shardIdx, entry, s, stmtID, shapeTag, batchSize, fastSlot)
		})
		sh.mu.Unlock()
		return nil, s, nil
	}
	sh.mu.Unlock()

	prepared, err := db.PrepareContext(ctx, s)

	sh.mu.Lock()
	return c.finishPromotionLocked(sh, shardIdx, entry, s, prepared, err, stmtID, shapeTag, batchSize, fastSlot)
}

// backgroundPrepareTimeout bounds a background prepare, the wait for its connection included.
const backgroundPrepareTimeout = 5 * time.Second

// prepareInBackground promotes entry for a caller that must not wait for a connection. It outlives the call,
// so it keeps ctx's values but not its cancellation: backgroundPrepareTimeout bounds it and Close cancels it.
// A failure leaves the statement for a later call to prepare.
func (c *StmtCache) prepareInBackground(
	ctx context.Context,
	db *sql.DB,
	sh *cacheShard,
	shardIdx int,
	entry *cacheEntry,
	s string,
	stmtID uint32,
	shapeTag uint64,
	batchSize int,
	fastSlot *atomic.Pointer[ManagedStmt],
) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), backgroundPrepareTimeout)
	defer cancel()
	defer context.AfterFunc(c.closing, cancel)()

	prepared, err := db.PrepareContext(ctx, s)

	sh.mu.Lock()
	sh.preparingInBackground = false
	if ms, _, _ := c.finishPromotionLocked(sh, shardIdx, entry, s, prepared, err, stmtID, shapeTag, batchSize, fastSlot); ms != nil {
		_ = ms.Release() // the reference a caller would have held
	}
}

// victimOutranks reports whether the statement Tier 2 would demote to make room is used at least as often
// as a statement used freq times.
func (s *cacheShard) victimOutranks(freq uint8) bool {
	victim := s.preparedVictim()
	return victim != nil && freq <= s.sketch.estimate(victim.hash)
}

// finishPromotionLocked moves entry, whose text s was prepared as prepared (or failed with err), to Tier 2 and
// returns the statement with a reference for the caller. Caller must hold sh.mu, which it unlocks.
func (c *StmtCache) finishPromotionLocked(
	sh *cacheShard,
	shardIdx int,
	entry *cacheEntry,
	s string,
	prepared *sql.Stmt,
	err error,
	stmtID uint32,
	shapeTag uint64,
	batchSize int,
	fastSlot *atomic.Pointer[ManagedStmt],
) (*ManagedStmt, string, error) {
	entry.preparing = false
	if err != nil {
		if entry.tier == tierNone {
			sh.removeMapLocked(entry)
		}
		sh.mu.Unlock()
		return nil, "", err
	}
	if c.closed.Load() {
		sh.mu.Unlock()
		_ = prepared.Close()
		return nil, "", errors.New("sqlgen: statement cache is closed")
	}
	if !entry.inMap || entry.text != s {
		// The statement went stale while it was being prepared: it serves this call only. (An entry that
		// left the map is unreachable while partialVictim skips preparing entries; the guard keeps a future
		// eviction path from attaching the statement to an entry that was recycled.)
		if entry.tier == tierNone {
			sh.removeMapLocked(entry)
		}
		newMS := newManagedStmt(prepared, 1)
		newMS.text = s
		sh.mu.Unlock()
		return newMS, "", nil
	}

	sh.removeFromPartialListLocked(entry)

	var demoted []*ManagedStmt
	for sh.preparedProb.len+sh.preparedProt.len >= sh.maxPrepared {
		victim := sh.preparedVictim()
		if victim == nil {
			break
		}
		if dms := sh.demoteToPartialLocked(victim, c); dms != nil {
			demoted = append(demoted, dms)
		}
	}

	newMS := newManagedStmt(prepared, 2)
	newMS.text = s
	entry.ms.Store(newMS)
	if fastSlot != nil {
		entry.fastSlot = fastSlot
		fastSlot.Store(newMS)
	}
	sh.preparedProb.pushFront(entry, tierPreparedProb)
	sh.promotions++
	totalPrep := c.totalPrepared.Add(1)
	if batchSize > 0 {
		c.recordPreparedBatchSize(stmtID, shapeTag, batchSize)
	}
	sh.mu.Unlock()

	if c.globalMaxPrep < numCacheShards && int(totalPrep) > c.globalMaxPrep {
		if gdms := c.evictGlobalPreparedVictim(shardIdx); gdms != nil {
			demoted = append(demoted, gdms)
		}
	}
	for _, dms := range demoted {
		_ = dms.Release()
	}
	return newMS, "", nil
}

// resolve looks up or renders a statement variation in the two-tier cache without closure allocations.
func (c *StmtCache) resolve(
	ctx context.Context,
	db *sql.DB,
	txCache *TxStmtCache,
	usePrepared bool,
	key VariantKey,
	stmtID uint32,
	shapeTag uint64,
	batchSize int,
	fastSlot *atomic.Pointer[ManagedStmt],
	dialect Dialect,
	desc *QueryDescriptor,
	in *RenderInput,
) (*ManagedStmt, string, error) {
	if c == nil {
		return nil, BuildComposedSQL(desc, in, dialect), nil
	}
	if c.closed.Load() {
		return nil, "", errors.New("sqlgen: statement cache is closed")
	}
	usePrepared = usePrepared && !c.unprepared

	if usePrepared && fastSlot != nil {
		if ms := fastSlot.Load(); ms != nil && ms.acquire() {
			c.fastHits.Add(1)
			return ms, "", nil
		}
	}

	exact := key.isExact()
	var sqlStr string
	var h uint64
	if exact {
		h = key.hash()
	} else {
		c.sqlKeyed.Add(1)
		sqlStr = BuildComposedSQL(desc, in, dialect)
		h = hashString(sqlStr)
	}

	shardIdx := int(h & (numCacheShards - 1))
	sh := &c.shards[shardIdx]

	sh.mu.Lock()
	entry := sh.lookupLocked(exact, key, sqlStr)

	// 1. Hit in Tier 2 (Prepared)
	if entry != nil {
		if ms := entry.ms.Load(); ms != nil {
			if usePrepared && ms.acquire() {
				sh.sketch.increment(entry.hash)
				sh.touchPreparedLocked(entry)
				sh.preparedHits++
				if fastSlot != nil {
					entry.fastSlot = fastSlot
					fastSlot.Store(ms)
				}
				sh.mu.Unlock()
				return ms, "", nil
			}
			if !usePrepared {
				sh.sketch.increment(entry.hash)
				sh.touchPreparedLocked(entry)
				sh.partialHits++
				s := entry.text
				sh.mu.Unlock()
				return nil, s, nil
			}
		}
	}

	// 2. Hit in Tier 1 (Partial)
	if entry != nil {
		freq := sh.sketch.increment(entry.hash)
		sh.touchPartialLocked(entry)
		canPrepareOnDB := usePrepared && db != nil && sh.maxPrepared > 0 && c.globalMaxPrep > 0
		effThresh := sh.promoteThreshold
		if batchSize > 0 && effThresh > 1 && c.isPromotedBatchSize(stmtID, shapeTag, batchSize) {
			effThresh = 1
		}
		if canPrepareOnDB && !entry.preparing && freq >= effThresh {
			return c.tryPromoteLocked(ctx, db, txCache, sh, shardIdx, entry, freq, stmtID, shapeTag, batchSize, fastSlot)
		}
		s := entry.text
		sh.partialHits++
		sh.mu.Unlock()
		return nil, s, nil
	}

	// 3. Cache Miss (Unseen Variation)
	freq := sh.sketch.increment(h)
	sh.misses++
	canPrepareOnDB := usePrepared && db != nil && sh.maxPrepared > 0 && c.globalMaxPrep > 0
	effThresh := sh.promoteThreshold
	if batchSize > 0 && effThresh > 1 && c.isPromotedBatchSize(stmtID, shapeTag, batchSize) {
		effThresh = 1
	}

	if exact {
		sqlStr = BuildComposedSQL(desc, in, dialect)
	}

	if effThresh == 1 && canPrepareOnDB {
		e := sh.admitToTier1Locked(exact, key, sqlStr, h, freq, stmtID, shapeTag, batchSize, fastSlot, true)
		if e == nil {
			e = &cacheEntry{}
			sh.initEntry(e, exact, key, sqlStr, h, stmtID, shapeTag, batchSize, fastSlot)
			sh.insertMapLocked(e)
		}
		return c.tryPromoteLocked(ctx, db, txCache, sh, shardIdx, e, freq, stmtID, shapeTag, batchSize, fastSlot)
	}

	// Standard Tier-1 W-TinyLFU Admission
	sh.admitToTier1Locked(exact, key, sqlStr, h, freq, stmtID, shapeTag, batchSize, fastSlot, false)
	text := sh.textLocked(sqlStr)
	sh.mu.Unlock()
	return nil, text, nil
}

// Query resolves the statement variation in the two-tier cache and executes QueryContext.
// When a Tier-2 ManagedStmt is used, it is returned with an active reference that the caller
// MUST release after closing *sql.Rows.
func (c *StmtCache) Query(
	ctx context.Context,
	db *sql.DB,
	txCache *TxStmtCache,
	usePrepared bool,
	key VariantKey,
	stmtID uint32,
	shapeTag uint64,
	batchSize int,
	fastSlot *atomic.Pointer[ManagedStmt],
	dialect Dialect,
	desc *QueryDescriptor,
	in *RenderInput,
	args ...any,
) (*sql.Rows, *ManagedStmt, error) {
	if txCache != nil {
		if err := txCache.admit(); err != nil {
			return nil, nil, err
		}
		defer txCache.leave()
	}
	return c.query(ctx, db, txCache, usePrepared, key, stmtID, shapeTag, batchSize, fastSlot, dialect, desc, in, args...)
}

// query is Query for a statement whose transaction, if it has one, already admitted it (a pipeline run's).
func (c *StmtCache) query(
	ctx context.Context,
	db *sql.DB,
	txCache *TxStmtCache,
	usePrepared bool,
	key VariantKey,
	stmtID uint32,
	shapeTag uint64,
	batchSize int,
	fastSlot *atomic.Pointer[ManagedStmt],
	dialect Dialect,
	desc *QueryDescriptor,
	in *RenderInput,
	args ...any,
) (*sql.Rows, *ManagedStmt, error) {
	if err := txCache.refusal(); err != nil {
		return nil, nil, err
	}
	ms, sqlStr, err := c.resolve(ctx, db, txCache, usePrepared, key, stmtID, shapeTag, batchSize, fastSlot, dialect, desc, in)
	if err != nil {
		return nil, nil, txCache.offTx(desc.dbEngine(), err)
	}
	if err := txCache.materialize(ctx); err != nil {
		_ = ms.Release()
		return nil, nil, err
	}
	if ms != nil {
		if txCache != nil {
			txStmt, err := txCache.stmtFromManaged(ctx, ms)
			if err != nil {
				_ = ms.Release()
				return nil, nil, err
			}
			rows, err := txStmt.QueryContext(ctx, args...)
			if err != nil {
				c.replaceStale(txCache, key, ms, "", err, desc, dialect, in)
				txCache.forgetFailed(ms)
				_ = ms.Release()
				return nil, nil, txCache.observe(desc.dbEngine(), err)
			}
			return rows, ms, nil
		}
		rows, err := ms.stmt.QueryContext(ctx, args...)
		if err != nil {
			next, again := c.replaceStale(nil, key, ms, "", err, desc, dialect, in)
			_ = ms.Release()
			if !again {
				return nil, nil, err
			}
			rows, err = db.QueryContext(ctx, next, args...)
			return rows, nil, err
		}
		return rows, ms, nil
	}

	if txCache != nil {
		rows, err := txCache.tx.QueryContext(ctx, sqlStr, args...)
		if err != nil {
			c.replaceStale(txCache, key, nil, sqlStr, err, desc, dialect, in)
		}
		return rows, nil, txCache.observe(desc.dbEngine(), err)
	}
	rows, err := db.QueryContext(ctx, sqlStr, args...)
	if err != nil {
		if next, again := c.replaceStale(nil, key, nil, sqlStr, err, desc, dialect, in); again {
			rows, err = db.QueryContext(ctx, next, args...)
		}
	}
	return rows, nil, err
}

// QueryRow resolves the statement variation in the two-tier cache and returns (*sql.Row, *ManagedStmt, error).
// The caller MUST call ms.Release() after calling row.Scan(...).
func (c *StmtCache) QueryRow(
	ctx context.Context,
	db *sql.DB,
	txCache *TxStmtCache,
	usePrepared bool,
	key VariantKey,
	stmtID uint32,
	shapeTag uint64,
	batchSize int,
	fastSlot *atomic.Pointer[ManagedStmt],
	dialect Dialect,
	desc *QueryDescriptor,
	in *RenderInput,
	args ...any,
) (*sql.Row, *ManagedStmt, error) {
	if txCache != nil {
		if err := txCache.admit(); err != nil {
			return nil, nil, err
		}
		defer txCache.leave()
	}
	return c.queryRow(ctx, db, txCache, usePrepared, key, stmtID, shapeTag, batchSize, fastSlot, dialect, desc, in, args...)
}

// queryRow is QueryRow for a statement whose transaction, if it has one, already admitted it (a pipeline run's).
func (c *StmtCache) queryRow(
	ctx context.Context,
	db *sql.DB,
	txCache *TxStmtCache,
	usePrepared bool,
	key VariantKey,
	stmtID uint32,
	shapeTag uint64,
	batchSize int,
	fastSlot *atomic.Pointer[ManagedStmt],
	dialect Dialect,
	desc *QueryDescriptor,
	in *RenderInput,
	args ...any,
) (*sql.Row, *ManagedStmt, error) {
	if err := txCache.refusal(); err != nil {
		return nil, nil, err
	}
	ms, sqlStr, err := c.resolve(ctx, db, txCache, usePrepared, key, stmtID, shapeTag, batchSize, fastSlot, dialect, desc, in)
	if err != nil {
		return nil, nil, txCache.offTx(desc.dbEngine(), err)
	}
	if err := txCache.materialize(ctx); err != nil {
		_ = ms.Release()
		return nil, nil, err
	}
	if ms != nil {
		if txCache != nil {
			txStmt, err := txCache.stmtFromManaged(ctx, ms)
			if err != nil {
				_ = ms.Release()
				return nil, nil, err
			}
			row := txStmt.QueryRowContext(ctx, args...)
			if err := row.Err(); err != nil {
				c.replaceStale(txCache, key, ms, "", err, desc, dialect, in)
				txCache.forgetFailed(ms)
				_ = txCache.observe(desc.dbEngine(), err) // while the statement is still admitted
			}
			return row, ms, nil
		}
		row := ms.stmt.QueryRowContext(ctx, args...)
		if err := row.Err(); err != nil {
			if next, again := c.replaceStale(nil, key, ms, "", err, desc, dialect, in); again {
				_ = ms.Release()
				return db.QueryRowContext(ctx, next, args...), nil, nil
			}
		}
		return row, ms, nil
	}

	if txCache != nil {
		row := txCache.tx.QueryRowContext(ctx, sqlStr, args...)
		if err := row.Err(); err != nil {
			c.replaceStale(txCache, key, nil, sqlStr, err, desc, dialect, in)
			_ = txCache.observe(desc.dbEngine(), err)
		}
		return row, nil, nil
	}
	row := db.QueryRowContext(ctx, sqlStr, args...)
	if err := row.Err(); err != nil {
		if next, again := c.replaceStale(nil, key, nil, sqlStr, err, desc, dialect, in); again {
			row = db.QueryRowContext(ctx, next, args...)
		}
	}
	return row, nil, nil
}

// Exec resolves the statement variation in the two-tier cache and executes ExecContext.
func (c *StmtCache) Exec(
	ctx context.Context,
	db *sql.DB,
	txCache *TxStmtCache,
	usePrepared bool,
	key VariantKey,
	stmtID uint32,
	shapeTag uint64,
	batchSize int,
	fastSlot *atomic.Pointer[ManagedStmt],
	dialect Dialect,
	desc *QueryDescriptor,
	in *RenderInput,
	args ...any,
) (sql.Result, error) {
	if txCache != nil {
		if err := txCache.admit(); err != nil {
			return nil, err
		}
		defer txCache.leave()
	}
	return c.exec(ctx, db, txCache, usePrepared, key, stmtID, shapeTag, batchSize, fastSlot, dialect, desc, in, args...)
}

// exec is Exec for a statement whose transaction, if it has one, already admitted it (a pipeline run's).
func (c *StmtCache) exec(
	ctx context.Context,
	db *sql.DB,
	txCache *TxStmtCache,
	usePrepared bool,
	key VariantKey,
	stmtID uint32,
	shapeTag uint64,
	batchSize int,
	fastSlot *atomic.Pointer[ManagedStmt],
	dialect Dialect,
	desc *QueryDescriptor,
	in *RenderInput,
	args ...any,
) (sql.Result, error) {
	if err := txCache.refusal(); err != nil {
		return nil, err
	}
	ms, sqlStr, err := c.resolve(ctx, db, txCache, usePrepared, key, stmtID, shapeTag, batchSize, fastSlot, dialect, desc, in)
	if err != nil {
		return nil, txCache.offTx(desc.dbEngine(), err)
	}
	if err := txCache.materialize(ctx); err != nil {
		_ = ms.Release()
		return nil, err
	}
	if ms != nil {
		defer func() { _ = ms.Release() }()
		if txCache != nil {
			txStmt, err := txCache.stmtFromManaged(ctx, ms)
			if err != nil {
				return nil, err
			}
			res, err := txStmt.ExecContext(ctx, args...)
			if err != nil {
				c.replaceStale(txCache, key, ms, "", err, desc, dialect, in)
				txCache.forgetFailed(ms)
			}
			return res, txCache.observe(desc.dbEngine(), err)
		}
		res, err := ms.stmt.ExecContext(ctx, args...)
		if err != nil {
			if next, again := c.replaceStale(nil, key, ms, "", err, desc, dialect, in); again {
				return db.ExecContext(ctx, next, args...)
			}
		}
		return res, err
	}

	if txCache != nil {
		res, err := txCache.tx.ExecContext(ctx, sqlStr, args...)
		if err != nil {
			c.replaceStale(txCache, key, nil, sqlStr, err, desc, dialect, in)
		}
		return res, txCache.observe(desc.dbEngine(), err)
	}
	res, err := db.ExecContext(ctx, sqlStr, args...)
	if err != nil {
		if next, again := c.replaceStale(nil, key, nil, sqlStr, err, desc, dialect, in); again {
			return db.ExecContext(ctx, next, args...)
		}
	}
	return res, err
}

// LookupState inspects the current tier of a statement variation in the cache.
func (c *StmtCache) LookupState(key VariantKey, sqlStr string) EntryState {
	if c == nil {
		return StateAbsent
	}
	exact := key.isExact()
	var h uint64
	if exact {
		h = key.hash()
	} else {
		h = hashString(sqlStr)
	}
	sh := &c.shards[h&(numCacheShards-1)]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e := sh.lookupLocked(exact, key, sqlStr)
	if e == nil {
		return StateAbsent
	}
	if e.ms.Load() != nil {
		return StatePrepared
	}
	return StatePartial
}

// noteWire records one pipeline that ran in a single round trip for CacheStats. Safe on a nil cache.
func (c *StmtCache) noteWire() {
	if c != nil {
		c.wirePipelines.Add(1)
	}
}

// noteSequential records one pipeline that ran statement by statement, and why. Safe on a nil cache.
func (c *StmtCache) noteSequential(reason FallbackReason) {
	if c == nil {
		return
	}
	if reason >= NumFallbackReasons {
		reason = FallbackOther
	}
	c.seqPipelines.Add(1)
	c.fallbacks[reason].Add(1)
}

// requiresWire reports whether the cache's Queries were made with WireRequired. Safe on a nil cache.
func (c *StmtCache) requiresWire() bool { return c != nil && c.wireRequired }

// Stats returns aggregated telemetry across all 16 shards.
func (c *StmtCache) Stats() CacheStats {
	if c == nil {
		return CacheStats{}
	}
	st := CacheStats{
		PreparedHits:        c.fastHits.Load(),
		SQLKeyed:            c.sqlKeyed.Load(),
		WirePipelines:       c.wirePipelines.Load(),
		SequentialPipelines: c.seqPipelines.Load(),
		WireDescribes:       c.wireDescribes.Load(),
		Invalidations:       c.invalidations.Load(),
	}
	for i := range c.fallbacks {
		st.FallbackReasons[i] = c.fallbacks[i].Load()
	}
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		st.PreparedHits += sh.preparedHits
		st.PartialHits += sh.partialHits
		st.Misses += sh.misses
		st.Promotions += sh.promotions
		st.Demotions += sh.demotions
		st.Evictions += sh.evictions
		st.RejectedAdmits += sh.rejectedAdmits
		st.ActivePrepared += sh.preparedProb.len + sh.preparedProt.len
		st.ActivePartial += sh.partialProb.len + sh.partialProt.len
		st.PartialBytes += sh.partialBytes
		sh.mu.Unlock()
	}
	return st
}

// Close closes all Tier-2 prepared statements and clears all shards. It cancels the background prepares and
// returns once they ended.
func (c *StmtCache) Close() error {
	if c == nil || !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	c.cancelClosing()
	var firstErr error
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		var toRelease []*ManagedStmt
		for _, e := range sh.byKey {
			if ms := e.ms.Swap(nil); ms != nil {
				if e.fastSlot != nil {
					e.fastSlot.CompareAndSwap(ms, nil)
				}
				toRelease = append(toRelease, ms)
			}
		}
		for _, e := range sh.bySQL {
			if ms := e.ms.Swap(nil); ms != nil {
				if e.fastSlot != nil {
					e.fastSlot.CompareAndSwap(ms, nil)
				}
				toRelease = append(toRelease, ms)
			}
		}
		clear(sh.byKey)
		clear(sh.bySQL)
		sh.partialProb = entryList{}
		sh.partialProt = entryList{}
		sh.preparedProb = entryList{}
		sh.preparedProt = entryList{}
		sh.partialBytes = 0
		sh.mu.Unlock()

		for _, ms := range toRelease {
			if err := ms.Release(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	c.background.Wait()
	return firstErr
}
