package genrt

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
)

const (
	numCacheShards        = 16
	maxSinglePartialBytes = 256 * 1024 // 256 KB
)

// cacheConfig is what the CacheOptions configure.
type cacheConfig struct {
	MaxSQLVariants   int
	MaxPartialBytes  int
	MaxPreparedStmts int
	PromoteThreshold uint8
	MaxBatchParams   int
	Wire             WireMode
	Unprepared       bool
	Observer         func(*Trace)
	ObservedArgs     bool
}

// WireMode says what a Queries does with a pipeline that cannot run in a single network round trip.
type WireMode uint8

const (
	// WirePreferred (the default) runs a pipeline in a single round trip when the connection and the
	// batch allow it and otherwise statement by statement, with identical results. The fallback is counted
	// in CacheStats.SequentialPipelines and, by reason, in CacheStats.FallbackReasons, and logged once per
	// reason and Queries at Warn through log/slog's default logger, with the fix (not on SQLite, which has
	// no single-round-trip path).
	WirePreferred WireMode = iota
	// WireRequired turns every fallback into an error: the flush runs nothing and returns an error that
	// wraps ErrWireNotApplicable and says why. Use it where the single round trip is the point (a
	// latency budget, a service that must not silently lose it) and a test or a deployment that opened
	// the *sql.DB through the wrong driver should fail instead of running slower.
	WireRequired
	// WireOff runs every pipeline statement by statement, on the sequential path and with its results, also
	// where a single round trip is available, and counts each under FallbackWireOff, without logging them: the
	// way to say that is intended, or to measure what the single round trip saves.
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

// WithMaxPreparedStmts sets the maximum number of Tier-2 (hot) statements across all shards: prepared *sql.Stmt
// handles, or, on a driver that prepares in-band (MarkInbandPreparer), what each connection may keep prepared.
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

	// InbandPrepares counts the statements a driver that prepares in-band (pgxwire, mysqlwire: MarkInbandPreparer)
	// prepared on the connection that ran it, never on the pool (pgxwire in the write that ran it), and the server
	// confirmed it. A hot statement is prepared once per connection that runs it, and again after the
	// connection let it go (more hot statements than WithMaxPreparedStmts), the server lost it or a schema change
	// made it stale. It stays 0 on a driver that does not prepare in-band, and on a pool whose connections were
	// told not to (a QueryExecMode other than pgx's default).
	InbandPrepares uint64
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
	warned        atomic.Uint32 // the FallbackReasons already logged (bit i: reason i), see warnFallback
	wireRequired  bool
	wireOff       bool
	unprepared    bool
	// slots is the fast-slot table of a sqlgen.DB's cache, indexed by StmtID (slot); nil otherwise.
	slots          []atomic.Pointer[ManagedStmt]
	wireDescribes  atomic.Uint64
	inbandPrepares atomic.Uint64
	totalPrepared  atomic.Int64
	globalMaxPrep  int
	promoteThresh  uint8
	maxBatchParams int
	closed         atomic.Bool
	obs            *observer // WithObserver, nil when nothing observes the cache
	// mode is how Tier 2 holds a hot statement (prepareMode), fixed by the first *sql.DB the cache serves.
	mode atomic.Uint32
	// hint and cold are the value of PrepareHint in the context of a hot statement's call (the bound, globalMaxPrep)
	// and of any other's (0), made once.
	hint, cold *prepareHint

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
	c.hint = &prepareHint{prepare: cfg.MaxPreparedStmts, prepares: &c.inbandPrepares}
	c.cold = &prepareHint{prepares: &c.inbandPrepares}
	c.closing, c.cancelClosing = context.WithCancel(context.Background())
	if cfg.Observer != nil {
		c.obs = &observer{fn: cfg.Observer, args: cfg.ObservedArgs}
		observing.Store(true)
	}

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

// prepareMode is how Tier 2 holds a hot statement.
const (
	modeUnknown uint32 = iota // no *sql.DB seen yet: as modeStmt
	modeStmt                  // a *sql.Stmt prepared on the pool (PrepareContext)
	modeInband                // nothing: the driver prepares it in-band when told (MarkInbandPreparer)
)

// inbandFor reports whether the cache's hot statements are prepared in-band. The first non-nil db decides, for
// good: a cache serves one *sql.DB (its Queries' or sqlgen.DB's). Safe on a nil cache.
func (c *StmtCache) inbandFor(db *sql.DB) bool {
	if c == nil {
		return false
	}
	if m := c.mode.Load(); m != modeUnknown || db == nil {
		return m == modeInband
	}
	m := modeStmt
	if marksOf(db.Driver()).inband {
		m = modeInband
	}
	c.mode.CompareAndSwap(modeUnknown, m)
	return c.mode.Load() == modeInband
}

// withHint is ctx carrying PrepareHint prepare for a statement run through database/sql: on a cache that prepares
// in-band every statement carries it, so that the driver runs sqlgen's statements its own way (ctx itself
// otherwise, and on a nil cache).
func (c *StmtCache) withHint(ctx context.Context, prepare int) context.Context {
	if c == nil || c.mode.Load() != modeInband {
		return ctx
	}
	if prepare == 0 {
		return context.WithValue(ctx, prepareHintKey{}, c.cold)
	}
	return context.WithValue(ctx, prepareHintKey{}, c.hint)
}

// touch is resolve for a plain operation of a pipeline, whose connection runs it: it never prepares on the
// pool. It returns the text to send and PipelineOp.Prepare, or ok false when the caller renders the text.
//
// When the cache prepares in-band it counts, admits and promotes exactly as resolve does for a sequential call,
// once per operation (op.counted). Otherwise the connection runs the statement unprepared, and counting it would
// only make the sequential path prepare on the pool (a round trip each) statements it may never run: the cache is
// only read, for the text a sequential call cached, its stale replacement (replaceStale) included. Safe on a nil
// cache.
func (c *StmtCache) touch(op *PipelineOp, dialect Dialect) (text string, prepare int, ok bool) {
	in := &op.Input
	if c != nil && c.mode.Load() == modeInband {
		var err error
		if op.counted {
			text, prepare, err = c.peek(!op.unprepared, op.key, dialect, op.Desc, in)
		} else {
			shapeTag := ComputeBatchShapeTag(in.ColMask, in.FlagMask)
			_, text, prepare, err = c.resolve(context.Background(), nil, nil, !op.unprepared, op.key, op.stmtID, shapeTag,
				0, nil, dialect, op.Desc, in)
			op.counted = err == nil
		}
		return text, prepare, err == nil
	}
	if op.Desc != nil && op.Desc.StaticSQL != "" && in.ColMask == 0 && in.FlagMask == 0 {
		return op.Desc.StaticSQL, 0, true
	}
	if c == nil || c.closed.Load() {
		return "", 0, false
	}
	if !op.key.isExact() {
		c.sqlKeyed.Add(1)
		return "", 0, false
	}
	sh := &c.shards[op.key.hash()&(numCacheShards-1)]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if e := sh.byKey[op.key]; e != nil {
		return e.text, 0, true
	}
	return "", 0, false
}

// renderedKey is the key of a text the runtime rendered for a batch (hintRendered): not exact, so the statement is
// keyed by the text itself.
var renderedKey = VariantKey{inexactKeyBit}

// hintRendered sets SQL and Prepare of an operation whose text renderPipelineBatch rendered for the batch (gated,
// with an assertion, a recorded condition or forwarded values, a gated multi-row INSERT, a Try block's record), on
// a cache that prepares in-band. The rendering is a statement of its own, keyed by its text exactly as a statement
// keyed by its rendered SQL is: each use counts, and it is hot, so prepared, from its promoteThreshold-th use on,
// under the bounds of every statement (WithMaxSQLVariants and its bytes for the texts counted, WithMaxPreparedStmts
// for the hot ones, and per connection in the driver). The text of an operation is the same on every call of the
// same pipeline shape (its gates and records are numbered by their place in the pipeline, its values are bound);
// a text that changes with the values (an assertion's count) is a new statement each time, which no single use
// makes hot. A use is counted once (renderCounted): a batch rendered again for the same flush (sent once more
// after a stale statement or a doubted parameter type) only looks its text up. One a driver declines after
// rendering it was counted without being sent. The plain statement's own uses are counted apart (touch, and the
// sequential path of a batch that falls back).
//
// A hot operation's SQL is the cache's own copy of the text, never a slice of the batch's, which a connection would
// otherwise keep whole for as long as it holds the statement prepared. SQL is the text's replacement once it went
// stale (replaceStaleWire), and the rendering itself is then kept in renderedSQL. Prepare is 0 and renderedSQL empty
// on entry, and stay so on a cache that does not prepare.
func (c *StmtCache) hintRendered(op *PipelineOp) {
	rendered := op.SQL
	text, prepare, ok := c.countRendered(op, rendered)
	if !ok {
		return
	}
	op.Prepare = prepare
	if prepare > 0 || text != rendered {
		op.SQL = text
	}
	if text != rendered {
		op.renderedSQL = rendered
	}
}

// countRendered counts a use of rendered, the text of op rendered for its batch (hintRendered; for a driver that
// renders its batches itself, the text it would prepare: RenderMySQLBatch), once per flush (renderCounted), and
// returns the cache's copy of the text (or its replacement once stale) and PrepareHint. ok is false on a cache that
// does not prepare in-band, or for an operation that is never hot.
func (c *StmtCache) countRendered(op *PipelineOp, rendered string) (text string, prepare int, ok bool) {
	if c == nil || c.mode.Load() != modeInband || c.unprepared || op.unprepared || c.closed.Load() {
		return "", 0, false
	}
	h := hashString(rendered)
	if op.renderCounted {
		text, prepare = c.peekHashed(true, false, renderedKey, rendered, h, 0, nil, nil)
		return text, prepare, true
	}
	_, text, prepare, err := c.resolveHashed(context.Background(), nil, nil, true, true, false, renderedKey, rendered,
		h, 0, 0, 0, nil, 0, nil, nil)
	if err != nil { // the cache was closed meanwhile: as on a closed cache
		return "", 0, false
	}
	op.renderCounted = true
	return text, prepare, true
}

// peek is resolve on a cache that prepares in-band, for a use of the statement that touch counted already: it
// returns the text and PrepareHint and changes nothing, so that the use is not counted twice.
func (c *StmtCache) peek(usePrepared bool, key VariantKey, dialect Dialect, desc *QueryDescriptor, in *RenderInput,
) (string, int, error) {
	if c.closed.Load() {
		return "", 0, errors.New("sqlgen: statement cache is closed")
	}
	exact := key.isExact()
	var sqlStr string
	var h uint64
	if exact {
		h = key.hash()
	} else {
		sqlStr = BuildComposedSQL(desc, in, dialect)
		h = hashString(sqlStr)
	}
	text, prepare := c.peekHashed(usePrepared, exact, key, sqlStr, h, dialect, desc, in)
	return text, prepare, nil
}

// peekHashed is peek once the statement's shard is known (h, as for resolveHashed).
func (c *StmtCache) peekHashed(usePrepared, exact bool, key VariantKey, sqlStr string, h uint64, dialect Dialect,
	desc *QueryDescriptor, in *RenderInput,
) (string, int) {
	sh := &c.shards[h&(numCacheShards-1)]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if e := sh.lookupLocked(exact, key, sqlStr); e != nil {
		if usePrepared && !c.unprepared && e.hot() {
			return e.text, c.globalMaxPrep
		}
		return e.text, 0
	}
	if exact {
		sqlStr = BuildComposedSQL(desc, in, dialect)
	}
	return sh.textLocked(sqlStr), 0
}

// resolveUse is resolve for a statement of a pipeline run on the sequential path: peek when touch counted the
// use already (counted, set on the cache's in-band mode only), resolve otherwise.
func (c *StmtCache) resolveUse(
	ctx context.Context,
	db *sql.DB,
	txCache *TxStmtCache,
	usePrepared bool,
	counted bool,
	key VariantKey,
	stmtID uint32,
	shapeTag uint64,
	batchSize int,
	fastSlot *atomic.Pointer[ManagedStmt],
	dialect Dialect,
	desc *QueryDescriptor,
	in *RenderInput,
) (*ManagedStmt, string, int, error) {
	if counted {
		text, prepare, err := c.peek(usePrepared, key, dialect, desc, in)
		return nil, text, prepare, err
	}
	return c.resolve(ctx, db, txCache, usePrepared, key, stmtID, shapeTag, batchSize, fastSlot, dialect, desc, in)
}

// resolve looks up or renders a statement variation in the two-tier cache without closure allocations. It
// returns the statement's *sql.Stmt with a reference for the caller, or the text to send and, when the cache
// prepares in-band, its PrepareHint (0: unprepared).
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
) (*ManagedStmt, string, int, error) {
	if c == nil {
		return nil, BuildComposedSQL(desc, in, dialect), 0, nil
	}
	if c.closed.Load() {
		return nil, "", 0, errors.New("sqlgen: statement cache is closed")
	}
	usePrepared = usePrepared && !c.unprepared
	inband := c.inbandFor(db)

	if usePrepared && fastSlot != nil {
		if ms := fastSlot.Load(); ms != nil && ms.acquire() {
			c.fastHits.Add(1)
			return ms, "", 0, nil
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
	return c.resolveHashed(ctx, db, txCache, usePrepared, inband, exact, key, sqlStr, h, stmtID, shapeTag, batchSize,
		fastSlot, dialect, desc, in)
}

// resolveHashed is resolve once the statement's shard is known: h is the hash of key, or, when the statement is
// keyed by its text (not exact), of sqlStr. An exact key's text is rendered from desc and in on a miss only.
func (c *StmtCache) resolveHashed(
	ctx context.Context,
	db *sql.DB,
	txCache *TxStmtCache,
	usePrepared bool,
	inband bool,
	exact bool,
	key VariantKey,
	sqlStr string,
	h uint64,
	stmtID uint32,
	shapeTag uint64,
	batchSize int,
	fastSlot *atomic.Pointer[ManagedStmt],
	dialect Dialect,
	desc *QueryDescriptor,
	in *RenderInput,
) (*ManagedStmt, string, int, error) {
	shardIdx := int(h & (numCacheShards - 1))
	sh := &c.shards[shardIdx]

	sh.mu.Lock()
	entry := sh.lookupLocked(exact, key, sqlStr)

	// 1. Hit in Tier 2 (Prepared): its *sql.Stmt, or its text when it is prepared in-band
	if entry != nil && entry.hot() {
		ms := entry.ms.Load()
		if !usePrepared || ms == nil || ms.acquire() {
			sh.sketch.increment(entry.hash)
			sh.touchPreparedLocked(entry)
			switch {
			case !usePrepared:
				sh.partialHits++
				s := entry.text
				sh.mu.Unlock()
				return nil, s, 0, nil
			case ms == nil:
				sh.preparedHits++
				s := entry.text
				sh.mu.Unlock()
				return nil, s, c.globalMaxPrep, nil
			}
			sh.preparedHits++
			if fastSlot != nil {
				entry.fastSlot = fastSlot
				fastSlot.Store(ms)
			}
			sh.mu.Unlock()
			return ms, "", 0, nil
		}
	}

	// A statement can be prepared: on the pool, or in-band by the connection that runs it.
	canPrepare := usePrepared && (inband || db != nil) && sh.maxPrepared > 0 && c.globalMaxPrep > 0

	// 2. Hit in Tier 1 (Partial)
	if entry != nil {
		freq := sh.sketch.increment(entry.hash)
		sh.touchPartialLocked(entry)
		effThresh := sh.promoteThreshold
		if batchSize > 0 && effThresh > 1 && c.isPromotedBatchSize(stmtID, shapeTag, batchSize) {
			effThresh = 1
		}
		if canPrepare && !entry.preparing && freq >= effThresh {
			return c.tryPromoteLocked(ctx, db, txCache, inband, sh, shardIdx, entry, freq, stmtID, shapeTag, batchSize, fastSlot)
		}
		s := entry.text
		sh.partialHits++
		sh.mu.Unlock()
		return nil, s, 0, nil
	}

	// 3. Cache Miss (Unseen Variation)
	freq := sh.sketch.increment(h)
	sh.misses++
	effThresh := sh.promoteThreshold
	if batchSize > 0 && effThresh > 1 && c.isPromotedBatchSize(stmtID, shapeTag, batchSize) {
		effThresh = 1
	}

	if exact {
		sqlStr = BuildComposedSQL(desc, in, dialect)
	}

	if effThresh == 1 && canPrepare {
		e := sh.admitToTier1Locked(exact, key, sqlStr, h, freq, stmtID, shapeTag, batchSize, fastSlot, true)
		if e == nil {
			e = &cacheEntry{}
			sh.initEntry(e, exact, key, sqlStr, h, stmtID, shapeTag, batchSize, fastSlot)
			sh.insertMapLocked(e)
		}
		return c.tryPromoteLocked(ctx, db, txCache, inband, sh, shardIdx, e, freq, stmtID, shapeTag, batchSize, fastSlot)
	}

	// Standard Tier-1 W-TinyLFU Admission
	sh.admitToTier1Locked(exact, key, sqlStr, h, freq, stmtID, shapeTag, batchSize, fastSlot, false)
	text := sh.textLocked(sqlStr)
	sh.mu.Unlock()
	return nil, text, 0, nil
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
) (_ *sql.Rows, call Call, err error) {
	if err = checkParamLimit(desc, desc.engine, len(args), false); err != nil {
		return nil, call, err
	}
	returned := true
	if observing.Load() {
		if ctx, call.u = c.beginCall(ctx, txCache, desc); call.u != nil {
			returned = false
			defer func() { // registered first, so run last: after the statement left its transaction
				switch {
				case !returned:
					call.u.endCall(-1, errUnitPanicked) // the panic goes on
				case err != nil:
					call.u.endCall(-1, err) // else the call ends with its rows (ReleaseRows)
					call.u = nil
				}
			}()
		}
	}
	if txCache != nil {
		if err := txCache.admit(); err != nil {
			returned = true
			return nil, call, err
		}
		defer txCache.leave()
	}
	rows, ms, err := c.query(ctx, db, txCache, usePrepared, false, key, stmtID, shapeTag, batchSize, fastSlot, dialect, desc, in, args...)
	returned = true
	call.ms = ms
	return rows, call, err
}

// query is Query for a statement whose transaction, if it has one, already admitted it (a pipeline run's).
func (c *StmtCache) query(
	ctx context.Context,
	db *sql.DB,
	txCache *TxStmtCache,
	usePrepared bool,
	counted bool,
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
	ms, sqlStr, prepare, err := c.resolveUse(ctx, db, txCache, usePrepared, counted, key, stmtID, shapeTag, batchSize, fastSlot, dialect, desc, in)
	if err != nil {
		return nil, nil, txCache.offTx(desc.dbEngine(), err)
	}
	if err := txCache.materialize(ctx); err != nil {
		_ = ms.Release()
		return nil, nil, err
	}
	ctx = c.withHint(ctx, prepare)
	sent(ctx, desc, sqlStr, ms, prepare, args)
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
			sentAgain(ctx, desc, next, err, args)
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
			sentAgain(ctx, desc, next, err, args)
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
) (_ *sql.Row, call Call, err error) {
	if err = checkParamLimit(desc, desc.engine, len(args), false); err != nil {
		return nil, call, err
	}
	returned := true
	if observing.Load() {
		if ctx, call.u = c.beginCall(ctx, txCache, desc); call.u != nil {
			returned = false
			defer func() { // registered first, so run last: after the statement left its transaction
				switch {
				case !returned:
					call.u.endCall(-1, errUnitPanicked) // the panic goes on
				case err != nil:
					call.u.endCall(-1, err) // else the call ends with its row (EndRow)
					call.u = nil
				}
			}()
		}
	}
	if txCache != nil {
		if err := txCache.admit(); err != nil {
			returned = true
			return nil, call, err
		}
		defer txCache.leave()
	}
	row, ms, err := c.queryRow(ctx, db, txCache, usePrepared, false, key, stmtID, shapeTag, batchSize, fastSlot, dialect, desc, in, args...)
	returned = true
	call.ms = ms
	return row, call, err
}

// queryRow is QueryRow for a statement whose transaction, if it has one, already admitted it (a pipeline run's).
func (c *StmtCache) queryRow(
	ctx context.Context,
	db *sql.DB,
	txCache *TxStmtCache,
	usePrepared bool,
	counted bool,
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
	ms, sqlStr, prepare, err := c.resolveUse(ctx, db, txCache, usePrepared, counted, key, stmtID, shapeTag, batchSize, fastSlot, dialect, desc, in)
	if err != nil {
		return nil, nil, txCache.offTx(desc.dbEngine(), err)
	}
	if err := txCache.materialize(ctx); err != nil {
		_ = ms.Release()
		return nil, nil, err
	}
	ctx = c.withHint(ctx, prepare)
	sent(ctx, desc, sqlStr, ms, prepare, args)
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
				sentAgain(ctx, desc, next, err, args)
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
			sentAgain(ctx, desc, next, err, args)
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
) (res sql.Result, err error) {
	if err = checkParamLimit(desc, desc.engine, len(args), false); err != nil {
		return nil, err
	}
	returned := true
	if observing.Load() {
		var u *unit
		if ctx, u = c.beginCall(ctx, txCache, desc); u != nil {
			returned = false
			defer func() { // registered first, so run last: after the statement left its transaction
				if !returned {
					u.endCall(-1, errUnitPanicked) // the panic goes on
					return
				}
				u.endExec(res, err)
			}()
		}
	}
	if txCache != nil {
		if err := txCache.admit(); err != nil {
			returned = true
			return nil, err
		}
		defer txCache.leave()
	}
	res, err = c.exec(ctx, db, txCache, usePrepared, false, key, stmtID, shapeTag, batchSize, fastSlot, dialect, desc, in, args...)
	returned = true
	return res, err
}

// exec is Exec for a statement whose transaction, if it has one, already admitted it (a pipeline run's).
func (c *StmtCache) exec(
	ctx context.Context,
	db *sql.DB,
	txCache *TxStmtCache,
	usePrepared bool,
	counted bool,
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
	ms, sqlStr, prepare, err := c.resolveUse(ctx, db, txCache, usePrepared, counted, key, stmtID, shapeTag, batchSize, fastSlot, dialect, desc, in)
	if err != nil {
		return nil, txCache.offTx(desc.dbEngine(), err)
	}
	if err := txCache.materialize(ctx); err != nil {
		_ = ms.Release()
		return nil, err
	}
	ctx = c.withHint(ctx, prepare)
	sent(ctx, desc, sqlStr, ms, prepare, args)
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
				sentAgain(ctx, desc, next, err, args)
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
			sentAgain(ctx, desc, next, err, args)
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
	if e.hot() {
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

// warned holds one bit per FallbackReason.
const _ = uint32(32 - NumFallbackReasons)

// firstWarning reports whether reason is the first one of its kind to ask, once per cache: the caller logs it.
func (c *StmtCache) firstWarning(reason FallbackReason) bool {
	if reason >= NumFallbackReasons { // as noteSequential files it
		reason = FallbackOther
	}
	bit := uint32(1) << reason
	return c.warned.Load()&bit == 0 && c.warned.Or(bit)&bit == 0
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
		InbandPrepares:      c.inbandPrepares.Load(),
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
