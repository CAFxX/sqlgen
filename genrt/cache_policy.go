package genrt

// The statement cache's policy: the entry tiers, the TinyLFU frequency sketch, the segmented LRU lists of a
// shard, and admission, promotion and eviction.

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// EntryState describes the cache residency tier of a statement variation.
type EntryState uint8

const (
	// StateAbsent indicates the variation is not present in either cache tier.
	StateAbsent EntryState = iota
	// StatePartial indicates the variation's rendered SQL string is cached in Tier 1.
	StatePartial
	// StatePrepared indicates the variation is hot, in Tier 2: it has an open *sql.Stmt cached, or the driver
	// prepares it in-band (MarkInbandPreparer).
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

// hot reports whether e is in Tier 2: it holds a *sql.Stmt, or the driver prepares it in-band.
func (e *cacheEntry) hot() bool { return e.tier == tierPreparedProb || e.tier == tierPreparedProt }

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
	if key == renderedKey {
		// A text rendered for a batch (hintRendered) is a slice of the batch's: the entry must not keep all of it.
		sqlStr = strings.Clone(sqlStr)
	}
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
// When the cache prepares in-band (inband) promotion is bookkeeping: the entry is marked hot, under the same
// bound and the same rule for whom to demote, and the caller gets its text with the PrepareHint.
//
// Otherwise the statement is prepared on the pool, db.PrepareContext, which takes a connection of it. txCache is
// set when the caller holds one, its transaction's: on a pool with a limit (SetMaxOpenConns) every other
// connection may be taken, by work that may itself wait for this call or this transaction, so neither ever waits
// for one: the caller runs the statement as text and it is prepared in the background (prepareInBackground), at
// most one per shard, hence per statement, at a time. A pool of one connection leaves the statements of its
// transactions as text.
func (c *StmtCache) tryPromoteLocked(
	ctx context.Context,
	db *sql.DB,
	txCache *TxStmtCache,
	inband bool,
	sh *cacheShard,
	shardIdx int,
	entry *cacheEntry,
	freq uint8,
	stmtID uint32,
	shapeTag uint64,
	batchSize int,
	fastSlot *atomic.Pointer[ManagedStmt],
) (*ManagedStmt, string, int, error) {
	s := entry.text
	maxOpen := 0
	if txCache != nil && !inband {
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
		return nil, s, 0, nil
	}
	if inband {
		return c.finishPromotionLocked(sh, shardIdx, entry, s, nil, nil, stmtID, shapeTag, batchSize, fastSlot)
	}

	entry.preparing = true
	if background {
		sh.preparingInBackground = true
		c.background.Go(func() {
			c.prepareInBackground(ctx, db, sh, shardIdx, entry, s, stmtID, shapeTag, batchSize, fastSlot)
		})
		sh.mu.Unlock()
		return nil, s, 0, nil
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
	if ms, _, _, _ := c.finishPromotionLocked(sh, shardIdx, entry, s, prepared, err, stmtID, shapeTag, batchSize, fastSlot); ms != nil {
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
// returns the statement with a reference for the caller. A nil prepared without err promotes the entry of a cache
// that prepares in-band: it is hot without a *sql.Stmt and the caller gets s with its PrepareHint. Caller must
// hold sh.mu, which it unlocks.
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
) (*ManagedStmt, string, int, error) {
	entry.preparing = false
	if err != nil {
		if entry.tier == tierNone {
			sh.removeMapLocked(entry)
		}
		sh.mu.Unlock()
		return nil, "", 0, err
	}
	if c.closed.Load() {
		sh.mu.Unlock()
		if prepared != nil {
			_ = prepared.Close()
		}
		return nil, "", 0, errors.New("sqlgen: statement cache is closed")
	}
	if !entry.inMap || entry.text != s {
		// The statement went stale while it was being prepared: it serves this call only. (An entry that
		// left the map is unreachable while partialVictim skips preparing entries; the guard keeps a future
		// eviction path from attaching the statement to an entry that was recycled.) In-band promotion never
		// drops the lock, so prepared is set.
		if entry.tier == tierNone {
			sh.removeMapLocked(entry)
		}
		newMS := newManagedStmt(prepared, 1)
		newMS.text = s
		sh.mu.Unlock()
		return newMS, "", 0, nil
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

	var newMS *ManagedStmt
	if prepared != nil {
		newMS = newManagedStmt(prepared, 2)
		newMS.text = s
		entry.ms.Store(newMS)
		if fastSlot != nil {
			entry.fastSlot = fastSlot
			fastSlot.Store(newMS)
		}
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
	if newMS == nil {
		return nil, s, c.globalMaxPrep, nil
	}
	return newMS, "", 0, nil
}
