package genrt

// Batch statements: how many rows one statement may take, how long its IN lists are sent (padded to few shapes),
// and which chunk sizes are worth preparing.

import (
	"math/bits"
	"sync/atomic"
)

type batchShapeKey struct {
	stmtID   uint32
	shapeTag uint64
}

type batchShapeTracker struct {
	sketch        tinyLFUSketch
	promotedSizes map[int]struct{}
}

// batchParamLimit returns the configured maximum bind parameters per batch chunk.
func (c *StmtCache) batchParamLimit() int {
	if c == nil || c.maxBatchParams <= 0 {
		return defaultMaxBatchParams
	}
	return c.maxBatchParams
}

// maxPlaceholders is the most placeholders one statement may carry on every engine but SQLite: the 16-bit
// parameter count of PostgreSQL's protocol (CockroachDB's too) and of MySQL's prepared statements (MariaDB's
// and TiDB's too).
const maxPlaceholders = 65535

// paramLimit is the most parameters one statement may bind on e: maxPlaceholders, but SQLite's 32766
// (SQLITE_MAX_VARIABLE_NUMBER). The zero Engine of a descriptor built by hand takes maxPlaceholders.
func (e Engine) paramLimit() int {
	if e == EngineSQLite {
		return 32766
	}
	return maxPlaceholders
}

// PadListLimit is the longest an IN list is padded to (PadLen) wherever the generated code does not bound the
// statement's parameter count: every statement but a batch one (one collection at the top level of a kind: exec or
// kind: many statement without Order, Seek or composed queries), every Pipeline method (a pipeline condition adds
// parameters) and every composed query. Such a list gains fewer than PadListLimit/2 parameters, and a method or
// Pipeline method whose padded arguments pass the engine's limit (PastParamLimit) sends its lists unpadded instead.
// The method of a batch statement pads up to its chunk's row limit, which bounds it exactly.
const PadListLimit = 1024

// PadLen is the number of elements an IN list of n elements is sent as when the statement takes at most limit: n
// rounded up to a power of two, at most limit. Every length up to limit is then one of at most floor(log2(limit))+2
// statement shapes instead of a shape of its own, at the cost of fewer than n extra parameters. PadArgs appends
// the extra elements, copies of the list's last one: x IN (a, b, b) is x IN (a, b) for every x, NULL included, and
// so is NOT IN. A list of fewer than two elements, or of limit or more, is sent as it is.
func PadLen(n, limit int) int {
	if n < 2 || n >= limit {
		return n
	}
	return min(1<<bits.Len(uint(n-1)), limit)
}

// PastParamLimit reports whether a statement of args arguments passes engine's parameter limit. A statement
// whose lists were padded to PadListLimit and that passes it is made again with its lists as they are (a limit
// of 0), so padding never fails a statement that fits without it.
func PastParamLimit(engine Engine, args int) bool { return args > engine.paramLimit() }

// checkParamLimit returns the *CollectionTooLargeError of a statement of desc that binds n parameters when n
// passes engine's parameter limit, and nil otherwise. Every path runs it before sending anything
// (StmtCache.Query, QueryRow and Exec; a pipeline's flush, its conditions' parameters counted), so a
// statement too large for one statement fails alike on every driver and path, never with the error of
// whichever driver it reached. The methods of a chunked statement stay within it by construction.
func checkParamLimit(desc *QueryDescriptor, engine Engine, n int, pipeline bool) error {
	if !PastParamLimit(engine, n) {
		return nil
	}
	return &CollectionTooLargeError{Statement: desc.Name, Package: desc.Package, Items: n, Limit: engine.paramLimit(), Params: true,
		Reason: desc.NotChunked, Pipeline: pipeline}
}

// PadArgs pads the IN list of n elements that ends args to PadLen(n, limit) elements, with copies of its last one.
func PadArgs(args *[]any, n, limit int) {
	extra := PadLen(n, limit) - n
	if extra == 0 {
		return
	}
	last := (*args)[len(*args)-1]
	for range extra {
		*args = append(*args, last)
	}
}

// MaxRowsPerBatch computes the maximum rows per statement given engine's parameter limit,
// WithMaxBatchParams, scalar parameter count S, and tuple arity F.
func (c *StmtCache) MaxRowsPerBatch(engine Engine, scalarCount, tupleFields int) int {
	wireLimit := engine.paramLimit()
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
// A collection that fits one statement under the engine's limit (remainingRows <= maxRowsPerStmt, and at most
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
