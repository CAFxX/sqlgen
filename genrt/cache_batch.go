package genrt

// Batch statements: how many rows one statement may take, and which chunk sizes are worth preparing.

import (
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
