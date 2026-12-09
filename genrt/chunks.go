package genrt

// The chunks of one collection statement. A collection too large for one statement (the parameter limit) runs as
// several chunks of the same statement; on a wire pool they travel together instead of one network turn each.

import (
	"context"
	"database/sql"
)

const (
	// MaxChunksPerRoundTrip bounds the chunks of one call that travel in one batch on a wire pool. The batch
	// holds the arguments and the rendered text of all its chunks at once, so this is also the bound of the
	// memory a call holds beyond its arguments: 16 chunks of the default 16384 parameters are 262144 values.
	// A call of more chunks runs them in groups of this many, in one transaction (BEGIN, a turn per group,
	// COMMIT).
	MaxChunksPerRoundTrip = 16

	// StreamBatchRows is the number of rows a Stream method buffers before it runs them as one call: the
	// bound of its memory, and of what it commits at once (a Stream is not atomic as a whole: the batches
	// before a failing one stay). Sixteen of the 256-row chunks it ran one at a time before.
	StreamBatchRows = 4096
)

// ChunkCount is the number of chunks of totalRows rows when each but the last holds firstChunk rows.
func ChunkCount(totalRows, firstChunk int) int { return (totalRows + firstChunk - 1) / firstChunk }

// ChunkRun runs the chunks of one call of a collection statement (used by generated code): one transaction when
// there are several, and, on a wire pool, one network turn for up to MaxChunksPerRoundTrip chunks.
//
// A call of one chunk is that statement, in the caller's transaction or none. Several chunks are atomic: in the
// caller's transaction, or in one the run begins and Finish commits (Close rolls it back when the run did not
// get there). On a pool whose connections run batches (WrapConnector, pgxwire, mysqlwire) the chunks are
// queued as the operations of a pipeline and sent in groups: a call of at most MaxChunksPerRoundTrip chunks
// outside a transaction is a single BEGIN, chunks and COMMIT turn; more are BEGIN, a turn per group, COMMIT.
// A batch the connection declines (a packet larger than the server's limit) runs on the sequential path, which is
// what every other pool always does: one statement at a time, with the same results and errors.
type ChunkRun struct {
	ctx         context.Context
	db          *sql.DB
	cache       *StmtCache
	usePrepared bool
	engine      Engine
	desc        *QueryDescriptor // the statement every chunk runs
	shapeTag    uint64
	txCache     *TxStmtCache // where the chunks run: the caller's, the run's own, or none
	autoTx      *sql.Tx      // the transaction the run began, nil when it has none
	batched     bool
	parts       Parts
	pl          *Pipeline      // the group being queued
	takes       []func() error // for each of its chunks, what to do with the result once the group ran
	res         BatchExecResult
	finished    bool
}

// BeginChunks starts the run of a call of chunks chunks of the statement desc (shapeTag: genrt.ComputeBatchShapeTag of
// the call's column and flag masks) in the caller's transaction caller (nil: none).
func BeginChunks(
	ctx context.Context, db *sql.DB, cache *StmtCache, caller *TxStmtCache, usePrepared bool, engine Engine,
	desc *QueryDescriptor, shapeTag uint64, chunks int,
) (*ChunkRun, error) {
	r := &ChunkRun{
		ctx: ctx, db: db, cache: cache, usePrepared: usePrepared, engine: engine, desc: desc, shapeTag: shapeTag, txCache: caller,
	}
	r.parts = BeginParts(caller, chunks > 1)
	if chunks <= 1 {
		return r, nil
	}
	r.batched = db != nil && cache != nil && !cache.wireOff && marksOf(db.Driver()).wrapped
	if caller != nil || (r.batched && chunks <= MaxChunksPerRoundTrip) {
		return r, nil // the group is its own transaction (the batch's BEGIN and COMMIT), or the caller's
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		r.parts.End()
		return nil, err
	}
	r.autoTx, r.txCache = tx, NewTxStmtCache(tx)
	return r, nil
}

// Exec runs, or queues, one chunk of an exec statement: size rows, rendered from in, with args (which Exec releases).
func (r *ChunkRun) Exec(vk VariantKey, size int, in RenderInput, args *[]any) error {
	desc := r.desc
	if !r.batched {
		res, err := r.cache.Exec(
			r.ctx, r.db, r.txCache, r.usePrepared, vk, desc.StmtID, r.shapeTag, size, nil, r.engine.dialect(), desc, &in, (*args)...)
		ReleaseArgs(args)
		if err != nil {
			return err
		}
		r.res.add(res)
		return nil
	}
	fut := r.group().QueueExec(desc.StmtID, desc, in, vk, nil, args, nil)
	return r.queued(func() error {
		res, err := fut.Result()
		if err != nil {
			return err
		}
		r.res.add(res)
		return nil
	})
}

// QueryChunk is Exec for a chunk of a read-only SELECT: the rows scan reads are appended to out, chunk after chunk,
// in order. A statement that writes (INSERT ... RETURNING) is not run this way: a batch commits before its rows are
// read, so a row that cannot be scanned would leave the writes committed, which the sequential path rolls back.
func QueryChunk[T any](
	r *ChunkRun, out *[]T, vk VariantKey, size int, in RenderInput, args *[]any, scan func(RowScanner, *T) error,
) error {
	desc := r.desc
	if !r.batched {
		rows, ms, err := r.cache.Query(
			r.ctx, r.db, r.txCache, r.usePrepared, vk, desc.StmtID, r.shapeTag, size, nil, r.engine.dialect(), desc, &in, (*args)...)
		ReleaseArgs(args)
		if err != nil {
			return err
		}
		var item T // one for the chunk, as in the Seq form: scan sets every field
		for rows.Next() {
			if err := scan(rows, &item); err != nil {
				ReleaseRows(r.txCache, r.engine, &rows, &ms)
				return err
			}
			*out = append(*out, item)
		}
		err = rows.Err()
		ReleaseRows(r.txCache, r.engine, &rows, &ms)
		return err
	}
	fut := QueueSlice(r.group(), desc.StmtID, desc, in, vk, nil, args, nil, scan)
	return r.queued(func() error {
		rows, err := fut.Get()
		*out = append(*out, rows...)
		return err
	})
}

// group is the pipeline the next chunk is queued on.
func (r *ChunkRun) group() *Pipeline {
	if r.pl == nil {
		r.pl = NewPipeline(r.ctx, r.db, r.cache, r.txCache, r.usePrepared, r.engine)
		r.pl.optional = true
	}
	return r.pl
}

// queued notes a chunk queued on the group, whose result take hands on once the group ran, and sends a full group.
func (r *ChunkRun) queued(take func() error) error {
	r.takes = append(r.takes, take)
	if len(r.takes) < MaxChunksPerRoundTrip {
		return nil
	}
	return r.flush()
}

// flush sends the queued group and takes its results.
func (r *ChunkRun) flush() error {
	pl, takes := r.pl, r.takes
	r.pl, r.takes = nil, nil
	if err := pl.Flush(); err != nil {
		return err
	}
	for _, take := range takes {
		if err := take(); err != nil {
			return err
		}
	}
	return nil
}

// Finish runs what is queued, commits the transaction the run began and returns the sum of the chunks' results.
func (r *ChunkRun) Finish() (sql.Result, error) {
	if r.pl != nil {
		if err := r.flush(); err != nil {
			return nil, err
		}
	}
	if r.autoTx != nil {
		if err := CommitTx(r.ctx, r.autoTx); err != nil {
			return nil, err
		}
	}
	r.finished = true
	return r.res, nil
}

// Close ends the run, however it went: what was queued and not sent is dropped, and a transaction the run began
// and did not commit is rolled back.
func (r *ChunkRun) Close() {
	if r.pl != nil {
		r.pl.releaseArgBufs()
	}
	if r.autoTx != nil {
		if !r.finished {
			_ = r.autoTx.Rollback()
		}
		_ = r.txCache.Close()
	}
	r.parts.End()
}
