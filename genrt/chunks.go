package genrt

// The chunks of one collection statement. A collection too large for one statement (the parameter limit) runs as
// several chunks of the same statement; on a wire pool they travel together instead of one network turn each.

import (
	"context"
	"database/sql"
	"encoding/json"
)

const (
	// MaxChunksPerRoundTrip bounds the chunks of one call that travel in one batch on a wire pool: 16 chunks of the
	// default 16384 parameters are 262144 values. A call of more chunks runs them in groups of this many, in one
	// transaction (BEGIN, a turn per group, COMMIT).
	MaxChunksPerRoundTrip = 16

	// MaxBatchBytes bounds the payload of one group of chunks, in the units of ArgsBytes (ArgBytes per value, and the
	// length of a string or byte-slice value). The batch holds the arguments and their encoding at once (a few times
	// the payload), so this and MaxChunksPerRoundTrip bound the memory a call holds beyond its arguments: a group is
	// closed before the chunk that would pass it is queued, so an oversized batch is never built. A chunk of its own
	// larger than the bound is a group of one chunk. The default 262144 values of 16 chunks are 2 MiB of it.
	MaxBatchBytes = 4 << 20

	// ArgBytes is the size ArgsBytes gives a value that is not a string or a byte slice.
	ArgBytes = 8

	// StreamBatchRows is the number of rows a Stream method buffers before it runs them as one call, unless
	// MaxBatchBytes of them are buffered first: the bound of its memory, and of what it commits at once (a Stream is
	// not atomic as a whole: the batches before a failing one stay).
	StreamBatchRows = 4096
)

// ArgsBytes estimates the payload of the arguments of a chunk: ArgBytes per value, and the length of a string or
// byte-slice value as well. It is the cheap measure of the size of a batch, taken before anything is rendered.
func ArgsBytes(args []any) int {
	n := len(args) * ArgBytes
	for _, a := range args {
		switch v := a.(type) {
		case string:
			n += len(v)
		case []byte:
			n += len(v)
		case json.RawMessage:
			n += len(v)
		case sql.NullString:
			n += len(v.String)
		}
	}
	return n
}

// ChunkCount is the number of chunks of totalRows rows when each but the last holds firstChunk rows.
func ChunkCount(totalRows, firstChunk int) int { return (totalRows + firstChunk - 1) / firstChunk }

// ChunkRun runs the chunks of one call of a collection statement (used by generated code): one transaction when
// there are several, and, on a wire pool, one network turn for the chunks that fit one group.
//
// A call of one chunk is that statement, in the caller's transaction or none. Several chunks are atomic: in the
// caller's transaction, or in one the run begins and Finish commits (Close rolls it back when the run did not
// get there); a failed chunk also dooms the caller's transaction when sqlgen ends it (InTx), as a failed pipeline
// does, so that a callback that swallows the error cannot commit the chunks before it. On a pool whose connections
// run batches (WrapConnector, pgxwire, mysqlwire) the chunks are queued as the operations of a pipeline and sent in
// groups of at most MaxChunksPerRoundTrip chunks and MaxBatchBytes of payload: a call of one group outside a
// transaction is a single BEGIN, chunks and COMMIT turn; a call of more begins its transaction when the first group
// is full (so before anything is sent), and is BEGIN, a turn per group, COMMIT. A batch the connection declines (a
// packet larger than the server's limit) runs on the sequential path, which is what every other pool always does:
// one statement at a time, with the same results and errors; the rest of the call then runs that way, and is not
// rendered as a batch again.
//
// Declare it as a variable and call Begin: a call of a single chunk then allocates nothing for it.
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
	multi       bool         // the call has more than one chunk
	batched     bool         // the chunks are queued on a group
	parts       Parts
	pl          *Pipeline                    // the group being queued
	takes       []func() (sql.Result, error) // for each of its chunks, what to do with the result once the group ran
	queued      int                          // the payload of the group, in the units of ArgsBytes
	res         BatchExecResult
	finished    bool
}

// Begin starts the run of a call of chunks chunks of the statement desc (shapeTag: ComputeBatchShapeTag of the
// call's column and flag masks) in the caller's transaction caller (nil: none).
func (r *ChunkRun) Begin(
	ctx context.Context, db *sql.DB, cache *StmtCache, caller *TxStmtCache, usePrepared bool, engine Engine,
	desc *QueryDescriptor, shapeTag uint64, chunks int,
) error {
	*r = ChunkRun{
		ctx: ctx, db: db, cache: cache, usePrepared: usePrepared, engine: engine, desc: desc, shapeTag: shapeTag,
		txCache: caller, multi: chunks > 1,
	}
	r.parts = BeginParts(caller, r.multi)
	if !r.multi {
		return nil
	}
	r.batched = db != nil && cache != nil && !cache.wireOff && marksOf(db.Driver()).wrapped
	if caller != nil || r.batched {
		return nil // the transaction is the caller's, or the batch's own BEGIN and COMMIT (see room)
	}
	if err := r.beginTx(); err != nil {
		r.parts.End()
		return err
	}
	return nil
}

// beginTx begins the transaction of the run, if it is not in one.
func (r *ChunkRun) beginTx() error {
	if r.txCache != nil {
		return nil
	}
	tx, err := r.db.BeginTx(r.ctx, nil)
	if err != nil {
		return err
	}
	r.autoTx, r.txCache = tx, NewTxStmtCache(tx)
	return nil
}

// failed is err, after the chunk that ended with it dooms the caller's transaction, if sqlgen ends it: the
// sequential counterpart of what a failed Flush does.
func (r *ChunkRun) failed(err error) error {
	if err != nil && r.multi {
		r.txCache.pipelineFailed(err)
	}
	return err
}

// Exec runs, or queues, one chunk of an exec statement: size rows, rendered from in, with args (which Exec releases).
func (r *ChunkRun) Exec(vk VariantKey, size int, in RenderInput, args *[]any) error {
	desc := r.desc
	if r.batched {
		if err := r.room(*args); err != nil {
			ReleaseArgs(args)
			return err
		}
	}
	if r.batched {
		fut := r.group().QueueExec(desc.StmtID, desc, in, vk, nil, args, nil)
		r.takes = append(r.takes, fut.Result)
		return nil
	}
	res, err := r.cache.Exec(
		r.ctx, r.db, r.txCache, r.usePrepared, vk, desc.StmtID, r.shapeTag, size, nil, r.engine.dialect(), desc, &in, (*args)...)
	ReleaseArgs(args)
	if err != nil {
		return r.failed(err)
	}
	r.res.add(res)
	return nil
}

// QueryChunk is Exec for a chunk of a read-only SELECT: the rows scan reads are appended to out, chunk after chunk,
// in order (a batched chunk's rows once its group ran). A statement that writes (INSERT ... RETURNING) is not run this
// way: a batch commits before its rows are read, so a row that cannot be scanned would leave the writes committed,
// which the sequential path rolls back.
func QueryChunk[T any](
	r *ChunkRun, out *[]T, vk VariantKey, size int, in RenderInput, args *[]any, scan func(RowScanner, *T) error,
) error {
	desc := r.desc
	if r.batched {
		if err := r.room(*args); err != nil {
			ReleaseArgs(args)
			return err
		}
	}
	if r.batched {
		fut := QueueSlice(r.group(), desc.StmtID, desc, in, vk, nil, args, nil, scan)
		r.takes = append(r.takes, func() (sql.Result, error) {
			rows, err := fut.Get()
			*out = append(*out, rows...)
			return nil, err
		})
		return nil
	}
	rows, ms, err := r.cache.Query(
		r.ctx, r.db, r.txCache, r.usePrepared, vk, desc.StmtID, r.shapeTag, size, nil, r.engine.dialect(), desc, &in, (*args)...)
	ReleaseArgs(args)
	if err != nil {
		return r.failed(err)
	}
	var item T // one for the chunk, as in the Seq form: scan sets every field
	for rows.Next() {
		if err := scan(rows, &item); err != nil {
			ReleaseRows(r.txCache, r.engine, &rows, &ms)
			return r.failed(err)
		}
		*out = append(*out, item)
	}
	err = rows.Err()
	ReleaseRows(r.txCache, r.engine, &rows, &ms)
	return r.failed(err)
}

// group is the pipeline the next chunk is queued on.
func (r *ChunkRun) group() *Pipeline {
	if r.pl == nil {
		r.pl = NewPipeline(r.ctx, r.db, r.cache, r.txCache, r.usePrepared, r.engine)
		r.pl.optional = true
	}
	return r.pl
}

// room makes room in the group for a chunk of args: when the chunk would pass the count or the payload bound of the
// group, the group is sent first. The group is not full until another chunk comes, so a call of exactly one group
// is still a single turn; and when one does come, the call has several groups, which run in one transaction, begun
// here, before anything is sent.
func (r *ChunkRun) room(args []any) error {
	n := ArgsBytes(args)
	if len(r.takes) > 0 && (len(r.takes) >= MaxChunksPerRoundTrip || r.queued+n > MaxBatchBytes) {
		if err := r.beginTx(); err != nil {
			return err
		}
		if err := r.flush(); err != nil {
			return err
		}
	}
	r.queued += n
	return nil
}

// flush sends the queued group and takes its results.
func (r *ChunkRun) flush() error {
	pl, takes := r.pl, r.takes
	r.pl, r.takes, r.queued = nil, nil, 0
	pl.txCache = r.txCache // the run's own transaction may have begun since the group was started
	if err := pl.Flush(); err != nil {
		return err
	}
	if pl.fbSet {
		r.batched = false // the connection declined the batch: the rest of the call does not render it again
	}
	for _, take := range takes {
		res, err := take()
		if err != nil {
			return err
		}
		r.res.add(res)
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
