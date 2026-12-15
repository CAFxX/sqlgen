package genrt

// The chunks of one collection statement. A collection too large for one statement (the parameter limit) runs as
// several chunks of the same statement; on a wire pool they travel together instead of one network turn each.

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"slices"
)

const (
	// MaxChunksPerRoundTrip bounds the chunks of one call that travel in one batch on a wire pool: 16 chunks of the
	// default 16384 parameters are 262144 values. A call of more chunks runs them in groups of this many, in one
	// transaction (BEGIN, a turn per group, COMMIT).
	MaxChunksPerRoundTrip = 16

	// MaxBatchBytes bounds the payload of one group of chunks, in the units of ArgsBytes (ArgBytes per value, and the
	// bytes of text or data it holds, wherever its type keeps them). The batch holds the arguments and their
	// encoding at once (a few times the payload), so this and MaxChunksPerRoundTrip bound the memory a call holds
	// beyond its arguments: a group is closed before the chunk that would pass it is queued, so an oversized batch
	// is never built. A chunk of its own larger than the bound is a group of one chunk. The default 262144 values
	// of 16 chunks are 2 MiB of it.
	MaxBatchBytes = 4 << 20

	// StreamBatchRows is the number of rows a Stream method buffers before it runs them as one call, unless
	// MaxBatchBytes of them are buffered first: the bound of its memory, and of what it commits at once (a Stream is
	// not atomic as a whole: the batches before a failing one stay).
	StreamBatchRows = 4096
)

// ChunkCount is the number of chunks of totalRows rows when each but the last holds firstChunk rows.
func ChunkCount(totalRows, firstChunk int) int { return (totalRows + firstChunk - 1) / firstChunk }

// DistinctElems returns s without the elements equal to an earlier one, the others in their order: s itself when
// it repeats nothing, else a new slice (the caller's is never modified). Generated code calls it on a collection
// it splits into chunks whose repeats change nothing within one statement (an IN list, the rows a VALUES list
// joins into an UPDATE / DELETE): each chunk a repeat landed in would match it again.
//
// Elements compare with ==, except that a pointer element (a nullable list, []*int64) compares by the value it
// points to, as it binds that value or NULL. == removes only true repeats, so not every pair of values the
// database compares equal: strings under a case-insensitive collation, one instant as two time.Time locations,
// a NaN, two pointers to equal values inside a struct. An element type that == cannot compare without a
// possible panic (one holding a slice, a map, a function or an interface) is returned as it is.
func DistinctElems[T any](s []T) []T {
	if len(s) < 2 {
		return s
	}
	key := func(v T) any { return v }
	if t := reflect.TypeFor[T](); t.Kind() == reflect.Pointer {
		if !comparableByValue(t.Elem()) {
			return s
		}
		key = func(v T) any {
			if p := reflect.ValueOf(v); !p.IsNil() {
				return p.Elem().Interface()
			}
			return nilPointee{}
		}
	} else if !comparableByValue(t) {
		return s
	}
	seen := make(map[any]struct{}, len(s))
	var out []T
	for i, v := range s {
		k := key(v)
		if _, repeat := seen[k]; repeat {
			if out == nil {
				out = append(make([]T, 0, len(s)-1), s[:i]...)
			}
			continue
		}
		seen[k] = struct{}{}
		if out != nil {
			out = append(out, v)
		}
	}
	if out == nil {
		return s
	}
	return out
}

// nilPointee is the key of a nil pointer element in DistinctElems: of a type no pointee has.
type nilPointee struct{}

// comparableByValue reports whether == compares every value of t without panicking: t is comparable and holds no
// interface, whose dynamic value may not be.
func comparableByValue(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Interface:
		return false
	case reflect.Array:
		return comparableByValue(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if !comparableByValue(t.Field(i).Type) {
				return false
			}
		}
		return true
	}
	return t.Comparable()
}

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
	u           *unit // the call's Trace, when observed
	err         error // the first error the run returned, for the Trace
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
	if observing.Load() {
		r.ctx, r.u = cache.beginCall(ctx, caller, desc)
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
		r.u.endCall(-1, err)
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
	if r.u != nil {
		r.u.t.Tx = TxRolledBack // until Commit records the commit
	}
	return nil
}

// failed is err, after the chunk that ended with it dooms the caller's transaction, if sqlgen ends it: the
// sequential counterpart of what a failed Flush does.
func (r *ChunkRun) failed(err error) error {
	if err != nil && r.multi {
		r.txCache.pipelineFailed(err)
	}
	return r.note(err)
}

// note records err, if it is the run's first, for its Trace, and returns it.
func (r *ChunkRun) note(err error) error {
	if r.err == nil {
		r.err = err
	}
	return err
}

// chunkRan sets the rows of the chunk statement the Trace recorded last.
func (r *ChunkRun) chunkRan(rows int64) {
	if r.u == nil {
		return
	}
	if st := r.u.last(); st != nil {
		st.Rows = rows
	}
}

// Exec runs, or queues, one chunk of an exec statement: size rows, rendered from in, with args (which Exec releases).
func (r *ChunkRun) Exec(vk VariantKey, size int, in RenderInput, args *[]any) error {
	desc := r.desc
	if r.batched {
		if err := r.room(*args); err != nil {
			ReleaseArgs(args)
			return r.note(err)
		}
	}
	if r.batched {
		fut := r.group().QueueExec(desc.StmtID, desc, in.detached(), vk, nil, args, nil)
		r.takes = append(r.takes, fut.Result)
		return nil
	}
	res, err := r.cache.Exec(
		r.ctx, r.db, r.txCache, r.usePrepared, vk, desc.StmtID, r.shapeTag, size, nil, r.engine.dialect(), desc, &in, (*args)...)
	ReleaseArgs(args)
	if err != nil {
		return r.failed(err)
	}
	if r.u != nil {
		n, rerr := res.RowsAffected()
		if rerr != nil {
			n = -1
		}
		r.chunkRan(n)
	}
	r.res.add(res)
	return nil
}

// QueryChunk is Exec for a chunk of a read-only SELECT: the rows scan reads are appended to out, chunk after chunk,
// in order (a batched chunk's rows once its group ran). A statement that writes (INSERT ... RETURNING) is not run this
// way: a batch commits before its rows are read, so a row that cannot be scanned would leave the writes committed,
// which the sequential path rolls back.
//
// scan reads one row into dst, given the column and flag masks of the call (a function that captures nothing costs
// the call no allocation, which one that captured the masks would).
func QueryChunk[T any](
	r *ChunkRun, out *[]T, vk VariantKey, size int, in RenderInput, args *[]any,
	scan func(rs RowScanner, dst *T, colMask, flagMask uint64) error,
) error {
	desc := r.desc
	if r.batched {
		if err := r.room(*args); err != nil {
			ReleaseArgs(args)
			return r.note(err)
		}
	}
	if r.batched {
		colMask, flagMask := in.ColMask, in.FlagMask
		fut := QueueSlice(r.group(), desc.StmtID, desc, in.detached(), vk, nil, args, nil,
			func(rs RowScanner, dst *T) error { return scan(rs, dst, colMask, flagMask) })
		r.takes = append(r.takes, func() (sql.Result, error) {
			rows, err := fut.Get()
			*out = append(*out, rows...)
			return nil, err
		})
		return nil
	}
	rows, call, err := r.cache.Query(
		r.ctx, r.db, r.txCache, r.usePrepared, vk, desc.StmtID, r.shapeTag, size, nil, r.engine.dialect(), desc, &in, (*args)...)
	ReleaseArgs(args)
	if err != nil {
		return r.failed(err)
	}
	n := int64(0)
	for ; rows.Next(); n++ {
		// Scanned in place: a row read into a variable of its own would move it to the heap (scan is not known here).
		var zero T
		*out = append(*out, zero)
		if err := scan(rows, &(*out)[len(*out)-1], in.ColMask, in.FlagMask); err != nil {
			*out = (*out)[:len(*out)-1]
			ReleaseRows(r.txCache, r.engine, &rows, &call, err)
			return r.failed(err)
		}
	}
	err = rows.Err()
	ReleaseRows(r.txCache, r.engine, &rows, &call, err)
	if err == nil {
		r.chunkRan(n)
	}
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
		return r.note(err)
	}
	if pl.fbSet {
		r.batched = false // the connection declined the batch: the rest of the call does not render it again
	}
	for _, take := range takes {
		res, err := take()
		if err != nil {
			return r.note(err)
		}
		r.res.add(res)
	}
	return nil
}

// Commit runs what is queued and commits the transaction the run began. A call that reads (QueryChunk) ends here:
// returning the sum of results of its chunks, as Finish does, allocates it.
func (r *ChunkRun) Commit() error {
	if r.pl != nil {
		if err := r.flush(); err != nil {
			return err
		}
	}
	if r.autoTx != nil {
		if err := CommitTx(r.ctx, r.autoTx); err != nil {
			if r.u != nil && errors.Is(err, ErrCommitOutcomeUnknown) {
				r.u.t.Tx = TxUnknown
			}
			return r.note(err)
		}
		if r.u != nil {
			r.u.t.Tx = TxCommitted
		}
	}
	r.finished = true
	return nil
}

// Finish is Commit, and returns the sum of the chunks' results.
func (r *ChunkRun) Finish() (sql.Result, error) {
	if err := r.Commit(); err != nil {
		return nil, err
	}
	return r.res, nil
}

// detached is in for an operation that outlives the call, as a queued chunk does: the arrays the generated code
// keeps in its own frame for the slices of in are copied, so that they stay there (a reference from an operation
// would move them to the heap in every call, queued or not). Only the fields that generated code sets are carried.
func (in RenderInput) detached() RenderInput {
	return RenderInput{
		ColMask: in.ColMask, FlagMask: in.FlagMask, OrderSpec: in.OrderSpec, HasSeek: in.HasSeek,
		SliceLens: slices.Clone(in.SliceLens), TupleLens: slices.Clone(in.TupleLens), Subs: slices.Clone(in.Subs),
	}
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
	if u := r.u; u != nil {
		r.u = nil
		err := r.err
		if err == nil && !r.finished {
			err = errUnitPanicked // left before Finish without an error of its own
		}
		u.end(err)
	}
}
