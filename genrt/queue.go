package genrt

// Queueing operations on a pipeline: statements, their NoOp forms and Abort.

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
)

// QueueExec queues an exec operation on p and returns its *ExecFuture.
func (p *Pipeline) QueueExec(
	stmtID uint32,
	desc *QueryDescriptor,
	in RenderInput,
	key VariantKey,
	fastSlot *atomic.Pointer[ManagedStmt],
	argBuf *[]any,
	expandErr error,
) *ExecFuture {
	if expandErr != nil {
		p.setBuildError(expandErr)
	}
	in.BranchGates = p.cloneGates()
	fut := &ExecFuture{pl: p}
	var args []any
	if argBuf != nil {
		args = *argBuf
	}
	opPtr := p.appendOp(PipelineOp{
		stmtID:        stmtID,
		Desc:          desc,
		Input:         in,
		Decorators:    OpDecorators{AssertRows: -1},
		key:           key,
		fastSlot:      fastSlot,
		Args:          args,
		argBuf:        argBuf,
		HasResultCols: false,
		OnSkipped: func() {
			fut.skipped = true
			if fut.op != nil {
				fut.op.Skipped = true
			}
		},
		OnDone: func(rowCount int64, err error) {
			fut.err = err
			if fut.op != nil {
				fut.op.RowCount = rowCount
			}
		},
		execSeq: func(ctx context.Context, pl *Pipeline, op *PipelineOp) error {
			shapeTag := ComputeBatchShapeTag(op.Input.ColMask, op.Input.FlagMask)
			res, err := pl.cache.exec(ctx, pl.db, pl.txCache, pl.usePrepared, op.counted, op.key, op.stmtID, shapeTag, 0, op.fastSlot, pl.dialect, op.Desc, &op.Input, op.Args...)
			if err != nil {
				fut.err = err
				op.Err = err
				return err
			}
			if res != nil && pl.dialect == DialectDollar {
				res = noLastInsertID{res}
			}
			fut.res = res
			if res != nil {
				if n, err := res.RowsAffected(); err == nil {
					op.RowCount = n
				}
			}
			return nil
		},
	})
	fut.op = opPtr
	return fut
}

// QueueExecNoop queues an exec operation that has nothing to execute (the statement's multi-row VALUES
// collection is empty) and returns its *ExecFuture. No SQL is sent for it, on any path: the future
// resolves to zero rows affected and no error, a condition over it sees zero rows, and inside an untaken
// If branch it is skipped like any other operation.
func (p *Pipeline) QueueExecNoop() *ExecFuture {
	fut := &ExecFuture{pl: p}
	fut.op = p.queueNoop(func() { fut.skipped = true }, func(err error) { fut.err = err })
	return fut
}

// QueueSliceNoop is QueueExecNoop for a multi-row statement, desc: the SliceFuture resolves to no rows.
func QueueSliceNoop[T any](p *Pipeline, desc *QueryDescriptor) *SliceFuture[T] {
	fut := &SliceFuture[T]{pl: p}
	fut.op = p.queueNoop(func() { fut.skipped = true }, func(err error) { fut.err = err })
	fut.op.noOpDesc = desc
	p.holdToEngine(desc, fut.op.opIdx)
	return fut
}

// queueNoop queues a NoOp. onDone receives the operation's error (a failing assertion on it), so its
// future reports that error like the future of any other failing operation.
func (p *Pipeline) queueNoop(onSkipped func(), onDone func(err error)) *PipelineOp {
	var in RenderInput
	in.BranchGates = p.cloneGates()
	p.noOps++
	var opPtr *PipelineOp
	opPtr = p.appendOp(PipelineOp{
		Input:      in,
		Decorators: OpDecorators{AssertRows: -1},
		noOp:       true,
		OnSkipped: func() {
			onSkipped()
			opPtr.Skipped = true
		},
		OnDone:  func(_ int64, err error) { onDone(err) },
		execSeq: func(context.Context, *Pipeline, *PipelineOp) error { return nil },
	})
	return opPtr
}

// plainNoOp reports whether op is a NoOp nothing else depends on: no assertion, and no condition recorded
// over it (those need the operation to run, which only the sequential path can do without SQL).
func (op *PipelineOp) plainNoOp() bool {
	d := &op.Decorators
	return op.noOp && d.AssertRows < 0 && d.ProduceCond == nil && len(d.ExtraConds) == 0 && len(d.LeafRecs) == 0 &&
		len(d.ValRecs) == 0
}

// QueueRow queues a single-row ("one") operation on p and returns its *RowFuture[T].
func QueueRow[T any](
	p *Pipeline,
	stmtID uint32,
	desc *QueryDescriptor,
	in RenderInput,
	key VariantKey,
	fastSlot *atomic.Pointer[ManagedStmt],
	argBuf *[]any,
	expandErr error,
	scan func(RowScanner, *T) error,
) *RowFuture[T] {
	if expandErr != nil {
		p.setBuildError(expandErr)
	}
	in.BranchGates = p.cloneGates()
	fut := &RowFuture[T]{pl: p}
	var args []any
	if argBuf != nil {
		args = *argBuf
	}
	opPtr := p.appendOp(PipelineOp{
		stmtID:        stmtID,
		Desc:          desc,
		Input:         in,
		Decorators:    OpDecorators{AssertRows: -1},
		key:           key,
		fastSlot:      fastSlot,
		Args:          args,
		argBuf:        argBuf,
		HasResultCols: true,
		IsSingleRow:   true,
		OnSkipped: func() {
			fut.skipped = true
			if fut.op != nil {
				fut.op.Skipped = true
			}
		},
		OnDone: func(rowCount int64, err error) {
			if err != nil {
				fut.err = err
			}
			if fut.op != nil {
				fut.op.RowCount = rowCount
			}
		},
		ScanWireRows: func(rows *sql.Rows) (int64, error) {
			matched, err := fut.readRows(rows, newWireRowScanner(rows, fut.op), fut.op, scan)
			fut.err = err
			return min(matched, 1), err
		},
		execSeq: func(ctx context.Context, pl *Pipeline, op *PipelineOp) error {
			if op.countRows || len(op.Input.ColPreds) > 0 {
				// A producer of a forwarded value, which must know whether it matched one row, or a statement
				// with condition columns, which every matched row must satisfy.
				rows, ms, err := pl.querySeq(ctx, op)
				if err != nil {
					fut.err = err
					op.Err = err
					return err
				}
				op.matched, err = fut.readRows(rows, newRowScanner(rows, op), op, scan)
				closeRows(rows, ms)
				if err != nil {
					fut.err = err
					op.Err = err
					return err
				}
				op.RowCount = min(op.matched, 1)
				return nil
			}
			shapeTag := ComputeBatchShapeTag(op.Input.ColMask, op.Input.FlagMask)
			row, ms, err := pl.cache.queryRow(ctx, pl.db, pl.txCache, pl.usePrepared, op.counted, op.key, op.stmtID, shapeTag, 0, op.fastSlot, pl.dialect, op.Desc, &op.Input, op.Args...)
			if err != nil {
				fut.err = err
				op.Err = err
				return err
			}
			var item T
			scanErr := scan(row, &item)
			_ = ms.Release()
			if scanErr == nil && pl.txCache != nil {
				pl.txCache.observeScanned(ctx, op.Desc.dbEngine())
			}
			if scanErr != nil {
				if errors.Is(scanErr, sql.ErrNoRows) {
					op.RowCount = 0
					fut.found = false
					return nil
				}
				fut.err = scanErr
				op.Err = scanErr
				return scanErr
			}
			fut.val = item
			fut.found = true
			op.RowCount = 1
			return nil
		},
	})
	fut.op = opPtr
	return fut
}

// QueueSlice queues a multi-row ("many") operation on p and returns its *SliceFuture[T].
func QueueSlice[T any](
	p *Pipeline,
	stmtID uint32,
	desc *QueryDescriptor,
	in RenderInput,
	key VariantKey,
	fastSlot *atomic.Pointer[ManagedStmt],
	argBuf *[]any,
	expandErr error,
	scan func(RowScanner, *T) error,
) *SliceFuture[T] {
	if expandErr != nil {
		p.setBuildError(expandErr)
	}
	in.BranchGates = p.cloneGates()
	fut := &SliceFuture[T]{pl: p}
	var args []any
	if argBuf != nil {
		args = *argBuf
	}
	opPtr := p.appendOp(PipelineOp{
		stmtID:        stmtID,
		Desc:          desc,
		Input:         in,
		Decorators:    OpDecorators{AssertRows: -1},
		key:           key,
		fastSlot:      fastSlot,
		Args:          args,
		argBuf:        argBuf,
		HasResultCols: true,
		IsSingleRow:   false,
		OnSkipped: func() {
			fut.skipped = true
			if fut.op != nil {
				fut.op.Skipped = true
			}
		},
		OnDone: func(rowCount int64, err error) {
			if err != nil {
				fut.err = err
			}
			if fut.op != nil {
				fut.op.RowCount = rowCount
			}
		},
		ScanWireRows: func(rows *sql.Rows) (int64, error) {
			var count int64
			sc := newWireRowScanner(rows, fut.op)
			for rows.Next() {
				var item T
				if err := scan(sc, &item); err != nil {
					fut.err = err
					return count, err
				}
				fut.vals = append(fut.vals, item)
				count++
			}
			err := rows.Err()
			fut.err = err
			return count, err
		},
		execSeq: func(ctx context.Context, pl *Pipeline, op *PipelineOp) error {
			rows, ms, err := pl.querySeq(ctx, op)
			if err != nil {
				fut.err = err
				op.Err = err
				return err
			}
			var count int64
			sc := newRowScanner(rows, op)
			for rows.Next() {
				var item T
				if err := scan(sc, &item); err != nil {
					closeRows(rows, ms)
					fut.err = err
					op.Err = err
					return err
				}
				fut.vals = append(fut.vals, item)
				count++
			}
			err = rows.Err()
			closeRows(rows, ms)
			if err != nil {
				fut.err = err
				op.Err = err
				return err
			}
			op.RowCount = count
			return nil
		},
	})
	fut.op = opPtr
	return fut
}

// Abort queues a conditional or unconditional server-side bail-out that aborts the transaction with err.
func (p *Pipeline) Abort(err error) {
	if err == nil {
		err = ErrAssertionFailed
	}
	var in RenderInput
	in.BranchGates = p.cloneGates()
	p.appendOp(PipelineOp{
		Input: in,
		Decorators: OpDecorators{
			AssertRows: -1,
			IsAbort:    true,
		},
		AbortErr: err,
	})
}
