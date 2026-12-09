package genrt

// The executor: it walks the queued operations in order, runs them (or reads what a batch returned for them),
// and scans their rows.

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
)

// RowScanner is what a generated scan function reads one row from: *sql.Row, *sql.Rows, or the reader of a
// row that also carries condition columns.
type RowScanner interface{ Scan(dest ...any) error }

// colPredScanner reads the rows of a statement with condition columns: the caller's destinations, then one
// integer per column (Input.ColPreds order), recorded in op.colFail, then the sort-key columns a wrapped
// ordered SELECT carries on the wire path (see QueryDescriptor.SortKeys), dropped.
type colPredScanner struct {
	rows *sql.Rows
	op   *PipelineOp
	dest []any
	vals []sql.NullInt64
	keys []any
}

// newRowScanner returns the scanner of rows for op: rows itself unless op has condition columns. It resets
// what the columns recorded (the statement may run again: a retried transaction, a fallback).
func newRowScanner(rows *sql.Rows, op *PipelineOp) RowScanner {
	if op == nil || len(op.Input.ColPreds) == 0 {
		return rows
	}
	clear(op.colFail)
	return &colPredScanner{rows: rows, op: op, vals: make([]sql.NullInt64, len(op.Input.ColPreds))}
}

// newWireRowScanner is newRowScanner for the rows the wire path returns: the rows of an ordered SELECT
// end with its sort-key columns when the flavor wrapped the statement.
func newWireRowScanner(rows *sql.Rows, op *PipelineOp) RowScanner {
	if op != nil && op.Desc != nil && len(op.Desc.SortKeys) > 0 {
		n := len(op.Desc.SortKeys)
		if cols, err := rows.Columns(); err == nil && len(cols) > n && cols[len(cols)-1] == sortKeyPrefix+strconv.Itoa(n-1) {
			clear(op.colFail)
			return &colPredScanner{rows: rows, op: op, vals: make([]sql.NullInt64, len(op.Input.ColPreds)), keys: make([]any, n)}
		}
	}
	return newRowScanner(rows, op)
}

func (s *colPredScanner) Scan(dest ...any) error {
	s.dest = append(s.dest[:0], dest...)
	for k := range s.vals {
		s.dest = append(s.dest, &s.vals[k])
	}
	for k := range s.keys {
		s.dest = append(s.dest, &s.keys[k])
	}
	if err := s.rows.Scan(s.dest...); err != nil {
		return err
	}
	for k, v := range s.vals {
		if (!v.Valid || v.Int64 != 1) && k < len(s.op.colFail) {
			s.op.colFail[k] = true
		}
	}
	return nil
}

// querySeq runs a query operation on the sequential path. A statement with condition columns is rendered
// on its own (the predicates and their arguments are not part of the cached variants).
func (p *Pipeline) querySeq(ctx context.Context, op *PipelineOp) (*sql.Rows, *ManagedStmt, error) {
	if len(op.Input.ColPreds) == 0 {
		shapeTag := ComputeBatchShapeTag(op.Input.ColMask, op.Input.FlagMask)
		return p.cache.query(ctx, p.db, p.txCache, p.usePrepared, op.counted, op.key, op.stmtID, shapeTag, 0, op.fastSlot, p.dialect, op.Desc, &op.Input, op.Args...)
	}
	sqlStr, args := renderColPredSQL(p.dialect, op)
	sent(ctx, op.Desc, sqlStr, nil, 0, args)
	var rows *sql.Rows
	var err error
	if p.txCache != nil {
		if err := p.txCache.refusal(); err != nil {
			return nil, nil, err
		}
		if err := p.txCache.materialize(ctx); err != nil { // its savepoint is not the statement's: unhinted
			return nil, nil, err
		}
		rows, err = p.txCache.tx.QueryContext(p.cache.withHint(ctx, 0), sqlStr, args...)
	} else {
		rows, err = p.db.QueryContext(p.cache.withHint(ctx, 0), sqlStr, args...) // rendered for this call alone
	}
	return rows, nil, err
}

// readRows reads the result of a one operation and returns the number of rows in it. The first row is the
// future's value; the others are scanned only when the operation has condition columns, which they all have
// to satisfy.
func (f *RowFuture[T]) readRows(rows *sql.Rows, sc RowScanner, op *PipelineOp, scan func(RowScanner, *T) error) (n int64, err error) {
	for ; rows.Next(); n++ {
		if n > 0 && len(op.Input.ColPreds) == 0 {
			continue
		}
		var item T
		if err := scan(sc, &item); err != nil {
			return n, err
		}
		if n == 0 {
			f.val, f.found = item, true
		}
	}
	return n, rows.Err()
}

// dbFailed notes that err came from one of p's database calls (begin, a statement, the batch or the commit):
// only such errors can ask for a retry, and in a transaction p was given (not one it began itself) they may
// doom the transaction.
func (p *Pipeline) dbFailed(err error) error {
	if !p.isAbortError(err) {
		if isDatabaseError(err) {
			p.dbErr = err
		}
		_ = p.txCache.observe(p.engine, err) // which also looks into a canceled context on SQLite
	}
	return err
}

// isAbortError reports whether err is the application's own error of one of p's Abort operations.
func (p *Pipeline) isAbortError(err error) bool {
	for i := range p.ops {
		if op := &p.ops[i]; op.Decorators.IsAbort && op.AbortErr != nil && errors.Is(err, op.AbortErr) {
			return true
		}
	}
	return false
}

// executePipelineOps resolves the queued operations in order: it decides which run (If arms, Try blocks), runs
// each on the sequential path, or reads what a wire driver brought back (wireMode), checks its assertion and
// evaluates its conditions.
func (p *Pipeline) executePipelineOps(ctx context.Context, wireMode bool) error {
	x := opRun{wireMode: wireMode, conds: make(map[int]bool, len(p.ifResults))}
	if f := p.runSpan(ctx, x, 0, len(p.ops), 0, len(p.blocks())); f.err != nil {
		if f.verdict { // no Try block caught it: it is the operation's own error
			if op := &p.ops[f.op]; !op.Decorators.IsAbort && op.OnDone != nil {
				op.OnDone(op.RowCount, f.err)
			}
		}
		return f.err
	}
	for _, r := range p.ifResults {
		r.resolved = true
		if r.skipped || !evalGatesGo(r.base, x.conds) {
			r.skipped = true
			continue
		}
		for i, a := range r.arms {
			if evalGatesGo(a.gates, x.conds) {
				r.taken = i
				break
			}
		}
	}
	return nil
}

// opRun is what one execution of a pipeline's operations carries along. It is passed beside the pipeline, not
// holding it, which keeps the map of a pipeline off the heap.
type opRun struct {
	wireMode bool
	conds    map[int]bool // the values of the conditions produced so far, by ID
}

// opFailure is how running operations ended; the zero value is success.
type opFailure struct {
	err error
	// verdict says that sqlgen itself found the failure (a failed assertion, an Abort, an unresolved forwarded
	// argument), the only kind a Try block catches. The future of the operation, op, has not been told yet.
	verdict bool
	op      int
}

// runSpan runs the operations [i, end) and the Try blocks queued among them: p's blocks [k, kEnd), each with
// the blocks nested in it.
func (p *Pipeline) runSpan(ctx context.Context, x opRun, i, end, k, kEnd int) opFailure {
	for {
		if k < kEnd {
			if b := p.tries.blocks[k]; b.ops.begin == i {
				if f := p.runBlock(ctx, x, b); f.err != nil {
					return f
				}
				i, k = b.ops.end, b.blocks.end
				continue
			}
		}
		if i >= end {
			return opFailure{}
		}
		if f := p.runOp(ctx, x, i); f.err != nil {
			return f
		}
		i++
	}
}

// skip resolves the operations [i, end) as not run.
func (p *Pipeline) skip(i, end int) {
	for ; i < end; i++ {
		p.skipOp(i)
	}
}

func (p *Pipeline) skipOp(i int) {
	op := &p.ops[i]
	op.Skipped = true
	*p.opPtrs[i] = *op
	if op.OnSkipped != nil {
		op.OnSkipped()
	}
}

// skipIfs resolves the If chains [i, end) as not considered.
func (p *Pipeline) skipIfs(i, end int) {
	for _, r := range p.ifResults[i:end] {
		r.skipped = true
	}
}

// runOp runs operation i, unless the If arms around it are not taken.
func (p *Pipeline) runOp(ctx context.Context, x opRun, i int) opFailure {
	op, wireMode := &p.ops[i], x.wireMode
	if !evalGatesGo(op.Input.BranchGates, x.conds) {
		p.skipOp(i)
		return opFailure{}
	}
	verdict := func(err error) opFailure {
		op.Err = err
		*p.opPtrs[i] = *op
		return opFailure{err: err, verdict: true, op: i}
	}
	if op.Decorators.IsAbort {
		return opFailure{err: op.AbortErr, verdict: true, op: i}
	}
	if op.nRefs > 0 {
		if !wireMode {
			if err := resolveRefs(op); err != nil {
				return verdict(err)
			}
		} else if aerr, ok := op.Err.(*ArgError); ok { // a Try block caught it in the batch (TryStepVerdict)
			return verdict(aerr)
		}
	}
	if !wireMode && op.execSeq != nil {
		op.Input.BranchGates = nil
		p.trace.opStarts(i, len(p.ops))
		err := op.execSeq(ctx, p, op)
		p.trace.op = -1
		if err != nil {
			*p.opPtrs[i] = *op
			return opFailure{err: p.dbFailed(err)}
		}
	}
	*p.opPtrs[i] = *op
	if op.Decorators.AssertRows >= 0 && op.RowCount != op.Decorators.AssertRows {
		return verdict(&AssertionError{Statement: op.stmtName(), Package: op.pkgName(), Op: op.opIdx, Label: op.label, Want: op.Decorators.AssertRows, Got: op.RowCount, GotKnown: true})
	}
	if op.Decorators.ProduceCond != nil {
		if wireMode && op.CondSet {
			x.conds[op.Decorators.CondID] = op.CondVal
		} else {
			val := op.Decorators.ProduceCond.eval()
			op.CondVal = val
			op.CondSet = true
			x.conds[op.Decorators.CondID] = val
		}
	}
	for _, ec := range op.ExtraConds {
		if wireMode && ec.Set {
			x.conds[ec.CondID] = ec.Val
		} else {
			x.conds[ec.CondID] = ec.Cond.eval()
		}
	}
	*p.opPtrs[i] = *op
	if op.OnDone != nil {
		op.OnDone(op.RowCount, op.Err)
	}
	return opFailure{}
}
