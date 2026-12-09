package pgxwire

// Batches with Try blocks (genrt.WireTry): the runtime renders the blocks into statements around the operations, and
// cuts the batch into segments; this driver sends each segment followed by a Sync, all in one write, and reads
// the answers in order. After an error the server skips the rest of its segment (pgconn's pipeline mode does
// the same on the reading side), so an error ends a segment, not the batch: the batch failed when an error other
// than one the blocks raise on purpose (genrt.TryStep.Caught) happened, and the first one is its failure.

import (
	"cmp"
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/CAFxX/sqlgen/genrt"
)

// RunsTryBlocks implements wire.TryPipeliner: the Try blocks of a pipeline run in its one batch.
func (c *conn) RunsTryBlocks() bool { return true }

// batchBuilder collects the statements of a batch: into a pgconn.Batch, sent with one Sync, or, for a batch with
// Try blocks or with its COMMIT in a segment of its own (segmented, see exec), as a list sent in pipeline mode with
// a Sync behind each segment.
type batchBuilder struct {
	batch     pgconn.Batch
	segmented bool
	tries     bool // the batch has Try blocks
	stmts     []queuedStmt
	// bytes, values and formats hold the copies of the arguments of a segmented batch's statements, all of them:
	// a copy handed out stays valid when a later one moves the room to a larger array.
	bytes   []byte
	values  [][]byte
	formats []int16
}

// queuedStmt is a statement of a segmented batch, or (sync) the end of a segment.
type queuedStmt struct {
	sql     string
	values  [][]byte
	formats []int16
	sync    bool
}

// exec adds a statement. A batch with one Sync encodes it at once; a segmented one is sent once it is built, so it
// keeps copies of values and formats, which the caller may write over for the next statement (the query builder,
// a driver.Valuer that reuses its buffer).
func (b *batchBuilder) exec(sql string, values [][]byte, formats []int16) {
	if !b.segmented {
		b.batch.ExecParams(sql, values, nil, formats, nil)
		return
	}
	b.stmts = append(b.stmts, queuedStmt{sql: sql, values: b.copyValues(values), formats: b.copyFormats(formats)})
}

// copyValues copies values into the builder's room; a nil value (NULL) stays nil, an empty one empty.
func (b *batchBuilder) copyValues(values [][]byte) [][]byte {
	if values == nil {
		return nil
	}
	if b.bytes == nil {
		b.bytes = make([]byte, 0, 256) // not nil: an empty value is sliced from it
	}
	at := len(b.values)
	for _, v := range values {
		if v == nil {
			b.values = append(b.values, nil)
			continue
		}
		start := len(b.bytes)
		b.bytes = append(b.bytes, v...)
		b.values = append(b.values, b.bytes[start:len(b.bytes):len(b.bytes)])
	}
	return b.values[at:len(b.values):len(b.values)]
}

// copyFormats copies formats into the builder's room.
func (b *batchBuilder) copyFormats(formats []int16) []int16 {
	if formats == nil {
		return nil
	}
	at := len(b.formats)
	b.formats = append(b.formats, formats...)
	return b.formats[at:len(b.formats):len(b.formats)]
}

// hasTry reports whether the runtime lowered Try blocks into ops.
func hasTry(ops []genrt.PipelineOp) bool {
	for i := range ops {
		if ops[i].Try != nil {
			return true
		}
	}
	return false
}

// savepoints tracks, while a batch is built, the savepoints of the driver's own that undo a failed assertion or
// Abort in a transaction the caller began, and the Try blocks open around the statement being added.
type savepoints struct {
	first  string   // the earliest of the driver's own outside every block: the batch ends by releasing it
	open   []string // the savepoints that begin the Try blocks open, outermost first
	blocks bool     // a block began
}

// guard returns what the recovery of a failure behind the driver's savepoint name releases: the earliest
// savepoint the batch set that is still there, so that none of them outlives the batch.
func (s *savepoints) guard(name string) (release string) {
	switch {
	case s.first != "":
		return s.first
	case len(s.open) > 0: // a failure in an Else that no block catches: its block's savepoints are still there
		return s.open[0]
	}
	s.first = name
	return name
}

// step adds a statement of the Try blocks.
func (b *batchBuilder) step(s *genrt.TryStep, refs *[]stmtRef, sp *savepoints) {
	switch s.Kind {
	case genrt.TryStepSync:
		b.stmts = append(b.stmts, queuedStmt{sync: true})
		*refs = append(*refs, stmtRef{role: roleSync})
		return
	case genrt.TryStepOpen:
		sp.open, sp.blocks = append(sp.open, s.Savepoint), true
	case genrt.TryStepClose:
		sp.open = sp.open[:len(sp.open)-1]
	}
	ref := stmtRef{role: rolePlain}
	if s.Kind == genrt.TryStepVerdict || s.Kind == genrt.TryStepSkip {
		ref = stmtRef{role: roleRaise, step: s}
	}
	if s.Undo != "" {
		ref.undo, ref.release = s.Undo, cmp.Or(sp.first, s.Undo)
	}
	b.exec(s.SQL, nil, nil)
	*refs = append(*refs, ref)
}

// skipped is the result of a statement the server skipped after an error of its segment.
var skipped = &pgconn.Result{}

// sendSegments sends the statements of a segmented batch in one write and reads the answers to refs into
// results (see readResult; skipped for a statement the server skipped, nil for a Sync). failed is the index of
// the error that failed the batch, and err that error; err is nil when nothing failed but caught verdicts.
//
// A segment that starts right after one an error raised on purpose ended (a caught verdict, the skip of an Else)
// starts with a recovery (ROLLBACK TO a savepoint): when that fails because the savepoint does not exist, the
// error belongs to a block further out, whose recovery starts a later segment. Any other error fails the batch.
func (b *batchBuilder) sendSegments(ctx context.Context, pg *pgconn.PgConn, refs []stmtRef, results []*pgconn.Result) (_ []*pgconn.Result, failed int, err error) {
	pl := pg.StartPipeline(ctx)
	defer func() {
		if cerr := pl.Close(); err == nil && cerr != nil {
			failed, err = len(results), cerr
		}
	}()
	for _, s := range b.stmts {
		if s.sync {
			pl.SendPipelineSync()
		} else {
			pl.SendQueryParams(s.sql, s.values, nil, s.formats, nil)
		}
	}
	if err := pl.Flush(); err != nil {
		return results, 0, err
	}
	var (
		skipping   bool // the server skips the rest of the segment
		recovering bool // an error raised on purpose is not recovered from yet
		// atCommit is the transaction status when the server reached the segment of the COMMIT (0: not yet).
		// Unless it is 'T' (aborted, or never begun) the COMMIT commits nothing whatever it answers: the outcome is
		// known, and the failure ahead of it stays the batch's even when the connection is lost behind it.
		atCommit byte
		doomed   bool
	)
	for i := range refs {
		ref := &refs[i]
		if ref.role == roleSync {
			if serr := readSync(pl); serr != nil {
				if err != nil && (doomed || !b.tries || endsSession(err)) {
					// The failure recorded already decides the outcome: the transaction was gone at the COMMIT,
					// or, without Try blocks to recover from it, aborted, or the session ended with it.
					return results, failed, err
				}
				return results, i, serr
			}
			results, skipping = append(results, nil), false
			if i+1 < len(refs) && refs[i+1].role == roleCommit {
				atCommit = pg.TxStatus()
				doomed = atCommit != 'T'
			}
			continue
		}
		if skipping {
			results = append(results, skipped)
			continue
		}
		res, rerr := readPipelined(pl, refs, i)
		results = append(results, res)
		if ref.role == roleCommit && doomed {
			// What a COMMIT answers then (ROLLBACK for an aborted transaction, COMMIT behind a BEGIN that failed, an
			// error) confirms nothing and says nothing the failure ahead of it does not: it counts as skipped.
			results[i], skipping = skipped, true
			if err == nil && !recovering {
				failed, err = i, fmt.Errorf("pgxwire: the transaction was not open at its COMMIT (status %q)", atCommit)
			}
			continue // a lost connection meets the Sync behind it, where the outcome stays known
		}
		if rerr == nil {
			// the first statement the server runs after an error starts a segment: the recovery, if any
			recovering = false
			continue
		}
		if !errors.As(rerr, new(*pgconn.PgError)) { // the connection or the context: nothing more can be read
			return results, i, rerr
		}
		skipping = true
		switch {
		case err != nil: // what follows a failure only fails in turn
		case ref.role == roleRaise && ref.step.Caught(rerr):
			recovering = true
		case recovering && noSavepoint(rerr): // the first statement after an error: a recovery
		default:
			failed, err = i, rerr
		}
	}
	if err == nil && recovering {
		// Nothing recovered from an error raised on purpose, so the end of the batch did not run (its COMMIT, if
		// it has one, neither): a batch the runtime cannot have lowered.
		return results, len(refs) - 1, errors.New("pgxwire: the batch did not recover from an error its Try blocks raised")
	}
	return results, failed, err
}

// endsSession reports whether err is a server error that ended the session (FATAL, PANIC), and with it any
// transaction open there.
func endsSession(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	severity := cmp.Or(pgErr.SeverityUnlocalized, pgErr.Severity) // Severity may be translated
	return severity == "FATAL" || severity == "PANIC"
}

// noSavepoint reports whether err says that the savepoint a statement names does not exist.
func noSavepoint(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "3B001"
}

// readPipelined reads the answer to refs[i] off pl (readResult).
func readPipelined(pl *pgconn.Pipeline, refs []stmtRef, i int) (*pgconn.Result, error) {
	r, err := pl.GetResults()
	if err != nil {
		return &pgconn.Result{Err: err}, err
	}
	rr, ok := r.(*pgconn.ResultReader)
	if !ok {
		err = fmt.Errorf("pgxwire: the server answered a statement with %T", r)
		return &pgconn.Result{Err: err}, err
	}
	return readResult(rr, refs, i)
}

// readSync reads the end of a segment off pl.
func readSync(pl *pgconn.Pipeline) error {
	r, err := pl.GetResults()
	if err != nil {
		return err
	}
	if _, ok := r.(*pgconn.PipelineSync); !ok {
		return fmt.Errorf("pgxwire: the server answered a Sync with %T", r)
	}
	return nil
}
