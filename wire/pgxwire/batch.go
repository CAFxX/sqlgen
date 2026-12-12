package pgxwire

// Sending a batch. Whatever a batch holds (a transaction of its own or the caller's, Try blocks), the driver builds
// it into a list of statements and Syncs (batchBuilder) and sends it with one function (batchBuilder.send): the whole
// list in one write, in pgconn's pipeline mode, then the answers read in order. A Sync ends a segment: after an error
// the server skips the rest of its segment (pgconn's pipeline mode does the same on the reading side), so an error
// ends a segment, not the batch. A batch without Try blocks fails on its first error; the segments only let the
// COMMIT of a transaction of the batch's own run behind it (see exec).

import (
	"cmp"
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
)

// batchBuilder collects the statements of a batch, and the Syncs that divide it into segments, for send.
type batchBuilder struct {
	tries   bool        // the batch has Try blocks
	named   *namedStmts // the connection's named statements (nil: everything is sent unnamed)
	segment int         // the number of Syncs added so far
	stmts   []queuedStmt
	// bytes, values and formats hold the copies of the arguments of the statements, all of them: a copy handed out
	// stays valid when a later one moves the room to a larger array.
	bytes   []byte
	values  [][]byte
	formats []int16
}

// queuedStmt is a statement of a batch, or (sync) the end of a segment.
type queuedStmt struct {
	sql     string
	values  [][]byte
	formats []int16
	sync    bool
	name    string // the prepared statement that runs it (named.go); empty: an unnamed Parse
	parse   bool   // Close and Parse of name go ahead of its Bind
}

// recycle returns the builder emptied, with the room it took if that is no more than a connection keeps between batches
// (maxKeptStmts statements, and as many arguments as a statement may have each); nothing of the batch stays reachable.
func (b *batchBuilder) recycle() batchBuilder {
	const maxKeptBytes = 64 << 10
	if cap(b.stmts) > maxKeptStmts || cap(b.values) > 16*maxKeptStmts || cap(b.formats) > 16*maxKeptStmts || cap(b.bytes) > maxKeptBytes {
		return batchBuilder{}
	}
	clear(b.stmts)
	clear(b.values)
	clear(b.bytes) // the arguments are not kept either
	return batchBuilder{stmts: b.stmts[:0], bytes: b.bytes[:0], values: b.values[:0], formats: b.formats[:0]}
}

// exec adds a statement. The batch is sent once it is built, so it keeps copies of values and formats, which the
// caller may write over for the next statement (the query builder, a driver.Valuer that reuses its buffer).
func (b *batchBuilder) exec(sql string, values [][]byte, formats []int16) {
	b.stmts = append(b.stmts, queuedStmt{sql: sql, values: b.copyValues(values), formats: b.copyFormats(formats)})
}

// execOp is exec for a statement the runtime may have marked hot (prepare: genrt.PipelineOp.Prepare), which the
// connection's named statements decide how to send. It reports whether the statement is sent by name.
func (b *batchBuilder) execOp(sql string, values [][]byte, formats []int16, prepare int) (named bool) {
	b.exec(sql, values, formats)
	s := &b.stmts[len(b.stmts)-1]
	s.name, s.parse = b.named.plan(sql, prepare, b.segment)
	return s.name != ""
}

// sync ends a segment.
func (b *batchBuilder) sync() {
	b.stmts = append(b.stmts, queuedStmt{sync: true})
	b.segment++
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

// sendStmt queues the messages that run one statement of the batch, and Sync for the end of a segment. It is the
// one place that chooses which messages a statement is made of: an unnamed Parse, Bind, Describe of the portal and
// Execute (pgconn's Pipeline.SendQueryParams), or for a named statement Bind(name), Describe of the portal and
// Execute (SendQueryPrepared), with Close(name), Parse(name) and Describe(name) ahead when it is to be prepared
// (SendDeallocate, SendPrepare). Parameter types stay undeclared either way: the server infers them alike.
func sendStmt(pl *pgconn.Pipeline, s *queuedStmt) {
	switch {
	case s.sync:
		pl.SendPipelineSync()
	case s.name == "":
		pl.SendQueryParams(s.sql, s.values, nil, s.formats, nil)
	default:
		if s.parse {
			pl.SendDeallocate(s.name)
			pl.SendPrepare(s.name, s.sql, nil)
		}
		pl.SendQueryPrepared(s.name, s.values, s.formats, nil)
	}
}

// skipped is the result of a statement the server skipped after an error of its segment.
var skipped = &pgconn.Result{}

// send sends the statements of the batch in one write and reads the answers to refs into results (see readResult;
// skipped for a statement the server skipped, nil for a Sync). failed is the index of the error that failed the
// batch, and err that error; err is nil when nothing failed but caught verdicts. The batch ends with a Sync.
//
// A segment that starts right after one an error raised on purpose ended (a caught verdict, the skip of an Else)
// starts with a recovery (ROLLBACK TO a savepoint): when that fails because the savepoint does not exist, the
// error belongs to a block further out, whose recovery starts a later segment. Any other error fails the batch.
func (b *batchBuilder) send(ctx context.Context, pg *pgconn.PgConn, refs []stmtRef, results []*pgconn.Result) (_ []*pgconn.Result, failed int, err error) {
	pl := pg.StartPipeline(ctx)
	stale := false // a named statement failed because the server no longer holds what the connection believes
	defer func() {
		if cerr := pl.Close(); err == nil && cerr != nil {
			failed, err = len(results), cerr
		}
		if stale {
			b.named.forget()
		}
	}()
	// The names evicted from the connection's named statements are closed first, ahead of any Parse.
	closing := b.named.takeClosing()
	for _, name := range closing {
		pl.SendDeallocate(name)
	}
	for i := range b.stmts {
		sendStmt(pl, &b.stmts[i])
	}
	if err := pl.Flush(); err != nil {
		b.named.closeFailed(closing...)
		return results, 0, err
	}
	var skipping bool // the server skips the rest of the segment
	for k := range closing {
		if cerr := expect[*pgconn.CloseComplete](pl, "Close"); cerr != nil {
			b.named.closeFailed(closing[k:]...)
			if !errors.As(cerr, new(*pgconn.PgError)) {
				return results, len(refs), cerr
			}
			// what the batch runs ahead of its statements failed: none of them runs
			skipping, failed, err = true, len(refs), cerr
			break
		}
	}
	var (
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
		res, rerr := b.read(ctx, pl, refs, i)
		results = append(results, res)
		stale = stale || rerr != nil && b.stmts[i].name != "" && staleNamed(rerr)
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

// read reads the answers to the statement refs[i] off pl: those to its Close and Parse first when it was sent with
// them, which the connection's named statements record, then its own (readPipelined).
func (b *batchBuilder) read(ctx context.Context, pl *pgconn.Pipeline, refs []stmtRef, i int) (*pgconn.Result, error) {
	if s := &b.stmts[i]; s.parse {
		if err := expect[*pgconn.CloseComplete](pl, "Close"); err != nil {
			return &pgconn.Result{Err: err}, err
		}
		b.named.closed(s.name)
		if err := expect[*pgconn.StatementDescription](pl, "Parse"); err != nil {
			return &pgconn.Result{Err: err}, err
		}
		b.named.parsed(ctx, s.name, s.sql)
	}
	return readPipelined(pl, refs, i)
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
func readSync(pl *pgconn.Pipeline) error { return expect[*pgconn.PipelineSync](pl, "Sync") }

// expect reads the next answer off pl, which must be a T: the answer to a message other than a statement's
// Execute (what).
func expect[T any](pl *pgconn.Pipeline, what string) error {
	r, err := pl.GetResults()
	if err != nil {
		return err
	}
	if _, ok := r.(T); !ok {
		return fmt.Errorf("pgxwire: the server answered a %s with %T", what, r)
	}
	return nil
}
