package integration

// Try blocks in pgxwire's one batch against the sequential path: cases the differential fuzz does not reach, and
// a failure of each statement the blocks add in turn (as a cancel or a statement_timeout landing on it would):
// none may end in a state no sequential run produces.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/CAFxX/sqlgen/integration/pgq"
	"github.com/CAFxX/sqlgen/pgxwire"
	"github.com/CAFxX/sqlgen/runtime"
	"github.com/CAFxX/sqlgen/runtime/rt"
	"github.com/CAFxX/sqlgen/runtime/wire"
)

// resetItems puts sg_items back to the rows every case starts from.
func resetItems(t *testing.T, db *sql.DB) {
	t.Helper()
	mustExec(t, db, "DELETE FROM sg_items")
	mustExec(t, db, "INSERT INTO sg_items VALUES (1,1,'a',10,'new'),(2,1,'b',60,'new'),(3,1,'c',20,'new')")
}

// sliceErr is an error of a type that == cannot compare.
type sliceErr []string

func (e sliceErr) Error() string { return "slice error " + strings.Join(e, ",") }

// tryErr describes the outcome of a block.
func tryErr(e error) string {
	return fmt.Sprintf("%s/rb=%v/sk=%v", fuzzClassify(e), errors.Is(e, runtime.ErrRolledBack), errors.Is(e, runtime.ErrBranchNotTaken))
}

// inUserTx runs fn in a transaction of db's, and describes what it returned, what the transaction holds then (if
// it is still usable), and whether a savepoint of the blocks' outlived the pipelines.
func inUserTx(t *testing.T, db *sql.DB, fn func(ctx context.Context, q *pgq.Queries) string) string {
	t.Helper()
	ctx := ctxT(t)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	q := pgq.New(db)
	defer q.Close()
	out := fn(ctx, q.WithTx(tx))
	state, serr := snapshotOf(tx)
	_, left := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+tryBlockSavepoint)
	return fmt.Sprintf("%s | in-tx %s%s | savepoint left %v", out, state, fuzzClassify(serr), left == nil)
}

var tryWireCases = []struct {
	name string
	run  func(t *testing.T, db *sql.DB) string
}{
	{"an Abort with an error of a type == cannot compare", func(t *testing.T, db *sql.DB) string {
		q := pgq.New(db)
		defer q.Close()
		var b *runtime.Try[*pgq.Pipeline]
		err := q.PipelineTx(ctxT(t), nil, func(p *pgq.Pipeline) error {
			p.AddScoreOne(1, 1)
			b = p.Try(func(p *pgq.Pipeline) {
				p.AddScoreOne(1, 2)
				p.Abort(sliceErr{"x"})
			}).Else(func(p *pgq.Pipeline) { p.AddScoreOne(1, 3) })
			return nil
		})
		var se sliceErr
		return fmt.Sprintf("%s %s %v", fuzzClassify(err), tryErr(b.Err()), errors.As(b.Err(), &se))
	}},
	{"a database error in a nested body", func(t *testing.T, db *sql.DB) string {
		// Undone as far as the outermost block, as the sequential path's nested transactions undo it, with none of
		// the batch's savepoints left behind.
		return inUserTx(t, db, func(ctx context.Context, q *pgq.Queries) string {
			p := q.Pipeline(ctx)
			p.AddScoreOne(1, 1)
			p.Try(func(p *pgq.Pipeline) {
				p.AddScoreOne(1, 2)
				p.Try(func(p *pgq.Pipeline) {
					p.AddScoreOne(1, 3)
					p.InsertItem(1, 1, "dup", 0, "new")
				})
			})
			return fuzzClassify(p.Flush())
		})
	}},
}

func TestRealEngineTryWireCases(t *testing.T) {
	t.Parallel()
	forEachServer(t, func(t *testing.T, e engine) {
		if !e.isPG() {
			t.Skip("pgxwire")
		}
		t.Parallel()
		le, db := fork(t, e)
		setupItems(t, db)
		wired, plain := openWire(t, le.dsn, true), openWire(t, le.dsn, false)
		for _, c := range tryWireCases {
			var out [2]string
			for i, db := range []*sql.DB{wired, plain} {
				resetItems(t, db)
				out[i] = c.run(t, db) + " | " + snapshot(t, db)
			}
			if out[0] != out[1] {
				t.Errorf("%s: wire diverges from sequential\n wire : %s\n plain: %s", c.name, out[0], out[1])
			}
		}
	})
}

// tryBlockSavepoint is the savepoint that begins the first block of a pipeline on pgxwire.
const tryBlockSavepoint = "sqlgen_sp_t0o"

// faultSQL fails as a statement the server cancels does, with an error no block raises on purpose.
const faultSQL = "SELECT 'sqlgen_fault'::int"

// tryFault replaces, in each batch of its connections, the statement number at of the blocks' (Syncs not
// counted) with faultSQL, and counts them.
type tryFault struct {
	at       atomic.Int64 // -1: none
	steps    atomic.Int64 // in the last batch
	kind     atomic.Int64 // of the statement replaced
	recovery atomic.Bool  // the statement replaced is a ROLLBACK TO
	undo     atomic.Value // string: of the statement replaced in the last batch (rt.TryStep.Undo)
}

// undone is the savepoint a failure of the statement replaced in the last batch is undone by ("": none).
func (f *tryFault) undone() string {
	sp, _ := f.undo.Load().(string)
	return sp
}

func (f *tryFault) apply(ops []rt.PipelineOp) {
	at, k := f.at.Load(), int64(0)
	f.undo.Store("")
	for i := range ops {
		if ops[i].Try == nil {
			continue
		}
		for _, steps := range [][]rt.TryStep{ops[i].Try.Before, ops[i].Try.After} {
			for j := range steps {
				if steps[j].Kind == rt.TryStepSync {
					continue
				}
				if k == at {
					f.kind.Store(int64(steps[j].Kind))
					f.recovery.Store(strings.HasPrefix(steps[j].SQL, "ROLLBACK TO "))
					f.undo.Store(steps[j].Undo)
					steps[j].SQL = faultSQL
				}
				k++
			}
		}
	}
	f.steps.Store(k)
}

// faultConn is a pgxwire connection whose batches f changes.
type faultConn struct {
	pgxwireConn
	f *tryFault
}

type pgxwireConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.QueryerContext
	driver.Pinger
	driver.SessionResetter
	driver.Validator
	driver.NamedValueChecker
	wire.Pipeliner
	wire.TxPipeliner
	wire.ParamDescriber
	wire.TryPipeliner
}

func (c *faultConn) ExecPipeline(ctx context.Context, ops []rt.PipelineOp) error {
	c.f.apply(ops)
	return c.pgxwireConn.ExecPipeline(ctx, ops)
}

func (c *faultConn) ExecTxPipeline(ctx context.Context, txOpts *sql.TxOptions, ops []rt.PipelineOp) error {
	c.f.apply(ops)
	return c.pgxwireConn.ExecTxPipeline(ctx, txOpts, ops)
}

type faultConnector struct {
	driver.Connector
	f *tryFault
}

func (c faultConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &faultConn{conn.(pgxwireConn), c.f}, nil
}

// faultyWire opens dsn through pgxwire with the faults of f.
func faultyWire(t *testing.T, dsn string, f *tryFault) *sql.DB {
	t.Helper()
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(runtime.WrapConnector(faultConnector{pgxwire.Connector(cfg), f}))
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// tryFaultPrograms have blocks of every shape: a caught failed assertion, one that holds, an Abort, an unresolved
// forwarded value and a resolved one, with and without an Else, nested, and outcomes read after them. Each runs
// on the rows at+1, at+2, at+3 (at+9 is none).
var tryFaultPrograms = []func(p *pgq.Pipeline, at int64){
	func(p *pgq.Pipeline, at int64) {
		p.AddScoreOne(1, at+1)
		b := p.Try(func(p *pgq.Pipeline) {
			p.AddScoreOne(1, at+2)
			p.AddScoreOne(1, at+9).AssertRows(1)
		}).Else(func(p *pgq.Pipeline) { p.AddScoreOne(10, at+3) })
		p.Try(func(p *pgq.Pipeline) { p.AddScoreOne(2, at+2).AssertRows(1) }).Else(func(p *pgq.Pipeline) { p.AddScoreOne(20, at+3) })
		p.If(b.RolledBack(), func(p *pgq.Pipeline) { p.AddScoreOne(100, at+1) })
	},
	func(p *pgq.Pipeline, at int64) {
		unresolved, resolved := p.FwdScoreOf(at+9), p.FwdScoreOf(at+2)
		p.Try(func(p *pgq.Pipeline) {
			p.AddScoreOne(1, at+1)
			p.FwdSetScore(unresolved.Arg(), runtime.Val(at+1))
		}).Else(func(p *pgq.Pipeline) { p.AddScoreOne(1, at+3) })
		p.Try(func(p *pgq.Pipeline) { p.FwdSetScore(resolved.Arg(), runtime.Val(at+3)) })
		p.Try(func(p *pgq.Pipeline) {
			p.AddScoreOne(5, at+2)
			p.Abort(errFuzzAbort)
		}).Else(func(p *pgq.Pipeline) { p.AddScoreOne(5, at+3) })
	},
	func(p *pgq.Pipeline, at int64) {
		var inner *runtime.Try[*pgq.Pipeline]
		outer := p.Try(func(p *pgq.Pipeline) {
			p.AddScoreOne(1, at+1)
			inner = p.Try(func(p *pgq.Pipeline) { p.AddScoreOne(1, at+2).AssertRows(0) }).Else(func(p *pgq.Pipeline) { p.AddScoreOne(1, at+3) })
			p.Try(func(p *pgq.Pipeline) { p.AddScoreOne(1, at+2) })
			p.AddScoreOne(1, at+9).AssertRows(1)
		}).Else(func(p *pgq.Pipeline) { p.AddScoreOne(50, at+3) })
		p.If(outer.RolledBack(), func(p *pgq.Pipeline) { p.AddScoreOne(7, at+1) })
		p.Try(func(p *pgq.Pipeline) {
			p.AddScoreOne(1, at+2)
			inner = p.Try(func(p *pgq.Pipeline) { p.AddScoreOne(1, at+1) }).Else(func(p *pgq.Pipeline) { p.AddScoreOne(1, at+3) })
			p.If(inner.Committed(), func(p *pgq.Pipeline) { p.AddScoreOne(1000, at+3) })
		})
	},
	func(p *pgq.Pipeline, at int64) { // blocks in both arms of an If, and Aborts behind a condition
		hit, miss := p.AddScoreOne(1, at+1), p.AddScoreOne(1, at+9)
		p.If(miss.Found(), func(p *pgq.Pipeline) {
			p.Try(func(p *pgq.Pipeline) { p.AddScoreOne(100, at+2) }).Else(func(p *pgq.Pipeline) { p.AddScoreOne(100, at+3) })
		}).Else(func(p *pgq.Pipeline) {
			b := p.Try(func(p *pgq.Pipeline) {
				p.AddScoreOne(1, at+2)
				p.If(hit.Found(), func(p *pgq.Pipeline) { p.Abort(errFuzzAbort) })
			}).Else(func(p *pgq.Pipeline) { p.AddScoreOne(1, at+3) })
			p.Try(func(p *pgq.Pipeline) {
				p.If(miss.Found(), func(p *pgq.Pipeline) { p.Abort(errFuzzAbort) })
				p.AddScoreOne(2, at+3)
			})
			p.If(b.RolledBack(), func(p *pgq.Pipeline) { p.AddScoreOne(1000, at+1) })
		})
	},
}

// tryFaultRun runs program on rows of its own (at: a new multiple of 10 every time, so that no run waits for what
// an earlier one left behind) and returns the scores of the rows after it (in a transaction the caller began, in
// that transaction; "" when the transaction can no longer be read), and the pipeline's error. f is the fault of
// db's connections.
func tryFaultRun(t *testing.T, e engine, db *sql.DB, f *tryFault, program func(*pgq.Pipeline, int64), at int64, userTx bool) (scores string, err error) {
	t.Helper()
	ctx := ctxT(t)
	mustExec(t, db, "INSERT INTO sg_items VALUES ($1,1,'a',10,'new'),($1+1,1,'b',60,'new'),($1+2,1,'c',20,'new')", at+1)
	read := func(q interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
	}) string {
		var s string
		if err := q.QueryRowContext(ctx, "SELECT string_agg(score::text, ',' ORDER BY id) FROM sg_items WHERE id > $1 AND id < $1 + 10", at).Scan(&s); err != nil {
			return ""
		}
		return s
	}
	q := pgq.New(db)
	defer q.Close()
	if !userTx {
		err = q.PipelineTx(ctx, nil, func(p *pgq.Pipeline) error { program(p, at); return nil })
		if err == nil || e.family != famCockroach {
			return read(db), err
		}
		// CockroachDB makes a reader of the rows of a transaction that rolled a savepoint back before the whole
		// was wait about 5 s; one of high priority does not wait.
		tx, berr := db.BeginTx(ctx, nil)
		if berr != nil {
			t.Fatal(berr)
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.ExecContext(ctx, "SET TRANSACTION PRIORITY HIGH"); err != nil {
			t.Fatal(err)
		}
		return read(tx), err
	}
	tx, berr := db.BeginTx(ctx, nil)
	if berr != nil {
		t.Fatal(berr)
	}
	defer func() { _ = tx.Rollback() }()
	p := q.WithTx(tx).Pipeline(ctx)
	program(p, at)
	err = p.Flush()
	scores = read(tx)
	if sp := f.undone(); sp != "" {
		if _, rerr := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+sp); rerr == nil {
			scores += tryLeft
		}
	}
	return scores, err
}

// tryLeft marks the scores of a transaction that the batch left in the savepoint f.undone() names.
const tryLeft = " (a savepoint left)"

// A failure of any statement the blocks add either fails the batch with nothing committed (in a transaction the
// caller began: the transaction aborted, unless the statement is in a body: then the blocks around it are undone
// and the transaction is usable), or, only for one that raises an error on purpose (the verdict of a block, the
// skip of an Else) where it was to raise it, leaves the state the sequential run leaves: the server recovers from
// it as from that error, so the COMMIT runs (ErrCommittedResultUnreadable). The batch fails with that failure,
// never with an error of the blocks'. Every run has rows of its own, so the lanes share a database.
func TestRealEngineTryWireFaults(t *testing.T) {
	t.Parallel()
	forEachServer(t, func(t *testing.T, e engine) {
		if !e.isPG() {
			t.Skip("pgxwire")
		}
		t.Parallel()
		le, db := fork(t, e)
		setupItems(t, db)
		var at atomic.Int64
		run := func(t *testing.T, db *sql.DB, f *tryFault, program func(*pgq.Pipeline, int64), userTx bool) (string, error) {
			return tryFaultRun(t, e, db, f, program, at.Add(10), userTx)
		}
		type use struct {
			program int
			userTx  bool
		}
		want := map[use]string{}
		plain := openWire(t, le.dsn, false)
		for pi, program := range tryFaultPrograms {
			for _, userTx := range []bool{false, true} {
				w, err := run(t, plain, &tryFault{}, program, userTx)
				if err != nil {
					t.Fatalf("program %d: sequentially: %v", pi, err)
				}
				want[use{pi, userTx}] = w
			}
		}
		for lane := range testLanes {
			t.Run("lane"+strconv.Itoa(lane), func(t *testing.T) {
				t.Parallel()
				f := &tryFault{}
				faulty := faultyWire(t, le.dsn, f)
				fired, recovered := 0, 0
				for u, want := range want {
					program := tryFaultPrograms[u.program]
					f.at.Store(-1)
					if got, err := run(t, faulty, f, program, u.userTx); err != nil || got != want {
						t.Fatalf("%+v, no fault: %v, %s, want %s", u, err, got, want)
					}
					steps := f.steps.Load()
					for i := int64(lane); i < steps; i += testLanes {
						f.at.Store(i)
						got, err := run(t, faulty, f, program, u.userTx)
						kind := rt.TryStepKind(f.kind.Load())
						name := fmt.Sprintf("%+v, statement %d of %d (kind %d)", u, i, steps, kind)
						if err == nil {
							if got != want { // skipped by the server, as a statement the sequential run never runs
								t.Errorf("%s, not run: %s, want %s", name, got, want)
							}
							continue
						}
						fired++
						// in a failed transaction, the server refuses what takes a ROLLBACK TO's place unread
						if !strings.Contains(err.Error(), "sqlgen_fault") && !(f.recovery.Load() && strings.Contains(err.Error(), "25P02")) {
							t.Errorf("%s: the batch failed with %v, not with the failure", name, err)
						}
						if undo := f.undone(); u.userTx && undo != "" {
							// in a body: usable, the blocks undone (or, raised where it was to raise, recovered from)
							switch {
							case got == "" || strings.HasSuffix(got, tryLeft):
								t.Errorf("%s: %v, in the body of %s: the transaction is left %q", name, err, undo, got)
							case (kind == rt.TryStepVerdict || kind == rt.TryStepSkip) && got == want:
								recovered++
							}
							continue
						}
						// what the batch did stood: committed, or (in a transaction the caller began) still usable
						stood := got != "10,60,20"
						if u.userTx {
							stood = got != ""
						}
						switch {
						case !u.userTx && stood != errors.Is(err, runtime.ErrCommittedResultUnreadable):
							t.Errorf("%s: %v, and the database holds %s", name, err, got)
						case !stood:
						case kind != rt.TryStepVerdict && kind != rt.TryStepSkip:
							t.Errorf("%s: %v, and the batch went on to %s", name, err, got)
						case got != want:
							t.Errorf("%s: %v, and the batch went on to %s, which no sequential run leaves (%s)", name, err, got, want)
						default:
							recovered++
						}
					}
				}
				t.Logf("%d failures injected, %d recovered from as from the error the statement was to raise", fired, recovered)
			})
		}
	})
}
