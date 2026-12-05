package crosspkg_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/a"
	"github.com/CAFxX/sqlgen/runtime"
)

// A random program of writes, reads, runs, raw statements, savepoints of the caller's own and nested
// transactions that succeed, fail, panic or swallow a failure, going on behind statements that fail or are
// canceled, in each kind of transaction: what the database holds afterwards, and what every read inside saw, is
// what a model with a copy of the data per level says.

type stepKind int

const (
	stepWrite     stepKind = iota // one statement
	stepRead                      // reads what the program wrote
	stepRun                       // one pipeline of the level
	stepRaw                       // a statement on the *sql.Tx, which sqlgen does not see
	stepNested                    // a nested transaction
	stepBatch                     // a nested transaction of one pipeline
	stepSavepoint                 // a savepoint of the caller's own around some steps
	stepCanceled                  // one statement under a context that has ended
	stepKinds
)

type ending int

const (
	endNil ending = iota
	endError
	endPanic
)

type step struct {
	kind  stepKind
	items []int64 // the items written or read
	grps  []int64 // what is written to them; negative: refused by the database
	sub   []step
	end   ending
	undo  bool // the caller's savepoint is rolled back to
}

func randomSteps(r *rand.Rand, depth int) []step {
	steps := make([]step, 1+r.IntN(4))
	for i := range steps {
		s := &steps[i]
		s.kind = stepKind(r.IntN(int(stepKinds)))
		if depth == 3 && (s.kind == stepNested || s.kind == stepSavepoint) {
			s.kind = stepWrite
		}
		n := 1
		if s.kind == stepRun || s.kind == stepBatch {
			n = 1 + r.IntN(3)
		}
		for range n {
			grp := int64(r.IntN(1000))
			if r.IntN(8) == 0 {
				grp = -1
			}
			s.items, s.grps = append(s.items, 1+r.Int64N(3)), append(s.grps, grp)
		}
		if s.kind == stepNested || s.kind == stepSavepoint {
			s.sub = randomSteps(r, depth+1)
			s.end = ending(r.IntN(3))
			s.undo = r.IntN(2) == 0
		}
	}
	return steps
}

func describe(steps []step) string {
	var b strings.Builder
	for _, s := range steps {
		fmt.Fprintf(&b, "{%d %v %v end=%d undo=%v %s} ", s.kind, s.items, s.grps, s.end, s.undo, describe(s.sub))
	}
	return b.String()
}

// txLevel is a transaction or a nested one, as one of the APIs shows it.
type txLevel interface {
	write(ctx context.Context, item, grp int64) error
	read(ctx context.Context, item int64) (int64, error)
	run(ctx context.Context, items, grps []int64) error
	raw() *sql.Tx
	nest(ctx context.Context, fn func(txLevel) error) error
	batch(ctx context.Context, items, grps []int64) error
}

// generatedLevel is the *Queries of a generated InTx.
type generatedLevel struct{ q *a.Queries }

func (l generatedLevel) write(ctx context.Context, item, grp int64) error {
	_, err := l.q.SetGrp(ctx, grp, item)
	return err
}
func (l generatedLevel) read(ctx context.Context, item int64) (int64, error) {
	return l.q.GetGrp(ctx, item)
}
func (l generatedLevel) run(ctx context.Context, items, grps []int64) error {
	p := l.q.Pipeline(ctx)
	for i := range items {
		p.SetGrp(runtime.Val(grps[i]), items[i])
	}
	return p.Flush()
}
func (l generatedLevel) raw() *sql.Tx { return l.q.Tx() }
func (l generatedLevel) nest(ctx context.Context, fn func(txLevel) error) error {
	return l.q.InTx(ctx, nil, func(q *a.Queries) error { return fn(generatedLevel{q}) })
}
func (l generatedLevel) batch(ctx context.Context, items, grps []int64) error {
	return l.q.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
		for i := range items {
			p.SetGrp(runtime.Val(grps[i]), items[i])
		}
		return nil
	})
}

// handleLevel is a *runtime.Tx; its single statements go through a view of its *sql.Tx.
type handleLevel struct {
	q  *a.Queries
	tx *runtime.Tx
}

func (l handleLevel) view() *a.Queries { return l.q.WithTx(l.tx.SQL()) }
func (l handleLevel) write(ctx context.Context, item, grp int64) error {
	v := l.view()
	defer v.Close()
	_, err := v.SetGrp(ctx, grp, item)
	return err
}
func (l handleLevel) read(ctx context.Context, item int64) (int64, error) {
	var got *runtime.RowFuture[int64]
	if err := l.tx.Run(ctx, func(p *runtime.Pipeline) { got = a.WrapPipeline(p).GetGrp(item) }); err != nil {
		return 0, err
	}
	return got.Get()
}
func (l handleLevel) run(ctx context.Context, items, grps []int64) error {
	return l.tx.Run(ctx, func(p *runtime.Pipeline) {
		for i := range items {
			a.WrapPipeline(p).SetGrp(runtime.Val(grps[i]), items[i])
		}
	})
}
func (l handleLevel) raw() *sql.Tx { return l.tx.SQL() }
func (l handleLevel) nest(ctx context.Context, fn func(txLevel) error) error {
	return l.tx.InTx(ctx, func(tx *runtime.Tx) error { return fn(handleLevel{l.q, tx}) })
}
func (l handleLevel) batch(ctx context.Context, items, grps []int64) error {
	return l.tx.InTx(ctx, func(tx *runtime.Tx) error { return handleLevel{l.q, tx}.run(ctx, items, grps) })
}

// modelLevel is what the model knows of a level.
type modelLevel struct {
	grps    [4]int64 // by item
	managed bool     // sqlgen ends it
	doomed  bool
}

var errStep = errors.New("step failed")

type interpreter struct {
	t       *testing.T
	ctx     context.Context
	program string
}

func (in *interpreter) check(ok bool, format string, args ...any) {
	if !ok {
		in.t.Helper()
		in.t.Fatalf(format+"\nprogram: %s", append(args, in.program)...)
	}
}

// refused checks that sqlgen refuses err's work in a level that can only be rolled back.
func (in *interpreter) refused(err error) {
	in.t.Helper()
	in.check(errors.Is(err, runtime.ErrTxRollbackOnly) && !errors.Is(err, runtime.ErrTxAborted), "in a doomed level: %v", err)
}

func (in *interpreter) steps(l txLevel, m *modelLevel, steps []step) {
	for _, s := range steps {
		item, grp := s.items[0], s.grps[0]
		bad := false
		for _, g := range s.grps {
			bad = bad || g < 0
		}
		switch s.kind {
		case stepWrite:
			err := l.write(in.ctx, item, grp)
			switch {
			case m.doomed:
				in.refused(err)
			case bad: // the statement is undone, and the level goes on, whatever its depth
				in.check(err != nil && !errors.Is(err, runtime.ErrTxRollbackOnly), "a refused write: %v", err)
			default:
				in.check(err == nil, "write: %v", err)
				m.grps[item] = grp
			}
		case stepCanceled:
			canceled, cancel := context.WithCancel(in.ctx)
			cancel()
			err := l.write(canceled, item, grp)
			if m.doomed {
				in.refused(err)
				continue
			}
			in.check(errors.Is(err, context.Canceled) && !errors.Is(err, runtime.ErrTxRollbackOnly), "a canceled write: %v", err)
		case stepRead:
			got, err := l.read(in.ctx, item)
			if m.doomed {
				in.refused(err)
				continue
			}
			in.check(err == nil && got == m.grps[item], "read of item %d: %d, %v, want %d", item, got, err, m.grps[item])
		case stepRun:
			err := l.run(in.ctx, s.items, s.grps)
			if m.doomed {
				in.refused(err)
				continue
			}
			in.check(bad == (err != nil), "run: %v", err)
			for i := range s.items {
				if s.grps[i] < 0 {
					break // in a transaction of the caller's own, what ran before the failure stays
				}
				m.grps[s.items[i]] = s.grps[i]
			}
			m.doomed = bad && m.managed
		case stepRaw:
			if m.doomed {
				continue
			}
			_, err := l.raw().ExecContext(in.ctx, "UPDATE items SET grp = ? WHERE id = ?", grp, item)
			in.check(bad == (err != nil), "raw write: %v", err)
			if !bad {
				m.grps[item] = grp
			}
		case stepSavepoint:
			if m.doomed {
				continue
			}
			tx := l.raw()
			_, err := tx.ExecContext(in.ctx, "SAVEPOINT mine")
			in.check(err == nil, "SAVEPOINT: %v", err)
			before := m.grps
			in.steps(l, m, s.sub)
			if s.undo {
				_, err = tx.ExecContext(in.ctx, "ROLLBACK TO mine")
				in.check(err == nil, "ROLLBACK TO the caller's savepoint: %v", err)
				m.grps = before
			}
			_, err = tx.ExecContext(in.ctx, "RELEASE mine")
			in.check(err == nil, "RELEASE of the caller's savepoint: %v", err)
		case stepNested:
			in.nested(l, m, s)
		case stepBatch:
			err := l.batch(in.ctx, s.items, s.grps)
			if m.doomed {
				in.refused(err)
				continue
			}
			in.check(bad == (err != nil) && !errors.Is(err, runtime.ErrTxAborted), "nested batch: %v", err)
			if !bad {
				for i := range s.items {
					m.grps[s.items[i]] = s.grps[i]
				}
			}
		}
	}
}

func (in *interpreter) nested(l txLevel, m *modelLevel, s step) {
	child := &modelLevel{grps: m.grps, managed: true}
	ran := false
	var err error
	var panicked any
	func() {
		defer func() { panicked = recover() }()
		err = l.nest(in.ctx, func(inner txLevel) error {
			ran = true
			in.steps(inner, child, s.sub)
			switch s.end {
			case endError:
				return errStep
			case endPanic:
				panic(errStep)
			}
			return nil
		})
	}()
	switch {
	case m.doomed:
		in.check(!ran && panicked == nil, "a nested transaction started in a doomed level")
		in.refused(err)
	case s.end == endPanic:
		in.check(panicked == errStep, "nested transaction: panicked with %v and returned %v, want the callback's panic", panicked, err)
	case panicked != nil:
		in.check(false, "panic: %v", panicked)
	case s.end == endError:
		in.check(err == errStep, "nested transaction: %v, want the callback's error", err)
	case child.doomed:
		in.refused(err)
	default:
		in.check(err == nil, "nested transaction: %v", err)
		m.grps = child.grps
	}
}

func TestNestedTransactionProgramsMatchAModel(t *testing.T) {
	t.Parallel()
	programs := 40 // per shard
	if raceReduced {
		programs = 6 // a program runs on one goroutine: more of them show the race detector nothing new
	}
	for _, kind := range []string{"generated InTx", "handle InTx", "handle Join"} {
		for shard := range 8 {
			t.Run(fmt.Sprint(kind, " ", shard), func(t *testing.T) {
				t.Parallel()
				db := openDB(t)
				if _, err := db.Exec(`CREATE TRIGGER refuse BEFORE UPDATE ON items WHEN new.grp < 0
					BEGIN SELECT RAISE(ABORT, 'refused'); END`); err != nil {
					t.Fatal(err)
				}
				q := a.New(db)
				defer q.Close()
				handle := runtime.Open(db)
				defer handle.Close()
				for program := range programs {
					r := rand.New(rand.NewPCG(uint64(shard), uint64(program)))
					steps, end := randomSteps(r, 0), ending(r.IntN(4)%2) // mostly kept
					in := &interpreter{t: t, ctx: context.Background(), program: fmt.Sprintf("%s %d/%d: %s", kind, shard, program, describe(steps))}
					if _, err := db.Exec("UPDATE items SET grp = id"); err != nil {
						t.Fatal(err)
					}
					root := &modelLevel{grps: [4]int64{1: 1, 2: 2, 3: 3}, managed: kind != "handle Join"}
					initial := root.grps
					body := func(l txLevel) error {
						in.steps(l, root, steps)
						if end == endError {
							return errStep
						}
						return nil
					}
					want := root
					var err error
					switch kind {
					case "generated InTx":
						err = q.InTx(in.ctx, nil, func(tq *a.Queries) error { return body(generatedLevel{tq}) })
					case "handle InTx":
						err = handle.InTx(in.ctx, func(tx *runtime.Tx) error { return body(handleLevel{q, tx}) })
					default:
						tx, berr := db.Begin()
						in.check(berr == nil, "Begin: %v", berr)
						joined := handle.Join(tx)
						err = body(handleLevel{q, joined})
						in.check(joined.Close() == nil, "Close")
						if err == nil {
							err = tx.Commit()
						} else {
							in.check(tx.Rollback() == nil, "Rollback")
						}
					}
					final := want.grps
					switch {
					case end == endError:
						in.check(err == errStep, "outcome: %v, want the callback's error", err)
						final = initial
					case root.doomed:
						in.refused(err)
						final = initial
					default:
						in.check(err == nil, "outcome: %v", err)
					}
					var got [4]int64
					rows, qerr := db.Query("SELECT id, grp FROM items")
					in.check(qerr == nil, "query: %v", qerr)
					read := 0
					for rows.Next() {
						var id, grp int64
						in.check(rows.Scan(&id, &grp) == nil, "scan")
						got[id] = grp
						read++
					}
					in.check(rows.Err() == nil && rows.Close() == nil && read == len(got)-1 && got == final, "the database holds %v in %d rows, want %v", got, read, final)
				}
			})
		}
	}
}
