package integration

// Try blocks on real engines: what a rolled-back block leaves behind, what a failure no block catches does to
// the transaction there, and what blocks cost on the connections of the wire drivers: pgxwire runs them in its
// one batch, mysqlwire takes the sequential path.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/CAFxX/sqlgen/runtime"
	"github.com/CAFxX/sqlgen/runtime/rt"
)

// queue queues desc on p for id, asserted to write one row.
func (f nestedFixture) queue(p *rt.Pipeline, desc *rt.QueryDescriptor, id int) *rt.ExecFuture {
	args := rt.AcquireArgsCap(1)
	*args = append(*args, id)
	return p.QueueExec(desc.StmtID, desc, rt.RenderInput{}, rt.MakeVariantKey(desc.StmtID, 0, 0, 0), p.Slot(desc.StmtID), args, nil).AssertRows(1)
}

// tryProgram queues blocks that commit and that are rolled back, nested ones included, with the outcomes asked
// for further down (in If arms that write only by UPDATE: a gated INSERT of the fixture's would take the
// sequential path); it leaves the rows base+1, base+3, base+5, base+6, base+8 and row 1 touched touches times.
// check verifies what the pipeline reports once it ran.
func (f nestedFixture) tryProgram(base int) (build func(*runtime.Pipeline), check func(t *testing.T), touches int) {
	var undone, kept, replaced, outer, inner *rt.Try[*rt.Pipeline]
	var dropped, instead *rt.ExecFuture
	same := func(p *rt.Pipeline) *rt.Pipeline { return p }
	build = func(h *runtime.Pipeline) {
		p := (*rt.Pipeline)(h)
		insert := func(p *rt.Pipeline, i int) *rt.ExecFuture { return f.queue(p, f.insert, base+i) }
		insert(p, 1)
		undone = rt.QueueTry(p, func(p *rt.Pipeline) {
			insert(p, 2)
			f.queue(p, f.touch, 1)
			p.Abort(nil)
		}, same)
		kept = rt.QueueTry(p, func(p *rt.Pipeline) { insert(p, 3) }, same).Else(func(p *rt.Pipeline) { insert(p, 4) })
		replaced = rt.QueueTry(p, func(p *rt.Pipeline) {
			dropped = insert(p, 4)
			f.queue(p, f.touch, -1) // writes no row
		}, same).Else(func(p *rt.Pipeline) { instead = insert(p, 5) })
		outer = rt.QueueTry(p, func(p *rt.Pipeline) {
			insert(p, 6)
			inner = rt.QueueTry(p, func(p *rt.Pipeline) {
				insert(p, 7)
				p.Abort(nil)
			}, same)
			insert(p, 8)
		}, same)
		rt.If(p, outer.Committed(), func(p *rt.Pipeline) {
			rt.If(p, inner.RolledBack(), func(p *rt.Pipeline) { f.queue(p, f.touch, 1) }, same)
		}, same)
		rt.If(p, undone.Committed(), func(p *rt.Pipeline) { f.queue(p, f.touch, 1) }, same)
	}
	check = func(t *testing.T) {
		t.Helper()
		for name, err := range map[string]error{"kept": kept.Err(), "outer": outer.Err()} {
			if err != nil {
				t.Errorf("%s: %v", name, err)
			}
		}
		for name, err := range map[string]error{"undone": undone.Err(), "replaced": replaced.Err(), "inner": inner.Err()} {
			if !errors.Is(err, runtime.ErrRolledBack) || !errors.Is(err, runtime.ErrAssertionFailed) {
				t.Errorf("%s: %v, want rolled back for a failed assertion", name, err)
			}
		}
		if _, err := dropped.RowsAffected(); !errors.Is(err, runtime.ErrRolledBack) {
			t.Errorf("a write that was undone: %v", err)
		}
		if n, err := instead.RowsAffected(); err != nil || n != 1 {
			t.Errorf("the alternative: %d, %v", n, err)
		}
	}
	return build, check, 1
}

// refusedInABlock queues a block, with an alternative, whose second statement the database refuses.
func (f nestedFixture) refusedInABlock(base int) func(*runtime.Pipeline) {
	same := func(p *rt.Pipeline) *rt.Pipeline { return p }
	return func(h *runtime.Pipeline) {
		p := (*rt.Pipeline)(h)
		f.queue(p, f.insert, base+1)
		rt.QueueTry(p, func(p *rt.Pipeline) {
			f.queue(p, f.insert, base+2)
			f.queue(p, f.insert, 1) // a duplicate key
		}, same).Else(func(p *rt.Pipeline) { f.queue(p, f.insert, base+3) })
	}
}

// duplicateKey reports whether err is an engine's refusal of a duplicate key.
func duplicateKey(err error) bool {
	var st interface{ SQLState() string }
	return errors.As(err, &st) && st.SQLState() == "23505" || myErrNum(err) == 1062
}

// tryUses are the ways to run a pipeline with blocks.
var tryUses = []struct {
	name string
	run  func(ctx context.Context, db *sql.DB, d *runtime.DB, build func(*runtime.Pipeline)) error
}{
	{"Pipeline", func(ctx context.Context, _ *sql.DB, d *runtime.DB, build func(*runtime.Pipeline)) error {
		return d.Pipeline(ctx, func(p *runtime.Pipeline) error { build(p); return nil })
	}},
	{"InTx", func(ctx context.Context, db *sql.DB, d *runtime.DB, build func(*runtime.Pipeline)) error {
		return inTx(ctx, db, d, false, func(tx *runtime.Tx) error { return tx.Run(ctx, build) })
	}},
	{"nested", func(ctx context.Context, db *sql.DB, d *runtime.DB, build func(*runtime.Pipeline)) error {
		return inTx(ctx, db, d, false, func(tx *runtime.Tx) error {
			return tx.InTx(ctx, func(in *runtime.Tx) error { return in.Run(ctx, build) })
		})
	}},
	{"joined", func(ctx context.Context, db *sql.DB, d *runtime.DB, build func(*runtime.Pipeline)) error {
		return inTx(ctx, db, d, true, func(tx *runtime.Tx) error {
			err := tx.Run(ctx, build)
			if err == nil {
				return nil
			}
			// what failed a run with blocks leaves the caller's transaction refusing more, before it is rolled back
			if after := tx.Run(ctx, func(*runtime.Pipeline) {}); !errors.Is(after, runtime.ErrTxRollbackOnly) {
				return fmt.Errorf("the joined transaction stayed usable (%v) after: %v", after, err)
			}
			return err
		})
	}},
}

// One database and one table serve every case; each case has rows of its own, and row 1 counts the touches that
// stood, so the cases run one after the other.
func TestRealEngineTryBlocks(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, admin *sql.DB) {
		t.Parallel() // the table and the pools are its own
		f := newNestedFixture(t, e, admin)
		touched := func() (n int) {
			t.Helper()
			if err := admin.QueryRow("SELECT n FROM " + f.table + " WHERE id = 1").Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		}
		for i, wire := range []bool{false, true} {
			db, turns := crossOpen(t, e, wire)
			d := runtime.Open(db)
			t.Cleanup(func() { _ = d.Close() })
			ctx := ctxT(t)
			for j, u := range tryUses {
				at := 1000*(i+1) + 100*j
				name := fmt.Sprintf("wire %v, %s", wire, u.name)
				before := touched()
				build, check, touches := f.tryProgram(at)
				if err := u.run(ctx, db, d, build); err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				check(t)
				want := []int{at + 1, at + 3, at + 5, at + 6, at + 8}
				if got := f.ids(t, admin, at, at+49); !slices.Equal(got, want) || touched() != before+touches {
					t.Errorf("%s: rows %v, want %v; row 1 touched %d times, want %d", name, got, want, touched()-before, touches)
				}
				err := u.run(ctx, db, d, f.refusedInABlock(at+50))
				if !duplicateKey(err) || errors.Is(err, runtime.ErrRolledBack) {
					t.Errorf("%s, a statement refused in a block: %v", name, err)
				}
			}
			st := d.CacheStats()
			if !wire {
				continue
			}
			// pgxwire: every run of every use (tryProgram, then refusedInABlock). mysqlwire: none, and none for the
			// blocks: it runs blocks, but falls back for the transactions the caller began, and the fixture's
			// hand-written statements have no place for the gates its blocks need (the generated ones do: the
			// differential fuzz and the turn counts run them).
			if runs, tried := uint64(2*len(tryUses)), st.FallbackReasons[runtime.FallbackTry]; e.isPG() && (st.WirePipelines != runs || tried != 0) ||
				!e.isPG() && (st.WirePipelines != 0 || tried != 0) {
				t.Errorf("wire: %d pipelines with blocks took the wire path, %d fell back for them (%v)", st.WirePipelines, tried, st.FallbackReasons)
			}
			f.tryRoundTrips(t, e, admin, db, turns, 5000)
		}
		// Nothing of a transaction that lost a block to the database is there. Looked at once, at the end:
		// CockroachDB makes a reader of such rows wait until the transaction's record expires, about 5 s, when a
		// savepoint was rolled back before the whole was (as for any client).
		for i := range 2 {
			for j, u := range tryUses {
				at := 1000*(i+1) + 100*j + 50
				if got := f.ids(t, admin, at, at+49); got != nil {
					t.Errorf("wire %v, %s: a transaction that lost a block to the database committed rows %v", i == 1, u.name, got)
				}
			}
		}
	})
}

// tryRoundTrips measures what a pipeline of three writes, two of them in blocks of which one is rolled back,
// costs on the connections of db's wire driver: one round trip on pgxwire, which WireRequired accepts; one per
// statement on mysqlwire, which WireRequired refuses with nothing sent. db's pool has no limit (crossOpen), so
// the warm-up run returns with the statement prepared and nothing runs beside the measured one.
func (f nestedFixture) tryRoundTrips(t *testing.T, e engine, admin, db *sql.DB, turns *atomic.Int64, base int) {
	t.Helper()
	ctx := ctxT(t)
	same := func(p *rt.Pipeline) *rt.Pipeline { return p }
	program := func(at int) func(*runtime.Pipeline) error {
		return func(h *runtime.Pipeline) error {
			p := (*rt.Pipeline)(h)
			f.queue(p, f.insert, at)
			rt.QueueTry(p, func(p *rt.Pipeline) { f.queue(p, f.insert, at+1) }, same)
			rt.QueueTry(p, func(p *rt.Pipeline) {
				f.queue(p, f.insert, at+2)
				p.Abort(nil)
			}, same)
			return nil
		}
	}
	d := runtime.Open(db)
	t.Cleanup(func() { _ = d.Close() })
	if err := d.PipelineTx(ctx, program(base)); err != nil { // warm: the statement is the same every time
		t.Fatal(err)
	}
	var err error
	cost := measure(t, db, turns, func() { err = d.PipelineTx(ctx, program(base+10)) })
	if err != nil {
		t.Fatal(err)
	}
	// sequentially: BEGIN, insert, SAVEPOINT, insert, SAVEPOINT, insert, ROLLBACK TO, COMMIT (no RELEASE is sent,
	// the COMMIT covers them); mysqlwire runs these sequentially too, its blocks needing gates the fixture's
	// statements have no place for (wire_my_roundtrip_test.go counts its blocks' round trips)
	want := int64(8)
	if e.isPG() {
		want = 1
	}
	if cost != want {
		t.Errorf("a pipeline with two blocks: %d network round trips, want %d", cost, want)
	}
	required := runtime.Open(db, runtime.WithWire(runtime.WireRequired))
	t.Cleanup(func() { _ = required.Close() })
	cost = measure(t, db, turns, func() { err = required.Pipeline(ctx, program(base+20)) })
	rows := []int{base, base + 1, base + 10, base + 11}
	switch {
	case e.isPG():
		if err != nil || cost != 1 {
			t.Errorf("WireRequired: %v after %d round trips", err, cost)
		}
		rows = append(rows, base+20, base+21)
	case !errors.Is(err, runtime.ErrWireNotApplicable) || cost != 0:
		t.Errorf("WireRequired: %v after %d round trips", err, cost)
	}
	if got := f.ids(t, admin, base, base+29); !slices.Equal(got, rows) {
		t.Errorf("rows %v, want %v", got, rows)
	}
}
