package integration

// The single-round-trip pipeline path (mysqlwire) must be observationally equivalent to the sequential
// fallback: same final table state, same error kind, same IfChain.Taken(i) of every arm and the same future values,
// on every MySQL-protocol engine and for every way of running a pipeline (PipelineTx, a standalone Flush, and a
// Flush inside a user-managed transaction).

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/go-sql-driver/mysql"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/internal/integration/myq"
	"github.com/CAFxX/sqlgen/wire/mysqlwire"
)

// openMyWire opens dsn through pgxwire (single-round-trip pipelines) or, for the sequential baseline,
// through the plain pgx stdlib driver.
func openMyWire(t testing.TB, dsn string, wire bool) *sql.DB {
	t.Helper()
	var (
		db  *sql.DB
		err error
	)
	if wire {
		db, err = mysqlwire.OpenDB(dsn)
	} else {
		db, err = sql.Open("mysql", dsn)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

type myOutcome struct {
	Err    string
	State  string    // every row, id-ordered
	Taken  []bool    // IfChain.Taken(i) of every arm of each If chain queued by the myScenario
	Report string    // values read from futures after a successful flush
	Stats  [2]uint64 // WirePipelines, SequentialPipelines
	// undoneOnWire: Err is a failed assertion whose operation's effect the wire path undoes (myUndoneOnWire)
	undoneOnWire bool
}

// myUndoneOnWire reports whether err is a failed assertion on an operation that may have changed rows: in a
// transaction the caller began, the sequential path keeps that operation's effect, the wire path undoes it (its
// guard failed the statement on the server; DOCS.md, "Known divergences", row 1).
func myUndoneOnWire(err error) bool {
	var ae *sqlgen.AssertionError
	return errors.As(err, &ae) && (!ae.GotKnown || ae.Got > 0)
}

func mySnapshot(t *testing.T, db *sql.DB) string {
	t.Helper()
	rows, err := db.Query("SELECT id, org_id, name, score, status FROM sg_items ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var sb strings.Builder
	for rows.Next() {
		var id, org, sc int64
		var name, status string
		if err := rows.Scan(&id, &org, &name, &sc, &status); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&sb, "%d/%d/%s/%d/%s;", id, org, name, sc, status)
	}
	return sb.String()
}

// A myScenario queues work and returns every IfResult plus a function that renders the futures' values
// (called only after a successful flush).
type myScenario struct {
	name  string
	build func(p *myq.Pipeline) (ifs []ifRes, report func() string)
}

var myErrStop = errors.New("myScenario abort")

func myFmtSlice[T any](f *sqlgen.SliceFuture[T]) string {
	v, err := f.Get()
	return fmt.Sprintf("%v|%v", v, err)
}

func myFmtRow[T any](f *sqlgen.RowFuture[T]) string {
	v, err := f.Get()
	return fmt.Sprintf("%v|%v", v, err)
}

var myWireScenarios = []myScenario{
	// An ordered SELECT inside an If branch, or after an assertion, is gated: its rows must keep the
	// statement's ORDER BY (a derived table around it would not keep it on MariaDB / TiDB).
	{"if chain: the second arm runs", func(p *myq.Pipeline) ([]ifRes, func() string) {
		hit, miss := p.GetItem(1), p.GetItem(999)
		var inner ifRes
		var inArm *sqlgen.RowFuture[myq.Item]
		r := p.If(miss.Found(), func(p *myq.Pipeline) {
			inArm = p.GetItem(2)
			p.AddScoreOne(100, 1).AssertRows(1)
		}).ElseIf(myq.GetItemWhere(hit).ScoreAtLeast(10), func(p *myq.Pipeline) {
			p.AddScoreOne(1, 1).AssertRows(1)
			inner = p.If(hit.RowsGt(1), func(p *myq.Pipeline) { p.AddScoreOne(1000, 2) }).
				ElseIf(hit.Found(), func(p *myq.Pipeline) { p.AddScoreOne(2, 2).AssertRows(1) }).
				Else(func(p *myq.Pipeline) { p.Abort(errFuzzAbort) })
		}).ElseIf(hit.Found(), func(p *myq.Pipeline) { // holds too, but an earlier arm ran
			p.AddScoreOne(10000, 3)
		}).Else(func(p *myq.Pipeline) { p.AddScoreOne(20000, 4) })
		after := p.If(inArm.NotFound().Not(), func(p *myq.Pipeline) { p.AddScoreOne(3, 4) }).
			ElseIf(inArm.NotFound(), func(p *myq.Pipeline) { p.AddScoreOne(4, 4) })
		return []ifRes{r, inner, after}, func() string { return myFmtRow(inArm) }
	}},
	// The gate of an arm is written after the statement: a line comment that ends the statement must not
	// swallow it, or the arm that did not run writes anyway.
	{"if arms around statements that end in a line comment", func(p *myq.Pipeline) ([]ifRes, func() string) {
		miss := p.GetItem(999)
		var untaken, taken *sqlgen.RowFuture[int64]
		r1 := p.If(miss.Found(), func(p *myq.Pipeline) {
			p.TrailingDelete()
			p.TrailingUpdate()
			p.TrailingDeleteOne(1)
			p.TrailingInsert(900)
			untaken = p.TrailingCount()
		}).Else(func(p *myq.Pipeline) {
			p.TrailingDeleteOne(3).AssertRows(1)
			p.TrailingInsert(901)
		})
		r2 := p.If(miss.NotFound(), func(p *myq.Pipeline) {
			p.TrailingUpdate()
			taken = p.TrailingCount()
		})
		p.AddScoreOne(1, 2).AssertRows(1)
		return []ifRes{r1, r2}, func() string { return myFmtRow(untaken) + myFmtRow(taken) }
	}},
	{"if chain: no arm runs without an Else, and the Else arm runs", func(p *myq.Pipeline) ([]ifRes, func() string) {
		miss := p.GetItem(999)
		r1 := p.If(miss.Found(), func(p *myq.Pipeline) { p.AddScoreOne(1, 1) }).
			ElseIf(miss.RowsGt(0), func(p *myq.Pipeline) { p.AddScoreOne(2, 1) })
		r2 := p.If(miss.Found(), nil).ElseIf(miss.RowsGe(2), nil).Else(func(p *myq.Pipeline) { p.AddScoreOne(3, 2).AssertRows(1) })
		return []ifRes{r1, r2}, nil
	}},
	{"if chain: an assertion in the running ElseIf arm fails the batch", func(p *myq.Pipeline) ([]ifRes, func() string) {
		hit := p.GetItem(1)
		r := p.If(hit.NotFound(), nil).ElseIf(hit.Found(), func(p *myq.Pipeline) {
			p.AddScoreOne(1, 1).AssertRows(1)
			p.AddScoreOne(1, 999).Label("in elseif").AssertRows(1)
		})
		return []ifRes{r}, nil
	}},
	{"gated SELECT keeps its ORDER BY", func(p *myq.Pipeline) ([]ifRes, func() string) {
		p.AddScoreOne(100, 1)
		g := p.GetItem(1)
		var s *sqlgen.SliceFuture[int64]
		var tot *sqlgen.SliceFuture[myq.ParityTotal]
		var n *sqlgen.RowFuture[int64]
		r := p.If(g.Found(), func(p *myq.Pipeline) {
			s = p.ItemsByScoreDesc(1)
			tot = p.ScoreByParity(0)
		}).Else(func(p *myq.Pipeline) { n = p.CountOrgItems(1) })
		return []ifRes{r}, func() string { return myFmtSlice(s) + " " + myFmtSlice(tot) + " " + myFmtRow(n) }
	}},
	{"SELECT after an assertion keeps its ORDER BY", func(p *myq.Pipeline) ([]ifRes, func() string) {
		p.AddScoreOne(100, 1).AssertRows(1)
		s := p.ItemsByScoreDesc(1)
		tot := p.ScoreByParity(0)
		n := p.CountOrgItems(1)
		return nil, func() string { return myFmtSlice(s) + " " + myFmtSlice(tot) + " " + myFmtRow(n) }
	}},
	{"untaken branch: an aggregate SELECT returns nothing", func(p *myq.Pipeline) ([]ifRes, func() string) {
		g := p.GetItem(999)
		var n *sqlgen.RowFuture[int64]
		var tot *sqlgen.SliceFuture[myq.ParityTotal]
		r := p.If(g.Found(), func(p *myq.Pipeline) {
			n = p.CountOrgItems(1)
			tot = p.ScoreByParity(0)
		})
		after := p.If(n.Found().Or(tot.Found()), func(p *myq.Pipeline) { p.AddScoreOne(1000, 2) })
		return []ifRes{r, after}, func() string { return myFmtRow(n) + " " + myFmtSlice(tot) }
	}},
	{"guarded transfer succeeds", func(p *myq.Pipeline) ([]ifRes, func() string) {
		p.AddScoreOne(-5, 1).AssertRows(1)
		p.AddScoreOne(5, 2).AssertRows(1)
		return nil, nil
	}},
	{"failed assertion rolls the whole batch back", func(p *myq.Pipeline) ([]ifRes, func() string) {
		p.AddScoreOne(-5, 1).AssertRows(1)
		p.AddScoreOne(5, 999).Label("line 2").AssertRows(1) // no such row: operation 1, labelled
		return nil, nil
	}},
	// The futures of the operations before a failed assertion stay readable after the failure, and say the
	// same thing on both paths; the operations after it never ran.
	{"futures around a failed assertion", func(p *myq.Pipeline) ([]ifRes, func() string) {
		g := p.GetItem(1)
		u := p.AddScoreOne(5, 2)
		s := p.ItemsByIDs([]int64{1, 2})
		p.AddScoreOne(5, 999).AssertRows(1)
		after := p.GetItem(3)
		return nil, func() string {
			n, uerr := u.RowsAffected()
			return myFmtRow(g) + " " + fmt.Sprintf("%d|%v", n, uerr) + " " + myFmtSlice(s) + " " + myFmtRow(after)
		}
	}},
	{"AssertFound on a row-returning op that finds the row", func(p *myq.Pipeline) ([]ifRes, func() string) {
		g := p.GetItem(1).AssertFound()
		p.AddScoreOne(1, 1).AssertRows(1)
		return nil, func() string { return myFmtRow(g) }
	}},
	{"AssertFound on a row-returning op that finds nothing", func(p *myq.Pipeline) ([]ifRes, func() string) {
		p.AddScoreOne(1, 1).AssertRows(1)
		p.GetItem(999).AssertFound() // must fire even though the op returns zero rows
		return nil, nil
	}},
	{"assertion on a many-op row count", func(p *myq.Pipeline) ([]ifRes, func() string) {
		p.AddScoreOne(1, 1)
		p.ItemsByIDs([]int64{1, 2}).AssertRows(3)
		return nil, nil
	}},
	{"zero-row assertion", func(p *myq.Pipeline) ([]ifRes, func() string) {
		p.AddScoreOne(1, 999).AssertRows(0)
		p.DeleteItems([]int64{998, 999}).AssertRows(0)
		return nil, nil
	}},
	{"if: row found -> then branch", func(p *myq.Pipeline) ([]ifRes, func() string) {
		get := p.GetItem(1)
		return []ifRes{p.If(get.Found(),
			func(p *myq.Pipeline) { p.AddScoreOne(100, 2).AssertRows(1) }).Else(func(p *myq.Pipeline) { p.AddScoreOne(7, 3).AssertRows(1) })}, nil
	}},
	{"if: row missing -> else branch", func(p *myq.Pipeline) ([]ifRes, func() string) {
		get := p.GetItem(12345)
		return []ifRes{p.If(get.Found(),
			func(p *myq.Pipeline) { p.AddScoreOne(100, 2).AssertRows(1) }).Else(func(p *myq.Pipeline) { p.AddScoreOne(7, 3).AssertRows(1) })}, nil
	}},
	{"if: unguarded else delete", func(p *myq.Pipeline) ([]ifRes, func() string) {
		get := p.GetItem(12345)
		return []ifRes{p.If(get.Found(),
			func(p *myq.Pipeline) { p.DeleteItems([]int64{1}) }).Else(func(p *myq.Pipeline) { p.DeleteItems([]int64{4}) })}, nil
	}},
	{"cond predicate true -> then", func(p *myq.Pipeline) ([]ifRes, func() string) {
		get := p.GetItem(2) // score 20
		return []ifRes{p.If(myq.GetItemWhere(get).ScoreAtLeast20(),
			func(p *myq.Pipeline) { p.AddScoreOne(1, 2).AssertRows(1) }).Else(func(p *myq.Pipeline) { p.AddScoreOne(2, 3).AssertRows(1) })}, nil
	}},
	{"cond predicate false -> else", func(p *myq.Pipeline) ([]ifRes, func() string) {
		get := p.GetItem(2)
		return []ifRes{p.If(myq.GetItemWhere(get).ScoreAtLeast21(),
			func(p *myq.Pipeline) { p.AddScoreOne(1, 2).AssertRows(1) }).Else(func(p *myq.Pipeline) { p.AddScoreOne(2, 3).AssertRows(1) })}, nil
	}},
	{"cond bound arguments true -> then", func(p *myq.Pipeline) ([]ifRes, func() string) {
		get := p.GetItem(2)                                                         // name n2, score 20
		return []ifRes{p.If(myq.GetItemWhere(get).ScoreNameOther(20, "n2", "o'k?"), // no backslash: TiDB reads its hex literal as a number (sequential fallback)
			func(p *myq.Pipeline) { p.AddScoreOne(1, 2).AssertRows(1) }).Else(func(p *myq.Pipeline) { p.AddScoreOne(2, 3).AssertRows(1) })}, nil
	}},
	{"cond bound arguments false -> else", func(p *myq.Pipeline) ([]ifRes, func() string) {
		get := p.GetItem(2)
		return []ifRes{p.If(myq.GetItemWhere(get).ScoreAtLeastInt32(21).Or(get.NotFound()),
			func(p *myq.Pipeline) { p.AddScoreOne(1, 2).AssertRows(1) }).Else(func(p *myq.Pipeline) { p.AddScoreOne(2, 3).AssertRows(1) })}, nil
	}},
	{"gated single-row insert (then) / multi-row insert (else)", func(p *myq.Pipeline) ([]ifRes, func() string) {
		get := p.GetItem(1)
		return []ifRes{p.If(get.Found(),
			func(p *myq.Pipeline) { p.InsertItem(50, 9, "then-row", 5, "new").AssertRows(1) }).Else(func(p *myq.Pipeline) {
			p.InsertItems([]myq.NewItem{{ID: 60, OrgID: 9, Name: "else-a"}, {ID: 61, OrgID: 9, Name: "else-b"}})
		})}, nil
	}},
	{"gated multi-row insert runs when the else branch is taken", func(p *myq.Pipeline) ([]ifRes, func() string) {
		get := p.GetItem(777)
		return []ifRes{p.If(get.Found(),
			func(p *myq.Pipeline) { p.InsertItem(50, 9, "then-row", 5, "new").AssertRows(1) }).Else(func(p *myq.Pipeline) {
			p.InsertItems([]myq.NewItem{{ID: 61, OrgID: 9, Name: "else-b", Status: "x"}, {ID: 60, OrgID: 9, Name: "else-a", Status: "x"}})
		})}, nil
	}},
	{"gated UPDATE without WHERE", func(p *myq.Pipeline) ([]ifRes, func() string) {
		get := p.GetItem(1)
		return []ifRes{p.If(get.Found(),
			func(p *myq.Pipeline) { p.SetAllStatus("then") }).Else(func(p *myq.Pipeline) { p.SetAllStatus("else") })}, nil
	}},
	{"abort in the taken branch rolls everything back", func(p *myq.Pipeline) ([]ifRes, func() string) {
		p.AddScoreOne(1, 1).AssertRows(1)
		get := p.GetItem(1)
		return []ifRes{p.If(get.Found(),
			func(p *myq.Pipeline) { p.Abort(myErrStop) })}, nil
	}},
	{"abort in the branch NOT taken is inert", func(p *myq.Pipeline) ([]ifRes, func() string) {
		p.AddScoreOne(1, 1).AssertRows(1)
		get := p.GetItem(1)
		return []ifRes{p.If(get.Found(), nil).Else(func(p *myq.Pipeline) { p.Abort(myErrStop) })}, nil
	}},
	{"nested if", func(p *myq.Pipeline) ([]ifRes, func() string) {
		outer := p.GetItem(1)
		var inner *sqlgen.IfChain[*myq.Pipeline]
		o := p.If(outer.Found(), func(p *myq.Pipeline) {
			g2 := p.GetItem(12345)
			inner = p.If(g2.Found(),
				func(p *myq.Pipeline) { p.AddScoreOne(1000, 1) }).Else(func(p *myq.Pipeline) { p.AddScoreOne(5, 4).AssertRows(1) })
		}).Else(func(p *myq.Pipeline) { p.AddScoreOne(2000, 1) })
		return []ifRes{o, inner}, nil
	}},
	{"two conditions on one future", func(p *myq.Pipeline) ([]ifRes, func() string) {
		get := p.GetItem(1)
		i1 := p.If(get.Found(), func(p *myq.Pipeline) { p.AddScoreOne(1, 2) })
		i2 := p.If(get.NotFound(),
			func(p *myq.Pipeline) { p.AddScoreOne(1000, 3) }).Else(func(p *myq.Pipeline) { p.AddScoreOne(7, 4) })
		return []ifRes{i1, i2}, nil
	}},
	{"server error in the middle of the batch (duplicate key)", func(p *myq.Pipeline) ([]ifRes, func() string) {
		p.AddScoreOne(1, 1).AssertRows(1)
		p.InsertItem(2, 1, "dup", 0, "x")
		p.AddScoreOne(1, 3)
		return nil, nil
	}},
	{"reads return the same values", func(p *myq.Pipeline) ([]ifRes, func() string) {
		g := p.GetItem(2)
		missing := p.GetItem(404)
		many := p.ItemsByIDs([]int64{3, 1, 2})
		return nil, func() string { return myFmtRow(g) + "#" + myFmtRow(missing) + "#" + myFmtSlice(many) }
	}},
}

type myRunMode struct {
	name string
	run  func(ctx context.Context, db *sql.DB, q *myq.Queries, sc myScenario) (ifs []ifRes, report func() string, err error)
}

var myRunModes = []myRunMode{
	{"PipelineTx", func(ctx context.Context, db *sql.DB, q *myq.Queries, sc myScenario) (ifs []ifRes, report func() string, err error) {
		err = q.PipelineTx(ctx, nil, func(p *myq.Pipeline) error {
			ifs, report = sc.build(p)
			return nil
		})
		return
	}},
	{"standalone Flush", func(ctx context.Context, db *sql.DB, q *myq.Queries, sc myScenario) (ifs []ifRes, report func() string, err error) {
		p := q.Pipeline(ctx)
		ifs, report = sc.build(p)
		err = p.Flush()
		return
	}},
	{"user-managed tx", func(ctx context.Context, db *sql.DB, q *myq.Queries, sc myScenario) (ifs []ifRes, report func() string, err error) {
		tx, berr := db.BeginTx(ctx, nil)
		if berr != nil {
			return nil, nil, berr
		}
		p := q.WithTx(tx).Pipeline(ctx)
		ifs, report = sc.build(p)
		if err = p.Flush(); err != nil {
			_ = tx.Rollback()
			return
		}
		err = tx.Commit()
		return
	}},
}

func myErrKind(err error) string {
	var myErr *mysql.MySQLError
	switch {
	case err == nil:
		return ""
	case errors.Is(err, sqlgen.ErrAssertionFailed):
		// the failing operation's position and label, the wanted and the actual row count are part of
		// the contract on both paths
		var ae *sqlgen.AssertionError
		if errors.As(err, &ae) {
			return fmt.Sprintf("ErrAssertionFailed(%s op=%d label=%q want=%d got=%d known=%v)", ae.Statement, ae.Op, ae.Label, ae.Want, ae.Got, ae.GotKnown)
		}
		return "ErrAssertionFailed"
	case errors.Is(err, sqlgen.ErrArgUnresolved):
		k, _ := argErrKind(err)
		return k
	case errors.Is(err, myErrStop):
		return "myErrStop"
	case errors.As(err, &myErr):
		return fmt.Sprintf("mysql %d", myErr.Number)
	}
	return "other: " + err.Error()
}

// myLiteralScenarios are the scenarios none of whose statements is ever hot: every one is gated on a condition the
// batch evaluates (a predicate on a future), so the batch renders its text, and such a use does not count towards
// making the statement hot (genrt, renderedHint). They run literal on every engine.
var myLiteralScenarios = map[string]bool{
	"cond predicate true -> then":        true,
	"cond predicate false -> else":       true,
	"cond bound arguments true -> then":  true,
	"cond bound arguments false -> else": true,
}

// compareMyWireSeq (the sg_items table must exist: setupItems) runs sc in mode on the sequential fallback (plain
// go-sql-driver) and on the single-round-trip path (mysqlwire), each from the same fixture rows, and fails unless
// both observe the same myOutcome. The wire path runs it twice on one Queries: cold, then with its statements hot,
// which mysqlwire runs as statements prepared on the connection where it prepares them (TiDB), so that both forms
// of the batch are held to the sequential outcome. The traces tell that the hot run did (CacheStats.InbandPrepares
// does not: the pool's connections keep their statements from one subtest to the next, and only a PREPARE counts).
func compareMyWireSeq(t *testing.T, pr myPair, mode myRunMode, sc myScenario) {
	t.Helper()
	run := func(q *myq.Queries, wdb *sql.DB) myOutcome {
		myResetFixture(t, pr.admin)
		ifs, report, err := mode.run(ctxT(t), wdb, q, sc)
		o := myOutcome{State: mySnapshot(t, pr.admin), Err: myErrKind(err)}
		for _, r := range ifs {
			if r != nil {
				o.Taken = append(o.Taken, takenArms(r)...)
			}
		}
		if report != nil { // also after a failure: the futures must agree then too
			o.Report = report()
		}
		// the pool is reused by the next subtest: nothing may still hold a connection of it
		if n := wdb.Stats().InUse; n != 0 {
			t.Errorf("%d connections still in use after the run", n)
		}
		return o
	}
	sq := myq.New(pr.seq)
	defer sq.Close()
	seq := run(sq, pr.seq)
	var prepared atomic.Int64 // statements the wire runs sent prepared (Trace)
	wq := myq.New(pr.wire, sqlgen.WithObserver(func(tr *sqlgen.Trace) {
		for _, st := range tr.Statements {
			if st.Prepared {
				prepared.Add(1)
			}
		}
	}))
	defer wq.Close()
	cold := run(wq, pr.wire)
	coldPrepared := prepared.Load()
	hot := run(wq, pr.wire)
	hotPrepared, want := prepared.Load()-coldPrepared, pr.prepares && !myLiteralScenarios[sc.name]
	if hotPrepared > 0 != want || !pr.prepares && coldPrepared > 0 {
		t.Fatalf("the wire runs sent %d (cold) and %d (hot) statements prepared; want some when hot: %v",
			coldPrepared, hotPrepared, want)
	}
	t.Logf("sequential: %+v", seq)
	t.Logf("wire:       %+v", cold)
	for _, w := range []myOutcome{cold, hot} {
		if seq.Err != w.Err || seq.State != w.State || seq.Report != w.Report || !slices.Equal(seq.Taken, w.Taken) {
			t.Fatalf("wire pipeline diverges from sequential fallback:\n  sequential %+v\n  wire cold  %+v\n"+
				"  wire hot   %+v", seq, cold, hot)
		}
	}
	// the counters must tell the two paths apart, in a transaction the caller began too
	if st, wt := sq.CacheStats(), wq.CacheStats(); st.WirePipelines != 0 || st.SequentialPipelines != 1 ||
		wt.WirePipelines != 2 || wt.SequentialPipelines != 0 {
		t.Fatalf("CacheStats{Wire,Sequential}: sequential run %d/%d, wire runs %d/%d (want 0/1, 2/0)",
			st.WirePipelines, st.SequentialPipelines, wt.WirePipelines, wt.SequentialPipelines)
	}
}

func TestRealEngineMySQLPipelineWireMatchesSequential(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isMySQL() {
			t.Skip("MySQL-protocol engines only")
		}
		setupItems(t, db)
		pr := openMyPair(t, db, e.dsn)
		for _, mode := range myRunModes {
			for _, sc := range myWireScenarios {
				t.Run(strings.ReplaceAll(mode.name+"/"+sc.name, " ", "_"), func(t *testing.T) {
					compareMyWireSeq(t, pr, mode, sc)
				})
			}
		}
	})
}

// The mysqlwire pool refuses stacked statements whatever its configuration: its connections negotiate
// multi-statements for sqlgen's batches, so any text of the caller's that could hold a second statement (the
// classic injection that appends "; DROP TABLE ...") is sent through the prepared-statement protocol, where the
// server runs one statement only and refuses the rest (MySQL / MariaDB: syntax error 1064; TiDB: 8115 or 8130).
// Nothing of it runs: in Exec and Query, in a transaction, with arguments, and with interpolateParams. A
// semicolon inside a literal is not a second statement, and still runs.
func TestRealEngineMySQLWirePoolRefusesStackedStatements(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isMySQL() {
			t.Skip("MySQL-protocol engines only")
		}
		seedItems(t, db)
		myReseed(t, db)
		ctx := ctxT(t)
		wdb := openMyWire(t, e.dsn, true)
		q := myq.New(wdb)
		defer q.Close()
		interp, err := mysql.ParseDSN(e.dsn)
		if err != nil {
			t.Fatal(err)
		}
		interp.InterpolateParams = true
		ic, err := mysqlwire.Connector(interp)
		if err != nil {
			t.Fatal(err)
		}
		idb := sql.OpenDB(ic)
		defer idb.Close()
		refused := func(what string, err error) {
			t.Helper()
			t.Logf("%s: %s -> %v", e.name, what, err)
			if n := myErrNum(err); n != 1064 && (e.family != famTiDB || n != 8115 && n != 8130) {
				t.Fatalf("%s: err = %v, want it refused", what, err)
			}
			if got := mySnap(t, db); got != myPristine { // the table is still there, untouched
				t.Fatalf("state after %s: %s", what, got)
			}
		}
		stacked := "UPDATE sg_items SET score = score + 1 WHERE id = 1; DROP TABLE sg_items"
		_, err = wdb.ExecContext(ctx, stacked)
		refused("Exec", err)
		_, err = wdb.QueryContext(ctx, "SELECT 1; DROP TABLE sg_items")
		refused("Query", err)
		_, err = wdb.ExecContext(ctx, "UPDATE sg_items SET score = score + 1 WHERE id = ?; DROP TABLE sg_items", 1)
		refused("Exec with an argument", err)
		tx, err := wdb.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, err = tx.ExecContext(ctx, stacked)
		_ = tx.Rollback()
		refused("Exec in a transaction", err)
		_, err = idb.ExecContext(ctx, stacked)
		refused("Exec with interpolateParams", err)
		// interpolated, the argument would land inside a string literal: still refused rather than parsed here
		_, err = idb.ExecContext(ctx, "UPDATE sg_items SET name = ? WHERE id = 1; DROP TABLE sg_items", "x';")
		refused("Exec with interpolateParams and a string argument", err)
		var s string
		if err := wdb.QueryRowContext(ctx, "SELECT 'a;b'").Scan(&s); err != nil || s != "a;b" {
			t.Fatalf("a semicolon inside a literal: %q, %v", s, err)
		}
		if err := idb.QueryRowContext(ctx, "SELECT ?", "c;d").Scan(&s); err != nil || s != "c;d" {
			t.Fatalf("a semicolon inside an interpolated argument: %q, %v", s, err)
		}
		if err := q.PipelineTx(ctx, nil, func(p *myq.Pipeline) error { p.AddScoreOne(1, 1).AssertRows(1); return nil }); err != nil {
			t.Fatal(err)
		}
		if st := q.CacheStats(); st.WirePipelines != 1 || st.SequentialPipelines != 0 {
			t.Fatalf("the pipeline on the same pool did not take the single-round-trip path: %+v", st)
		}
		if got := mySnap(t, db); got != "1/1/n1/11/new;2/1/n2/20/new;3/1/n3/30/new;4/1/n4/40/new;" {
			t.Fatalf("state after the pipeline: %s", got)
		}
	})
}
