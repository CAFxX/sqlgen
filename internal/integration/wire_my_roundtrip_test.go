package integration

// Measures real network turns of the MySQL / MariaDB single-round-trip pipelines (mysqlwire), the
// counterpart of wire_roundtrip_test.go. A "turn" is a Read from the socket that follows a Write. The
// counter wraps the go-sql-driver connection through a registered dial function, so it sees every byte
// the driver exchanges with the server and nothing else.
//
// This file also holds the helpers shared by wire_my_failure_test.go and wire_my_usertx_test.go.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/internal/integration/myq"
	"github.com/CAFxX/sqlgen/wire"
	"github.com/CAFxX/sqlgen/wire/mysqlwire"
)

var myNetSeq atomic.Int64

// myOpenCounted opens dsn with a dialer that counts turns. wire selects mysqlwire (single round-trip
// pipelines) or the plain go-sql-driver (the sequential baseline). mutate may adjust the parsed config
// (session parameters, ...). The pool has two connections so that the single-round-trip path is eligible
// (it needs db.Conn); measure warms them, so connection establishment is never measured. On the
// mysqlwire pool the connection db hands out next also runs a first batch right away (myWarmPipeline), so a
// measurement never includes what a connection's first batch costs once (its init query, the capability probe).
func myOpenCounted(
	t testing.TB, dsn string, wire bool, mutate func(*mysql.Config), snoops ...*snoop,
) (db *sql.DB, turns *atomic.Int64) {
	t.Helper()
	cfg, turns := myCountedConfig(t, dsn, snoops...)
	if mutate != nil {
		mutate(cfg)
	}
	if wire {
		c, err := mysqlwire.Connector(cfg)
		if err != nil {
			t.Fatal(err)
		}
		db = sql.OpenDB(c)
	} else {
		c, err := mysql.NewConnector(cfg)
		if err != nil {
			t.Fatal(err)
		}
		db = sql.OpenDB(c)
	}
	db.SetMaxIdleConns(2) // and no limit on open ones, as in countingDB: no prepare runs in the background
	t.Cleanup(func() { _ = db.Close() })
	if wire {
		myWarmPipeline(t, db, 1)
	}
	return db, turns
}

// myCountedConfig parses dsn into a configuration whose connections count their turns in turns (and show their Writes
// to snoops), through a dial function registered until t ends: close the pools opened on it first (t.Cleanup is LIFO).
func myCountedConfig(t testing.TB, dsn string, snoops ...*snoop) (cfg *mysql.Config, turns *atomic.Int64) {
	t.Helper()
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	turns = new(atomic.Int64)
	network := cfg.Net
	if network == "" {
		network = "tcp"
	}
	name := fmt.Sprintf("sqlgenturns%d_%d", os.Getpid(), myNetSeq.Add(1))
	mysql.RegisterDialContext(name, func(ctx context.Context, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return countedConn(c, turns, 0, snoops), nil
	})
	t.Cleanup(func() { mysql.DeregisterDialContext(name) })
	cfg.Net = name
	return cfg, turns
}

// myWarmPipeline runs a no-op batch directly on each of the n connections db hands out next, held at once
// (database/sql reuses the most recently returned idle connections, and opens the others): their init query and,
// once per connector, the capability probe. The caller's CacheStats are untouched. A server that cannot run batches
// has nothing to warm.
func myWarmPipeline(t testing.TB, db *sql.DB, n int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for range n {
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if err := conn.Raw(func(dc any) error {
			tp, ok := dc.(wire.TxPipeliner)
			if !ok {
				return fmt.Errorf("%T is not a wire.TxPipeliner", dc)
			}
			err := tp.ExecTxPipeline(ctx, nil,
				[]genrt.PipelineOp{{Desc: myWarmDesc, Decorators: genrt.OpDecorators{AssertRows: -1}}})
			if errors.Is(err, genrt.ErrWireNotApplicable) {
				return nil
			}
			return err
		}); err != nil {
			t.Fatalf("warming the pipeline path: %v", err)
		}
	}
}

// myReseed puts the shared fixture back to its four rows (the table must exist: seedItems).
func myReseed(t testing.TB, db *sql.DB) {
	t.Helper()
	mustExec(t, db, "DELETE FROM sg_items")
	for i := 1; i <= 4; i++ {
		mustExec(t, db, fmt.Sprintf("INSERT INTO sg_items VALUES (%d, 1, 'n%d', %d, 'new')", i, i, i*10))
	}
}

const myPristine = "1/1/n1/10/new;2/1/n2/20/new;3/1/n3/30/new;4/1/n4/40/new;"

// mySnap renders sg_items like mySnapshot, for a testing.TB.
func mySnap(t testing.TB, db *sql.DB) string {
	t.Helper()
	rows, err := db.Query("SELECT id, org_id, name, score, status FROM sg_items ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var s string
	for rows.Next() {
		var id, org, sc int64
		var name, status string
		if err := rows.Scan(&id, &org, &name, &sc, &status); err != nil {
			t.Fatal(err)
		}
		s += fmt.Sprintf("%d/%d/%s/%d/%s;", id, org, name, sc, status)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return s
}

// myConnID returns the CONNECTION_ID() of the session the pipelines of db run their statements on, read by a
// one-operation PipelineTx with a statement cache of its own (the caller's CacheStats are untouched). On a
// mysqlwire pool and on a plain one, that of the pooled connection database/sql hands out next (the most recently
// returned idle one). The tests that compare two ids
// use db one pipeline at a time, so both name the session of the same pooled connection.
func myConnID(t testing.TB, db *sql.DB) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cache := genrt.NewStmtCache()
	defer cache.Close()
	var f *genrt.RowFuture[int64]
	if err := genrt.RunPipelineTx(ctx, db, cache, nil, true, genrt.EngineMySQL, nil, nil,
		func(p *genrt.Pipeline) error {
			f = genrt.QueueRow[int64](p, myConnIDDesc.StmtID, myConnIDDesc, genrt.RenderInput{},
				genrt.MakeVariantKey(myConnIDDesc.StmtID, 0, 0, 0), nil, myRawArgs(), nil,
				func(s genrt.RowScanner, d *int64) error { return s.Scan(d) })
			return nil
		}); err != nil {
		t.Fatal(err)
	}
	id, err := f.Get()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// myConnIDOp is an operation that stores the CONNECTION_ID() of the session it runs on in *id, for a batch
// sent through wire.TxPipeliner directly.
func myConnIDOp(id *int64) genrt.PipelineOp {
	return genrt.PipelineOp{
		Desc: myConnIDDesc, HasResultCols: true, Decorators: genrt.OpDecorators{AssertRows: -1},
		ScanWireRows: func(rows *sql.Rows) (int64, error) {
			var n int64
			for rows.Next() {
				n++
				if err := rows.Scan(id); err != nil {
					return n, err
				}
			}
			return n, rows.Err()
		},
	}
}

// myErrNum returns the server error number of err (0 when err is not a server error).
func myErrNum(err error) uint16 {
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		return me.Number
	}
	return 0
}

// --- hand-written statement descriptors -------------------------------------------------------------

// myStaticDesc describes sql, a statement without parameters; an UPDATE carries its gates where the generator
// puts them (a statement after an assertion is gated on the batch's failure flag).
func myStaticDesc(id uint32, name string, verb genrt.StmtVerb, sql string) *genrt.QueryDescriptor {
	d := &genrt.QueryDescriptor{Name: name, StmtID: id, StmtVerb: verb, StaticSQL: sql, Segments: []string{sql}}
	if verb != genrt.VerbUpdate {
		return d
	}
	if before, cond, ok := strings.Cut(sql, " WHERE "); ok {
		d.Segments = []string{before + " WHERE ", cond, ""}
		d.Slots = []genrt.Slot{{Kind: genrt.SlotBranchGuardOpen}, {Kind: genrt.SlotBranchGuardClose}}
	} else {
		d.Segments = []string{sql, ""}
		d.Slots = []genrt.Slot{{Kind: genrt.SlotBranchGuardWhere}}
	}
	return d
}

// The DO statements have no place for gates: queued after an assertion (whose failure flag gates every later
// statement on the MySQL flavor) they send the pipeline down the sequential path, so the tests that need them on
// the single-round-trip path queue no assertion before them.
var (
	// DO SLEEP(?): a long-running operation (an exec: it has no result set, which keeps the batch simple).
	mySleepDesc = &genrt.QueryDescriptor{
		Name: "Sleep", StmtID: 9001, StmtVerb: genrt.VerbOther,
		StaticSQL: "DO SLEEP(?)", Segments: []string{"DO SLEEP(", ")"}, Slots: []genrt.Slot{{Kind: genrt.SlotScalar}},
	}
	// DO GET_LOCK(?, 60) parks the pipeline until the test releases the user lock; DO RELEASE_LOCK(?) gives
	// it back (a condition to wait on instead of a sleep).
	myParkDesc = &genrt.QueryDescriptor{
		Name: "Park", StmtID: 9009, StmtVerb: genrt.VerbOther,
		StaticSQL: "DO GET_LOCK(?, 60)", Segments: []string{"DO GET_LOCK(", ", 60)"},
		Slots: []genrt.Slot{{Kind: genrt.SlotScalar}},
	}
	myUnparkDesc = &genrt.QueryDescriptor{
		Name: "Unpark", StmtID: 9010, StmtVerb: genrt.VerbOther,
		StaticSQL: "DO RELEASE_LOCK(?)", Segments: []string{"DO RELEASE_LOCK(", ")"},
		Slots: []genrt.Slot{{Kind: genrt.SlotScalar}},
	}
	// DO SLEEP(5) alone returns 1 and no error when KILL QUERY interrupts it; as part of a larger statement
	// the interruption is error 1317.
	myKillableDesc = myStaticDesc(9005, "Killable", genrt.VerbUpdate,
		"UPDATE sg_items SET score = score WHERE id = 2 AND SLEEP(5) = 0")
	myConnIDDesc     = myStaticDesc(9006, "ConnID", genrt.VerbSelect, "SELECT CONNECTION_ID()")
	myDeallocDesc    = myStaticDesc(9007, "Dealloc", genrt.VerbOther, "DEALLOCATE PREPARE sqlgen_s")
	myWarmDesc       = myStaticDesc(9008, "Warm", genrt.VerbOther, "DO 0")
	myBadSyntaxDesc  = myStaticDesc(9002, "BadSyntax", genrt.VerbUpdate, "UPDATE sg_items SETT score = 1")
	myMissingDesc    = myStaticDesc(9003, "MissingTable", genrt.VerbUpdate, "UPDATE sg_missing_table SET x = 1")
	myTouchStructArg = &genrt.QueryDescriptor{
		Name: "TouchStructArg", StmtID: 9004, StmtVerb: genrt.VerbUpdate,
		StaticSQL: "UPDATE sg_items SET score = score + ? WHERE id = ?",
		Segments:  []string{"UPDATE sg_items SET score = score + ", " WHERE ", "id = ", "", ""},
		Slots: []genrt.Slot{
			{Kind: genrt.SlotScalar}, {Kind: genrt.SlotBranchGuardOpen},
			{Kind: genrt.SlotScalar}, {Kind: genrt.SlotBranchGuardClose},
		},
	}
)

// myPark takes a user lock of the test's own on a connection of admin. A batch that queues myParkDesc on it
// stays there until release: parked waits until one does.
func myPark(t *testing.T, e engine, admin *sql.DB) (lockName string, parked, release func()) {
	t.Helper()
	ctx := ctxT(t)
	lockName = uniqueName("sqlgen_park")
	hold, err := admin.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var got int
	if err := hold.QueryRowContext(ctx, "SELECT GET_LOCK(?, 0)", lockName).Scan(&got); err != nil || got != 1 {
		t.Fatalf("taking the parking lock: %v (got %d)", err, got)
	}
	released := false
	giveBack := func(ctx context.Context) error {
		released = true
		defer hold.Close()
		var got int
		if err := hold.QueryRowContext(ctx, "SELECT RELEASE_LOCK(?)", lockName).Scan(&got); err != nil || got != 1 {
			return fmt.Errorf("releasing the parking lock: %v (got %d)", err, got)
		}
		return nil
	}
	t.Cleanup(func() { // the lock outlives a connection that merely goes back to the pool
		if !released {
			_ = giveBack(context.Background())
		}
	})
	parked = func() {
		t.Helper()
		eventually(t, "a batch is parked", func() bool { // the monitor's own statement mentions the text too: skip it
			var n int
			err := admin.QueryRow("SELECT COUNT(*) FROM "+e.processlist()+
				" WHERE id <> CONNECTION_ID() AND command = 'Query' AND info LIKE '%DO GET_LOCK(%' AND info LIKE ?",
				"%"+lockName+"%").Scan(&n)
			if err != nil {
				t.Fatal(err)
			}
			return n > 0
		})
	}
	release = func() {
		t.Helper()
		if err := giveBack(ctx); err != nil {
			t.Fatal(err)
		}
	}
	return lockName, parked, release
}

// The sessions lists that parked and myWaitRunning read work while a session runs a statement whose text is not
// valid UTF-8 (the argument-escaping tests send such text on purpose, in parallel with the tests that park): here
// the parked statement itself is such a text.
func TestRealEngineMySQLParkingSurvivesStatementsThatAreNotUTF8(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isMySQL() {
			t.Skip("MySQL-protocol engines only")
		}
		ctx, cancel := context.WithCancel(ctxT(t))
		lockName, parked, release := myPark(t, e, db)
		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			cancel() // a test that fails before release must not wait for the parked statement
			_ = c.Close()
		}()
		var id int64
		if err := c.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := c.ExecContext(ctx, "DO GET_LOCK('"+lockName+"', 60) /* \xbf\\' */")
			done <- err
		}()
		parked()
		myWaitRunning(t, e, db, id, "GET_LOCK")
		release()
		if err := <-done; err != nil {
			t.Fatalf("the parked statement: %v", err)
		}
	})
}

func myRawArgs(args ...any) *[]any {
	b := genrt.AcquireArgsCap(len(args))
	*b = append(*b, args...)
	return b
}

// myQueue queues a hand-written exec statement on p.
func myQueue(p *myq.Pipeline, desc *genrt.QueryDescriptor, args ...any) *sqlgen.ExecFuture {
	return (*sqlgen.ExecFuture)((*genrt.Pipeline)(p.Runtime()).QueueExec(desc.StmtID, desc, genrt.RenderInput{},
		genrt.MakeVariantKey(desc.StmtID, 0, 0, 0), nil, myRawArgs(args...), nil))
}

// myQueueSleep queues DO SLEEP(secs).
func myQueueSleep(p *myq.Pipeline, secs int64) *sqlgen.ExecFuture {
	return myQueue(p, mySleepDesc, secs)
}

// --- turn counts ------------------------------------------------------------------------------------

// A pipeline workload: n guarded updates, a read, an If/Else and assertions, so that every kind of
// operation the wire path knows is represented.
type myWorkload struct {
	name   string
	seqMin int64 // fewest turns the sequential path can take: BEGIN + one per executed statement + COMMIT
	fn     func(ctx context.Context, q *myq.Queries) error
}

func myMixedN(n int) myWorkload {
	return myWorkload{fmt.Sprintf("%d guarded updates + read + If/Else + assertion", n), int64(n) + 5, func(
		ctx context.Context, q *myq.Queries,
	) error {
		return q.PipelineTx(ctx, nil, func(p *myq.Pipeline) error {
			for i := 0; i < n; i++ {
				p.AddScoreOne(1, int64(i%4)+1).AssertRows(1)
			}
			get := p.GetItem(1).AssertFound()
			p.If(get.Found(),
				func(p *myq.Pipeline) { p.AddScoreOne(-1, 1).AssertRows(1) }).Else(
				func(p *myq.Pipeline) { p.AddScoreOne(7, 3).AssertRows(1) })
			p.ItemsByIDs([]int64{1, 2, 3})
			return nil
		})
	}}
}

// The headline claim: a PipelineTx is ONE network round-trip on the single-round-trip path, however many
// operations it carries, versus BEGIN + one turn per statement + COMMIT on the sequential path.
func TestRealEngineMySQLWirePipelineTxIsOneRoundTrip(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isMySQL() {
			t.Skip("MySQL-protocol engines only")
		}
		dsn := e.dsn
		seedItems(t, db)
		ctx := ctxT(t)

		loads := []myWorkload{myMixedN(1), myMixedN(3), myMixedN(8), myMixedN(25), myForwardWorkload}
		type result struct{ firstSeen, warmed int64 }
		results := map[string][2]result{} // [sequential, wire]
		for wi, wire := range []bool{false, true} {
			// A fresh handle per path: the first run of each workload is "first-seen" (this connection never
			// saw the statement text), the second is "warmed".
			wdb, turns := myOpenCounted(t, dsn, wire, nil)
			q := myq.New(wdb)
			for _, w := range loads {
				var r result
				r.firstSeen = measure(t, wdb, turns, func() {
					if err := w.fn(ctx, q); err != nil {
						t.Fatalf("%s: %v", w.name, err)
					}
				})
				r.warmed = measure(t, wdb, turns, func() {
					if err := w.fn(ctx, q); err != nil {
						t.Fatalf("%s: %v", w.name, err)
					}
				})
				pair := results[w.name]
				pair[wi] = r
				results[w.name] = pair
			}
			st := q.CacheStats()
			if wire && (st.SequentialPipelines != 0 || st.WirePipelines != uint64(2*len(loads))) {
				t.Fatalf("wire stats: %+v", st)
			}
			if !wire && (st.WirePipelines != 0 || st.SequentialPipelines != uint64(2*len(loads))) {
				t.Fatalf("sequential stats: %+v", st)
			}
			q.Close()
		}
		for _, w := range loads {
			r := results[w.name]
			t.Logf("TURNS %-12s %-52s | wire first-seen=%d warmed=%d | sequential first-seen=%d warmed=%d (>= %d)",
				e.name, w.name, r[1].firstSeen, r[1].warmed, r[0].firstSeen, r[0].warmed, w.seqMin)
		}
		for _, w := range loads {
			r := results[w.name]
			if r[1].firstSeen != 1 || r[1].warmed != 1 {
				t.Errorf("%s: a PipelineTx must cost exactly one network turn (first-seen and warmed), got %d / %d",
					w.name, r[1].firstSeen, r[1].warmed)
			}
			if r[0].warmed < w.seqMin || r[0].firstSeen < w.seqMin {
				t.Errorf("%s: the sequential baseline should cost at least %d turns, got first-seen=%d warmed=%d",
					w.name, w.seqMin, r[0].firstSeen, r[0].warmed)
			}
		}
	})
}

// A turnCase is one pipeline workload whose cost in network turns is pinned. userTx cases run on a
// transaction the caller began (BEGIN is sent before the measurement window, COMMIT/ROLLBACK after it).
type myTurnCase struct {
	name    string
	userTx  bool
	wire    int64 // exact turns on the single-round-trip path
	seqMin  int64 // fewest turns on the sequential path (0: only reported)
	run     func(ctx context.Context, q *myq.Queries) error
	wantErr func(error) bool // nil: must succeed
	// undone is the number of Try blocks the pipeline rolls back, or of operations whose failed assertion it undoes
	// in a transaction the caller began: each costs MySQL, which cannot prepare ROLLBACK TO SAVEPOINT, one more turn.
	undone int64
}

// wireTurns is the exact number of turns c costs on the single-round-trip path of e.
func (c myTurnCase) wireTurns(e engine) int64 {
	if e.family == famMySQL {
		return c.wire + c.undone
	}
	return c.wire
}

func myIsAssertion(err error) bool {
	var ae *sqlgen.AssertionError
	return errors.As(err, &ae) && errors.Is(err, sqlgen.ErrAssertionFailed)
}

var myErrAbortStop = errors.New("turn-count abort")

func myTurnCases() []myTurnCase {
	failAssert := func(p *myq.Pipeline) {
		p.AddScoreOne(1, 1).AssertRows(1)
		p.AddScoreOne(1, 999).AssertRows(1) // no such row
		p.AddScoreOne(1, 2)                 // gated off
	}
	dupKey := func(p *myq.Pipeline) {
		p.AddScoreOne(1, 1).AssertRows(1)
		p.InsertItem(2, 1, "dup", 0, "x") // id 2 exists
		p.AddScoreOne(1, 3)
	}
	abort := func(p *myq.Pipeline) {
		p.AddScoreOne(1, 1)
		g := p.GetItem(1)
		p.If(g.Found(), func(p *myq.Pipeline) { p.Abort(myErrAbortStop) })
	}
	ok := func(p *myq.Pipeline) {
		get := p.GetItem(1)
		p.If(get.Found(), func(p *myq.Pipeline) { p.AddScoreOne(1, 2).AssertRows(1) })
	}
	ptx := func(build func(*myq.Pipeline)) func(context.Context, *myq.Queries) error {
		return func(ctx context.Context, q *myq.Queries) error {
			return q.PipelineTx(ctx, nil, func(p *myq.Pipeline) error { build(p); return nil })
		}
	}
	flush := func(build func(*myq.Pipeline)) func(context.Context, *myq.Queries) error {
		return func(ctx context.Context, q *myq.Queries) error {
			p := q.Pipeline(ctx)
			build(p)
			return p.Flush()
		}
	}
	isStop := func(err error) bool { return errors.Is(err, myErrAbortStop) }
	// Try blocks: one that commits, one rolled back by a failed assertion and one by an Abort, nested in one that
	// commits, then one that commits after them
	tries := func(p *myq.Pipeline) {
		p.Try(func(p *myq.Pipeline) { p.AddScoreOne(1, 1).AssertRows(1) }).Else(
			func(p *myq.Pipeline) { p.AddScoreOne(10, 1) })
		p.Try(func(p *myq.Pipeline) {
			p.Try(func(p *myq.Pipeline) {
				p.AddScoreOne(1, 2)
				p.AddScoreOne(1, 999).AssertRows(1) // no such row
			}).Else(func(p *myq.Pipeline) { p.AddScoreOne(100, 2) })
			b := p.Try(func(p *myq.Pipeline) { p.Abort(myErrAbortStop) })
			p.If(b.RolledBack(), func(p *myq.Pipeline) { p.AddScoreOne(1000, 3) })
		})
		p.Try(func(p *myq.Pipeline) { p.AddScoreOne(1, 3).AssertRows(1) })
	}
	return []myTurnCase{
		{name: "PipelineTx, Try blocks, two of them rolled back", wire: 1, seqMin: 4, run: ptx(tries), undone: 2},
		{name: "standalone Flush, Try blocks, two of them rolled back",
			wire: 1, seqMin: 4, run: flush(tries), undone: 2},
		{"PipelineTx", false, 1, 4, ptx(ok), nil, 0},
		{"standalone Flush", false, 1, 4, flush(ok), nil, 0},
		{"PipelineTx, failed assertion", false, 1, 0, ptx(failAssert), myIsAssertion, 0},
		{"PipelineTx, Abort in a taken branch", false, 1, 0, ptx(abort), isStop, 0},
		{"PipelineTx, duplicate key mid-batch", false, 2, 0, ptx(dupKey), duplicateKey, 0},
		{"standalone Flush, failed assertion", false, 1, 0, flush(failAssert), myIsAssertion, 0},
		{"standalone Flush, duplicate key mid-batch", false, 2, 0, flush(dupKey), duplicateKey, 0},
		// a transaction the caller began: one turn as well, but the failed assertion's operation is undone (one more
		// turn on MySQL) and a database error costs the recovery turn (SELECT @sqlgen_p)
		{"user-managed tx Flush", true, 1, 2, flush(ok), nil, 0},
		{"user-managed tx Flush, failed assertion", true, 1, 2, flush(failAssert), myIsAssertion, 1},
		{"user-managed tx Flush, Abort in a taken branch", true, 1, 2, flush(abort), isStop, 0},
		{"user-managed tx Flush, duplicate key mid-batch", true, 2, 2, flush(dupKey), duplicateKey, 0},
	}
}

// Failure and Flush variants of the pipelines have a fixed price too: a failed assertion or an Abort in a
// transaction of the pipeline's own is still one turn (it is not a server error: the batch rolls itself
// back and says which operation failed); a database error costs the batch plus ONE recovery turn
// (ROLLBACK; SELECT @sqlgen_p). In a transaction the caller began the same holds, except that the operation whose
// assertion failed is undone, which MySQL does in a turn of its own.
func TestRealEngineMySQLWireTurnCountsOfFlushAndFailurePaths(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isMySQL() {
			t.Skip("MySQL-protocol engines only")
		}
		dsn := e.dsn
		seedItems(t, db)
		ctx := ctxT(t)

		cost := map[string][2]int64{} // name -> [sequential, wire]
		for wi, wire := range []bool{false, true} {
			wdb, turns := myOpenCounted(t, dsn, wire, nil)
			q := myq.New(wdb)
			for _, c := range myTurnCases() {
				// run each case twice: the second run is "warmed" and must cost the same
				for round := 0; round < 2; round++ {
					myReseed(t, db)
					var tx *sql.Tx
					qq := q
					if c.userTx {
						var err error
						if tx, err = wdb.BeginTx(ctx, nil); err != nil { // BEGIN is outside the measurement window
							t.Fatal(err)
						}
						qq = q.WithTx(tx)
					}
					var runErr error
					n := measure(t, wdb, turns, func() { runErr = c.run(ctx, qq) })
					if tx != nil {
						_ = tx.Rollback()
					}
					if c.wantErr == nil && runErr != nil || c.wantErr != nil && (runErr == nil || !c.wantErr(runErr)) {
						t.Fatalf("%s (wire=%v): err = %v", c.name, wire, runErr)
					}
					if wire {
						if want := c.wireTurns(e); n != want {
							t.Errorf("%s: wire path cost %d turn(s) (round %d), want exactly %d",
								c.name, n, round, want)
						}
					} else if c.seqMin > 0 && n < c.seqMin {
						t.Errorf("%s (wire=%v): sequential path cost %d turn(s), want at least %d",
							c.name, wire, n, c.seqMin)
					}
					r := cost[c.name]
					r[wi] = n
					cost[c.name] = r
				}
			}
			st := q.CacheStats()
			if wire && st.SequentialPipelines != 0 {
				t.Errorf("a pipeline ran sequentially on the mysqlwire pool: %+v", st)
			}
			if !wire && st.WirePipelines != 0 {
				t.Errorf("sequential baseline used the wire path: %+v", st)
			}
			q.Close()
		}
		for _, c := range myTurnCases() {
			r := cost[c.name]
			t.Logf("TURNS %-12s %-52s | wire=%d | sequential=%d", e.name, c.name, r[1], r[0])
		}
	})
}

// A COMMIT of the caller's own transaction after the pipeline is a turn of its own (it is not part of the
// pipeline), and a connection that served a failed pipeline serves the next one in one turn again.
func TestRealEngineMySQLWireConnectionStaysOneTurnAfterFailures(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isMySQL() {
			t.Skip("MySQL-protocol engines only")
		}
		seedItems(t, db)
		ctx := ctxT(t)
		wdb, turns := myOpenCounted(t, e.dsn, true, nil)
		q := myq.New(wdb)
		defer q.Close()
		id := myConnID(t, wdb)
		good := myMixedN(3)
		for i, c := range myTurnCases() {
			if c.userTx {
				continue
			}
			_ = c.run(ctx, q)
			if n := measure(t, wdb, turns, func() {
				if err := good.fn(ctx, q); err != nil {
					t.Fatalf("after %q: %v", c.name, err)
				}
			}); n != 1 {
				t.Fatalf("after case %d (%s) the next pipeline cost %d turns, want 1", i, c.name, n)
			}
			if got := myConnID(t, wdb); got != id {
				t.Fatalf("after %q the connection was replaced (%d -> %d)", c.name, id, got)
			}
		}
		tx, err := wdb.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		p := q.WithTx(tx).Pipeline(ctx)
		p.AddScoreOne(1, 1).AssertRows(1)
		if err := p.Flush(); err != nil {
			t.Fatal(err)
		}
		commit := measure(t, wdb, turns, func() {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		})
		t.Logf("TURNS %-12s the caller's own COMMIT after a pipeline in a user-managed tx = %d turn(s)", e.name, commit)
		if commit != 1 {
			t.Fatalf("COMMIT cost %d turns", commit)
		}
	})
}

// myTxTurnCase is a pipeline in a transaction, BEGIN and COMMIT included in what is measured: the transaction is
// sqlgen's (InTx, sqlgen.DB.InTx) or the caller's (WithTx). want is the exact number of turns on the mysqlwire pool,
// what pgxwire takes for the same work: BEGIN, one turn per flush, one per statement outside a pipeline, COMMIT.
type myTxTurnCase struct {
	name string
	want int64
	run  myTxRun
}

// myTxRun runs a workload on the pool wdb, through myq (q) or the handle API (d).
type myTxRun = func(ctx context.Context, wdb *sql.DB, q *myq.Queries, d *sqlgen.DB) error

func myTxTurnCases() []myTxTurnCase {
	twoOps := func(p *myq.Pipeline) {
		p.AddScoreOne(1, 1).AssertRows(1)
		p.AddScoreOne(1, 2)
	}
	fiveOps := func(p *myq.Pipeline) {
		for i := int64(1); i <= 4; i++ {
			p.AddScoreOne(1, i).AssertRows(1)
		}
		p.GetItem(1).AssertFound()
	}
	withTx := func(build func(p *myq.Pipeline)) myTxRun {
		return func(ctx context.Context, wdb *sql.DB, q *myq.Queries, _ *sqlgen.DB) error {
			tx, err := wdb.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			p := q.WithTx(tx).Pipeline(ctx)
			build(p)
			if err := p.Flush(); err != nil {
				_ = tx.Rollback()
				return err
			}
			return tx.Commit()
		}
	}
	errStop := errors.New("never taken")
	run := func(build func(p *myq.Pipeline)) func(p *sqlgen.Pipeline) {
		return func(p *sqlgen.Pipeline) { build(myq.WrapPipeline(p)) }
	}
	return []myTxTurnCase{
		{"InTx{flush of 2 operations}", 3, func(ctx context.Context, _ *sql.DB, q *myq.Queries, _ *sqlgen.DB) error {
			return q.InTx(ctx, nil, func(q *myq.Queries) error {
				p := q.Pipeline(ctx)
				twoOps(p)
				return p.Flush()
			})
		}},
		{"InTx{flush of a read; flush with an If-guarded Abort; assertion}", 4, func(
			ctx context.Context, _ *sql.DB, q *myq.Queries, _ *sqlgen.DB,
		) error {
			return q.InTx(ctx, nil, func(q *myq.Queries) error {
				p := q.Pipeline(ctx)
				p.GetItem(1).AssertFound()
				if err := p.Flush(); err != nil {
					return err
				}
				p = q.Pipeline(ctx)
				g := p.GetItem(999)
				p.If(g.Found(), func(p *myq.Pipeline) { p.Abort(errStop) })
				p.AddScoreOne(1, 1).AssertRows(1)
				return p.Flush()
			})
		}},
		{"WithTx pipeline of 2 operations", 3, withTx(twoOps)},
		{"WithTx pipeline of 5 operations", 3, withTx(fiveOps)},
		{"InTx{PipelineTx}", 3, func(ctx context.Context, _ *sql.DB, q *myq.Queries, _ *sqlgen.DB) error {
			return q.InTx(ctx, nil, func(q *myq.Queries) error {
				return q.PipelineTx(ctx, nil, func(p *myq.Pipeline) error { twoOps(p); return nil })
			})
		}},
		{"sqlgen.DB InTx{Run}", 3, func(ctx context.Context, _ *sql.DB, _ *myq.Queries, d *sqlgen.DB) error {
			return d.InTx(ctx, func(tx *sqlgen.Tx) error { return tx.Run(ctx, run(fiveOps)) })
		}},
		{"sqlgen.DB InTx{nested InTx{Run}}", 3, func(
			ctx context.Context, _ *sql.DB, _ *myq.Queries, d *sqlgen.DB,
		) error {
			return d.InTx(ctx, func(tx *sqlgen.Tx) error {
				return tx.InTx(ctx, func(tx *sqlgen.Tx) error { return tx.Run(ctx, run(twoOps)) })
			})
		}},
		{"sqlgen.DB InTx{Run; nested InTx{Run}; Run}", 5, func(
			ctx context.Context, _ *sql.DB, _ *myq.Queries, d *sqlgen.DB,
		) error {
			return d.InTx(ctx, func(tx *sqlgen.Tx) error {
				if err := tx.Run(ctx, run(twoOps)); err != nil {
					return err
				}
				if err := tx.InTx(ctx, func(tx *sqlgen.Tx) error { return tx.Run(ctx, run(twoOps)) }); err != nil {
					return err
				}
				return tx.Run(ctx, run(fiveOps))
			})
		}},
	}
}

// A pipeline in a transaction is one turn on the mysqlwire pool, whoever began the transaction: sqlgen's InTx and
// Tx.Run, a nested transaction (its savepoint travels with the batch), a PipelineTx nested in InTx, and a
// transaction of the caller's. The plain driver's pool, the sequential baseline, takes a turn per statement.
func TestRealEngineMySQLWireTransactionTurns(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isMySQL() {
			t.Skip("MySQL-protocol engines only")
		}
		seedItems(t, db)
		ctx := ctxT(t)
		cost := map[string][2]int64{} // name -> [sequential, wire] (warmed)
		for wi, wire := range []bool{false, true} {
			wdb, turns := myOpenCounted(t, e.dsn, wire, nil)
			q := myq.New(wdb)
			d := sqlgen.Open(wdb)
			for _, c := range myTxTurnCases() {
				myReseed(t, db)
				var first, warmed int64
				for round := 0; round < 2; round++ {
					var err error
					n := measure(t, wdb, turns, func() { err = c.run(ctx, wdb, q, d) })
					if err != nil {
						t.Fatalf("%s (wire=%v): %v", c.name, wire, err)
					}
					first, warmed = warmed, n
				}
				r := cost[c.name]
				r[wi] = warmed
				cost[c.name] = r
				if wire && warmed != c.want {
					t.Errorf("%s: %d turns (first-seen %d), want %d", c.name, warmed, first, c.want)
				}
				if !wire && warmed <= c.want {
					t.Errorf("%s: the sequential baseline took %d turns, no more than the wire path's %d",
						c.name, warmed, c.want)
				}
			}
			for _, st := range []sqlgen.CacheStats{q.CacheStats(), d.CacheStats()} {
				if wire && st.SequentialPipelines != 0 {
					t.Errorf("a pipeline in a transaction ran sequentially on the mysqlwire pool: %+v", st)
				}
			}
			q.Close()
			_ = d.Close()
		}
		for _, c := range myTxTurnCases() {
			t.Logf("TURNS %-12s %-52s | wire=%d | sequential=%d", e.name, c.name, cost[c.name][1], cost[c.name][0])
		}
	})
}

// mysqlwire.OpenDB keeps wire.DefaultMaxIdleConns connections idle (database/sql would keep 2): as many concurrent
// callers as that run on the connections they warmed, one turn per pipeline, and none is closed and opened again
// (a handshake and the session read of its first batch: 2 more turns on MySQL 8.4).
func TestRealEngineMySQLOpenDBKeepsConnectionsWarm(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isMySQL() {
			t.Skip("MySQL-protocol engines only")
		}
		seedItems(t, db)
		ctx := ctxT(t)
		cfg, turns := myCountedConfig(t, e.dsn)
		wdb, err := mysqlwire.OpenDB(cfg.FormatDSN())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wdb.Close() })
		// More than database/sql's 2, and no more than DefaultMaxIdleConns keeps; bounded so that a machine with many
		// CPUs does not exhaust the shared engine's connections (MySQL's max_connections is 151).
		workers := min(wire.DefaultMaxIdleConns(), 8)
		myWarmPipeline(t, wdb, workers)
		if st := wdb.Stats(); st.Idle != workers || st.MaxIdleClosed != 0 {
			t.Fatalf("after warming %d connections: %d idle, %d closed", workers, st.Idle, st.MaxIdleClosed)
		}
		q := myq.New(wdb)
		defer q.Close()
		const rounds = 5
		before := turns.Load()
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() {
				for range rounds {
					err := q.PipelineTx(ctx, nil, func(p *myq.Pipeline) error {
						p.GetItem(1).AssertFound()
						return nil
					})
					if err != nil {
						t.Error(err)
					}
				}
			})
		}
		wg.Wait()
		if n, want := turns.Load()-before, int64(workers*rounds); n != want {
			t.Errorf("%d workers x %d PipelineTx: %d turns, want %d", workers, rounds, n, want)
		}
		if st := wdb.Stats(); st.OpenConnections != workers || st.MaxIdleClosed != 0 {
			t.Errorf("%d connections open, %d closed; want %d, 0", st.OpenConnections, st.MaxIdleClosed, workers)
		}
		if st := q.CacheStats(); st.WirePipelines != uint64(workers*rounds) {
			t.Errorf("%d of %d pipelines on the wire: %+v", st.WirePipelines, workers*rounds, st)
		}
	})
}
