package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"iter"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/CAFxX/sqlgen"
)

// ---- engine-agnostic view of the two generated packages (pgq: $N, myq: ?) ----

type item struct {
	ID, OrgID int64
	Name      string
	Score     int64
	Status    string
}

type orgStat struct{ OrgID, N, Total int64 }

type searchArgs struct {
	MinScore   int64
	OrgID      *int64
	Statuses   []string
	NamePrefix *string
}

type api interface {
	Insert(ctx context.Context, rows []item) error
	InsertStream(ctx context.Context, rows iter.Seq[item]) error
	InsertInTx(ctx context.Context, rows []item) (insertErr, txErr error)
	Get(ctx context.Context, id int64) (item, error)
	ByIDs(ctx context.Context, ids []int64) ([]item, error)
	EachByIDs(ctx context.Context, ids []int64, fn func(item) bool) error
	Search(ctx context.Context, s searchArgs) ([]item, error)
	ReadInTx(ctx context.Context, s searchArgs, ids []int64) (found, byID []item, err error)
	Page(ctx context.Context, orgID int64, scoreDesc, idDesc bool, limit int64) ([]item, error)
	AddScore(ctx context.Context, orgID, delta int64, ids []int64) (int64, error)
	Delete(ctx context.Context, ids []int64) (int64, error)
	Transfer(ctx context.Context, first, second, amount int64, pol sqlgen.TxRetryPolicy) error
	PipelineTransfer(ctx context.Context, from, to, amount int64, pol sqlgen.TxRetryPolicy) error
	OrgStats(ctx context.Context, minItems int64, status string) ([]orgStat, error)
	CacheStats() sqlgen.CacheStats
	Close() error
}

func newAPI(e engine, db *sql.DB, opts ...sqlgen.CacheOption) api {
	if e.isPG() {
		return newPgqAPI(db, opts...)
	}
	return newMyqAPI(db, opts...)
}

// ---- fixtures ----

const itemsDDL = `CREATE TABLE sg_items (
	id     BIGINT PRIMARY KEY,
	org_id BIGINT NOT NULL,
	name   VARCHAR(64) NOT NULL,
	score  BIGINT NOT NULL,
	status VARCHAR(16) NOT NULL
)`

const itemsIndexDDL = "CREATE INDEX sg_items_org_score ON sg_items (org_id, score, id)"

func setupItems(t *testing.T, db *sql.DB) {
	t.Helper()
	mustExec(t, db, "DROP TABLE IF EXISTS sg_items")
	mustExec(t, db, itemsDDL)
	mustExec(t, db, itemsIndexDDL)
	t.Cleanup(func() { _, _ = db.Exec("DROP TABLE IF EXISTS sg_items") })
}

var statuses = []string{"new", "active", "closed"}

// genItems builds n deterministic items with ids first..first+n-1, many score ties and 7 orgs.
func genItems(first, n int64) []item {
	out := make([]item, n)
	for i := range out {
		id := first + int64(i)
		out[i] = item{ID: id, OrgID: id%7 + 1, Name: fmt.Sprintf("item-%06d", id), Score: (id * 37) % 101, Status: statuses[id%3]}
	}
	return out
}

func shuffled(rows []item, seed uint64) []item {
	out := slices.Clone(rows)
	r := rand.New(rand.NewPCG(seed, seed+1))
	r.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out
}

func ids(rows []item) []int64 {
	out := make([]int64, len(rows))
	for i, r := range rows {
		out[i] = r.ID
	}
	return out
}

// resetItems puts sg_items back to the rows every case starts from.
func resetItems(t *testing.T, db *sql.DB) {
	t.Helper()
	mustExec(t, db, "DELETE FROM sg_items")
	mustExec(t, db, "INSERT INTO sg_items VALUES (1,1,'a',10,'new'),(2,1,'b',60,'new'),(3,1,'c',20,'new')")
}

// duplicateKey reports whether err is an engine's refusal of a duplicate key.
func duplicateKey(err error) bool {
	var st interface{ SQLState() string }
	return errors.As(err, &st) && st.SQLState() == "23505" || myErrNum(err) == 1062
}

func ctxT(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func countRows(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	var n int64
	if err := db.QueryRow("SELECT COUNT(*) FROM sg_items").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func sameItems(t *testing.T, what string, got, want []item) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: got %d rows, want %d", what, len(got), len(want))
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s: row %d: got %+v, want %+v", what, i, got[i], want[i])
		}
	}
}

// ---- tests ----

// The suite's pools are what SQLGEN_PG_POOL says: on pgxwire pools a hot statement of a sequential call is
// prepared in-band, under its sqlgen_ name (but on CockroachDB, where pgxwire prepares nothing), and on pgx's stdlib
// driver pgx prepares it under its own.
func TestRealEngineSequentialCallsOnThePoolsKind(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if !e.isPG() {
			t.Skip("PostgreSQL-protocol engines only")
		}
		setupItems(t, db)
		resetItems(t, db)
		ctx := ctxT(t)
		db.SetMaxOpenConns(1)
		a := newAPI(e, db)
		defer a.Close()
		for range 3 {
			if it, err := a.Get(ctx, 2); err != nil || it.Score != 60 {
				t.Fatalf("Get: %+v %v", it, err)
			}
		}
		var inband int
		const held = `SELECT count(*) FROM pg_prepared_statements WHERE name LIKE 'sqlgen\_%'`
		if err := db.QueryRowContext(ctx, held, pgx.QueryExecModeSimpleProtocol).Scan(&inband); err != nil {
			t.Fatal(err)
		}
		if want := map[bool]int{true: 1, false: 0}[pgxwirePools && e.name != "cockroach"]; inband != want {
			t.Fatalf("pgxwire pools %v: %d statements prepared in-band", pgxwirePools, inband)
		}
	})
}

// Wire-limit-aware chunking, presorted (deadlock-free) multi-row inserts and bulk lookups must work
// against real servers, whose parameter limits and parsers are the thing the chunk maths protects.
func TestRealEngineBatchInsertAndLookup(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupItems(t, db)
		ctx := ctxT(t)
		a := newAPI(e, db)
		defer a.Close()

		all := genItems(1, 30000)
		in := shuffled(all, 1)
		before := slices.Clone(in)
		if err := a.Insert(ctx, in); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		if !slices.Equal(in, before) {
			t.Fatal("Insert mutated the caller's slice")
		}
		if n := countRows(t, db); n != 30000 {
			t.Fatalf("rows = %d, want 30000", n)
		}

		// ItemsByIDs has an ORDER BY, so it is not decomposable (DOCS section 3.2): a lookup larger than one
		// statement may carry fails before anything is sent, one that fits is a single statement. (Chunked
		// lookups of decomposable statements are covered by the differential suites, TestFuzzBatchChunking.)
		if _, err := a.ByIDs(ctx, ids(all)); !errors.Is(err, sqlgen.ErrCollectionTooLarge) {
			t.Fatalf("ByIDs(30000 ids) = %v, want ErrCollectionTooLarge", err)
		}
		fits := all[:16384] // the default WithMaxBatchParams budget
		got, err := a.ByIDs(ctx, ids(shuffled(fits, 2)))
		if err != nil {
			t.Fatalf("ByIDs: %v", err)
		}
		sameItems(t, "ByIDs", got, fits)

		// Streaming ingestion in O(1) memory.
		more := genItems(30001, 5000)
		if err := a.InsertStream(ctx, slices.Values(shuffled(more, 3))); err != nil {
			t.Fatalf("InsertStream: %v", err)
		}
		if n := countRows(t, db); n != 35000 {
			t.Fatalf("rows after stream = %d, want 35000", n)
		}
		one, err := a.Get(ctx, 34999)
		if err != nil || one != more[4998] {
			t.Fatalf("Get(34999) = %+v, %v", one, err)
		}
		if _, err := a.Get(ctx, 999999); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("Get(missing) err = %v, want sql.ErrNoRows", err)
		}
	})
}

func TestRealEngineSearchFlagCombinations(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupItems(t, db)
		ctx := ctxT(t)
		a := newAPI(e, db)
		defer a.Close()
		all := genItems(1, 600)
		if err := a.Insert(ctx, shuffled(all, 4)); err != nil {
			t.Fatal(err)
		}
		org := int64(3)
		prefix := "item-0001"
		for mask := 0; mask < 8; mask++ {
			for _, minScore := range []int64{0, 50, 101} {
				s := searchArgs{MinScore: minScore}
				if mask&1 != 0 {
					s.OrgID = &org
				}
				if mask&2 != 0 {
					s.Statuses = []string{"new", "closed"}
				}
				if mask&4 != 0 {
					s.NamePrefix = &prefix
				}
				var want []item
				for _, r := range all {
					if r.Score < minScore ||
						(s.OrgID != nil && r.OrgID != *s.OrgID) ||
						(s.Statuses != nil && !slices.Contains(s.Statuses, r.Status)) ||
						(s.NamePrefix != nil && !strings.HasPrefix(r.Name, *s.NamePrefix)) {
						continue
					}
					want = append(want, r)
				}
				got, err := a.Search(ctx, s)
				if err != nil {
					t.Fatalf("mask=%03b min=%d: %v", mask, minScore, err)
				}
				sameItems(t, fmt.Sprintf("mask=%03b min=%d", mask, minScore), got, want)
			}
		}
	})
}

// Keyset pagination must reproduce the full ORDER BY exactly, on duplicate-heavy data, for every
// sort-direction combination and page size, on every engine's own comparison semantics.
func TestRealEngineKeysetPagination(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupItems(t, db)
		ctx := ctxT(t)
		a := newAPI(e, db)
		defer a.Close()
		all := genItems(1, 1400)
		if err := a.Insert(ctx, shuffled(all, 5)); err != nil {
			t.Fatal(err)
		}
		const org = 4
		for _, scoreDesc := range []bool{false, true} {
			for _, idDesc := range []bool{false, true} {
				var want []item
				for _, r := range all {
					if r.OrgID == org {
						want = append(want, r)
					}
				}
				slices.SortFunc(want, func(x, y item) int {
					if x.Score != y.Score {
						if scoreDesc {
							return int(y.Score - x.Score)
						}
						return int(x.Score - y.Score)
					}
					if idDesc {
						return int(y.ID - x.ID)
					}
					return int(x.ID - y.ID)
				})
				for _, limit := range []int64{1, 7, 50, 1000} {
					got, err := a.Page(ctx, org, scoreDesc, idDesc, limit)
					if err != nil {
						t.Fatalf("scoreDesc=%v idDesc=%v limit=%d: %v", scoreDesc, idDesc, limit, err)
					}
					sameItems(t, fmt.Sprintf("scoreDesc=%v idDesc=%v limit=%d", scoreDesc, idDesc, limit), got, want)
				}
			}
		}
	})
}

func TestRealEngineComposedSubqueryAndAggregates(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupItems(t, db)
		ctx := ctxT(t)
		a := newAPI(e, db)
		defer a.Close()
		all := genItems(1, 500)
		// Make org 7 small so the TopOrgs filter is meaningful.
		for i := range all {
			if all[i].OrgID == 7 && all[i].ID > 100 {
				all[i].OrgID = 1
			}
		}
		if err := a.Insert(ctx, all); err != nil {
			t.Fatal(err)
		}
		const minItems = 30
		counts := map[int64]int64{}
		for _, r := range all {
			counts[r.OrgID]++
		}
		want := map[int64]orgStat{}
		for _, r := range all {
			if counts[r.OrgID] >= minItems && r.Status == "active" {
				s := want[r.OrgID]
				s.OrgID, s.N, s.Total = r.OrgID, s.N+1, s.Total+r.Score
				want[r.OrgID] = s
			}
		}
		got, err := a.OrgStats(ctx, minItems, "active")
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(want) || len(got) == 0 {
			t.Fatalf("got %d orgs, want %d (%v)", len(got), len(want), got)
		}
		for _, g := range got {
			if g != want[g.OrgID] {
				t.Fatalf("org %d: got %+v, want %+v", g.OrgID, g, want[g.OrgID])
			}
		}
	})
}

func TestRealEngineUpdateAndDelete(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupItems(t, db)
		ctx := ctxT(t)
		a := newAPI(e, db)
		defer a.Close()
		all := genItems(1, 200)
		if err := a.Insert(ctx, all); err != nil {
			t.Fatal(err)
		}
		pick := []int64{150, 3, 77, 8, 120, 15} // unsorted on purpose; org filter excludes some
		var wantTouched int64
		for _, id := range pick {
			if all[id-1].OrgID == 2 {
				wantTouched++
			}
		}
		n, err := a.AddScore(ctx, 2, 1000, pick)
		if err != nil || n != wantTouched {
			t.Fatalf("AddScore affected %d (%v), want %d", n, err, wantTouched)
		}
		for _, id := range pick {
			r, _ := a.Get(ctx, id)
			wantScore := all[id-1].Score
			if all[id-1].OrgID == 2 {
				wantScore += 1000
			}
			if r.Score != wantScore {
				t.Fatalf("id %d score = %d, want %d", id, r.Score, wantScore)
			}
		}
		n, err = a.Delete(ctx, pick)
		if err != nil || n != int64(len(pick)) {
			t.Fatalf("Delete affected %d (%v), want %d", n, err, len(pick))
		}
		if c := countRows(t, db); c != 200-int64(len(pick)) {
			t.Fatalf("rows = %d", c)
		}
	})
}

// Concurrent transfers that lock rows in opposite orders provoke genuine deadlocks (InnoDB, PostgreSQL)
// or serialization restarts (CockroachDB). With the retry policy money must be conserved and no
// transfer may fail.
func TestRealEngineContendedTransfersConserveMoney(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupItems(t, db)
		ctx := ctxT(t)
		if e.family == famPostgres {
			fastDeadlocks(t, db)
			db = e.open(t) // sessions pick the setting up when they start
		}
		a := newAPI(e, db)
		defer a.Close()
		const accounts, start = 6, 1000
		rows := make([]item, accounts)
		for i := range rows {
			rows[i] = item{ID: int64(i + 1), OrgID: 1, Name: fmt.Sprintf("acct-%d", i), Score: start, Status: "active"}
		}
		if err := a.Insert(ctx, rows); err != nil {
			t.Fatal(err)
		}
		pol := sqlgen.TxRetryPolicy{MaxRetries: 200, BaseDelay: time.Millisecond, MaxDelay: 20 * time.Millisecond}
		workers, perWorker := 12, 40
		if e.family == famCockroach {
			workers, perWorker = 4, 15 // optimistic restarts under this much contention are slow; keep CI fast
		}
		var failures, pipeFailures atomic.Int64
		var wg sync.WaitGroup
		for g := 0; g < workers; g++ {
			wg.Add(1)
			go func(seed uint64) {
				defer wg.Done()
				r := rand.New(rand.NewPCG(seed, seed*7+1))
				for i := 0; i < perWorker; i++ {
					from, to := int64(r.IntN(accounts)+1), int64(r.IntN(accounts)+1)
					if from == to {
						continue
					}
					amt := int64(r.IntN(5) + 1)
					if i%4 == 3 {
						if err := a.PipelineTransfer(ctx, from, to, amt, pol); err != nil {
							pipeFailures.Add(1)
							t.Errorf("PipelineTransfer %d->%d: %v", from, to, err)
						}
						continue
					}
					// Debit first, credit second: opposing lock order across goroutines.
					if err := a.Transfer(ctx, from, to, amt, pol); err != nil {
						failures.Add(1)
						t.Errorf("Transfer %d->%d: %v", from, to, err)
					}
				}
			}(uint64(g + 1))
		}
		wg.Wait()
		var sum int64
		if err := db.QueryRow("SELECT SUM(score) FROM sg_items").Scan(&sum); err != nil {
			t.Fatal(err)
		}
		if sum != accounts*start {
			t.Fatalf("money not conserved: sum = %d, want %d (failed transfers: %d, pipeline: %d)", sum, accounts*start, failures.Load(), pipeFailures.Load())
		}
	})
}

// Streaming iterators abandoned early, transactions and cache promotion must never strand the only
// connection of a pool limited to one (a leaked rows/stmt/tx handle shows up as a hang).
func TestRealEngineSingleConnectionPoolNoLeaks(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupItems(t, db)
		db.SetMaxOpenConns(1)
		ctx := ctxT(t)
		a := newAPI(e, db, sqlgen.WithMaxPreparedStmts(64))
		defer a.Close()
		all := genItems(1, 300)
		if err := a.Insert(ctx, all); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 5; i++ {
			n := 0
			if err := a.EachByIDs(ctx, ids(all), func(item) bool { n++; return n < 3 }); err != nil {
				t.Fatalf("EachByIDs: %v", err)
			}
			if _, err := a.Get(ctx, 1); err != nil {
				t.Fatalf("Get after early break #%d: %v", i, err)
			}
		}
		if err := a.Transfer(ctx, 1, 2, 5, sqlgen.DefaultRetryPolicy()); err != nil {
			t.Fatalf("Transfer: %v", err)
		}
		if err := a.PipelineTransfer(ctx, 2, 1, 5, sqlgen.DefaultRetryPolicy()); err != nil {
			t.Fatalf("PipelineTransfer: %v", err)
		}
		if _, err := a.Get(ctx, 2); err != nil {
			t.Fatalf("Get after tx: %v", err)
		}
	})
}

// A hot statement must be promoted to a server-side prepared statement and keep returning correct
// results through it; Close must release every prepared statement.
func TestRealEnginePreparedStatementPromotion(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupItems(t, db)
		ctx := ctxT(t)
		a := newAPI(e, db, sqlgen.WithMaxPreparedStmts(64))
		all := genItems(1, 100)
		if err := a.Insert(ctx, all); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 200; i++ {
			id := int64(i%100 + 1)
			r, err := a.Get(ctx, id)
			if err != nil || r != all[id-1] {
				t.Fatalf("Get(%d) = %+v, %v", id, r, err)
			}
		}
		st := a.CacheStats()
		if st.Promotions == 0 || st.PreparedHits == 0 {
			t.Fatalf("hot statement never reached Tier 2: %+v", st)
		}
		if err := a.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// On a pool with a limit a transaction never waits for a prepare. The other connection of the two is held
		// here, so a prepare can only get the transaction's once that ends: one made inside it would never return.
		// Its statements are prepared in the background instead, and later transactions are served prepared.
		db.SetMaxOpenConns(2)
		held, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer held.Close()
		b := newAPI(e, db)
		defer b.Close()
		deadlock, cancel := context.WithTimeout(ctx, 30*time.Second) // only reached on a deadlock
		defer cancel()
		// A prepare takes the connection before the next transaction can, so a few turns suffice; the bound
		// leaves room for a slow machine and ends the test at once if no prepare ever succeeds.
		for turns := 0; b.CacheStats().PreparedHits == 0; turns++ {
			if turns == 200 {
				t.Fatalf("no statement of a transaction was served prepared: %+v", b.CacheStats())
			}
			if _, _, err := b.ReadInTx(deadlock, searchArgs{}, []int64{1}); err != nil {
				t.Fatalf("transaction %d with no free connection: %v (%+v)", turns, err, b.CacheStats())
			}
		}
	})
}

// With a prepared-statement cache far smaller than the working set, statements are promoted, demoted
// and closed continuously while concurrent callers (autocommit and transactions, which pin statements
// for their whole lifetime) use them. Any premature close surfaces as "statement is closed", a wrong
// row set, or a leaked server-side handle; every result is checked against a Go oracle.
//
//sqlgen:serial it compares MySQL's server-wide Prepared_stmt_count before and after
func TestRealEnginePreparedStatementChurnUnderConcurrency(t *testing.T) {
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupItems(t, db)
		db.SetMaxOpenConns(24)
		ctx := ctxT(t)
		awaitEndedSessions(t, e, db)
		baseline := serverPreparedStmts(t, e, db)
		a := newAPI(e, db, sqlgen.WithMaxPreparedStmts(16), sqlgen.WithMaxSQLVariants(32))
		all := genItems(1, 400)
		if err := a.Insert(ctx, all); err != nil {
			t.Fatal(err)
		}
		prefix := "item-0000"
		search := func(r *rand.Rand) (searchArgs, []item) {
			s := searchArgs{MinScore: int64(r.IntN(3) * 40)}
			if r.IntN(2) == 0 {
				org := int64(r.IntN(7) + 1)
				s.OrgID = &org
			}
			if r.IntN(2) == 0 {
				s.Statuses = slices.Clone(statuses[:1+r.IntN(3)])
			}
			if r.IntN(2) == 0 {
				s.NamePrefix = &prefix
			}
			var want []item
			for _, it := range all {
				if it.Score < s.MinScore || (s.OrgID != nil && it.OrgID != *s.OrgID) ||
					(s.Statuses != nil && !slices.Contains(s.Statuses, it.Status)) ||
					(s.NamePrefix != nil && !strings.HasPrefix(it.Name, *s.NamePrefix)) {
					continue
				}
				want = append(want, it)
			}
			return s, want
		}
		var wg sync.WaitGroup
		for g := 0; g < 16; g++ {
			wg.Add(1)
			go func(seed uint64) {
				defer wg.Done()
				r := rand.New(rand.NewPCG(seed, seed+99))
				for i := 0; i < 150; i++ {
					s, want := search(r)
					n := 1 + r.IntN(40) // 40 distinct slice shapes
					idl := make([]int64, n)
					for j := range idl {
						idl[j] = int64(r.IntN(400) + 1)
					}
					slices.Sort(idl)
					idl = slices.Compact(idl)
					var got, byID []item
					var err error
					if i%2 == 0 {
						got, byID, err = a.ReadInTx(ctx, s, idl)
					} else {
						if got, err = a.Search(ctx, s); err == nil {
							byID, err = a.ByIDs(ctx, idl)
						}
					}
					if err != nil {
						t.Errorf("read failed: %v", err)
						return
					}
					if !slices.Equal(got, want) {
						t.Errorf("search result mismatch: got %d rows, want %d (%+v)", len(got), len(want), s)
						return
					}
					if len(byID) != len(idl) {
						t.Errorf("ByIDs returned %d rows for %d ids", len(byID), len(idl))
						return
					}
				}
			}(uint64(g + 1))
		}
		wg.Wait()
		st := a.CacheStats()
		if st.Promotions == 0 || st.Demotions == 0 {
			t.Fatalf("cache did not churn (promotions=%d demotions=%d); the test is not exercising demotion", st.Promotions, st.Demotions)
		}
		if err := a.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		// After the cache is closed no handle may remain: the pool must be able to shut down cleanly and
		// every connection must be returned.
		if in := db.Stats().InUse; in != 0 {
			t.Fatalf("%d connections still in use after Close", in)
		}
		// database/sql closes driver statements lazily (when each pooled connection is next released),
		// so allow the count to settle; a genuine leak never converges.
		var after int64
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
			if after = serverPreparedStmts(t, e, db); after == baseline || time.Now().After(deadline) {
				break
			}
		}
		if after != baseline {
			t.Fatalf("server-side prepared statements leaked: %d before, %d still open 30s after Close", baseline, after)
		}
	})
}

// awaitEndedSessions waits, where serverPreparedStmts counts, until the server holds no session on another
// test's database: tests that ran before this serial one (go test -count) have closed their pools, but the
// server ends those sessions, and frees their statements, in its own time.
func awaitEndedSessions(t *testing.T, e engine, db *sql.DB) {
	t.Helper()
	if !e.isMySQL() {
		return
	}
	pattern := fmt.Sprintf(`sgt\_%d\_%%`, os.Getpid()) // the databases of this run (internal/testdb)
	var n int
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(10 * time.Millisecond) {
		if err := db.QueryRow("SELECT COUNT(*) FROM "+e.processlist()+" WHERE db LIKE ? AND db <> DATABASE()", pattern).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d sessions of earlier tests are still connected", n)
		}
	}
}

// serverPreparedStmts returns the server-wide count of open prepared statements where the engine
// exposes one (MySQL/MariaDB: the Prepared_stmt_count status variable); -1 elsewhere (PostgreSQL-protocol
// prepared statements are per session, and TiDB has no such status variable).
func serverPreparedStmts(t *testing.T, e engine, db *sql.DB) int64 {
	t.Helper()
	if !e.isMySQL() {
		return -1
	}
	var name string
	var n int64
	if err := db.QueryRow("SHOW GLOBAL STATUS LIKE 'Prepared_stmt_count'").Scan(&name, &n); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return -1
		}
		t.Fatal(err)
	}
	return n
}
