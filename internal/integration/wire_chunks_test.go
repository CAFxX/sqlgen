package integration

// A collection statement that does not fit one statement (the parameter limit) runs as several chunks. On a
// wire pool the chunks of one call travel together: BEGIN, every chunk and COMMIT in one network turn
// (genrt.MaxChunksPerRoundTrip chunks at most per turn, then bounded groups in one transaction). These tests
// count the real turns, and compare a wire pool with a sequential one on results, on the rows left behind by a
// failure at the Nth chunk, and on the error.

import (
	"database/sql"
	"fmt"
	"math/rand/v2"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
)

// openChunkPool opens a counting pool on e's database: wire selects the single-round-trip driver, otherwise the
// plain driver (the sequential baseline).
func openChunkPool(t testing.TB, e engine, wire bool) (*sql.DB, *atomic.Int64) {
	t.Helper()
	if e.isPG() {
		return countingDB(t, e.dsn, wire)
	}
	return myOpenCounted(t, e.dsn, wire, nil)
}

// chunkTurns is the turns of a chunked exec on a wire pool: chunks within one batch, or BEGIN, one turn per
// group of genrt.MaxChunksPerRoundTrip chunks, COMMIT. A call of one chunk is one statement, which is no
// business of the batch: it costs what it costs on a sequential pool (sameAsSequential).
func chunkTurns(chunks int) int64 {
	if chunks == 1 {
		return sameAsSequential
	}
	if chunks <= genrt.MaxChunksPerRoundTrip {
		return 1
	}
	return 2 + int64((chunks+genrt.MaxChunksPerRoundTrip-1)/genrt.MaxChunksPerRoundTrip)
}

const sameAsSequential = -1

// chunksOf is the number of chunks of rows rows of perChunk each.
func chunksOf(rows, perChunk int) int { return (rows + perChunk - 1) / perChunk }

// streamTurns is the turns of a Stream of rows rows: one batch per genrt.StreamBatchRows rows.
func streamTurns(rows, perChunk int) (turns int64) {
	for ; rows > 0; rows -= genrt.StreamBatchRows {
		turns += chunkTurns(chunksOf(min(rows, genrt.StreamBatchRows), perChunk))
	}
	return turns
}

// itemsSnapshot is the rows of sg_items, summarised.
func itemsSnapshot(t testing.TB, db *sql.DB) string {
	t.Helper()
	var n, ids, scores int64
	const q = "SELECT COUNT(*), COALESCE(SUM(id), 0), COALESCE(SUM(score), 0) FROM sg_items"
	if err := db.QueryRow(q).Scan(&n, &ids, &scores); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("n=%d ids=%d scores=%d", n, ids, scores)
}

// itemsSnapshotOf is what itemsSnapshot says of a table holding exactly rows.
func itemsSnapshotOf(rows []item) string {
	return fmt.Sprintf("n=%d ids=%d scores=%d", len(rows), sumIDs(rows), sumScores(rows))
}

func itemRows(first, n int) []item { return genItems(int64(first), int64(n)) }

func idsOf(rows []item) []int64 {
	out := make([]int64, len(rows))
	for i, r := range rows {
		out[i] = r.ID
	}
	return out
}

// The chunks of one call are one network turn on a wire pool, however many (up to the bound), and more than
// one only per group beyond it.
func TestRealEngineChunksAreOneRoundTrip(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupItems(t, db)
		ctx := ctxT(t)
		const perChunk = 16384 / 5 // rows of an InsertItems chunk at the default parameter limit
		type call struct {
			name string
			run  func(a api, rows []item) error
			rows int
			want func(rows int) int64
		}
		insert := func(a api, rows []item) error { return a.Insert(ctx, rows) }
		stream := func(a api, rows []item) error { return a.InsertStream(ctx, sliceSeq(rows)) }
		insertTurns := func(rows int) int64 { return chunkTurns(chunksOf(rows, perChunk)) }
		calls := []call{
			{"insert 1 chunk", insert, 1000, insertTurns},
			{"insert 2 chunks", insert, 4000, insertTurns},
			{"insert 7 chunks", insert, 20000, insertTurns},
			{"insert beyond the bound", insert, (genrt.MaxChunksPerRoundTrip + 1) * perChunk, insertTurns},
			{"stream 4000", stream, 4000, func(r int) int64 { return streamTurns(r, perChunk) }},
			{"stream 3 batches", stream, 2*genrt.StreamBatchRows + 4000,
				func(r int) int64 { return streamTurns(r, perChunk) }},
		}
		wdb, wturns := openChunkPool(t, e, true)
		sdb, sturns := openChunkPool(t, e, false)
		w, s := newAPI(e, wdb), newAPI(e, sdb)
		defer w.Close()
		defer s.Close()
		for _, c := range calls {
			rows := itemRows(1, c.rows)
			want := c.want(c.rows)
			var got, seqTurns [2]int64
			for i := range got { // first-seen, then warmed
				mustExec(t, db, "DELETE FROM sg_items")
				got[i] = measure(t, wdb, wturns, func() {
					if err := c.run(w, rows); err != nil {
						t.Fatalf("%s: %v", c.name, err)
					}
				})
				if snap := itemsSnapshot(t, db); snap != itemsSnapshotOf(rows) {
					t.Fatalf("%s: wire left %s", c.name, snap)
				}
				if want != sameAsSequential { // only a single statement is compared with the sequential pool's turns
					continue
				}
				mustExec(t, db, "DELETE FROM sg_items")
				seqTurns[i] = measure(t, sdb, sturns, func() {
					if err := c.run(s, rows); err != nil {
						t.Fatalf("%s: %v", c.name, err)
					}
				})
			}
			t.Logf("%-12s %-24s wire turns first=%d warm=%d (want %d)", e.name, c.name, got[0], got[1], want)
			if want == sameAsSequential && got != seqTurns {
				t.Errorf("%s: %v turns first-seen / warmed on a wire pool, %v sequential", c.name, got, seqTurns)
			} else if want != sameAsSequential && (got[0] != want || got[1] != want) {
				t.Errorf("%s: %d / %d turns first-seen / warmed on a wire pool, want %d", c.name, got[0], got[1], want)
			}
		}
		// A chunked exec by ids, at a small parameter limit (one parameter per id).
		const idChunk, ids = 1000, 3500
		wl := newAPI(e, wdb, sqlgen.WithMaxBatchParams(idChunk))
		defer wl.Close()
		rows := itemRows(1, ids)
		var turns [2]int64
		for i := range turns {
			mustExec(t, db, "DELETE FROM sg_items")
			insertAll(t, db, rows)
			turns[i] = measure(t, wdb, wturns, func() {
				if got, err := wl.Delete(ctx, idsOf(rows)); err != nil || got != ids {
					t.Fatalf("Delete of %d ids: %d rows, %v", ids, got, err)
				}
			})
		}
		t.Logf("%-12s delete of %d ids: wire turns first=%d warm=%d", e.name, ids, turns[0], turns[1])
		if want := chunkTurns(chunksOf(ids, idChunk)); turns[0] != want || turns[1] != want {
			t.Errorf("Delete of %d ids: %d / %d turns, want %d", ids, turns[0], turns[1], want)
		}
		if st := w.CacheStats(); st.SequentialPipelines != 0 {
			t.Errorf("wire stats: %+v", st)
		}
	})
}

func sumIDs(rows []item) (s int64) {
	for _, r := range rows {
		s += r.ID
	}
	return s
}

func sumScores(rows []item) (s int64) {
	for _, r := range rows {
		s += r.Score
	}
	return s
}

// insertAll inserts rows with statements of their own, outside what is measured.
func insertAll(t testing.TB, db *sql.DB, rows []item) {
	t.Helper()
	for len(rows) > 0 {
		n := min(len(rows), 1000)
		var q strings.Builder
		q.WriteString("INSERT INTO sg_items VALUES ")
		for i, r := range rows[:n] {
			if i > 0 {
				q.WriteByte(',')
			}
			fmt.Fprintf(&q, "(%d, %d, '%s', %d, '%s')", r.ID, r.OrgID, r.Name, r.Score, r.Status)
		}
		mustExec(t, db, q.String())
		rows = rows[n:]
	}
}

func seedItem(t testing.TB, db *sql.DB, id int64) {
	t.Helper()
	mustExec(t, db, fmt.Sprintf("INSERT INTO sg_items VALUES (%d, 1, 'seed', 0, 'new')", id))
}

func sliceSeq(rows []item) func(yield func(item) bool) {
	return func(yield func(item) bool) {
		for _, r := range rows {
			if !yield(r) {
				return
			}
		}
	}
}

// A failure at the Nth chunk leaves the same rows and reports the same error on a wire pool and on a sequential
// one: a chunked Insert is all or nothing, a Stream keeps the batches before the failing one.
func TestRealEngineChunkedFailureMatchesSequential(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupItems(t, db)
		ctx := ctxT(t)
		wdb, _ := openChunkPool(t, e, true)
		sdb, _ := openChunkPool(t, e, false)
		w, s := newAPI(e, wdb), newAPI(e, sdb)
		defer w.Close()
		defer s.Close()
		const n = 9000 // 3 chunks of 3276 rows, 3 stream batches
		rows := itemRows(1, n)
		for _, dup := range []int{0, 10, 3275, 3276, 6000, 8999} { // the index of the row that exists already
			for _, op := range []string{"insert", "stream"} {
				run := func(a api) error {
					if op == "insert" {
						return a.Insert(ctx, rows)
					}
					return a.InsertStream(ctx, sliceSeq(rows))
				}
				var snaps [2]string
				var errs [2]error
				for i, a := range []api{w, s} {
					mustExec(t, db, "DELETE FROM sg_items")
					seedItem(t, db, rows[dup].ID)
					errs[i] = run(a)
					snaps[i] = itemsSnapshot(t, db)
				}
				if !duplicateKey(errs[0]) || !duplicateKey(errs[1]) {
					t.Fatalf("%s dup@%d: errors %v / %v, want duplicate keys", op, dup, errs[0], errs[1])
				}
				if errs[0].Error() != errs[1].Error() {
					t.Errorf("%s dup@%d: wire error %q, sequential %q", op, dup, errs[0], errs[1])
				}
				if snaps[0] != snaps[1] {
					t.Errorf("%s dup@%d: wire left %s, sequential %s", op, dup, snaps[0], snaps[1])
				}
				if op == "insert" && snaps[0] != fmt.Sprintf("n=1 ids=%d scores=0", rows[dup].ID) {
					t.Errorf("insert dup@%d is not all or nothing: %s", dup, snaps[0])
				}
				if op == "stream" { // the batches before the failing one stay
					kept := dup / genrt.StreamBatchRows * genrt.StreamBatchRows
					if want := fmt.Sprintf("n=%d", kept+1); snaps[0][:len(want)] != want {
						t.Errorf("stream dup@%d: %s, want %s...", dup, snaps[0], want)
					}
				}
			}
		}
	})
}

// Random sizes and parameter limits (so that the chunk count runs from 1 to well beyond the bound): a wire pool
// and a sequential one agree on results and on the rows left behind, with or without a failing row, and the wire
// pool takes the turns the bound says.
func TestRealEngineChunkedExecProperty(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupItems(t, db)
		ctx := ctxT(t)
		wdb, wturns := openChunkPool(t, e, true)
		sdb, _ := openChunkPool(t, e, false)
		r := rand.New(rand.NewPCG(8, 21))
		for iter := range 16 {
			rowsPerChunk := 1 + r.IntN(30)
			limit := 5 * rowsPerChunk // parameters per chunk of an InsertItems
			n := 1 + r.IntN(40*rowsPerChunk)
			rows := shuffled(itemRows(1, n), r.Uint64())
			w, s := newAPI(e, wdb, sqlgen.WithMaxBatchParams(limit)), newAPI(e, sdb, sqlgen.WithMaxBatchParams(limit))
			failAt := -1
			if r.IntN(3) == 0 {
				failAt = r.IntN(n)
			}
			name := fmt.Sprintf("#%d n=%d rows/chunk=%d fail@%d", iter, n, rowsPerChunk, failAt)
			var snaps [2]string
			var errs [2]error
			var turns int64
			for i, a := range []api{w, s} {
				mustExec(t, db, "DELETE FROM sg_items")
				if failAt >= 0 {
					seedItem(t, db, rows[failAt].ID)
				}
				if i == 0 {
					turns = measure(t, wdb, wturns, func() { errs[i] = a.Insert(ctx, rows) })
				} else {
					errs[i] = a.Insert(ctx, rows)
				}
				snaps[i] = itemsSnapshot(t, db)
			}
			if (errs[0] == nil) != (errs[1] == nil) || (errs[0] != nil && errs[0].Error() != errs[1].Error()) {
				t.Fatalf("%s: wire error %v, sequential %v", name, errs[0], errs[1])
			}
			if snaps[0] != snaps[1] {
				t.Fatalf("%s: wire left %s, sequential %s", name, snaps[0], snaps[1])
			}
			if failAt < 0 {
				if errs[0] != nil || snaps[0] != itemsSnapshotOf(rows) {
					t.Fatalf("%s: %v, %s", name, errs[0], snaps[0])
				}
				if want := chunkTurns(chunksOf(n, rowsPerChunk)); want != sameAsSequential && turns != want {
					t.Fatalf("%s: %d turns, want %d", name, turns, want)
				}
			} else if !duplicateKey(errs[0]) || snaps[0] != fmt.Sprintf("n=1 ids=%d scores=0", rows[failAt].ID) {
				t.Fatalf("%s: err %v, left %s: want a duplicate key and nothing but the seed", name, errs[0], snaps[0])
			}
			// Delete: the same rows by id.
			mustExec(t, db, "DELETE FROM sg_items")
			insertAll(t, db, rows)
			var dn [2]int64
			for i, a := range []api{w, s} {
				var err error
				if dn[i], err = a.Delete(ctx, idsOf(rows)); err != nil {
					t.Fatalf("%s: delete: %v", name, err)
				}
				if i == 0 {
					insertAll(t, db, rows)
				}
			}
			if dn[0] != int64(n) || dn[1] != int64(n) {
				t.Fatalf("%s: delete affected %d (wire) / %d (sequential), want %d", name, dn[0], dn[1], n)
			}
			_ = w.Close()
			_ = s.Close()
		}
	})
}

// A chunked lookup (a SELECT without ORDER BY, which is decomposable) takes the same turns, and returns the rows of
// the sequential pool, in the same order (one query per chunk, in order, whatever the engine returns for each).
func TestRealEngineChunkedSelectIsOneRoundTrip(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupFz(t, db)
		f := newFz(t, e, db, fuzzSeed(t))
		rows := f.genRows(4100)
		f.reset(rows)
		ids := make([]int64, len(rows))
		for i, r := range rows {
			ids[i] = r.ID
		}
		const perChunk = 100
		wdb, wturns := openChunkPool(t, e, true)
		sdb, _ := openChunkPool(t, e, false)
		w, _ := newFzAPI(e, wdb, sqlgen.WithMaxBatchParams(perChunk))
		s, _ := newFzAPI(e, sdb, sqlgen.WithMaxBatchParams(perChunk))
		defer w.Close()
		defer s.Close()
		for _, n := range []int{perChunk, 250, perChunk * genrt.MaxChunksPerRoundTrip, 4100} {
			var got []fzRow
			turns := measure(t, wdb, wturns, func() {
				var err error
				if got, err = w.ByIDs(f.ctx, ids[:n]); err != nil {
					t.Fatal(err)
				}
			})
			want, err := s.ByIDs(f.ctx, ids[:n])
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) || len(got) != n {
				t.Fatalf("%d ids: %d rows from the wire pool, %d from the sequential one, or in another order",
					n, len(got), len(want))
			}
			if wantTurns := chunkTurns(chunksOf(n, perChunk)); wantTurns != sameAsSequential && turns != wantTurns {
				t.Errorf("%s: %d ids: %d turns, want %d", e.name, n, turns, wantTurns)
			}
		}
	})
}
