package integration

// A collection statement that does not fit one statement (the parameter limit) runs as several chunks. On a
// wire pool the chunks of one call travel together: BEGIN, every chunk and COMMIT in one network turn
// (genrt.MaxChunksPerRoundTrip chunks at most per turn, then bounded groups in one transaction). These tests
// count the real turns, and compare a wire pool with a sequential one on results, on the rows left behind by a
// failure at the Nth chunk, and on the error.

import (
	"database/sql"
	"errors"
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
// business of the batch: it costs what it costs on a sequential pool, or less (sameAsSequential).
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
			if want == sameAsSequential && (got[0] > seqTurns[0] || got[1] > seqTurns[1]) {
				t.Errorf("%s: %v turns first-seen / warmed on a wire pool, more than the %v of a sequential one",
					c.name, got, seqTurns)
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
			for _, op := range []string{"insert", "stream", "insert in InTx"} {
				var txErrs [2]error
				var snaps [2]string
				var errs [2]error
				for i, a := range []api{w, s} {
					mustExec(t, db, "DELETE FROM sg_items")
					seedItem(t, db, rows[dup].ID)
					switch op {
					case "insert":
						errs[i] = a.Insert(ctx, rows)
					case "stream":
						errs[i] = a.InsertStream(ctx, sliceSeq(rows))
					default: // the callback swallows the error
						errs[i], txErrs[i] = a.InsertInTx(ctx, rows)
					}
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
				if op != "stream" && snaps[0] != fmt.Sprintf("n=1 ids=%d scores=0", rows[dup].ID) {
					t.Errorf("%s dup@%d is not all or nothing: %s", op, dup, snaps[0])
				}
				if op == "insert in InTx" { // a failed chunk dooms the transaction: the callback cannot commit it
					var failed [2]*sqlgen.TxFailedError
					if !errors.As(txErrs[0], &failed[0]) || !errors.As(txErrs[1], &failed[1]) {
						t.Errorf("%s dup@%d: InTx returned %v (wire) / %v (sequential), want a TxFailedError",
							op, dup, txErrs[0], txErrs[1])
					}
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

// setupBigItems is setupItems with a name column that holds megabytes.
func setupBigItems(t *testing.T, e engine, db *sql.DB) {
	t.Helper()
	text := "TEXT"
	if e.isMySQL() {
		text = "LONGTEXT"
	}
	mustExec(t, db, "DROP TABLE IF EXISTS sg_items")
	mustExec(t, db, "CREATE TABLE sg_items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, name "+text+
		" NOT NULL, score BIGINT NOT NULL, status VARCHAR(16) NOT NULL)")
	t.Cleanup(func() { _, _ = db.Exec("DROP TABLE IF EXISTS sg_items") })
}

// bigItems are n items whose names hold size bytes after a prefix naming the id.
func bigItems(first, n, size int) []item {
	rows := itemRows(first, n)
	filler := strings.Repeat("x", size)
	for i := range rows {
		rows[i].Name = fmt.Sprintf("r%d-%s", rows[i].ID, filler)
	}
	return rows
}

// bigSnapshot summarises sg_items: the rows, the bytes of their names, and whether each name still starts with
// the id of its row.
func bigSnapshot(t testing.TB, db *sql.DB) string {
	t.Helper()
	var n, size, named int64
	const q = "SELECT COUNT(*), COALESCE(SUM(CHAR_LENGTH(name)), 0), " +
		"COALESCE(SUM(CASE WHEN name LIKE CONCAT('r', id, '-x%') THEN 1 ELSE 0 END), 0) FROM sg_items"
	if err := db.QueryRow(q).Scan(&n, &size, &named); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("n=%d bytes=%d named=%d", n, size, named)
}

// A call whose chunks hold megabytes is sent in groups that stay within genrt.MaxBatchBytes of payload, not in one
// batch of 16 chunks: the memory of a call does not grow with the size of its values. The groups of one transaction
// are what the turns show, the stored rows what they carried, and the answer is the one of a sequential pool.
func TestRealEngineHugeValuesAreSentInBoundedGroups(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupBigItems(t, e, db)
		ctx := ctxT(t)
		const rowsPerChunk, size, n = 2, 700_000, 24 // chunks of 1.4 MB: two fit a group (4 MiB), three do not
		limit := 5 * rowsPerChunk
		rows := bigItems(1, n, size)
		wdb, wturns := openChunkPool(t, e, true)
		sdb, _ := openChunkPool(t, e, false)
		w := newAPI(e, wdb, sqlgen.WithMaxBatchParams(limit))
		s := newAPI(e, sdb, sqlgen.WithMaxBatchParams(limit))
		defer w.Close()
		defer s.Close()

		var snaps [2]string
		var turns int64
		for i, a := range []api{w, s} {
			mustExec(t, db, "DELETE FROM sg_items")
			run := func() {
				if err := a.Insert(ctx, rows); err != nil {
					t.Fatal(err)
				}
			}
			if i == 0 {
				turns = measure(t, wdb, wturns, run)
			} else {
				run()
			}
			snaps[i] = bigSnapshot(t, db)
		}
		var bytes int64
		for _, r := range rows {
			bytes += int64(len(r.Name))
		}
		if want := fmt.Sprintf("n=%d bytes=%d named=%d", n, bytes, n); snaps[0] != want || snaps[1] != want {
			t.Fatalf("wire left %s, sequential %s, want %s", snaps[0], snaps[1], want)
		}
		const chunks, perGroup = n / rowsPerChunk, 2
		if want := int64(2 + chunks/perGroup); turns != want { // BEGIN, a turn per group, COMMIT
			t.Errorf("%s: %d turns for %d chunks of %d kB, want %d (groups of %d chunks)",
				e.name, turns, chunks, rowsPerChunk*size/1000, want, perGroup)
		}
	})
}

// A Stream closes its batch when the rows it holds reach genrt.MaxBatchBytes of payload, whatever their number:
// rows of 700 kB are batches of 6, each its own call. The batches before a failing one stay, which shows where the
// batches ended.
func TestRealEngineStreamOfHugeRowsIsBatchedByBytes(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupBigItems(t, e, db)
		ctx := ctxT(t)
		const size, n, perBatch = 700_000, 20, 6 // 6 rows are the first to hold 4 MiB
		rows := bigItems(1, n, size)
		for _, dup := range []int{3, 6, 13, 19} {
			mustExec(t, db, "DELETE FROM sg_items")
			seedItem(t, db, rows[dup].ID)
			a := newAPI(e, db)
			if err := a.InsertStream(ctx, sliceSeq(rows)); !duplicateKey(err) {
				t.Fatalf("dup@%d: err = %v, want a duplicate key", dup, err)
			}
			a.Close()
			var kept int64
			if err := db.QueryRow("SELECT COUNT(*) FROM sg_items").Scan(&kept); err != nil {
				t.Fatal(err)
			}
			if want := int64(dup/perBatch*perBatch + 1); kept != want { // the batches before it, and the seed
				t.Errorf("dup@%d: %d rows left, want %d: the Stream's batches are not %d rows",
					dup, kept, want, perBatch)
			}
		}
	})
}

// setupFzBig is setupFz with a note column that holds megabytes.
func setupFzBig(t *testing.T, e engine, db *sql.DB) {
	t.Helper()
	text := "TEXT"
	if e.isMySQL() {
		text = "LONGTEXT"
	}
	mustExec(t, db, "DROP TABLE IF EXISTS fz_rows")
	mustExec(t, db, strings.Replace(fzDDL, "VARCHAR(16) NULL", text+" NULL", 1))
	t.Cleanup(func() { _, _ = db.Exec("DROP TABLE IF EXISTS fz_rows") })
}

// bigFzRows are n rows of the 13-column fixture whose nullable note (a *string) holds size bytes.
func bigFzRows(first, n, size int) []fzRow {
	rows := make([]fzRow, n)
	filler := strings.Repeat("n", size)
	for i := range rows {
		note := fmt.Sprintf("r%d-%s", first+i, filler)
		rows[i] = fzRow{ID: int64(first + i), Grp: 1, Tag: "t", Tag2: "u", Note: &note}
	}
	return rows
}

func seedFzRow(t testing.TB, db *sql.DB, id int64) {
	t.Helper()
	mustExec(t, db, fmt.Sprintf("INSERT INTO fz_rows (id, grp, k1, k2, k3, k4, k5, k6, k7, k8, tag, tag2) "+
		"VALUES (%d, 0, 0, 0, 0, 0, 0, 0, 0, 0, 's', 's')", id))
}

// The bytes of a nullable text column (a *string, which a 13-column row carries by the megabyte) count as the bytes of
// a string: a call of such rows is sent in groups within the bound, and a Stream of them closes its batches by
// payload. Counting a pointer as a number would send them 16 chunks at a time, however large.
func TestRealEngineNullableTextIsBoundedLikeText(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupFzBig(t, e, db)
		ctx := ctxT(t)
		const size, n, rowsPerChunk = 700_000, 12, 2 // chunks of 1.4 MB: two fit a group (4 MiB), three do not
		rows := bigFzRows(1, n, size)
		wdb, wturns := openChunkPool(t, e, true)
		a, _ := newFzAPI(e, wdb, sqlgen.WithMaxBatchParams(13*rowsPerChunk))
		defer a.Close()
		turns := measure(t, wdb, wturns, func() {
			if got, err := a.Insert(ctx, fzIns{Order: 2}, rows); err != nil || got != n {
				t.Fatalf("Insert: %d rows, %v", got, err)
			}
		})
		var count, bytes int64
		if err := db.QueryRow("SELECT COUNT(*), SUM(CHAR_LENGTH(note)) FROM fz_rows").Scan(&count, &bytes); err != nil {
			t.Fatal(err)
		}
		var want int64
		for _, r := range rows {
			want += int64(len(*r.Note))
		}
		if count != n || bytes != want {
			t.Errorf("%d rows, %d note bytes, want %d and %d", count, bytes, n, want)
		}
		const chunks, perGroup = n / rowsPerChunk, 2
		if want := int64(2 + chunks/perGroup); turns != want { // BEGIN, a turn per group, COMMIT
			t.Errorf("%s: %d turns for %d chunks of %d kB of nullable text, want %d", e.name, turns, chunks,
				rowsPerChunk*size/1000, want)
		}
	})
}

// A Stream of rows with a nullable text closes its batch by payload: 700 kB rows are batches of 6, whose
// predecessors stay when a later row fails.
func TestRealEngineStreamOfNullableTextIsBatchedByBytes(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		setupFzBig(t, e, db)
		ctx := ctxT(t)
		const size, n, perBatch = 700_000, 20, 6
		rows := bigFzRows(1, n, size)
		a, _ := newFzAPI(e, db)
		defer a.Close()
		for _, dup := range []int{3, 6, 13, 19} {
			mustExec(t, db, "DELETE FROM fz_rows")
			seedFzRow(t, db, rows[dup].ID)
			if _, err := a.Insert(ctx, fzIns{Order: 2, Path: 1}, rows); !duplicateKey(err) {
				t.Fatalf("dup@%d: err = %v, want a duplicate key", dup, err)
			}
			var kept int64
			if err := db.QueryRow("SELECT COUNT(*) FROM fz_rows").Scan(&kept); err != nil {
				t.Fatal(err)
			}
			if want := int64(dup/perBatch*perBatch + 1); kept != want {
				t.Errorf("dup@%d: %d rows left, want %d: the Stream's batches are not %d rows",
					dup, kept, want, perBatch)
			}
		}
	})
}
