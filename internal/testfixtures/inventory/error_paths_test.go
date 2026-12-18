package inventory

import (
	"context"
	"database/sql"
	"errors"
	"iter"
	"slices"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
)

// openSQLite is a database of one connection, with the schema statements applied.
func openSQLite(t testing.TB, dsn string, schema ...string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	for _, ddl := range schema {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

// drain returns the error that ends seq, or nil.
func drain[T any](seq iter.Seq2[T, error]) error {
	for _, err := range seq {
		if err != nil {
			return err
		}
	}
	return nil
}

// Database failures are reported by every call shape of a collection statement: a closed database fails
// before the statement (or the implicit transaction of a multi-chunk call) starts; a database without the
// schema fails the statement after that transaction began, which is rolled back.
func TestDatabaseErrorsAreReportedByEveryCallShape(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	open := func(closed bool) *Queries {
		db := openSQLite(t, ":memory:")
		if closed {
			_ = db.Close()
		}
		q := New(db, sqlgen.WithMaxBatchParams(1)) // one row per statement: 3 rows are three chunks
		t.Cleanup(func() { _ = q.Close() })
		return q
	}
	keys := []SKUKey{{WarehouseID: 2, SKU: "b"}, {WarehouseID: 1, SKU: "z"}, {WarehouseID: 1, SKU: "a"}}
	items := []NewOrderItem{{OrderID: 2, SKU: "b"}, {OrderID: 1, SKU: "z"}, {OrderID: 1, SKU: "a"}}
	archived := []ArchivedOrderRow{{ID: 2}, {ID: 1}, {ID: 3}}
	for _, tc := range []struct {
		name string
		q    *Queries
	}{{"closed database", open(true)}, {"no schema", open(false)}} {
		q := tc.q
		check := func(what string, err error) {
			t.Helper()
			if err == nil {
				t.Errorf("%s: %s succeeded, want an error", tc.name, what)
			}
		}
		for _, n := range []int{1, 3} { // 1 row: one statement; 3 rows: several chunks, so an implicit transaction
			_, err := q.InsertOrderItems(ctx, items[:n])
			check("InsertOrderItems", err)
			_, err = q.InsertArchivedOrders(ctx, archived[:n])
			check("InsertArchivedOrders", err)
			_, err = q.DeleteFulfilledOrdersByIDs(ctx, []int64{3, 1, 2}[:n])
			check("DeleteFulfilledOrdersByIDs", err)
		}
		_, err := q.GetInventoryBySKUs(ctx, keys[:1]) // never chunked: it has an ORDER BY
		check("GetInventoryBySKUs", err)
		check("GetInventoryBySKUsSeq", drain(q.GetInventoryBySKUsSeq(ctx, keys[:1])))
		_, err = q.StreamFulfilledOrders(ctx, 1)
		check("StreamFulfilledOrders", err)
		check("StreamFulfilledOrdersSeq", drain(q.StreamFulfilledOrdersSeq(ctx, 1)))
	}
}

// The archive is one transaction: whichever of its statements fails, nothing moves. A row that cannot
// be read into the statement's types is such a failure, for every call shape that returns rows.
func TestFailedArchiveMovesNothing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const order = `INSERT INTO orders VALUES (1, 1, 100, 'fulfilled', 0)`
	for _, tc := range []struct{ name, setup, want string }{
		{"unreadable order", `INSERT INTO orders VALUES (1, 1, 'x', 'fulfilled', 0)`, `"x"`},
		{"insert refused", order + `; CREATE TRIGGER t BEFORE INSERT ON archived_orders
			BEGIN SELECT RAISE(ABORT, 'refused'); END`, "refused"},
		{"delete refused", order + `; CREATE TRIGGER t BEFORE DELETE ON orders
			BEGIN SELECT RAISE(ABORT, 'refused'); END`, "refused"},
		{"delete ignored", order + `; CREATE TRIGGER t BEFORE DELETE ON orders
			BEGIN SELECT RAISE(IGNORE); END`, sql.ErrTxDone.Error()}, // fewer rows removed than copied
	} {
		db := openSQLite(t, ":memory:", SchemaDDL, tc.setup)
		w := NewInventoryWorker(db)
		t.Cleanup(func() { _ = w.Queries().Close() })
		_, err := w.ArchiveFulfilledOrders(ctx, 1, 2)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %s", tc.name, err, tc.want)
		}
		var orders, archived int
		const counts = `SELECT (SELECT COUNT(*) FROM orders), (SELECT COUNT(*) FROM archived_orders)`
		if err := db.QueryRow(counts).Scan(&orders, &archived); err != nil || orders != 1 || archived != 0 {
			t.Errorf("%s: %d orders and %d archived, want 1 and 0 (%v)", tc.name, orders, archived, err)
		}
		if tc.name != "unreadable order" {
			continue
		}
		_, plain := w.Queries().StreamFulfilledOrders(ctx, 1)
		for shape, err := range map[string]error{
			"plain": plain, "Seq": drain(w.Queries().StreamFulfilledOrdersSeq(ctx, 1)),
		} {
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("StreamFulfilledOrders, %s: err = %v, want the conversion error", shape, err)
			}
		}
	}
}

// The same for the keyed lookup.
func TestUnreadableInventoryIsAnError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	q := New(openSQLite(t, ":memory:", SchemaDDL, `INSERT INTO inventory VALUES (1, 'a', 'x', 0)`))
	t.Cleanup(func() { _ = q.Close() })
	keys := []SKUKey{{WarehouseID: 1, SKU: "a"}}
	_, plain := q.GetInventoryBySKUs(ctx, keys)
	p := q.Pipeline(ctx)
	p.GetInventoryBySKUs(keys)
	for shape, err := range map[string]error{
		"plain": plain, "Seq": drain(q.GetInventoryBySKUsSeq(ctx, keys)), "pipeline": p.Flush(),
	} {
		if err == nil || !strings.Contains(err.Error(), `"x"`) {
			t.Errorf("%s: err = %v, want the conversion error", shape, err)
		}
	}
}

// The implicit transaction of a chunked call whose COMMIT fails reports it, and nothing was written.
func TestFailedImplicitCommitIsReported(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// Triggers leave a dangling reference behind, which a deferred foreign key reports at COMMIT only.
	db := openSQLite(t, "file::memory:?_pragma=foreign_keys(1)", SchemaDDL, `
		CREATE TABLE parent (id INTEGER PRIMARY KEY);
		CREATE TABLE child (id INTEGER REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED);
		INSERT INTO orders VALUES (1, 1, 1, 'fulfilled', 0), (2, 1, 1, 'fulfilled', 0);
		CREATE TRIGGER t1 AFTER INSERT ON order_items BEGIN INSERT INTO child VALUES (1); END;
		CREATE TRIGGER t2 AFTER INSERT ON archived_orders BEGIN INSERT INTO child VALUES (1); END;
		CREATE TRIGGER t3 AFTER DELETE ON orders BEGIN INSERT INTO child VALUES (1); END`)
	q := New(db, sqlgen.WithMaxBatchParams(1)) // one row per statement: two rows are two chunks
	t.Cleanup(func() { _ = q.Close() })
	_, items := q.InsertOrderItems(ctx, []NewOrderItem{{OrderID: 1}, {OrderID: 2}})
	_, archive := q.InsertArchivedOrders(ctx, []ArchivedOrderRow{{ID: 1}, {ID: 2}})
	_, remove := q.DeleteFulfilledOrdersByIDs(ctx, []int64{1, 2})
	for name, err := range map[string]error{
		"InsertOrderItems": items, "InsertArchivedOrders": archive, "DeleteFulfilledOrdersByIDs": remove,
	} {
		if err == nil || !strings.Contains(err.Error(), "FOREIGN KEY") {
			t.Errorf("%s: err = %v, want the failed COMMIT", name, err)
		}
	}
	var written int
	const count = `SELECT (SELECT COUNT(*) FROM order_items) + (SELECT COUNT(*) FROM archived_orders)
		+ 2 - (SELECT COUNT(*) FROM orders)`
	if err := db.QueryRow(count).Scan(&written); err != nil || written != 0 {
		t.Errorf("rows written by failed calls: %d, %v", written, err)
	}
}

// A stream ends with the error of its source, as it is, or of the chunk that failed. An empty source is
// refused like an empty IN list.
func TestDeleteStreamReportsItsErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := openSQLite(t, ":memory:") // no tables: every chunk fails
	boom := errors.New("boom")
	for _, limit := range []int{1, 100} { // a chunk flushed while the source is read, or after it ended
		q := New(db, sqlgen.WithMaxBatchParams(limit))
		t.Cleanup(func() { _ = q.Close() })
		_, source := q.DeleteFulfilledOrdersByIDsStream(ctx, func(yield func(int64, error) bool) { yield(0, boom) })
		if source != boom {
			t.Errorf("limit %d, source error: %v", limit, source)
		}
		_, chunk := q.DeleteFulfilledOrdersByIDsStream(ctx, sqlgen.FromSlice([]int64{1, 2}))
		if chunk == nil || !strings.Contains(chunk.Error(), "no such table") {
			t.Errorf("limit %d, failed chunk: %v", limit, chunk)
		}
		_, empty := q.DeleteFulfilledOrdersByIDsStream(ctx, sqlgen.FromSlice([]int64(nil)))
		if !errors.Is(empty, sqlgen.ErrEmptySliceParam) {
			t.Errorf("limit %d, empty source: %v", limit, empty)
		}
	}
}

// A collection too large for one statement is refused where it cannot be chunked: by a statement with
// an ORDER BY, and by anything queued on a pipeline.
func TestCollectionTooLargeForOneStatement(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := openSQLite(t, ":memory:", SchemaDDL)
	small := New(db, sqlgen.WithMaxBatchParams(2)) // one key of two columns
	t.Cleanup(func() { _ = small.Close() })
	keys := make([]SKUKey, 2)
	_, plain := small.GetInventoryBySKUs(ctx, keys)
	for shape, err := range map[string]error{"plain": plain, "Seq": drain(small.GetInventoryBySKUsSeq(ctx, keys))} {
		if !errors.Is(err, sqlgen.ErrCollectionTooLarge) {
			t.Errorf("GetInventoryBySKUs, %s: err = %v, want sqlgen.ErrCollectionTooLarge", shape, err)
		}
	}
	const n = 40_000 // beyond SQLite's parameters of one statement
	for name, queue := range map[string]func(*Pipeline){
		"GetInventoryBySKUs":         func(p *Pipeline) { p.GetInventoryBySKUs(make([]SKUKey, n)) },
		"InsertOrderItems":           func(p *Pipeline) { p.InsertOrderItems(make([]NewOrderItem, n)) },
		"InsertArchivedOrders":       func(p *Pipeline) { p.InsertArchivedOrders(make([]ArchivedOrderRow, n)) },
		"DeleteFulfilledOrdersByIDs": func(p *Pipeline) { p.DeleteFulfilledOrdersByIDs(make([]int64, n)) },
	} {
		p := small.Pipeline(ctx)
		queue(p)
		var tooLarge *sqlgen.CollectionTooLargeError
		if err := p.Flush(); !errors.As(err, &tooLarge) || !strings.Contains(tooLarge.Statement, name) {
			t.Errorf("%s: err = %v, want a *sqlgen.CollectionTooLargeError", name, err)
		}
	}
}

// A statement no method chunks (two collections; a kind: one with one) whose parameters pass SQLite's limit
// (32766) fails with a *sqlgen.CollectionTooLargeError, not the driver's error, from its method and from a
// pipeline alike; at the limit it runs.
func TestParamLimitOfUnchunkedStatements(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	q := New(openSQLite(t, ":memory:", SchemaDDL))
	t.Cleanup(func() { _ = q.Close() })
	const limit = 32766
	seq := func(n int) []int64 {
		s := make([]int64, n)
		for i := range s {
			s[i] = int64(i)
		}
		return s
	}
	skus := func(n int) []string { return make([]string, n) }
	want := func(what string, err error, items int) {
		t.Helper()
		var tl *sqlgen.CollectionTooLargeError
		const reason = "a kind: one statement is never chunked"
		if !errors.As(err, &tl) || !tl.Params || tl.Items != items || tl.Limit != limit || tl.Reason != reason {
			t.Fatalf("%s: err = %v, want a *sqlgen.CollectionTooLargeError of %d parameters", what, err, items)
		}
	}
	_, err := q.CountByTwoLists(ctx, seq(limit/2), skus(limit/2+1))
	want("CountByTwoLists", err, limit+1)
	_, err = q.CountByWarehouses(ctx, seq(limit+1))
	want("CountByWarehouses", err, limit+1)
	p := q.Pipeline(ctx)
	p.CountByWarehouses(seq(1))
	p.CountByTwoLists(seq(limit), skus(1))
	err = p.Flush()
	want("pipeline", err, limit+1)

	if n, err := q.CountByTwoLists(ctx, seq(limit/2), skus(limit/2)); n != 0 || err != nil {
		t.Fatalf("CountByTwoLists at the limit = %d, %v", n, err)
	}
	if n, err := q.CountByWarehouses(ctx, seq(limit)); n != 0 || err != nil {
		t.Fatalf("CountByWarehouses at the limit = %d, %v", n, err)
	}
	p = q.Pipeline(ctx)
	f := p.CountByTwoLists(seq(limit-1), skus(1))
	if err := p.Flush(); err != nil {
		t.Fatalf("pipeline at the limit: %v", err)
	}
	if n, err := f.Get(); n != 0 || err != nil {
		t.Fatalf("pipeline at the limit = %d, %v", n, err)
	}
}

// A mask with a bit the statement has no column for is an error in every call shape.
func TestUnknownMaskBitsAreAnError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	q := New(openSQLite(t, ":memory:", SchemaDDL))
	t.Cleanup(func() { _ = q.Close() })
	keys := []SKUKey{{WarehouseID: 1, SKU: "a"}}
	_, keyed := q.GetInventoryBySKUs(ctx, keys, 1<<63)
	_, streamed := q.StreamFulfilledOrders(ctx, 1, 1<<63)
	for shape, err := range map[string]error{
		"GetInventoryBySKUs":       keyed,
		"GetInventoryBySKUsSeq":    drain(q.GetInventoryBySKUsSeq(ctx, keys, 1<<63)),
		"StreamFulfilledOrders":    streamed,
		"StreamFulfilledOrdersSeq": drain(q.StreamFulfilledOrdersSeq(ctx, 1, 1<<63)),
	} {
		if !errors.Is(err, sqlgen.ErrInvalidArgument) {
			t.Errorf("%s: err = %v, want sqlgen.ErrInvalidArgument", shape, err)
		}
	}
}

// An empty VALUES list is a no-op in every call shape (no SQL, nothing queued that touches the database); an
// empty IN list and a nil iterator are errors.
func TestEmptyAndNilCollections(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	defer func() { _ = db.Close() }()
	if _, err := db.ExecContext(ctx, SchemaDDL); err != nil {
		t.Fatal(err)
	}
	q := New(db)

	pl := q.Pipeline(ctx)
	fItems := pl.InsertOrderItems(nil)
	fArchived := pl.InsertArchivedOrders(nil)
	if err := pl.Flush(); err != nil {
		t.Fatal(err)
	}
	for name, f := range map[string]*sqlgen.ExecFuture{"InsertOrderItems": fItems, "InsertArchivedOrders": fArchived} {
		res, err := f.Result()
		if err != nil {
			t.Fatalf("%s(nil) = %v", name, err)
		}
		if n, _ := res.RowsAffected(); n != 0 {
			t.Fatalf("%s(nil) affected %d rows", name, n)
		}
	}

	if _, err := q.DeleteFulfilledOrdersByIDs(ctx, nil); !errors.Is(err, sqlgen.ErrEmptySliceParam) {
		t.Fatalf("DeleteFulfilledOrdersByIDs(nil) = %v", err)
	}
	if _, err := q.DeleteFulfilledOrdersByIDsStream(ctx, sqlgen.FromSlice([]int64(nil))); !errors.Is(err, sqlgen.ErrEmptySliceParam) {
		t.Fatalf("DeleteFulfilledOrdersByIDsStream(empty) = %v", err)
	}
	if _, err := q.DeleteFulfilledOrdersByIDsStream(ctx, nil); !errors.Is(err, sqlgen.ErrNilArgument) {
		t.Fatalf("DeleteFulfilledOrdersByIDsStream(nil) = %v", err)
	}
	if res, err := q.DeleteFulfilledOrdersByIDsStream(ctx, sqlgen.FromSlice([]int64{998, 999})); err != nil {
		t.Fatalf("DeleteFulfilledOrdersByIDsStream = %v", err)
	} else if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("DeleteFulfilledOrdersByIDsStream deleted %d unknown orders", n)
	}
	if _, err := q.GetInventoryBySKUs(ctx, nil); !errors.Is(err, sqlgen.ErrEmptySliceParam) {
		t.Fatalf("GetInventoryBySKUs(nil) = %v", err)
	}
	_, itemsStream := q.InsertOrderItemsStream(ctx, nil)
	_, archivedStream := q.InsertArchivedOrdersStream(ctx, nil)
	for name, err := range map[string]error{
		"InsertOrderItemsStream":     itemsStream,
		"InsertArchivedOrdersStream": archivedStream,
		"InTx":                       q.InTx(ctx, nil, nil),
		"PipelineTx":                 q.PipelineTx(ctx, nil, nil),
	} {
		if !errors.Is(err, sqlgen.ErrNilArgument) {
			t.Errorf("%s(nil): err = %v, want sqlgen.ErrNilArgument", name, err)
		}
	}

	// Unsorted tuple and plain slices are sorted on expansion (the composable query, the queued exec); an
	// empty one fails the expansion.
	unsorted := []SKUKey{{WarehouseID: 2, SKU: "Z"}, {WarehouseID: 1, SKU: "B"}, {WarehouseID: 1, SKU: "A"}}
	qq := GetInventoryBySKUsQuery(unsorted)
	var args []any
	if err := genrt.AppendQueryArgs(&qq, &args, genrt.EngineSQLite, "test.S", "q"); err != nil {
		t.Fatal(err)
	}
	if want := []any{int64(1), "A", int64(1), "B", int64(2), "Z"}; !slices.Equal(args, want) {
		t.Fatalf("expanded args = %v, want %v", args, want)
	}
	empty := GetInventoryBySKUsQuery(nil)
	if err := genrt.AppendQueryArgs(&empty, &args, genrt.EngineSQLite, "test.S", "q"); !errors.Is(err, sqlgen.ErrEmptySliceParam) {
		t.Fatalf("expanding an empty tuple slice = %v", err)
	}
	pl = q.Pipeline(ctx)
	pl.DeleteFulfilledOrdersByIDs([]int64{9, 3, 5})
	pl.DeleteFulfilledOrdersByIDs(nil)
	if err := pl.Flush(); !errors.Is(err, sqlgen.ErrEmptySliceParam) {
		t.Fatalf("Flush with an empty IN list = %v", err)
	}
}
