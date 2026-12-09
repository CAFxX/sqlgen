package clearing

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/CAFxX/sqlgen"
)

// The slice form of a SELECT with a collection runs through a genrt.ChunkRun, and an optional block that adds a
// column makes it scan with the block mask: the column is filled with the block and stays zero without it. Such
// a statement is never split (its select list changes with the blocks), so a collection beyond one statement is
// refused instead.
func TestCollectionSelectScansTheColumnsOfItsBlocks(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := openSQLite(t, ":memory:", SchemaDDL)
	const n = 5
	ids := make([]int64, n)
	for i := range ids {
		ids[i] = int64(i + 1)
		const insert = `INSERT INTO positions VALUES (?, 1, 1, ?, ?, 0, 0, 0, 0, 0, 0)`
		if _, err := db.ExecContext(ctx, insert, ids[i], "S"+strconv.Itoa(i+1), (i+1)*10); err != nil {
			t.Fatal(err)
		}
	}
	q := New(db)
	t.Cleanup(func() { _ = q.Close() })

	plain, err := q.PositionsByIDs(ctx, ids)
	if err != nil || len(plain) != n {
		t.Fatalf("without the block: %+v, %v", plain, err)
	}
	with, err := q.PositionsByIDs(ctx, ids, WithQuantity())
	if err != nil || len(with) != n {
		t.Fatalf("with the block: %+v, %v", with, err)
	}
	for i := range ids {
		sym := "S" + strconv.Itoa(i+1)
		if want := (PositionByID{PositionID: ids[i], Symbol: sym}); plain[i] != want {
			t.Errorf("without the block: row %d = %+v, want %+v", i, plain[i], want)
		}
		if want := (PositionByID{PositionID: ids[i], Symbol: sym, NetQuantity: ids[i] * 10}); with[i] != want {
			t.Errorf("with the block: row %d = %+v, want %+v", i, with[i], want)
		}
	}

	small := New(db, sqlgen.WithMaxBatchParams(2))
	t.Cleanup(func() { _ = small.Close() })
	var tooLarge *sqlgen.CollectionTooLargeError
	if _, err := small.PositionsByIDs(ctx, ids, WithQuantity()); !errors.As(err, &tooLarge) || tooLarge.Items != n {
		t.Fatalf("beyond one statement: %v", err)
	}
}
