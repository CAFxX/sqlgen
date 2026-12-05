package inventory

import (
	"context"
	"database/sql"
	"testing"

	"github.com/CAFxX/sqlgen/runtime"
	_ "modernc.org/sqlite"
)

// Statements are positional here (no optional blocks), and still project columns: the column constants are the
// trailing variadic argument, on the plain, the Seq and the tuple-slice forms.
func TestPositionalStatementsProjectColumns(t *testing.T) {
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
	for _, s := range []string{
		`INSERT INTO inventory VALUES (1, 'A', 5, 100), (1, 'B', 7, 200)`,
		`INSERT INTO orders VALUES (1, 10, 999, 'fulfilled', 50), (2, 11, 888, 'fulfilled', 60)`,
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	q := New(db)

	keys := []SKUKey{{WarehouseID: 1, SKU: "A"}, {WarehouseID: 1, SKU: "B"}}
	rows, err := q.GetInventoryBySKUs(ctx, keys, GetInventoryBySKUsColSKU, GetInventoryBySKUsColQuantity)
	if err != nil || len(rows) != 2 || rows[0] != (InventoryItem{SKU: "A", Quantity: 5}) || rows[1] != (InventoryItem{SKU: "B", Quantity: 7}) {
		t.Fatalf("projected tuple-slice rows = %+v, %v", rows, err)
	}
	full, err := q.GetInventoryBySKUs(ctx, keys, GetInventoryBySKUsColsAll)
	if err != nil || len(full) != 2 || full[1] != (InventoryItem{WarehouseID: 1, SKU: "B", Quantity: 7, UpdatedAt: 200}) {
		t.Fatalf("all-columns rows = %+v, %v", full, err)
	}
	n := 0
	for it, err := range q.GetInventoryBySKUsSeq(ctx, keys, GetInventoryBySKUsColUpdatedAt) {
		if err != nil || it.UpdatedAt == 0 || it.SKU != "" {
			t.Fatalf("projected Seq item = %+v, %v", it, err)
		}
		n++
	}
	if n != 2 {
		t.Fatalf("projected Seq yielded %d items", n)
	}

	orders, err := q.StreamFulfilledOrders(ctx, 55, StreamFulfilledOrdersColID, StreamFulfilledOrdersColTotalCents)
	if err != nil || len(orders) != 1 || orders[0] != (FulfilledOrder{ID: 1, TotalCents: 999}) {
		t.Fatalf("projected orders = %+v, %v", orders, err)
	}
	if orders, err := q.StreamFulfilledOrders(ctx, 55, StreamFulfilledOrdersColsAll); err != nil || len(orders) != 1 || orders[0].FulfilledAt != 50 {
		t.Fatalf("all-columns orders = %+v, %v", orders, err)
	}

	// The Pipeline forms take the same trailing argument; a transactional pipeline too.
	pl := q.Pipeline(ctx)
	fInv := pl.GetInventoryBySKUs(keys, GetInventoryBySKUsColSKU)
	fOrd := pl.StreamFulfilledOrders(55, StreamFulfilledOrdersColID)
	if err := pl.Flush(); err != nil {
		t.Fatal(err)
	}
	if got, err := fInv.Get(); err != nil || len(got) != 2 || got[0] != (InventoryItem{SKU: "A"}) {
		t.Fatalf("pipeline projected inventory = %+v, %v", got, err)
	}
	if got, err := fOrd.Get(); err != nil || len(got) != 1 || got[0] != (FulfilledOrder{ID: 1}) {
		t.Fatalf("pipeline projected orders = %+v, %v", got, err)
	}
	var fTx *runtime.SliceFuture[FulfilledOrder]
	if err := q.PipelineTx(ctx, nil, func(pl *Pipeline) error {
		fTx = pl.StreamFulfilledOrders(100, StreamFulfilledOrdersColCustomerID)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got, err := fTx.Get(); err != nil || len(got) != 2 || got[1] != (FulfilledOrder{CustomerID: 11}) {
		t.Fatalf("PipelineTx projected orders = %+v, %v", got, err)
	}
}
