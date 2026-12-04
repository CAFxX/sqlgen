package ecommerce_inventory

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/CAFxX/sqlgen/runtime"
	_ "modernc.org/sqlite"
)

// A nil iterator or callback is a caller error reported as runtime.ErrNilArgument, never a nil-pointer panic.
func TestNilIteratorAndCallbackArgumentsAreErrors(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(SchemaDDL); err != nil {
		t.Fatal(err)
	}
	q := New(db)
	defer func() { _ = q.Close() }()
	ctx := context.Background()
	_, execStream := q.InsertOrderItemsStream(ctx, nil)
	for name, err := range map[string]error{
		"exec Stream": execStream,
		"InTx":        q.InTx(ctx, nil, nil),
		"PipelineTx":  q.PipelineTx(ctx, nil, nil),
	} {
		if !errors.Is(err, runtime.ErrNilArgument) {
			t.Errorf("%s: err = %v, want runtime.ErrNilArgument", name, err)
		}
	}
}
