package pgxwire_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/CAFxX/sqlgen/runtime/wire"
)

// describe runs DescribeParams on a connection of db, inside a transaction of the caller's when tx is set.
func describe(t *testing.T, ctx context.Context, db *sql.DB, tx bool, sqls ...string) ([][]string, error) {
	t.Helper()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if tx {
		if _, err := conn.ExecContext(ctx, "BEGIN"); err != nil {
			t.Fatal(err)
		}
		defer func() { _, _ = conn.ExecContext(ctx, "ROLLBACK") }()
	}
	var out [][]string
	var derr error
	if err := conn.Raw(func(dc any) error {
		out, derr = dc.(wire.ParamDescriber).DescribeParams(ctx, sqls)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if tx {
		// the transaction is usable whatever the describe did
		var n int
		if err := conn.QueryRowContext(ctx, "SELECT 1").Scan(&n); err != nil {
			t.Fatalf("the transaction is not usable after DescribeParams (%v): %v", derr, err)
		}
	}
	return out, derr
}

// CockroachDB, and only CockroachDB, rounds a float4 parameter only when it arrives in binary.
func TestRoundsFloat4OnlyInBinary(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		conn, err := db.Conn(ctxT(t))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if err := conn.Raw(func(dc any) error {
			if got := dc.(wire.Float4Rounder).RoundsFloat4OnlyInBinary(); got != e.crdb {
				t.Errorf("RoundsFloat4OnlyInBinary = %v", got)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
}

// The server's parameter types, named as a cast writes them: built-in types by their fixed names (bpchar,
// not format_type's "character", which as a cast is char(1)), user-defined types (an enum, a domain,
// arrays of them) by asking the server once per connector. A statement the server rejects is an error,
// and inside a transaction leaves it usable.
func TestDescribeParams(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e testEngine, db, plain *sql.DB) {
		ctx := ctxT(t)
		enum := fmt.Sprintf("pgxw_mood_%d", os.Getpid())
		if _, err := db.Exec("CREATE TYPE " + enum + " AS ENUM ('sad', 'happy')"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _, _ = db.Exec("DROP TYPE IF EXISTS " + enum) })
		dom, domType := "", "int4"
		if !e.crdb { // CockroachDB has no domains
			dom = fmt.Sprintf("pgxw_pos_%d", os.Getpid())
			if _, err := db.Exec("CREATE DOMAIN " + dom + " AS int4 CHECK (VALUE > 0)"); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _, _ = db.Exec("DROP DOMAIN IF EXISTS " + dom) })
			domType = dom
		}
		table := newTable(t, db, "CREATE TABLE %s (ts timestamp, c char(5), vc varchar(3), n numeric(4,1), j jsonb, a int4[], e "+enum+", ea "+enum+"[], d "+domType+")")
		ins := "INSERT INTO " + table + " (ts, c, vc, n, j, a, e, ea, d) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)"
		want := []string{"timestamp", "bpchar", "varchar", "numeric", "jsonb", "int4[]", enum, enum + "[]", domType}
		for _, tx := range []bool{false, true} {
			got, err := describe(t, ctx, db, tx, ins, "SELECT ts FROM "+table+" WHERE n = $1 AND e = $2")
			if err != nil {
				t.Fatalf("tx=%v: %v", tx, err)
			}
			if len(got) != 2 || !slices.Equal(got[0], want) || !slices.Equal(got[1], []string{"numeric", enum}) {
				t.Fatalf("tx=%v: %q, want %q and [numeric %s]", tx, got, want, enum)
			}
			if _, err := describe(t, ctx, db, tx, "SELECT $1", "INSERT INTO "+table+" (nope) VALUES ($1)"); err == nil {
				t.Fatalf("tx=%v: describing invalid statements must fail", tx)
			}
		}
		// A built-in type without a fixed name stays unnamed (the runtime then does without the wire path).
		if !e.crdb {
			bits := newTable(t, db, "CREATE TABLE %s (b bit(3))")
			got, err := describe(t, ctx, db, false, "INSERT INTO "+bits+" (b) VALUES ($1)")
			if err != nil || len(got) != 1 || !slices.Equal(got[0], []string{""}) {
				t.Fatalf("bit(3): %q, %v", got, err)
			}
		}
	})
}
