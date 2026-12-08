package testpg

import (
	"context"
	"database/sql"
	"os"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5"
)

// A template that a killed run left behind is not copied once the code that migrates has changed.
func TestTheTemplateIsNamedByTheMigratingCode(t *testing.T) {
	t.Parallel()
	name := func(edited string) string {
		t.Helper()
		code := fstest.MapFS{"bootstrap/bootstrap.go": {Data: []byte("a")},
			"migrate/migrate.go": {Data: []byte("b")}}
		if edited != "" {
			code[edited] = &fstest.MapFile{Data: []byte("changed")}
		}
		n, err := templateName(code)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	was := name("")
	if name("") != was {
		t.Fatal("the same code has two names")
	}
	for _, file := range []string{"bootstrap/bootstrap.go", "migrate/migrate.go",
		"migrate/new.go"} {
		if name(file) == was {
			t.Errorf("a change of %s leaves the name", file)
		}
	}
	if _, err := templateName(fstest.MapFS{"bootstrap/bootstrap.go": {}}); err == nil {
		t.Error("named without the sources of internal/migrate")
	}
}

// A database that cannot be dropped is reported by name, so that what a run leaves on the server is
// known.
func TestDropReportsTheDatabaseLeftBehind(t *testing.T) {
	t.Parallel()
	// nothing listens on port 1
	admin, err := sql.Open("pgx", "postgres://127.0.0.1:1/none?connect_timeout=5")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	err = (&DB{Name: "mkt_test_unreachable", admin: admin}).drop()
	if err == nil || !strings.Contains(err.Error(), "mkt_test_unreachable is left behind") {
		t.Fatalf("drop = %v", err)
	}
}

// Of what pgx sends, Turns counts the round trips that run a statement, not those that connect,
// ping or prepare; and it tells each transaction by what it sent. The round-trip budgets rest on
// this being so whatever pgx a build uses.
func TestTurnsCountWhatRunsAStatement(t *testing.T) {
	t.Parallel()
	dsn := os.Getenv(EnvDSN)
	if dsn == "" {
		t.Skipf("%s is not set", EnvDSN)
	}
	cfg, err := pgx.ParseConfig(dsn) // only read from: nothing is created on the server
	if err != nil {
		t.Fatal(err)
	}
	turns := new(Turns)
	turns.count(&cfg.Config)
	ctx := context.Background()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(ctx) })
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(conn.Ping(ctx))
	_, err = conn.Prepare(ctx, "echo", "SELECT $1::text")
	must(err)
	if n := turns.Count(); n != 0 {
		t.Fatalf("connecting, a ping and a prepare counted %d turns", n)
	}

	mark := turns.Mark()
	var got string
	tx, err := conn.Begin(ctx)
	must(err)
	must(tx.QueryRow(ctx, "echo", "inside").Scan(&got))
	must(tx.Rollback(ctx))
	// a statement of its own, prepared on its way
	must(conn.QueryRow(ctx, "SELECT $1::text || ''", "alone").Scan(&got))
	turns.Await(t, mark, "alone")
	for names, want := range map[[2]string]int64{
		{"inside", "inside"}: 3, // the transaction's BEGIN and ROLLBACK with it
		{"alone", "alone"}:   1,
		{"inside", "alone"}:  4,
		{"absent", "absent"}: 0,
	} {
		if n := turns.Naming(mark, names[0], names[1]); n != want {
			t.Errorf("%q: %d turns, want %d", names, n, want)
		}
	}
	if n := turns.Count(); n != 4 {
		t.Errorf("%d turns in all, want 4", n)
	}
}
