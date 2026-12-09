package testpg

import (
	"context"
	"database/sql"
	"encoding/binary"
	"os"
	"slices"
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
	if err := turns.count(&cfg.Config); err != nil {
		t.Fatal(err)
	}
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
	if n, setups, pings := turns.Count(), turns.Setups(), turns.Pings(); n != 0 || setups != 1 ||
		pings != 1 {
		t.Fatalf("connecting, a ping and a prepare: %d turns, %d setups, %d pings; want 0, 1, 1",
			n, setups, pings)
	}
	if again := turns.Repeated(); len(again) != 0 {
		t.Fatalf("a first setup is repeated: %q", again)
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
	if n := turns.Setups(); n != 2 { // "echo", and the statement of its own
		t.Errorf("%d setups, want 2", n)
	}
	// the same statement set up again on this connection, under another name
	_, err = conn.Prepare(ctx, "echo again", "SELECT $1::text")
	must(err)
	if again := turns.Repeated(); !slices.Equal(again, []string{"SELECT $1::text"}) {
		t.Errorf("repeated %q, want the statement set up twice", again)
	}
}

// A message is its type, its length (itself included) and its body.
func message(typ byte, body ...string) []byte {
	b := strings.Join(body, "\x00") + "\x00"
	m := append([]byte{typ, 0, 0, 0, 0}, b...)
	binary.BigEndian.PutUint32(m[1:], uint32(len(m)-1))
	return m
}

func TestClassifyTellsWhatATurnDoes(t *testing.T) {
	t.Parallel()
	join := func(parts ...[]byte) []byte { return slices.Concat(parts...) }
	for name, c := range map[string]struct {
		sent   []byte
		kind   kind
		parsed []string
	}{
		"nothing":       {nil, other, nil},
		"startup":       {[]byte{0, 0, 0, 8, 4, 210, 22, 47}, other, nil},
		"password":      {message('p', "secret"), other, nil},
		"execute":       {join(message('B', "", ""), message('E', ""), message('S')), runs, nil},
		"simple query":  {message('Q', "SELECT 1"), runs, nil},
		"ping":          {message('Q', "-- ping"), pings, nil},
		"a ping's name": {message('Q', "-- ping 2"), runs, nil},
		"prepare": {join(message('P', "s1", "SELECT $1"), message('D', "S"), message('S')),
			sets, []string{"SELECT $1"}},
		"describe of an unnamed statement": {join(message('P', "", "SELECT 7"),
			message('D', "S"), message('S')), sets, []string{"SELECT 7"}},
		"close": {join(message('C', "S"), message('S')), sets, nil},
		"parse with its execute": {join(message('P', "", "SELECT 7"), message('B', "", ""),
			message('E', ""), message('S')), runs, nil},
		"cut off":          {message('E', "")[:3], other, nil},
		"length too large": {[]byte{'E', 255, 255, 255, 255, 0}, runs, nil},
	} {
		got, parsed := classify(c.sent)
		if got != c.kind || !slices.Equal(parsed, c.parsed) {
			t.Errorf("%s: %v %q, want %v %q", name, got, parsed, c.kind, c.parsed)
		}
	}
}

// A connection that may be encrypted would be counted as silent: it is refused.
func TestCountRefusesAnEncryptedConnection(t *testing.T) {
	t.Parallel()
	for mode, refused := range map[string]bool{"disable": false, "require": true, "prefer": true,
		"allow": true, "verify-full": true} {
		cfg, err := pgx.ParseConfig("postgres://u@127.0.0.1:1/d?sslmode=" + mode)
		if err != nil {
			t.Fatal(err)
		}
		if err := new(Turns).count(&cfg.Config); (err != nil) != refused {
			t.Errorf("sslmode=%s: %v, refused %v", mode, err, refused)
		}
	}
}
