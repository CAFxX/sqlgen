package testpg

import (
	"database/sql"
	"strings"
	"testing"
	"testing/fstest"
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
