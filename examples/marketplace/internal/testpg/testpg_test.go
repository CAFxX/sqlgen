package testpg

import (
	"database/sql"
	"strings"
	"testing"
)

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
