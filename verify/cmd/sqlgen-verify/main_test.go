package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const cleanYAML = `package: p
dialect: sqlite
statements:
  - name: Get
    kind: one
    sql: SELECT id:int64, name:string FROM t WHERE id = :id:int64
`

// one error (a nullable column into string) and one warning (a composite tie-breaker)
const findingsYAML = `package: p
dialect: sqlite
statements:
  - name: Nick
    kind: many
    sql: SELECT id:int64, nick:string FROM t
  - name: Page
    kind: many
    args: struct
    sql: SELECT a:int64, b:int64 FROM t ORDER BY :sort:sqlgen.Order(a, b)
`

const warningYAML = `package: p
dialect: sqlite
statements:
  - name: Page
    kind: many
    args: struct
    sql: SELECT a:int64, b:int64 FROM t ORDER BY :sort:sqlgen.Order(a, b)
`

// fixture writes the configurations and a SQLite database with table t into a temporary directory.
func fixture(t *testing.T) (dir, dsn string) {
	t.Helper()
	dir = t.TempDir()
	dsn = filepath.Join(dir, "db.sqlite")
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT NOT NULL, nick TEXT, a INTEGER NOT NULL, b INTEGER NOT NULL, UNIQUE (a, b))"); err != nil {
		t.Fatal(err)
	}
	for name, y := range map[string]string{"clean.yaml": cleanYAML, "findings.yaml": findingsYAML, "warning.yaml": warningYAML, "invalid.yaml": "package: p\n"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(y), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir, dsn
}

func TestRun(t *testing.T) {
	t.Parallel()
	dir, dsn := fixture(t)
	cfg := func(name string) string { return filepath.Join(dir, name) }
	for _, c := range []struct {
		name        string
		args        []string
		code        int
		out, errOut string
	}{
		{"clean", []string{"-config", cfg("clean.yaml"), "-dsn", dsn}, 0, "", "1 statement, 3 variants (3 prepared): 0 errors, 0 warnings"},
		{"findings", []string{"-config", cfg("findings.yaml"), "-dsn", dsn}, 2,
			cfg("findings.yaml") + ":6: error: Nick [base +1 more]: column nick can be NULL (t.nick) but declared string", "1 error, 1 warning"},
		{"warnings pass", []string{"-config", cfg("warning.yaml"), "-dsn", dsn}, 0, "warning: Page: the last sort column b (t.b) is unique only together with a", "0 errors, 1 warning"},
		{"strict", []string{"-strict", "-config", cfg("warning.yaml"), "-dsn", dsn}, 2, "warning: Page", "0 errors, 1 warning"},
		{"json", []string{"-json", "-config", cfg("findings.yaml"), "-dsn", dsn}, 2, `"line":6,"statement":"Nick","variant":"base +1 more","message":"column nick can be NULL`, ""},
		{"no dsn", []string{"-config", cfg("clean.yaml")}, 2, "", "-dsn is required"},
		{"positional", []string{"-dsn", dsn, "sqlgen.yaml"}, 2, "", `unexpected argument "sqlgen.yaml"`},
		{"bad flag", []string{"-nope"}, 2, "", "flag provided but not defined"},
		{"missing config", []string{"-config", cfg("none.yaml"), "-dsn", dsn}, 1, "", "sqlgen-verify: open"},
		{"invalid config", []string{"-config", cfg("invalid.yaml"), "-dsn", dsn}, 1, "", "invalid.yaml:1: dialect is required"},
		{"unreachable", []string{"-config", cfg("clean.yaml"), "-dsn", filepath.Join(dir, "no", "db")}, 1, "", "sqlgen-verify: "},
	} {
		t.Run(c.name, func(t *testing.T) {
			var out, errOut bytes.Buffer
			code := run(context.Background(), c.args, &out, &errOut)
			if code != c.code || !strings.Contains(out.String(), c.out) || !strings.Contains(errOut.String(), c.errOut) {
				t.Errorf("exit %d\nstdout: %s\nstderr: %s", code, out.String(), errOut.String())
			}
			if c.name == "json" {
				for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
					var m map[string]any
					if err := json.Unmarshal([]byte(line), &m); err != nil || m["file"] != cfg("findings.yaml") {
						t.Errorf("%q: %v", line, err)
					}
				}
			}
		})
	}
}

//sqlgen:serial replaces os.Args, os.Stdout, os.Stderr and exitFunc
func TestMain_(t *testing.T) {
	dir, dsn := fixture(t)
	var code int
	exitFunc = func(c int) { code = c }
	defer func() { exitFunc = os.Exit }()
	args := os.Args
	defer func() { os.Args = args }()
	stdout, stderr := os.Stdout, os.Stderr
	defer func() { os.Stdout, os.Stderr = stdout, stderr }()
	devNull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer devNull.Close()
	os.Stdout, os.Stderr = devNull, devNull
	os.Args = []string{"sqlgen-verify", "-config", filepath.Join(dir, "findings.yaml"), "-dsn", dsn}
	main()
	if code != 2 {
		t.Errorf("exit %d", code)
	}
}
