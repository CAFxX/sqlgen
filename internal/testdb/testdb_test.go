package testdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"go.yaml.in/yaml/v3"
)

// fake is a server that records every statement with the DSN of the connection it came on. answer decides
// what a statement returns: rows of one column, or an error.
type fake struct {
	mu      sync.Mutex
	log     []string
	opened  []string
	answer  func(q string) ([]driver.Value, error)
	openErr func(dsn string) error
	endErr  error // of a result set, after its rows
	closing error // of closing a connection
}

func (f *fake) open(drv, dsn string) (*sql.DB, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.openErr != nil {
		if err := f.openErr(dsn); err != nil {
			return nil, err
		}
	}
	f.opened = append(f.opened, drv+" "+dsn)
	return sql.OpenDB(fakeConnector{f, dsn}), nil
}

// statements returns what was run so far, the run's id replaced, and forgets it.
func (f *fake) statements(m *Manager) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.log
	f.log = nil
	for i, s := range out {
		out[i] = strings.ReplaceAll(s, m.runID, "ID")
	}
	return out
}

func (f *fake) run(dsn, q string) ([]driver.Value, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	short := q
	switch q {
	case leftBehind:
		short = "LEFT?"
	case userSchemas:
		short = "SCHEMAS?"
	}
	f.log = append(f.log, dsn[strings.LastIndexByte(dsn, '/')+1:]+": "+short)
	if f.answer == nil {
		return nil, nil
	}
	return f.answer(short)
}

type fakeConnector struct {
	f   *fake
	dsn string
}

func (c fakeConnector) Connect(context.Context) (driver.Conn, error) { return fakeConn(c), nil }
func (c fakeConnector) Driver() driver.Driver                        { return nil }
func (c fakeConnector) Close() error                                 { return c.f.closing }

type fakeConn struct {
	f   *fake
	dsn string
}

func (c fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c fakeConn) Begin() (driver.Tx, error)           { return nil, errors.New("unused") }
func (c fakeConn) Close() error                        { return nil }

func (c fakeConn) ExecContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	_, err := c.f.run(c.dsn, q)
	return driver.ResultNoRows, err
}

func (c fakeConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	rows, err := c.f.run(c.dsn, q)
	if err != nil {
		return nil, err
	}
	return &fakeRows{rows, c.f.endErr}, nil
}

type fakeRows struct {
	left []driver.Value
	end  error
}

func (r *fakeRows) Columns() []string { return []string{"v"} }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if len(r.left) == 0 {
		if r.end != nil {
			return r.end
		}
		return io.EOF
	}
	dest[0], r.left = r.left[0], r.left[1:]
	return nil
}

// recorder stands for the test that calls Own: it keeps the reports and runs the cleanups when told.
type recorder struct {
	testing.TB
	fatal, errs []string
	cleanups    []func()
}

func (r *recorder) Helper()                   {}
func (r *recorder) Fatalf(f string, a ...any) { r.fatal = append(r.fatal, fmt.Sprintf(f, a...)) }
func (r *recorder) Errorf(f string, a ...any) { r.errs = append(r.errs, fmt.Sprintf(f, a...)) }
func (r *recorder) Cleanup(f func())          { r.cleanups = append(r.cleanups, f) }
func (r *recorder) end() {
	for _, f := range slices.Backward(r.cleanups) {
		f()
	}
	r.cleanups = nil
}

const pgDSN = "postgres://u@h:1/base?sslmode=disable"

func want(t *testing.T, what string, got []string, want ...string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s:\n got %q\nwant %q", what, got, want)
	}
}

func TestOwnCreatesAndDropsADatabasePerTest(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ engine, dsn, base, own, driver, drop string }{
		{"postgres18", pgDSN, "base?sslmode=disable", "postgres://u@h:1/sgt_ID_1?sslmode=disable", "pgx", " WITH (FORCE)"},
		{"cockroach", pgDSN, "base?sslmode=disable", "postgres://u@h:1/sgt_ID_1?sslmode=disable", "pgx", " CASCADE"},
		{"mariadb123", "u:p@tcp(h:1)/base", "base", "u:p@tcp(h:1)/sgt_ID_1", "mysql", ""},
		{"tidb", "u@tcp(h:1)/base?a=1", "base?a=1", "u@tcp(h:1)/sgt_ID_1?a=1", "mysql", ""},
	} {
		t.Run(c.engine, func(t *testing.T) {
			t.Parallel()
			f := &fake{}
			m := NewManager(f.open, false)
			r := &recorder{}
			own := m.Own(r, c.engine, c.dsn)
			if got := strings.ReplaceAll(own, m.runID, "ID"); got != c.own {
				t.Errorf("Own = %q, want %q", got, c.own)
			}
			want(t, "while the test runs", f.statements(m), c.base+": CREATE DATABASE sgt_ID_1")
			r.end()
			want(t, "when it ends", f.statements(m), c.base+": DROP DATABASE IF EXISTS sgt_ID_1"+c.drop)
			// the next test gets a database of its own over the same admin connection
			m.Own(r, c.engine, c.dsn)
			want(t, "next test", f.statements(m), c.base+": CREATE DATABASE sgt_ID_2")
			want(t, "connections", f.opened, c.driver+" "+c.dsn)
			if err := m.Close(); err != nil || len(r.fatal)+len(r.errs) != 0 {
				t.Errorf("Close = %v, reports %q %q", err, r.fatal, r.errs)
			}
		})
	}
}

// Whatever the interleaving of tests, no two that run at once share a pooled database, no more are created than
// ever ran at once, and Close drops every one.
func TestPooledDatabasesAreNeverShared(t *testing.T) {
	t.Parallel()
	for seed := range uint64(50) {
		rng := rand.New(rand.NewPCG(seed, 1))
		f := &fake{answer: func(q string) ([]driver.Value, error) {
			if q == "LEFT?" {
				return []driver.Value{int64(0)}, nil
			}
			return nil, nil
		}}
		m := NewManager(f.open, false)
		type test struct {
			r   *recorder
			own string
		}
		var running []test
		peak := 0
		for range 40 {
			if len(running) > 0 && rng.IntN(2) == 0 {
				i := rng.IntN(len(running))
				running[i].r.end()
				running = slices.Delete(running, i, i+1)
				continue
			}
			r := &recorder{}
			own := m.Own(r, "yugabyte", pgDSN)
			if slices.ContainsFunc(running, func(x test) bool { return x.own == own }) {
				t.Fatalf("seed %d: %s handed to two running tests", seed, own)
			}
			running = append(running, test{r, own})
			peak = max(peak, len(running))
		}
		for _, x := range running {
			x.r.end()
		}
		count := func(log []string, verb string) (n int) {
			for _, s := range log {
				if strings.Contains(s, verb) {
					n++
				}
			}
			return n
		}
		log := f.statements(m)
		if c, d := count(log, "CREATE DATABASE"), count(log, "DROP DATABASE"); c != peak || d != 0 {
			t.Fatalf("seed %d: %d created and %d dropped during the run, at most %d tests ran at once", seed, c, d, peak)
		}
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
		if d := count(f.statements(m), "DROP DATABASE"); d != peak {
			t.Fatalf("seed %d: Close dropped %d of %d databases", seed, d, peak)
		}
	}
}

func TestPooledDatabaseIsEmptiedForTheNextTest(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	for _, c := range []struct {
		name   string
		fail   string // statement that fails
		left   any    // what leftBehind finds
		endErr error
		ran    []string // after CREATE DATABASE
		report string
	}{
		{name: "clean", left: int64(0), ran: []string{"sgt_ID_1?sslmode=disable: LEFT?"}},
		{name: "dirty", left: int64(2), ran: []string{
			"sgt_ID_1?sslmode=disable: LEFT?", "sgt_ID_1?sslmode=disable: SCHEMAS?",
			"sgt_ID_1?sslmode=disable: DROP SCHEMA public, other CASCADE", "sgt_ID_1?sslmode=disable: CREATE SCHEMA public",
		}},
		{name: "cannot look", left: int64(0), fail: "LEFT?", report: "empty it: boom", ran: []string{
			"sgt_ID_1?sslmode=disable: LEFT?", "base?sslmode=disable: DROP DATABASE IF EXISTS sgt_ID_1 WITH (FORCE)",
		}},
		{name: "cannot list", left: int64(1), fail: "SCHEMAS?", report: "boom", ran: []string{
			"sgt_ID_1?sslmode=disable: LEFT?", "sgt_ID_1?sslmode=disable: SCHEMAS?",
			"base?sslmode=disable: DROP DATABASE IF EXISTS sgt_ID_1 WITH (FORCE)",
		}},
		{name: "list breaks off", left: int64(1), endErr: boom, report: "boom"},
		{name: "unreadable list", left: int64(1), report: "empty it", fail: "scan"},
		{name: "cannot drop", left: int64(1), fail: "DROP SCHEMA public, other CASCADE", report: "DROP SCHEMA public, other CASCADE: boom", ran: []string{
			"sgt_ID_1?sslmode=disable: LEFT?", "sgt_ID_1?sslmode=disable: SCHEMAS?",
			"sgt_ID_1?sslmode=disable: DROP SCHEMA public, other CASCADE",
			"base?sslmode=disable: DROP DATABASE IF EXISTS sgt_ID_1 WITH (FORCE)",
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			f := &fake{endErr: c.endErr, answer: func(q string) ([]driver.Value, error) {
				if q == c.fail {
					return nil, boom
				}
				switch q {
				case "LEFT?":
					return []driver.Value{c.left}, nil
				case "SCHEMAS?":
					if c.fail == "scan" {
						return []driver.Value{nil}, nil
					}
					return []driver.Value{"public", "other"}, nil
				}
				return nil, nil
			}}
			if c.endErr != nil {
				// only the schema list may break off: the count before it has one row, read without reaching the end
				f.endErr = c.endErr
			}
			m := NewManager(f.open, false)
			r := &recorder{}
			first := m.Own(r, "yugabyte", pgDSN)
			f.statements(m)
			r.end()
			ran := f.statements(m)
			if c.ran != nil {
				want(t, "release", ran, c.ran...)
			}
			if got := strings.Join(r.errs, "\n"); (c.report == "") != (got == "") || !strings.Contains(got, c.report) {
				t.Errorf("reports %q, want one with %q", got, c.report)
			}
			if reused := m.Own(r, "yugabyte", pgDSN) == first; reused != (c.report == "") {
				t.Errorf("database reused = %v after a release reporting %q", reused, c.report)
			}
		})
	}
}

func TestOwnReportsWhatFails(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	for _, c := range []struct {
		name, engine, dsn, want string
		f                       *fake
	}{
		{"unknown engine", "oracle", pgDSN, `unknown engine "oracle"`, &fake{}},
		{"cannot connect", "postgres18", pgDSN, "boom", &fake{openErr: func(string) error { return boom }}},
		{"cannot create", "postgres18", pgDSN, "CREATE DATABASE", &fake{answer: func(string) ([]driver.Value, error) { return nil, boom }}},
		{"DSN of another protocol", "mysql84", "nonsense", "has no /database", &fake{}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := &recorder{}
			if own := NewManager(c.f.open, false).Own(r, c.engine, c.dsn); len(r.fatal) != 1 || !strings.Contains(r.fatal[0], c.want) {
				t.Errorf("Own = %q, fatal = %q, want one containing %q", own, r.fatal, c.want)
			}
		})
	}
}

func TestEmptyingReportsAnUnusableDSNOrConnection(t *testing.T) {
	t.Parallel()
	f := &fake{openErr: func(dsn string) error {
		if strings.Contains(dsn, "sgt_") {
			return errors.New("no way in")
		}
		return nil
	}}
	m := NewManager(f.open, false)
	r := &recorder{}
	m.Own(r, "yugabyte", pgDSN)
	r.end()
	if len(r.errs) != 1 || !strings.Contains(r.errs[0], "no way in") {
		t.Errorf("reports %q", r.errs)
	}
	if err := m.empty(&server{family: yugabyte, dsn: "postgres://h:port/x"}, "y"); err == nil {
		t.Error("an unusable DSN was accepted")
	}
}

func TestSchemaChangesAreRetriedWhileTheyCollide(t *testing.T) {
	t.Parallel()
	conflicts := []string{
		"ERROR: could not serialize access due to concurrent update", "Restart read required at: ...",
		"The catalog snapshot used for this transaction has been invalidated: Catalog Version Mismatch",
	}
	i := 0
	f := &fake{answer: func(string) ([]driver.Value, error) {
		if i < len(conflicts) {
			i++
			return nil, errors.New(conflicts[i-1])
		}
		return nil, nil
	}}
	db, _ := f.open("pgx", pgDSN)
	defer db.Close()
	if err := retrySchemaChange(t.Context(), db, "Q"); err != nil || len(f.log) != len(conflicts)+1 {
		t.Errorf("err = %v after %d attempts", err, len(f.log))
	}
	// any other error is final, and so is a collision once the time is up
	f.log, f.answer = nil, func(string) ([]driver.Value, error) { return nil, errors.New("syntax error") }
	if err := retrySchemaChange(t.Context(), db, "Q"); err == nil || len(f.log) != 1 {
		t.Errorf("err = %v after %d attempts", err, len(f.log))
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.log, f.answer = nil, func(string) ([]driver.Value, error) {
		cancel()
		return nil, errors.New(conflicts[0])
	}
	if err := retrySchemaChange(ctx, db, "Q"); err == nil || !strings.Contains(err.Error(), conflicts[0]) {
		t.Errorf("err = %v", err)
	}
}

type tests func() int

func (f tests) Run() int { return f() }

func TestCloseDropsWhatIsPooledUnlessTold(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name  string
		keep  bool
		fail  bool
		drops int
		code  int // of a run whose tests returned 0
	}{
		{"drops", false, false, 1, 0},
		{"keeps", true, false, 0, 0},
		{"reports", false, true, 1, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			f := &fake{answer: func(q string) ([]driver.Value, error) {
				if q == "LEFT?" {
					return []driver.Value{int64(0)}, nil
				}
				if c.fail && strings.HasPrefix(q, "DROP DATABASE") {
					return nil, errors.New("stuck")
				}
				return nil, nil
			}}
			m := NewManager(f.open, c.keep)
			code := m.main(tests(func() int {
				r := &recorder{}
				m.Own(r, "yugabyte", pgDSN)
				r.end()
				f.statements(m)
				return 0
			}))
			if got := f.statements(m); code != c.code || len(got) != c.drops {
				t.Errorf("exit code %d, statements at the end %q", code, got)
			}
		})
	}
	// the tests' own exit code is kept
	if code := NewManager((&fake{}).open, false).main(tests(func() int { return 2 })); code != 2 {
		t.Errorf("exit code %d", code)
	}
}

func TestWithDatabase(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ engine, dsn, want string }{
		{"postgres15", "postgres://u:p%40w@127.0.0.1:5/old?sslmode=disable", "postgres://u:p%40w@127.0.0.1:5/own?sslmode=disable"},
		{"cockroach", "postgres://root@h:5", "postgres://root@h:5/own"},
		{"postgres18", "postgres://u@h/old?database=old&dbname=old&sslmode=disable", "postgres://u@h/own?sslmode=disable"},
		{"yugabyte", "host=h dbname=old", "host=h dbname=old dbname=own"},
		{"mysql97", "root:p/w?@tcp(127.0.0.1:5)/old", "root:p/w?@tcp(127.0.0.1:5)/own"},
		{"tidb", "root@tcp(h:5)/?parseTime=true&loc=Europe%2FRome", "root@tcp(h:5)/own?parseTime=true&loc=Europe%2FRome"},
	} {
		got, err := WithDatabase(c.engine, c.dsn, "own")
		if err != nil || got != c.want {
			t.Errorf("WithDatabase(%q) = %q, %v; want %q", c.dsn, got, err, c.want)
		}
		// naming a database again replaces the name (a keyword=value DSN appends, and the last one wins)
		if again, err := WithDatabase(c.engine, got, "own"); !strings.HasPrefix(c.dsn, "host=") && (err != nil || again != got) {
			t.Errorf("WithDatabase(%q) = %q, %v", got, again, err)
		}
	}
	for _, c := range []struct{ engine, dsn string }{{"postgres18", "postgres://h:port/db"}, {"mysql84", "tcp(h)"}, {"db2", pgDSN}} {
		if got, err := WithDatabase(c.engine, c.dsn, "own"); err == nil {
			t.Errorf("WithDatabase(%q, %q) = %q, want an error", c.engine, c.dsn, got)
		}
	}
}

// Every engine of the compose stack is known, with the protocol its DSN speaks.
func TestEveryComposeEngineIsKnown(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("../../docker-compose.yml")
	if err != nil {
		t.Fatal(err)
	}
	var compose struct {
		Services map[string]any `yaml:"services"`
	}
	if err := yaml.Unmarshal(raw, &compose); err != nil || len(compose.Services) == 0 {
		t.Fatalf("%d services, %v", len(compose.Services), err)
	}
	env, err := os.ReadFile("../../scripts/engines-env.sh")
	if err != nil {
		t.Fatal(err)
	}
	for engine := range compose.Services {
		_, after, ok := strings.Cut(string(env), "export SQLGEN_"+strings.ToUpper(engine)+"_DSN=\"")
		dsn, _, _ := strings.Cut(after, "\"\n")
		f, err := familyOf(engine)
		if !ok || err != nil || (f == mysql) == strings.HasPrefix(dsn, "postgres://") {
			t.Errorf("%s: family %v (%v), DSN %q", engine, f, err, dsn)
			continue
		}
		dsn = os.Expand(dsn, func(v string) string { _, def, _ := strings.Cut(v, ":-"); return def })
		own, err := WithDatabase(engine, dsn, "own")
		if err != nil {
			t.Errorf("%s: %v", engine, err)
		}
		if f != mysql {
			if u, err := url.Parse(own); err != nil || u.Path != "/own" {
				t.Errorf("%s: %q (%v)", engine, own, err)
			}
		} else if !strings.Contains(own, ")/own") {
			t.Errorf("%s: %q", engine, own)
		}
	}
}
