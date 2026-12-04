package verify

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
)

// catalog is a database that answers every query with the same rows, and fails where told to.
type catalog struct {
	rows    [][]driver.Value
	nextErr error // after the last row
}

func (c catalog) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c catalog) Driver() driver.Driver                        { return nil }
func (c catalog) Prepare(string) (driver.Stmt, error)          { return nil, errors.New("not implemented") }
func (c catalog) Begin() (driver.Tx, error)                    { return nil, errors.New("not implemented") }
func (c catalog) Close() error                                 { return nil }

func (c catalog) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &catalogRows{catalog: c}, nil
}

type catalogRows struct {
	catalog
	next int
}

func (r *catalogRows) Columns() []string {
	if len(r.rows) == 0 {
		return []string{"a"}
	}
	return make([]string, len(r.rows[0]))
}

func (r *catalogRows) Close() error { return nil }

func (r *catalogRows) Next(dest []driver.Value) error {
	if r.next < len(r.rows) {
		copy(dest, r.rows[r.next])
		r.next++
		return nil
	}
	if r.nextErr != nil {
		return r.nextErr
	}
	return io.EOF
}

func catalogEngine(t *testing.T, c catalog) *liteEngine {
	t.Helper()
	db := sql.OpenDB(c)
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	e := &liteEngine{db: db, conn: conn, tables: map[string][]liteCol{}}
	t.Cleanup(e.close)
	return e
}

// A catalog read that fails part way is an error, never a shorter answer: nothing of it is cached or used.
func TestSQLiteCatalogReadFailures(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	broken := errors.New("the catalog broke")
	column := []driver.Value{int64(0), "a", "TEXT", int64(1), nil, int64(0)}
	for _, tc := range []struct {
		name string
		catalog
		want string
	}{
		{"a row that does not scan", catalog{rows: [][]driver.Value{{nil, nil, nil, nil, nil, nil}}}, "converting"},
		{"a failure between rows", catalog{rows: [][]driver.Value{column}, nextErr: broken}, broken.Error()},
	} {
		e := catalogEngine(t, tc.catalog)
		if col, err := e.tableCol(ctx, "t", "a"); err == nil || !strings.Contains(err.Error(), tc.want) || col != nil {
			t.Errorf("tableCol, %s: %v, %v", tc.name, col, err)
		}
		if len(e.tables) != 0 {
			t.Errorf("tableCol, %s: cached %v", tc.name, e.tables)
		}
	}
	for _, tc := range []struct {
		name string
		catalog
		want string
	}{
		{"a row that does not scan", catalog{rows: [][]driver.Value{{"a"}, {nil}}}, "converting"},
		{"a failure between rows", catalog{rows: [][]driver.Value{{"a"}}, nextErr: broken}, broken.Error()},
	} {
		e := catalogEngine(t, tc.catalog)
		if _, err := e.strings(ctx, "q"); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("strings, %s: err = %v", tc.name, err)
		}
		if keys, err := e.uniqueKeys(ctx, origin{table: "t", column: "a"}); err == nil || keys != nil {
			t.Errorf("uniqueKeys, %s: %q, %v", tc.name, keys, err)
		}
	}
}

// The unique keys of a SQLite table are its primary key, when it has one, and its unique indexes that are not
// partial.
func TestSQLiteUniqueKeys(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	eng, err := openSQLite(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	e := eng.(*liteEngine)
	t.Cleanup(e.close)
	if _, err := e.conn.ExecContext(ctx, `
		CREATE TABLE heap (a INTEGER, b TEXT);
		CREATE TABLE pair (a INTEGER, b TEXT, c TEXT, PRIMARY KEY (c, a));
		CREATE UNIQUE INDEX pair_b ON pair (b);
		CREATE UNIQUE INDEX pair_ab ON pair (a, b);
		CREATE UNIQUE INDEX pair_partial ON pair (c) WHERE b = 'x';
		CREATE INDEX pair_plain ON pair (a);`); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		table string
		want  []string
	}{
		{"heap", nil},
		// the primary key's columns, as the table lists them, and each unique index (the primary key has its own)
		{"pair", []string{"a,b", "a,c", "b", "c,a"}},
	} {
		if _, err := e.tableCol(ctx, tc.table, "a"); err != nil {
			t.Fatal(err)
		}
		keys, err := e.uniqueKeys(ctx, origin{table: tc.table, column: "a"})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, k := range keys {
			got = append(got, strings.Join(k, ","))
		}
		slices.Sort(got)
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: unique keys %q, want %q", tc.table, got, tc.want)
		}
	}
}
