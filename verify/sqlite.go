package verify

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/CAFxX/sqlgen/internal/plan"
	"modernc.org/sqlite"
)

// liteEngine describes statements on SQLite through modernc.org/sqlite's ColumnInfo, which prepares a
// statement without running it and reports each result column's declared type and the table column it
// reads; PRAGMA table_info tells that column's NOT NULL. Parameters are untyped.
type liteEngine struct {
	db     *sql.DB
	conn   *sql.Conn
	tables map[string][]liteCol // PRAGMA table_info, by table
}

type liteCol struct {
	name    string
	decl    string
	notNull bool
	pk      int
}

type columnInfoer interface {
	ColumnInfo(query string) ([]sqlite.ColumnInfo, error)
}

func openSQLite(ctx context.Context, dsn string) (engine, error) {
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err // unreachable: the driver is registered
	}
	conn, err := db.Conn(ctx)
	if err == nil {
		err = conn.PingContext(ctx)
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return &liteEngine{db: db, conn: conn, tables: map[string][]liteCol{}}, nil
}

func (e *liteEngine) family() family { return famSQLite }

func (e *liteEngine) close() {
	_ = e.conn.Close()
	_ = e.db.Close()
}

func (e *liteEngine) describe(ctx context.Context, _ *plan.Statement, r *plan.Render) (*description, error) {
	var info []sqlite.ColumnInfo
	err := e.conn.Raw(func(dc any) error {
		var err error
		info, err = dc.(columnInfoer).ColumnInfo(r.SQL)
		return err
	})
	if err != nil {
		var se *sqlite.Error
		if errors.As(err, &se) {
			return nil, &errSQL{err}
		}
		return nil, err
	}
	d := &description{colsKnown: true}
	for _, ci := range info {
		col := column{name: ci.Name, typ: sqliteType(ci.DeclType)}
		if ci.TableName != "" && ci.OriginName != "" {
			tc, err := e.tableCol(ctx, ci.TableName, ci.OriginName)
			if err != nil {
				return nil, err
			}
			if tc != nil {
				col.origin = origin{table: ci.TableName, column: ci.OriginName}
				col.null = nullable
				// SQLite lets a PRIMARY KEY column other than an INTEGER PRIMARY KEY hold NULL (a historical
				// quirk no schema relies on): a primary key column counts as NOT NULL
				if tc.notNull || tc.pk > 0 {
					col.null = notNull
				}
			}
		}
		d.cols = append(d.cols, col)
	}
	return d, nil
}

// tableCol looks up a column of PRAGMA table_info(table), cached per table.
func (e *liteEngine) tableCol(ctx context.Context, table, column string) (*liteCol, error) {
	cols, ok := e.tables[table]
	if !ok {
		rows, err := e.conn.QueryContext(ctx, fmt.Sprintf("PRAGMA table_info(%q)", table))
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var c liteCol
			var cid int
			var dflt sql.NullString
			if err := rows.Scan(&cid, &c.name, &c.decl, &c.notNull, &dflt, &c.pk); err != nil {
				_ = rows.Close()
				return nil, err
			}
			cols = append(cols, c)
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		e.tables[table] = cols
	}
	for i := range cols {
		if strings.EqualFold(cols[i].name, column) {
			return &cols[i], nil
		}
	}
	return nil, nil
}

// resolve: ColumnInfo reports every origin SQLite knows.
func (e *liteEngine) resolve(context.Context, *plan.Render, *description, []int, []string) error {
	return nil
}

func (e *liteEngine) uniqueKeys(ctx context.Context, col origin) ([][]string, error) {
	var keys [][]string
	var pk []string
	for _, c := range e.tables[col.table] { // filled by describe
		if c.pk > 0 {
			pk = append(pk, c.name)
		}
	}
	if len(pk) > 0 {
		keys = append(keys, pk)
	}
	names, err := e.strings(ctx, fmt.Sprintf("SELECT name FROM pragma_index_list(%q) WHERE \"unique\" AND NOT partial", col.table))
	if err != nil {
		return nil, err
	}
	for _, n := range names {
		key, err := e.strings(ctx, "SELECT COALESCE(name, '') FROM pragma_index_info(?) ORDER BY seqno", n)
		if err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, nil
}

// strings runs a query of one text column.
func (e *liteEngine) strings(ctx context.Context, query string, args ...any) ([]string, error) {
	rows, err := e.conn.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}
