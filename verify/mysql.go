package verify

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/CAFxX/sqlgen/internal/plan"
	"github.com/go-sql-driver/mysql"
)

// myEngine describes statements on MySQL, MariaDB and TiDB. A prepared statement of the MySQL protocol
// reports no usable result metadata through go-sql-driver/mysql, so a statement that returns rows (a SELECT,
// or MariaDB's INSERT / DELETE ... RETURNING) is executed with placeholder values inside a transaction that
// is always rolled back, and described from its result metadata (type, NOT NULL flag); any other statement
// is only prepared. Parameters are untyped on these engines. The table a sort column reads is resolved from
// the statement's FROM / JOIN clauses and information_schema.
type myEngine struct {
	db   *sql.DB
	conn *sql.Conn
}

func openMySQL(ctx context.Context, dsn string) (engine, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, err // unreachable: ParseDSN validated the configuration
	}
	db := sql.OpenDB(connector)
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return &myEngine{db: db, conn: conn}, nil
}

func (e *myEngine) family() family { return famMySQL }

func (e *myEngine) close() {
	_ = e.conn.Close()
	_ = e.db.Close()
}

func myErr(err error) error {
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		return &errSQL{err}
	}
	return err
}

func (e *myEngine) describe(ctx context.Context, st *plan.Statement, r *plan.Render) (*description, error) {
	if len(st.Columns) == 0 || st.Verb == "" {
		stmt, err := e.conn.PrepareContext(ctx, r.SQL)
		if err != nil {
			return nil, myErr(err)
		}
		_ = stmt.Close()
		d := &description{}
		if len(st.Columns) > 0 {
			d.note = "result columns not checked: only SELECT and INSERT / UPDATE / DELETE ... RETURNING statements are run"
		}
		return d, nil
	}
	tx, err := e.conn.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.PrepareContext(ctx, r.SQL)
	if err != nil {
		return nil, myErr(err)
	}
	defer func() { _ = stmt.Close() }()
	// A SELECT runs with NULL arguments, which match no row. A data-modifying statement gets a value of each
	// argument's type: an INSERT must not store NULL into a NOT NULL column, and MariaDB answers a DELETE whose
	// WHERE is NULL without a result set (so without its RETURNING columns).
	args := make([]any, len(r.Args))
	if st.Verb != "select" {
		for i, a := range r.Args {
			args[i] = sampleValue(a.GoType)
		}
	}
	rows, err := stmt.QueryContext(ctx, args...)
	if err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) {
			return &description{note: "result columns not checked: running it with placeholder values (rolled back) failed: " + oneLine(err.Error())}, nil
		}
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	cts, err := rows.ColumnTypes()
	if err != nil {
		return nil, err
	}
	d := &description{colsKnown: true}
	for _, ct := range cts {
		scale := -1
		if _, s, ok := ct.DecimalSize(); ok {
			scale = int(s)
		}
		col := column{name: ct.Name(), typ: mysqlType(ct.DatabaseTypeName(), scale), null: nullUnknown, exprNull: true}
		if n, ok := ct.Nullable(); ok {
			col.null = notNull
			if n {
				col.null = nullable
			}
		}
		d.cols = append(d.cols, col)
	}
	return d, nil
}

// sampleValue is a value of Go type t that an INSERT can store (MySQL rejects NULL in a NOT NULL column).
func sampleValue(t string) any {
	g := parseGoType(t)
	switch g.class {
	case clInt:
		return 1
	case clFloat:
		return 1.5
	case clString:
		return "x"
	case clBytes, clJSON:
		return []byte("{}")
	case clBool:
		return true
	case clTime:
		return time.Date(2000, 1, 2, 3, 4, 5, 0, time.UTC)
	}
	return nil
}

func (e *myEngine) resolve(ctx context.Context, r *plan.Render, d *description, cols []int, exprs []string) error {
	return resolveFromSQL(r.SQL, d, cols, exprs, func(tables []string, column string) (string, error) {
		var found []string
		for _, t := range tables {
			var n int
			err := e.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.COLUMNS
				WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?`, t, column).Scan(&n)
			if err != nil {
				return "", err
			}
			if n > 0 {
				found = append(found, t)
			}
		}
		if len(found) == 1 {
			return found[0], nil
		}
		return "", nil
	})
}

func (e *myEngine) uniqueKeys(ctx context.Context, col origin) ([][]string, error) {
	rows, err := e.conn.QueryContext(ctx, `SELECT INDEX_NAME, COLUMN_NAME FROM information_schema.STATISTICS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND NON_UNIQUE = 0 ORDER BY INDEX_NAME, SEQ_IN_INDEX`, col.table)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var keys [][]string
	prev := ""
	for rows.Next() {
		var name string
		var c sql.NullString // NULL for a functional key part
		if err := rows.Scan(&name, &c); err != nil {
			return nil, err
		}
		if len(keys) == 0 || name != prev {
			keys = append(keys, nil)
		}
		prev = name
		keys[len(keys)-1] = append(keys[len(keys)-1], c.String)
	}
	return keys, rows.Err()
}

// tableRefRE matches a table reference after FROM or JOIN: the table (optionally schema-qualified,
// optionally quoted) and its alias.
var tableRefRE = regexp.MustCompile("(?i)\\b(?:from|join)\\s+((?:[A-Za-z_][\\w$]*|`[^`]+`|\"[^\"]+\")(?:\\.(?:[A-Za-z_][\\w$]*|`[^`]+`|\"[^\"]+\"))?)(?:\\s+(?:as\\s+)?([A-Za-z_][\\w$]*))?")

// notAlias are words that can follow a table reference without being its alias.
var notAlias = map[string]bool{
	"where": true, "join": true, "inner": true, "left": true, "right": true, "full": true, "cross": true, "natural": true,
	"on": true, "using": true, "group": true, "order": true, "limit": true, "having": true, "union": true, "window": true,
	"for": true, "offset": true, "returning": true, "set": true, "straight_join": true, "lock": true, "outer": true,
	"intersect": true, "except": true, "values": true, "use": true, "force": true, "ignore": true, "partition": true,
}

// tableRefs maps every alias (and every unaliased table name) of sql's FROM / JOIN clauses to its table.
func tableRefs(sql string) (aliases map[string]string, tables []string) {
	aliases = map[string]string{}
	for _, m := range tableRefRE.FindAllStringSubmatch(sql, -1) {
		table := unquoteIdent(m[1])
		if i := strings.LastIndexByte(table, '.'); i >= 0 {
			table = table[i+1:]
		}
		if strings.EqualFold(table, "select") || strings.EqualFold(table, "lateral") || strings.EqualFold(table, "dual") {
			continue // a derived table: its columns are not a table's
		}
		tables = append(tables, table)
		aliases[strings.ToLower(table)] = table
		if a := m[2]; a != "" && !notAlias[strings.ToLower(a)] {
			aliases[strings.ToLower(a)] = table
		}
	}
	return aliases, tables
}

func unquoteIdent(s string) string {
	var b strings.Builder
	for _, part := range strings.Split(s, ".") {
		if b.Len() > 0 {
			b.WriteByte('.')
		}
		b.WriteString(strings.Trim(part, "`\""))
	}
	return b.String()
}

// identExprRE matches a column reference: a column, optionally qualified by a table or alias.
var identExprRE = regexp.MustCompile("^(?:([A-Za-z_][\\w$]*|`[^`]+`|\"[^\"]+\")\\.)?([A-Za-z_][\\w$]*|`[^`]+`|\"[^\"]+\")$")

// resolveFromSQL sets the origin of the result columns at positions cols whose declared expression is a
// plain column reference: lookup returns the one table of the candidates (the aliased table of a qualified
// reference, every FROM / JOIN table of an unqualified one) that has the column, or "".
func resolveFromSQL(sql string, d *description, cols []int, exprs []string, lookup func(tables []string, column string) (string, error)) error {
	aliases, tables := tableRefs(sql)
	for j, k := range cols {
		if d.cols[k].origin.known() {
			continue
		}
		m := identExprRE.FindStringSubmatch(strings.TrimSpace(exprs[j]))
		if m == nil {
			continue
		}
		col := unquoteIdent(m[2])
		cands := tables
		if m[1] != "" {
			t, ok := aliases[strings.ToLower(unquoteIdent(m[1]))]
			if !ok {
				continue
			}
			cands = []string{t}
		}
		// the lookup also proves that the table exists (a CTE or derived table is not one)
		table, err := lookup(cands, col)
		if err != nil {
			return err
		}
		if table != "" {
			d.cols[k].origin = origin{table: table, column: col}
		}
	}
	return nil
}
