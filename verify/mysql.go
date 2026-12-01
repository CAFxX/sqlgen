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
// is only prepared. Parameters are untyped on these engines. The table column a result column reads is
// resolved from its declared expression, the statement's FROM / JOIN clauses and information_schema.
type myEngine struct {
	db     *sql.DB
	conn   *sql.Conn
	tables map[string]myColumns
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
	return &myEngine{db: db, conn: conn, tables: map[string]myColumns{}}, nil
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

func (e *myEngine) describe(ctx context.Context, st *plan.Statement, v *plan.Variant, r *plan.Render) (*description, error) {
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
	d, err := e.run(ctx, st, r)
	if err != nil || !d.colsKnown {
		return d, err
	}
	// The NOT NULL flag of the result metadata is not used: it is conservative for expressions (MOD(x, 2), the
	// SUM of a group) and MariaDB drops it from every column of a query with a window function. A column
	// declared as a plain column reference gets its table column's nullability instead, like on the other
	// engines.
	if v != nil && len(v.Columns) == len(d.cols) {
		for k, ci := range v.Columns {
			if err := e.origin(ctx, r.SQL, st.Columns[ci].Expr, &d.cols[k]); err != nil {
				return nil, err
			}
		}
	}
	return d, nil
}

// myColumns maps the lower-cased column names of a table to whether they are nullable (nil: no such table).
type myColumns map[string]bool

// table reads a table's columns from information_schema, cached.
func (e *myEngine) table(ctx context.Context, name string) (myColumns, error) {
	if cols, ok := e.tables[name]; ok {
		return cols, nil
	}
	rows, err := e.conn.QueryContext(ctx, `SELECT COLUMN_NAME, IS_NULLABLE FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?`, name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var cols myColumns
	for rows.Next() {
		var col, isNullable string
		if err := rows.Scan(&col, &isNullable); err != nil {
			return nil, err
		}
		if cols == nil {
			cols = myColumns{}
		}
		cols[strings.ToLower(col)] = isNullable == "YES"
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	e.tables[name] = cols
	return cols, nil
}

// origin sets the origin and nullability of a result column declared as expr, a plain column reference
// (otherwise it stays unknown): a qualified one names its table through the FROM / JOIN aliases of sql, an
// unqualified one must be a column of exactly one of the FROM / JOIN tables (a CTE or derived table is not a
// table: it has no information_schema entry).
func (e *myEngine) origin(ctx context.Context, sql, expr string, col *column) error {
	m := identExprRE.FindStringSubmatch(strings.TrimSpace(expr))
	if m == nil {
		return nil
	}
	name := unquoteIdent(m[2])
	aliases, tables := tableRefs(sql)
	if m[1] != "" {
		t, ok := aliases[strings.ToLower(unquoteIdent(m[1]))]
		if !ok {
			return nil
		}
		tables = []string{t}
	}
	found, isNullable := "", false
	for _, t := range tables {
		cols, err := e.table(ctx, t)
		if err != nil {
			return err
		}
		if n, ok := cols[strings.ToLower(name)]; ok {
			if found != "" && found != t {
				return nil // ambiguous
			}
			found, isNullable = t, n
		}
	}
	if found == "" {
		return nil
	}
	col.origin = origin{table: found, column: name}
	col.null = notNull
	if isNullable {
		col.null = nullable
	}
	return nil
}

// run executes r in a transaction that it rolls back, and describes its result columns' names and types.
func (e *myEngine) run(ctx context.Context, st *plan.Statement, r *plan.Render) (*description, error) {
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
	// Every argument is a value of its type, not NULL: an INSERT cannot store NULL into a NOT NULL column,
	// TiDB rejects LIMIT NULL, and MariaDB answers a DELETE whose WHERE is NULL without a result set (so
	// without its RETURNING columns).
	args := make([]any, len(r.Args))
	for i, a := range r.Args {
		args[i] = sampleValue(a.GoType)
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
	if len(cts) == 0 { // MariaDB answers a DELETE / UPDATE ... RETURNING whose WHERE is NULL without a result set
		return &description{note: "result columns not checked: running it with placeholder values (rolled back) returned no result set"}, nil
	}
	d := &description{colsKnown: true}
	for _, ct := range cts {
		scale := -1
		if _, s, ok := ct.DecimalSize(); ok {
			scale = int(s)
		}
		d.cols = append(d.cols, column{name: ct.Name(), typ: mysqlType(ct.DatabaseTypeName(), scale)})
	}
	return d, nil
}

// sampleValue is a value of Go type t (nil for a type of the user's).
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
