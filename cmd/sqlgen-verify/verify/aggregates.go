package verify

import (
	"context"
	"errors"
	"fmt"

	"github.com/CAFxX/sqlgen/internal/plan"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
)

// A statement that is split into chunks must not call an aggregate in its select list: it would return one
// row per chunk. The generator knows the built-in functions and takes the statement's scalar_functions: on
// trust; here the database's catalog is asked.

// calls reports the functions of a chunked statement that are aggregates in the database.
func (c *checker) calls(ctx context.Context, st *plan.Statement) error {
	for _, call := range st.Calls {
		agg, note, err := c.eng.aggregate(ctx, call)
		switch {
		case err != nil:
			return fmt.Errorf("%s: statement %s: %w", c.file, st.Name, err)
		case agg != "" && call.Attribute:
			c.add(Warning, st, nil, fmt.Sprintf("reads %s, and %s is an aggregate function over a row in the database: if there is no such column, PostgreSQL calls it, and a collection split into chunks returns one row per chunk", call.Written, agg))
		case agg != "" && call.Declared:
			c.add(Error, st, nil, fmt.Sprintf("scalar_functions lists %s, but %s is an aggregate function in the database: split into chunks, the statement would return one row per chunk (remove the entry)", call.Written, agg))
		case agg != "":
			c.add(Warning, st, nil, fmt.Sprintf("calls %s(), which sqlgen takes for the built-in function, but %s is an aggregate function in the database: if the call resolves to it, a collection split into chunks returns one row per chunk", call.Written, agg))
		case note != "" && call.Declared:
			c.add(Warning, st, nil, fmt.Sprintf("cannot check that %s, listed in scalar_functions, is not an aggregate: %s", call.Written, note))
		}
	}
	return nil
}

// aggregate looks call up in pg_proc: in its schema, or in the schemas of the search path.
func (e *pgEngine) aggregate(ctx context.Context, call plan.Call) (string, string, error) {
	var found string
	// takes_row: the types a row can be passed as: row types, some pseudo-types and the domains over them
	err := e.conn.QueryRow(ctx, `WITH RECURSIVE takes_row (oid) AS (
			SELECT oid FROM pg_catalog.pg_type
			WHERE typtype = 'c' OR typname IN ('record', 'any', 'anyelement', 'anynonarray', 'anycompatible', 'anycompatiblenonarray')
			UNION
			SELECT d.oid FROM pg_catalog.pg_type d JOIN takes_row b ON d.typbasetype = b.oid WHERE d.typtype = 'd'
		)
		SELECT n.nspname::text || '.' || p.proname::text
		FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
		WHERE p.proname = $1 AND p.prokind = 'a'
		AND CASE WHEN $2 IN ('', '?') THEN n.nspname = ANY(current_schemas(true)) ELSE n.nspname = $2 END
		-- x.name can call a user's aggregate of one argument that takes a row (the built-ins are the generator's)
		AND (NOT $3 OR n.nspname <> 'pg_catalog' AND p.pronargs = 1 AND p.proargtypes[0] IN (SELECT oid FROM takes_row))
		ORDER BY 1 LIMIT 1`, call.Name, call.Schema, call.Attribute).Scan(&found)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", nil
	}
	return found, "", err
}

// myAggregateSources are the catalogs of the MySQL family that hold user aggregates, each queried with the
// function's schema ("" for none) and name.
var myAggregateSources = []struct {
	table, query string
	qualified    bool // it also holds functions of a schema
}{
	// loadable functions (MySQL, MariaDB)
	{"mysql.func", "SELECT name FROM mysql.func WHERE ? = '' AND name = ? AND type = 'aggregate'", false},
	// functions registered by components and plugins (MySQL)
	{"performance_schema.user_defined_functions", "SELECT UDF_NAME FROM performance_schema.user_defined_functions WHERE ? = '' AND UDF_NAME = ? AND UDF_TYPE = 'aggregate'", false},
	// stored aggregate functions (MariaDB)
	{"mysql.proc", "SELECT CONCAT(db, '.', name) FROM mysql.proc WHERE db = COALESCE(NULLIF(?, ''), DATABASE()) AND name = ? AND type = 'FUNCTION' AND aggregate = 'GROUP'", true},
}

func (e *myEngine) aggregate(ctx context.Context, call plan.Call) (string, string, error) {
	if !call.Declared && call.Schema == "" {
		return "", "", nil // an unqualified built-in name always calls the built-in
	}
	var note string
	for _, src := range myAggregateSources {
		if call.Schema != "" && !src.qualified {
			continue
		}
		found, err := e.strings(ctx, src.query, call.Schema, call.Name)
		var me *mysql.MySQLError
		switch {
		case err == nil && len(found) > 0:
			return found[0], "", nil
		case err == nil:
		case !errors.As(err, &me):
			return "", "", err
		case me.Number == 1146 || me.Number == 1049 || me.Number == 1054:
			// the engine has no such table, database or column: it holds no such functions
		default:
			note = src.table + ": " + oneLine(err.Error())
		}
	}
	return "", note, nil
}

// strings runs a query of one text column.
func (e *myEngine) strings(ctx context.Context, query string, args ...any) ([]string, error) {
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

// aggregate looks call up in the functions of the connection (aggregates are of type a, or w when they can
// also be window functions).
func (e *liteEngine) aggregate(ctx context.Context, call plan.Call) (string, string, error) {
	found, err := e.strings(ctx, "SELECT name FROM pragma_function_list WHERE name = ? COLLATE NOCASE AND type IN ('a', 'w') LIMIT 1", call.Name)
	if err != nil || len(found) == 0 {
		return "", "", err
	}
	return found[0], "", nil
}
