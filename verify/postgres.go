package verify

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/CAFxX/sqlgen/internal/plan"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// pgEngine describes statements on PostgreSQL, CockroachDB and YugabyteDB: a Parse/Describe of the unnamed
// statement (nothing is executed) reports the parameter types and, per result column, its type and the
// table column it reads (table OID and attribute number), whose NOT NULL the catalog tells.
type pgEngine struct {
	conn  *pgx.Conn
	types map[uint32]pgTypeInfo
	attrs map[[2]uint32]pgAttr
}

type pgTypeInfo struct {
	name    string
	typtype byte
}

type pgAttr struct {
	table, column string
	notNull       bool
	isTable       bool // an ordinary or partitioned table (a view's columns say nothing about NULLs)
}

func openPostgres(ctx context.Context, dsn string) (engine, error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, err
	}
	return &pgEngine{conn: conn, types: map[uint32]pgTypeInfo{}, attrs: map[[2]uint32]pgAttr{}}, nil
}

func (e *pgEngine) family() family { return famPostgres }

func (e *pgEngine) close() { _ = e.conn.Close(context.Background()) }

func pgErr(err error) error {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return &errSQL{err}
	}
	return err
}

func (e *pgEngine) describe(ctx context.Context, _ *plan.Statement, r *plan.Render) (*description, error) {
	sd, err := e.conn.PgConn().Prepare(ctx, "", r.SQL, nil)
	if err != nil {
		return nil, pgErr(err)
	}
	d := &description{colsKnown: true, paramsKnown: true}
	for _, oid := range sd.ParamOIDs {
		t, err := e.typeOf(ctx, oid, -1)
		if err != nil {
			return nil, err
		}
		d.params = append(d.params, t)
	}
	for _, f := range sd.Fields {
		t, err := e.typeOf(ctx, f.DataTypeOID, f.TypeModifier)
		if err != nil {
			return nil, err
		}
		col := column{name: f.Name, typ: t}
		if f.TableOID != 0 && f.TableAttributeNumber > 0 {
			a, err := e.attr(ctx, f.TableOID, f.TableAttributeNumber)
			if err != nil {
				return nil, err
			}
			if a.isTable {
				col.origin = origin{table: a.table, column: a.column, tableKey: f.TableOID, columnKey: f.TableAttributeNumber}
				col.null = nullable
				if a.notNull {
					col.null = notNull
				}
			}
		}
		d.cols = append(d.cols, col)
	}
	return d, nil
}

// typeOf classifies a type OID (a domain by its base type), cached.
func (e *pgEngine) typeOf(ctx context.Context, oid uint32, typmod int32) (sqlType, error) {
	ti, ok := e.types[oid]
	if !ok {
		var name, base string
		var typtype string
		err := e.conn.QueryRow(ctx, `SELECT t.typname::text, t.typtype::text, COALESCE(b.typname::text, '')
			FROM pg_type t LEFT JOIN pg_type b ON t.typtype = 'd' AND b.oid = t.typbasetype WHERE t.oid = $1`, oid).Scan(&name, &typtype, &base)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			name, typtype = "oid "+strconv.FormatUint(uint64(oid), 10), "?"
		case err != nil:
			return sqlType{}, err
		}
		if base != "" {
			name = base
		}
		ti = pgTypeInfo{name: name, typtype: typtype[0]}
		e.types[oid] = ti
	}
	return pgType(ti.name, ti.typtype, typmod), nil
}

// attr looks up a table column, cached.
func (e *pgEngine) attr(ctx context.Context, table uint32, num uint16) (pgAttr, error) {
	key := [2]uint32{table, uint32(num)}
	if a, ok := e.attrs[key]; ok {
		return a, nil
	}
	var a pgAttr
	var relkind string
	err := e.conn.QueryRow(ctx, `SELECT c.relname::text, a.attname::text, a.attnotnull, c.relkind::text
		FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid WHERE a.attrelid = $1 AND a.attnum = $2`, table, int16(num)).Scan(&a.table, &a.column, &a.notNull, &relkind)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return a, err
	}
	a.isTable = relkind == "r" || relkind == "p"
	e.attrs[key] = a
	return a, nil
}

// resolve: the describe reports every origin PostgreSQL knows.
func (e *pgEngine) resolve(context.Context, *plan.Render, *description, []int, []string) error {
	return nil
}

// uniqueKeys lists the key columns (INCLUDE columns left out) of the unique indexes (the primary key is
// one) of col's table that have no predicate; an expression key part is "".
func (e *pgEngine) uniqueKeys(ctx context.Context, col origin) ([][]string, error) {
	names := map[string]string{}
	rows, err := e.conn.Query(ctx, `SELECT attnum::text, attname::text FROM pg_attribute WHERE attrelid = $1 AND attnum > 0`, col.tableKey)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var num, name string
		if err := rows.Scan(&num, &name); err != nil {
			rows.Close()
			return nil, err
		}
		names[num] = name
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// indnkeyatts leaves out the INCLUDE columns; CockroachDB lacks it on old versions, hence the fallback.
	const q = `SELECT indkey::text, %s FROM pg_index WHERE indrelid = $1 AND indisunique AND indpred IS NULL`
	rows, err = e.conn.Query(ctx, fmt.Sprintf(q, "indnkeyatts"), col.tableKey)
	if err != nil {
		rows, err = e.conn.Query(ctx, fmt.Sprintf(q, "indnatts"), col.tableKey)
		if err != nil {
			return nil, err
		}
	}
	defer rows.Close()
	var keys [][]string
	for rows.Next() {
		var indkey string
		var n int16
		if err := rows.Scan(&indkey, &n); err != nil {
			return nil, err
		}
		nums := strings.Fields(indkey)
		if int(n) < len(nums) {
			nums = nums[:n]
		}
		key := make([]string, len(nums))
		for i, num := range nums {
			key[i] = names[num] // attnum 0 (an expression) has no name
		}
		keys = append(keys, key)
	}
	return keys, rows.Err()
}
