package pgxwire

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// typeNames maps the type OIDs the server described to the names a cast is written with. Built-in types
// have fixed OIDs and come from builtinTypeNames; the server names every other type (enums, domains,
// composites, arrays of them) once, and the connector remembers the answer for all its connections.
type typeNames struct{ m sync.Map } // uint32 -> string

// builtinTypeNames are the built-in types a cast names directly, valid on PostgreSQL, CockroachDB and
// YugabyteDB (each only where the server has the type). Never a name that implies a length:
// format_type says "character" for bpchar, which as a cast means char(1) (bit is left out for the same
// reason).
var builtinTypeNames = map[uint32]string{
	16: "bool", 17: "bytea", 18: `"char"`, 19: "name", 20: "int8", 21: "int2", 23: "int4", 25: "text", 26: "oid",
	114: "json", 650: "cidr", 700: "float4", 701: "float8", 869: "inet", 1042: "bpchar", 1043: "varchar",
	1082: "date", 1083: "time", 1114: "timestamp", 1184: "timestamptz", 1186: "interval", 1266: "timetz",
	1700: "numeric", 2950: "uuid", 3802: "jsonb",
	142: "xml", 600: "point", 774: "macaddr8", 790: "money", 829: "macaddr", 1562: "varbit", 3614: "tsvector",
	3615: "tsquery", 3904: "int4range", 3906: "numrange", 3908: "tsrange", 3910: "tstzrange", 3912: "daterange",
	3926: "int8range", 4072: "jsonpath",
	199: "json[]", 651: "cidr[]", 1000: "bool[]", 1001: "bytea[]", 1002: `"char"[]`, 1003: "name[]", 1005: "int2[]",
	1007: "int4[]", 1009: "text[]", 1014: "bpchar[]", 1015: "varchar[]", 1016: "int8[]", 1021: "float4[]",
	1022: "float8[]", 1028: "oid[]", 1041: "inet[]", 1115: "timestamp[]", 1182: "date[]", 1183: "time[]",
	1185: "timestamptz[]", 1187: "interval[]", 1231: "numeric[]", 1270: "timetz[]", 2951: "uuid[]", 3807: "jsonb[]",
}

// firstUserOID is PostgreSQL's FirstNormalObjectId: OIDs below it are built in. A built-in type that is not
// in builtinTypeNames stays unnamed, and the runtime runs the pipeline sequentially rather than guess.
const firstUserOID = 16384

const describeSavepoint = "sqlgen_describe"

// RoundsFloat4OnlyInBinary implements wire.ParamDescriber: CockroachDB, which announces itself with the
// crdb_version parameter status at startup, keeps a REAL as a float64 and rounds only a binary float4.
func (c *conn) RoundsFloat4OnlyInBinary() bool { return c.isCockroach() }

// isCockroach reports whether the server is CockroachDB, which announces itself with the crdb_version parameter
// status at startup.
func (c *conn) isCockroach() bool {
	return c.Conn.Conn().PgConn().ParameterStatus("crdb_version") != ""
}

// DescribeParams implements wire.ParamDescriber: for each statement, the type the server gives each of its
// parameters, named as in a cast ("" for a type it cannot name). It parses and describes every statement
// (nothing is executed) in one round trip, plus one more the first time the connector meets a user-defined
// type. Inside a transaction the describes run under a savepoint, so a statement the server rejects leaves
// the transaction usable (rolling back to the savepoint costs one more round trip, on that error path only).
func (c *conn) DescribeParams(ctx context.Context, sqls []string) ([][]string, error) {
	pc := c.Conn.Conn()
	if pc.IsClosed() {
		return nil, driver.ErrBadConn
	}
	pg := pc.PgConn()
	inTx := pg.TxStatus() != 'I'
	p := pg.StartPipeline(ctx)
	if inTx {
		p.SendQueryParams("SAVEPOINT "+describeSavepoint, nil, nil, nil, nil)
	}
	for _, s := range sqls {
		p.SendPrepare("", s, nil)
	}
	if inTx {
		p.SendQueryParams("RELEASE SAVEPOINT "+describeSavepoint, nil, nil, nil, nil)
	}
	oids := make([][]uint32, 0, len(sqls))
	err := p.Sync()
	for err == nil {
		var res any
		if res, err = p.GetResults(); err != nil {
			break
		}
		switch r := res.(type) {
		case *pgconn.StatementDescription:
			oids = append(oids, r.ParamOIDs)
		case *pgconn.ResultReader:
			_, err = r.Close()
			continue
		}
		if _, done := res.(*pgconn.PipelineSync); done || res == nil {
			break
		}
	}
	if cerr := p.Close(); err == nil {
		err = cerr
	}
	if err == nil && len(oids) != len(sqls) {
		err = fmt.Errorf("pgxwire: the server described %d of %d statements", len(oids), len(sqls))
	}
	if err != nil {
		rollbackDescribe(ctx, pg, inTx, err)
		return nil, err
	}
	if err := c.names.resolve(ctx, pg, inTx, oids); err != nil {
		return nil, err
	}
	out := make([][]string, len(oids))
	for i, stmt := range oids {
		out[i] = make([]string, len(stmt))
		for k, oid := range stmt {
			out[i][k] = c.names.name(oid)
		}
	}
	return out, nil
}

// rollbackDescribe returns a caller's transaction to the state before the describe after a server error
// (one more round trip, on that error path only). A transport error has already closed the connection.
func rollbackDescribe(ctx context.Context, pg *pgconn.PgConn, inTx bool, err error) {
	var pgErr *pgconn.PgError
	if inTx && errors.As(err, &pgErr) && !pg.IsClosed() {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		_, _ = pg.Exec(rctx, "ROLLBACK TO SAVEPOINT "+describeSavepoint+"; RELEASE SAVEPOINT "+describeSavepoint).ReadAll()
		cancel()
	}
}

func (t *typeNames) name(oid uint32) string {
	if n, ok := builtinTypeNames[oid]; ok {
		return n
	}
	if n, ok := t.m.Load(oid); ok {
		return n.(string)
	}
	return ""
}

// resolve asks the server for the names of the user-defined types among oids it has not named yet; inside a
// transaction under a savepoint, so that a failure (a canceled context) leaves the transaction usable.
func (t *typeNames) resolve(ctx context.Context, pg *pgconn.PgConn, inTx bool, oids [][]uint32) error {
	var missing []string
	seen := map[uint32]bool{}
	for _, stmt := range oids {
		for _, oid := range stmt {
			if oid < firstUserOID || seen[oid] {
				continue
			}
			seen[oid] = true
			if _, ok := t.m.Load(oid); !ok {
				missing = append(missing, strconv.FormatUint(uint64(oid), 10))
			}
		}
	}
	if len(missing) == 0 {
		return nil
	}
	var batch pgconn.Batch
	if inTx {
		batch.ExecParams("SAVEPOINT "+describeSavepoint, nil, nil, nil, nil)
	}
	batch.ExecParams("SELECT o, format_type(o::oid, NULL) FROM unnest($1::int8[]) AS u(o)",
		[][]byte{[]byte("{" + strings.Join(missing, ",") + "}")}, nil, nil, nil)
	if inTx {
		batch.ExecParams("RELEASE SAVEPOINT "+describeSavepoint, nil, nil, nil, nil)
	}
	results, err := pg.ExecBatch(ctx, &batch).ReadAll()
	if err != nil {
		rollbackDescribe(ctx, pg, inTx, err)
		return err
	}
	res := results[0]
	if inTx {
		res = results[1]
	}
	for _, row := range res.Rows {
		oid, err := strconv.ParseUint(string(row[0]), 10, 32)
		if err != nil || row[1] == nil {
			continue
		}
		t.m.Store(uint32(oid), string(row[1]))
	}
	return nil
}
