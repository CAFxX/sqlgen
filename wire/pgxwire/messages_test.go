package pgxwire

// Golden tests of the messages a batch puts on the wire, per kind of batch. The server is a stand-in that completes
// the startup, records every message the client sends and, after the last Sync the golden expects, hangs up without
// having answered anything: every golden is therefore also proof that the whole batch is written without waiting
// for an answer (one round trip). They pin what the driver sends statement by statement (Parse, Bind, Describe,
// Execute, Sync) so that a change in how batches are sent is shown to change nothing, or exactly what it changes.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen/genrt"
)

// serverKind is what the stand-in server says about itself and the session, and the client's query mode.
type serverKind struct {
	crdb     bool              // announces itself as CockroachDB (crdb_version)
	txStatus byte              // the transaction status of the session: 'I', or 'T' for a transaction the caller began
	mode     pgx.QueryExecMode // the client's DefaultQueryExecMode (0: pgx's default)
}

var (
	idleServer = serverKind{txStatus: 'I'}
	crdbServer = serverKind{crdb: true, txStatus: 'I'}
	inTxServer = serverKind{txStatus: 'T'}
)

// renderMessage renders a message the client sent: one line, parameters as t:"text", b:hex or NULL.
func renderMessage(msg pgproto3.FrontendMessage) string {
	switch m := msg.(type) {
	case *pgproto3.Parse:
		name := ""
		if m.Name != "" {
			name = fmt.Sprintf("%q ", m.Name)
		}
		return fmt.Sprintf("Parse %s%s%v", name, m.Query, oidsOf(m.ParameterOIDs))
	case *pgproto3.Bind:
		var sb strings.Builder
		sb.WriteString("Bind")
		if m.PreparedStatement != "" || m.DestinationPortal != "" {
			fmt.Fprintf(&sb, " %q->%q", m.PreparedStatement, m.DestinationPortal)
		}
		for i, v := range m.Parameters {
			format := int16(0)
			switch len(m.ParameterFormatCodes) {
			case 0:
			case 1:
				format = m.ParameterFormatCodes[0]
			default:
				format = m.ParameterFormatCodes[i]
			}
			switch {
			case v == nil:
				sb.WriteString(" NULL")
			case format == 1:
				sb.WriteString(" b:" + hex.EncodeToString(v))
			default:
				fmt.Fprintf(&sb, " t:%q", v)
			}
		}
		if len(m.ResultFormatCodes) > 0 {
			fmt.Fprintf(&sb, " results=%v", m.ResultFormatCodes)
		}
		return sb.String()
	case *pgproto3.Describe:
		return fmt.Sprintf("Describe %c%s", m.ObjectType, m.Name)
	case *pgproto3.Close:
		return fmt.Sprintf("Close %c%s", m.ObjectType, m.Name)
	case *pgproto3.Execute:
		return "Execute"
	case *pgproto3.Sync:
		return "Sync"
	case *pgproto3.Flush:
		return "Flush"
	}
	return fmt.Sprintf("%T", msg)
}

func oidsOf(oids []uint32) string {
	if len(oids) == 0 {
		return ""
	}
	return fmt.Sprint(" oids=", oids)
}

// stmt is the messages of a statement sent as pgx's ExecParams does: unnamed Parse and Bind, Describe of the portal,
// Execute. params are rendered as Bind renders them.
func stmt(sql string, params ...string) []string {
	bind := "Bind"
	for _, p := range params {
		bind += " " + p
	}
	return []string{"Parse " + sql, bind, "Describe P", "Execute"}
}

// prepared is the messages of a hot statement on its first use on a connection: Close and Parse of its name, and
// the Describe of the statement that pgconn's pipeline sends with a Parse, ahead of bound (the statement).
func prepared(sql string, params ...string) []string {
	name := stmtName(sql)
	prepare := []string{"Close S" + name, fmt.Sprintf("Parse %q %s", name, sql), "Describe S" + name}
	return append(prepare, bound(sql, params...)...)
}

// bound is the messages of a hot statement the connection holds prepared: Bind of its name, Describe of the
// portal, Execute.
func bound(sql string, params ...string) []string {
	bind := fmt.Sprintf("Bind %q->%q", stmtName(sql), "")
	for _, p := range params {
		bind += " " + p
	}
	return []string{bind, "Describe P", "Execute"}
}

// hot marks op hot, with a bound of n statements per connection.
func hot(op genrt.PipelineOp, n int) genrt.PipelineOp {
	op.Prepare = n
	return op
}

// holding is send on a connection that holds texts prepared already.
func holding(send sender, texts ...string) sender {
	return func(ctx context.Context, c *conn) error {
		for _, text := range texts {
			e := &namedStmt{name: stmtName(text), text: text, confirmed: true}
			c.named.byName[e.name], c.named.byText[text] = e, e
		}
		return send(ctx, c)
	}
}

var syncMsg = []string{"Sync"}

func join(parts ...[]string) []string {
	var all []string
	for _, p := range parts {
		all = append(all, p...)
	}
	return all
}

// serveAndRecord serves one connection of the stand-in server on ln and returns the messages it received after the
// startup, up to the wantSyncs'th Sync, behind which it hangs up.
func serveAndRecord(ln net.Listener, kind serverKind, wantSyncs int) []string {
	nc, err := ln.Accept()
	if err != nil {
		return []string{"accept: " + err.Error()}
	}
	defer nc.Close()
	be := pgproto3.NewBackend(nc, nc)
	if _, err := be.ReceiveStartupMessage(); err != nil {
		return []string{"startup: " + err.Error()}
	}
	be.Send(&pgproto3.AuthenticationOk{})
	settings := [][2]string{
		{"server_version", "16.0"}, {"client_encoding", "UTF8"},
		{"standard_conforming_strings", "on"}, {"DateStyle", "ISO, MDY"},
	}
	for _, p := range settings {
		be.Send(&pgproto3.ParameterStatus{Name: p[0], Value: p[1]})
	}
	if kind.crdb {
		be.Send(&pgproto3.ParameterStatus{Name: "crdb_version", Value: "CockroachDB CCL v24.1.0"})
	}
	be.Send(&pgproto3.BackendKeyData{ProcessID: 1, SecretKey: []byte{0, 0, 0, 1}})
	be.Send(&pgproto3.ReadyForQuery{TxStatus: kind.txStatus})
	if err := be.Flush(); err != nil {
		return []string{"startup: " + err.Error()}
	}
	var got []string
	for syncs := 0; syncs < wantSyncs; {
		msg, err := be.Receive()
		if err != nil {
			return append(got, "receive: "+err.Error())
		}
		if _, ok := msg.(*pgproto3.Sync); ok {
			syncs++
		}
		got = append(got, renderMessage(msg))
	}
	return got
}

// captureBatch connects to a stand-in server of the given kind, runs send on the connection and returns the messages
// the server received, which must hold wantSyncs Syncs. send's error is not looked at: the server hangs up.
func captureBatch(t *testing.T, kind serverKind, wantSyncs int, send sender) []string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	recorded := make(chan []string, 1)
	go func() { recorded <- serveAndRecord(ln, kind, wantSyncs) }()

	cfg, err := pgx.ParseConfig(fmt.Sprintf("postgres://sqlgen@%s/sqlgen?sslmode=disable", ln.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	if kind.mode != 0 {
		cfg.DefaultQueryExecMode = kind.mode
	}
	// a batch that never gets its last Sync fails the test by the deadline instead of hanging it
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dc, err := (&connector{base: stdlib.GetConnector(*cfg), names: &typeNames{}}).Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer dc.Close()
	_ = send(ctx, dc.(*conn))
	return <-recorded
}

// checkMessages runs send against a stand-in server and compares the messages with want, a golden whose Syncs are
// counted to know where the server hangs up.
func checkMessages(t *testing.T, kind serverKind, want []string, send sender) {
	t.Helper()
	if len(want) == 0 {
		t.Fatal("no golden")
	}
	syncs := 0
	for _, m := range want {
		if m == "Sync" {
			syncs++
		}
	}
	got := captureBatch(t, kind, syncs, send)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("messages differ.\ngot:\n  %s\nwant:\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}

func write(sql string, args ...any) genrt.PipelineOp {
	return genrt.PipelineOp{SQL: sql, Args: args, Decorators: genrt.OpDecorators{AssertRows: -1}}
}

func read(sql string, args ...any) genrt.PipelineOp {
	op := write(sql, args...)
	op.HasResultCols = true
	return op
}

func asserting(op genrt.PipelineOp, rows int64) genrt.PipelineOp {
	op.Decorators.AssertRows = rows
	return op
}

type sender func(ctx context.Context, c *conn) error

func pipeline(ops ...genrt.PipelineOp) sender {
	return func(ctx context.Context, c *conn) error { return c.ExecPipeline(ctx, ops) }
}

func txPipeline(opts *sql.TxOptions, ops ...genrt.PipelineOp) sender {
	return func(ctx context.Context, c *conn) error { return c.ExecTxPipeline(ctx, opts, ops) }
}

func pipelineAfter(pre []string, ops ...genrt.PipelineOp) sender {
	return func(ctx context.Context, c *conn) error {
		return c.ExecPipelineAfter(ctx, &genrt.Preamble{SQL: pre}, ops)
	}
}

// begun is send in a transaction database/sql began on the connection (BeginTx with opts), whose BEGIN is not sent
// yet (tx.go).
func begun(opts driver.TxOptions, send sender) sender {
	return func(ctx context.Context, c *conn) error {
		if _, err := c.BeginTx(ctx, opts); err != nil {
			return err
		}
		return send(ctx, c)
	}
}

// inBand is a statement of sqlgen's run on its own, in-band and unprepared (sequential.go), with args.
func inBand(sql string, args ...any) sender {
	return func(ctx context.Context, c *conn) error {
		if err := c.args.Build(c.Conn.Conn().TypeMap(), nil, args); err != nil {
			return err
		}
		_, err := c.execInBand(ctx, sql, 0)
		return err
	}
}

func TestBatchMessages(t *testing.T) {
	t.Parallel()
	upd := func() genrt.PipelineOp { return write("UPDATE t SET v = v + $1 WHERE id = $2", int64(5), int64(7)) }
	ins := func() genrt.PipelineOp { return write("INSERT INTO t VALUES ($1, $2)", int64(8), nil) }
	sel := func() genrt.PipelineOp {
		return read("SELECT v FROM t WHERE id = $1 AND b = $2", int64(2), []byte{1, 2})
	}
	set := func() genrt.PipelineOp { return write("SET LOCAL statement_timeout = 0") }
	cond := func() genrt.PipelineOp {
		op := write("UPDATE t SET v = 0 WHERE id = $1", int64(3))
		op.Decorators.ProduceCond = &genrt.PipelineCond{}
		op.Decorators.CondID = 4
		op.Decorators.ExtraConds = []genrt.ProducedCond{{CondID: 5}}
		op.ExtraConds = []genrt.ProducedCond{{CondID: 5}}
		return op
	}
	checked := func() genrt.PipelineOp {
		op := asserting(write("UPDATE t SET v = $1 WHERE id = $2", int64(9), int64(1)), 1)
		op.CheckSQL = "SELECT sqlgen_check_forwarded()"
		return op
	}
	tryOps := func() []genrt.PipelineOp { _, _, ops := tryBatch(tryBody, tryPass); return ops }
	// a block around the statement that returns rows, behind a SET: the settings check goes between them
	tryRows := func() []genrt.PipelineOp {
		rows := sel()
		rows.Try = &genrt.WireTry{
			Before: []genrt.TryStep{{SQL: "SAVEPOINT x_o", Kind: genrt.TryStepOpen, Savepoint: "x_o"}},
			After:  []genrt.TryStep{{SQL: "RELEASE SAVEPOINT x_o", Kind: genrt.TryStepClose, Savepoint: "x_o"}},
		}
		return []genrt.PipelineOp{set(), rows}
	}
	serializable := &sql.TxOptions{Isolation: sql.LevelSerializable, ReadOnly: true}
	tests := []struct {
		name string
		kind serverKind
		send sender
		want []string
	}{
		{
			name: "own transaction, no results",
			kind: idleServer,
			send: pipeline(upd(), ins()),
			want: join(
				stmt(`BEGIN`),
				stmt(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				stmt(`INSERT INTO t VALUES ($1, $2)`, `t:"8"`, `NULL`),
				syncMsg,
				stmt(`COMMIT`),
				syncMsg,
			),
		},
		{
			name: "own transaction, rows and a binary argument",
			kind: idleServer,
			send: txPipeline(nil, upd(), sel()),
			want: join(
				stmt(`BEGIN`),
				stmt(checkSettings),
				stmt(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				stmt(`SELECT v FROM t WHERE id = $1 AND b = $2`, `t:"2"`, `b:0102`),
				stmt(checkSettings),
				syncMsg,
				stmt(`COMMIT`),
				syncMsg,
			),
		},
		{
			name: "own transaction with options",
			kind: idleServer,
			send: txPipeline(serializable, upd(), sel()),
			want: join(
				stmt(`BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY`),
				stmt(checkSettings),
				stmt(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				stmt(`SELECT v FROM t WHERE id = $1 AND b = $2`, `t:"2"`, `b:0102`),
				stmt(checkSettings),
				syncMsg,
				stmt(`COMMIT`),
				syncMsg,
			),
		},
		{
			name: "own transaction on CockroachDB: one Sync",
			kind: crdbServer,
			send: txPipeline(nil, upd(), sel()),
			want: join(
				stmt(`BEGIN`),
				stmt(checkSettings),
				stmt(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				stmt(`SELECT v FROM t WHERE id = $1 AND b = $2`, `t:"2"`, `b:0102`),
				stmt(checkSettings),
				stmt(`COMMIT`),
				syncMsg,
			),
		},
		{
			name: "own transaction, conditions and a forwarded-value check",
			kind: idleServer,
			send: txPipeline(nil, cond(), checked(), sel()),
			want: join(
				stmt(`BEGIN`),
				stmt(checkSettings),
				stmt(`UPDATE t SET v = 0 WHERE id = $1`, `t:"3"`),
				stmt(`SELECT current_setting('sqlgen.c4', true)`),
				stmt(`SELECT current_setting('sqlgen.c5', true)`),
				stmt(`SELECT sqlgen_check_forwarded()`),
				stmt(`UPDATE t SET v = $1 WHERE id = $2`, `t:"9"`, `t:"1"`),
				stmt(`SELECT v FROM t WHERE id = $1 AND b = $2`, `t:"2"`, `b:0102`),
				stmt(checkSettings),
				syncMsg,
				stmt(`COMMIT`),
				syncMsg,
			),
		},
		{
			name: "own transaction, a SET ahead of rows",
			kind: idleServer,
			send: txPipeline(nil, set(), sel()),
			want: join(
				stmt(`BEGIN`),
				stmt(`SET LOCAL statement_timeout = 0`),
				stmt(checkSettings),
				stmt(`SELECT v FROM t WHERE id = $1 AND b = $2`, `t:"2"`, `b:0102`),
				syncMsg,
				stmt(`COMMIT`),
				syncMsg,
			),
		},
		{
			name: "caller's transaction, no results",
			kind: inTxServer,
			send: pipeline(upd(), ins()),
			want: join(
				stmt(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				stmt(`INSERT INTO t VALUES ($1, $2)`, `t:"8"`, `NULL`),
				syncMsg,
			),
		},
		{
			name: "caller's transaction, guarded statements",
			kind: inTxServer,
			send: pipeline(asserting(upd(), 1), ins(), checked()),
			want: join(
				stmt(`SAVEPOINT sqlgen_sp0`),
				stmt(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				stmt(`INSERT INTO t VALUES ($1, $2)`, `t:"8"`, `NULL`),
				stmt(`SAVEPOINT sqlgen_sp2`),
				stmt(`SELECT sqlgen_check_forwarded()`),
				stmt(`UPDATE t SET v = $1 WHERE id = $2`, `t:"9"`, `t:"1"`),
				stmt(`RELEASE SAVEPOINT sqlgen_sp0`),
				syncMsg,
			),
		},
		{
			name: "caller's transaction, rows",
			kind: inTxServer,
			send: pipeline(upd(), sel()),
			want: join(
				stmt(`SAVEPOINT sqlgen_settings`),
				stmt(checkSettings),
				stmt(`RELEASE SAVEPOINT sqlgen_settings`),
				stmt(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				stmt(`SELECT v FROM t WHERE id = $1 AND b = $2`, `t:"2"`, `b:0102`),
				stmt(checkSettings),
				syncMsg,
			),
		},
		{
			name: "caller's transaction, a SET ahead of rows",
			kind: inTxServer,
			send: pipeline(set(), sel()),
			want: join(
				stmt(`SAVEPOINT sqlgen_settings`),
				stmt(`SET LOCAL statement_timeout = 0`),
				stmt(checkSettings),
				stmt(`RELEASE SAVEPOINT sqlgen_settings`),
				stmt(`SELECT v FROM t WHERE id = $1 AND b = $2`, `t:"2"`, `b:0102`),
				syncMsg,
			),
		},
		{
			name: "caller's transaction, conditions",
			kind: inTxServer,
			send: pipeline(cond(), sel()),
			want: join(
				stmt(`SAVEPOINT sqlgen_settings`),
				stmt(checkSettings),
				stmt(`RELEASE SAVEPOINT sqlgen_settings`),
				stmt(`UPDATE t SET v = 0 WHERE id = $1`, `t:"3"`),
				stmt(`SELECT current_setting('sqlgen.c4', true)`),
				stmt(`SELECT current_setting('sqlgen.c5', true)`),
				stmt(`SELECT v FROM t WHERE id = $1 AND b = $2`, `t:"2"`, `b:0102`),
				stmt(checkSettings),
				syncMsg,
			),
		},
		{
			name: "caller's transaction, preamble",
			kind: inTxServer,
			send: pipelineAfter([]string{"SAVEPOINT s1", "SET LOCAL statement_timeout = 0"}, upd(), sel()),
			want: join(
				stmt(`SAVEPOINT s1`),
				stmt(`SET LOCAL statement_timeout = 0`),
				stmt(`SAVEPOINT sqlgen_settings`),
				stmt(checkSettings),
				stmt(`RELEASE SAVEPOINT sqlgen_settings`),
				stmt(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				stmt(`SELECT v FROM t WHERE id = $1 AND b = $2`, `t:"2"`, `b:0102`),
				stmt(checkSettings),
				syncMsg,
			),
		},
		{
			name: "caller's transaction, preamble and no rows",
			kind: inTxServer,
			send: pipelineAfter([]string{"SAVEPOINT s1"}, upd()),
			want: join(
				stmt(`SAVEPOINT s1`),
				stmt(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				syncMsg,
			),
		},
		{
			name: "a transaction begun with BeginTx: its BEGIN rides at the head of the first batch",
			kind: idleServer,
			send: begun(driver.TxOptions{}, pipeline(asserting(upd(), 1), ins())),
			want: join(
				stmt(`BEGIN`),
				stmt(`SAVEPOINT sqlgen_sp0`),
				stmt(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				stmt(`INSERT INTO t VALUES ($1, $2)`, `t:"8"`, `NULL`),
				stmt(`RELEASE SAVEPOINT sqlgen_sp0`),
				syncMsg,
			),
		},
		{
			name: "a transaction begun with BeginTx with options, rows",
			kind: idleServer,
			send: begun(driver.TxOptions{Isolation: driver.IsolationLevel(sql.LevelSerializable), ReadOnly: true},
				pipeline(upd(), sel())),
			want: join(
				stmt(`BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY`),
				stmt(`SAVEPOINT sqlgen_settings`),
				stmt(checkSettings),
				stmt(`RELEASE SAVEPOINT sqlgen_settings`),
				stmt(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				stmt(`SELECT v FROM t WHERE id = $1 AND b = $2`, `t:"2"`, `b:0102`),
				stmt(checkSettings),
				syncMsg,
			),
		},
		{
			name: "a transaction begun with BeginTx, preamble: the BEGIN goes first",
			kind: idleServer,
			send: begun(driver.TxOptions{}, pipelineAfter([]string{"SAVEPOINT s1"}, upd())),
			want: join(
				stmt(`BEGIN`),
				stmt(`SAVEPOINT s1`),
				stmt(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				syncMsg,
			),
		},
		{
			name: "a transaction begun with BeginTx, Try blocks",
			kind: idleServer,
			send: begun(driver.TxOptions{}, pipeline(tryOps()...)),
			want: join(
				stmt(`BEGIN`),
				stmt(`SAVEPOINT x_o`),
				stmt(`SAVEPOINT x_b`),
				stmt(`SELECT length(set_config('sqlgen_test.v', 'body', true))`),
				stmt(`SAVEPOINT x_m`),
				stmt(`SELECT 1`),
				stmt(`RELEASE SAVEPOINT x_m`),
				stmt(`SAVEPOINT x_b`),
				stmt(`SAVEPOINT x_m`),
				syncMsg,
				stmt(`ROLLBACK TO SAVEPOINT x_m`),
				stmt(`ROLLBACK TO SAVEPOINT x_b`),
				stmt(`RELEASE SAVEPOINT x_o`),
				stmt(`SELECT 1`),
				syncMsg,
			),
		},
		{
			name: "a transaction begun with BeginTx, an evicted statement is closed ahead of the BEGIN",
			kind: idleServer,
			send: begun(driver.TxOptions{}, holding(pipeline(hot(ins(), 1)), `UPDATE t SET v = v + $1 WHERE id = $2`)),
			want: join(
				[]string{"Close S" + stmtName(`UPDATE t SET v = v + $1 WHERE id = $2`)},
				stmt(`BEGIN`),
				prepared(`INSERT INTO t VALUES ($1, $2)`, `t:"8"`, `NULL`),
				syncMsg,
			),
		},
		{
			name: "a transaction begun with BeginTx: its BEGIN rides with a statement run on its own",
			kind: idleServer,
			send: begun(driver.TxOptions{ReadOnly: true},
				inBand(`UPDATE t SET v = v + $1 WHERE id = $2`, int64(5), int64(7))),
			want: join(
				stmt(`BEGIN READ ONLY`),
				stmt(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				syncMsg,
			),
		},
		{
			name: "Try blocks, own transaction",
			kind: idleServer,
			send: pipeline(tryOps()...),
			want: join(
				stmt(`BEGIN`),
				stmt(`SAVEPOINT x_o`),
				stmt(`SAVEPOINT x_b`),
				stmt(`SELECT length(set_config('sqlgen_test.v', 'body', true))`),
				stmt(`SAVEPOINT x_m`),
				stmt(`SELECT 1`),
				stmt(`RELEASE SAVEPOINT x_m`),
				stmt(`SAVEPOINT x_b`),
				stmt(`SAVEPOINT x_m`),
				syncMsg,
				stmt(`ROLLBACK TO SAVEPOINT x_m`),
				stmt(`ROLLBACK TO SAVEPOINT x_b`),
				stmt(`RELEASE SAVEPOINT x_o`),
				stmt(`SELECT 1`),
				syncMsg,
				stmt(`COMMIT`),
				syncMsg,
			),
		},
		{
			name: "Try blocks around rows, own transaction",
			kind: idleServer,
			send: pipeline(tryRows()...),
			want: join(
				stmt(`BEGIN`),
				stmt(`SET LOCAL statement_timeout = 0`),
				stmt(`SAVEPOINT x_o`),
				stmt(checkSettings),
				stmt(`SELECT v FROM t WHERE id = $1 AND b = $2`, `t:"2"`, `b:0102`),
				stmt(`RELEASE SAVEPOINT x_o`),
				syncMsg,
				stmt(`COMMIT`),
				syncMsg,
			),
		},
		{
			name: "Try blocks around rows, caller's transaction",
			kind: inTxServer,
			send: pipeline(tryRows()...),
			want: join(
				stmt(`SAVEPOINT sqlgen_settings`),
				stmt(`SET LOCAL statement_timeout = 0`),
				stmt(`SAVEPOINT x_o`),
				stmt(checkSettings),
				stmt(`SELECT v FROM t WHERE id = $1 AND b = $2`, `t:"2"`, `b:0102`),
				stmt(`RELEASE SAVEPOINT x_o`),
				stmt(`RELEASE SAVEPOINT sqlgen_settings`),
				syncMsg,
			),
		},
		{
			name: "Try blocks, caller's transaction, preamble",
			kind: inTxServer,
			send: pipelineAfter([]string{"SAVEPOINT s1"}, tryOps()...),
			want: join(
				stmt(`SAVEPOINT s1`),
				stmt(`SAVEPOINT x_o`),
				stmt(`SAVEPOINT x_b`),
				stmt(`SELECT length(set_config('sqlgen_test.v', 'body', true))`),
				stmt(`SAVEPOINT x_m`),
				stmt(`SELECT 1`),
				stmt(`RELEASE SAVEPOINT x_m`),
				stmt(`SAVEPOINT x_b`),
				stmt(`SAVEPOINT x_m`),
				syncMsg,
				stmt(`ROLLBACK TO SAVEPOINT x_m`),
				stmt(`ROLLBACK TO SAVEPOINT x_b`),
				stmt(`RELEASE SAVEPOINT x_o`),
				stmt(`SELECT 1`),
				syncMsg,
			),
		},
		{
			name: "Try blocks, caller's transaction",
			kind: inTxServer,
			send: pipeline(tryOps()...),
			want: join(
				stmt(`SAVEPOINT x_o`),
				stmt(`SAVEPOINT x_b`),
				stmt(`SELECT length(set_config('sqlgen_test.v', 'body', true))`),
				stmt(`SAVEPOINT x_m`),
				stmt(`SELECT 1`),
				stmt(`RELEASE SAVEPOINT x_m`),
				stmt(`SAVEPOINT x_b`),
				stmt(`SAVEPOINT x_m`),
				syncMsg,
				stmt(`ROLLBACK TO SAVEPOINT x_m`),
				stmt(`ROLLBACK TO SAVEPOINT x_b`),
				stmt(`RELEASE SAVEPOINT x_o`),
				stmt(`SELECT 1`),
				syncMsg,
			),
		},
		{
			name: "hot statements, first use: prepared right before their Bind",
			kind: idleServer,
			send: txPipeline(nil, hot(upd(), 8), hot(sel(), 8), hot(upd(), 8)),
			want: join(
				stmt(`BEGIN`),
				stmt(checkSettings),
				prepared(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				prepared(`SELECT v FROM t WHERE id = $1 AND b = $2`, `t:"2"`, `b:0102`),
				bound(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`), // parsed ahead in its segment
				stmt(checkSettings),
				syncMsg,
				stmt(`COMMIT`),
				syncMsg,
			),
		},
		{
			name: "hot statements the connection holds: Bind only",
			kind: inTxServer,
			send: holding(pipeline(hot(upd(), 8), hot(ins(), 8)),
				`UPDATE t SET v = v + $1 WHERE id = $2`, `INSERT INTO t VALUES ($1, $2)`),
			want: join(
				bound(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				bound(`INSERT INTO t VALUES ($1, $2)`, `t:"8"`, `NULL`),
				syncMsg,
			),
		},
		{
			name: "a statement evicted by the bound is closed at the head of the batch",
			kind: idleServer,
			send: holding(txPipeline(nil, hot(ins(), 1)), `UPDATE t SET v = v + $1 WHERE id = $2`),
			want: join(
				[]string{"Close S" + stmtName(`UPDATE t SET v = v + $1 WHERE id = $2`)},
				stmt(`BEGIN`),
				prepared(`INSERT INTO t VALUES ($1, $2)`, `t:"8"`, `NULL`),
				syncMsg,
				stmt(`COMMIT`),
				syncMsg,
			),
		},
		{
			name: "more hot statements than the bound: the rest go unnamed",
			kind: inTxServer,
			send: pipeline(hot(upd(), 1), hot(ins(), 1)),
			want: join(
				prepared(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				stmt(`INSERT INTO t VALUES ($1, $2)`, `t:"8"`, `NULL`),
				syncMsg,
			),
		},
		{
			name: "pooler-compatible configuration (QueryExecModeExec): nothing is prepared",
			kind: serverKind{txStatus: 'T', mode: pgx.QueryExecModeExec},
			send: pipeline(hot(upd(), 8), hot(upd(), 8)),
			want: join(
				stmt(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				stmt(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`),
				syncMsg,
			),
		},
		{
			// pgx's own statement-free mode for PgBouncer before 1.21
			name: "pooler-compatible configuration (QueryExecModeCacheDescribe): nothing is prepared",
			kind: serverKind{txStatus: 'T', mode: pgx.QueryExecModeCacheDescribe},
			send: pipeline(hot(upd(), 8)),
			want: join(stmt(`UPDATE t SET v = v + $1 WHERE id = $2`, `t:"5"`, `t:"7"`), syncMsg),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkMessages(t, tc.kind, tc.want, tc.send)
		})
	}
}
