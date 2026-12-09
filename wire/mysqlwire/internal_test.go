package mysqlwire

// Hermetic tests: a scripted driver.Conn stands in for the server, to reach the error paths a real server
// cannot be made to produce on demand (a transport error at the COMMIT, a recovery turn that fails, a
// summary row that is missing). No database is needed.

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/wire"
)

// ---- scripted rows ----

type fset struct {
	cols    []string
	rows    [][]driver.Value
	nextErr error // returned by NextResultSet when moving to this set
	rowErr  error // returned by Next instead of io.EOF once the rows are exhausted
}

type frows struct {
	sets     []fset
	cur, pos int
	closeErr error
	closed   bool
	conn     *minConn // the connection that answered them, which a transport error kills
}

func (r *frows) Columns() []string { return r.sets[r.cur].cols }
func (r *frows) Close() error      { r.closed = true; return r.conn.failed(r.closeErr) }
func (r *frows) Next(dest []driver.Value) error {
	s := &r.sets[r.cur]
	if r.pos >= len(s.rows) {
		if s.rowErr != nil {
			return r.conn.failed(s.rowErr)
		}
		return io.EOF
	}
	copy(dest, s.rows[r.pos])
	r.pos++
	return nil
}
func (r *frows) HasNextResultSet() bool { return r.cur+1 < len(r.sets) }
func (r *frows) NextResultSet() error {
	if !r.HasNextResultSet() {
		return io.EOF
	}
	r.cur++
	r.pos = 0
	return r.conn.failed(r.sets[r.cur].nextErr)
}

// onlyRows hides the multi-result-set capability of frows.
type onlyRows struct{ r *frows }

func (o onlyRows) Columns() []string              { return o.r.Columns() }
func (o onlyRows) Close() error                   { return o.r.Close() }
func (o onlyRows) Next(dest []driver.Value) error { return o.r.Next(dest) }

func one(vals ...driver.Value) fset {
	return fset{cols: make([]string, len(vals)), rows: [][]driver.Value{vals}}
}

func rowsOf(sets ...fset) *frows { return &frows{sets: sets} }

// ---- scripted connection ----

type resp struct {
	rows driver.Rows
	err  error
}

type minConn struct {
	mu      sync.Mutex
	queries []string
	script  []resp                                    // consumed in order
	route   func(q string) (driver.Rows, error, bool) // consulted first
	closed  bool
	dead    bool // a transport error ended it, as the driver closes its connection then
	beginE  error
	endE    error // of the Commit and Rollback of its transactions
	begins  int
	deadCtx int                         // queries sent with a context that had ended
	fwd     func() (driver.Rows, error) // answers the forwarding probe (default: a capable server)
	sp      func() (driver.Rows, error) // answers the savepoint probe (default: a server that prepares them)
	// tp answers the probe of SAVEPOINT (default: 1305, a server that runs it, outside a transaction)
	tp    func() (driver.Rows, error)
	prepE error // of Prepare (default: one that is not the server's)
}

func (c *minConn) Prepare(string) (driver.Stmt, error) {
	return nil, cmp.Or(c.prepE, errors.New("fake: prepare"))
}
func (c *minConn) Close() error              { c.closed = true; return nil }
func (c *minConn) Begin() (driver.Tx, error) { c.begins++; return &fakeTx{err: c.endE}, c.beginE }

// IsValid is false once the connection was closed or a transport error ended it.
func (c *minConn) IsValid() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.closed && !c.dead
}

// failed returns err, and marks c (which may be nil) dead when err kills the connection.
func (c *minConn) failed(err error) error {
	if c != nil && killsConn(err) {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.dead = true
	}
	return err
}

// killsConn reports whether err is a transport error: neither the server's error nor a context that ended before
// anything was sent, which leave go-sql-driver's connection usable.
func killsConn(err error) bool {
	var me *mysql.MySQLError
	return err != nil && !errors.As(err, &me) && !errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded)
}

func (c *minConn) QueryContext(ctx context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.queries = append(c.queries, q)
	if ctx.Err() != nil {
		c.deadCtx++
	}
	rows, err := c.answer(q)
	if fr, ok := rows.(*frows); ok {
		fr.conn = c
	}
	c.dead = c.dead || killsConn(err)
	return rows, err
}

// answer answers q: by route, the probes, or the script.
func (c *minConn) answer(q string) (driver.Rows, error) {
	if c.route != nil {
		if r, err, ok := c.route(q); ok {
			return r, err
		}
	}
	if strings.HasPrefix(q, "DO LAST_INSERT_ID(LAST_INSERT_ID());SELECT (@sqlgen_probe_v") {
		if c.fwd != nil {
			return c.fwd()
		}
		return rowsOf(one(int64(2), int64(0))), nil
	}
	if strings.HasPrefix(q, "PREPARE sqlgen_s FROM 'ROLLBACK TO SAVEPOINT sqlgen_probe'") {
		if c.sp != nil {
			return c.sp()
		}
		return rowsOf(fset{}), nil
	}
	if strings.HasPrefix(q, "SAVEPOINT sqlgen_probe;") {
		if c.tp != nil {
			return c.tp()
		}
		return nil, myErr(1305)
	}
	if len(c.script) == 0 {
		return nil, fmt.Errorf("fake: unscripted query %.60q", q)
	}
	r := c.script[0]
	c.script = c.script[1:]
	return r.rows, r.err
}

func (c *minConn) log() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.queries...)
}

type fakeTx struct{ err error }

func (t *fakeTx) Commit() error   { return t.err }
func (t *fakeTx) Rollback() error { return t.err }

// fullConn adds every optional driver interface conn forwards to.
type fullConn struct {
	*minConn
	valid     bool
	beginOpts driver.TxOptions
	calls     []string
}

func (c *fullConn) ExecContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	c.calls = append(c.calls, "exec:"+q)
	return driver.RowsAffected(7), nil
}
func (c *fullConn) BeginTx(_ context.Context, o driver.TxOptions) (driver.Tx, error) {
	c.beginOpts = o
	c.calls = append(c.calls, "begintx")
	return &fakeTx{}, c.beginE
}
func (c *fullConn) PrepareContext(_ context.Context, q string) (driver.Stmt, error) {
	c.calls = append(c.calls, "prepare:"+q)
	return nil, nil
}
func (c *fullConn) Ping(context.Context) error { c.calls = append(c.calls, "ping"); return nil }
func (c *fullConn) ResetSession(context.Context) error {
	c.calls = append(c.calls, "reset")
	return nil
}
func (c *fullConn) IsValid() bool { return c.valid }
func (c *fullConn) CheckNamedValue(*driver.NamedValue) error {
	c.calls = append(c.calls, "check")
	return nil
}

type fakeConnector struct {
	conn driver.Conn
	err  error
}

func (f fakeConnector) Connect(context.Context) (driver.Conn, error) { return f.conn, f.err }
func (f fakeConnector) Driver() driver.Driver                        { return fakeDriver{} }

type fakeDriver struct{}

func (fakeDriver) Open(string) (driver.Conn, error) { return nil, errors.New("fake") }

// connNoQuery is a driver.Conn without QueryerContext.
type connNoQuery struct{ closed *bool }

func (c connNoQuery) Prepare(string) (driver.Stmt, error) { return nil, nil }
func (c connNoQuery) Close() error                        { *c.closed = true; return nil }
func (c connNoQuery) Begin() (driver.Tx, error)           { return nil, nil }

func myErr(n uint16) error {
	return &mysql.MySQLError{Number: n, Message: fmt.Sprintf("fake error %d", n)}
}

// ---- helpers ----

// newConn is a pooled connection on mc that has read its session facts, on a connector that has probed a server
// which runs batches (but does not prepare ROLLBACK TO SAVEPOINT).
func newConn(mc *minConn) *conn {
	c := &connector{state: capYes, txBatches: true, loc: time.UTC}
	return &conn{Conn: mc, qc: mc, c: c, ready: true, maxPacket: 1 << 20}
}

// unready is a pooled connection on mc that has not run a pipeline yet, as c.Connect opens it.
func unready(c *connector, mc *minConn) *conn { return &conn{Conn: mc, qc: mc, c: c} }

// openFake is sql.OpenDB over c as Connector wraps it.
func openFake(t *testing.T, c driver.Connector) *sql.DB {
	t.Helper()
	db := sql.OpenDB(genrt.WrapConnector(c))
	t.Cleanup(func() { _ = db.Close() })
	return db
}

var errTransport = errors.New("fake: connection reset by peer")

func isMySQL(err error, n uint16) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && me.Number == n
}

func isCommitError(err error) bool {
	var ce *genrt.CommitError
	return errors.As(err, &ce)
}

// A batch of ops [select, update with an assertion]: its result sets are the select's rows and the summary
// row (@sqlgen_f, @sqlgen_n1).
func selUpdOps(scanErr error, scanned *int64) []genrt.PipelineOp {
	sel := &genrt.QueryDescriptor{Name: "Sel", StmtVerb: genrt.VerbSelect, Segments: []string{"SELECT id, v FROM t WHERE id = ", ""}, Slots: []genrt.Slot{{Kind: genrt.SlotScalar}}}
	upd := &genrt.QueryDescriptor{Name: "Upd", StmtVerb: genrt.VerbUpdate, Segments: []string{"UPDATE t SET v = ", " WHERE id = ", ""}, Slots: []genrt.Slot{{Kind: genrt.SlotScalar}, {Kind: genrt.SlotScalar}}}
	return []genrt.PipelineOp{
		{Desc: sel, Args: []any{int64(1)}, HasResultCols: true, Decorators: genrt.OpDecorators{AssertRows: -1}, ScanWireRows: scanFn(scanErr, scanned)},
		{Desc: upd, Args: []any{int64(5), int64(1)}, Decorators: genrt.OpDecorators{AssertRows: 1}},
	}
}

func scanFn(scanErr error, scanned *int64) func(*sql.Rows) (int64, error) {
	return func(rows *sql.Rows) (int64, error) {
		var n int64
		for rows.Next() {
			var id, v int64
			if err := rows.Scan(&id, &v); err != nil {
				return n, err
			}
			n++
		}
		if scanned != nil {
			*scanned = n
		}
		if scanErr != nil {
			return n, scanErr
		}
		return n, rows.Err()
	}
}

func selSet(rows ...[]driver.Value) fset { return fset{cols: []string{"id", "v"}, rows: rows} }
func sumSet(vals ...driver.Value) fset   { return one(vals...) }

// ---- tests ----

func TestHasReturning(t *testing.T) {
	t.Parallel()
	for v, want := range map[string]bool{
		"10.11.19-MariaDB":           true,
		"10.11.19-MariaDB-ubu2204":   true,
		"5.5.5-10.6.12-MariaDB":      true,
		"5.5.5-10.4.0-MariaDB":       false,
		"10.4.0-MariaDB":             false,
		"10.5.0-MariaDB":             true,
		"11.0.1-MariaDB":             true,
		"12.3.1-MariaDB-ubu2404":     true,
		"9.0.0-MARIADB":              false,
		"8.4.0":                      false,
		"9.7.0":                      false,
		"10.11.2-log":                false,
		"MariaDB":                    false,
		"x-MariaDB":                  false,
		"":                           false,
		"5.5.5-MariaDB":              false,
		"10-MariaDB":                 false,
		"5.5.5-11.2.2-MariaDB-debug": true,
	} {
		if got := hasReturning(v); got != want {
			t.Errorf("hasReturning(%q) = %v, want %v", v, got, want)
		}
	}
}

func TestIsTiDB(t *testing.T) {
	t.Parallel()
	for v, want := range map[string]bool{
		"8.0.11-TiDB-v8.5.8":            true,
		"5.7.25-TiDB-v6.5.0-serverless": true,
		"8.4.0":                         false,
		"10.11.2-MariaDB":               false,
		"tidb":                          false,
		"":                              false,
	} {
		if got := isTiDB(v); got != want {
			t.Errorf("isTiDB(%q) = %v, want %v", v, got, want)
		}
	}
}

func TestSummaryIntAndAsString(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		in   driver.Value
		want int64
		ok   bool
	}{
		{int64(-3), -3, true}, {uint64(7), 7, true}, {float64(2.9), 2, true},
		{[]byte("42"), 42, true}, {"-1", -1, true},
		{[]byte("x"), 0, false}, {"1.5", 0, false}, {nil, 0, false}, {true, 0, false}, {time.Time{}, 0, false},
	} {
		if got, ok := summaryInt(tc.in); got != tc.want || ok != tc.ok {
			t.Errorf("summaryInt(%#v) = %d, %v; want %d, %v", tc.in, got, ok, tc.want, tc.ok)
		}
	}
	if asString([]byte("a")) != "a" || asString("b") != "b" || asString(int64(1)) != "" || asString(nil) != "" {
		t.Error("asString")
	}
}

func TestWireFlavorAndErrorTypes(t *testing.T) {
	t.Parallel()
	if (&conn{}).WireFlavor() != genrt.WireFlavorMySQL || !(&conn{}).RunsTryBlocks() {
		t.Error("WireFlavor, RunsTryBlocks")
	}
	se := &answerError{err: errTransport}
	if se.Error() != errTransport.Error() || !errors.Is(se, errTransport) {
		t.Error("answerError")
	}
	sum := &summaryError{err: errTransport}
	if !strings.Contains(sum.Error(), "summary row") || !strings.Contains(sum.Error(), errTransport.Error()) ||
		!errors.Is(sum, errTransport) {
		t.Error("summaryError")
	}
	if (&connector{base: fakeConnector{}}).Driver() == nil {
		t.Error("connector.Driver forwards to the base connector")
	}
}

// probeFails answers a query with err.
func probeFails(err error) func() (driver.Rows, error) {
	return func() (driver.Rows, error) { return nil, err }
}

func probeRows(sets ...fset) *frows { return rowsOf(sets...) }

func goodProbe() *frows { return probeRows(one(int64(1)), one(int64(0), int64(0), []byte("1"))) }

func probeConn(rows func() (driver.Rows, error)) (*connector, *conn, *minConn) {
	mc := &minConn{route: func(q string) (driver.Rows, error, bool) {
		if strings.HasPrefix(q, "SET @sqlgen_probe") {
			r, err := rows()
			return r, err, true
		}
		return nil, nil, false
	}}
	c := &connector{}
	return c, &conn{Conn: mc, qc: mc, c: c}, mc
}

func TestProbeVerdicts(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	closeFail := func(err error) func() (driver.Rows, error) {
		return func() (driver.Rows, error) { r := goodProbe(); r.closeErr = err; return r, nil }
	}
	for _, tc := range []struct {
		name      string
		rows      func() (driver.Rows, error)
		version   string
		wantErr   bool
		wantState capState
		returning bool
	}{
		{"success", func() (driver.Rows, error) { return goodProbe(), nil }, "8.4.0", false, capYes, false},
		{"success on mariadb with RETURNING", func() (driver.Rows, error) { return goodProbe(), nil }, "10.11.19-MariaDB", false, capYes, true},
		{"success on an old mariadb", func() (driver.Rows, error) { return goodProbe(), nil }, "10.4.0-MariaDB", false, capYes, false},
		{"server error is a verdict", func() (driver.Rows, error) { return nil, myErr(1064) }, "", false, capNo, false},
		{"transport error is not", func() (driver.Rows, error) { return nil, errTransport }, "", true, capUnknown, false},
		{"a server short of prepared statements is not", probeFails(myErr(1461)), "", true, capUnknown, false},
		{"a server short of memory is not", probeFails(myErr(1037)), "", true, capUnknown, false},
		// An error is a verdict or not by what it is, not by where in the answer it arrives.
		{"first row fails", func() (driver.Rows, error) {
			return probeRows(fset{cols: []string{"1"}, rowErr: errTransport}, one(int64(0), int64(0), int64(1))), nil
		}, "", true, capUnknown, false},
		{"first row refused by the server", func() (driver.Rows, error) {
			return probeRows(fset{cols: []string{"1"}, rowErr: myErr(1064)}, one(int64(0), int64(0), int64(1))), nil
		}, "", false, capNo, false},
		{"no first row", func() (driver.Rows, error) {
			return probeRows(fset{cols: []string{"1"}}, one(int64(0), int64(0), int64(1))), nil
		}, "", false, capNo, false},
		{"no second result set", func() (driver.Rows, error) { return probeRows(one(int64(1))), nil }, "", false, capNo, false},
		{"second result set fails to open", func() (driver.Rows, error) {
			s := one(int64(0), int64(0), int64(1))
			s.nextErr = errTransport
			return probeRows(one(int64(1)), s), nil
		}, "", true, capUnknown, false},
		{"second result set refused by the server", func() (driver.Rows, error) {
			s := one(int64(0), int64(0), int64(1))
			s.nextErr = myErr(1193)
			return probeRows(one(int64(1)), s), nil
		}, "", false, capNo, false},
		{"rows without multi result sets", func() (driver.Rows, error) { return onlyRows{goodProbe()}, nil }, "", false, capNo, false},
		{"values row fails", func() (driver.Rows, error) {
			return probeRows(one(int64(1)), fset{cols: []string{"a", "b", "c"}, rowErr: errTransport}), nil
		}, "", true, capUnknown, false},
		{"no values row", func() (driver.Rows, error) {
			return probeRows(one(int64(1)), fset{cols: []string{"a", "b", "c"}}), nil
		}, "", false, capNo, false},
		{"user variable lost", func() (driver.Rows, error) {
			return probeRows(one(int64(1)), one(int64(0), int64(0), int64(2))), nil
		}, "", false, capNo, false},
		{"user variable not a number", func() (driver.Rows, error) {
			return probeRows(one(int64(1)), one(int64(0), int64(0), nil)), nil
		}, "", false, capNo, false},
		{"close fails with a server error", closeFail(myErr(1243)), "", false, capNo, false},
		{"close fails with a transport error", closeFail(errTransport), "", true, capUnknown, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, cn, mc := probeConn(tc.rows)
			err := c.probe(ctx, cn, tc.version)
			if (err != nil) != tc.wantErr {
				t.Fatalf("probe err = %v, want error: %v", err, tc.wantErr)
			}
			ok, ret, _, _, _, _ := c.capable()
			if c.state != tc.wantState || ok != (tc.wantState == capYes) || ret != tc.returning {
				t.Fatalf("state = %v capable = %v returning = %v", c.state, ok, ret)
			}
			// a verdict is cached; a transport error is not
			before := len(mc.log())
			_ = c.probe(ctx, cn, tc.version)
			after := len(mc.log())
			if (tc.wantState == capUnknown) != (after > before) {
				t.Fatalf("second probe: %d -> %d queries", before, after)
			}
		})
	}
}

// Only the errors a server that cannot run pipelines gives for good are verdicts; every other error is no verdict,
// whichever way it is wrapped: a healthy server answers some of them for a moment, and the connector would refuse
// pipelines for the rest of its life. (The savepoint probe is judged apart: TestProbeOfSavepoints.)
func TestNoVerdict(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		err     error
		verdict bool
		why     string
	}{
		{myErr(1064), true, "the server does not parse what the probes send"},
		{myErr(1295), true, "the server does not run the statement as a prepared one"},
		{myErr(1235), true, "the server does not support the statement"},
		{myErr(1193), true, "the server does not know the variable"},
		{myErr(1243), true, "a proxy lost the session's prepared statement"},
		{myErr(1044), true, "the account may not use the database"},
		{myErr(1045), true, "the account is refused"},
		{myErr(1142), true, "the account may not run the command"},
		{myErr(1227), true, "the account lacks a privilege"},
		{errUnexpectedAnswer, true, "the server answered, but not what the probe asked"},
		{fmt.Errorf("probe: %w", myErr(1064)), true, "a verdict, wrapped"},
		{errors.Join(nil, myErr(1295)), true, "a verdict, joined"},

		{myErr(1105), false, "the catch-all of TiDB and Vitess, transient failures included"},
		{myErr(1047), false, "a Galera node that is not ready yet"},
		{myErr(1053), false, "the server is shutting down"},
		{myErr(1317), false, "the query was killed"},
		{myErr(1927), false, "the session was killed (MariaDB)"},
		{myErr(4031), false, "the server closed an idle session (MySQL)"},
		{myErr(1969), false, "max_statement_time (MariaDB)"},
		{myErr(3024), false, "max_execution_time (MySQL)"},
		{myErr(1226), false, "a quota of the account"},
		{myErr(1037), false, "the server is out of memory"},
		{myErr(1461), false, "the server is out of prepared statements"},
		{myErr(1040), false, "too many connections"},
		{myErr(1205), false, "a lock wait timeout"},
		{fmt.Errorf("probe: %w", myErr(1317)), false, "no verdict, wrapped"},
		{errTransport, false, "the connection failed"},
		{io.EOF, false, "the connection ended"},
		{driver.ErrBadConn, false, "the driver found the connection unusable"},
		{context.DeadlineExceeded, false, "the probe ran out of time"},
	} {
		if got := noVerdict(c.err); got == c.verdict {
			t.Errorf("noVerdict(%v) = %v: %s", c.err, got, c.why)
		}
	}
	if noVerdict(nil) {
		t.Error("no error is a verdict")
	}
}

// A server error that a healthy server answers for a moment (1053 shutting down, 1317 KILL QUERY, 1927 and 4031 a
// killed session, 1969 and 3024 a time limit, 1226 a quota, ...) is no verdict from init, from the probe's first query
// or a later result set of it, or from the forwarding probe. Nothing is remembered; the connect fails.
func TestTransientServerErrorsAreNoVerdict(t *testing.T) {
	t.Parallel()
	for _, n := range []uint16{1053, 1317, 1927, 4031, 1969, 3024, 1226} {
		// the first probe query
		conn, cn, _ := probeConn(func() (driver.Rows, error) { return nil, myErr(n) })
		if err := conn.probe(context.Background(), cn, "8.4.0"); err == nil || conn.state != capUnknown {
			t.Errorf("error %d on the probe: err = %v, state %v", n, err, conn.state)
		}
		// the probe's second statement, which arrives with its result set
		conn, cn, _ = probeConn(func() (driver.Rows, error) {
			return probeRows(one(int64(1)), fset{cols: []string{"a", "b", "c"}, nextErr: myErr(n)}), nil
		})
		if err := conn.probe(context.Background(), cn, "8.4.0"); err == nil || conn.state != capUnknown {
			t.Errorf("error %d in the probe's second result set: err = %v, state %v", n, err, conn.state)
		}
		// the row of the forwarding probe
		conn, cn, fc := probeConn(func() (driver.Rows, error) { return goodProbe(), nil })
		fc.fwd = func() (driver.Rows, error) { return rowsOf(fset{cols: []string{"a", "b"}, rowErr: myErr(n)}), nil }
		if err := conn.probe(context.Background(), cn, "8.4.0"); err == nil || conn.state != capUnknown {
			t.Errorf("error %d reading the forwarding probe: err = %v, state %v", n, err, conn.state)
		}
		// init
		ic := unready(&connector{}, &minConn{script: []resp{{nil, myErr(n)}}})
		if err := ic.init(context.Background()); err == nil || ic.c.refused() {
			t.Errorf("error %d on init: err = %v, refused %v", n, err, ic.c.refused())
		}
	}
}

// A connector whose init or probe ended with no verdict probes nothing for retryInterval, so a server that keeps
// failing that way is asked once per interval and not by every pipeline: those meanwhile send nothing.
func TestPrepareWaitsAfterNoVerdict(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	start := time.Unix(1000, 0)
	now := start
	c := &connector{now: func() time.Time { return now }}
	attempt := func(mc *minConn) (sent int, err error) {
		cn := unready(c, mc)
		err = cn.prepare(ctx)
		if cn.ready != (err == nil) || mc.closed {
			t.Fatalf("err = %v: ready %v, closed %v", err, cn.ready, mc.closed)
		}
		return len(mc.log()), err
	}
	failing := func() *minConn { return &minConn{script: []resp{{err: errTransport}}} }
	declined := func(err, cause error) bool {
		return errors.Is(err, genrt.ErrWireNotApplicable) && errors.Is(err, cause)
	}

	if n, err := attempt(failing()); n != 1 || !declined(err, errTransport) {
		t.Fatalf("the first attempt: %d queries, %v", n, err)
	}
	for _, wait := range []time.Duration{0, retryInterval / 2, retryInterval - 1} {
		now = start.Add(wait)
		if n, err := attempt(failing()); n != 0 || !declined(err, errCoolingDown) {
			t.Fatalf("%v after the failure: %d queries, %v", wait, n, err)
		}
	}
	now = start.Add(retryInterval)
	if n, err := attempt(failing()); n != 1 || !declined(err, errTransport) {
		t.Fatalf("after the interval: %d queries, %v", n, err)
	}
	now = now.Add(retryInterval - 1) // the interval restarts with each failed attempt
	if n, err := attempt(failing()); n != 0 || !declined(err, errCoolingDown) {
		t.Fatalf("after another failure: %d queries, %v", n, err)
	}
	now = now.Add(1)
	if n, err := attempt(capableConn()); n != 5 || err != nil { // the session facts and four probes
		t.Fatalf("success: %d queries, %v", n, err)
	}
	if n, err := attempt(capableConn()); n != 1 || err != nil { // nothing is probed any more
		t.Fatalf("after the success: %d queries, %v", n, err)
	}
	// once the connector knows what the server runs, a connection that fails to read its facts (one that met a
	// restart) does not make the others wait
	if n, err := attempt(failing()); n != 1 || !declined(err, errTransport) {
		t.Fatalf("a failure once probed: %d queries, %v", n, err)
	}
	if n, err := attempt(capableConn()); n != 1 || err != nil {
		t.Fatalf("the next connection: %d queries, %v", n, err)
	}
}

func closedChan() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

// The connector's own clock is the wall clock. The end of an attempt wakes those that wait for it, and only an
// inconclusive one starts a cool-down.
func TestConnectorClock(t *testing.T) {
	t.Parallel()
	before := time.Now()
	if got := (&connector{}).clock(); got.Before(before) {
		t.Fatalf("clock %v before %v", got, before)
	}
	for _, inconclusive := range []bool{false, true} {
		c := &connector{}
		if probing, err := c.startAttempt(context.Background()); !probing || err != nil {
			t.Fatalf("the first attempt: probing %v, err %v", probing, err)
		}
		waiters := c.probing
		c.endAttempt(inconclusive)
		select {
		case <-waiters:
		default:
			t.Fatal("the end of the attempt does not wake those that wait for it")
		}
		probing, err := c.startAttempt(context.Background())
		if probing == inconclusive || errors.Is(err, errCoolingDown) != inconclusive {
			t.Fatalf("after an attempt, inconclusive %v: probing %v, err %v", inconclusive, probing, err)
		}
	}
}

// parkCtx reports each time Done is asked for, which startAttempt does only to wait for an attempt in flight.
type parkCtx struct {
	context.Context
	parked chan<- struct{}
}

func (c parkCtx) Done() <-chan struct{} {
	c.parked <- struct{}{}
	return c.Context.Done()
}

// While what the server runs is unknown, one connection at a time probes it: the pipelines of the others send
// nothing and wait for its verdict. A success lets each read its own session facts; behind a failure they run
// sequentially. The prober's own context ending does not end the probe.
func TestOneConnectionAtATimeProbes(t *testing.T) {
	t.Parallel()
	const waiters = 8
	for name, fail := range map[string]error{"the probe succeeds": nil, "the probe fails": errTransport} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := &connector{}
			entered, gate := make(chan struct{}), make(chan struct{})
			first := &minConn{route: func(q string) (driver.Rows, error, bool) {
				if !strings.HasPrefix(q, "SELECT @@max_allowed_packet") {
					return nil, nil, false
				}
				close(entered)
				<-gate
				if fail != nil {
					return nil, fail, true
				}
				return rowsOf(one(int64(1<<20), []byte("utf8mb4"), []byte("8.4.0"))), nil, true
			}, script: []resp{{rows: goodProbe()}}}
			pctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			prober := make(chan error, 1)
			go func() { prober <- unready(c, first).prepare(pctx) }()
			<-entered
			parked := make(chan struct{}, 2*waiters)
			conns := make([]*minConn, waiters)
			errs := make(chan error, waiters)
			for i := range conns {
				mc := capableConn()
				conns[i] = mc
				go func() { errs <- unready(c, mc).prepare(parkCtx{context.Background(), parked}) }()
			}
			for range waiters {
				<-parked
			}
			for i, mc := range conns {
				if q := mc.log(); len(q) != 0 {
					t.Errorf("waiter %d sent %q while the first one probed", i, q)
				}
			}
			cancel()
			close(gate)
			if err := <-prober; !errors.Is(err, fail) || first.deadCtx != 0 {
				t.Fatalf("the prober: %v, %d queries on an ended context", err, first.deadCtx)
			}
			for range waiters {
				if err := <-errs; (fail == nil) != (err == nil) || fail != nil && !errors.Is(err, errCoolingDown) {
					t.Errorf("a waiter: %v", err)
				}
			}
			want := 0
			if fail == nil {
				want = 1 // the session facts only
			}
			for i, mc := range conns {
				if q := mc.log(); len(q) != want {
					t.Errorf("waiter %d sent %q", i, q)
				}
			}
		})
	}
}

// A caller waits for one attempt at most, and no longer than its context: behind one attempt that is still
// unknown and another already probing, it runs sequentially (errProbing).
func TestWaitForAnAttemptIsBounded(t *testing.T) {
	t.Parallel()
	// The attempt waited for has ended (closed), and another is in flight (not nil) as the caller looks again.
	c := &connector{probing: closedChan()}
	if probing, err := c.startAttempt(context.Background()); probing || !errors.Is(err, errProbing) {
		t.Fatalf("behind two attempts: probing %v, err %v", probing, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c = &connector{probing: make(chan struct{})}
	if probing, err := c.startAttempt(ctx); probing || !errors.Is(err, context.Canceled) {
		t.Fatalf("a caller whose context ended: probing %v, err %v", probing, err)
	}
	mc := &minConn{}
	err := unready(c, mc).prepare(ctx)
	if !errors.Is(err, genrt.ErrWireNotApplicable) || !errors.Is(err, context.Canceled) || len(mc.log()) != 0 {
		t.Fatalf("a pipeline whose context ended while it waited: %v after %q", err, mc.log())
	}
}

// A pipeline the connection declines runs sequentially, filed under the reason why: a pipeline that requires the
// wire fails, saying so. Nothing of it is sent, or the driver says that nothing was.
func TestDeclinedPipelinesSayWhy(t *testing.T) {
	t.Parallel()
	fresh := func(c *connector) func(*minConn) *conn {
		return func(mc *minConn) *conn { c.loc = time.UTC; return unready(c, mc) }
	}
	for _, tc := range []struct {
		name   string
		conn   func(mc *minConn) *conn
		script []resp
		reason genrt.FallbackReason
		sent   int
		cause  error
	}{
		{"another probes", fresh(&connector{probing: closedChan()}), nil, genrt.FallbackProbing, 0, errProbing},
		{"cooling down", fresh(&connector{retryAt: time.Unix(1<<40, 0)}), nil,
			genrt.FallbackProbing, 0, errCoolingDown},
		{"the session facts cannot be read", fresh(&connector{}), []resp{{err: errTransport}},
			genrt.FallbackServer, 1, errTransport},
		{"the server refuses them", fresh(&connector{}), []resp{{err: myErr(1193)}}, genrt.FallbackServer, 1, nil},
		{"the server is known not to run batches", fresh(&connector{state: capNo}), nil, genrt.FallbackServer, 0, nil},
		{"the batch does not fit", func(mc *minConn) *conn { cn := newConn(mc); cn.maxPacket = 16; return cn }, nil,
			genrt.FallbackPacketSize, 0, nil},
		{"the driver found the connection closed before sending", newConn, []resp{{err: driver.ErrBadConn}},
			genrt.FallbackServer, 1, driver.ErrBadConn},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mc := &minConn{script: tc.script}
			db := openFake(t, fakeConnector{conn: tc.conn(mc)})
			cache := genrt.NewStmtCache(genrt.WithWire(genrt.WireRequired))
			t.Cleanup(func() { _ = cache.Close() })
			err := genrt.RunPipelineTx(context.Background(), db, cache, nil, false, genrt.EngineMySQL, nil, nil,
				func(p *genrt.Pipeline) error {
					p.QueueExec(1, tryDesc, genrt.RenderInput{}, genrt.MakeVariantKey(1, 0, 0, 0), nil, nil, nil)
					return nil
				})
			var wre *genrt.WireRequiredError
			if !errors.As(err, &wre) || wre.Reason != tc.reason ||
				tc.cause != nil && !strings.Contains(wre.Detail, tc.cause.Error()) {
				t.Fatalf("%v, want reason %v because of %v", err, tc.reason, tc.cause)
			}
			if q := mc.log(); len(q) != tc.sent || mc.begins != 0 {
				t.Fatalf("sent %q, %d transactions begun", q, mc.begins)
			}
		})
	}
}

func TestInit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	facts := func(max driver.Value) *frows {
		return rowsOf(one(max, []byte("utf8mb4"), []byte("10.11.4-MariaDB")))
	}
	sized := func(max driver.Value) func() (driver.Rows, error) {
		return func() (driver.Rows, error) { return facts(max), nil }
	}
	good := func() (driver.Rows, error) { return goodProbe(), nil }
	for _, tc := range []struct {
		name      string
		facts     func() (driver.Rows, error)
		probe     func() (driver.Rows, error)
		drvLimit  int
		wantErr   bool
		maxPacket int
		state     capState // after init
	}{
		{"success", sized(int64(4096)), good, 0, false, 4096, capYes},
		{"the driver's limit is smaller", sized(int64(4096)), good, 1000, false, 1000, capYes},
		{"the driver's limit is larger", sized([]byte("4096")), good, 1 << 20, false, 4096, capYes},
		{"query refused by the server", probeFails(myErr(1193)), nil, 0, false, 0, capNo},
		{"a server short of memory", probeFails(myErr(1037)), nil, 0, true, 0, capUnknown},
		{"transport error", probeFails(errTransport), nil, 0, true, 0, capUnknown},
		{"row refused by the server", func() (driver.Rows, error) {
			return rowsOf(fset{cols: []string{"a", "b", "c"}, rowErr: myErr(1142)}), nil
		}, nil, 0, false, 0, capNo},
		{"row read fails", func() (driver.Rows, error) {
			return rowsOf(fset{cols: []string{"a", "b", "c"}, rowErr: errTransport}), nil
		}, nil, 0, true, 0, capUnknown},
		{"close fails", func() (driver.Rows, error) {
			r := facts(int64(1))
			r.closeErr = errTransport
			return r, nil
		}, nil, 0, true, 0, capUnknown},
		{"unknown max_allowed_packet", sized(nil), nil, 0, false, 0, capNo},
		{"zero max_allowed_packet", sized(int64(0)), nil, 0, false, 0, capNo},
		{"probe transport error", sized(int64(4096)), probeFails(errTransport), 0, true, 4096, capUnknown},
		{"probe says no", sized(int64(4096)), probeFails(myErr(1064)), 0, false, 4096, capNo},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mc := &minConn{route: func(q string) (driver.Rows, error, bool) {
				switch {
				case strings.HasPrefix(q, "SELECT @@max_allowed_packet"):
					r, err := tc.facts()
					return r, err, true
				case strings.HasPrefix(q, "SET @sqlgen_probe"):
					r, err := tc.probe()
					return r, err, true
				}
				return nil, nil, false
			}}
			c := &connector{maxPacket: tc.drvLimit}
			cn := unready(c, mc)
			err := cn.init(ctx)
			if (err != nil) != tc.wantErr {
				t.Fatalf("init err = %v", err)
			}
			if cn.maxPacket != tc.maxPacket || c.state != tc.state {
				t.Fatalf("maxPacket = %d state = %v", cn.maxPacket, c.state)
			}
			if tc.state == capYes && (cn.charset != "utf8mb4" || !c.returning) {
				t.Fatalf("charset = %q, RETURNING = %v", cn.charset, c.returning)
			}
		})
	}
}

func TestConnectorConnectSendsNothing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	if _, err := (&connector{base: fakeConnector{err: errTransport}}).Connect(ctx); !errors.Is(err, errTransport) {
		t.Fatalf("err = %v", err)
	}
	closed := false
	_, err := (&connector{base: fakeConnector{conn: connNoQuery{&closed}}}).Connect(ctx)
	if err == nil || !strings.Contains(err.Error(), "unexpected connection type") || !closed {
		t.Fatalf("err = %v, closed = %v", err, closed)
	}
	mc := &minConn{}
	c := &connector{base: fakeConnector{conn: mc}}
	dc, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cn := dc.(*conn); cn.Conn != mc || cn.ready || cn.inTx || len(mc.log()) != 0 || c.state != capUnknown {
		t.Fatalf("a pooled connection must be opened without queries: %+v %q", cn, mc.log())
	}
}

// capableConn answers init and the probes like a capable MySQL 8.4.
func capableConn() *minConn {
	return &minConn{script: []resp{{rows: factsRows()}, {rows: goodProbe()}}}
}

// factsRows are the session facts of a MySQL 8.4.
func factsRows() *frows { return rowsOf(one(int64(1<<20), []byte("utf8mb4"), []byte("8.4.0"))) }

// seqConnector hands out its connections in order.
type seqConnector struct {
	mu    sync.Mutex
	conns []driver.Conn
}

func (s *seqConnector) Connect(context.Context) (driver.Conn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.conns) == 0 {
		return nil, errTransport
	}
	c := s.conns[0]
	s.conns = s.conns[1:]
	return c, nil
}
func (s *seqConnector) Driver() driver.Driver { return fakeDriver{} }

// The first pipeline of a pooled connection reads the session facts and probes the server on that connection;
// later ones send their batch only.
func TestPooledConnectionPipelines(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mc := capableConn()
	mc.script = append(mc.script, resp{rows: okSets()}, resp{rows: okSets()})
	cn := unready(&connector{loc: time.UTC}, mc)
	for i, opts := range []*sql.TxOptions{nil, {ReadOnly: true}} {
		if err := cn.ExecTxPipeline(ctx, opts, selUpdOps(nil, nil)); err != nil {
			t.Fatalf("pipeline %d: %v", i, err)
		}
	}
	q := mc.log() // the session facts, four probes, two batches
	if len(q) != 7 || !strings.Contains(q[5], "START TRANSACTION;") || !strings.Contains(q[6], "READ ONLY") {
		t.Fatalf("queries = %q", q)
	}

	// a server that cannot run pipelines is asked once, and the connection is kept for the caller's statements
	mc = &minConn{script: []resp{{rows: factsRows()}, {err: myErr(1064)}}}
	cn = unready(&connector{loc: time.UTC}, mc)
	for i := range 2 {
		if err := cn.ExecTxPipeline(ctx, nil, selUpdOps(nil, nil)); !errors.Is(err, errNotCapable) {
			t.Fatalf("not capable, pipeline %d: %v", i, err)
		}
	}
	if len(mc.log()) != 2 || mc.closed {
		t.Fatalf("queries = %q, closed = %v", mc.log(), mc.closed)
	}
}

func TestForwardingToABasicDriverConn(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mc := &minConn{}
	cn := unready(&connector{single: true}, mc)
	if _, err := cn.ExecContext(ctx, "x", nil); !errors.Is(err, driver.ErrSkip) {
		t.Fatalf("ExecContext = %v", err)
	}
	if _, err := cn.PrepareContext(ctx, "x"); err == nil || err.Error() != "fake: prepare" {
		t.Fatalf("PrepareContext = %v", err)
	}
	if cn.Ping(ctx) != nil || cn.ResetSession(ctx) != nil || !cn.IsValid() {
		t.Fatal("Ping/ResetSession/IsValid must be no-ops without driver support")
	}
	if err := cn.CheckNamedValue(&driver.NamedValue{}); !errors.Is(err, driver.ErrSkip) {
		t.Fatalf("CheckNamedValue = %v", err)
	}
	if closed := false; !(&conn{Conn: connNoQuery{&closed}}).IsValid() {
		t.Fatal("a driver that cannot tell is taken to be valid")
	}
	mc.script = []resp{{rows: rowsOf(one(int64(1)))}}
	if r, err := cn.QueryContext(ctx, "SELECT 1", nil); err != nil || r == nil {
		t.Fatalf("QueryContext = %v, %v", r, err)
	}
}

func TestForwardingToADriverConnWithEveryInterface(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	fc := &fullConn{minConn: &minConn{}, valid: true}
	cn := &conn{Conn: fc, qc: fc, c: &connector{single: true}}
	if _, err := cn.ExecContext(ctx, "x", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := cn.PrepareContext(ctx, "p"); err != nil {
		t.Fatal(err)
	}
	if cn.Ping(ctx) != nil || cn.ResetSession(ctx) != nil || cn.CheckNamedValue(&driver.NamedValue{}) != nil || !cn.IsValid() {
		t.Fatal("forwarding")
	}
	fc.valid = false
	if cn.IsValid() {
		t.Fatal("IsValid must reflect the driver connection")
	}
	if _, err := cn.BeginTx(ctx, driver.TxOptions{ReadOnly: true}); err != nil || !fc.beginOpts.ReadOnly {
		t.Fatalf("BeginTx: %v %+v", err, fc.beginOpts)
	}
	if got := strings.Join(fc.calls, ","); got != "exec:x,prepare:p,ping,reset,check,begintx" {
		t.Fatalf("calls = %s", got)
	}
}

func TestExecGuards(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ops := func() []genrt.PipelineOp { return selUpdOps(nil, nil) }

	// render errors pass through, nothing is sent
	mc := &minConn{}
	cn := newConn(mc)
	bad := ops()
	bad[1].Args = []any{make(chan int), int64(1)}
	if err := cn.ExecTxPipeline(ctx, nil, bad); !errors.Is(err, genrt.ErrWireNotApplicable) {
		t.Fatalf("render error: %v", err)
	}
	err := cn.ExecTxPipeline(ctx, &sql.TxOptions{Isolation: sql.LevelLinearizable}, ops())
	if !errors.Is(err, genrt.ErrWireNotApplicable) {
		t.Fatalf("isolation: %v", err)
	}
	// oversized batch
	cn.maxPacket = 64
	err = cn.ExecTxPipeline(ctx, nil, ops())
	if !errors.Is(err, genrt.ErrWireNotApplicable) || !strings.Contains(err.Error(), "max_allowed_packet") {
		t.Fatalf("oversized: %v", err)
	}
	if len(mc.log()) != 0 {
		t.Fatalf("a refused batch sent %v", mc.log())
	}
}

func okSets() *frows {
	return rowsOf(selSet([]driver.Value{int64(1), int64(10)}, []driver.Value{int64(2), int64(20)}), sumSet(int64(-1), int64(1)))
}

func TestSendDeliversRowsAndCounts(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var scanned int64
	mc := &minConn{script: []resp{{rows: okSets()}}}
	cn := newConn(mc)
	ops := selUpdOps(nil, &scanned)
	if err := cn.ExecTxPipeline(ctx, nil, ops); err != nil {
		t.Fatal(err)
	}
	if scanned != 2 || ops[0].RowCount != 2 || ops[1].RowCount != 1 {
		t.Fatalf("scanned %d, counts %d / %d", scanned, ops[0].RowCount, ops[1].RowCount)
	}
	if q := mc.log(); len(q) != 1 || !strings.HasPrefix(q[0], "SET @sqlgen_p=-1;") || !strings.Contains(q[0], "START TRANSACTION") {
		t.Fatalf("queries = %q", q)
	}
}

func TestSendAssertionFailure(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	failing := func() *frows {
		return rowsOf(selSet([]driver.Value{int64(1), int64(10)}), sumSet(int64(1), int64(0)))
	}
	// own transaction: the batch rolled itself back; the error carries the counts
	mc := &minConn{script: []resp{{rows: failing()}}}
	ops := selUpdOps(nil, nil)
	err := newConn(mc).ExecTxPipeline(ctx, nil, ops)
	var ae *sqlgen.AssertionError
	if !errors.As(err, &ae) || ae.Statement != "Upd" || ae.Want != 1 || ae.Got != 0 || !ae.GotKnown || ops[1].Err != err {
		t.Fatalf("err = %v (%+v)", err, ae)
	}
	if isCommitError(err) {
		t.Fatal("an assertion failure is not a commit error")
	}
	if len(mc.log()) != 1 {
		t.Fatalf("queries = %q", mc.log())
	}
}

func TestSendAbort(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stop := errors.New("stop")
	abortOp := genrt.PipelineOp{Desc: &genrt.QueryDescriptor{Name: "Abort"}, Decorators: genrt.OpDecorators{AssertRows: -1, IsAbort: true}, AbortErr: stop}
	mc := &minConn{script: []resp{{rows: rowsOf(sumSet(int64(0)))}}}
	ops := []genrt.PipelineOp{abortOp}
	err := newConn(mc).ExecTxPipeline(ctx, nil, ops)
	if err != stop || ops[0].Err != stop {
		t.Fatalf("err = %v", err)
	}
}

func TestSendProtocolAnomalies(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name        string
		rows        func() driver.Rows
		wantMessage string
	}{
		{"fewer result sets than expected", func() driver.Rows { return rowsOf(selSet([]driver.Value{int64(1), int64(10)})) }, "fewer result sets"},
		{"the summary has no row", func() driver.Rows { return rowsOf(selSet(), fset{cols: []string{"f", "n"}}) }, "no summary row"},
		{"the summary row fails to read", func() driver.Rows { return rowsOf(selSet(), fset{cols: []string{"f", "n"}, rowErr: errTransport}) }, errTransport.Error()},
		{"the summary result set fails to open", func() driver.Rows {
			return rowsOf(selSet(), fset{cols: []string{"f", "n"}, nextErr: errTransport})
		}, errTransport.Error()},
		{"the summary is not made of integers", func() driver.Rows { return rowsOf(selSet(), sumSet(int64(-1), []byte("many"))) }, "want an integer"},
		{"the summary names an operation that does not exist", func() driver.Rows { return rowsOf(selSet(), sumSet(int64(9), int64(1))) }, "names operation 9"},
		{"rows that cannot move to the next result set", func() driver.Rows { return onlyRows{rowsOf(selSet(), sumSet(int64(-1), int64(1)))} }, "fewer result sets"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// own transaction: the outcome of the COMMIT is unknown
			mc := &minConn{script: []resp{{rows: tc.rows()}}}
			err := newConn(mc).ExecTxPipeline(ctx, nil, selUpdOps(nil, nil))
			if err == nil || !strings.Contains(err.Error(), tc.wantMessage) || !isCommitError(err) {
				t.Fatalf("own tx: err = %v (commit error: %v), want %q", err, isCommitError(err), tc.wantMessage)
			}
		})
	}
}

// Once the server answers the SELECT behind the batch's end, that end ran: a failure from there on, in a batch
// that ends in a plain COMMIT or whose summary says no guard failed, is one of a COMMITTED transaction
// (ErrCommittedResultUnreadable, never retried, whatever code it carries). A batch whose end could have been the
// ROLLBACK of a failed guard stays of unknown outcome without that summary, and is not retried either.
func TestFailureBehindTheEndOfABatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	guarded := func() []genrt.PipelineOp { return selUpdOps(nil, nil) }
	plain := func() []genrt.PipelineOp {
		ops := selUpdOps(nil, nil)
		ops[1].Decorators.AssertRows = -1
		return ops
	}
	type outcome uint8
	const (
		committed   outcome = iota // ErrCommittedResultUnreadable
		commitError                // a *genrt.CommitError: unknown outcome, unless its cause proves a rollback
		rolledBack                 // a failed guard: nothing was committed
	)
	for _, cause := range []error{errTransport, context.Canceled, myErr(1317), myErr(1213), myErr(1205)} {
		for _, c := range []struct {
			name string
			ops  func() []genrt.PipelineOp
			rows func() *frows
			want outcome
		}{
			{"plain COMMIT, the summary row fails", plain, func() *frows {
				return rowsOf(selSet(), fset{cols: []string{"n"}, rowErr: cause})
			}, committed},
			{"plain COMMIT, the answer fails behind the summary row", plain, func() *frows {
				r := rowsOf(selSet(), sumSet(int64(1)))
				r.closeErr = cause
				return r
			}, committed},
			{"guards passed, the answer fails behind the summary row", guarded, func() *frows {
				r := rowsOf(selSet(), sumSet(int64(-1), int64(1)))
				r.closeErr = cause
				return r
			}, committed},
			{"a guard failed, the answer fails behind the summary row", guarded, func() *frows {
				r := rowsOf(selSet(), sumSet(int64(1), int64(0)))
				r.closeErr = cause
				return r
			}, rolledBack},
			{"COMMIT or ROLLBACK, the summary row fails", guarded, func() *frows {
				return rowsOf(selSet(), fset{cols: []string{"f", "n"}, rowErr: cause})
			}, commitError},
			{"the summary is not reached", plain, func() *frows {
				return rowsOf(selSet(), fset{cols: []string{"n"}, nextErr: cause})
			}, commitError},
		} {
			t.Run(c.name+", "+cause.Error(), func(t *testing.T) {
				t.Parallel()
				// a server error makes fail ask where the batch was: at its COMMIT
				mc := &minConn{script: []resp{{rows: c.rows()}, {rows: rowsOf(one(int64(2)))}}}
				err := newConn(mc).ExecTxPipeline(ctx, nil, c.ops())
				if got := errors.Is(err, sqlgen.ErrCommittedResultUnreadable); got != (c.want == committed) {
					t.Fatalf("err = %v: reported committed %v", err, got)
				}
				switch c.want {
				case committed:
					if !errors.Is(err, cause) || isCommitError(err) || genrt.IsRetryableTxError(err, false) {
						t.Fatalf("err = %v (commit error %v)", err, isCommitError(err))
					}
					if len(mc.log()) != 1 {
						t.Fatalf("a committed batch needs no recovery turn: %q", mc.log())
					}
				case commitError:
					// the runtime marks a *genrt.CommitError unknown unless its cause proves a rollback: a cause that
					// would has to come marked already, unless it is the server's answer to the COMMIT itself
					// (here, where the batch stopped before the summary), whose code decides: a deadlock or lock
					// timeout rolled back
					var ce *genrt.CommitError
					var me *mysql.MySQLError
					rolled := c.name == "the summary is not reached" && errors.As(cause, &me) && me.Number != 1317
					marked := errors.As(err, &ce) && errors.Is(err, cause)
					if !marked || genrt.IsRetryableTxError(ce.Err, true) != rolled {
						t.Fatalf("err = %v (commit error %v)", err, isCommitError(err))
					}
				case rolledBack:
					if !errors.Is(err, cause) {
						t.Fatalf("err = %v", err)
					}
				}
			})
		}
	}
}

// A plain COMMIT stays confirmed when the summary behind it makes no sense; a scan error met before says more
// than what fails behind it.
func TestUnreadableSummaryBehindAPlainCommit(t *testing.T) {
	t.Parallel()
	scanErr := errors.New("fake: scan")
	for _, c := range []struct {
		name    string
		summary fset
		scanErr error
		want    string
	}{
		{"no row", fset{cols: []string{"n"}}, nil, "no summary row"},
		{"not an integer", sumSet([]byte("many")), nil, "want an integer"},
		{"the rows did not scan either", fset{cols: []string{"n"}}, scanErr, scanErr.Error()},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ops := selUpdOps(c.scanErr, nil)
			ops[1].Decorators.AssertRows = -1
			mc := &minConn{script: []resp{{rows: rowsOf(selSet([]driver.Value{int64(1), int64(1)}), c.summary)}}}
			err := newConn(mc).ExecTxPipeline(context.Background(), nil, ops)
			if !errors.Is(err, sqlgen.ErrCommittedResultUnreadable) || !strings.Contains(err.Error(), c.want) || isCommitError(err) {
				t.Fatalf("err = %v", err)
			}
		})
	}
}

// A reply that ends without a single result set never got to the summary behind the end of the batch: unlike a
// summary without its row, it confirms nothing. The connection the driver keeps may still hold the transaction:
// it is rolled back.
func TestReplyWithoutAnyResultSet(t *testing.T) {
	t.Parallel()
	for name, assert := range map[string]int64{"plain COMMIT": -1, "COMMIT or ROLLBACK": 1} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ops := selUpdOps(nil, nil)[1:] // an UPDATE only: the summary is the batch's one result set
			ops[0].Decorators.AssertRows = assert
			mc := &minConn{script: []resp{{rows: rowsOf(fset{})}, {rows: rowsOf(one(int64(0)))}}}
			err := newConn(mc).ExecTxPipeline(context.Background(), nil, ops)
			log := mc.log()
			if !errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) || errors.Is(err, sqlgen.ErrCommittedResultUnreadable) ||
				!strings.Contains(err.Error(), "no summary row") || genrt.IsRetryableTxError(err, false) ||
				len(log) != 2 || !strings.HasPrefix(log[1], "ROLLBACK;") || mc.closed {
				t.Fatalf("err = %v after %q (closed %v)", err, log, mc.closed)
			}
		})
	}
}

// Once the batch was sent, its COMMIT included, a lost connection never makes it go out again, whatever error says
// so: neither the driver, nor the sequential path, nor the retry policy of the transaction, which runs a connection
// lost ahead of a COMMIT again.
func TestLostConnectionBehindASentBatchIsNotResent(t *testing.T) {
	t.Parallel()
	insert := &genrt.QueryDescriptor{Name: "Ins", StmtID: 1, StmtVerb: genrt.VerbInsert, StaticSQL: "INSERT INTO t VALUES (1)", Segments: []string{"INSERT INTO t VALUES (1)"}}
	summary := func() fset { return sumSet(int64(-1), int64(1)) }
	faults := map[string]struct {
		script    func(lost error) []resp
		committed bool // the server is known to have committed
		answered  bool // the server's error, not the loss behind it, is the one reported
	}{
		"no answer": {script: func(lost error) []resp { return []resp{{err: lost}} }},
		"lost while the summary row is read": {committed: true, script: func(lost error) []resp {
			return []resp{{rows: rowsOf(fset{cols: []string{"f", "n"}, rowErr: lost})}}
		}},
		"lost behind the summary": {committed: true, script: func(lost error) []resp {
			return []resp{{rows: &frows{sets: []fset{summary()}, closeErr: lost}}}
		}},
		"a statement fails, the recovery finds the connection lost": {answered: true, script: func(lost error) []resp {
			return []resp{{err: myErr(1105)}, {err: lost}}
		}},
	}
	for name, fault := range faults {
		for _, lost := range []error{mysql.ErrInvalidConn, driver.ErrBadConn, io.ErrUnexpectedEOF} {
			// ErrBadConn for the batch itself is the driver's word that nothing was sent
			if lost == driver.ErrBadConn && name == "no answer" {
				continue
			}
			t.Run(name+", "+lost.Error(), func(t *testing.T) {
				t.Parallel()
				first := capableConn()
				first.script = append(first.script, fault.script(lost)...)
				conns := []*minConn{first}
				for range 2 { // for the attempts that must not come
					conns = append(conns, &minConn{script: append([]resp{{rows: factsRows()}}, fault.script(lost)...)})
				}
				pool := &seqConnector{conns: []driver.Conn{conns[0], conns[1], conns[2]}}
				db := openFake(t, &connector{base: pool, loc: time.UTC})
				cache := genrt.NewStmtCache()
				t.Cleanup(func() { _ = cache.Close() })
				attempts := 0
				retry := sqlgen.WithTxRetry(sqlgen.TxRetryPolicy{MaxRetries: 2, BaseDelay: 1, MaxDelay: time.Microsecond})
				err := genrt.RunPipelineTx(context.Background(), db, cache, nil, false, genrt.EngineMySQL, nil, []sqlgen.TxOption{retry}, func(p *genrt.Pipeline) error {
					attempts++
					p.QueueExec(1, insert, genrt.RenderInput{}, genrt.MakeVariantKey(1, 0, 0, 0), nil, nil, nil)
					return nil
				})
				if errors.Is(err, lost) == fault.answered || isMySQL(err, 1105) != fault.answered ||
					errors.Is(err, sqlgen.ErrCommittedResultUnreadable) != fault.committed || errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) == fault.committed {
					t.Fatalf("err = %v, want committed %v, else unknown", err, fault.committed)
				}
				batches, recoveries, sequential := 0, 0, 0
				for _, c := range conns {
					sequential += c.begins
					for _, q := range c.log() {
						switch {
						case strings.HasPrefix(q, "SET @sqlgen_p=-1;"):
							batches++
						case strings.HasPrefix(q, "ROLLBACK;SELECT @sqlgen_p;"):
							recoveries++
						}
					}
				}
				want := 0
				if fault.answered { // the server's error: the recovery must have gone out, to find the loss
					want = 1
				}
				if attempts != 1 || batches != 1 || recoveries != want || sequential != 0 {
					t.Fatalf("%d attempts, %d batches, %d recoveries, %d sequential transactions (err %v)",
						attempts, batches, recoveries, sequential, err)
				}
			})
		}
	}
}

// A scan error of a result is read after the whole batch answered: in a transaction of its own that COMMITTED
// (no guard failed) the error says so (ErrCommittedResultUnreadable, never a *CommitError: the outcome is
// known); when a guard failed the batch rolled back and the scan error is returned as is.
func TestSendScanErrorIsNotACommitError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	scanErr := errors.New("fake: scan")
	var scanned int64
	mc := &minConn{script: []resp{{rows: okSets()}}}
	err := newConn(mc).ExecTxPipeline(ctx, nil, selUpdOps(scanErr, &scanned))
	if !errors.Is(err, sqlgen.ErrCommittedResultUnreadable) || !errors.Is(err, scanErr) || isCommitError(err) {
		t.Fatalf("committed: err = %v", err)
	}
	if len(mc.log()) != 1 {
		t.Fatalf("a scan error must not trigger a recovery turn: %q", mc.log())
	}
	// the assertion of the update failed: rolled back
	mc = &minConn{script: []resp{{rows: rowsOf(selSet([]driver.Value{int64(1), int64(10)}), sumSet(int64(1), int64(0)))}}}
	if err := newConn(mc).ExecTxPipeline(ctx, nil, selUpdOps(scanErr, nil)); err != scanErr {
		t.Fatalf("rolled back: err = %v", err)
	}
}

// A context that ends once the batch is answered stops the reading of its rows, not the commit that the server
// confirmed.
func TestContextEndingWhileTheAnswersAreRead(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var scanned int64 = -1
	mc := &minConn{route: func(string) (driver.Rows, error, bool) {
		cancel()
		return okSets(), nil, true
	}}
	err := newConn(mc).ExecTxPipeline(ctx, nil, selUpdOps(nil, &scanned))
	if !errors.Is(err, sqlgen.ErrCommittedResultUnreadable) || !errors.Is(err, context.Canceled) || isCommitError(err) {
		t.Fatalf("err = %v", err)
	}
	if scanned != -1 || len(mc.log()) != 1 || mc.closed {
		t.Fatalf("scanned %d, queries %q, closed %v", scanned, mc.log(), mc.closed)
	}
}

// Two selects: the scan of the first fails, the rest of the result sets is still drained and the summary
// is not applied.
func TestScanErrorDrainsTheRemainingResultSets(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	scanErr := errors.New("fake: scan")
	var second int64
	sel := &genrt.QueryDescriptor{Name: "Sel", StmtVerb: genrt.VerbSelect, Segments: []string{"SELECT id, v FROM t WHERE id = ", ""}, Slots: []genrt.Slot{{Kind: genrt.SlotScalar}}}
	mk := func() []genrt.PipelineOp {
		return []genrt.PipelineOp{
			{Desc: sel, Args: []any{int64(1)}, HasResultCols: true, Decorators: genrt.OpDecorators{AssertRows: -1}, ScanWireRows: scanFn(scanErr, nil)},
			{Desc: sel, Args: []any{int64(2)}, HasResultCols: true, Decorators: genrt.OpDecorators{AssertRows: -1}, ScanWireRows: scanFn(nil, &second)},
		}
	}
	// without assertions there is no summary at all
	r := rowsOf(selSet([]driver.Value{int64(1), int64(1)}), selSet([]driver.Value{int64(2), int64(2)}))
	mc := &minConn{script: []resp{{rows: r}}}
	cn := newConn(mc)
	if err := cn.ExecTxPipeline(ctx, nil, mk()); !errors.Is(err, scanErr) {
		t.Fatalf("err = %v", err)
	}
	if r.cur != 1 || second != 0 || !r.closed {
		t.Fatalf("the second result set was not drained: cur = %d, scanned = %d, closed = %v", r.cur, second, r.closed)
	}
	// without summary: success and a failing Close
	r = rowsOf(selSet([]driver.Value{int64(1), int64(1)}), selSet([]driver.Value{int64(2), int64(2)}))
	ops := mk()
	ops[0].ScanWireRows = scanFn(nil, nil)
	mc = &minConn{script: []resp{{rows: r}}}
	cn = newConn(mc)
	if err := cn.ExecTxPipeline(ctx, nil, ops); err != nil || second != 1 || ops[1].RowCount != 1 {
		t.Fatalf("err = %v, scanned = %d", err, second)
	}
	r = rowsOf(selSet(), selSet())
	r.closeErr = errTransport
	mc = &minConn{script: []resp{{rows: r}}}
	cn = newConn(mc)
	if err := cn.ExecTxPipeline(ctx, nil, mk()); !errors.Is(err, errTransport) {
		t.Fatalf("err = %v", err)
	}
	// without summary: the next result set is missing
	mc = &minConn{script: []resp{{rows: rowsOf(selSet())}}}
	cn = newConn(mc)
	if err := cn.ExecTxPipeline(ctx, nil, mk()); err == nil || !strings.Contains(err.Error(), "fewer result sets") {
		t.Fatalf("err = %v", err)
	}
	// with a summary the scan error of the first set wins over everything after it
	withSummary := selUpdOps(scanErr, nil)
	mc = &minConn{script: []resp{{rows: okSets()}}}
	if err := newConn(mc).ExecTxPipeline(ctx, nil, withSummary); !errors.Is(err, scanErr) {
		t.Fatalf("err = %v", err)
	}
	// without summary, in a transaction of its own: the plain COMMIT answered, the batch committed
	mc = &minConn{script: []resp{{rows: rowsOf(selSet([]driver.Value{int64(1), int64(1)}), selSet([]driver.Value{int64(2), int64(2)}))}}}
	err := newConn(mc).ExecTxPipeline(ctx, nil, mk())
	if !errors.Is(err, sqlgen.ErrCommittedResultUnreadable) || !errors.Is(err, scanErr) || isCommitError(err) {
		t.Fatalf("err = %v", err)
	}
}

func TestFailRecoversAndAttributes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pRow := func(p driver.Value) resp { return resp{rows: rowsOf(one(p))} }
	for _, tc := range []struct {
		name       string
		recovery   []resp
		wantCommit bool
		wantErrOp  int // -1: none
		queries    int
		closed     bool // the position is unknown: the connection is closed, which rolls the transaction back
	}{
		{"error of the first operation", []resp{pRow(int64(0))}, false, 0, 2, false},
		{"error of the second operation", []resp{pRow(int64(1))}, false, 1, 2, false},
		{"error of the COMMIT", []resp{pRow(int64(2))}, true, -1, 2, false},
		{"error of START TRANSACTION", []resp{pRow(int64(-1))}, false, -1, 2, false},
		{"position as bytes", []resp{pRow([]byte("1"))}, false, 1, 2, false},
		{"unreadable position", []resp{pRow("x")}, true, -1, 2, true},
		{"recovery turn refused", []resp{{err: myErr(1105)}}, true, -1, 2, true},
		{"recovery turn on a dead connection", []resp{{err: errTransport}}, true, -1, 2, true},
		{"recovery row missing", []resp{{rows: rowsOf(fset{cols: []string{"p"}})}}, true, -1, 2, true},
		{"recovery close fails", []resp{{rows: &frows{sets: []fset{one(int64(1))}, closeErr: errTransport}}}, true, -1, 2, true},
		{"DEALLOCATE of an unknown statement is ignored", []resp{{rows: &frows{sets: []fset{one(int64(1))}, closeErr: myErr(1243)}}}, false, 1, 2, false},
		{"TiDB's DEALLOCATE of an unknown statement is ignored", []resp{{rows: &frows{sets: []fset{one(int64(1))}, closeErr: myErr(8111)}}}, false, 1, 2, false},
		{"other server error of the recovery", []resp{{rows: &frows{sets: []fset{one(int64(1))}, closeErr: myErr(1105)}}}, true, -1, 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dbErr := myErr(1062)
			mc := &minConn{script: append([]resp{{err: dbErr}}, tc.recovery...)}
			ops := selUpdOps(nil, nil)
			err := newConn(mc).ExecTxPipeline(ctx, nil, ops)
			if !isMySQL(err, 1062) {
				t.Fatalf("err = %v", err)
			}
			if isCommitError(err) != tc.wantCommit {
				t.Fatalf("commit error = %v, want %v", isCommitError(err), tc.wantCommit)
			}
			for i := range ops {
				if (ops[i].Err != nil) != (i == tc.wantErrOp) {
					t.Fatalf("ops[%d].Err = %v, want attribution to op %d", i, ops[i].Err, tc.wantErrOp)
				}
			}
			q := mc.log()
			if len(q) != tc.queries || q[1] != "ROLLBACK;SELECT @sqlgen_p;DEALLOCATE PREPARE sqlgen_s;" {
				t.Fatalf("queries = %q", q[1:])
			}
			if mc.closed != tc.closed {
				t.Fatalf("connection closed = %v, want %v", mc.closed, tc.closed)
			}
		})
	}

	// a batch without a guard has no prepared statement to deallocate
	noGuard := func() []genrt.PipelineOp {
		ops := selUpdOps(nil, nil)
		ops[1].Decorators.AssertRows = -1
		return ops
	}
	mc := &minConn{script: []resp{{err: myErr(1062)}, pRow(int64(1))}}
	if err := newConn(mc).ExecTxPipeline(ctx, nil, noGuard()); !isMySQL(err, 1062) {
		t.Fatal(err)
	}
	if q := mc.log(); q[1] != "ROLLBACK;SELECT @sqlgen_p;" {
		t.Fatalf("queries = %q", q)
	}
}

func TestTransportErrorIsACommitError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mc := &minConn{script: []resp{{err: errTransport}}}
	err := newConn(mc).ExecTxPipeline(ctx, nil, selUpdOps(nil, nil))
	if !isCommitError(err) || !errors.Is(err, errTransport) {
		t.Fatalf("own tx: %v", err)
	}
	if len(mc.log()) != 1 {
		t.Fatal("no recovery turn is attempted on a dead connection")
	}
	// a canceled context is a non-server error as well; the driver keeps the connection, on which the transaction is
	// rolled back
	mc = &minConn{script: []resp{{err: context.Canceled}, {rows: rowsOf(one(int64(0)))}}}
	err = newConn(mc).ExecTxPipeline(ctx, nil, selUpdOps(nil, nil))
	if !isCommitError(err) || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled: %v", err)
	}
	if log := mc.log(); len(log) != 2 || !strings.HasPrefix(log[1], "ROLLBACK;") || mc.closed {
		t.Fatalf("canceled: %q, closed %v", log, mc.closed)
	}
}

// The counter column that tells how many rows a RETURNING statement produced is hidden from the scan.
func TestSetRowsHidesTheRowCounter(t *testing.T) {
	t.Parallel()
	inner := rowsOf(fset{cols: []string{"id", "v", "k"}, rows: [][]driver.Value{{int64(1), int64(2), int64(1)}, {int64(3), int64(4), int64(2)}}})
	tr := &setRows{inner: inner, trim: 1}
	if got := tr.Columns(); len(got) != 2 {
		t.Fatalf("Columns = %v", got)
	}
	dest := make([]driver.Value, 2)
	for _, want := range [][2]int64{{1, 2}, {3, 4}} {
		if err := tr.Next(dest); err != nil || dest[0] != want[0] || dest[1] != want[1] {
			t.Fatalf("Next = %v, %v", dest, err)
		}
	}
	if err := tr.Next(dest); err != io.EOF {
		t.Fatalf("Next at the end = %v", err)
	}
	if tr.Close() != nil || inner.closed {
		t.Fatal("setRows.Close must not close the underlying rows")
	}
	// no trim: straight through; an empty column list is tolerated with trim
	plain := &setRows{inner: rowsOf(fset{cols: []string{"a"}, rows: [][]driver.Value{{int64(9)}}})}
	d1 := make([]driver.Value, 1)
	if got := plain.Columns(); len(got) != 1 || plain.Next(d1) != nil || d1[0] != int64(9) {
		t.Fatalf("plain: %v %v", plain.Columns(), d1)
	}
	if got := (&setRows{inner: rowsOf(fset{}), trim: 1}).Columns(); len(got) != 0 {
		t.Fatalf("Columns = %v", got)
	}
}

// RETURNING (MariaDB): a guarded INSERT ... RETURNING has its counter column trimmed on the way in.
func TestReturningStatementTrimsTheCounter(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ret := &genrt.QueryDescriptor{
		Name: "InsRet", StmtVerb: genrt.VerbInsert,
		Segments: []string{"INSERT INTO t (id, v) ", "", ", ", "", " RETURNING ", ""},
		Slots:    []genrt.Slot{{Kind: genrt.SlotInsertValuesOpen}, {Kind: genrt.SlotScalar}, {Kind: genrt.SlotScalar}, {Kind: genrt.SlotInsertValuesClose}, {Kind: genrt.SlotSelectCols}},

		SelectColExprs: []string{"id", "v"},
	}
	ops := []genrt.PipelineOp{{Desc: ret, Args: []any{int64(7), int64(70)}, HasResultCols: true, IsSingleRow: true,
		Decorators:   genrt.OpDecorators{AssertRows: 1},
		ScanWireRows: scanFn(nil, nil)}}
	mc := &minConn{script: []resp{{rows: rowsOf(
		fset{cols: []string{"id", "v", "k"}, rows: [][]driver.Value{{int64(7), int64(70), int64(1)}}},
		sumSet(int64(-1), int64(1)),
	)}}}
	cn := newConn(mc)
	cn.c.returning = true
	if err := cn.ExecTxPipeline(ctx, nil, ops); err != nil {
		t.Fatal(err)
	}
	if ops[0].RowCount != 1 {
		t.Fatalf("RowCount = %d", ops[0].RowCount)
	}
	// without RETURNING support the batch cannot be expressed
	cn.c.returning = false
	if err := cn.ExecTxPipeline(ctx, nil, ops); !errors.Is(err, genrt.ErrWireNotApplicable) {
		t.Fatalf("err = %v", err)
	}
}

// The forwarding probe (assignment inside an expression, DO LAST_INSERT_ID) is a separate verdict: a
// server that refuses it keeps the base capability; a transport error fails the probe and is not cached.
func TestProbeForwardingVerdicts(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name             string
		fwd              func() (driver.Rows, error)
		wantErr, wantFwd bool
		wantState        capState
	}{
		{"capable", nil, false, true, capYes},
		{"assignment refused", func() (driver.Rows, error) { return nil, myErr(1064) }, false, false, capYes},
		{"wrong value", func() (driver.Rows, error) { return rowsOf(one(int64(1), int64(0))), nil }, false, false, capYes},
		{"stale id", func() (driver.Rows, error) { return rowsOf(one(int64(2), int64(7))), nil }, false, false, capYes},
		{"no row", func() (driver.Rows, error) { return rowsOf(fset{cols: []string{"a", "b"}}), nil }, false, false, capYes},
		{"close fails", func() (driver.Rows, error) {
			r := rowsOf(one(int64(2), int64(0)))
			r.closeErr = myErr(1064)
			return r, nil
		}, false, false, capYes},
		{"transport error", func() (driver.Rows, error) { return nil, errTransport }, true, false, capUnknown},
		{"short of prepared statements", probeFails(myErr(1461)), true, false, capUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, cn, mc := probeConn(func() (driver.Rows, error) { return goodProbe(), nil })
			mc.fwd = tc.fwd
			err := c.probe(ctx, cn, "8.4.0")
			if (err != nil) != tc.wantErr {
				t.Fatalf("probe err = %v, want error: %v", err, tc.wantErr)
			}
			ok, _, _, fwd, _, _ := c.capable()
			if c.state != tc.wantState || ok != (tc.wantState == capYes) || fwd != tc.wantFwd {
				t.Fatalf("state = %v capable = %v forward = %v", c.state, ok, fwd)
			}
		})
	}
}

// The runtime reads a capability from its method being there, so an absent one is part of the contract: nothing is
// described. The present ones are asserted next to conn.
func TestConnDescribesNothing(t *testing.T) {
	t.Parallel()
	if _, ok := any((*conn)(nil)).(wire.ParamDescriber); ok {
		t.Error("conn implements ParamDescriber")
	}
}

// The probe of SAVEPOINT and RELEASE SAVEPOINT says whether batches run in a transaction of the caller's: success
// inside a transaction or 1305 (the savepoint is gone at once: no transaction is open) say yes; success outside one
// (autocommit off, a proxy that ignores savepoints there) or any other server error no; an error that is not the
// server's leaves everything unknown.
func TestProbeOfTxBatches(t *testing.T) {
	t.Parallel()
	closing := func(err error) func() (driver.Rows, error) {
		return func() (driver.Rows, error) {
			r := rowsOf(fset{})
			r.closeErr = err
			return r, nil
		}
	}
	for _, tc := range []struct {
		name      string
		inTx      bool
		tp        func() (driver.Rows, error)
		txBatches bool
		state     capState
	}{
		{"run inside a transaction", true, closing(nil), true, capYes},
		{"run outside one", false, closing(nil), false, capYes},
		{"1305 outside one", false, probeFails(myErr(1305)), true, capYes},
		{"1305 inside one (the server ended it)", true, probeFails(myErr(1305)), true, capYes},
		{"1305 when closed", false, closing(myErr(1305)), true, capYes},
		{"refused (a proxy)", false, probeFails(myErr(1064)), false, capYes},
		{"the catch-all of TiDB and Vitess", true, probeFails(myErr(1105)), false, capYes},
		{"refused when closed", false, closing(myErr(1295)), false, capYes},
		{"transport error", false, probeFails(errTransport), false, capUnknown},
		{"an unusable connection", false, probeFails(driver.ErrBadConn), false, capUnknown},
		{"the probe ran out of time", false, probeFails(context.DeadlineExceeded), false, capUnknown},
		{"transport error when closed", false, closing(errTransport), false, capUnknown},
	} {
		c, cn, mc := probeConn(func() (driver.Rows, error) { return goodProbe(), nil })
		cn.inTx = tc.inTx
		mc.tp = tc.tp
		err := c.probe(context.Background(), cn, "8.4.0")
		_, _, _, _, _, txBatches := c.capable()
		if (err != nil) != (tc.state == capUnknown) || c.state != tc.state || txBatches != tc.txBatches {
			t.Errorf("%s: err = %v, state %v, txBatches %v", tc.name, err, c.state, txBatches)
		}
	}
}

// ---- the guard against stacked statements ----

// Over every text of up to four of these symbols: on a connector that keeps the caller's statements single, a text
// stacks exactly when something but ASCII white space follows its first ';'. On one whose caller turned
// multiStatements on, nothing does.
func TestStacksOfEveryShortText(t *testing.T) {
	t.Parallel()
	single, multi := &connector{single: true, interpolate: true}, &connector{interpolate: true}
	symbols := []string{"a", ";", " ", "\t", "\n", "\r", "\v", "\f", "'", "-", "\x00", " "}
	var walk func(q string, more int)
	walk = func(q string, more int) {
		_, behind, found := strings.Cut(q, ";")
		want := found && strings.Trim(behind, " \t\n\r\v\f") != ""
		if got := single.stacks(q, nil); got != want || multi.stacks(q, nil) {
			t.Fatalf("stacks(%q) = %v, want %v (multiStatements: %v)", q, got, want, multi.stacks(q, nil))
		}
		if more == 0 {
			return
		}
		for _, s := range symbols {
			walk(q+s, more-1)
		}
	}
	walk("", 4)
}

// With interpolateParams an argument becomes part of the text: one that holds a ';', or is of a type the guard does
// not know, stacks. Without it the driver binds arguments through a prepared statement.
func TestStacksArguments(t *testing.T) {
	t.Parallel()
	type name string
	for _, tc := range []struct {
		args   []any
		stacks bool
	}{
		{nil, false},
		{[]any{nil, int64(1), uint64(2), 1.5, true, time.Unix(0, 0)}, false},
		{[]any{"plain", []byte("bytes"), json.RawMessage(`{"a":1}`)}, false},
		{[]any{"a;b"}, true},
		{[]any{[]byte(";")}, true},
		{[]any{json.RawMessage(`";"`)}, true},
		{[]any{int(1)}, true},
		{[]any{name("plain")}, true},
		{[]any{struct{}{}}, true},
		{[]any{int64(1), "ok", "; DROP TABLE t"}, true},
	} {
		args := make([]driver.NamedValue, len(tc.args))
		for i, v := range tc.args {
			args[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
		}
		const q = "SELECT ?;"
		if got := (&connector{single: true, interpolate: true}).stacks(q, args); got != tc.stacks {
			t.Errorf("interpolated %#v: stacks = %v", tc.args, got)
		}
		if (&connector{single: true}).stacks(q, args) || (&connector{interpolate: true}).stacks(q, args) {
			t.Errorf("%#v stacks although bound by the server, or allowed by the caller", tc.args)
		}
	}
}

// A statement that could stack is handed back to database/sql (driver.ErrSkip), which prepares it: nothing of it
// reaches the driver's text protocol.
func TestStackedStatementsAreSkipped(t *testing.T) {
	t.Parallel()
	semicolon := []driver.NamedValue{{Ordinal: 1, Value: "a;b"}}
	for _, tc := range []struct {
		name    string
		query   string
		args    []driver.NamedValue
		skipped bool
	}{
		{"one statement", "DELETE FROM t", nil, false},
		{"a trailing ';'", "DELETE FROM t; \n", nil, false},
		{"two statements", "SELECT 1; DELETE FROM t", nil, true},
		{"an argument with ';'", "SELECT ?", semicolon, true},
	} {
		fc := &fullConn{minConn: &minConn{script: []resp{{rows: rowsOf(one(int64(1)))}}}}
		cn := &conn{Conn: fc, qc: fc, c: &connector{single: true, interpolate: true}}
		_, eerr := cn.ExecContext(context.Background(), tc.query, tc.args)
		_, qerr := cn.QueryContext(context.Background(), tc.query, tc.args)
		sent := slices.Concat(fc.calls, fc.log())
		if tc.skipped {
			if eerr != driver.ErrSkip || qerr != driver.ErrSkip || len(sent) != 0 {
				t.Errorf("%s: %v, %v, sent %q", tc.name, eerr, qerr, sent)
			}
		} else if eerr != nil || qerr != nil || !slices.Equal(sent, []string{"exec:" + tc.query, tc.query}) {
			t.Errorf("%s: %v, %v, sent %q", tc.name, eerr, qerr, sent)
		}
	}
}

// A statement declined for its ';' that the server does not prepare (1295) fails with an *UnpreparableError naming
// the way out, which still unwraps to the server's error. Any other failure, or a statement prepared without being
// declined first (an explicit Prepare, which go-sql-driver refuses the same way), is the driver's error as it is.
func TestUnpreparableDeclinedStatement(t *testing.T) {
	t.Parallel()
	const routine = "CREATE PROCEDURE p() BEGIN DO 1; DO 2; END"
	exec := func(c *conn) error { _, err := c.ExecContext(context.Background(), routine, nil); return err }
	query := func(c *conn) error { _, err := c.QueryContext(context.Background(), routine, nil); return err }
	none := func(*conn) error { return driver.ErrSkip }
	for _, tc := range []struct {
		name    string
		decline func(*conn) error
		query   string
		prepE   error
		hinted  bool
	}{
		{"declined by Exec", exec, routine, myErr(1295), true},
		{"declined by Query", query, routine, myErr(1295), true},
		{"prepared without a decline", none, routine, myErr(1295), false},
		{"another statement prepared", exec, "DO 1; DO 2", myErr(1295), false},
		{"another server error", exec, routine, myErr(1064), false},
		{"not the server's error", exec, routine, errTransport, false},
	} {
		mc := &minConn{prepE: tc.prepE}
		cn := &conn{Conn: mc, qc: mc, c: &connector{single: true}}
		if err := tc.decline(cn); err != driver.ErrSkip {
			t.Fatalf("%s: %v", tc.name, err)
		}
		_, err := cn.PrepareContext(context.Background(), tc.query)
		var ue *UnpreparableError
		var me *mysql.MySQLError
		mine := errors.As(tc.prepE, &me)
		if errors.As(err, &ue) != tc.hinted || !errors.Is(err, tc.prepE) || errors.As(err, &me) != mine {
			t.Errorf("%s: %v", tc.name, err)
		}
		if tc.hinted && (me.Number != 1295 || !strings.Contains(err.Error(), "multiStatements")) {
			t.Errorf("%s: %v", tc.name, err)
		}
		if cn.declined != "" {
			t.Errorf("%s: the decline outlives the prepare", tc.name)
		}
	}
}

// ---- transactions of the caller's ----

// A connection knows whether a transaction begun through database/sql is open on it, until its Commit or Rollback,
// whatever they return: only then does it run batches in it, and only outside one batches of their own transaction.
func TestTransactionsAreTracked(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	begins := map[string]func(*conn) (driver.Tx, error){
		"Begin":   (*conn).Begin,
		"BeginTx": func(c *conn) (driver.Tx, error) { return c.BeginTx(ctx, driver.TxOptions{}) },
	}
	ends := map[string]func(driver.Tx) error{"Commit": driver.Tx.Commit, "Rollback": driver.Tx.Rollback}
	for beginName, begin := range begins {
		for endName, end := range ends {
			for _, endErr := range []error{nil, errTransport} {
				name := fmt.Sprintf("%s, %s returns %v", beginName, endName, endErr)
				mc := &minConn{endE: endErr}
				cn := newConn(mc)
				outside := func() {
					t.Helper()
					pre := &genrt.Preamble{SQL: []string{"SAVEPOINT a"}}
					plain := cn.ExecPipeline(ctx, selUpdOps(nil, nil))
					after := cn.ExecPipelineAfter(ctx, pre, selUpdOps(nil, nil))
					for _, err := range []error{plain, after} {
						declined := err == errNotInTx && errors.Is(err, genrt.ErrWireNotApplicable)
						if !declined || pre.Sent || pre.Done != 0 {
							t.Fatalf("%s, outside a transaction: %v, preamble %+v", name, err, pre)
						}
					}
				}
				outside()
				tx, err := begin(cn)
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				err = cn.ExecTxPipeline(ctx, nil, selUpdOps(nil, nil))
				if !errors.Is(err, genrt.ErrWireNotApplicable) {
					t.Fatalf("%s: a batch of its own transaction inside the caller's: %v", name, err)
				}
				if err := end(tx); !errors.Is(err, endErr) {
					t.Fatalf("%s: %v", name, err)
				}
				outside()
				if len(mc.log()) != 0 {
					t.Fatalf("%s: sent %q", name, mc.log())
				}
			}
		}
	}
	// a transaction that did not begin is not open
	basic := &minConn{beginE: errTransport}
	full := &fullConn{minConn: &minConn{beginE: errTransport}}
	for name, cn := range map[string]*conn{"Begin": newConn(basic), "BeginTx": {Conn: full}} {
		if tx, err := cn.Begin(); !errors.Is(err, errTransport) || tx != nil || cn.inTx {
			t.Errorf("%s fails: tx %v, err %v, in a transaction %v", name, tx, err, cn.inTx)
		}
	}
}

// inTx is a connection in a transaction of the caller's, on mc.
func inTx(t *testing.T, mc *minConn) *conn {
	t.Helper()
	cn := newConn(mc)
	if _, err := cn.Begin(); err != nil {
		t.Fatal(err)
	}
	return cn
}

// guardMarkerRe matches the marker that the end of a batch raises for the failed assertion of operation 1, on a
// server that cannot prepare ROLLBACK TO SAVEPOINT.
var guardMarkerRe = regexp.MustCompile(`WHEN 1 THEN '(sg:[A-Za-z0-9_-]{11}:1)'`)

// Every way a batch in a transaction of the caller's can end, for the batch of selUpdOps: what is reported and to
// which operation, what else is sent, how much of the preamble is known to have run, and whether the connection is
// kept or closed because what the batch left of the transaction is unknown.
func TestBatchInACallersTransaction(t *testing.T) {
	t.Parallel()
	const (
		recovery = "SELECT @sqlgen_p,@sqlgen_b;DEALLOCATE PREPARE sqlgen_s;"
		undo     = "ROLLBACK TO SAVEPOINT sqlgen_sp_a0_1;RELEASE SAVEPOINT sqlgen_sp_a0_1;SELECT @sqlgen_f,@sqlgen_n1;"
	)
	type outcome uint8
	const (
		kept     outcome = iota // the connection stays in the transaction
		lost                    // closed, the error wraps driver.ErrBadConn
		unsent                  // driver.ErrBadConn as is: the driver sent nothing
		declined                // nothing ran: ErrWireNotApplicable, the preamble unsent, the runtime goes on sequentially
	)
	scanErr := errors.New("fake: scan")
	row := []driver.Value{int64(1), int64(10)}
	answered := func(sets ...fset) func(string) resp {
		return func(string) resp { return resp{rows: rowsOf(sets...)} }
	}
	okAnswer := func(string) resp { return resp{rows: okSets()} }
	failed := func(err error) func(string) resp { return func(string) resp { return resp{err: err} } }
	closeFails := func(err error, sets ...fset) func(string) resp {
		return func(string) resp { return resp{rows: &frows{sets: sets, closeErr: err}} }
	}
	guardFailed := answered(selSet(row), sumSet(int64(1), int64(0)))
	// behind the SELECT's rows, as the summary's result set is asked for
	behindRows := func(err error) func(string) resp {
		return answered(selSet(row), fset{cols: []string{"f", "n"}, nextErr: err})
	}
	marker := func(q string) error {
		m := guardMarkerRe.FindStringSubmatch(q)
		if m == nil {
			return fmt.Errorf("no marker in %q", q)
		}
		return syntaxErrorNear(m[1])
	}
	raised := func(q string) resp { return behindRows(marker(q))(q) }
	rows := func(sets ...fset) resp { return resp{rows: rowsOf(sets...)} }
	at := func(p int64) []resp { return []resp{rows(one(p, int64(0)))} } // batch 0 of the connection
	undone := []resp{rows(sumSet(int64(1), int64(0)))}
	for _, tc := range []struct {
		name     string
		prepares bool // the server prepares ROLLBACK TO SAVEPOINT
		dies     bool // the driver closes the connection as the batch fails
		batch    func(q string) resp
		behind   []resp // the answers to what is sent behind the batch
		scanErr  error
		wantErr  error  // errors.Is
		wantNum  uint16 // the server's error number
		wantText string // with wantErr and wantNum all zero: no error
		wantOp   int    // the operation an error is stored in, -1 for none
		then     []string
		done     int // statements of the preamble known to have run
		outcome  outcome
	}{
		{name: "success", batch: okAnswer, wantOp: -1, done: 2},
		{name: "a failed assertion in the summary", prepares: true, batch: guardFailed,
			wantErr: sqlgen.ErrAssertionFailed, wantOp: 1, done: 2},
		{name: "a failed assertion in the summary, and rows that do not scan", prepares: true, batch: guardFailed,
			scanErr: scanErr, wantErr: scanErr, wantOp: 1, done: 2},
		{name: "rows that do not scan", batch: okAnswer, scanErr: scanErr, wantErr: scanErr, wantOp: -1, done: 2},

		{name: "a raised guard is undone", batch: raised, behind: undone,
			wantErr: sqlgen.ErrAssertionFailed, wantOp: 1, then: []string{undo}, done: 2},
		{name: "a raised guard behind rows that do not scan", batch: raised, behind: undone, scanErr: scanErr,
			wantErr: scanErr, wantOp: 1, then: []string{undo}, done: 2},
		{name: "undoing a guard is refused", batch: raised, behind: []resp{{err: myErr(1305)}},
			wantNum: 1305, wantOp: -1, then: []string{undo}, done: 2, outcome: lost},
		{name: "undoing a guard loses the connection", batch: raised, behind: []resp{{err: errTransport}},
			wantErr: errTransport, wantOp: -1, then: []string{undo}, done: 2, outcome: lost},
		{name: "the undoing answers no summary", batch: raised, behind: []resp{rows(fset{cols: []string{"f", "n"}})},
			wantErr: io.EOF, wantOp: -1, then: []string{undo}, done: 2, outcome: lost},
		{name: "the undoing's summary names no failure", batch: raised,
			behind:  []resp{rows(sumSet(int64(-1), int64(1)))},
			wantErr: errUnexpectedAnswer, wantOp: -1, then: []string{undo}, done: 2, outcome: lost},
		{name: "the undoing's summary is not readable", batch: raised, behind: []resp{rows(sumSet(int64(1), "x"))},
			wantErr: errUnexpectedAnswer, wantOp: -1, then: []string{undo}, done: 2, outcome: lost},
		{name: "the undoing's answer fails behind the summary", batch: raised,
			behind:  []resp{{rows: &frows{sets: []fset{sumSet(int64(1), int64(0))}, closeErr: errTransport}}},
			wantErr: errTransport, wantOp: 1, then: []string{undo}, done: 2, outcome: lost},
		// only the end of the batch, behind every operation's rows, raises a guard
		{name: "the marker ahead of the rows is a database error",
			batch:  func(q string) resp { return resp{err: marker(q)} },
			behind: at(0), wantNum: 1064, wantOp: 0, then: []string{recovery}, done: 2},

		{name: "a database error of the first operation", batch: failed(myErr(1062)), behind: at(0),
			wantNum: 1062, wantOp: 0, then: []string{recovery}, done: 2},
		{name: "a database error of the second", batch: behindRows(myErr(1213)), behind: at(1),
			wantNum: 1213, wantOp: 1, then: []string{recovery}, done: 2},
		{name: "a database error while rows are streamed",
			batch:  answered(fset{cols: []string{"id", "v"}, rowErr: myErr(1062)}),
			behind: at(0), wantNum: 1062, wantOp: 0, then: []string{recovery}, done: 2},
		{name: "a database error ahead of the operations", batch: failed(myErr(1062)), behind: at(-1),
			wantNum: 1062, wantOp: -1, then: []string{recovery}, done: 2},
		{name: "the first statement of the preamble fails", batch: failed(myErr(1062)), behind: at(-3),
			wantNum: 1062, wantOp: -1, then: []string{recovery}},
		{name: "the second statement of the preamble fails", batch: failed(myErr(1062)), behind: at(-4),
			wantNum: 1062, wantOp: -1, then: []string{recovery}, done: 1},
		// TiDB parses the whole text first: @sqlgen_b still names an earlier batch (or none), nothing ran
		{name: "the server refused the whole text", batch: failed(myErr(1064)),
			behind:  []resp{rows(one(int64(3), int64(7)))},
			wantErr: genrt.ErrWireNotApplicable, wantOp: -1, then: []string{recovery}, outcome: declined},
		{name: "the server refused the whole text of a first batch", batch: failed(myErr(1064)),
			behind:  []resp{rows(one(nil, nil))},
			wantErr: genrt.ErrWireNotApplicable, wantOp: -1, then: []string{recovery}, outcome: declined},
		{name: "the server had rolled the transaction back", batch: failed(myErr(1305)), behind: at(-2),
			wantNum: 1305, wantText: "no longer open", wantOp: -1, then: []string{recovery}, outcome: lost},
		{name: "the end of the batch fails", batch: behindRows(myErr(1105)), behind: at(2),
			wantNum: 1105, wantText: "end of the batch", wantOp: -1, then: []string{recovery}, done: 2, outcome: lost},
		{name: "the recovery is refused", batch: failed(myErr(1062)), behind: []resp{{err: myErr(1317)}},
			wantNum: 1062, wantOp: -1, then: []string{recovery}, outcome: lost},
		{name: "the recovery loses the connection", batch: failed(myErr(1062)), behind: []resp{{err: errTransport}},
			wantNum: 1062, wantOp: -1, then: []string{recovery}, outcome: lost},
		{name: "the server's error ends the connection, which cannot be asked", dies: true, batch: failed(myErr(1053)),
			wantNum: 1053, wantOp: -1, outcome: lost},
		{name: "the recovery answers no position", batch: failed(myErr(1062)), behind: []resp{rows(one("x", int64(0)))},
			wantNum: 1062, wantOp: -1, then: []string{recovery}, outcome: lost},

		// nothing says how far the batch ran: no recovery
		{name: "no summary row", batch: answered(selSet(row), fset{cols: []string{"f", "n"}}),
			wantText: "no summary row", wantOp: -1, outcome: lost},
		{name: "a server error reading the summary",
			batch:   answered(selSet(row), fset{cols: []string{"f", "n"}, rowErr: myErr(1317)}),
			wantNum: 1317, wantOp: -1, outcome: lost},
		{name: "a summary that is not numbers", batch: answered(selSet(row), sumSet(int64(-1), "x")),
			wantText: "want an integer", wantOp: -1, outcome: lost},
		{name: "a summary that names no operation", batch: answered(selSet(row), sumSet(int64(9), int64(1))),
			wantText: "names operation 9", wantOp: -1, outcome: lost},
		{name: "a server error behind the summary",
			batch:   closeFails(myErr(1317), selSet(row), sumSet(int64(-1), int64(1))),
			wantNum: 1317, wantOp: -1, outcome: lost},
		{name: "fewer result sets than the batch has", batch: answered(selSet(row)),
			wantText: "fewer result sets", wantOp: -1, outcome: lost},
		{name: "a transport error", batch: failed(errTransport), wantErr: errTransport, wantOp: -1, outcome: lost},
		{name: "the context ends while the batch runs", batch: failed(context.Canceled),
			wantErr: context.Canceled, wantOp: -1, outcome: lost},

		{name: "the driver found the connection closed", batch: failed(driver.ErrBadConn),
			wantErr: driver.ErrBadConn, wantOp: -1, outcome: unsent},
	} {
		for _, withPre := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, preamble %v", tc.name, withPre), func(t *testing.T) {
				t.Parallel()
				mc := &minConn{script: slices.Clone(tc.behind)}
				for i, r := range mc.script {
					if fr, ok := r.rows.(*frows); ok {
						own := *fr // rows are consumed: each run reads its own
						mc.script[i].rows = &own
					}
				}
				mc.route = func(q string) (driver.Rows, error, bool) {
					if !strings.HasPrefix(q, "SET @sqlgen_ac=") {
						return nil, nil, false
					}
					mc.dead = tc.dies
					r := tc.batch(q)
					return r.rows, r.err, true
				}
				cn := inTx(t, mc)
				cn.c.savepoints = tc.prepares
				ops := selUpdOps(tc.scanErr, nil)
				var pre *genrt.Preamble
				var err error
				if withPre {
					pre = &genrt.Preamble{SQL: []string{"SAVEPOINT a", "SAVEPOINT b"}}
					err = cn.ExecPipelineAfter(context.Background(), pre, ops)
				} else {
					err = cn.ExecPipeline(context.Background(), ops)
				}

				succeeds := tc.wantErr == nil && tc.wantNum == 0 && tc.wantText == ""
				if succeeds != (err == nil) || tc.wantErr != nil && !errors.Is(err, tc.wantErr) ||
					tc.wantNum != 0 && !isMySQL(err, tc.wantNum) ||
					tc.wantText != "" && !strings.Contains(err.Error(), tc.wantText) {
					t.Fatalf("err = %v", err)
				}
				for i := range ops {
					if (ops[i].Err != nil) != (i == tc.wantOp) {
						t.Fatalf("ops[%d].Err = %v, want an error on operation %d", i, ops[i].Err, tc.wantOp)
					}
				}
				if tc.wantOp >= 0 && tc.scanErr == nil && tc.outcome == kept && ops[tc.wantOp].Err != err {
					t.Fatalf("returned %v, the operation holds %v", err, ops[tc.wantOp].Err)
				}
				if mc.closed != (tc.outcome == lost) || errors.Is(err, driver.ErrBadConn) != (tc.outcome == lost || tc.outcome == unsent) {
					t.Fatalf("connection closed %v, err = %v", mc.closed, err)
				}
				if tc.outcome == unsent && err != driver.ErrBadConn {
					t.Fatalf("err = %#v, want the driver's own", err)
				}
				q := mc.log()
				if !slices.Equal(q[1:], tc.then) {
					t.Fatalf("behind the batch: %q, want %q", q[1:], tc.then)
				}
				ahead, _, found := strings.Cut(q[0], "SET @sqlgen_p=-1;")
				const check = "SET @sqlgen_ac=(SELECT 1 UNION ALL SELECT 1 FROM DUAL WHERE @@autocommit=0);" +
					"SET @sqlgen_b=0,@sqlgen_p=-2;SAVEPOINT sqlgen_sp_tx;RELEASE SAVEPOINT sqlgen_sp_tx;"
				if !found || !strings.HasPrefix(ahead, check) ||
					strings.Contains(q[0], "START TRANSACTION") || strings.Contains(q[0], "COMMIT") ||
					strings.Contains(ahead, "SAVEPOINT a;") != withPre ||
					strings.Contains(ahead, "SAVEPOINT b;") != withPre {
					t.Fatalf("batch = %q", q[0])
				}
				if withPre && (pre.Sent != (tc.outcome != unsent && tc.outcome != declined) || pre.Done != tc.done) {
					t.Fatalf("preamble: sent %v, done %d", pre.Sent, pre.Done)
				}
			})
		}
	}
}

// What the connection declines in a transaction of the caller's, or does not get to send, leaves the connection and
// the transaction alone, and the preamble to the runtime.
func TestBatchInACallersTransactionNotSent(t *testing.T) {
	t.Parallel()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name     string
		setup    func(cn *conn, ops []genrt.PipelineOp)
		ctx      context.Context
		want     error
		declined bool // the pipeline runs sequentially
		sent     int  // queries that are not the batch
	}{
		{"the server runs no savepoints", func(cn *conn, _ []genrt.PipelineOp) { cn.c.txBatches = false },
			context.Background(), errNoTxBatches, true, 0},
		{"the session facts cannot be read", func(cn *conn, _ []genrt.PipelineOp) { cn.ready = false },
			context.Background(), errTransport, true, 1},
		{"an argument cannot be inlined", func(_ *conn, ops []genrt.PipelineOp) {
			ops[1].Args = []any{make(chan int), int64(1)}
		}, context.Background(), genrt.ErrWireNotApplicable, true, 0},
		{"the batch does not fit", func(cn *conn, _ []genrt.PipelineOp) { cn.maxPacket = 16 },
			context.Background(), genrt.ErrWireNotApplicable, true, 0},
		{"the context has ended", func(*conn, []genrt.PipelineOp) {}, canceled, context.Canceled, false, 0},
	} {
		mc := &minConn{script: []resp{{err: errTransport}}}
		cn := inTx(t, mc)
		ops := selUpdOps(nil, nil)
		tc.setup(cn, ops)
		pre := &genrt.Preamble{SQL: []string{"SAVEPOINT a"}}
		err := cn.ExecPipelineAfter(tc.ctx, pre, ops)
		if !errors.Is(err, tc.want) || errors.Is(err, genrt.ErrWireNotApplicable) != tc.declined {
			t.Errorf("%s: %v", tc.name, err)
		}
		if len(mc.log()) != tc.sent || mc.closed || !cn.inTx || pre.Sent || pre.Done != 0 {
			t.Errorf("%s: sent %q, closed %v, preamble %+v", tc.name, mc.log(), mc.closed, pre)
		}
	}
}

// Each batch of a connection names its savepoints apart from those of the batches before it, which stay in the
// transaction after a database error. The rewrite of the real-engine tests sees each batch, not its recovery.
func TestBatchesNameTheirSavepointsApart(t *testing.T) {
	t.Parallel()
	mc := &minConn{script: []resp{{rows: okSets()}, {err: myErr(1062)}, {rows: rowsOf(one(int64(0), int64(1)))}}}
	cn := inTx(t, mc)
	cn.c.rewrite = func(q string) string { return q + "/*seen*/" }
	if err := cn.ExecPipeline(context.Background(), selUpdOps(nil, nil)); err != nil {
		t.Fatal(err)
	}
	if err := cn.ExecPipeline(context.Background(), selUpdOps(nil, nil)); !isMySQL(err, 1062) {
		t.Fatal(err)
	}
	q := mc.log()
	if len(q) != 3 || !strings.Contains(q[0], "SAVEPOINT sqlgen_sp_a0_1;") ||
		!strings.Contains(q[1], "SAVEPOINT sqlgen_sp_a1_1;") {
		t.Fatalf("queries = %q", q)
	}
	seen := func(i int) bool { return strings.HasSuffix(q[i], "/*seen*/") }
	if !seen(0) || !seen(1) || seen(2) {
		t.Fatalf("rewritten: %q", q)
	}
}

// Through database/sql: a pipeline of a transaction the caller began runs there in one round trip, the first one on a
// connection behind the session facts and the probes; a batch of unknown effect closes the connection.
func TestPipelineOfACallersTransactionThroughDatabaseSQL(t *testing.T) {
	t.Parallel()
	for name, fail := range map[string]error{"the batch succeeds": nil, "the connection fails": errTransport} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			mc := capableConn()
			mc.tp = func() (driver.Rows, error) { return rowsOf(fset{}), nil } // the probe runs in the transaction
			mc.route = func(q string) (driver.Rows, error, bool) {
				if !strings.HasPrefix(q, "SET @sqlgen_ac=") {
					return nil, nil, false
				}
				if fail != nil {
					return nil, fail, true
				}
				return summaryOf(q, map[string]int64{"@sqlgen_n0": 3}), nil, true
			}
			db := openFake(t, &connector{base: fakeConnector{conn: mc}, loc: time.UTC})
			cache := genrt.NewStmtCache()
			t.Cleanup(func() { _ = cache.Close() })
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback() }()
			p := genrt.NewPipeline(ctx, db, cache, genrt.NewTxStmtCache(tx), true, genrt.EngineMySQL)
			f := p.QueueExec(1, tryDesc, genrt.RenderInput{}, genrt.MakeVariantKey(1, 0, 0, 0), nil, nil, nil)
			err = p.Flush()
			lost := fail != nil
			if !errors.Is(err, fail) || errors.Is(err, driver.ErrBadConn) != lost || mc.closed != lost {
				t.Fatalf("Flush = %v, closed %v", err, mc.closed)
			}
			if fail == nil {
				if n, err := f.RowsAffected(); n != 3 || err != nil {
					t.Fatalf("RowsAffected = %d, %v", n, err)
				}
			}
			// the session facts, four probes, the batch
			if st := cache.Stats(); len(mc.log()) != 6 || mc.begins != 1 || st.SequentialPipelines != 0 {
				t.Fatalf("queries %q, %d transactions, stats %+v", mc.log(), mc.begins, st)
			}
		})
	}
}
