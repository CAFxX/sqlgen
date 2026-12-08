package mysqlwire

// Hermetic tests: a scripted driver.Conn stands in for the server, to reach the error paths a real server
// cannot be made to produce on demand (a transport error at the COMMIT, a recovery turn that fails, a
// summary row that is missing). No database is needed.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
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
	fwd     func() (driver.Rows, error) // answers the forwarding probe (default: a capable server)
	sp      func() (driver.Rows, error) // answers the savepoint probe (default: a server that prepares them)
}

func (c *minConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("fake: prepare") }
func (c *minConn) Close() error                        { c.closed = true; return nil }
func (c *minConn) Begin() (driver.Tx, error)           { return &fakeTx{}, c.beginE }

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

func (c *minConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.queries = append(c.queries, q)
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
	if strings.HasPrefix(q, "DO LAST_INSERT_ID(0);SELECT (@sqlgen_probe_v") {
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

type fakeTx struct{ committed, rolled bool }

func (t *fakeTx) Commit() error   { t.committed = true; return nil }
func (t *fakeTx) Rollback() error { t.rolled = true; return nil }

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

func newConn(mc *minConn) *conn {
	return &conn{Conn: mc, qc: mc, c: &connector{state: capYes, loc: time.UTC}, pipelining: true, maxPacket: 1 << 20}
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
	if (&userConn{}).WireFlavor() != genrt.WireFlavorMySQL {
		t.Error("WireFlavor")
	}
	se := &answerError{err: errTransport}
	if se.Error() != errTransport.Error() || !errors.Is(se, errTransport) {
		t.Error("answerError")
	}
	if (&connector{user: fakeConnector{}}).Driver() == nil {
		t.Error("connector.Driver forwards to the user connector")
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
			ok, ret, _, _, _ := c.capable()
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
		ic := newConn(&minConn{script: []resp{{nil, myErr(n)}}})
		ic.c = &connector{}
		if err := ic.init(context.Background()); err == nil || ic.c.refused() {
			t.Errorf("error %d on init: err = %v, refused %v", n, err, ic.c.refused())
		}
	}
}

// A connector whose companion's init or probe ended with no verdict opens no companion for retryInterval, so a server
// that keeps failing that way is dialled once per interval and not by every pipeline.
func TestConnectPipeWaitsAfterNoVerdict(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := time.Unix(1000, 0)
	dials := &seqConnector{}
	c := &connector{multi: dials, now: func() time.Time { return now }}
	attempt := func(conns ...*minConn) (cn *conn, err error) {
		for _, mc := range conns {
			dials.conns = append(dials.conns, mc)
		}
		return c.connectPipe(ctx)
	}
	failing := func() *minConn { return &minConn{script: []resp{{err: errTransport}}} }

	mc := failing()
	if _, err := attempt(mc); !errors.Is(err, errTransport) || !mc.closed || dials.n != 1 {
		t.Fatalf("the first attempt: err = %v, closed %v, %d dials", err, mc.closed, dials.n)
	}
	for _, wait := range []time.Duration{0, retryInterval / 2, retryInterval - 1} {
		now = time.Unix(1000, 0).Add(wait)
		if cn, err := attempt(failing()); cn != nil || !errors.Is(err, errCoolingDown) || dials.n != 1 {
			t.Fatalf("%v after the failure: cn = %v, err = %v, %d dials", wait, cn, err, dials.n)
		}
	}
	dials.conns = nil // the companions queued above were never asked for
	now = time.Unix(1000, 0).Add(retryInterval)
	mc = failing()
	if _, err := attempt(mc); !errors.Is(err, errTransport) || dials.n != 2 {
		t.Fatalf("after the interval: err = %v, %d dials", err, dials.n)
	}
	now = now.Add(retryInterval - 1) // the interval restarts with each failed attempt
	if _, err := attempt(); !errors.Is(err, errCoolingDown) || dials.n != 2 {
		t.Fatalf("after another failure: err = %v, %d dials", err, dials.n)
	}
	now = now.Add(1)
	if cn, err := attempt(capableConn()); err != nil || cn == nil || dials.n != 3 {
		t.Fatalf("success: cn = %v, err = %v, %d dials", cn, err, dials.n)
	}
	if cn, err := attempt(capableConn()); err != nil || cn == nil || dials.n != 4 { // nothing waits any more
		t.Fatalf("after the success: cn = %v, err = %v, %d dials", cn, err, dials.n)
	}
}

// Once the connector knows what the server runs, a companion that fails to initialise (one dial that met a restart)
// does not make the others wait: nothing is being probed.
func TestConnectPipeDoesNotWaitOnceProbed(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	dials := &seqConnector{conns: []driver.Conn{&minConn{script: []resp{{err: errTransport}}}, capableConn()}}
	c := &connector{multi: dials, now: func() time.Time { return now }, state: capYes}
	if _, err := c.connectPipe(context.Background()); !errors.Is(err, errTransport) {
		t.Fatalf("err = %v", err)
	}
	if cn, err := c.connectPipe(context.Background()); err != nil || cn == nil {
		t.Fatalf("the next companion: cn = %v, err = %v", cn, err)
	}
}

func closedChan() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

// The connector's own clock is the wall clock: an inconclusive attempt, which wakes those that wait for it, starts a
// cool-down by it.
func TestConnectorClock(t *testing.T) {
	t.Parallel()
	c := &connector{}
	before := time.Now()
	if got := c.clock(); got.Before(before) {
		t.Fatalf("clock %v before %v", got, before)
	}
	if probing, err := c.startAttempt(context.Background()); !probing || err != nil {
		t.Fatalf("the first attempt: probing %v, err %v", probing, err)
	}
	waiters := c.probing.done
	c.endAttempt(attemptInconclusive)
	select {
	case <-waiters:
	default:
		t.Fatal("the end of the attempt does not wake those that wait for it")
	}
	if _, err := c.startAttempt(context.Background()); !errors.Is(err, errCoolingDown) {
		t.Fatalf("after an inconclusive attempt: %v", err)
	}
}

// gatedConnector opens capable companions; the first waits for gate (or for its context) before it connects. It
// counts the dials, and those that began before gate closed.
type gatedConnector struct {
	dials, early atomic.Int32
	entered      chan struct{} // closed once the first dial has begun
	gate         chan struct{}
	fail         error // if not nil, what the first dial returns once gate is closed
	// second, if not nil, holds the second dial: it sends on second once it has begun, and then waits to receive.
	second chan struct{}
}

func (g *gatedConnector) Connect(ctx context.Context) (driver.Conn, error) {
	n := g.dials.Add(1)
	if n == 1 {
		close(g.entered)
		select {
		case <-g.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if g.fail != nil {
			return nil, g.fail
		}
		return capableConn(), nil
	}
	if n == 2 && g.second != nil {
		g.second <- struct{}{}
		<-g.second
	}
	select {
	case <-g.gate:
	default:
		g.early.Add(1)
	}
	return capableConn(), nil
}

func (g *gatedConnector) Driver() driver.Driver { return fakeDriver{} }

// While what the server runs is unknown, one pipeline at a time dials and probes it: those that ask meanwhile
// neither dial nor probe, nor run sequentially, but wait for its verdict, and then each opens its own companion.
func TestOnePipelineAtATimeProbes(t *testing.T) {
	t.Parallel()
	g := &gatedConnector{entered: make(chan struct{}), gate: make(chan struct{})}
	c := &connector{multi: g}
	const callers = 16
	var wg sync.WaitGroup
	for i := range callers {
		wg.Go(func() {
			if i > 0 {
				<-g.entered // the others come while the first one probes
			}
			if cn, err := c.connectPipe(context.Background()); cn == nil || err != nil {
				t.Errorf("caller %d: cn = %v, err = %v", i, cn, err)
			}
		})
	}
	<-g.entered
	close(g.gate)
	wg.Wait()
	if n, early := g.dials.Load(), g.early.Load(); n != callers || early != 0 {
		t.Fatalf("%d dials, %d of them while the first probed", n, early)
	}
}

// parkCtx reports each time Done is asked for, which startAttempt does only to wait for an attempt in flight.
type parkCtx struct {
	context.Context
	events chan<- string
}

func (c parkCtx) Done() <-chan struct{} {
	c.events <- "waits"
	return c.Context.Done()
}

// An attempt that the prober's own context ended says nothing about the server and does not count for those that
// waited for it: one of them probes next, and the others wait for that one. An attempt that failed counts: behind the
// next one they run sequentially.
func TestWaitersBehindAnEndedProber(t *testing.T) {
	t.Parallel()
	const waiters = 8
	for _, tc := range []struct {
		name   string
		fail   error  // of the first dial; nil: the prober's context ends instead
		others string // what the waiters but the second prober do while it dials
		behind int    // how many of the waiters get errProbing
		dials  int32
	}{
		{"the prober's context ends", nil, "waits", 0, 1 + waiters},
		{"the prober's dial fails", errTransport, "returns", waiters - 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			g := &gatedConnector{entered: make(chan struct{}), gate: make(chan struct{}), fail: tc.fail,
				second: make(chan struct{})}
			c := &connector{multi: g}
			pctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			prober := make(chan error, 1)
			go func() { _, err := c.connectPipe(pctx); prober <- err }()
			<-g.entered
			events := make(chan string, 4*waiters)
			errs := make(chan error, waiters)
			for range waiters {
				go func() {
					cn, err := c.connectPipe(parkCtx{context.Background(), events})
					if err == nil && cn == nil {
						err = errors.New("no companion")
					}
					errs <- err
					events <- "returns"
				}()
				if e := <-events; e != "waits" {
					t.Fatalf("a waiter %s while the first prober dials", e)
				}
			}
			want := tc.fail
			if tc.fail == nil {
				want = context.Canceled
				cancel()
			} else {
				close(g.gate)
			}
			if err := <-prober; !errors.Is(err, want) {
				t.Fatalf("the prober: %v", err)
			}
			<-g.second // one waiter is the second prober
			for range waiters - 1 {
				if e := <-events; e != tc.others {
					t.Errorf("behind the second prober a waiter %s", e)
				}
			}
			g.second <- struct{}{}
			behind := 0
			for range waiters {
				switch err := <-errs; {
				case errors.Is(err, errProbing):
					behind++
				case err == nil:
				default:
					t.Errorf("a waiter: %v", err)
				}
			}
			if n := g.dials.Load(); behind != tc.behind || n != tc.dials {
				t.Errorf("%d waiters got errProbing, %d dials; want %d and %d", behind, n, tc.behind, tc.dials)
			}
		})
	}
}

// A caller waits for one attempt at most, and no longer than its context: behind one attempt that is still
// unknown and another already probing, it runs sequentially (errProbing).
func TestWaitForAnAttemptIsBounded(t *testing.T) {
	t.Parallel()
	// The attempt waited for has ended (closed), and another is in flight (not nil) as the caller looks again.
	c := &connector{probing: &attempt{done: closedChan()}}
	if probing, err := c.startAttempt(context.Background()); probing || !errors.Is(err, errProbing) {
		t.Fatalf("behind two attempts: probing %v, err %v", probing, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c = &connector{probing: &attempt{done: make(chan struct{})}}
	if probing, err := c.startAttempt(ctx); probing || !errors.Is(err, context.Canceled) {
		t.Fatalf("a caller whose context ended: probing %v, err %v", probing, err)
	}
}

// A pipeline that would wait for more than one attempt to probe the server, or that starts in the cool-down after an
// inconclusive one, runs sequentially, filed under FallbackProbing: a pipeline that requires the wire fails, saying
// so.
func TestPipelineWhileProbingFallsBack(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]*connector{
		"another probes": {probing: &attempt{done: closedChan()}},
		"cooling down":   {retryAt: time.Unix(1<<40, 0)},
	} {
		c.loc = time.UTC
		db := sql.OpenDB(fakeConnector{conn: &userConn{Conn: &minConn{}, c: c}})
		cache := genrt.NewStmtCache(genrt.WithWire(genrt.WireRequired))
		err := genrt.RunPipelineTx(context.Background(), db, cache, nil, false, genrt.EngineMySQL, nil, nil, func(p *genrt.Pipeline) error {
			p.QueueExec(1, tryDesc, genrt.RenderInput{}, genrt.MakeVariantKey(1, 0, 0, 0), nil, nil, nil)
			return nil
		})
		var wre *genrt.WireRequiredError
		if !errors.As(err, &wre) || wre.Reason != genrt.FallbackProbing {
			t.Errorf("%s: %v", name, err)
		}
		_ = cache.Close()
		_ = db.Close()
	}
}

func TestInit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	facts := func(max driver.Value) *frows {
		return rowsOf(one(max, []byte("utf8mb4"), []byte("10.11.4-MariaDB")))
	}
	for _, tc := range []struct {
		name       string
		facts      func() (driver.Rows, error)
		probe      func() (driver.Rows, error)
		drvLimit   int
		wantErr    bool
		pipelining bool
		maxPacket  int
		state      capState // after init
	}{
		{"success", func() (driver.Rows, error) { return facts(int64(4096)), nil }, func() (driver.Rows, error) { return goodProbe(), nil }, 0, false, true, 4096, capYes},
		{"the driver's limit is smaller", func() (driver.Rows, error) { return facts(int64(4096)), nil }, func() (driver.Rows, error) { return goodProbe(), nil }, 1000, false, true, 1000, capYes},
		{"the driver's limit is larger", func() (driver.Rows, error) { return facts([]byte("4096")), nil }, func() (driver.Rows, error) { return goodProbe(), nil }, 1 << 20, false, true, 4096, capYes},
		{"query refused by the server", func() (driver.Rows, error) { return nil, myErr(1193) }, nil, 0, false, false, 0, capNo},
		{"a server short of memory", probeFails(myErr(1037)), nil, 0, true, false, 0, capUnknown},
		{"transport error", func() (driver.Rows, error) { return nil, errTransport }, nil, 0, true, false, 0, capUnknown},
		{"row refused by the server", func() (driver.Rows, error) {
			return rowsOf(fset{cols: []string{"a", "b", "c"}, rowErr: myErr(1142)}), nil
		}, nil, 0, false, false, 0, capNo},
		{"row read fails", func() (driver.Rows, error) {
			return rowsOf(fset{cols: []string{"a", "b", "c"}, rowErr: errTransport}), nil
		}, nil, 0, true, false, 0, capUnknown},
		{"close fails", func() (driver.Rows, error) { r := facts(int64(1)); r.closeErr = errTransport; return r, nil }, nil, 0, true, false, 0, capUnknown},
		{"unknown max_allowed_packet", func() (driver.Rows, error) { return facts(nil), nil }, nil, 0, false, false, 0, capNo},
		{"zero max_allowed_packet", func() (driver.Rows, error) { return facts(int64(0)), nil }, nil, 0, false, false, 0, capNo},
		{"probe transport error", func() (driver.Rows, error) { return facts(int64(4096)), nil }, func() (driver.Rows, error) { return nil, errTransport }, 0, true, false, 4096, capUnknown},
		{"probe says no", func() (driver.Rows, error) { return facts(int64(4096)), nil }, func() (driver.Rows, error) { return nil, myErr(1064) }, 0, false, false, 4096, capNo},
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
			cn := &conn{Conn: mc, qc: mc, c: c}
			err := cn.init(ctx)
			if (err != nil) != tc.wantErr {
				t.Fatalf("init err = %v", err)
			}
			if cn.pipelining != tc.pipelining || cn.maxPacket != tc.maxPacket || c.state != tc.state {
				t.Fatalf("pipelining = %v maxPacket = %d state = %v", cn.pipelining, cn.maxPacket, c.state)
			}
			if tc.pipelining && (cn.charset != "utf8mb4" || cn.version != "10.11.4-MariaDB") {
				t.Fatalf("charset = %q version = %q", cn.charset, cn.version)
			}
		})
	}
}

func TestConnectorConnectSendsNothing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	if _, err := (&connector{user: fakeConnector{err: errTransport}}).Connect(ctx); !errors.Is(err, errTransport) {
		t.Fatalf("err = %v", err)
	}
	mc := &minConn{}
	c := &connector{user: fakeConnector{conn: mc}, multi: fakeConnector{err: errors.New("must not be opened")}}
	dc, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if u := dc.(*userConn); u.Conn != mc || u.pipe != nil || len(mc.log()) != 0 || c.state != capUnknown {
		t.Fatalf("a pooled connection must be the plain driver connection, opened without queries: %+v %q", u, mc.log())
	}
}

// capableConn answers init and the probe like a capable MySQL 8.4.
func capableConn() *minConn {
	return &minConn{script: []resp{
		{rows: rowsOf(one(int64(1<<20), []byte("utf8mb4"), []byte("8.4.0")))},
		{rows: goodProbe()},
	}}
}

func TestConnectPipe(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	if _, err := (&connector{multi: fakeConnector{err: errTransport}}).connectPipe(ctx); !errors.Is(err, errTransport) {
		t.Fatalf("err = %v", err)
	}
	closed := false
	if _, err := (&connector{multi: fakeConnector{conn: connNoQuery{&closed}}}).connectPipe(ctx); err == nil || !strings.Contains(err.Error(), "unexpected connection type") || !closed {
		t.Fatalf("err = %v, closed = %v", err, closed)
	}
	// an init failure closes the companion
	mc := &minConn{script: []resp{{err: errTransport}}}
	if _, err := (&connector{multi: fakeConnector{conn: mc}}).connectPipe(ctx); !errors.Is(err, errTransport) || !mc.closed {
		t.Fatalf("err = %v, closed = %v", err, mc.closed)
	}
	// a server that cannot run pipelines: nothing stays open, and the verdict is kept
	mc = &minConn{script: []resp{{err: myErr(1193)}}}
	c := &connector{multi: fakeConnector{conn: mc}}
	if cn, err := c.connectPipe(ctx); cn != nil || err != nil || !mc.closed || !c.refused() {
		t.Fatalf("cn = %v err = %v closed = %v refused = %v", cn, err, mc.closed, c.refused())
	}
	// success
	mc = capableConn()
	cn, err := (&connector{multi: fakeConnector{conn: mc}}).connectPipe(ctx)
	if err != nil || cn == nil || !cn.pipelining || cn.version != "8.4.0" || cn.charset != "utf8mb4" || mc.closed {
		t.Fatalf("cn = %+v, err = %v", cn, err)
	}
}

// seqConnector hands out its connections in order.
type seqConnector struct {
	mu    sync.Mutex
	conns []driver.Conn
	n     int
}

func (s *seqConnector) Connect(context.Context) (driver.Conn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.conns) == 0 {
		return nil, errTransport
	}
	c := s.conns[0]
	s.conns = s.conns[1:]
	s.n++
	return c, nil
}
func (s *seqConnector) Driver() driver.Driver { return fakeDriver{} }

// validConn is a companion whose validity the test controls.
type validConn struct {
	*minConn
	valid bool
}

func (c *validConn) IsValid() bool { return c.valid && c.minConn.IsValid() }

func TestUserConnPipelines(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ops := func() []genrt.PipelineOp { return selUpdOps(nil, nil) }
	facts := func() resp { return resp{rows: rowsOf(one(int64(1<<20), []byte("utf8mb4"), []byte("8.4.0")))} }
	// a later companion: the connector has probed already, init reads the session facts only
	next := func(batches ...resp) *validConn {
		return &validConn{minConn: &minConn{script: append([]resp{facts()}, batches...)}, valid: true}
	}
	ok := func() resp { return resp{rows: okSets()} }

	// the first pipeline opens the companion; the pooled connection sends nothing; the next one reuses it
	user := &minConn{}
	first := &validConn{minConn: capableConn(), valid: true}
	first.script = append(first.script, ok(), ok())
	multi := &seqConnector{conns: []driver.Conn{first}}
	u := &userConn{Conn: user, c: &connector{loc: time.UTC, multi: multi}}
	for i := 0; i < 2; i++ {
		if err := u.ExecTxPipeline(ctx, nil, ops()); err != nil {
			t.Fatalf("pipeline %d: %v", i, err)
		}
	}
	if multi.n != 1 || len(user.log()) != 0 || len(first.log()) != 6 { // init, the three probes, two batches
		t.Fatalf("companions opened %d, user queries %q, companion queries %d", multi.n, user.log(), len(first.log()))
	}
	// a companion the driver reports closed is replaced before anything is sent
	first.valid = false
	second := next(ok())
	multi.conns = []driver.Conn{second}
	if err := u.ExecTxPipeline(ctx, nil, ops()); err != nil || multi.n != 2 || !first.closed || len(second.log()) != 2 {
		t.Fatalf("err = %v, opened = %d, old closed = %v, new queries = %d", err, multi.n, first.closed, len(second.log()))
	}
	// the driver refusing to send (driver.ErrBadConn: a dead socket found before writing) retries once on a new companion...
	second.script = []resp{{err: driver.ErrBadConn}}
	third := next(ok())
	multi.conns = []driver.Conn{third}
	if err := u.ExecTxPipeline(ctx, nil, ops()); err != nil || multi.n != 3 || !second.closed || u.pipe.Conn != third {
		t.Fatalf("err = %v, opened = %d, old closed = %v", err, multi.n, second.closed)
	}
	// ...and then gives up to the sequential path
	third.script = []resp{{err: driver.ErrBadConn}}
	fourth := next(resp{err: driver.ErrBadConn})
	multi.conns = []driver.Conn{fourth}
	if err := u.ExecTxPipeline(ctx, nil, ops()); !errors.Is(err, genrt.ErrWireNotApplicable) || !errors.Is(err, driver.ErrBadConn) || isCommitError(err) || u.pipe != nil {
		t.Fatalf("err = %v", err)
	}
	// a batch that breaks the companion (the driver marks it invalid) drops it
	fifth := next()
	fifth.route = func(q string) (driver.Rows, error, bool) {
		if strings.HasPrefix(q, "SET @sqlgen_p=-1;") {
			fifth.valid = false
			return nil, errTransport, true
		}
		return nil, nil, false
	}
	multi.conns = []driver.Conn{fifth}
	if err := u.ExecTxPipeline(ctx, nil, ops()); !isCommitError(err) || u.pipe != nil || !fifth.closed {
		t.Fatalf("err = %v, companion kept = %v", err, u.pipe != nil)
	}
	// a companion that cannot be opened: the sequential path
	if err := u.ExecTxPipeline(ctx, nil, ops()); !errors.Is(err, genrt.ErrWireNotApplicable) || !errors.Is(err, errTransport) || u.pipe != nil {
		t.Fatalf("no companion can be opened: err = %v", err)
	}
	// closing the pooled connection closes its companion
	sixth := next(ok())
	multi.conns = []driver.Conn{sixth}
	if err := u.ExecTxPipeline(ctx, &sql.TxOptions{ReadOnly: true}, ops()); err != nil {
		t.Fatal(err)
	}
	if err := u.Close(); err != nil || !user.closed || !sixth.closed || u.pipe != nil {
		t.Fatalf("Close = %v, user closed = %v, companion closed = %v", err, user.closed, sixth.closed)
	}
	if err := (&userConn{Conn: &minConn{}}).Close(); err != nil {
		t.Fatalf("Close without a companion = %v", err)
	}

	// a server that cannot run pipelines: declined before anything is opened or sent
	refusing := &minConn{script: []resp{{rows: rowsOf(one(int64(1<<20), []byte("utf8mb4"), []byte("8.4.0")))}, {err: myErr(1064)}}}
	multi = &seqConnector{conns: []driver.Conn{refusing}}
	u = &userConn{Conn: &minConn{}, c: &connector{loc: time.UTC, multi: multi}}
	for i := 0; i < 2; i++ {
		if err := u.ExecTxPipeline(ctx, nil, ops()); !errors.Is(err, genrt.ErrWireNotApplicable) {
			t.Fatalf("not capable, pipeline %d: %v", i, err)
		}
	}
	if multi.n != 1 || !refusing.closed {
		t.Fatalf("a refused probe must close its companion and open no more: opened %d", multi.n)
	}
}

func TestForwardingToABasicDriverConn(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mc := &minConn{}
	cn := &userConn{Conn: mc, c: &connector{}}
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
	// BeginTx falls back to the driver's own Begin
	if tx, err := cn.BeginTx(ctx, driver.TxOptions{}); err != nil || tx.Commit() != nil {
		t.Fatalf("BeginTx = %v", err)
	}
	mc.beginE = errTransport
	if _, err := cn.BeginTx(ctx, driver.TxOptions{}); !errors.Is(err, errTransport) {
		t.Fatalf("BeginTx = %v", err)
	}
	// QueryContext goes straight through, or is skipped without driver support
	mc.script = []resp{{rows: rowsOf(one(int64(1)))}}
	if r, err := cn.QueryContext(ctx, "SELECT 1", nil); err != nil || r == nil {
		t.Fatalf("QueryContext = %v, %v", r, err)
	}
	closed := false
	if _, err := (&userConn{Conn: connNoQuery{&closed}}).QueryContext(ctx, "SELECT 1", nil); !errors.Is(err, driver.ErrSkip) {
		t.Fatalf("QueryContext without driver support = %v", err)
	}
}

func TestForwardingToADriverConnWithEveryInterface(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	fc := &fullConn{minConn: &minConn{}, valid: true}
	cn := &userConn{Conn: fc, c: &connector{}}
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
	if err := cn.exec(ctx, nil, bad); !errors.Is(err, genrt.ErrWireNotApplicable) {
		t.Fatalf("render error: %v", err)
	}
	if err := cn.exec(ctx, &sql.TxOptions{Isolation: sql.LevelLinearizable}, ops()); !errors.Is(err, genrt.ErrWireNotApplicable) {
		t.Fatalf("isolation: %v", err)
	}
	// oversized batch
	cn.maxPacket = 64
	if err := cn.exec(ctx, nil, ops()); !errors.Is(err, genrt.ErrWireNotApplicable) || !strings.Contains(err.Error(), "max_allowed_packet") {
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
	if err := cn.exec(ctx, nil, ops); err != nil {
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
	err := newConn(mc).exec(ctx, nil, ops)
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
	err := newConn(mc).exec(ctx, nil, ops)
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
			err := newConn(mc).exec(ctx, nil, selUpdOps(nil, nil))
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
				err := newConn(mc).exec(ctx, nil, c.ops())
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
			err := newConn(mc).exec(context.Background(), nil, ops)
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
			err := newConn(mc).exec(context.Background(), nil, ops)
			log := mc.log()
			if !errors.Is(err, sqlgen.ErrCommitOutcomeUnknown) || errors.Is(err, sqlgen.ErrCommittedResultUnreadable) ||
				!strings.Contains(err.Error(), "no summary row") || genrt.IsRetryableTxError(err, false) ||
				len(log) != 2 || !strings.HasPrefix(log[1], "ROLLBACK;") || mc.closed {
				t.Fatalf("err = %v after %q (closed %v)", err, log, mc.closed)
			}
		})
	}
}

// A companion found broken before anything was sent is replaced and the batch sent. Once the batch was sent, its
// COMMIT included, a lost connection never makes it go out again, whatever error says so: neither the driver, nor
// the sequential path, nor the retry policy of the transaction, which runs a connection lost ahead of a COMMIT
// again.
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
				first := &validConn{minConn: capableConn(), valid: true}
				first.script = append(first.script, fault.script(lost)...)
				companions := []*validConn{first}
				multi := &seqConnector{conns: []driver.Conn{first}}
				for range 2 { // for the attempts that must not come
					facts := resp{rows: rowsOf(one(int64(1<<20), []byte("utf8mb4"), []byte("8.4.0")))}
					c := &validConn{minConn: &minConn{script: append([]resp{facts}, fault.script(lost)...)}, valid: true}
					companions, multi.conns = append(companions, c), append(multi.conns, c)
				}
				user := &minConn{}
				db := sql.OpenDB(fakeConnector{conn: &userConn{Conn: user, c: &connector{loc: time.UTC, multi: multi}}})
				t.Cleanup(func() { _ = db.Close() })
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
				batches, recoveries := 0, 0
				for _, c := range companions {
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
				if attempts != 1 || batches != 1 || recoveries != want || len(user.log()) != 0 {
					t.Fatalf("%d attempts, %d batches, %d recoveries, %q on the pooled connection (err %v)", attempts, batches, recoveries, user.log(), err)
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
	err := newConn(mc).exec(ctx, nil, selUpdOps(scanErr, &scanned))
	if !errors.Is(err, sqlgen.ErrCommittedResultUnreadable) || !errors.Is(err, scanErr) || isCommitError(err) {
		t.Fatalf("committed: err = %v", err)
	}
	if len(mc.log()) != 1 {
		t.Fatalf("a scan error must not trigger a recovery turn: %q", mc.log())
	}
	// the assertion of the update failed: rolled back
	mc = &minConn{script: []resp{{rows: rowsOf(selSet([]driver.Value{int64(1), int64(10)}), sumSet(int64(1), int64(0)))}}}
	if err := newConn(mc).exec(ctx, nil, selUpdOps(scanErr, nil)); err != scanErr {
		t.Fatalf("rolled back: err = %v", err)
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
	if err := cn.exec(ctx, nil, mk()); !errors.Is(err, scanErr) {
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
	if err := cn.exec(ctx, nil, ops); err != nil || second != 1 || ops[1].RowCount != 1 {
		t.Fatalf("err = %v, scanned = %d", err, second)
	}
	r = rowsOf(selSet(), selSet())
	r.closeErr = errTransport
	mc = &minConn{script: []resp{{rows: r}}}
	cn = newConn(mc)
	if err := cn.exec(ctx, nil, mk()); !errors.Is(err, errTransport) {
		t.Fatalf("err = %v", err)
	}
	// without summary: the next result set is missing
	mc = &minConn{script: []resp{{rows: rowsOf(selSet())}}}
	cn = newConn(mc)
	if err := cn.exec(ctx, nil, mk()); err == nil || !strings.Contains(err.Error(), "fewer result sets") {
		t.Fatalf("err = %v", err)
	}
	// with a summary the scan error of the first set wins over everything after it
	withSummary := selUpdOps(scanErr, nil)
	mc = &minConn{script: []resp{{rows: okSets()}}}
	if err := newConn(mc).exec(ctx, nil, withSummary); !errors.Is(err, scanErr) {
		t.Fatalf("err = %v", err)
	}
	// without summary, in a transaction of its own: the plain COMMIT answered, the batch committed
	mc = &minConn{script: []resp{{rows: rowsOf(selSet([]driver.Value{int64(1), int64(1)}), selSet([]driver.Value{int64(2), int64(2)}))}}}
	if err := newConn(mc).exec(ctx, nil, mk()); !errors.Is(err, sqlgen.ErrCommittedResultUnreadable) || !errors.Is(err, scanErr) || isCommitError(err) {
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
		closed     bool // the position is unknown: the companion is closed, which rolls the transaction back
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
			err := newConn(mc).exec(ctx, nil, ops)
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
				t.Fatalf("companion closed = %v, want %v", mc.closed, tc.closed)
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
	if err := newConn(mc).exec(ctx, nil, noGuard()); !isMySQL(err, 1062) {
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
	err := newConn(mc).exec(ctx, nil, selUpdOps(nil, nil))
	if !isCommitError(err) || !errors.Is(err, errTransport) {
		t.Fatalf("own tx: %v", err)
	}
	if len(mc.log()) != 1 {
		t.Fatal("no recovery turn is attempted on a dead connection")
	}
	// a canceled context is a non-server error as well; the driver keeps the connection, on which the transaction is
	// rolled back
	mc = &minConn{script: []resp{{err: context.Canceled}, {rows: rowsOf(one(int64(0)))}}}
	if err := newConn(mc).exec(ctx, nil, selUpdOps(nil, nil)); !isCommitError(err) || !errors.Is(err, context.Canceled) {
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
	if err := cn.exec(ctx, nil, ops); err != nil {
		t.Fatal(err)
	}
	if ops[0].RowCount != 1 {
		t.Fatalf("RowCount = %d", ops[0].RowCount)
	}
	// without RETURNING support the batch cannot be expressed
	cn.c.returning = false
	if err := cn.exec(ctx, nil, ops); !errors.Is(err, genrt.ErrWireNotApplicable) {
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
			ok, _, _, fwd, _ := c.capable()
			if c.state != tc.wantState || ok != (tc.wantState == capYes) || fwd != tc.wantFwd {
				t.Fatalf("state = %v capable = %v forward = %v", c.state, ok, fwd)
			}
		})
	}
}

// The runtime reads a capability from its method being there, so an absent one is part of the contract: a
// pipeline in the caller's transaction runs sequentially (no wire.Pipeliner), and nothing is described. The
// present ones are asserted next to userConn.
func TestUserConnLacks(t *testing.T) {
	t.Parallel()
	var c any = (*userConn)(nil)
	_, plain := c.(wire.Pipeliner)
	_, preamble := c.(wire.PreamblePipeliner)
	_, describes := c.(wire.ParamDescriber)
	_, rounds := c.(wire.Float4Rounder)
	if plain || preamble || describes || rounds {
		t.Errorf("userConn implements Pipeliner %t, PreamblePipeliner %t, ParamDescriber %t, Float4Rounder %t",
			plain, preamble, describes, rounds)
	}
}
