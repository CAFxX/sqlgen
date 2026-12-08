// Package mysqlwire gives sqlgen's pipelines real single-round-trip execution on MySQL-protocol servers
// (MySQL, MariaDB, ...) through the go-sql-driver/mysql driver.
//
// It returns an ordinary *sql.DB. Everything that is not a sqlgen pipeline behaves exactly as with
// go-sql-driver/mysql and the DSN you gave; a sqlgen PipelineTx or standalone Pipeline.Flush additionally
// sends START TRANSACTION, all of its statements and COMMIT to the server in ONE network round-trip (one
// multi-statement text). See the sqlgen DOCS.md, section 3.4, for when that path is taken, how to verify it
// and how it differs from the PostgreSQL one.
//
//	db, err := mysqlwire.OpenDB("user:pass@tcp(host)/db")
//	q := mydb.New(db)
//	err = q.PipelineTx(ctx, nil, func(p *mydb.Pipeline) error { ...; return nil })
//
// # Two kinds of connection
//
//   - The connections of the *sql.DB keep your configuration as it is: multiStatements stays off unless
//     your DSN turns it on, so a SQL injection in a hand-written query cannot stack a second statement.
//   - Several statements in one packet need multiStatements=true, so the batches run on a companion
//     connection with the same configuration and multiStatements on. Each pooled connection opens its
//     companion the first time it runs a pipeline and closes it when database/sql closes the connection
//     (SetMaxOpenConns, SetMaxIdleConns, SetConnMaxLifetime, SetConnMaxIdleTime and DB.Close apply to
//     both). Only the batches sqlgen renders run there, never your SQL.
//   - A pipeline in a transaction you began (q.WithTx(tx).Pipeline(ctx)) runs on that transaction's
//     connection, statement by statement (the sequential path).
//   - The arguments of a pipeline are sent INLINED as literals (the protocol has no way to bind
//     parameters of a multi-statement text), rendered by the sqlgen runtime according to rules that were
//     verified against the prepared-statement path; see genrt.MySQLFlavor.writeLiteral. An argument that
//     cannot be inlined (an unsupported Go type, NaN) makes the pipeline run on the sequential path.
//   - Per companion it reads max_allowed_packet and the character set once, and per connector it probes
//     once that the server runs the statement sequences the pipelines are made of (a proxy in front of
//     the server may not). A batch larger than max_allowed_packet, a failed probe or a companion that
//     cannot be opened makes the pipeline run on the sequential path (CacheStats.SequentialPipelines
//     counts it); nothing is lost but the round-trip saving.
package mysqlwire

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/wire"
)

// OpenDB parses dsn (as accepted by go-sql-driver/mysql) and returns a *sql.DB whose connections run
// sqlgen pipelines in a single round-trip.
func OpenDB(dsn string) (*sql.DB, error) {
	c, err := NewConnector(dsn)
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(c), nil
}

// NewConnector is Connector for a DSN.
func NewConnector(dsn string) (driver.Connector, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	return Connector(cfg)
}

// Connector returns a driver.Connector for sql.OpenDB. The pooled connections use a copy of cfg exactly
// as given (multiStatements included); their pipeline companions use another copy with MultiStatements
// on. cfg itself is not modified. The pooled connections implement wire.TxPipeliner.
func Connector(cfg *mysql.Config) (driver.Connector, error) {
	mc := cfg.Clone()
	mc.MultiStatements = true
	user, uerr := mysql.NewConnector(cfg.Clone())
	multi, merr := mysql.NewConnector(mc)
	if uerr != nil || merr != nil {
		return nil, cmp.Or(uerr, merr)
	}
	loc := mc.Loc
	if loc == nil {
		loc = time.UTC
	}
	return &connector{user: user, multi: multi, loc: loc, maxPacket: mc.MaxAllowedPacket}, nil
}

type capState uint8

const (
	capUnknown capState = iota
	capYes
	capNo
)

type connector struct {
	user      driver.Connector // the pooled connections: the configuration as given
	multi     driver.Connector // the companions: the same with MultiStatements on
	loc       *time.Location
	maxPacket int // the driver's own limit (maxAllowedPacket); <= 0: none

	mu        sync.Mutex
	state     capState
	returning bool // the server has INSERT/DELETE ... RETURNING (MariaDB 10.5+)
	tidb      bool // the server is TiDB (genrt.MySQLFlavor.HexLiteralIsNumber)
	forward   bool // the server runs forwarded values (genrt.MySQLFlavor.Forwarding)
	// savepoints: the server prepares ROLLBACK TO SAVEPOINT (genrt.MySQLFlavor.PreparesSavepoints).
	savepoints bool

	// While what the server runs is unknown (capUnknown), one attempt at a time opens a companion and probes it
	// (probing: the one in flight), and after an attempt whose init or probe ended with no verdict (noVerdict)
	// none does before retryAt: a server that keeps failing that way is not dialled by every pipeline
	// (startAttempt). now is the clock (nil: time.Now); tests set it.
	probing *attempt
	retryAt time.Time
	now     func() time.Time

	// rewrite, set by tests only, changes the text of every round trip of a batch before it is sent.
	rewrite func(string) string
}

// retryInterval is how long, after a companion's probe or init ended with no verdict, the pipelines of the connector
// run sequentially without opening one: a server that is short of a resource, shutting down or killing sessions is
// not dialled, initialised and probed by every pipeline. One attempt per interval at most, and the first success
// or verdict ends it.
const retryInterval = 5 * time.Second

// attempt is one opening and probing of a companion while what the server runs is unknown.
type attempt struct {
	done      chan struct{} // closed when it ends
	abandoned bool          // it ended as attemptAbandoned; set before done is closed
}

// attemptEnd is how an attempt ended.
type attemptEnd uint8

const (
	attemptEnded        attemptEnd = iota // in any way but the two below
	attemptInconclusive                   // its init or probe failed with no verdict: the cool-down starts
	attemptAbandoned                      // the prober's own context ended its dial: no waiter counts it
)

// errProbing and errCoolingDown are why no companion is opened while what the server runs is unknown (the pipeline
// runs sequentially, filed under genrt.FallbackProbing: see userConn.pipeline): another attempt is probing the server
// after the one waited for, or the last one was inconclusive and retryInterval has not passed.
var (
	errProbing     = errors.New("mysqlwire: another connection is still probing the server")
	errCoolingDown = errors.New("mysqlwire: the last attempt to probe the server was inconclusive, not trying again yet")
)

func (c *connector) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

// startAttempt decides whether a companion may be opened now. Once what the server runs is known, any number may.
// Before, one attempt at a time probes it (probing: the caller ends it with endAttempt): the others wait for its
// verdict, for one attempt at most (errProbing behind it; an abandoned one, which says nothing about the server, is
// not counted) and no longer than ctx, rather than dial and probe too or run sequentially; during the cool-down none
// is opened (errCoolingDown).
func (c *connector) startAttempt(ctx context.Context) (probing bool, err error) {
	for waited := false; ; {
		inFlight, probing, err := c.claimAttempt(waited)
		if inFlight == nil {
			return probing, err
		}
		select {
		case <-inFlight.done:
			waited = !inFlight.abandoned
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

// claimAttempt is one step of startAttempt: the attempt to wait for (inFlight), or the decision.
func (c *connector) claimAttempt(waited bool) (inFlight *attempt, probing bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.state != capUnknown:
		return nil, false, nil
	case c.probing != nil && waited:
		return nil, false, errProbing
	case c.probing != nil:
		return c.probing, false, nil
	case c.clock().Before(c.retryAt):
		return nil, false, errCoolingDown
	}
	c.probing = &attempt{done: make(chan struct{})}
	return nil, true, nil
}

// endAttempt ends the attempt that startAttempt began, and starts the cool-down when it was inconclusive and what the
// server runs is still unknown.
func (c *connector) endAttempt(end attemptEnd) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.probing.abandoned = end == attemptAbandoned
	close(c.probing.done)
	c.probing = nil
	if end == attemptInconclusive && c.state == capUnknown {
		c.retryAt = c.clock().Add(retryInterval)
	}
}

// Driver is the pooled connections' driver, marked so that the runtime can tell a pipeline that runs in a
// transaction the caller began (sequentially, see DOCS "Known divergences") from a *sql.DB that has no wire driver.
func (c *connector) Driver() driver.Driver { return genrt.MarkWireDriver(c.user.Driver()) }

// Connect opens a pooled connection: a plain go-sql-driver connection (no extra round-trip) that runs
// pipelines on a companion it opens when the first one runs.
func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	dc, err := c.user.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &userConn{Conn: dc, c: c}, nil
}

// connectPipe opens a companion: a multi-statement connection that runs batches only. It returns nil,
// with nothing left open, when the server cannot run pipelines; err is a failure to connect, or errProbing or
// errCoolingDown (startAttempt).
func (c *connector) connectPipe(ctx context.Context) (*conn, error) {
	probing, err := c.startAttempt(ctx)
	if err != nil {
		return nil, err
	}
	end := attemptEnded
	if probing {
		defer func() { c.endAttempt(end) }()
	}
	dc, err := c.multi.Connect(ctx)
	if err != nil {
		// Only the dial runs under the caller's context (init and the probes do not): what failed once that has
		// ended says nothing about the server.
		if ctx.Err() != nil {
			end = attemptAbandoned
		}
		return nil, err
	}
	qc, ok := dc.(driver.QueryerContext)
	if !ok {
		_ = dc.Close()
		return nil, fmt.Errorf("mysqlwire: unexpected connection type %T", dc)
	}
	cn := &conn{Conn: dc, qc: qc, c: c}
	if err := cn.init(ctx); err != nil {
		_ = dc.Close()
		end = attemptInconclusive
		return nil, err
	}
	if !cn.pipelining {
		_ = dc.Close()
		return nil, nil
	}
	return cn, nil
}

// refuse remembers that the server cannot run pipelines, unless the probe already decided.
func (c *connector) refuse() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == capUnknown {
		c.state = capNo
	}
}

// refused reports whether the server is known not to run pipelines (no companion is opened then).
func (c *connector) refused() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state == capNo
}

// probe checks, once per connector, that the server runs the statement sequences pipelines consist of
// (user variables, ROW_COUNT, FOUND_ROWS, a server-side prepared statement, several statements in one
// text) and learns whether it has RETURNING. A server that rejects it (a proxy in front of MySQL, an old
// version) is remembered as not capable; an error that is no verdict (noVerdict; the savepoint probe, the last, has
// its own rule) is not remembered and fails the Connect. It runs within an attempt (startAttempt), so one at a time,
// and decides everything at once at its end.
func (c *connector) probe(ctx context.Context, cn *conn, version string) error {
	c.mu.Lock()
	known := c.state != capUnknown
	c.mu.Unlock()
	if known {
		return nil
	}
	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	const q = "SET @sqlgen_probe=1;SET @sqlgen_probe_q='DO 0';PREPARE sqlgen_s FROM @sqlgen_probe_q;EXECUTE sqlgen_s;DEALLOCATE PREPARE sqlgen_s;" +
		"SELECT 1;SELECT ROW_COUNT(),FOUND_ROWS(),@sqlgen_probe;"
	// first result set: SELECT 1; second: the three values.
	one, three := make([]driver.Value, 1), make([]driver.Value, 3)
	err := readProbe(pctx, cn, q, one, three)
	if v, ok := summaryInt(three[2]); err == nil && (!ok || v != 1) {
		err = errUnexpectedAnswer
	}
	if noVerdict(err) {
		return err
	}
	if err != nil {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.state = capNo
		return nil
	}
	// Forwarded values assign a user variable inside an expression (deprecated by MySQL 8.0, so a later
	// server may refuse it) and reset LAST_INSERT_ID with DO. A server that refuses either keeps the
	// pipelines that forward values on the sequential path; the others are unaffected.
	const fq = "DO LAST_INSERT_ID(0);SELECT (@sqlgen_probe_v:=2),LAST_INSERT_ID();"
	two := make([]driver.Value, 2)
	ferr := readProbe(pctx, cn, fq, two)
	v, vok := summaryInt(two[0])
	id, idok := summaryInt(two[1])
	if ferr == nil && (!vok || v != 2 || !idok || id != 0) {
		ferr = errUnexpectedAnswer
	}
	if noVerdict(ferr) {
		return ferr
	}
	// A server that prepares ROLLBACK TO SAVEPOINT (MariaDB, TiDB) undoes a Try block inside the batch; MySQL
	// refuses it (1295), and a batch takes one more round trip per block it rolls back. That way needs nothing more
	// than what the server has just passed, so any error it answers here declines the other, one that is no verdict
	// elsewhere included: a server that fails this every time (1105, say) would never be decided otherwise. Only an
	// error that is not the server's (transport, the probe's time) leaves it unknown.
	const sq = "PREPARE sqlgen_s FROM 'ROLLBACK TO SAVEPOINT sqlgen_probe';DEALLOCATE PREPARE sqlgen_s;"
	srows, serr := cn.qc.QueryContext(pctx, sq, nil)
	if serr == nil {
		serr = srows.Close()
	}
	if serr != nil && !errors.As(serr, new(*mysql.MySQLError)) {
		return serr
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.state, c.returning, c.tidb = capYes, hasReturning(version), isTiDB(version)
	c.forward, c.savepoints = ferr == nil, serr == nil
	return nil
}

// noVerdict reports whether err, the failure of init or of a probe other than that of savepoints (see probe), says
// nothing lasting about what the server runs. Only the server errors that say it cannot or may not run what the probes
// ask for are verdicts, kept for the connector's lifetime (see verdictErrors); everything else is no verdict: a
// transport error, and any error a healthy server answers for a moment (shutting down, a killed query or session, a
// time or quota limit, out of memory or of prepared statements, ...). The connector then probes again with a later
// companion.
func noVerdict(err error) bool {
	if errors.Is(err, errUnexpectedAnswer) {
		return false
	}
	var me *mysql.MySQLError
	if !errors.As(err, &me) {
		return err != nil
	}
	return !slices.Contains(verdictErrors, me.Number)
}

// verdictErrors are the server errors of the probes (and of init) that a server that cannot run pipelines gives
// for good: it does not parse what they send (1064), does not run it in the prepared statement protocol (1295), does
// not know the statement (1235) or the variable (1193), has lost the session's prepared statement (1243: a proxy), or
// the account may not run it (1044, 1045, 1142, 1227). No engine of the integration suite gives one to these probes
// (MySQL's 1295 for savepoints is judged by probe itself), and a user without privileges gets none of the privilege
// errors from them on any of those. Not verdicts: 1105 (ER_UNKNOWN_ERROR, the catch-all of TiDB and Vitess for any
// failure, transient ones included) and 1047 (ER_UNKNOWN_COM_ERROR, which a Galera node answers while it is not
// ready).
var verdictErrors = []uint16{1044, 1045, 1064, 1142, 1193, 1227, 1235, 1243, 1295}

// errUnexpectedAnswer is the verdict of a probe that the server answered without an error, but not what was asked.
var errUnexpectedAnswer = errors.New("mysqlwire: unexpected answer to a probe")

// readProbe runs the probe q on cn and reads the first row of each of its result sets into dests, in order. Its
// error is the first of the server or the transport, wherever it arises (that of a later statement of q arrives
// when its result set is asked for), or errUnexpectedAnswer for a result set or a row that is missing.
func readProbe(ctx context.Context, cn *conn, q string, dests ...[]driver.Value) error {
	rows, err := cn.qc.QueryContext(ctx, q, nil)
	if err != nil {
		return err
	}
	err = readFirstRows(rows, dests)
	if cerr := rows.Close(); err == nil {
		err = cerr
	}
	return err
}

func readFirstRows(rows driver.Rows, dests [][]driver.Value) error {
	for i, dest := range dests {
		if i > 0 {
			rs, ok := rows.(driver.RowsNextResultSet)
			if !ok || !rs.HasNextResultSet() {
				return errUnexpectedAnswer
			}
			if err := rs.NextResultSet(); err != nil {
				return unexpectedIfEOF(err)
			}
		}
		if err := rows.Next(dest); err != nil {
			return unexpectedIfEOF(err)
		}
	}
	return nil
}

// unexpectedIfEOF is err, or errUnexpectedAnswer for io.EOF: what was to be read is not there.
func unexpectedIfEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return errUnexpectedAnswer
	}
	return err
}

func (c *connector) capable() (ok, returning, tidb, forward, savepoints bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state == capYes, c.returning, c.tidb, c.forward, c.savepoints
}

// isTiDB reports whether the server version string names TiDB (e.g. "8.0.11-TiDB-v8.5.8").
func isTiDB(version string) bool { return strings.Contains(strings.ToLower(version), "-tidb-") }

// hasReturning reports whether the server version string names a MariaDB that has INSERT/DELETE ...
// RETURNING (10.5 and later). MySQL has none.
func hasReturning(version string) bool {
	if !strings.Contains(strings.ToLower(version), "mariadb") {
		return false
	}
	major, minor := 0, 0
	// MariaDB reports e.g. "10.11.19-MariaDB-ubu2204" or, behind old replication proxies, "5.5.5-10.11.19-MariaDB".
	rest := strings.TrimPrefix(version, "5.5.5-")
	parts := strings.SplitN(rest, ".", 3)
	if len(parts) >= 2 {
		major, _ = strconv.Atoi(parts[0])
		minor, _ = strconv.Atoi(parts[1])
	}
	return major > 10 || (major == 10 && minor >= 5)
}

// userConn is a pooled connection: the go-sql-driver connection with the configuration as given (every
// driver interface is forwarded to it) that also runs sqlgen's own transactions, on its companion.
type userConn struct {
	driver.Conn
	c    *connector
	pipe *conn // the companion, opened by the first pipeline and closed with this connection
}

var (
	_ wire.TxPipeliner  = (*userConn)(nil)
	_ wire.Flavored     = (*userConn)(nil)
	_ wire.TryPipeliner = (*userConn)(nil)
)

// WireFlavor tells the runtime that this connection renders its own statement sequences.
func (u *userConn) WireFlavor() genrt.WireFlavor { return genrt.WireFlavorMySQL }

// RunsTryBlocks implements wire.TryPipeliner: the Try blocks of a pipeline run in its batch, in one round trip
// on MariaDB and TiDB, and in one more per block rolled back on MySQL (genrt.MySQLBatch.TryResume).
func (u *userConn) RunsTryBlocks() bool { return true }

// errNotCapable declines a pipeline on a server that cannot run the batches.
var errNotCapable = genrt.NotApplicable(genrt.FallbackServer, "mysqlwire: the server does not run the pipeline statement sequences")

// ExecTxPipeline sends START TRANSACTION (with the isolation level and read-only mode of txOpts), ops and
// COMMIT in one round-trip, on the companion; the pooled connection itself sends nothing. The companion is
// opened by the first call (and again when it was closed: by the server, or by a broken batch).
func (u *userConn) ExecTxPipeline(ctx context.Context, txOpts *sql.TxOptions, ops []genrt.PipelineOp) error {
	if txOpts == nil {
		txOpts = &sql.TxOptions{}
	}
	for retried := false; ; retried = true {
		p, err := u.pipeline(ctx)
		if err != nil {
			return err
		}
		err = p.exec(ctx, txOpts, ops)
		// Only a batch of which nothing was sent may go out again: not one whose COMMIT may have reached the
		// server, whatever the error wraps.
		var ce *genrt.CommitError
		badConn := errors.Is(err, driver.ErrBadConn) && !errors.As(err, &ce) && !errors.Is(err, sqlgen.ErrCommittedResultUnreadable)
		if badConn || !valid(p.Conn) {
			u.dropPipe() // the next attempt or pipeline opens a new companion
		}
		if badConn {
			// The driver found the companion closed (wait_timeout, a server restart) before it sent anything:
			// once with a new companion, then the sequential path.
			if !retried {
				continue
			}
			return genrt.NotApplicableCause(genrt.FallbackServer, err, "mysqlwire: the pipeline connection is unusable")
		}
		return err
	}
}

// pipeline returns the companion, opening it when there is none. Its errors wrap
// genrt.ErrWireNotApplicable: nothing was sent, the pipeline runs sequentially on this connection.
func (u *userConn) pipeline(ctx context.Context) (*conn, error) {
	if u.pipe != nil && !valid(u.pipe.Conn) {
		u.dropPipe()
	}
	if u.pipe != nil {
		return u.pipe, nil
	}
	if u.c.refused() {
		return nil, errNotCapable
	}
	p, err := u.c.connectPipe(ctx)
	if errors.Is(err, errProbing) || errors.Is(err, errCoolingDown) {
		return nil, genrt.NotApplicableCause(genrt.FallbackProbing, err, "mysqlwire: what the server runs is not known yet")
	}
	if err != nil {
		return nil, genrt.NotApplicableCause(genrt.FallbackServer, err, "mysqlwire: opening the pipeline connection")
	}
	if p == nil {
		return nil, errNotCapable
	}
	u.pipe = p
	return p, nil
}

func (u *userConn) dropPipe() {
	if u.pipe != nil {
		_ = u.pipe.Close()
		u.pipe = nil
	}
}

// Close closes the connection and its companion.
func (u *userConn) Close() error {
	u.dropPipe()
	return u.Conn.Close()
}

func valid(dc driver.Conn) bool {
	if v, ok := dc.(driver.Validator); ok {
		return v.IsValid()
	}
	return true
}

// conn is a companion: a multi-statement connection that runs the batches of one pooled connection and
// nothing else.
type conn struct {
	driver.Conn
	qc driver.QueryerContext
	c  *connector

	maxPacket  int // statement size limit: the smaller of the server's and the driver's
	charset    string
	version    string
	pipelining bool // this connection can run pipelines (see init)
}

// init reads the session facts the renderer and the size check need, in one round-trip when the
// companion is opened, so that its first batch already costs one round-trip only.
func (c *conn) init(ctx context.Context) error {
	ictx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	rows, err := c.qc.QueryContext(ictx, "SELECT @@max_allowed_packet,@@character_set_client,VERSION()", nil)
	if err != nil {
		return c.initError(err)
	}
	dest := make([]driver.Value, 3)
	nerr := rows.Next(dest)
	cerr := rows.Close()
	if nerr != nil || cerr != nil {
		return c.initError(errors.Join(nerr, cerr))
	}
	max, ok := summaryInt(dest[0])
	if !ok || max <= 0 {
		c.c.refuse() // unknown: no pipelines
		return nil
	}
	c.maxPacket = int(max)
	if lim := c.c.maxPacket; lim > 0 && lim < c.maxPacket {
		c.maxPacket = lim
	}
	c.charset = asString(dest[1])
	c.version = asString(dest[2])
	if err := c.c.probe(ctx, c, c.version); err != nil {
		return err
	}
	c.pipelining, _, _, _, _ = c.c.capable()
	return nil
}

// initError decides whether a failed init is a failure to connect (a transport error) or a server that
// cannot run pipelines (it refused the query; noVerdict).
func (c *conn) initError(err error) error {
	if noVerdict(err) {
		return err
	}
	c.c.refuse()
	return nil
}

func asString(v driver.Value) string {
	switch x := v.(type) {
	case []byte:
		return string(x)
	case string:
		return x
	}
	return ""
}

func summaryInt(v driver.Value) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case uint64:
		return int64(x), true
	case float64:
		return int64(x), true
	case []byte:
		n, err := strconv.ParseInt(string(x), 10, 64)
		return n, err == nil
	case string:
		n, err := strconv.ParseInt(x, 10, 64)
		return n, err == nil
	}
	return 0, false
}

// --- plain driver.Conn behaviour of a pooled connection, forwarded ---------------------------------

func (u *userConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if bt, ok := u.Conn.(driver.ConnBeginTx); ok {
		return bt.BeginTx(ctx, opts)
	}
	return u.Conn.Begin() // what database/sql does for a driver without BeginTx
}

func (u *userConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if ex, ok := u.Conn.(driver.ExecerContext); ok {
		return ex.ExecContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func (u *userConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if qc, ok := u.Conn.(driver.QueryerContext); ok {
		return qc.QueryContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func (u *userConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if p, ok := u.Conn.(driver.ConnPrepareContext); ok {
		return p.PrepareContext(ctx, query)
	}
	return u.Conn.Prepare(query)
}

func (u *userConn) Ping(ctx context.Context) error {
	if p, ok := u.Conn.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

func (u *userConn) ResetSession(ctx context.Context) error {
	if r, ok := u.Conn.(driver.SessionResetter); ok {
		return r.ResetSession(ctx)
	}
	return nil
}

func (u *userConn) IsValid() bool { return valid(u.Conn) }

func (u *userConn) CheckNamedValue(nv *driver.NamedValue) error {
	if v, ok := u.Conn.(driver.NamedValueChecker); ok {
		return v.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

// --- pipelines ------------------------------------------------------------------------------------

// exec renders ops as one batch that begins and commits its own transaction and runs it.
func (c *conn) exec(ctx context.Context, txOpts *sql.TxOptions, ops []genrt.PipelineOp) error {
	_, returning, tidb, forward, savepoints := c.c.capable()
	flavor := genrt.MySQLFlavor{Loc: c.c.loc, Charset: c.charset, Returning: returning, HexLiteralIsNumber: tidb, Forwarding: forward, PreparesSavepoints: savepoints}
	batch, err := genrt.RenderMySQLBatch(ops, genrt.MySQLRenderOptions{Flavor: &flavor, TxOpts: txOpts})
	if err != nil {
		return err
	}
	if 1+len(batch.SQL) > c.maxPacket {
		return genrt.NotApplicable(genrt.FallbackPacketSize, "mysqlwire: batch of %d bytes exceeds max_allowed_packet (%d)", len(batch.SQL), c.maxPacket)
	}
	return c.send(ctx, batch, ops)
}

// send runs the batch and delivers the answers. On MySQL a batch stops at the end of each Try block that is to be
// undone, and goes on in one more round trip (genrt.MySQLBatch.TryResume); each goes on past one more block, so
// there are at most as many as the batch has blocks, plus one.
func (c *conn) send(ctx context.Context, b *genrt.MySQLBatch, ops []genrt.PipelineOp) error {
	var (
		d      delivery
		failed int
		err    error
	)
	text, at := b.SQL, 0
	for {
		if c.c.rewrite != nil {
			text = c.c.rewrite(text)
		}
		if err := ctx.Err(); err != nil {
			// Nothing of this round trip is sent, the COMMIT included: nothing is committed. A batch stopped behind
			// the end of a block left its transaction open, which the next batch's START TRANSACTION would commit.
			// A context that ends from here on leaves the outcome unknown.
			if at > 0 {
				c.rollback(ctx, b)
			}
			return err
		}
		var rows driver.Rows
		rows, err = c.qc.QueryContext(ctx, text, nil)
		if at == 0 && errors.Is(err, driver.ErrBadConn) {
			return err // the driver sent nothing (see userConn.ExecTxPipeline)
		}
		failed = -1
		if err == nil {
			failed, err = c.deliver(ctx, rows, b, ops, &d)
		}
		var me *mysql.MySQLError
		var se *answerError
		if errors.As(err, &se) || !errors.As(err, &me) {
			break // what the batch answered, or how it ended, not the end of a block that stopped it
		}
		next, resume, ok := b.TryResume(me.Number, me.Message, d.sets, at)
		if !ok {
			break
		}
		text, at = next, resume
	}
	var se *answerError
	if err != nil && !errors.As(err, &se) {
		return c.fail(ctx, b, ops, err)
	}
	if failed >= 0 {
		// A guard failed: the rest of the batch was gated off and the batch rolled itself back.
		if se != nil {
			// The rows of an operation did not scan; only the failed one or an earlier one returns rows
			// (the later ones are gated off), so the sequential path stops at the scan first. Nothing
			// was committed.
			return se.err
		}
		return ops[failed].Err
	}
	if se != nil {
		// The batch, its COMMIT included, succeeded (the server answered what comes behind it): the writes are
		// durable, only reading the answers failed. Not a commit-time failure (the outcome is known), never
		// retried.
		return fmt.Errorf("%w: %w", sqlgen.ErrCommittedResultUnreadable, se.err)
	}
	return nil
}

// answerError marks a failure to read the answers of a batch, as opposed to one of the batch itself: the scan
// of an operation's rows, or anything that failed once the server had confirmed the COMMIT.
type answerError struct{ err error }

func (e *answerError) Error() string { return e.err.Error() }
func (e *answerError) Unwrap() error { return e.err }

// delivery is how far the answers of a batch have been read, over its round trips.
type delivery struct {
	sets     int   // the result sets of operations read (genrt.MySQLBatch.ResultSetOps)
	firstErr error // the first *answerError: the rest is drained, not scanned
}

// deliver reads the result sets of one round trip of the batch (the rows of the operations that return rows
// from d.sets on, then the summary row) and closes rows. A returned error is a driver error (the batch itself
// failed, or the connection did; d.sets result sets were read before it) or an *answerError: scan errors of an
// operation, returned after the rest has been drained, and what failed behind a confirmed COMMIT. failed is
// the operation whose guard failed, -1 for none.
func (c *conn) deliver(ctx context.Context, rows driver.Rows, b *genrt.MySQLBatch, ops []genrt.PipelineOp, d *delivery) (failed int, err error) {
	failed = -1
	next := func() error {
		rs, ok := rows.(driver.RowsNextResultSet)
		if !ok || !rs.HasNextResultSet() {
			return fmt.Errorf("mysqlwire: the server answered fewer result sets than the batch has")
		}
		return rs.NextResultSet()
	}
	sets := b.ResultSetOps()
	first := d.sets // the round trip's first result set: rows are at it
	for ; d.sets < len(sets); d.sets++ {
		if d.sets > first {
			if err := next(); err != nil {
				_ = rows.Close()
				return -1, err
			}
		}
		if d.firstErr != nil {
			continue // keep draining
		}
		i := sets[d.sets]
		op := &ops[i]
		view := &setRows{inner: rows, trim: b.TrimColumns(i)}
		sqlRows, err := wire.RowsFromDriverRows(ctx, view)
		if err != nil {
			d.firstErr = &answerError{err}
			continue
		}
		n, serr := op.ScanWireRows(sqlRows)
		_ = sqlRows.Close()
		var me *mysql.MySQLError
		if errors.As(serr, &me) {
			// The statement failed while its rows were streamed (MariaDB sends the column definitions of an
			// INSERT ... SELECT ... RETURNING before it inserts, so a duplicate key arrives as a row-read
			// error): that is a database error that ended the batch, not a scan error. Nothing follows it.
			_ = rows.Close()
			return -1, serr
		}
		if serr != nil {
			d.firstErr = &answerError{serr}
			continue
		}
		op.RowCount = n
	}
	firstErr := d.firstErr
	if b.HasSummary() {
		if len(sets) > first {
			if err := next(); err != nil {
				_ = rows.Close()
				return -1, err
			}
		}
		// The summary is selected behind the end of the batch: the server has run that end once it answers,
		// and the end of a batch without a guard is a plain COMMIT. With a guard it may have been a ROLLBACK,
		// which the summary row tells.
		plainCommit := !b.UsesPrepare()
		// committed is the error of a failure behind the confirmed COMMIT; an earlier scan error says more.
		committed := func(err error) error { return cmp.Or(firstErr, error(&answerError{err})) }
		dest := make([]driver.Value, b.SummaryLen())
		if err := rows.Next(dest); err != nil {
			// A reply that ends without any result set (no columns) never reached the summary: nothing says the
			// end of the batch ran.
			reached := err != io.EOF || len(rows.Columns()) > 0
			_ = rows.Close()
			if err == io.EOF {
				err = fmt.Errorf("mysqlwire: the batch produced no summary row")
			}
			if plainCommit && reached {
				return -1, committed(err)
			}
			// Whether the batch committed (or, behind a failed guard, rolled back) is unknown whatever the code of
			// this failure says.
			return -1, fmt.Errorf("%w: %w", sqlgen.ErrCommitOutcomeUnknown, err)
		}
		row := make([]any, len(dest))
		for i, v := range dest {
			row[i] = v
		}
		f, aerr := b.Apply(ops, row) // before Close, which may reuse the memory the values point into
		cerr := rows.Close()
		passed := f < 0 && aerr == nil // no guard failed: the end was the COMMIT
		unread := f < 0 && aerr != nil // the summary cannot be read
		switch {
		case cerr != nil && (plainCommit || passed):
			return -1, committed(cerr)
		case cerr != nil:
			return -1, cerr
		case unread && plainCommit:
			return -1, committed(aerr)
		case unread:
			return -1, aerr
		}
		return f, firstErr // the summary says whether the batch committed (no failed guard)
	}
	if cerr := rows.Close(); cerr != nil {
		return -1, cerr
	}
	return -1, firstErr
}

// fail leaves the connection clean after a failed batch and translates err for the runtime.
func (c *conn) fail(ctx context.Context, b *genrt.MySQLBatch, ops []genrt.PipelineOp, err error) error {
	var me *mysql.MySQLError
	if !errors.As(err, &me) {
		// Transport, protocol or context error. The COMMIT may already have been processed, so the outcome
		// is unknown: report it as a commit-time failure (never retried). A failure to read the answers of a
		// batch whose end is known never gets here (see send). The transaction may still be open on a companion
		// the driver kept (a context that ended as the driver was about to send a round trip behind the end of a
		// block, an answer that did not parse): it is rolled back as below.
		c.rollback(ctx, b)
		return &genrt.CommitError{Err: err}
	}
	// A statement failed (the server stopped the batch there). Roll the transaction back and ask which
	// operation it was: the only extra round-trip, and only on this error path.
	p, known := c.rollback(ctx, b)
	switch {
	case !known:
		// Nothing says the failed statement was not the COMMIT, so the server's code decides.
		return &genrt.CommitError{Err: err}
	case p == b.CommitPos():
		return &genrt.CommitError{Err: err}
	case p >= 0 && p < len(ops):
		ops[p].Err = err
	}
	return err
}

// rollback leaves no transaction of the failed batch b open on the companion: it rolls it back (recover), or
// closes the companion when that fails (the server rolls back the transaction of a closed session; a new companion
// replaces it). p and known are recover's; known is false when the companion was closed, or the driver had
// closed it already.
func (c *conn) rollback(ctx context.Context, b *genrt.MySQLBatch) (p int, known bool) {
	if !valid(c.Conn) {
		return 0, false
	}
	if p, known = c.recover(ctx, b); !known {
		_ = c.Close()
	}
	return p, known
}

// recover rolls back the batch's transaction and reads which operation was running (@sqlgen_p). known is
// false when that could not be determined (the companion is in trouble).
func (c *conn) recover(ctx context.Context, b *genrt.MySQLBatch) (p int, known bool) {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	q := "ROLLBACK;SELECT @sqlgen_p;"
	if b.UsesPrepare() || b.HasTryBlocks() {
		// A failed COMMIT, or a failed end of a Try block, leaves the prepared statement behind; any other failure
		// does not have one, and the DEALLOCATE then fails with error 1243 (TiDB: 8111), which is ignored below.
		q += "DEALLOCATE PREPARE sqlgen_s;"
	}
	rows, err := c.qc.QueryContext(rctx, q, nil)
	if err != nil {
		return 0, false
	}
	dest := make([]driver.Value, 1)
	nerr := rows.Next(dest)
	cerr := rows.Close()
	var me *mysql.MySQLError
	if cerr != nil && !(errors.As(cerr, &me) && (me.Number == 1243 || me.Number == 8111)) {
		return 0, false
	}
	if nerr != nil {
		return 0, false
	}
	n, ok := summaryInt(dest[0])
	return int(n), ok
}

// setRows exposes the current result set of a multi-result driver.Rows as a driver.Rows of its own, so
// that it can be scanned like the result of a single query. Close does not close the underlying rows.
// The last trim columns (the row counter appended to a RETURNING statement, the assignment that records a
// forwarded value) are hidden.
type setRows struct {
	inner driver.Rows
	trim  int
	buf   []driver.Value
}

func (r *setRows) Columns() []string {
	cols := r.inner.Columns()
	if r.trim > 0 && len(cols) >= r.trim {
		return cols[:len(cols)-r.trim]
	}
	return cols
}

func (r *setRows) Close() error { return nil }

func (r *setRows) Next(dest []driver.Value) error {
	if r.trim == 0 {
		return r.inner.Next(dest)
	}
	if cap(r.buf) < len(dest)+r.trim {
		r.buf = make([]driver.Value, len(dest)+r.trim)
	}
	buf := r.buf[:len(dest)+r.trim]
	err := r.inner.Next(buf)
	copy(dest, buf)
	return err
}
