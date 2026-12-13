// Package mysqlwire gives sqlgen's pipelines real single-round-trip execution on MySQL-protocol servers
// (MySQL, MariaDB, TiDB, ...) through the go-sql-driver/mysql driver.
//
// It returns an ordinary *sql.DB. Everything that is not a sqlgen pipeline behaves as with go-sql-driver/mysql
// and the DSN you gave; a sqlgen PipelineTx or standalone Pipeline.Flush additionally sends START TRANSACTION,
// all of its statements and COMMIT to the server in ONE network round-trip (one multi-statement text), and a
// pipeline in a transaction (InTx, Tx.Run, q.WithTx(tx).Pipeline) sends its statements in one round trip inside
// that transaction. See the sqlgen DOCS.md, section 3.4, for when that path is taken, how to verify it and how it
// differs from the PostgreSQL one.
//
//	db, err := mysqlwire.OpenDB("user:pass@tcp(host)/db")
//	q := mydb.New(db)
//	err = q.PipelineTx(ctx, nil, func(p *mydb.Pipeline) error { ...; return nil })
//
// # Your statements stay single statements
//
// Several statements in one packet need the session to allow them (go-sql-driver's multiStatements), so the
// pooled connections negotiate it. Your own SQL still cannot carry a second, stacked statement, unless your DSN
// turns multiStatements on itself: a text that reaches the server through the text protocol never holds a ';'
// byte but a trailing one, and the server splits statements only there. Every other text (and, with
// interpolateParams, every query whose arguments hold a ';' or are of a type the guard does not know) runs as a
// server-side prepared statement, which the server runs as exactly one statement or refuses (error 1064). Only
// the batches sqlgen renders, which never contain your SQL, run as several statements.
//
//   - The arguments of a pipeline are sent INLINED as literals (the protocol has no way to bind
//     parameters of a multi-statement text), rendered by the sqlgen runtime according to rules that were
//     verified against the prepared-statement path; see genrt.MySQLFlavor.writeLiteral. An argument that
//     cannot be inlined (an unsupported Go type, NaN) makes the pipeline run on the sequential path.
//   - The statements the runtime finds hot are prepared on the connection (prepared.go): a call through
//     database/sql runs one as a binary-protocol prepared statement, and a batch on TiDB runs one as
//     EXECUTE sqlgen_stmt<nonce>_<n> USING its arguments, preceded by its PREPARE the first time, still in the batch's
//     one round trip. Both are bounded by the runtime's WithMaxPreparedStmts per connection.
//   - Per connection, before its first pipeline, it reads max_allowed_packet and the character set (one round
//     trip), and per connector it probes once that the server runs the statement sequences the pipelines are made
//     of (a proxy in front of the server may not). A batch larger than max_allowed_packet or a failed probe makes
//     the pipeline run on the sequential path (CacheStats.SequentialPipelines counts it); nothing is lost but the
//     round-trip saving.
package mysqlwire

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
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
// sqlgen pipelines in a single round-trip. It keeps wire.DefaultMaxIdleConns idle connections (database/sql keeps
// 2): each connection the pool closes and opens again costs the turns of connecting (1 on MySQL 8.4) and of the
// session read before its first pipeline (1), and one per hot statement a method call prepares on it again.
// SetMaxIdleConns overrides it; SetMaxOpenConns below it lowers it too.
func OpenDB(dsn string) (*sql.DB, error) {
	c, err := NewConnector(dsn)
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(c)
	db.SetMaxIdleConns(wire.DefaultMaxIdleConns())
	return db, nil
}

// NewConnector is Connector for a DSN.
func NewConnector(dsn string) (driver.Connector, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	return Connector(cfg)
}

// Connector returns a driver.Connector for sql.OpenDB. The pooled connections use a copy of cfg with
// MultiStatements on; when cfg has it off, the connections keep every statement of yours a single statement
// (see the package documentation). cfg itself is not modified. The connector is wrapped by sqlgen.WrapConnector,
// through which sqlgen reaches the connections' wire.TxPipeliner, wire.Pipeliner, wire.PreamblePipeliner and
// wire.Flavored; sql.Conn.Raw hands out that wrapper, which forwards wire.TxPipeliner and wire.Pipeliner but neither
// of the other two.
func Connector(cfg *mysql.Config) (driver.Connector, error) {
	c, err := newConnector(cfg)
	if err != nil {
		return nil, err
	}
	return genrt.WrapConnector(c), nil
}

func newConnector(cfg *mysql.Config) (*connector, error) {
	mc := cfg.Clone()
	mc.MultiStatements = true
	base, err := mysql.NewConnector(mc)
	if err != nil {
		return nil, err
	}
	loc := mc.Loc
	if loc == nil {
		loc = time.UTC
	}
	return &connector{
		base:        base,
		single:      !cfg.MultiStatements,
		interpolate: cfg.InterpolateParams,
		loc:         loc,
		maxPacket:   mc.MaxAllowedPacket,
	}, nil
}

type capState uint8

const (
	capUnknown capState = iota
	capYes
	capNo
)

type connector struct {
	base        driver.Connector // the configuration as given, with MultiStatements on
	single      bool             // the caller's statements must stay single statements (stacks)
	interpolate bool             // the driver interpolates arguments into the text (interpolateParams)
	loc         *time.Location
	maxPacket   int // the driver's own limit (maxAllowedPacket); <= 0: none

	mu        sync.Mutex
	state     capState
	returning bool // the server has INSERT/DELETE ... RETURNING (MariaDB 10.5+)
	tidb      bool // the server is TiDB (genrt.MySQLFlavor.HexLiteralIsNumber)
	forward   bool // the server runs forwarded values (genrt.MySQLFlavor.Forwarding)
	// savepoints: the server prepares ROLLBACK TO SAVEPOINT (genrt.MySQLFlavor.PreparesSavepoints).
	savepoints bool
	// txBatches: the server runs SAVEPOINT and RELEASE SAVEPOINT, which a batch in a transaction the caller began
	// is made of.
	txBatches bool

	// While what the server runs is unknown (capUnknown), one connection at a time probes it (probing: the attempt
	// in flight), and after an attempt whose init or probe ended with no verdict (noVerdict) none does before
	// retryAt: a server that keeps failing that way is not probed by every pipeline (startAttempt). now is the clock
	// (nil: time.Now); tests set it.
	probing chan struct{} // closed when the attempt in flight ends
	retryAt time.Time
	now     func() time.Time

	// rewrite, set by tests only, changes the text of every round trip of a batch before it is sent.
	rewrite func(string) string
	// prepareAll, set by tests only, makes the batches prepare every operation, hot or not, on every server, at
	// most prepareAll per connection; track, set by tests only, is called with every connection Connect opens.
	prepareAll int
	track      func(*conn)
}

// retryInterval is how long, after a probe or init that ended with no verdict, the pipelines of the connector run
// sequentially without probing: a server that is short of a resource, shutting down or killing sessions is not
// probed by every pipeline. One attempt per interval at most, and the first success or verdict ends it.
const retryInterval = 5 * time.Second

// errProbing and errCoolingDown are why a connection does not probe the server while what it runs is unknown (the
// pipeline runs sequentially, filed under genrt.FallbackProbing: see conn.prepare): another connection is still
// probing it after the one waited for, or the last attempt was inconclusive and retryInterval has not passed.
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

// startAttempt decides whether a connection may read its session facts (init) now. Once what the server runs is
// known, any number may. Before, one attempt at a time probes it (probing: the caller ends it with endAttempt): the
// others wait for its verdict, for one attempt at most (errProbing behind it) and no longer than ctx, rather than
// probe too or run sequentially; during the cool-down none does (errCoolingDown).
func (c *connector) startAttempt(ctx context.Context) (probing bool, err error) {
	for waited := false; ; waited = true {
		inFlight, probing, err := c.claimAttempt(waited)
		if inFlight == nil {
			return probing, err
		}
		select {
		case <-inFlight:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

// claimAttempt is one step of startAttempt: the attempt to wait for (inFlight), or the decision.
func (c *connector) claimAttempt(waited bool) (inFlight chan struct{}, probing bool, err error) {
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
	c.probing = make(chan struct{})
	return nil, true, nil
}

// endAttempt ends the attempt that startAttempt began, and starts the cool-down when it was inconclusive and what the
// server runs is still unknown.
func (c *connector) endAttempt(inconclusive bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	close(c.probing)
	c.probing = nil
	if inconclusive && c.state == capUnknown {
		c.retryAt = c.clock().Add(retryInterval)
	}
}

// Connect opens a pooled connection (no extra round-trip): it reads what its pipelines need when the first one runs.
func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	dc, err := c.base.Connect(ctx)
	if err != nil {
		return nil, err
	}
	qc, ok := dc.(driver.QueryerContext)
	if !ok {
		_ = dc.Close()
		return nil, fmt.Errorf("mysqlwire: unexpected connection type %T", dc)
	}
	cn := &conn{Conn: dc, qc: qc, c: c}
	if c.track != nil {
		c.track(cn)
	}
	return cn, nil
}

// Driver is the pooled connections' driver, marked as one that prepares hot statements itself (prepared.go): the
// statement cache tells it which, and holds no *sql.Stmt of its own.
func (c *connector) Driver() driver.Driver { return genrt.MarkInbandPreparer(c.base.Driver()) }

// refuse remembers that the server cannot run pipelines, unless the probe already decided.
func (c *connector) refuse() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == capUnknown {
		c.state = capNo
	}
}

// refused reports whether the server is known not to run pipelines.
func (c *connector) refused() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state == capNo
}

// probe checks, once per connector, that the server runs the statement sequences pipelines consist of
// (user variables, ROW_COUNT, FOUND_ROWS, a server-side prepared statement, several statements in one
// text) and learns whether it has RETURNING. A server that rejects it (a proxy in front of MySQL, an old
// version) is remembered as not capable; an error that is no verdict (noVerdict; the savepoint probes, the last, have
// their own rule) is not remembered and fails the pipeline's init. It runs within an attempt (startAttempt), so one at
// a time, and decides everything at once at its end. It may run inside a transaction of the caller's: nothing it
// sends ends or changes one.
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
	// server may refuse it) and set LAST_INSERT_ID with DO. A server that refuses either keeps the
	// pipelines that forward values on the sequential path; the others are unaffected. The probe sets
	// LAST_INSERT_ID to the value it has: the session's is left alone.
	const fq = "DO LAST_INSERT_ID(LAST_INSERT_ID());" +
		"SELECT (@sqlgen_probe_v:=2),LAST_INSERT_ID(LAST_INSERT_ID())-LAST_INSERT_ID();"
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
	// A server that prepares ROLLBACK TO SAVEPOINT (MariaDB, TiDB) undoes a Try block, or an operation of a
	// transaction of the caller's whose assertion failed, inside the batch; MySQL refuses it (1295), and a batch takes
	// one more round trip for each. That way needs nothing more than what the server has just passed, so any error it
	// answers here declines the other, one that is no verdict elsewhere included: a server that fails this every time
	// (1105, say) would never be decided otherwise. Only an error that is not the server's (transport, the probe's
	// time) leaves it unknown.
	const sq = "PREPARE sqlgen_s FROM 'ROLLBACK TO SAVEPOINT sqlgen_probe';DEALLOCATE PREPARE sqlgen_s;"
	serr := runProbe(pctx, cn, sq)
	if serr != nil && !errors.As(serr, new(*mysql.MySQLError)) {
		return serr
	}
	// A batch in a transaction of the caller's takes savepoints, and checks with them that the transaction is open.
	// Outside a transaction the RELEASE fails with 1305 (the savepoint is gone at once; inside one the server may have
	// ended the caller's), inside one both succeed: only that server runs those batches. Any other answer (a server
	// error, success outside a transaction, as with autocommit off or a proxy that ignores savepoints there) keeps
	// those pipelines sequential; the rule for errors is that of the probe above.
	const tq = "SAVEPOINT sqlgen_probe;RELEASE SAVEPOINT sqlgen_probe;"
	terr := runProbe(pctx, cn, tq)
	var me *mysql.MySQLError
	if terr != nil && !errors.As(terr, &me) {
		return terr
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.state, c.returning, c.tidb = capYes, hasReturning(version), isTiDB(version)
	c.forward, c.savepoints = ferr == nil, serr == nil
	c.txBatches = cn.inTx && terr == nil || terr != nil && me.Number == 1305
	return nil
}

// noVerdict reports whether err, the failure of init or of a probe other than those of savepoints (see probe), says
// nothing lasting about what the server runs. Only the server errors that say it cannot or may not run what the probes
// ask for are verdicts, kept for the connector's lifetime (see verdictErrors); everything else is no verdict: a
// transport error, and any error a healthy server answers for a moment (shutting down, a killed query or session, a
// time or quota limit, out of memory or of prepared statements, ...). The connector then probes again with a later
// pipeline.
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

// runProbe runs the probe q on cn, which returns no rows, and returns its error.
func runProbe(ctx context.Context, cn *conn, q string) error {
	rows, err := cn.qc.QueryContext(ctx, q, nil)
	if err != nil {
		return err
	}
	return rows.Close()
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

func (c *connector) capable() (ok, returning, tidb, forward, savepoints, txBatches bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state == capYes, c.returning, c.tidb, c.forward, c.savepoints, c.txBatches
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

// stacks reports whether the text protocol could run query, with args, as more than one statement on a connection
// that allows several: then it must run as a prepared statement, which the server runs as one statement or refuses.
// Only a ';' separates statements, so a text without one (but at its end) is one statement whatever it says, and
// an interpolated argument can bring one only as a string or bytes; an argument of a type not known here counts as
// one. On a connector whose caller allowed several statements nothing stacks: the caller asked for it.
func (c *connector) stacks(query string, args []driver.NamedValue) bool {
	if !c.single {
		return false
	}
	body := strings.TrimRight(query, " \t\n\r\v\f")
	if strings.IndexByte(strings.TrimSuffix(body, ";"), ';') >= 0 {
		return true
	}
	if len(args) == 0 || !c.interpolate {
		return false // the driver sends arguments through a prepared statement itself
	}
	return slices.ContainsFunc(args, func(a driver.NamedValue) bool {
		switch v := a.Value.(type) {
		case nil, int64, uint64, float64, bool, time.Time:
			return false
		case string:
			return strings.IndexByte(v, ';') >= 0
		case []byte:
			return slices.Contains(v, ';')
		case json.RawMessage:
			return slices.Contains(v, ';')
		}
		return true
	})
}

// conn is a pooled connection: the go-sql-driver connection (every driver interface is forwarded to it, your
// statements through stacks), which also runs sqlgen's batches. database/sql uses a connection from one goroutine at
// a time, so its fields need no lock.
type conn struct {
	driver.Conn
	qc driver.QueryerContext
	c  *connector

	inTx    bool   // a transaction begun through BeginTx is open
	batches uint64 // batches sent in transactions of the caller's: numbers each (genrt.MySQLRenderOptions.Batch)
	// declined is the statement of the caller's that ExecContext or QueryContext last declined because it could
	// stack statements: database/sql prepares it next (PrepareContext).
	declined string

	ready     bool // init ran: what follows is known
	maxPacket int  // statement size limit: the smaller of the server's and the driver's
	charset   string

	stmts stmts  // the hot statements of calls through database/sql, prepared on the connection (prepared.go)
	slots *slots // the hot statements of batches, prepared in their text; nil where batches do not (prepares)
}

var (
	_ wire.TxPipeliner       = (*conn)(nil)
	_ wire.PreamblePipeliner = (*conn)(nil)
	_ wire.Flavored          = (*conn)(nil)
	_ wire.TryPipeliner      = (*conn)(nil)
)

// WireFlavor tells the runtime that this connection renders its own statement sequences.
func (c *conn) WireFlavor() genrt.WireFlavor { return genrt.WireFlavorMySQL }

// RunsTryBlocks implements wire.TryPipeliner: the Try blocks of a pipeline run in its batch, in one round trip
// on MariaDB and TiDB, and in one more per block rolled back on MySQL (genrt.MySQLBatch.TryResume). In a
// transaction of the caller's a pipeline with Try blocks runs sequentially (genrt.RenderMySQLBatch declines it).
func (c *conn) RunsTryBlocks() bool { return true }

// errNotCapable declines a pipeline on a server that cannot run the batches.
var errNotCapable = genrt.NotApplicable(genrt.FallbackServer, "mysqlwire: the server does not run the pipeline statement sequences")

// prepare readies c for its first batch: it reads the session facts the renderer and the size check need (one round
// trip, once per connection) and, once per connector, probes what the server runs. Its errors wrap
// genrt.ErrWireNotApplicable: nothing of the pipeline was sent, and it runs sequentially.
func (c *conn) prepare(ctx context.Context) error {
	if c.ready {
		return nil
	}
	if c.c.refused() {
		return errNotCapable
	}
	probing, err := c.c.startAttempt(ctx)
	if errors.Is(err, errProbing) || errors.Is(err, errCoolingDown) {
		return genrt.NotApplicableCause(genrt.FallbackProbing, err, "mysqlwire: what the server runs is not known yet")
	}
	if err != nil {
		return genrt.NotApplicableCause(genrt.FallbackProbing, err, "mysqlwire: waiting for the probe of the server")
	}
	inconclusive := false
	if probing {
		defer func() { c.c.endAttempt(inconclusive) }()
	}
	if err := c.init(ctx); err != nil {
		inconclusive = true
		return genrt.NotApplicableCause(genrt.FallbackServer, err, "mysqlwire: reading the session's settings")
	}
	if ok, _, _, _, _, _ := c.c.capable(); !ok {
		return errNotCapable
	}
	c.ready = true
	return nil
}

// init reads the session facts the renderer and the size check need, in one round-trip, and probes the server
// (connector.probe) when what it runs is not known yet. A server that refuses what it asks for is remembered as
// not capable (nil error); an error that is no verdict is returned.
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
	return c.c.probe(ctx, c, asString(dest[2]))
}

// initError decides whether a failed init is a failure that says nothing lasting (a transport error, noVerdict) or a
// server that cannot run pipelines (it refused the query).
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

// BeginTx begins a transaction and tracks it: a batch inside it runs there (ExecPipeline).
func (c *conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	var tx driver.Tx
	var err error
	if bt, ok := c.Conn.(driver.ConnBeginTx); ok {
		tx, err = bt.BeginTx(ctx, opts)
	} else {
		tx, err = c.Conn.Begin() // what database/sql does for a driver without BeginTx
	}
	if err != nil {
		return nil, err
	}
	c.inTx = true
	return &trackedTx{Tx: tx, c: c}, nil
}

// Begin is BeginTx with the default options.
func (c *conn) Begin() (driver.Tx, error) { return c.BeginTx(context.Background(), driver.TxOptions{}) }

// trackedTx is a transaction of the caller's on c: it ends with its Commit or Rollback, whatever they return.
type trackedTx struct {
	driver.Tx
	c *conn
}

func (t *trackedTx) Commit() error   { t.c.inTx = false; return t.Tx.Commit() }
func (t *trackedTx) Rollback() error { t.c.inTx = false; return t.Tx.Rollback() }

// hot returns the statement prepared on the connection for query when the runtime found it hot (genrt.PrepareHint),
// nil otherwise.
func (c *conn) hot(ctx context.Context, query string) driver.Stmt {
	limit, ours := genrt.PrepareHint(ctx)
	if !ours || limit <= 0 {
		return nil
	}
	return c.stmts.get(ctx, c.Conn, query, limit)
}

// ExecContext runs a statement; a hot one of sqlgen's as a statement prepared on the connection, and one that could
// stack statements is declined (driver.ErrSkip), so that database/sql runs it as a prepared statement.
func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if s, ok := c.hot(ctx, query).(driver.StmtExecContext); ok {
		return s.ExecContext(ctx, args)
	}
	if c.c.stacks(query, args) {
		c.declined = query
		return nil, driver.ErrSkip
	}
	ex, ok := c.Conn.(driver.ExecerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	return ex.ExecContext(ctx, query, args)
}

// QueryContext is ExecContext for a query.
func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if s, ok := c.hot(ctx, query).(driver.StmtQueryContext); ok {
		return s.QueryContext(ctx, args)
	}
	if c.c.stacks(query, args) {
		c.declined = query
		return nil, driver.ErrSkip
	}
	return c.qc.QueryContext(ctx, query, args)
}

// PrepareContext prepares a statement. A statement ExecContext or QueryContext declined that the server does not
// prepare (1295) fails with an *UnpreparableError that says why it was prepared.
func (c *conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	declined := c.declined == query
	c.declined = ""
	var s driver.Stmt
	var err error
	if p, ok := c.Conn.(driver.ConnPrepareContext); ok {
		s, err = p.PrepareContext(ctx, query)
	} else {
		s, err = c.Conn.Prepare(query)
	}
	if me := (*mysql.MySQLError)(nil); declined && errors.As(err, &me) && me.Number == errUnpreparable {
		return nil, &UnpreparableError{Err: err}
	}
	return s, err
}

// errUnpreparable is the server's error for a statement it does not run as a prepared statement.
const errUnpreparable = 1295

// UnpreparableError is the error of a statement of yours that holds a ';' (or, with interpolateParams, an argument
// that does) and that the server does not run as a prepared statement (1295): CREATE PROCEDURE, FUNCTION, TRIGGER or
// EVENT with a body, LOCK TABLES with a comment, LOAD DATA with a ';' in a literal. The pool's connections run several
// statements per text, so such a text goes through the prepared protocol, which runs one statement or none. Run such
// statements (migrations included) on a separate sql.DB opened with go-sql-driver/mysql, or on a mysqlwire pool
// whose DSN turns multiStatements on. Err is the server's error: errors.As finds its *mysql.MySQLError.
type UnpreparableError struct {
	Err error
}

func (e *UnpreparableError) Error() string {
	return e.Err.Error() + " (mysqlwire: the statement holds a ';', so it was sent as a prepared statement, which the " +
		"server does not take for it: run it on a sql.DB of go-sql-driver/mysql, or on a mysqlwire pool whose DSN " +
		"turns multiStatements on)"
}

func (e *UnpreparableError) Unwrap() error { return e.Err }

func (c *conn) Ping(ctx context.Context) error {
	if p, ok := c.Conn.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

func (c *conn) ResetSession(ctx context.Context) error {
	if r, ok := c.Conn.(driver.SessionResetter); ok {
		return r.ResetSession(ctx)
	}
	return nil
}

func (c *conn) IsValid() bool { return valid(c.Conn) }

func (c *conn) CheckNamedValue(nv *driver.NamedValue) error {
	if v, ok := c.Conn.(driver.NamedValueChecker); ok {
		return v.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

func valid(dc driver.Conn) bool {
	if v, ok := dc.(driver.Validator); ok {
		return v.IsValid()
	}
	return true
}

// --- pipelines ------------------------------------------------------------------------------------

// flavor is how batches are rendered for this connection's server and session.
func (c *conn) flavor() *genrt.MySQLFlavor {
	_, returning, tidb, forward, savepoints, _ := c.c.capable()
	return &genrt.MySQLFlavor{Loc: c.c.loc, Charset: c.charset, Returning: returning, HexLiteralIsNumber: tidb, Forwarding: forward, PreparesSavepoints: savepoints}
}

// fits declines a batch larger than the server takes in one packet (it would close the connection).
func (c *conn) fits(b *genrt.MySQLBatch) error {
	if 1+len(b.SQL) > c.maxPacket {
		return genrt.NotApplicable(genrt.FallbackPacketSize, "mysqlwire: batch of %d bytes exceeds max_allowed_packet (%d)", len(b.SQL), c.maxPacket)
	}
	return nil
}

// text is what is sent for a round trip of a batch.
func (c *conn) text(q string) string {
	if c.c.rewrite != nil {
		return c.c.rewrite(q)
	}
	return q
}

// render renders ops as a batch that fits in a packet (fits). On a server whose batches prepare their hot
// statements (preparer) it renders them prepared, unless the batch then does not fit: it is rendered again with every
// value as a literal, and nothing of the first rendering counts.
func (c *conn) render(ops []genrt.PipelineOp, o genrt.MySQLRenderOptions) (*genrt.MySQLBatch, error) {
	if n := c.c.prepareAll; n > 0 {
		for i := range ops {
			ops[i].Prepare = n
		}
	}
	if s := c.preparer(); s != nil {
		s.begin() // what an earlier batch planned and never settled stays unconfirmed
		o.Preparer = s
	}
	b, err := genrt.RenderMySQLBatch(ops, o)
	if err == nil && o.Preparer != nil && c.fits(b) != nil {
		c.slots.settle(0)
		o.Preparer = nil
		b, err = genrt.RenderMySQLBatch(ops, o)
	}
	if err != nil {
		return nil, err
	}
	if err := c.fits(b); err != nil {
		return nil, err
	}
	for i := range ops {
		ops[i].Named = b.Named(i)
	}
	return b, nil
}

// preparer is the connection's slots when its batches prepare their hot statements, nil otherwise: only on TiDB,
// whose plan cache reuses the plan of a statement prepared that way. On MySQL a value bound through a session
// variable is not always the literal: a []byte that is not UTF-8 (_binary 0x...) compared with a text column fails
// as a literal (3854) and matches nothing through EXECUTE ... USING (TiDB and MariaDB fail both ways). MySQL 8.4 and
// MariaDB 12.3 are also slower that way: measured with BenchmarkMySQLPipelineTx on loopback, a batch took 1.3x to
// 2.9x the time of its literal form (a dozen reads: 2.1 ms against 6.1 ms on MySQL), for at most 7% fewer bytes. On
// TiDB it took 0.65x to 1.04x. The tests run the whole suite prepared on every engine (prepareAll).
func (c *conn) preparer() *slots {
	if _, _, tidb, _, _, _ := c.c.capable(); !tidb && c.c.prepareAll == 0 {
		return nil
	}
	if c.slots == nil {
		c.slots = newSlots()
	}
	return c.slots
}

// settle records that the operations of the batch sent last ran up to ran (prepared.go), and counts the statements
// they prepared (CacheStats.InbandPrepares) through ctx, the pipeline's.
func (c *conn) settle(ctx context.Context, ran int) {
	if c.slots == nil {
		return
	}
	for range c.slots.settle(ran) {
		genrt.NoteInbandPrepare(ctx)
	}
}

// resume decides whether a server error, number, that stopped batch b (rendered with o) was raised by the prepared
// statement of an operation, which then did not run: its PREPARE failed (@sqlgen_m, which the statements right ahead
// of and right behind the PREPARE set, says so; 1461 when the server holds as many prepared statements as it may), or
// its EXECUTE named a statement the session no longer holds (1243, TiDB 8111: the application deallocated it, the
// only way, since a prepared statement is a SELECT, INSERT, UPDATE or DELETE, which cannot run an EXECUTE of its
// own). @sqlgen_p and @sqlgen_m are read in one more round trip. If so, the connection prepares no more (1461),
// remembers that the server refuses the text (any other error of the PREPARE but an interruption), or forgets what it
// held (1243), and resume returns the batch rendered with every value as a literal and where it goes on: at that
// operation's statement (MySQLBatch.StatementAt), everything ahead of which has run.
func (c *conn) resume(ctx context.Context, b *genrt.MySQLBatch, ops []genrt.PipelineOp, o genrt.MySQLRenderOptions, number uint16) (*genrt.MySQLBatch, int, bool) {
	unknown := number == errUnknownStmt || number == errTiDBStmtNotFound
	if c.slots == nil || number == errInterrupted || executionOnly[number] || !b.HasPrepares() && !unknown {
		return nil, 0, false // no turn spent on what no prepared statement of the batch raised
	}
	p, mark, ok := c.position(ctx, b)
	if !ok || p < 0 || p >= len(ops) || !b.Named(p) {
		return nil, 0, false
	}
	switch {
	case b.PrepareFailed(p, mark) && number == errTooManyPrepared:
		c.slots.off = true
	case b.PrepareFailed(p, mark):
		c.slots.refuse(p)
	case !b.Prepares(p) && unknown:
		c.slots.forget()
	default:
		return nil, 0, false
	}
	c.settle(ctx, p)
	o.Preparer, o.ClearArgs = nil, b.ArgVars()
	lit, err := genrt.RenderMySQLBatch(ops, o)
	if err != nil || 1+len(lit.SQL)-lit.StatementAt(p) > c.maxPacket {
		return nil, 0, false
	}
	for i := range ops {
		ops[i].Named = i < p && b.Named(i)
	}
	return lit, lit.StatementAt(p), true
}

// position reads @sqlgen_p, the operation batch b was running when it stopped, and @sqlgen_m (PrepareFailed), without
// changing anything; in a transaction of the caller's only when @sqlgen_b says the batch began to run.
func (c *conn) position(ctx context.Context, b *genrt.MySQLBatch) (p int, mark string, ok bool) {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	rows, err := c.qc.QueryContext(rctx, "SELECT @sqlgen_p,@sqlgen_b,@sqlgen_m", nil)
	if err != nil {
		return 0, "", false
	}
	dest := make([]driver.Value, 3)
	nerr := rows.Next(dest)
	n, known := summaryInt(dest[0]) // before Close, which may reuse the memory the values point into
	ran := b.OwnsTx() || b.RecoveryRan(dest[1])
	if m, isBytes := dest[2].([]byte); isBytes {
		mark = string(m)
	}
	if errors.Join(nerr, rows.Close()) != nil || !known || !ran {
		return 0, "", false
	}
	return int(n), mark, true
}

// ExecTxPipeline sends START TRANSACTION (with the isolation level and read-only mode of txOpts), ops and
// COMMIT in one round-trip.
func (c *conn) ExecTxPipeline(ctx context.Context, txOpts *sql.TxOptions, ops []genrt.PipelineOp) error {
	if c.inTx {
		return genrt.NotApplicable(genrt.FallbackOther, "mysqlwire: the connection is in a transaction already")
	}
	if txOpts == nil {
		txOpts = &sql.TxOptions{}
	}
	if err := c.prepare(ctx); err != nil {
		return err
	}
	o := genrt.MySQLRenderOptions{Flavor: c.flavor(), TxOpts: txOpts}
	batch, err := c.render(ops, o)
	if err != nil {
		return err
	}
	err = c.send(ctx, batch, o, ops)
	if errors.Is(err, driver.ErrBadConn) && !errors.As(err, new(*genrt.CommitError)) && !errors.Is(err, sqlgen.ErrCommittedResultUnreadable) {
		// The driver found the connection closed (wait_timeout, a server restart) before it sent anything: the
		// pipeline runs sequentially on another one, and database/sql discards this one.
		return genrt.NotApplicableCause(genrt.FallbackServer, err, "mysqlwire: the connection is unusable")
	}
	return err
}

// send runs the batch of a transaction of its own and delivers the answers. On MySQL a batch stops at the end of
// each Try block that is to be undone, and goes on in one more round trip (genrt.MySQLBatch.TryResume); each goes on
// past one more block, so there are at most as many as the batch has blocks, plus one. A batch stopped by the
// prepared statement of an operation, which then did not run, goes on from that statement with every value as a
// literal, in two more round trips (resume), at most once.
func (c *conn) send(ctx context.Context, b *genrt.MySQLBatch, o genrt.MySQLRenderOptions, ops []genrt.PipelineOp) error {
	var (
		d      delivery
		failed int
		err    error
	)
	text, at := b.SQL, 0
	for {
		text = c.text(text)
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
			return err // the driver sent nothing (see ExecTxPipeline)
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
		if next, resume, ok := b.TryResume(me.Number, me.Message, d.sets, at); ok {
			text, at = next, resume
			continue
		}
		lit, from, ok := c.resume(ctx, b, ops, o, me.Number)
		if !ok {
			break
		}
		b, text, at = lit, lit.SQL[from:], from
	}
	var se *answerError
	if err != nil && !errors.As(err, &se) {
		return c.fail(ctx, b, ops, err)
	}
	c.settle(ctx, len(ops)) // every statement ran: the summary was read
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

// ExecPipeline runs ops in one round trip in the transaction of the caller's that is open on the connection
// (InTx, Tx.Run, q.WithTx(tx).Pipeline): see ExecPipelineAfter.
func (c *conn) ExecPipeline(ctx context.Context, ops []genrt.PipelineOp) error {
	return c.ExecPipelineAfter(ctx, nil, ops)
}

// errNotInTx and errNoTxBatches decline a batch the runtime hands over outside a transaction begun through BeginTx,
// and on a server that does not run what a batch in a transaction is made of.
var (
	errNotInTx     = genrt.NotApplicable(genrt.FallbackOther, "mysqlwire: no transaction begun through database/sql is open on the connection")
	errNoTxBatches = genrt.NotApplicable(genrt.FallbackServer, "mysqlwire: the server does not run SAVEPOINT and RELEASE SAVEPOINT")
)

// ExecPipelineAfter runs pre (nil: none) and ops in one round trip in the transaction of the caller's that is open on
// the connection, and leaves it as the sequential path would: the writes of the operations before a failed one stay,
// the failed one's are undone (its assertion failed: it is rolled back to its savepoint; a database error: the server
// undid the statement, or the whole transaction). Nothing of the batch ever runs outside that transaction (see
// genrt.RenderMySQLBatch, InTx), and when what a failure left is unknown the connection is closed, which rolls the
// transaction back on the server: the caller's next statement fails rather than run outside it. Such an error wraps
// driver.ErrBadConn.
func (c *conn) ExecPipelineAfter(ctx context.Context, pre *genrt.Preamble, ops []genrt.PipelineOp) error {
	if !c.inTx {
		return errNotInTx
	}
	if err := c.prepare(ctx); err != nil {
		return err
	}
	if _, _, _, _, _, ok := c.c.capable(); !ok {
		return errNoTxBatches
	}
	o := genrt.MySQLRenderOptions{Flavor: c.flavor(), InTx: true, Batch: c.batches}
	if pre != nil {
		o.Preamble = pre.SQL
	}
	b, err := c.render(ops, o)
	if err != nil {
		return err
	}
	c.batches++
	if err := ctx.Err(); err != nil {
		return err // nothing is sent
	}
	done := func(p int) {
		if pre != nil {
			pre.Done = b.PreambleDone(p)
		}
	}
	if pre != nil {
		pre.Sent = true
	}
	var d delivery
	failed := -1
	// One round trip, and two more when the prepared statement of an operation stopped the batch before it ran
	// (resume): it goes on from there, at most once.
	for text, at := b.SQL, 0; ; {
		var rows driver.Rows
		rows, err = c.qc.QueryContext(ctx, c.text(text), nil)
		if errors.Is(err, driver.ErrBadConn) {
			if at > 0 {
				return c.lose(err) // what the first round trip left is in a transaction no longer usable
			}
			if pre != nil {
				pre.Sent = false // the driver sent nothing; the connection is gone, and the transaction with it
			}
			return err
		}
		if err == nil {
			failed, err = c.deliver(ctx, rows, b, ops, &d)
		}
		var me *mysql.MySQLError
		if !errors.As(err, &me) || errors.As(err, new(*summaryError)) || errors.As(err, new(*answerError)) {
			break
		}
		lit, from, ok := c.resume(ctx, b, ops, o, me.Number)
		if !ok {
			break
		}
		if err := ctx.Err(); err != nil {
			// The batch stopped half-way, with savepoints and verdicts its end would have resolved.
			return c.lose(err)
		}
		b, text, at = lit, lit.SQL[from:], from
	}
	var se *answerError
	var me *mysql.MySQLError
	switch {
	case errors.As(err, new(*summaryError)):
		return c.lose(err)
	case err == nil || errors.As(err, &se):
		// The batch ran to its summary row.
		c.settle(ctx, len(ops))
		done(-1)
		if se != nil {
			// The rows of an operation did not scan; the sequential path stops there, the batch ran on (DOCS, Known
			// divergences): the transaction holds what the later operations wrote.
			return se.err
		}
		if failed >= 0 {
			return ops[failed].Err
		}
		return nil
	case errors.As(err, &me):
		if op, raised := b.GuardRaised(me.Number, me.Message); raised && d.sets == len(b.ResultSetOps()) {
			c.settle(ctx, len(ops)) // the end of the batch raised it
			return c.undoGuard(ctx, b, ops, op, d.firstErr, done)
		}
		p, known := c.recover(ctx, b)
		if known {
			c.settle(ctx, min(max(p, 0), len(ops))) // the operations ahead of p ran (nothing for a preamble or posNotRun)
		}
		switch {
		case !known:
			return c.lose(fmt.Errorf("the connection could not tell what the failed batch left: %w", err))
		case p == posNotRun:
			// TiDB parses the whole text before it runs any of it: nothing ran, and the sequential path runs the
			// operations one by one, failing (or not) where they would.
			if pre != nil {
				pre.Sent = false
			}
			return genrt.NotApplicableCause(genrt.FallbackServer, err, "mysqlwire: the server refused the batch before running any of it")
		case b.NotInTx(p):
			done(p)
			return c.lose(fmt.Errorf("the transaction was no longer open on the server (it rolled it back on its own), so nothing of the pipeline ran: %w", err))
		case p == b.CommitPos():
			done(p)
			return c.lose(fmt.Errorf("the end of the batch failed, so what it undid or read is unknown: %w", err))
		case p >= 0 && p < len(ops):
			ops[p].Err = err
		}
		done(p)
		return err // the transaction is as the error left it, as on the sequential path
	}
	// A transport, protocol or context error: what ran of the batch is unknown, and the driver may have kept the
	// connection.
	return c.lose(err)
}

// undoGuard ends a batch in a transaction of the caller's that the end stopped because the assertion of operation op
// failed (on a server that cannot prepare ROLLBACK TO SAVEPOINT): it rolls back to op's savepoint, releases the
// batch's, and reads the summary row, all in one round trip. scanErr is the first error of scanning an operation's
// rows.
func (c *conn) undoGuard(ctx context.Context, b *genrt.MySQLBatch, ops []genrt.PipelineOp, op int, scanErr *answerError, done func(int)) error {
	done(-1) // the guard is raised at the end of the batch: the preamble has run
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	rows, err := c.qc.QueryContext(rctx, c.text(b.RecoverySQL(op)), nil)
	if err != nil {
		return c.lose(fmt.Errorf("undoing the operation whose assertion failed: %w", err))
	}
	dest := make([]driver.Value, b.SummaryLen())
	nerr := rows.Next(dest)
	row := make([]any, len(dest))
	for i, v := range dest {
		row[i] = v
	}
	f := -1
	if nerr == nil {
		f, _ = b.Apply(ops, row) // before Close, which may reuse the memory the values point into; the error is op's
	}
	if err := errors.Join(nerr, rows.Close()); err != nil || f != op {
		return c.lose(fmt.Errorf("reading the summary behind the undoing of operation %d: %w", op, cmp.Or(err, errUnexpectedAnswer)))
	}
	if scanErr != nil {
		return scanErr.err // the sequential path stops at the scan first (see send)
	}
	return ops[op].Err
}

// lose ends what is left of the caller's transaction after a batch whose effect on it is unknown: it closes the
// connection (the server rolls the transaction back, and the caller's next statement on it fails rather than run on
// its own) and returns err marked as the loss of the connection.
func (c *conn) lose(err error) error {
	_ = c.Conn.Close()
	return fmt.Errorf("mysqlwire: %w: %w", driver.ErrBadConn, err)
}

// answerError marks a failure to read the answers of a batch, as opposed to one of the batch itself: the scan
// of an operation's rows, or anything that failed once the server had confirmed the COMMIT.
type answerError struct{ err error }

func (e *answerError) Error() string { return e.err.Error() }
func (e *answerError) Unwrap() error { return e.err }

// summaryError marks a failure to read the summary row of a batch in a transaction of the caller's: nothing says
// how far the batch ran, whatever the error says (a server error there names no operation).
type summaryError struct{ err error }

func (e *summaryError) Error() string { return "mysqlwire: reading the summary row: " + e.err.Error() }
func (e *summaryError) Unwrap() error { return e.err }

// delivery is how far the answers of a batch have been read, over its round trips.
type delivery struct {
	sets     int          // the result sets of operations read (genrt.MySQLBatch.ResultSetOps)
	firstErr *answerError // the first scan error: the rest is drained, not scanned
}

// deliver reads the result sets of one round trip of the batch (the rows of the operations that return rows
// from d.sets on, then the summary row) and closes rows. A returned error is a driver error (the batch itself
// failed, or the connection did; d.sets result sets were read before it) or an *answerError: scan errors of an
// operation, returned after the rest has been drained, and what failed behind a confirmed COMMIT. failed is
// the operation whose guard failed, -1 for none. In a transaction of the caller's a failure to read the summary
// row is a driver error: nothing says how far the batch ran.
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
	var firstErr error
	if d.firstErr != nil {
		firstErr = d.firstErr
	}
	if !b.HasSummary() {
		if cerr := rows.Close(); cerr != nil {
			return -1, cerr
		}
		return -1, firstErr
	}
	if len(sets) > first {
		if err := next(); err != nil {
			_ = rows.Close()
			return -1, err
		}
	}
	dest := make([]driver.Value, b.SummaryLen())
	nerr := rows.Next(dest)
	if nerr != nil {
		// A reply that ends without any result set (no columns) never reached the summary: nothing says the
		// end of the batch ran.
		reached := nerr != io.EOF || len(rows.Columns()) > 0
		_ = rows.Close()
		if nerr == io.EOF {
			nerr = fmt.Errorf("mysqlwire: the batch produced no summary row")
		}
		switch {
		case !b.OwnsTx():
			return -1, &summaryError{nerr}
		case reached && !b.UsesPrepare():
			// The summary is selected behind the end of the batch: the server has run that end once it answers,
			// and the end of a batch without a guard is a plain COMMIT.
			return -1, committed(firstErr, nerr)
		}
		// Whether the batch committed (or, behind a failed guard, rolled back) is unknown whatever the code of
		// this failure says.
		return -1, fmt.Errorf("%w: %w", sqlgen.ErrCommitOutcomeUnknown, nerr)
	}
	row := make([]any, len(dest))
	for i, v := range dest {
		row[i] = v
	}
	f, aerr := b.Apply(ops, row) // before Close, which may reuse the memory the values point into
	cerr := rows.Close()
	unread := f < 0 && aerr != nil // the summary cannot be read (with f >= 0, aerr is that operation's failure)
	if !b.OwnsTx() {
		if unread || cerr != nil {
			return -1, &summaryError{cmp.Or(cerr, aerr)}
		}
		return f, firstErr
	}
	// With a guard the end may have been a ROLLBACK, which the summary row tells.
	plainCommit := !b.UsesPrepare()
	passed := f < 0 && aerr == nil // no guard failed: the end was the COMMIT
	switch {
	case cerr != nil && (plainCommit || passed):
		return -1, committed(firstErr, cerr)
	case cerr != nil:
		return -1, cerr
	case unread && plainCommit:
		return -1, committed(firstErr, aerr)
	case unread:
		return -1, aerr
	}
	return f, firstErr // the summary says whether the batch committed (no failed guard)
}

// committed is the error of a failure behind the confirmed COMMIT of a batch: an earlier scan error says more.
func committed(scanErr, err error) error {
	return cmp.Or(scanErr, error(&answerError{err}))
}

// fail leaves the connection clean after a failed batch of a transaction of its own and translates err for the
// runtime.
func (c *conn) fail(ctx context.Context, b *genrt.MySQLBatch, ops []genrt.PipelineOp, err error) error {
	var me *mysql.MySQLError
	if !errors.As(err, &me) {
		// Transport, protocol or context error. The COMMIT may already have been processed, so the outcome
		// is unknown: report it as a commit-time failure (never retried). A failure to read the answers of a
		// batch whose end is known never gets here (see send). The transaction may still be open on a connection
		// the driver kept (a context that ended as the driver was about to send a round trip behind the end of a
		// block, an answer that did not parse): it is rolled back as below.
		c.rollback(ctx, b)
		return &genrt.CommitError{Err: err}
	}
	// A statement failed (the server stopped the batch there). Roll the transaction back and ask which
	// operation it was: the only extra round-trip, and only on this error path.
	p, known := c.rollback(ctx, b)
	if known {
		c.settle(ctx, min(max(p, 0), len(ops))) // the operations ahead of p ran, their PREPAREs with them
	}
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

// rollback leaves no transaction of the failed batch b open on the connection: it rolls it back (recover), or
// closes the connection when that fails (the server rolls back the transaction of a closed session; database/sql
// discards the connection). p and known are recover's; known is false when the connection was closed, or the driver
// had closed it already.
func (c *conn) rollback(ctx context.Context, b *genrt.MySQLBatch) (p int, known bool) {
	if !valid(c.Conn) {
		return 0, false
	}
	if p, known = c.recover(ctx, b); !known {
		_ = c.Conn.Close()
	}
	return p, known
}

// recover runs the batch's recovery (genrt.MySQLBatch.RecoverySQL: for a transaction of its own a ROLLBACK first)
// and reads which operation was running (@sqlgen_p). known is false when that could not be determined (the
// connection is in trouble).
func (c *conn) recover(ctx context.Context, b *genrt.MySQLBatch) (p int, known bool) {
	if !valid(c.Conn) {
		return 0, false
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	// A failed COMMIT, or a failed end of a Try block or of a batch that undoes an assertion, leaves the prepared
	// statement behind; any other failure does not have one, and the DEALLOCATE then fails with error 1243 (TiDB:
	// 8111), which is ignored below.
	rows, err := c.qc.QueryContext(rctx, b.RecoverySQL(-1), nil)
	if err != nil {
		return 0, false
	}
	dest := make([]driver.Value, 1, 2)
	if !b.OwnsTx() {
		dest = dest[:2] // and @sqlgen_b
	}
	nerr := rows.Next(dest)
	cerr := rows.Close()
	var me *mysql.MySQLError
	if cerr != nil && !(errors.As(cerr, &me) && (me.Number == 1243 || me.Number == 8111)) {
		return 0, false
	}
	if nerr != nil {
		return 0, false
	}
	if !b.OwnsTx() && !b.RecoveryRan(dest[1]) {
		return posNotRun, true
	}
	n, ok := summaryInt(dest[0])
	return int(n), ok
}

// posNotRun is the position recover reports for a batch in a transaction of the caller's that the server refused as a
// whole: nothing of it ran.
const posNotRun = math.MinInt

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
