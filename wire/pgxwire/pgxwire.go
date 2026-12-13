// Package pgxwire gives sqlgen's pipelines real single-round-trip execution on PostgreSQL-protocol
// servers (PostgreSQL, CockroachDB, ...) through the pgx driver.
//
// It returns an ordinary *sql.DB. A sqlgen Pipeline, PipelineTx or Pipeline.Flush sends all of its
// statements, and for PipelineTx and standalone flushes also BEGIN and COMMIT, to the server in ONE
// network round-trip (one write). sqlgen's sequential calls run the same way, each in one round trip, a hot
// statement prepared in it (sequential.go). A transaction database/sql begins sends its BEGIN in the write of its
// first statement (tx.go). Everything else (the application's own SQL, COPY, LISTEN, a transaction's COMMIT)
// behaves exactly as with pgx's stdlib driver. See the sqlgen DOCS.md, section 3.4, for when that path is taken and
// how to verify it.
//
//	db, err := pgxwire.OpenDB("postgres://user:pass@host/db")
//	q := mydb.New(db)
//	err = q.PipelineTx(ctx, nil, func(p *mydb.Pipeline) error { ...; return nil })
//
// # Statement typing
//
// A first-seen pipeline must not cost an extra describe round-trip, so statements are sent with
// pgx's QueryExecModeExec semantics: Parse/Bind/Execute, parameters in text format and without
// declared types (the server infers them from context), results in text format decoded here. Where
// sqlgen's rewrite of a statement takes a placeholder out of the context that typed it (a forwarded value,
// the rows of a gated multi-row INSERT), the runtime casts it to the type the server describes for the
// plain statement (DescribeParams: one extra round trip the first time a statement shape is seen, cached
// afterwards). The consequences:
//
//   - pgx's statement cache is not used for sqlgen's statements (only for the sequential calls sequential.go
//     leaves to pgx): a statement is prepared as described next, or parsed by the server each time, which
//     costs server CPU, never a round trip.
//   - A Go value is resolved to a form the server reads correctly whatever type it infers for the
//     placeholder (times keep their own offset, []byte travels as raw binary, maps and structs as JSON,
//     ...) and is otherwise converted by pgx's default type mapping, like QueryExecModeExec. See args.go
//     and the sqlgen DOCS.md, section 3.4, "Argument types on the single-round-trip path".
//   - pgx query tracers do not observe pipeline batches (they run below pgx.Conn); use
//     sqlgen.CacheStats.WirePipelines to confirm the path.
//
// # Prepared statements
//
// A statement that sqlgen's statement cache finds hot (its second use, within WithMaxPreparedStmts) is prepared
// by the driver on the connection that runs it, in the write that runs it: no round trip of its own and no second
// connection, on every path (a pipeline of any kind, a sequential call, a transaction, a stream). The runtime
// says which statements are hot (genrt.PipelineOp.Prepare, genrt.PrepareHint) and how many a connection may
// keep. Only connections whose DefaultQueryExecMode is pgx's default, CacheStatement, prepare anything: any
// other mode is that of a statement-unaware pooler, where a name may not be found on the next transaction's
// server connection. Nor do connections to CockroachDB, which describes a prepared statement with the result types
// it had when it was prepared while it returns the values of the types a later schema change gave its columns,
// without an error (an INT4 widened to BIGINT fails to decode, a REAL turned DOUBLE PRECISION decodes rounded): there
// every statement is sent unnamed, and parsed by the server each time, and a statement of sqlgen's that pgx runs
// (sequential.go) is described each time. The state is per connection (named.go):
//
//   - The first use on a connection sends Close(name), Parse(name) and Describe(name) right before the
//     statement's Bind (so that the statements ahead of it in the batch have run when the server resolves its
//     names); the later ones send Bind alone, so the text is neither sent nor parsed again. The name is "sqlgen_"
//     and a 128-bit hash of the text, and the Close makes the Parse succeed whatever the server holds under it.
//   - A statement is bound by name only once the server confirmed (its ParseComplete was read) that it holds that
//     very text under that name on this connection, so wrong SQL cannot run, a hash collision included.
//   - A connection holds at most the hint's number of statements. To make room the least recently used one that
//     the batch does not use is closed at the head of the batch (ahead of any Parse); when there is no room (every
//     statement held is in use, or as many Closes are pending) the statement is sent unnamed.
//   - When the server no longer holds what the connection believes (26000 after DEALLOCATE ALL or DISCARD ALL) or
//     a schema change altered a result type (0A000 from the plan cache), the connection forgets every name and
//     prepares again on the next use. A batch in a transaction of its own that was rolled back is sent once more;
//     in the caller's transaction the error is the caller's.
//   - sqlgen.CacheStats.InbandPrepares counts the statements the server confirmed.
package pgxwire

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/wire"
)

// OpenDB parses dsn (a URL or key/value connection string, as accepted by pgx.ParseConfig) and returns
// OpenDBConfig's *sql.DB for it.
func OpenDB(dsn string, opts ...Option) (*sql.DB, error) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	return OpenDBConfig(cfg, opts...), nil
}

// OpenDBConfig returns a *sql.DB over Connector(cfg, opts...) whose connections run sqlgen pipelines in a single
// round-trip. It keeps DefaultMaxIdleConns idle connections (database/sql keeps 2): each connection the pool closes
// and opens again costs the turns of connecting (3 on PostgreSQL 18) and of describing its statements again.
// SetMaxIdleConns overrides it; SetMaxOpenConns below it lowers it too.
func OpenDBConfig(cfg *pgx.ConnConfig, opts ...Option) *sql.DB {
	db := sql.OpenDB(Connector(cfg, opts...))
	db.SetMaxIdleConns(DefaultMaxIdleConns())
	return db
}

// DefaultMaxIdleConns is the number of idle connections OpenDB and OpenDBConfig keep: max(4, GOMAXPROCS), a default
// that grows with the machine; callers waiting on the database are not bounded by it (SetMaxIdleConns).
func DefaultMaxIdleConns() int { return max(4, runtime.GOMAXPROCS(0)) }

// Option configures Connector, OpenDB and OpenDBConfig.
type Option func(*options)

type options struct {
	stdlib        []stdlib.OptionOpenDB
	pingAfterIdle time.Duration
}

// WithPingAfterIdle pings (one round trip) a pooled connection last handed out (or made) more than d ago as
// database/sql hands it out again, on top of the check that costs none (liveness.go): 0 pings on every reuse. The default is
// DefaultPingAfterIdle. d must not be negative.
func WithPingAfterIdle(d time.Duration) Option {
	if d < 0 {
		panic(fmt.Sprintf("pgxwire.WithPingAfterIdle(%v): a negative duration", d))
	}
	return func(o *options) { o.pingAfterIdle = d }
}

// WithStdlib passes opts to pgx's stdlib connector (stdlib.GetConnector), for example stdlib.OptionAfterConnect.
// stdlib's own ping is off (see WithPingAfterIdle); a stdlib.OptionShouldPing among opts turns it back on, on top.
func WithStdlib(opts ...stdlib.OptionOpenDB) Option {
	return func(o *options) { o.stdlib = append(o.stdlib, opts...) }
}

// noStdlibPing turns off pgx stdlib's ping of a reused connection: ResetSession checks it instead (liveness.go).
var noStdlibPing = stdlib.OptionShouldPing(func(context.Context, stdlib.ShouldPingParams) bool { return false })

// Connector returns a driver.Connector for sql.OpenDB. cfg is copied. The connections implement
// wire.Pipeliner and wire.TxPipeliner and are already wrapped with sqlgen.WrapConnector
// so that user-managed transactions (q.WithTx(tx).Pipeline(ctx)) also flush in one round-trip.
//
// The connections count their network turns (genrt.TurnCounter) for sqlgen's observer (sqlgen.WithObserver):
// cfg's DialFunc (or a net.Dialer, when it has none) is wrapped to count them. A DialFunc's net.Conn that wraps
// another should hand it out through a NetConn method, as *tls.Conn does: the check of a reused connection looks
// at its socket (liveness.go).
func Connector(cfg *pgx.ConnConfig, opts ...Option) driver.Connector {
	o := options{pingAfterIdle: DefaultPingAfterIdle}
	for _, opt := range opts {
		opt(&o)
	}
	counted := cfg.Copy()
	counted.DialFunc = countingDial(cfg.DialFunc)
	base := stdlib.GetConnector(*counted, append([]stdlib.OptionOpenDB{noStdlibPing}, o.stdlib...)...)
	return sqlgen.WrapConnector(&connector{base: base, names: &typeNames{}, pingAfterIdle: o.pingAfterIdle})
}

type connector struct {
	base          driver.Connector
	names         *typeNames    // shared by the connections: user-defined type OIDs are per database
	pingAfterIdle time.Duration // WithPingAfterIdle
}

// turnCounterKey carries, in the context of a connect, the TurnCounter of the connection being made to its dial.
type turnCounterKey struct{}

// countingDial is dial (a net.Dialer's DialContext when nil) with the network connection counting its turns into
// the TurnCounter of the connect, if any.
func countingDial(dial pgconn.DialFunc) pgconn.DialFunc {
	if dial == nil {
		var d net.Dialer
		dial = d.DialContext
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		nc, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		if t, ok := ctx.Value(turnCounterKey{}).(*genrt.TurnCounter); ok {
			return t.Conn(nc), nil
		}
		return nc, nil
	}
}

// Driver declares that the connections prepare hot statements in-band (named.go): the statement cache marks
// them for the driver instead of preparing them on the pool.
func (c *connector) Driver() driver.Driver { return genrt.MarkInbandPreparer(c.base.Driver()) }

func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	turns := genrt.NewTurnCounter(ctx)
	dc, err := c.base.Connect(context.WithValue(ctx, turnCounterKey{}, turns))
	if err != nil {
		return nil, err
	}
	sc, ok := dc.(*stdlib.Conn)
	if !ok {
		_ = dc.Close()
		return nil, fmt.Errorf("pgxwire: unexpected connection type %T", dc)
	}
	cn := &conn{Conn: sc, names: c.names, turns: turns, pingAfterIdle: c.pingAfterIdle, handedOut: time.Now(),
		socket: socketOf(sc.Conn().PgConn().Conn())}
	if sc.Conn().Config().DefaultQueryExecMode == pgx.QueryExecModeCacheStatement {
		// The only mode in which pgx itself names statements. The others are, per pgx, those of a
		// statement-unaware proxy (a transaction-mode pooler), where a named statement may not be found on the
		// next transaction's server connection: nothing is prepared there. CockroachDB runs sqlgen's statements
		// in-band but prepares none (named.go), nor lets pgx's statement cache prepare them (pgxArgs).
		cn.named = newNamedStmts(cn.isCockroach())
	}
	return cn, nil
}

// conn is a pgx stdlib connection that can also run pipelines. A transaction's BEGIN rides with its first statement
// (tx.go); everything else (prepare, query, exec, validity) is pgx's stdlib driver's, the statements of sqlgen's run
// in-band (sequential.go), and ResetSession checks the connection first (liveness.go).
type conn struct {
	*stdlib.Conn
	tx    txState              // the transaction database/sql began, if any (tx.go)
	conv  map[uint32]converter // result decoders by type OID, built lazily (a conn is used by one goroutine at a time)
	names *typeNames           // the connector's, see DescribeParams
	named *namedStmts          // the statements prepared on this connection; nil when nothing is (Connect)
	turns *genrt.TurnCounter   // counts the connection's network turns (wire.TurnCounting)
	// socket, handedOut and pingAfterIdle serve the check of a reused connection (liveness.go).
	socket        syscall.RawConn // under the net.Conn, nil when hidden
	handedOut     time.Time       // when the connection was made, or last handed out by database/sql
	pingAfterIdle time.Duration
	// refs, results and build are the room a batch's bookkeeping takes, kept (empty) for the next one.
	refs    []stmtRef
	results []*pgconn.Result
	build   batchBuilder
	// args, argVals and settings serve the statements sqlgen runs one at a time (sequential.go).
	args     pgx.ExtendedQueryBuilder
	argVals  []any
	settings resultSettings
}

const (
	// maxKeptStmts bounds the room a connection keeps between batches (statements, and the arguments of those).
	maxKeptStmts = 64
	// maxKeptArgs bounds the room a connection keeps for the arguments of a statement run on its own.
	maxKeptArgs = 16 * maxKeptStmts
	// maxKeptArgBytes bounds the encoded arguments a connection keeps after a statement run on its own.
	maxKeptArgBytes = 64 << 10
)

var (
	_ wire.Pipeliner         = (*conn)(nil)
	_ wire.PreamblePipeliner = (*conn)(nil)
	_ wire.TxPipeliner       = (*conn)(nil)
	_ wire.ParamDescriber    = (*conn)(nil)
	_ wire.TryPipeliner      = (*conn)(nil)
	_ wire.TurnCounting      = (*conn)(nil)
)

// TurnCounter returns the counter of the connection's network turns (wire.TurnCounting).
func (c *conn) TurnCounter() *genrt.TurnCounter { return c.turns }

// ExecPipeline sends ops in one round-trip. Inside a transaction the caller began (a user-managed
// *sql.Tx) the ops simply run there and the caller owns commit and rollback; a failed assertion or Abort
// leaves that transaction usable (each guarded operation runs after a SAVEPOINT, and the failure rolls
// back to it), a database error of one of the operations aborts it like PostgreSQL does. On an idle connection the
// batch is wrapped in BEGIN ... COMMIT, exactly like ExecTxPipeline with default options: atomicity
// then does not depend on the engine's handling of implicit transactions (CockroachDB, for one, rejects
// the transaction-local set_config the condition recording relies on outside an explicit transaction).
func (c *conn) ExecPipeline(ctx context.Context, ops []genrt.PipelineOp) error {
	return c.exec(ctx, false, nil, nil, ops)
}

// ExecPipelineAfter is ExecPipeline with the savepoint statements of pre in front of the batch
// (wire.PreamblePipeliner). The connection must be in a transaction.
func (c *conn) ExecPipelineAfter(ctx context.Context, pre *genrt.Preamble, ops []genrt.PipelineOp) error {
	return c.exec(ctx, false, nil, pre, ops)
}

// ExecTxPipeline sends BEGIN, ops and COMMIT in one round-trip.
func (c *conn) ExecTxPipeline(ctx context.Context, txOpts *sql.TxOptions, ops []genrt.PipelineOp) error {
	return c.exec(ctx, true, txOpts, nil, ops)
}

type stmtRole uint8

const (
	roleBegin stmtRole = iota
	roleOp
	roleCond      // reads back the condition recorded by roleOp's statement
	roleExtraCond // reads back op.ExtraConds[extra]
	roleCommit
	roleSavepoint     // SAVEPOINT before a guarded operation of a user-managed transaction
	roleRelease       // RELEASE of the first savepoint (and with it every later one)
	roleCheck         // op.CheckSQL: fails when a forwarded value of the operation is unresolved
	rolePlain         // a statement of the driver's own with nothing to read
	rolePreamble      // a statement of the runtime's preamble
	roleSettings      // checkSettings ahead of the statements; savepoint is set in a transaction the caller began
	roleSettingsAfter // checkSettings behind the statements
	roleRaise         // genrt.TryStepVerdict, genrt.TryStepSkip (step): raises an error on purpose
	roleSync          // the end of a segment of a batch with Try blocks (genrt.TryStepSync)
)

type stmtRef struct {
	role  stmtRole
	op    *genrt.PipelineOp
	extra int // index into op.ExtraConds for roleExtraCond
	// rawArgs are the 1-based numbers of the []byte arguments of a roleOp statement, which travel as raw
	// binary parameters (see args.go).
	rawArgs []int
	// savepoint is, for a roleOp or roleCheck, the savepoint taken right before it (a guarded operation inside a
	// user-managed transaction), and for roleSettings the savepoint around it; release is what the recovery
	// from its guard error releases (savepoints.guard).
	savepoint, release string
	step               *genrt.TryStep // of a roleRaise
	// undo is, in a batch with Try blocks, the savepoint whose rollback undoes a failure of the statement in a
	// transaction the caller began (genrt.WireTry.Undo, genrt.TryStep.Undo); release is then the earliest savepoint of
	// the batch.
	undo string
}

func (c *conn) exec(ctx context.Context, tx bool, txOpts *sql.TxOptions, pre *genrt.Preamble, ops []genrt.PipelineOp) error {
	for i := range ops {
		if mentionsSetting(ops[i].SQL) { // a batch that returns no rows runs it: sequential calls must check again
			c.unseen()
			break
		}
	}
	pc := c.Conn.Conn()
	if pc.IsClosed() {
		return driver.ErrBadConn
	}
	pg := pc.PgConn()
	// riding is the BEGIN of the caller's transaction, still to be sent: it goes at the head of the batch (tx.go).
	riding, err := c.pendingBegin()
	if err != nil {
		return err
	}
	switch status := c.txStatus(); {
	case !tx && status == 'I':
		tx = true
	case tx && status != 'I':
		// The batch's BEGIN would fail or be ignored, and its COMMIT end a transaction it did not begin.
		return fmt.Errorf("pgxwire: ExecTxPipeline on a connection already in a transaction (status %q)", status)
	}
	// A transaction the caller began. A failed assertion or Abort must leave it usable, as on the
	// sequential path, but the server aborts the whole transaction when the guard raises: each guarded
	// operation therefore runs after a SAVEPOINT (in the same batch, no extra round-trip), and a guard
	// failure rolls back to it (one extra round-trip, on that error path only).
	userTx := !tx
	var ahead []string
	if pre != nil {
		if tx {
			return errors.New("pgxwire: the connection is in no transaction to set a savepoint in")
		}
		ahead = pre.SQL
	}

	tries := hasTry(ops)
	// The COMMIT of a transaction of the batch's own goes in a segment of its own, behind a Sync: when a statement
	// fails, the server skips to that Sync and the COMMIT of the aborted transaction rolls it back (its tag says
	// ROLLBACK), in the same round trip. Behind a single Sync it would be skipped too, leaving the transaction for
	// a ROLLBACK of its own. CockroachDB keeps that single Sync: it answers a Sync by sending what it holds, after
	// which it can no longer run the transaction again by itself when the COMMIT meets a serialization failure, as
	// it does for a batch it has sent nothing of. A batch with Try blocks has sent its first segments already.
	splitCommit := tx && (tries || !c.isCockroach())
	var (
		b   = c.build
		eqb pgx.ExtendedQueryBuilder
		// BEGIN and COMMIT or a savepoint around, two checkSettings, two Syncs
		refs     = slices.Grow(c.refs, len(ops)+len(ahead)+6)
		sp       savepoints
		commitAt = -1
	)
	b.tries, b.named, b.stmts = tries, c.named, slices.Grow(b.stmts, cap(refs))
	c.named.begin()
	c.build, c.refs = batchBuilder{}, nil
	defer func() {
		c.build = b.recycle()
		if cap(refs) <= maxKeptStmts {
			clear(refs) // nothing of the operations is kept alive
			c.refs = refs[:0]
		}
	}()
	check, checkAfter, err := settingsChecks(pg.ParameterStatus("DateStyle"), userTx, ops)
	if err != nil {
		return err
	}
	add := func(sql string, ref stmtRef) {
		b.exec(sql, nil, nil)
		refs = append(refs, ref)
	}
	begin := riding // the BEGIN of the batch's own transaction, or the caller's that rides with it
	if tx {
		if begin, err = beginSQL(txOpts); err != nil {
			return err
		}
	}
	if begin != "" {
		add(begin, stmtRef{role: roleBegin})
	}
	preambleAt := len(refs)
	for _, s := range ahead { // before any savepoint of the driver's own: rolling back to one must keep these
		add(s, stmtRef{role: rolePreamble})
	}
	switch {
	case check == 0 && tx:
		add(checkSettings, stmtRef{role: roleSettings})
	case check == 0: // in the caller's transaction, the check's failure must leave it usable
		add("SAVEPOINT "+settingsSavepoint, stmtRef{role: rolePlain})
		add(checkSettings, stmtRef{role: roleSettings, savepoint: settingsSavepoint, release: settingsSavepoint})
		add("RELEASE SAVEPOINT "+settingsSavepoint, stmtRef{role: rolePlain})
	case check > 0 && userTx:
		// In a transaction the caller began, declining must undo the statements that run ahead of the check
		// too: the savepoint is taken before them. With Try blocks it stays until the batch ends: releasing it
		// at the check would release the savepoints of a block open there.
		add("SAVEPOINT "+settingsSavepoint, stmtRef{role: rolePlain})
		if tries {
			sp.first = settingsSavepoint
		}
	}
	for i := range ops {
		op := &ops[i]
		if op.Try != nil {
			for j := range op.Try.Before {
				b.step(&op.Try.Before[j], &refs, &sp)
			}
		}
		if sp.blocks && setsTransactionMode(op.SQL) {
			// The blocks' statements run ahead of it where the sequential path may run none (a block that queued
			// nothing, one in an If arm not taken), and the server refuses it behind a statement.
			return genrt.NotApplicable(genrt.FallbackTry, "a statement that sets a mode of the transaction behind a Try block")
		}
		// Declared parameter types stay empty: the server infers them, so the batch needs no describe
		// round-trip, even for a statement text pgx has never seen (the runtime asked DescribeParams
		// beforehand for the few statements it casts). The arguments are first resolved to
		// forms that are read correctly whatever type the server infers (see args.go).
		args, raws, err := resolveArgs(pc.TypeMap(), op.Args)
		if err == nil {
			err = eqb.Build(pc.TypeMap(), nil, args)
		}
		if err != nil {
			// An invalid argument, whatever the cause says (a driver.Valuer's own error): nothing was sent, so the
			// runtime must not take it for the database's and run the transaction again.
			return fmt.Errorf("pgxwire: %s: %w: %w (the single-round-trip path sends arguments without declared types: convert the value yourself or give its placeholder an explicit cast in the SQL, for example $N::text; see DOCS.md section 3.4)", opName(op), genrt.ErrInvalidArgument, err)
		}
		switch {
		case i != check || i == 0:
		case userTx: // its failure must leave the caller's transaction usable
			add(checkSettings, stmtRef{role: roleSettings, savepoint: settingsSavepoint, release: settingsSavepoint})
			if !tries {
				add("RELEASE SAVEPOINT "+settingsSavepoint, stmtRef{role: rolePlain})
			}
		default:
			add(checkSettings, stmtRef{role: roleSettings})
		}
		ref := stmtRef{role: roleOp, op: op}
		if op.Try != nil && op.Try.Undo != "" {
			ref.undo, ref.release = op.Try.Undo, cmp.Or(sp.first, op.Try.Undo)
		}
		if userTx && raisesGuard(op) {
			ref.savepoint = savepointName(i)
			ref.release = sp.guard(ref.savepoint)
			add("SAVEPOINT "+ref.savepoint, stmtRef{role: roleSavepoint})
		}
		if op.CheckSQL != "" {
			// Fails before the operation runs when one of its forwarded values is unresolved.
			add(op.CheckSQL, stmtRef{role: roleCheck, op: op, savepoint: ref.savepoint, release: ref.release, undo: ref.undo})
		}
		for _, r := range raws {
			eqb.ParamFormats[r.idx] = pgx.BinaryFormatCode
			eqb.ParamValues[r.idx] = r.val
			ref.rawArgs = append(ref.rawArgs, r.idx+1)
		}
		op.Named = b.execOp(op.SQL, eqb.ParamValues, eqb.ParamFormats, op.Prepare)
		refs = append(refs, ref)
		if op.Decorators.ProduceCond != nil {
			// The condition was recorded server-side by set_config('sqlgen.c<ID>', ..., true). Read it back
			// inside the same batch: later operations are gated on it by the server, and the Go side needs
			// the value to resolve IfResult.Taken(0) and the skipped futures.
			add(condSQL(op.Decorators.CondID), stmtRef{role: roleCond, op: op})
			for j := range op.ExtraConds {
				add(condSQL(op.ExtraConds[j].CondID), stmtRef{role: roleExtraCond, op: op, extra: j})
			}
		}
	}
	if last := &ops[len(ops)-1]; last.Try != nil {
		for j := range last.Try.After {
			b.step(&last.Try.After[j], &refs, &sp)
		}
	}
	if checkAfter {
		add(checkSettings, stmtRef{role: roleSettingsAfter})
	}
	if sp.first != "" {
		// releasing the first savepoint releases every later one: no subtransaction outlives the batch
		add("RELEASE SAVEPOINT "+sp.first, stmtRef{role: roleRelease})
	}
	if splitCommit {
		b.step(&genrt.TryStep{Kind: genrt.TryStepSync}, &refs, &sp)
	}
	if tx {
		commitAt = len(refs)
		add("COMMIT", stmtRef{role: roleCommit})
	}

	results := slices.Grow(c.results, len(refs)+1)
	c.results = nil
	defer func() {
		if cap(results) <= maxKeptStmts {
			clear(results)
			c.results = results[:0]
		}
	}()
	if pre != nil {
		pre.Sent = true
	}
	b.step(&genrt.TryStep{Kind: genrt.TryStepSync}, &refs, &sp) // the end of the last segment
	results, failed, err := b.send(ctx, pg, refs, results)
	if !tx {
		c.beginSent(riding, len(results) > 0 && results[0] == nil, err) // refs[0] is the BEGIN that rode, if one did
	}
	if pre != nil {
		// a statement of the preamble ran when its result is nil (readResult): not one that failed or was skipped
		for at := preambleAt + pre.Done; pre.Done < len(ahead) && at < len(results) && results[at] == nil; at++ {
			pre.Done++
		}
		pre.Sent = pre.Done > 0 || err == nil || !pgconn.SafeToRetry(err)
	}
	if err == nil && len(results) != len(refs) {
		err = fmt.Errorf("pgxwire: server answered %d of %d statements", len(results), len(refs))
	}
	if commitAt >= 0 && commitAt < len(results) {
		switch res := results[commitAt]; {
		case res == nil && err != nil:
			// The server answered the COMMIT: the writes are durable, and what failed came behind that answer
			// (a backend terminated before ReadyForQuery, the connection lost there), or, in a batch with Try
			// blocks, a statement that was to raise a verdict or skip an Else on purpose failed in another way,
			// which the server recovered from as from that error. The outcome is known and the transaction never
			// runs again, whatever the code of this failure says. (A COMMIT of a transaction no longer open counts
			// as skipped: send.)
			return fmt.Errorf("%w: %w", sqlgen.ErrCommittedResultUnreadable, err)
		case res != nil && res.Err != nil:
			// The answer to the COMMIT did not confirm it, and says more than whatever failed behind it.
			err, failed = res.Err, commitAt
		}
	}
	if err != nil {
		return c.fail(ctx, pg, tx, refs, failed, err)
	}
	if err := c.deliver(ctx, refs, results); err != nil {
		if tx {
			// Every statement answered, the COMMIT included: the writes are durable, only reading a result
			// into Go failed. Not a commit-time failure (the outcome is known), never retried.
			return fmt.Errorf("%w: %w", sqlgen.ErrCommittedResultUnreadable, err)
		}
		return err // a user-managed transaction: still open, the caller decides
	}
	return nil
}

// raisesGuard reports whether a statement of op fails with a guard error when its assertion, Abort or forwarded
// value fails: unless a Try block catches that (genrt.WireTry).
func raisesGuard(op *genrt.PipelineOp) bool {
	if op.Try != nil && op.Try.Caught {
		return false
	}
	return op.Decorators.AssertRows >= 0 || op.Decorators.IsAbort || op.CheckSQL != ""
}

// readResult takes the answer to refs[i] off rr. The result is nil for a statement of which only success or
// failure matters: reading it would only allocate.
func readResult(rr *pgconn.ResultReader, refs []stmtRef, i int) (*pgconn.Result, error) {
	if i < len(refs) {
		switch refs[i].role {
		case roleOp, roleCond, roleExtraCond:
		default:
			tag, err := rr.Close()
			if err == nil && refs[i].role == roleCommit {
				err = commitTagError(tag)
			}
			if err != nil {
				return &pgconn.Result{Err: err}, err
			}
			return nil, nil
		}
	}
	res := collect(rr)
	return res, res.Err
}

// commitTagError is nil when tag, the server's answer to a COMMIT, says that it committed. A COMMIT of a failed
// transaction rolls it back and reports that in the tag alone.
func commitTagError(tag pgconn.CommandTag) error {
	switch s := tag.String(); s {
	case "COMMIT":
		return nil
	case "ROLLBACK":
		return pgx.ErrTxCommitRollback // as pgx's own Commit reports it
	default:
		return fmt.Errorf("pgxwire: the server answered the COMMIT with %q", s)
	}
}

// collect is rr.Read with one buffer for the values of a row where pgconn allocates each of them.
func collect(rr *pgconn.ResultReader) *pgconn.Result {
	res := &pgconn.Result{}
	for rr.NextRow() {
		if res.FieldDescriptions == nil {
			res.FieldDescriptions = slices.Clone(rr.FieldDescriptions())
		}
		values := rr.Values()
		size := 0
		for _, v := range values {
			size += len(v)
		}
		row, buf := make([][]byte, len(values)), make([]byte, size)
		for i, v := range values {
			if v != nil { // NULL stays nil, an empty value does not
				n := copy(buf, v)
				row[i], buf = buf[:n:n], buf[n:]
			}
		}
		res.Rows = append(res.Rows, row)
	}
	res.CommandTag, res.Err = rr.Close()
	return res
}

// fail leaves the connection clean after a batch failed with err at refs[failed] (len(refs) or more: past its
// statements) and translates err for the runtime.
func (c *conn) fail(ctx context.Context, pg *pgconn.PgConn, tx bool, refs []stmtRef, failed int, err error) error {
	var pgErr *pgconn.PgError
	isServerErr := errors.As(err, &pgErr)

	if tx && !pg.IsClosed() && pg.TxStatus() != 'I' {
		// A statement failed after BEGIN in a batch with one Sync (CockroachDB's, see exec): the server skipped the
		// rest of it, its COMMIT included. Elsewhere the COMMIT in a segment of its own has ended the transaction
		// already; should a server keep it all the same, it is rolled back here too. An extra round trip, on
		// these error paths only.
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		if _, rerr := pg.Exec(rctx, "ROLLBACK").ReadAll(); rerr != nil {
			_ = pg.Close(rctx) // database/sql discards it at the next checkout (ResetSession -> ErrBadConn)
		}
		cancel()
	}

	switch {
	case !isServerErr:
		// Transport, protocol or context error. In a transaction the COMMIT may already have been
		// processed, so the outcome is unknown: report it as a commit-time failure (never retried).
		if tx && !pgconn.SafeToRetry(err) { // nothing sent: nothing can have been committed
			return &genrt.CommitError{Err: err}
		}
		return err
	case failed >= len(refs):
		return err
	case !tx && refs[failed].undo != "" && pg.TxStatus() == 'E':
		// In a body: the blocks around it are rolled back, as on the sequential path, which leaves the
		// transaction usable. Not when the server recovered and went on (a raise that failed where it was to
		// raise, DOCS "Known divergences"): the blocks are gone then, and the transaction is usable.
		c.rollbackToSavepoint(ctx, pg, refs[failed].undo, refs[failed].release)
	}
	switch ref := refs[failed]; ref.role {
	case roleCheck:
		terr := genrt.TranslateWireError(ref.op, err)
		if ref.savepoint != "" && isGuardError(ref.op, terr) {
			c.rollbackToSavepoint(ctx, pg, ref.savepoint, ref.release)
		}
		return terr
	case roleOp:
		terr := genrt.TranslateWireError(ref.op, err)
		if ref.savepoint != "" && isGuardError(ref.op, terr) {
			c.rollbackToSavepoint(ctx, pg, ref.savepoint, ref.release)
		}
		if herr := withRawArgHint(terr, ref.rawArgs); herr != terr {
			ref.op.Err = herr
			return herr
		}
		return terr
	case roleCommit:
		return &genrt.CommitError{Err: err}
	case roleSettings:
		if pgErr.Code != settingsFailed {
			return err
		}
		if ref.savepoint != "" {
			c.rollbackToSavepoint(ctx, pg, ref.savepoint, ref.savepoint)
		}
		return genrt.NotApplicable(genrt.FallbackSession, "%s", settingsNeeded)
	case roleSettingsAfter:
		if pgErr.Code != settingsFailed {
			return err
		}
		return errSettingsChanged // not wrapping err: its SQLSTATE says nothing about the caller's data
	default:
		return err
	}
}

// deliver hands the answers of a successful batch to the operations.
func (c *conn) deliver(ctx context.Context, refs []stmtRef, results []*pgconn.Result) error {
	for i, ref := range refs {
		res := results[i]
		if res == skipped { // the operation did not run, which the runtime knows from the others
			continue
		}
		switch ref.role {
		case roleCond:
			ref.op.CondVal, ref.op.CondSet = condValue(res)
		case roleExtraCond:
			ec := &ref.op.ExtraConds[ref.extra]
			ec.Val, ec.Set = condValue(res)
		case roleOp:
			if err := c.deliverOp(ctx, ref.op, res); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *conn) deliverOp(ctx context.Context, op *genrt.PipelineOp, res *pgconn.Result) error {
	switch op.WireResult() {
	case genrt.WireResultCommandTag:
		op.RowCount = res.CommandTag.RowsAffected()
	case genrt.WireResultGuarded:
		op.RowCount = 0
		if len(res.Rows) > 0 && len(res.Rows[0]) > 0 {
			n, err := strconv.ParseInt(string(res.Rows[0][0]), 10, 64)
			if err != nil {
				return fmt.Errorf("pgxwire: %s: affected-row count %q: %w", opName(op), res.Rows[0][0], err)
			}
			op.RowCount = n
		}
	case genrt.WireResultRows:
		sqlRows, err := wire.RowsFromDriverRows(ctx, c.driverRows(res))
		if err != nil {
			return err
		}
		op.RowCount, err = op.ScanWireRows(sqlRows)
		_ = sqlRows.Close()
		if err != nil {
			return err
		}
	case genrt.WireResultDiscard:
	}
	return nil
}

func savepointName(opIndex int) string { return "sqlgen_sp" + strconv.Itoa(opIndex) }

// isGuardError reports whether err is the assertion / abort error TranslateWireError made of the
// guard's own failure on op (as opposed to a database error of the caller's statement).
func isGuardError(op *genrt.PipelineOp, err error) bool {
	switch err.(type) {
	case *sqlgen.AssertionError, *sqlgen.ArgError:
		return true
	}
	return op.Decorators.IsAbort && op.AbortErr != nil && err == op.AbortErr
}

// rollbackToSavepoint revives the user-managed transaction a guard failure aborted: it returns to the
// state right before the failing operation (the work of the operations before it stays) and releases release,
// the earliest savepoint the batch set that is still there, and with it every later one. When this fails (a
// connection error, or an engine that needs a full restart) the transaction stays aborted and the caller's own
// rollback handles it; the original error is returned either way.
func (c *conn) rollbackToSavepoint(ctx context.Context, pg *pgconn.PgConn, savepoint, release string) {
	if pg.IsClosed() || pg.TxStatus() == 'I' {
		return
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_, _ = pg.Exec(rctx, "ROLLBACK TO SAVEPOINT "+savepoint+"; RELEASE SAVEPOINT "+release).ReadAll()
}

// settingsChecks places checkSettings in a batch (settings.go): ahead of ops[check] (-1: nowhere, nothing
// returns rows) and, when after is set, behind the last operation. It declines, before anything is sent,
// the batches whose results are known not to be read exactly and those it cannot check.
func settingsChecks(dateStyle string, userTx bool, ops []genrt.PipelineOp) (check int, after bool, err error) {
	last := -1 // the last statement that returns rows
	for i := range ops {
		if ops[i].WireResult() == genrt.WireResultRows {
			last = i
		}
	}
	if last < 0 {
		return -1, false, nil
	}
	if !isoDateStyle(dateStyle) {
		return 0, false, genrt.NotApplicable(genrt.FallbackSession, "DateStyle is %q: %s", dateStyle, settingsNeeded)
	}
	setTransaction := false
	for i := range ops {
		sql := ops[i].SQL
		if mentionsSetting(sql) {
			return 0, false, genrt.NotApplicable(genrt.FallbackSession, "a statement of the batch names a session setting its results are read under")
		}
		if i == check && ops[i].WireResult() == genrt.WireResultCommandTag && ops[i].CheckSQL == "" && precedesQueries(sql) {
			check++
			setTransaction = setTransaction || setsTransactionMode(sql)
		}
	}
	if userTx && setTransaction {
		// checkSettings could only go behind it, with no savepoint before it (it cannot run in one): were the
		// check to fail, the statement could not run again after that query
		return 0, false, genrt.NotApplicable(genrt.FallbackStatement, "SET TRANSACTION ahead of statements that return rows, in a transaction the caller began")
	}
	return check, last > check, nil
}

func condSQL(id int) string {
	return "SELECT current_setting('sqlgen.c" + strconv.Itoa(id) + "', true)"
}

// condValue reads the answer of condSQL: set is false when the condition was never recorded (the
// operation was gated off, so the setting is NULL or empty).
func condValue(res *pgconn.Result) (val, set bool) {
	if len(res.Rows) != 1 || len(res.Rows[0]) != 1 {
		return false, false
	}
	switch string(res.Rows[0][0]) {
	case "true":
		return true, true
	case "false":
		return false, true
	}
	return false, false
}

func opName(op *genrt.PipelineOp) string {
	if op.Desc != nil && op.Desc.Name != "" {
		return op.Desc.QualifiedName()
	}
	return "pipeline statement"
}

// beginSQL renders the BEGIN for txOpts with the same isolation mapping as pgx's stdlib driver.
func beginSQL(o *sql.TxOptions) (string, error) {
	if o == nil {
		return "BEGIN", nil
	}
	var sb strings.Builder
	sb.WriteString("BEGIN")
	switch o.Isolation {
	case sql.LevelDefault:
	case sql.LevelReadUncommitted:
		sb.WriteString(" ISOLATION LEVEL READ UNCOMMITTED")
	case sql.LevelReadCommitted:
		sb.WriteString(" ISOLATION LEVEL READ COMMITTED")
	case sql.LevelRepeatableRead, sql.LevelSnapshot:
		sb.WriteString(" ISOLATION LEVEL REPEATABLE READ")
	case sql.LevelSerializable:
		sb.WriteString(" ISOLATION LEVEL SERIALIZABLE")
	default:
		return "", fmt.Errorf("unsupported isolation: %v", o.Isolation)
	}
	if o.ReadOnly {
		sb.WriteString(" READ ONLY")
	}
	return sb.String(), nil
}
