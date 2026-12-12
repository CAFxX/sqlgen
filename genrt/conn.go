package genrt

// The seam to wire drivers: the capabilities a driver connection may have, the connection wrapper that forwards
// them through database/sql (WrapConnector), the context value that carries a batch to it, and what an
// operation of the batch returns.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"sync/atomic"
)

// wirePipeliner and wireTxPipeliner are the method sets of the wire.Pipeliner and wire.TxPipeliner
// contracts (package wire documents them); the runtime finds a driver connection's
// implementation by structural type assertion, so it does not import that package.
type wirePipeliner interface {
	ExecPipeline(ctx context.Context, ops []PipelineOp) error
}

type wireTxPipeliner interface {
	ExecTxPipeline(ctx context.Context, txOpts *sql.TxOptions, ops []PipelineOp) error
}

// CommitError is how a wire driver reports that a batch carrying its own COMMIT failed at it, or in a way
// after which the COMMIT may have reached the server (a transport or context error once the batch was sent).
// It unwraps to the driver error. The runtime never returns it: the caller gets the driver error, marked with
// ErrCommitOutcomeUnknown unless that error proves that nothing was committed (commitFailure).
type CommitError struct{ Err error }

func (e *CommitError) Error() string { return e.Err.Error() }
func (e *CommitError) Unwrap() error { return e.Err }

// ErrCommittedResultUnreadable is wrapped (with errors.Is) by the error of a single-round-trip pipeline
// whose own transaction COMMITTED, as the server confirmed, while reading its answers failed: the result of an
// operation could not be read into Go (a scan or decoding error: the batch's answers are read once it is
// complete), or the connection or the server failed behind the confirmation. Everything the pipeline wrote is
// durable and its futures have no results; the error also wraps the failure, it does not match
// ErrCommitOutcomeUnknown (the outcome is known) and it is never retried, whatever code the failure carries. The
// sequential path reads each result before its COMMIT, so a result that cannot be read there rolls the
// transaction back (DOCS, Known divergences).
var ErrCommittedResultUnreadable = errors.New("sqlgen: the pipeline's transaction committed, but reading its results failed")

// ErrWireNotApplicable is returned by a wire.Pipeliner or wire.TxPipeliner BEFORE it sent anything to the
// server, to say that it cannot run this particular batch in one round-trip (a batch larger than the
// server's packet limit, an argument it cannot represent, a transaction option it has no equivalent for,
// a server that failed the capability probe, ...). The runtime then runs the pipeline on the sequential
// path, counts it in CacheStats.SequentialPipelines (by reason, in CacheStats.FallbackReasons), and the
// results are identical; on a Queries made with WireRequired the flush returns an error wrapping it
// instead. A driver builds the error with NotApplicable, which names the reason. Nothing may have been
// executed when it is returned; any other error means the batch was (at least partly) sent.
var ErrWireNotApplicable = errors.New("sqlgen: pipeline not applicable to the single-round-trip path")

// WireFlavor selects how the statements of a pipeline are rendered for a wire pipeliner.
type WireFlavor uint8

const (
	// WireFlavorPostgres (the default for a pipeliner that does not implement wire.Flavored): one statement
	// per operation, built on WITH _sqlgen_op CTEs and transaction-local set_config conditions, with
	// numbered placeholders. The runtime renders the SQL (renderPipelineBatch) into PipelineOp.SQL before
	// it calls the pipeliner.
	WireFlavorPostgres WireFlavor = iota
	// WireFlavorMySQL: a statement SEQUENCE per operation built on session user variables (@sqlgen_*),
	// ROW_COUNT() / FOUND_ROWS() and conditional COMMIT / ROLLBACK, with the arguments inlined as
	// literals. Rendering needs per-connection knowledge (the time zone and character set of the
	// literals, whether a transaction is open), so the runtime does NOT pre-render: the pipeliner calls
	// RenderMySQLBatch itself.
	WireFlavorMySQL
)

// wireFlavored is the method set of wire.Flavored. A pipeliner without it is WireFlavorPostgres.
type wireFlavored interface {
	WireFlavor() WireFlavor
}

// prerenders reports whether the runtime must render op.SQL (renderPipelineBatch) before handing ops to
// the pipeliner p.
func prerenders(p any) bool {
	if f, ok := p.(wireFlavored); ok {
		return f.WireFlavor() == WireFlavorPostgres
	}
	return true
}

// preamblePipeliner is wire.PreamblePipeliner.
type preamblePipeliner interface {
	ExecPipelineAfter(ctx context.Context, pre *Preamble, ops []PipelineOp) error
}

type pipelineCtxKey struct{}

type pipelineCtxPayload struct {
	dialect Dialect
	cache   *StmtCache
	ops     []PipelineOp
	handled bool
	// declined is the ErrWireNotApplicable error the connection answered instead of running the batch.
	declined error
	unsent   bool      // the error is from before the batch (rendering it): nothing of it was sent
	pre      *Preamble // what a batch inside a transaction needs sent ahead of it, nil when nothing
	tries    *tries    // the batch's Try blocks, nil when it has none
	tryBusy  bool      // one of them could not start now: its transaction is busy with other work
}

// withPipelineOps attaches ops to ctx for driver-level wire.Pipeliner interception.
func withPipelineOps(ctx context.Context, ops []PipelineOp) context.Context {
	return context.WithValue(ctx, pipelineCtxKey{}, &pipelineCtxPayload{ops: ops})
}

func withPipelinePayload(ctx context.Context, payload *pipelineCtxPayload) context.Context {
	return context.WithValue(ctx, pipelineCtxKey{}, payload)
}

// pipelineOpsFromContext extracts a queued []PipelineOp slice from ctx.
func pipelineOpsFromContext(ctx context.Context) ([]PipelineOp, bool) {
	if p, ok := ctx.Value(pipelineCtxKey{}).(*pipelineCtxPayload); ok && p != nil {
		return p.ops, true
	}
	return nil, false
}

type wrappedDriver struct {
	base driver.Driver
}

func (d *wrappedDriver) Open(name string) (driver.Conn, error) {
	c, err := d.base.Open(name)
	if err != nil {
		return nil, err
	}
	return &pipelineConnWrapper{Conn: c, turns: turnCounterOf(c)}, nil
}

type wrappedConnector struct {
	base driver.Connector
	drv  driver.Driver
}

func (c *wrappedConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.base.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &pipelineConnWrapper{Conn: conn, turns: turnCounterOf(conn)}, nil
}

func (c *wrappedConnector) Driver() driver.Driver {
	return c.drv
}

// WrapConnector wraps a database/sql/driver.Connector so that transactions (*sql.Tx)
// can flush PipelineTx batches in a single network round-trip when the underlying
// driver.Conn implements wire.Pipeliner. Wrapping a connector it returned again returns it unchanged.
func WrapConnector(base driver.Connector) driver.Connector {
	if w, ok := base.(*wrappedConnector); ok {
		return w
	}
	return &wrappedConnector{
		base: base,
		drv:  &wrappedDriver{base: base.Driver()},
	}
}

// inbandDriver is the driver.Driver of a driver that prepares statements in-band (MarkInbandPreparer).
type inbandDriver struct{ driver.Driver }

// MarkInbandPreparer wraps d, the driver.Driver a connector returns, to declare that its connections prepare
// hot statements themselves, in the same write as their execution, so that preparing costs no round trip.
// On a *sql.DB opened through such a connector the statement cache never calls PrepareContext and never holds
// a *sql.Stmt: it keeps deciding which statements are hot, within WithMaxPreparedStmts, and tells the driver
// so, in PipelineOp.Prepare and, for a statement run through database/sql, in PrepareHint of the call's
// context. The driver prepares a statement only when told and keeps at most that many prepared per
// connection; a driver that ignores the hint only runs slower.
func MarkInbandPreparer(d driver.Driver) driver.Driver { return inbandDriver{d} }

// driverMarks are the wrappers of this package found on a *sql.DB's driver.Driver.
type driverMarks struct {
	wrapped bool // WrapConnector: transactions can carry batches
	inband  bool // MarkInbandPreparer
}

// marksOf returns the marks on d, in whatever order they wrap each other.
func marksOf(d driver.Driver) (m driverMarks) {
	for range 2 { // each wrapper at most once
		switch v := d.(type) {
		case inbandDriver:
			m.inband, d = true, v.Driver
		case *wrappedDriver:
			m.wrapped, d = true, v.base
		default:
			return m
		}
	}
	return m
}

type (
	prepareHintKey    struct{}
	inbandPreparesKey struct{}
)

// prepareHint is what a statement's context carries on a cache that prepares in-band: the hint, and where the
// driver counts the statement it prepares (NoteInbandPrepare). The cache makes two, for hot and for cold statements.
type prepareHint struct {
	prepare  int
	prepares *atomic.Uint64
}

// PrepareHint returns the hint the statement cache attaches to the context of every statement it runs through
// database/sql on a driver marked with MarkInbandPreparer: prepare is 0 when the statement is not hot,
// otherwise the number of statements the connection may keep prepared (as PipelineOp.Prepare). ok tells the
// statements of sqlgen's own, which carry the hint, from the application's SQL, which does not.
func PrepareHint(ctx context.Context) (prepare int, ok bool) {
	h, ok := ctx.Value(prepareHintKey{}).(*prepareHint)
	if !ok {
		return 0, false
	}
	return h.prepare, true
}

// NoteInbandPrepare is for a driver marked with MarkInbandPreparer to call, with the context of the statement
// or of the pipeline it ran, once the server confirmed that it prepared a statement (CacheStats.InbandPrepares).
// A context of an application's own call, or of a cache that does not prepare in-band, counts nothing.
func NoteInbandPrepare(ctx context.Context) {
	// The hint of a statement is nearer to it than the counter of the pipeline that runs it.
	if h, ok := ctx.Value(prepareHintKey{}).(*prepareHint); ok {
		h.prepares.Add(1)
	} else if n, ok := ctx.Value(inbandPreparesKey{}).(*atomic.Uint64); ok {
		n.Add(1)
	}
}

type pipelineConnWrapper struct {
	driver.Conn
	turns *TurnCounter // the connection's, when its driver counts turns (wire.TurnCounting)
}

// track points the connection's turn counter at the unit of work ctx carries (WithObserver), at every call that
// has a context; the calls without one (Commit, Rollback, reading rows) count for the unit of the last that had.
func (w *pipelineConnWrapper) track(ctx context.Context) {
	if w.turns != nil && observing.Load() {
		w.turns.track(ctx)
	}
}

// wirePipelinerOf returns the connection's wire.Pipeliner, or nil. A connection produced by
// WrapConnector always has an ExecPipeline method (it must intercept the transactional sentinel), so
// merely type-asserting it would claim wire support even when the wrapped driver has none.
func wirePipelinerOf(driverConn any) wirePipeliner {
	if w, ok := driverConn.(*pipelineConnWrapper); ok {
		wp, _ := w.Conn.(wirePipeliner)
		return wp
	}
	wp, _ := driverConn.(wirePipeliner)
	return wp
}

// wireTxPipelinerOf is wirePipelinerOf for wire.TxPipeliner.
func wireTxPipelinerOf(driverConn any) wireTxPipeliner {
	if w, ok := driverConn.(*pipelineConnWrapper); ok {
		tp, _ := w.Conn.(wireTxPipeliner)
		return tp
	}
	tp, _ := driverConn.(wireTxPipeliner)
	return tp
}

func (w *pipelineConnWrapper) ExecTxPipeline(ctx context.Context, txOpts *sql.TxOptions, ops []PipelineOp) error {
	w.track(ctx)
	if tp, ok := w.Conn.(wireTxPipeliner); ok {
		return tp.ExecTxPipeline(ctx, txOpts, ops)
	}
	return driver.ErrSkip
}

// DescribeParams forwards wire.ParamDescriber to the wrapped connection, so that a connection obtained
// through database/sql (sql.Conn.Raw) still describes; the runtime itself unwraps it (paramDescriberOf).
func (w *pipelineConnWrapper) DescribeParams(ctx context.Context, sqls []string) ([][]string, error) {
	w.track(ctx)
	if d, ok := w.Conn.(paramDescriber); ok {
		return d.DescribeParams(ctx, sqls)
	}
	return nil, driver.ErrSkip
}

// RoundsFloat4OnlyInBinary is the rest of wire.ParamDescriber (float4OnlyBinary for a driver without it).
func (w *pipelineConnWrapper) RoundsFloat4OnlyInBinary() bool {
	return float4OnlyBinary(paramDescriberOf(w))
}

// RunsTryBlocks forwards wire.TryPipeliner to the wrapped connection.
func (w *pipelineConnWrapper) RunsTryBlocks() bool { return runsTryBlocks(w.Conn) }

func (w *pipelineConnWrapper) ExecPipeline(ctx context.Context, ops []PipelineOp) error {
	w.track(ctx)
	if wp, ok := w.Conn.(wirePipeliner); ok {
		return wp.ExecPipeline(ctx, ops)
	}
	return driver.ErrSkip
}

func (w *pipelineConnWrapper) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	w.track(ctx)
	if query == observeSentinel && observing.Load() {
		return driver.RowsAffected(0), nil // trackTx: the tracking above is all it asks for
	}
	if query == "--sqlgen:pipeline" {
		if payload, ok := ctx.Value(pipelineCtxKey{}).(*pipelineCtxPayload); ok && payload != nil {
			if wp, ok := w.Conn.(wirePipeliner); ok {
				switch {
				case payload.tries != nil && !runsTryBlocks(wp):
					payload.declined = errTryUnsupported
					return driver.RowsAffected(0), nil
				case payload.tryBusy:
					payload.declined = errTryBusy
					return driver.RowsAffected(0), nil
				}
				ahead, canGoAhead := wp.(preamblePipeliner)
				if payload.pre != nil && !canGoAhead {
					payload.pre.refused = true
					return driver.RowsAffected(0), nil
				}
				payload.handled = true
				var err error
				if prerenders(wp) {
					err = renderPipelineBatch(ctx, paramDescriberOf(w.Conn), payload.dialect, payload.cache, payload.tries, payload.ops)
					payload.unsent = err != nil
				} else {
					hintPipelineOps(payload.cache, payload.dialect, payload.ops)
				}
				switch {
				case err != nil:
				case payload.pre != nil:
					err = ahead.ExecPipelineAfter(ctx, payload.pre, payload.ops)
				default:
					err = wp.ExecPipeline(ctx, payload.ops)
				}
				if err != nil {
					if errors.Is(err, ErrWireNotApplicable) {
						// Nothing was sent: the caller runs the operations sequentially.
						dropCondArgs(payload.ops)
						payload.handled = false
						payload.declined = err
						return driver.RowsAffected(0), nil
					}
					return nil, err
				}
				return driver.RowsAffected(1), nil
			}
			// Underlying connection does not support wire.Pipeliner; leave payload.handled = false
			// and return without sending sentinel SQL to the database server.
			return driver.RowsAffected(0), nil
		}
	}
	if execer, ok := w.Conn.(driver.ExecerContext); ok {
		return execer.ExecContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func (w *pipelineConnWrapper) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	w.track(ctx)
	if queryer, ok := w.Conn.(driver.QueryerContext); ok {
		return queryer.QueryContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func (w *pipelineConnWrapper) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	w.track(ctx)
	if prep, ok := w.Conn.(driver.ConnPrepareContext); ok {
		return prep.PrepareContext(ctx, query)
	}
	return w.Conn.Prepare(query)
}

func (w *pipelineConnWrapper) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	w.track(ctx)
	if bt, ok := w.Conn.(driver.ConnBeginTx); ok {
		return bt.BeginTx(ctx, opts)
	}
	return w.Conn.Begin()
}

func (w *pipelineConnWrapper) Ping(ctx context.Context) error {
	w.track(ctx)
	if p, ok := w.Conn.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

func (w *pipelineConnWrapper) ResetSession(ctx context.Context) error {
	w.track(ctx)
	if rs, ok := w.Conn.(driver.SessionResetter); ok {
		return rs.ResetSession(ctx)
	}
	return nil
}

func (w *pipelineConnWrapper) IsValid() bool {
	if v, ok := w.Conn.(driver.Validator); ok {
		return v.IsValid()
	}
	return true
}

func (w *pipelineConnWrapper) CheckNamedValue(nv *driver.NamedValue) error {
	if cnv, ok := w.Conn.(driver.NamedValueChecker); ok {
		return cnv.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

// WireResultKind tells a wire driver what the server answers for an operation whose SQL was rendered
// by renderPipelineBatch, and therefore how to read it.
type WireResultKind uint8

const (
	// WireResultCommandTag: a plain statement without result columns; the command tag's row count is the
	// number of affected rows (op.RowCount).
	WireResultCommandTag WireResultKind = iota
	// WireResultRows: the statement returns the operation's result columns; feed them to op.ScanWireRows,
	// which returns the number of rows (op.RowCount).
	WireResultRows
	// WireResultGuarded: an exec carrying an assertion and/or a recorded condition. The statement returns
	// one row whose first column is the number of affected rows (op.RowCount); the second column is the
	// guard's value and carries no further information.
	WireResultGuarded
	// WireResultDiscard: an Abort bail-out. It returns one row that is ignored; its only effect is the
	// marked error raised when the branch gates are open, which TranslateWireError maps to op.AbortErr.
	WireResultDiscard
)

// WireResult reports how a wire driver must read the rows (if any) the server returns for op.
func (op *PipelineOp) WireResult() WireResultKind {
	switch {
	case op.Decorators.IsAbort:
		return WireResultDiscard
	case op.HasResultCols:
		return WireResultRows
	case op.Decorators.guarded():
		return WireResultGuarded
	default:
		return WireResultCommandTag
	}
}
