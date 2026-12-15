package pgxwire

// The statements sqlgen runs one at a time (a sequential call, inside a transaction or not, a stream, a pipeline
// that runs on the sequential path) take the pipeline's way on a connection: one write, the statement prepared
// in-band once the runtime finds it hot (named.go), its arguments as text the server types (args.go), its rows
// in the text format, read as they arrive. The runtime marks them in their context (genrt.PrepareHint); the
// application's own SQL, and everything below, runs as pgx's stdlib driver runs it:
//
//   - a connection configured with a DefaultQueryExecMode other than CacheStatement (a transaction-mode pooler):
//     pgx's mode is what the application chose;
//   - an Exec without arguments: pgx sends it through the simple protocol, one turn, which also runs a text of
//     several statements;
//   - an argument of a type outside inBandType's list, whose text the tests have not proven to store what pgx
//     binds (a []byte or a named byte slice, a time.Duration, a netip.Addr, a driver.Valuer of the application's
//     own, a map, a struct, ...): pgx describes the statement and binds it for its types, as without this package;
//   - an argument whose text means another value than pgx binds for its placeholder's type (genrt.TypedArgs,
//     which a pipeline asks the server's types for);
//   - an argument the text encoding refuses (pgx may still bind it for the type it describes);
//   - a query while the session's settings do not allow exact text results (resultSettings), and a statement
//     that names one of those settings;
//   - a connection in a failed transaction, where every statement fails alike.

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"reflect"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/CAFxX/sqlgen/genrt"
)

// resultSettings is what a connection knows of the session settings its text results are read under
// (settings.go). A pipeline checks them in every batch that returns rows; a statement run on its own checks
// them, in its write, only when they are not known: on the connection's first query, and after anything ran on it
// that the driver does not see into (the application's own SQL, a statement it prepared, sqlgen's savepoints), or
// the end of the transaction they were checked in after such a thing ran in it (a ROLLBACK, a SET LOCAL). The
// statements of sqlgen's own are taken to leave them as they are, unless their text names one (a function that
// changes one is not seen). DateStyle, which the server reports, is checked on every call.
type resultSettings struct {
	known    bool // checked, and nothing ran since that could have changed them
	exact    bool // what the check found: results read in the text format are exact
	undoable bool // checked in a transaction whose end may undo what was checked
	dirtyTx  bool // something the driver does not see into ran in the transaction under way
}

// unseen records that something the driver does not see into ran, inside a transaction when inTx.
func (s *resultSettings) unseen(inTx bool) { *s = resultSettings{dirtyTx: s.dirtyTx || inTx} }

// at brings what is known up to a call on a connection whose transaction status is status: outside a
// transaction, the one under way before, if any, has ended.
func (s *resultSettings) at(status byte) {
	if status != 'I' {
		return
	}
	if s.undoable {
		*s = resultSettings{}
	}
	s.dirtyTx = false
}

// checked records the verdict of a check made inside a transaction when inTx. In a transaction that ran nothing
// the driver does not see into, what was checked is the session's, which its end leaves as it is.
func (s *resultSettings) checked(exact, inTx bool) {
	*s = resultSettings{known: true, exact: exact, undoable: inTx && s.dirtyTx, dirtyTx: s.dirtyTx}
}

// errCheckUndone: the transaction stays aborted by a failed settings check, whose savepoint it could not return to.
var errCheckUndone = errors.New("pgxwire: the session settings check failed and rolling back to its savepoint " +
	"failed too: the transaction is aborted")

// errDeclined reports that a statement was not run in-band, and nothing of it ran: pgx runs it.
var errDeclined = errors.New("pgxwire: declined")

// QueryContext runs a query of sqlgen's in-band, and anything else as pgx's stdlib driver does.
func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if prepare, ok := c.inBand(ctx, query, args, true); ok {
		rows, err := c.queryInBand(ctx, query, prepare)
		if !errors.Is(err, errDeclined) {
			return rows, err
		}
		c.releaseArgs() // declined before they were sent
	}
	if err := c.sendBegin(ctx); err != nil {
		return nil, err
	}
	return c.Conn.QueryContext(ctx, query, c.pgxArgs(ctx, args))
}

// ExecContext runs a statement of sqlgen's in-band, and anything else as pgx's stdlib driver does.
func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if prepare, ok := c.inBand(ctx, query, args, false); ok {
		return c.execInBand(ctx, query, prepare)
	}
	if err := c.sendBegin(ctx); err != nil {
		return nil, err
	}
	return c.Conn.ExecContext(ctx, query, c.pgxArgs(ctx, args))
}

// pgxArgs are the arguments pgx runs a statement with. Where the connection prepares nothing in-band (CockroachDB,
// named.go) a statement of sqlgen's is described afresh each time (QueryExecModeDescribeExec, one turn more): pgx's
// statement cache would keep the parameter and result types a schema change made stale, without an error. The
// application's own SQL runs in the mode the application chose.
func (c *conn) pgxArgs(ctx context.Context, args []driver.NamedValue) []driver.NamedValue {
	if _, ours := genrt.PrepareHint(ctx); !ours || c.named == nil || !c.named.unnamed {
		return args
	}
	return append([]driver.NamedValue{{Value: pgx.QueryExecModeDescribeExec}}, args...)
}

// PrepareContext is pgx's. What the statement runs is not seen (appStmt). In a transaction its BEGIN goes first: a
// Parse the server rejects aborts the transaction, as it does on pgx's stdlib driver.
func (c *conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if err := c.sendBegin(ctx); err != nil {
		return nil, err
	}
	st, err := c.Conn.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	return &appStmt{Stmt: st.(*stdlib.Stmt), c: c}, nil
}

// unseen records that the connection runs something the driver does not see into.
func (c *conn) unseen() { c.settings.unseen(c.txStatus() != 'I') }

// appStmt is a statement the application prepared, which runs as pgx runs it (in the transaction under way: its
// BEGIN goes first, tx.go).
type appStmt struct {
	*stdlib.Stmt
	c *conn
}

func (s *appStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	s.c.unseen()
	if err := s.c.sendBegin(ctx); err != nil {
		return nil, err
	}
	return s.Stmt.ExecContext(ctx, args)
}

func (s *appStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	s.c.unseen()
	if err := s.c.sendBegin(ctx); err != nil {
		return nil, err
	}
	return s.Stmt.QueryContext(ctx, args)
}

// inBand reports whether query is one of sqlgen's statements to run in-band (see above), with its hint, and if so
// encodes args into c.args for it.
func (c *conn) inBand(ctx context.Context, query string, args []driver.NamedValue, rows bool) (prepare int, ok bool) {
	prepare, ours := genrt.PrepareHint(ctx)
	if !ours || mentionsSetting(query) {
		c.unseen()
		return 0, false
	}
	pc := c.Conn.Conn()
	if c.named == nil || pc.IsClosed() || !rows && len(args) == 0 || pc.PgConn().TxStatus() == 'E' {
		return 0, false
	}
	vals := c.argVals[:0]
	for _, a := range args {
		vals = append(vals, a.Value)
	}
	defer func() {
		if clear(vals); cap(vals) <= maxKeptArgs {
			c.argVals = vals[:0]
		}
	}()
	for _, v := range vals {
		if v != nil && !inBandType(reflect.TypeOf(v), false) {
			return 0, false
		}
	}
	m, cockroach := pc.TypeMap(), c.isCockroach()
	if genrt.TypedArgs(vals, cockroach) {
		return 0, false
	}
	resolved, raws, err := resolveArgs(m, vals)
	if err != nil || len(raws) > 0 || genrt.TypedArgs(resolved, cockroach) {
		return 0, false
	}
	if err := c.args.Build(m, nil, resolved); err != nil {
		c.releaseArgs()
		return 0, false
	}
	return prepare, true
}

// inBandPlain are the argument types whose in-band text stores what pgx binds for every type the server gives the
// placeholder, but for the differences DOCS.md lists (Known divergences, row 6). TestSequentialArgumentsStoreWhatPgxStores
// is the proof; a type joins only with cases there.
var inBandPlain = map[reflect.Type]bool{}

func init() {
	for _, v := range []any{"", false, 0, int8(0), int16(0), int32(0), int64(0), uint(0), uint8(0), uint16(0),
		uint32(0), uint64(0), float32(0), float64(0), time.Time{}} {
		inBandPlain[reflect.TypeOf(v)] = true
	}
}

var (
	valuerType     = reflect.TypeFor[driver.Valuer]()
	textValuerType = reflect.TypeFor[pgtype.TextValuer]()
	uuidType       = reflect.TypeFor[[16]byte]()
)

// inBandType reports whether an argument of type t runs in-band (elem: as an element of a list): the plain types,
// a [16]byte (a UUID), database/sql's Null types, a string type of the application's own that pgx binds as its
// string (one with no Value or TextValue method), pointers to those, and unnamed slices of the plain types other
// than bytes, of the Null types and of pointers to them (an array, or a list of named strings, is sent as JSON). Anything else, which pgx may bind otherwise than its text means (a named non-string type, through
// its underlying type or a Value method pgx calls only when it has no encoding of its own; a duration; an address;
// a map or a struct, which pgx does not send as JSON), runs on pgx's own path.
func inBandType(t reflect.Type, elem bool) bool {
	switch {
	case inBandPlain[t], genrt.IsSQLNull(t):
		return true
	case t == uuidType:
		return !elem
	case t.Kind() == reflect.Pointer && genrt.IsSQLNull(t.Elem()):
		return true
	case t.Implements(valuerType) || t.Implements(textValuerType):
		return false
	case t.Kind() == reflect.Pointer:
		return inBandType(t.Elem(), elem)
	case t.Kind() == reflect.String:
		return !elem
	case t.Kind() == reflect.Slice && t.Name() == "" && !elem:
		return t.Elem().Kind() != reflect.Uint8 && inBandType(t.Elem(), true)
	}
	return false
}

// queryInBand runs query, whose arguments c.args holds, and returns its rows as they arrive. It declines while the
// session's settings would make its results inexact.
func (c *conn) queryInBand(ctx context.Context, query string, prepare int) (driver.Rows, error) {
	pg := c.Conn.Conn().PgConn()
	c.settings.at(c.txStatus())
	if c.settings.known && !c.settings.exact || !isoDateStyle(pg.ParameterStatus("DateStyle")) {
		return nil, errDeclined
	}
	a, err := c.start(ctx, query, prepare, !c.settings.known)
	if err != nil {
		return nil, err
	}
	// Read ahead to the first row, as pgx's stdlib driver does: a failure of the statement is the query's.
	ahead := a.rr.NextRow()
	if !ahead {
		if _, err := a.close(); err != nil {
			return nil, err
		}
	}
	return &streamRows{columns: c.columnsOf(a.rr.FieldDescriptions()), answer: a, ahead: ahead, closed: !ahead}, nil
}

// execInBand runs query, whose arguments c.args holds.
func (c *conn) execInBand(ctx context.Context, query string, prepare int) (driver.Result, error) {
	a, err := c.start(ctx, query, prepare, false)
	if err != nil {
		return nil, err
	}
	tag, err := a.close()
	if err != nil {
		return nil, err
	}
	return driver.RowsAffected(tag.RowsAffected()), nil
}

// answer is the answer to a statement sent by start, read off rr; pl is the pipeline that carried the statement,
// nil when it went alone (pgconn's ExecParams, ExecPrepared).
type answer struct {
	c    *conn
	pl   *pgconn.Pipeline
	rr   *pgconn.ResultReader
	name string // the statement's name, empty when it was sent unnamed
}

// close reads what is left of the answer and ends the call. A failure of a named statement that says that the
// server no longer holds what the connection believes clears the connection's named statements: the runtime gives
// the statement a new text, and sends it again where that is safe.
func (a *answer) close() (pgconn.CommandTag, error) {
	tag, err := a.rr.Close()
	if a.pl != nil {
		if cerr := a.pl.Close(); err == nil {
			err = cerr
		}
	}
	if err != nil {
		if a.name != "" && staleNamed(err) {
			a.c.named.forget()
		}
		err = a.c.failed(err)
	}
	return tag, err
}

// failed is err, which ended a call, as database/sql and the runtime must see it: one that is safe to retry (nothing
// reached the server) is driver.ErrBadConn, as in pgx's stdlib driver, which has database/sql take another
// connection; one after which the connection is closed is also the connection's loss (io.ErrUnexpectedEOF), as pgx
// reports a connection that ends under a statement, whatever the server said before it ended it (CockroachDB's
// CANCEL SESSION may answer first): the transaction it was in ended with it.
func (c *conn) failed(err error) error {
	switch {
	case pgconn.SafeToRetry(err):
		return driver.ErrBadConn
	case c.Conn.Conn().PgConn().IsClosed() && !errors.Is(err, io.ErrUnexpectedEOF):
		return fmt.Errorf("%w (the connection is closed: %w)", err, io.ErrUnexpectedEOF)
	}
	return err
}

// start sends query, arguments in c.args, and returns its answer. A statement that is only bound or parsed unnamed
// goes alone; one that is to be prepared, one behind which names evicted from the connection are to be closed, and
// one with the settings check (check) ahead, and the first of a transaction whose BEGIN rides with it (tx.go) go in a
// pipeline. Nothing is left open on an error: driver.ErrBadConn when nothing was sent, errDeclined when the check
// failed (nothing of the statement ran, and the transaction it may be in is usable).
func (c *conn) start(ctx context.Context, query string, prepare int, check bool) (answer, error) {
	pg := c.Conn.Conn().PgConn()
	defer c.releaseArgs() // sent, or never to be
	begin, err := c.pendingBegin()
	if err != nil {
		return answer{}, err
	}
	c.named.begin()
	a := answer{c: c}
	var parse bool
	a.name, parse = c.named.plan(query, prepare, 0)
	values, formats := c.args.ParamValues, c.args.ParamFormats
	closing := c.named.takeClosing()
	if !parse && !check && len(closing) == 0 && begin == "" {
		if a.name == "" {
			a.rr = pg.ExecParams(ctx, query, values, nil, formats, nil)
		} else {
			a.rr = pg.ExecPrepared(ctx, a.name, values, formats, nil)
		}
		return a, nil // a failure, sending included, is read off rr
	}

	inTx := c.txStatus() != 'I'
	a.pl = pg.StartPipeline(ctx)
	for _, name := range closing {
		a.pl.SendDeallocate(name)
	}
	if begin != "" {
		a.pl.SendQueryParams(begin, nil, nil, nil, nil)
	}
	var ahead []string
	switch {
	case !check:
	case inTx: // its failure must leave the transaction usable
		ahead = []string{"SAVEPOINT " + settingsSavepoint, checkSettings, "RELEASE SAVEPOINT " + settingsSavepoint}
	default:
		ahead = []string{checkSettings}
	}
	for _, sql := range ahead {
		a.pl.SendQueryParams(sql, nil, nil, nil, nil)
	}
	sendStmt(a.pl, &queuedStmt{sql: query, values: values, formats: formats, name: a.name, parse: parse})
	a.pl.SendPipelineSync()
	if err := a.pl.Flush(); err != nil {
		c.named.closeFailed(closing...)
		c.beginSent(begin, false, err)
		_ = a.pl.Close()
		return answer{}, c.failed(err)
	}
	fail := func(err error) (answer, error) {
		c.beginSent(begin, false, err) // when its answer was not read: it failed, or was skipped
		_ = a.pl.Close()               // reads what is left; its error is err's, or a consequence of it
		return answer{}, c.failed(err)
	}
	for k := range closing {
		if err := expect[*pgconn.CloseComplete](a.pl, "Close"); err != nil {
			c.named.closeFailed(closing[k:]...)
			return fail(err)
		}
	}
	if begin != "" {
		if err := readPlain(a.pl); err != nil {
			return fail(err)
		}
		c.beginSent(begin, true, nil)
	}
	for _, sql := range ahead {
		if err := readPlain(a.pl); err != nil {
			if sql != checkSettings || !isSettingsFailure(err) {
				return fail(err)
			}
			c.settings.checked(false, inTx)
			_ = a.pl.Close()
			if inTx {
				c.rollbackToSavepoint(ctx, pg, settingsSavepoint, settingsSavepoint)
				if pg.IsClosed() || pg.TxStatus() == 'E' { // pgx's run of the call would fail for this, not its own
					return answer{}, c.failed(errCheckUndone)
				}
			}
			return answer{}, errDeclined
		}
		if sql == checkSettings {
			c.settings.checked(true, inTx)
		}
	}
	if parse {
		if err := expect[*pgconn.CloseComplete](a.pl, "Close"); err != nil {
			return fail(err)
		}
		c.named.closed(a.name)
		if err := expect[*pgconn.StatementDescription](a.pl, "Parse"); err != nil {
			return fail(err)
		}
		c.named.parsed(ctx, a.name, query)
	}
	r, err := a.pl.GetResults()
	if err != nil {
		if a.name != "" && staleNamed(err) {
			c.named.forget()
		}
		return fail(err)
	}
	rr, ok := r.(*pgconn.ResultReader)
	if !ok {
		return fail(errors.New("pgxwire: the server answered a statement with an unexpected message"))
	}
	a.rr = rr
	return a, nil
}

// releaseArgs lets go of the encoded arguments of the statement just sent when they are large: the builder would
// keep them until the connection's next call, which may be long, as it only bounds its room when it is next used.
func (c *conn) releaseArgs() {
	n := 0
	for _, v := range c.args.ParamValues {
		n += len(v)
	}
	if n > maxKeptArgBytes || cap(c.args.ParamValues) > maxKeptArgs {
		c.args = pgx.ExtendedQueryBuilder{}
	}
}

// readPlain reads the answer to a statement of which only success or failure matters.
func readPlain(pl *pgconn.Pipeline) error {
	r, err := pl.GetResults()
	if err != nil {
		return err
	}
	rr, ok := r.(*pgconn.ResultReader)
	if !ok {
		return errors.New("pgxwire: the server answered a statement with an unexpected message")
	}
	_, err = rr.Close()
	return err
}

func isSettingsFailure(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == settingsFailed
}

// streamRows is a driver.Rows over the answer to a statement as it arrives, which holds the connection until
// Close.
type streamRows struct {
	columns
	answer
	ahead  bool // the first row was read ahead and is not returned yet
	closed bool
}

func (r *streamRows) Next(dest []driver.Value) error {
	if r.closed { // the connection's result reader is another call's now
		return io.EOF
	}
	if r.ahead {
		r.ahead = false
	} else if !r.rr.NextRow() {
		if err := r.Close(); err != nil {
			return err
		}
		return io.EOF
	}
	return r.decode(dest, r.rr.Values())
}

func (r *streamRows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	_, err := r.close()
	return err
}
