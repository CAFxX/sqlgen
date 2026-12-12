package genrt

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
	"unsafe"
)

// This file is the MySQL / MariaDB flavor of the single-round-trip pipeline (WireFlavorMySQL). Where the
// PostgreSQL flavor folds the guards of an operation into ONE statement built on CTEs and
// transaction-local set_config values, the MySQL protocol has neither, so an operation becomes a short
// statement SEQUENCE over session user variables, all sent in one multi-statement text:
//
//	SET @sqlgen_f=-1; SET @sqlgen_p=-1;                  -- f: first failed guard (-1 none); p: operation in progress
//	START TRANSACTION;                                   -- own transaction only
//	SET @sqlgen_p=0; <op 0>; SET @sqlgen_n0=ROW_COUNT(); -- n: affected / returned rows of the operation
//	SET @sqlgen_p=1; <op 1 gated>; SET @sqlgen_n1=...;
//	  SET @sqlgen_f=IF(@sqlgen_f<0 AND (<gates>) AND NOT (@sqlgen_n1<=>W), 1, @sqlgen_f);  -- assertion
//	  SET @sqlgen_c3=COALESCE(<condition>,0);                                                -- condition
//	SET @sqlgen_p=2; SET @sqlgen_q=IF(@sqlgen_f<0,'COMMIT','ROLLBACK'); PREPARE/EXECUTE/DEALLOCATE;
//	SELECT @sqlgen_f, @sqlgen_n0, ..., @sqlgen_c3;       -- the summary row
//
// A failed assertion or Abort therefore is NOT a server error: later operations are gated off by
// @sqlgen_f<0, the transaction rolls back, and the summary row names the failed operation and its row
// count, from which MySQLBatch.Apply builds exactly the error the sequential path returns. A database
// error of a statement is a real error; @sqlgen_p tells the recovery turn which operation it was.
//
// In a transaction the caller began (MySQLRenderOptions.InTx) the batch has no START TRANSACTION / COMMIT:
//
//	SET @sqlgen_p=-2; SAVEPOINT sqlgen_sp_tx; RELEASE SAVEPOINT sqlgen_sp_tx;  -- fails outside a transaction
//	SET @sqlgen_p=-3; <preamble statement 0>; ...                              -- nested transactions' savepoints
//	SET @sqlgen_f=-1; SET @sqlgen_p=-1;
//	SET @sqlgen_p=0; SAVEPOINT sqlgen_sp_a<b>_0; <op 0 with an assertion>; ...
//	SET @sqlgen_p=<n>; SET @sqlgen_q=CASE @sqlgen_f WHEN 0 THEN '<undo 0>' ... ELSE 'DO 0' END; PREPARE/EXECUTE/DEALLOCATE;
//	RELEASE SAVEPOINT sqlgen_sp_a<b>_0;                 -- the first savepoint of the batch, and every later one
//	SELECT <summary>;
//
// The check comes first: a transaction the server has rolled back on its own (a deadlock) leaves the session in
// autocommit mode, where a savepoint is gone as soon as it is taken, so the RELEASE fails and nothing of the batch
// runs outside the transaction it was meant for. A failed assertion undoes its own operation, and nothing else, as
// pgxwire does: '<undo i>' is ROLLBACK TO SAVEPOINT of operation i where the server prepares it
// (PreparesSavepoints), and elsewhere a marker that is not SQL, whose PREPARE stops the batch with a syntax error
// naming i (GuardRaised); the driver then undoes the operation in one more round trip (InTxRecovery).
//
// Every @sqlgen_ variable a statement reads is assigned earlier in the SAME batch (session variables
// persist across batches on a pooled connection, so nothing may depend on a previous value). The
// arguments are inlined as literals by the renderer itself (MySQLFlavor.writeLiteral), which knows where
// the placeholders are; text is never searched for '?'.

// MySQLFlavor carries what rendering a MySQL-flavored batch needs to know about the server and the
// connection. A driver for another MySQL-protocol server fills it differently.
type MySQLFlavor struct {
	// Loc is the time zone time.Time arguments are rendered in (the driver's loc parameter); nil is UTC.
	Loc *time.Location
	// Charset is the connection character set (utf8mb4 when empty). A string is inlined as a plain quoted
	// literal only when that is unambiguous in this character set, see writeLiteral.
	Charset string
	// Returning reports that INSERT / DELETE ... RETURNING exists (MariaDB 10.5+). Without it an
	// operation with result columns that is not a SELECT is not applicable to this flavor.
	Returning bool
	// HexLiteralIsNumber reports that the server reads an introduced hex string literal (_utf8mb4 0x...) as
	// a number in a numeric, temporal or JSON context (TiDB ignores the introducer there, where MySQL and
	// MariaDB convert the string). A string that would need that form (see writeLiteral) is then not
	// inlined: normalize fails with ErrWireNotApplicable and the pipeline runs sequentially.
	HexLiteralIsNumber bool
	// Forwarding reports that the server runs what forwarded values (RowFuture.Arg,
	// ExecFuture.LastInsertIDArg) are made of on this flavor: a user-variable assignment inside an
	// expression (SELECT ..., (@v:=col); deprecated by MySQL 8.0 but still accepted) and DO
	// LAST_INSERT_ID(x). Without it a batch with forwarded values is not applicable (it runs sequentially).
	Forwarding bool
	// PreparesSavepoints reports that the server runs ROLLBACK TO SAVEPOINT as a prepared statement (MariaDB,
	// TiDB): a Try block is undone inside the batch, which stays one round trip. Without it (MySQL answers
	// 1295) the batch stops, with an error, at the end of a block that is to be undone, and the driver sends
	// the rest in one more round trip (MySQLBatch.TryResume).
	PreparesSavepoints bool
}

const unsafeBackslashCharsets = "big5 cp932 gb2312 gbk sjis gb18030"

func (fl *MySQLFlavor) charset() string {
	if fl.Charset == "" {
		return "utf8mb4"
	}
	return fl.Charset
}

// plainQuotable reports whether a string literal in the connection character set may be written between
// quotes with only the quote doubled: not when the string has a backslash (escape processing depends on
// sql_mode) and not in a character set whose multi-byte characters can end in a backslash byte or a quote.
func (fl *MySQLFlavor) plainQuotable(s string) bool {
	if strings.IndexByte(s, '\\') >= 0 {
		return false
	}
	return !strings.Contains(" "+unsafeBackslashCharsets+" ", " "+fl.charset()+" ")
}

const maxValuerDepth = 8

// resolveArg reduces arg to one of nil, int64, uint64, float64, bool, string, []byte, time.Time (changed
// reports whether that differs from arg itself). driver.Valuer values are resolved first and pointers
// followed, as database/sql does for a prepared statement.
func resolveMySQLArg(arg any, depth int) (v any, changed bool, err error) {
	switch x := arg.(type) {
	case nil, int64, uint64, float64, bool, string, []byte, time.Time:
		return arg, false, nil
	case int:
		return int64(x), true, nil
	case int8:
		return int64(x), true, nil
	case int16:
		return int64(x), true, nil
	case int32:
		return int64(x), true, nil
	case uint:
		return uint64(x), true, nil
	case uint8:
		return uint64(x), true, nil
	case uint16:
		return uint64(x), true, nil
	case uint32:
		return uint64(x), true, nil
	case float32:
		return float64(x), true, nil
	}
	if vr, ok := arg.(driver.Valuer); ok {
		if rv := reflect.ValueOf(arg); rv.Kind() == reflect.Pointer && rv.IsNil() {
			return nil, true, nil
		}
		if depth >= maxValuerDepth {
			return nil, false, errors.New("driver.Valuer chain too deep")
		}
		dv, err := vr.Value()
		if err != nil {
			return nil, false, err
		}
		dv, _, err = resolveMySQLArg(dv, depth+1)
		return dv, true, err
	}
	rv := reflect.ValueOf(arg)
	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			return nil, true, nil
		}
		if depth >= maxValuerDepth {
			return nil, false, errors.New("pointer chain too deep")
		}
		v, _, err := resolveMySQLArg(rv.Elem().Interface(), depth+1)
		return v, true, err
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rv.Int(), true, nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return rv.Uint(), true, nil
	case reflect.Float32, reflect.Float64:
		return rv.Float(), true, nil
	case reflect.Bool:
		return rv.Bool(), true, nil
	case reflect.String:
		return rv.String(), true, nil
	case reflect.Slice:
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			if rv.IsNil() {
				return nil, true, nil
			}
			return rv.Bytes(), true, nil
		}
	}
	return nil, false, fmt.Errorf("unsupported argument type %T", arg)
}

// normalize returns args reduced as resolveMySQLArg does (args itself when nothing needs to change, no
// allocation). An error wraps ErrWireNotApplicable.
func (fl *MySQLFlavor) normalize(args []any) ([]any, error) {
	out := args
	for i, a := range args {
		if _, isRef := a.(*argRef); isRef {
			continue // written as the producer's session variable (writeArg)
		}
		v, changed, err := resolveMySQLArg(a, 0)
		if err == nil {
			switch x := v.(type) {
			case float64:
				if math.IsNaN(x) || math.IsInf(x, 0) {
					err = errors.New("NaN and Inf cannot be written as a literal")
				}
			case time.Time:
				loc := fl.Loc
				if loc == nil {
					loc = time.UTC
				}
				if y := x.In(loc).Year(); !x.IsZero() && (y < 0 || y > 9999) {
					err = errors.New("year out of range")
				}
			case string:
				if fl.HexLiteralIsNumber && x != "" && !fl.plainQuotable(x) {
					err = errors.New("the string needs a hex literal, which this server reads as a number")
				}
			}
		}
		if err != nil {
			return nil, NotApplicableCause(FallbackArgument, err, "argument %d", i+1)
		}
		if changed {
			if len(out) > 0 && &out[0] == &args[0] {
				out = append([]any(nil), args...)
			}
			out[i] = v
		}
	}
	return out, nil
}

// writeLiteral writes the SQL literal of arg, which must come from normalize (nil, int64, uint64,
// float64, bool, string, []byte, time.Time). The rules were established by differential tests against the
// prepared-statement path on MySQL 8.4/9.7 and MariaDB 10.11/12.3:
//
//   - integers decimal, bool 1/0, floats with the shortest round-tripping exponent form;
//   - time.Time in Loc with every fractional digit ('2006-01-02 15:04:05.999999999'), the zero time as
//     the zero date;
//   - []byte as 0x<hex> (the empty one as ”), NULL for a nil one;
//   - strings between quotes with the quote doubled, unless the string has a backslash or the connection
//     character set is one of big5 cp932 gb2312 gbk sjis gb18030: then as _<charset> 0x<hex>, which no
//     sql_mode or multi-byte character can misread (but which gives the literal the default collation of
//     the character set, so a comparison against a column of another collation of that set can fail with
//     error 1267; use a plain string without a backslash there).
func (fl *MySQLFlavor) writeLiteral(b *strings.Builder, arg any) {
	switch x := arg.(type) {
	case nil:
		b.WriteString("NULL")
	case int64:
		var buf [24]byte
		b.Write(strconv.AppendInt(buf[:0], x, 10))
	case uint64:
		var buf [24]byte
		b.Write(strconv.AppendUint(buf[:0], x, 10))
	case bool:
		if x {
			b.WriteByte('1')
		} else {
			b.WriteByte('0')
		}
	case float64:
		var buf [40]byte
		b.Write(strconv.AppendFloat(buf[:0], x, 'e', -1, 64))
	case string:
		fl.writeString(b, x)
	case []byte:
		switch {
		case x == nil:
			b.WriteString("NULL")
		case len(x) == 0:
			b.WriteString("''")
		case fl.utf8() && utf8.Valid(x):
			// Text in the connection character set travels as a string, exactly as the prepared path sends
			// it (the server converts it for the column: 0x3132 would be the NUMBER 12594 in an integer
			// column, and a JSON column refuses a binary string).
			fl.writeString(b, unsafe.String(&x[0], len(x)))
		default:
			b.WriteString("_binary 0x")
			writeHexBytes(b, x)
		}
	case time.Time:
		if x.IsZero() {
			b.WriteString("'0000-00-00'")
			return
		}
		loc := fl.Loc
		if loc == nil {
			loc = time.UTC
		}
		var buf [40]byte
		b.WriteByte('\'')
		x = x.In(loc)
		if h, m, sec := x.Clock(); h|m|sec|x.Nanosecond() == 0 {
			// the prepared path (go-sql-driver) writes a time without a time of day as a bare date, which
			// is what a character or binary column stores
			b.Write(x.AppendFormat(buf[:0], "2006-01-02"))
		} else {
			b.Write(x.AppendFormat(buf[:0], "2006-01-02 15:04:05.999999999"))
		}
		b.WriteByte('\'')
	}
}

// utf8 reports whether the connection character set is a UTF-8 one.
func (fl *MySQLFlavor) utf8() bool {
	switch fl.charset() {
	case "utf8mb4", "utf8mb3", "utf8":
		return true
	}
	return false
}

// writeString writes a string literal (see writeLiteral for the rules).
func (fl *MySQLFlavor) writeString(b *strings.Builder, x string) {
	switch {
	case x == "":
		b.WriteString("''")
	case fl.plainQuotable(x):
		b.WriteByte('\'')
		for {
			i := strings.IndexByte(x, '\'')
			if i < 0 {
				break
			}
			b.WriteString(x[:i+1])
			b.WriteByte('\'')
			x = x[i+1:]
		}
		b.WriteString(x)
		b.WriteByte('\'')
	default:
		b.WriteByte('_')
		b.WriteString(fl.charset())
		b.WriteString(" 0x")
		writeHex(b, x)
	}
}

func writeHex(b *strings.Builder, s string) {
	const digits = "0123456789abcdef"
	for i := 0; i < len(s); i++ {
		b.WriteByte(digits[s[i]>>4])
		b.WriteByte(digits[s[i]&15])
	}
}

func writeHexBytes(b *strings.Builder, p []byte) {
	const digits = "0123456789abcdef"
	for _, c := range p {
		b.WriteByte(digits[c>>4])
		b.WriteByte(digits[c&15])
	}
}

// literalBound bounds the bytes writeLiteral writes for a normalized arg.
func (fl *MySQLFlavor) literalBound(arg any) int {
	switch x := arg.(type) {
	case nil:
		return 4
	case int64, uint64:
		return 20
	case bool:
		return 1
	case float64:
		return 32
	case string:
		return 2*len(x) + len(fl.charset()) + 8
	case []byte:
		return 2*len(x) + len(fl.charset()) + 12
	case time.Time:
		return 40
	case *argRef:
		return 32
	}
	return 0
}

// mysqlArgs is the state shared by the cursors that render the placeholders of one operation.
type mysqlArgs struct {
	fl   *MySQLFlavor
	args []any
	err  error
	// placeholders: the statement is rendered to be prepared, with a '?' where a value goes; bind collects the
	// values in the order of the '?' (an argument, a forwarded value's *argRef, a condition's literal).
	placeholders bool
	bind         []any
}

// writeValue writes v, a value that normalize returned (or an *argRef), as a literal or, when the statement is
// rendered to be prepared, as a placeholder bound to it.
func (st *mysqlArgs) writeValue(b *strings.Builder, v any) {
	if st.placeholders {
		st.bind = append(st.bind, v)
		b.WriteByte('?')
		return
	}
	if r, ok := v.(*argRef); ok {
		b.WriteString("@sqlgen_v")
		b.WriteString(strconv.Itoa(r.id))
		return
	}
	st.fl.writeLiteral(b, v)
}

// mysqlCursor is the MySQL-flavor part of a streamCursor.
type mysqlCursor struct {
	st *mysqlArgs
	// failGate: an earlier operation of the batch may have failed an assertion or aborted, so every
	// statement of this operation must also be gated on @sqlgen_f<0.
	failGate bool
	// scope is the condition under which the operation runs as far as the Try blocks around it say
	// (mysqlScope), "" outside every block.
	scope string
	// gated: writeGates wrote the gates into the statement.
	gated bool
	// keepResultSet: the statement is a DELETE ... RETURNING. MariaDB answers one whose WHERE is constantly
	// false ("Impossible WHERE": a closed gate is a constant, @sqlgen_c1=1) with a bare OK packet and no
	// (empty) result set, which would shift every later result set of the batch. A gate that the
	// optimizer cannot fold keeps the result set.
	keepResultSet bool
}

// forSub returns the cursor for a nested query: same arguments, but only the operation's own statement
// carries the failure gate.
func (m *mysqlCursor) forSub() *mysqlCursor {
	if m == nil {
		return nil
	}
	return &mysqlCursor{st: m.st}
}

// writeArg writes the literal of the idx-th (1-based) argument.
func (m *mysqlCursor) writeArg(b *strings.Builder, idx int) {
	if idx < 1 || idx > len(m.st.args) {
		if m.st.err == nil {
			m.st.err = NotApplicable(FallbackArgument, "placeholder %d has no argument (%d given)", idx, len(m.st.args))
		}
		return // the error discards the text
	}
	m.st.writeValue(b, m.st.args[idx-1])
}

func (m *mysqlCursor) writeGates(b *strings.Builder, gates []BranchGate, numBuf []byte) {
	m.gated = true
	if m.keepResultSet && (m.failGate || m.scope != "" || len(gates) > 0) {
		b.WriteByte('(')
		defer b.WriteString(" OR RAND()<0)")
	}
	first := true
	if m.failGate {
		b.WriteString("@sqlgen_f<0")
		first = false
	}
	if m.scope != "" {
		if !first {
			b.WriteString(" AND ")
		}
		b.WriteString(m.scope)
		first = false
	}
	for _, g := range gates {
		if !first {
			b.WriteString(" AND ")
		}
		first = false
		if g.Cond.overBlocks() {
			// No operation records a condition over the outcome of a Try block: it is written out.
			if !g.WantTrue {
				b.WriteString("NOT ")
			}
			b.WriteByte('(')
			writeMySQLBlockCond(b, g.Cond, numBuf)
			b.WriteByte(')')
			continue
		}
		b.WriteString("@sqlgen_c")
		b.Write(strconv.AppendInt(numBuf, int64(g.CondID), 10))
		if g.WantTrue {
			b.WriteString("=1")
		} else {
			b.WriteString("=0")
		}
	}
}

// MySQLRenderOptions parameterises RenderMySQLBatch.
type MySQLRenderOptions struct {
	Flavor *MySQLFlavor
	// InTx: the connection is inside a transaction the caller began. The batch then has no START
	// TRANSACTION / COMMIT, checks first that the transaction is still open, and runs an operation with an
	// assertion after a savepoint, so that a failed assertion undoes that operation alone (as the PostgreSQL
	// flavor does) and leaves the transaction usable.
	InTx bool
	// Preamble are statements the batch runs ahead of its operations, in a transaction the caller began: the
	// SAVEPOINT and RELEASE SAVEPOINT statements of nested transactions (Preamble.SQL). See PreambleDone.
	Preamble []string
	// Batch numbers the batch among those of its transaction: it names the savepoints of its operations, which a
	// batch that fails with a database error leaves in place, so that no later batch's can replace them.
	Batch uint64
	// TxOpts are the isolation level and read-only mode of the transaction the batch begins (own
	// transaction only).
	TxOpts *sql.TxOptions
	// Preparer, when set, is asked for every hot operation (PipelineOp.Prepare > 0), in the order of the batch,
	// whether and under which name the operation runs as a statement prepared on the connection. nil: every
	// statement is sent with its values as literals.
	Preparer MySQLPreparer
	// ClearArgs is the least number of @sqlgen_a<k> variables the end of the batch sets to NULL (see
	// MySQLBatch.ArgVars): a batch that goes on from where a batch with prepared statements stopped clears that one's.
	ClearArgs int
}

// MySQLPreparer keeps the statements a connection holds prepared for its batches (MySQLRenderOptions.Preparer).
//
// Plan is called once per hot operation of the batch being rendered, in the order of its text, with the operation's
// index, its statement text (a placeholder '?' for every value) and the most statements the connection may keep
// (PipelineOp.Prepare). It returns the statement's name, a plain identifier, and whether the batch prepares text
// under it (PREPARE name FROM 'text', right before its EXECUTE). It must answer prepare false only for a name under
// which the server holds exactly text when the EXECUTE runs: one the connection prepared with text and still holds,
// or one the same batch prepares with text earlier on and does not prepare again before. ok false runs the operation
// with its values as literals. The batch prepares and executes in its text order, and stops at the first statement
// that fails: what the server ran is known from where the batch stopped (StatementAt), and whether the PREPARE of the
// operation it stopped at is what failed from @sqlgen_m (PrepareFailed).
type MySQLPreparer interface {
	Plan(op int, text string, limit int) (name string, prepare, ok bool)
}

// mysqlAutocommitCheck fails (1242, a subquery of two rows) in a session with autocommit off, and does nothing
// otherwise. MariaDB does not evaluate the subquery of a DO.
const mysqlAutocommitCheck = "SET @sqlgen_ac=(SELECT 1 UNION ALL SELECT 1 FROM DUAL WHERE @@autocommit=0);"

// Values of @sqlgen_p ahead of the operations of a batch in a transaction the caller began.
const (
	mysqlPosCheck    = -2 // the check that the transaction is open
	mysqlPosPreamble = -3 // statement j of the preamble is mysqlPosPreamble-j
)

type sumKind uint8

const (
	sumFail    sumKind = iota // @sqlgen_f
	sumCount                  // @sqlgen_n<op>
	sumCond                   // @sqlgen_c<CondID> of op.Decorators.ProduceCond
	sumExtra                  // @sqlgen_c<CondID> of op.ExtraConds[extra]
	sumRef                    // @sqlgen_r: the ID of the unresolved forwarded value of a failed consumer
	sumLastID                 // @sqlgen_l<op>: the key the INSERT generated (ExecFuture.Result().LastInsertId())
	sumTryFail                // @sqlgen_t<op>: the state of Try block op, which catches a forwarded value
	sumTryRef                 // @sqlgen_u<op>: the ID of the forwarded value of a consumer block op caught
)

type sumCol struct {
	kind  sumKind
	op    int
	extra int
}

// MySQLBatch is a rendered MySQL-flavor batch.
type MySQLBatch struct {
	// SQL is the whole multi-statement text. PipelineOp.SQL of every operation is set to the part of it
	// that belongs to that operation.
	SQL string

	nOps     int
	own      bool // the batch begins and ends its own transaction
	sets     []int
	flags    []uint8 // per operation: opTrim, opSavepoint, opTrimVal, opNamed
	stmtAt   []int   // per operation: where its statement begins in SQL (StatementAt)
	extra    []uint8 // per operation (nil when none): hidden condition columns after the result's own
	prepared bool    // the end of the batch is a server-side prepared statement (sqlgen_s)
	resetsID bool    // an operation sets LAST_INSERT_ID() to mysqlNoID around its statement (writeLastIDReset)
	sum      []sumCol
	summary  string // the statement that selects the summary row ("" without one)

	// In a transaction the caller began: the number of preamble statements, the batch's number (InTx savepoint
	// names), the first operation with a savepoint (-1: none), and what the markers raised in place of ROLLBACK TO
	// SAVEPOINT begin with ("" where the server prepares that statement).
	pre         int
	batchNum    uint64
	firstSP     int
	guardMarker string
	// tryEnds, by block number, where the end of each Try block that may be undone stops the batch on a server
	// that cannot prepare ROLLBACK TO SAVEPOINT (raises); nil otherwise, and without blocks.
	tryEnds []mysqlTryEnd
	// tryMarker begins the text the end of each of those blocks prepares (mysqlTryMarker); "" when tryEnds is nil.
	tryMarker string
	tries     bool // the batch has Try blocks
	// prepMark begins the values of @sqlgen_m set around each PREPARE of the batch (PrepareFailed): a nonce of the
	// batch's own; args is the largest k of the @sqlgen_a<k> the batch sets (ArgVars).
	prepMark string
	args     int
	// clear sets to NULL every session variable that holds a value of the batch's arguments (ArgVars): the batch's
	// last statement, and its recovery's.
	clear string
}

// mysqlTryEnd is where the end of a Try block is in a batch: sets result sets come before it, and the batch goes
// on at SQL[resume:] once the block is undone (resume is 0 for a block that is never undone: none of its
// statements can fail it).
type mysqlTryEnd struct{ sets, resume int }

const (
	opTrim      uint8 = 1 << iota // the result set has the RETURNING counter as an extra column
	opSavepoint                   // a savepoint is taken right before the operation
	opTrimVal                     // the result set has a forwarded value's assignment as an extra column
	opNamed                       // the statement runs prepared on the connection (MySQLRenderOptions.Preparer)
	opPrepares                    // ... and the batch prepares it, right before its EXECUTE
)

// Named reports whether operation i runs as a statement prepared on the connection (MySQLPreparer): its PREPARE,
// if any, and its EXECUTE are where the literal statement would be.
func (m *MySQLBatch) Named(i int) bool { return m.flags[i]&opNamed != 0 }

// Prepares reports whether the batch prepares operation i's statement (PREPARE), right before its EXECUTE.
func (m *MySQLBatch) Prepares(i int) bool { return m.flags[i]&opPrepares != 0 }

// PrepareFailed reports whether mark (the value of @sqlgen_m read after the batch stopped at operation i) says that
// the PREPARE of operation i is the statement that failed: the statement right ahead of it sets @sqlgen_m to a value
// of its own, and the one right behind it to another; no other statement, operation or batch sets either.
func (m *MySQLBatch) PrepareFailed(i int, mark any) bool {
	var got string
	switch v := mark.(type) {
	case []byte:
		got = string(v)
	case string:
		got = v
	default:
		return false
	}
	return m.Prepares(i) && got == m.prepValue(i, false)
}

// HasPrepares reports whether the batch prepares any statement (Prepares).
func (m *MySQLBatch) HasPrepares() bool { return m.prepMark != "" }

// prepValue is what @sqlgen_m is set to right ahead of (ran false) or right behind (ran true) operation i's PREPARE.
func (m *MySQLBatch) prepValue(i int, ran bool) string {
	v := m.prepMark + strconv.Itoa(i)
	if ran {
		v += "+"
	}
	return v
}

// ArgVars returns the largest k of the @sqlgen_a<k> variables the batch sets (0: none). The end of the batch sets
// them back to NULL, and the forwarded values (@sqlgen_v<id>) with them, so that no argument value outlives the
// batch in the session; so does its recovery (RecoverySQL). A batch that stops where a driver goes on with another
// text (StatementAt) leaves them to that one (MySQLRenderOptions.ClearArgs).
func (m *MySQLBatch) ArgVars() int { return m.args }

// StatementAt returns where operation i's statement (or its PREPARE, SET of the values and EXECUTE) begins in SQL.
// Everything of the operation ahead of it has run when the batch stops there, and nothing of it: a batch rendered
// again without a preparer goes on from that point of its own text with the same effect as this one's.
func (m *MySQLBatch) StatementAt(i int) int { return m.stmtAt[i] }

// ResultSetOps returns the indices of the operations whose rows the server returns, in the order of the
// result sets that carry them. The summary row (if HasSummary) is the result set after the last of them.
func (m *MySQLBatch) ResultSetOps() []int { return m.sets }

// TrimColumns returns how many columns the result set of operation i has beyond the operation's own (the
// counter that tells how many rows a RETURNING statement returned, the assignment that records a
// forwarded value). They are the last columns; drop them.
func (m *MySQLBatch) TrimColumns(i int) int {
	n := 0
	if i < len(m.extra) {
		n += int(m.extra[i])
	}
	if m.flags[i]&opTrim != 0 {
		n++
	}
	if m.flags[i]&opTrimVal != 0 {
		n++
	}
	return n
}

// setExtraTrim records that the result set of operation i has n hidden columns after its own.
func (m *MySQLBatch) setExtraTrim(i, n int) {
	if m.extra == nil {
		m.extra = make([]uint8, m.nOps)
	}
	m.extra[i] = uint8(n)
}

// HasSummary reports whether the batch ends with the summary row.
func (m *MySQLBatch) HasSummary() bool { return len(m.sum) > 0 }

// SummaryLen is the number of columns of the summary row.
func (m *MySQLBatch) SummaryLen() int { return len(m.sum) }

// CommitPos is the value @sqlgen_p has while the end of the batch runs: the COMMIT of an own-transaction batch; in a
// transaction the caller began, the undoing of a failed assertion and the summary. -1 is the value before the first operation
// (BEGIN), and 0..n-1 are the operations; a batch in a transaction the caller began has lower values ahead of
// those (PreambleDone, NotInTx).
func (m *MySQLBatch) CommitPos() int { return m.nOps }

// OwnsTx reports whether the batch begins and ends a transaction of its own.
func (m *MySQLBatch) OwnsTx() bool { return m.own }

// UsesPrepare reports whether the batch ends through a server-side prepared statement (it has a guard that can
// fail), which a failure of that end leaves behind.
func (m *MySQLBatch) UsesPrepare() bool { return m.prepared }

// HasTryBlocks reports whether the batch runs Try blocks. The end of each is a server-side prepared statement
// too, which a failure of it may leave behind.
func (m *MySQLBatch) HasTryBlocks() bool { return m.tries }

// NotInTx reports whether p, the value @sqlgen_p had when the batch failed, says that its check found no
// transaction open: the server had rolled the caller's back on its own, and nothing of the batch ran.
func (m *MySQLBatch) NotInTx(p int) bool { return !m.own && p == mysqlPosCheck }

// PreambleDone returns how many statements of the batch's preamble the server completed, given p, the value
// @sqlgen_p had when the batch failed.
func (m *MySQLBatch) PreambleDone(p int) int {
	switch {
	case p >= -1:
		return m.pre
	case p <= mysqlPosPreamble:
		return min(mysqlPosPreamble-p, m.pre)
	}
	return 0
}

// GuardRaised reports whether a server error of a batch in a transaction the caller began is the marker that
// its end raised in place of ROLLBACK TO SAVEPOINT (a server that cannot prepare that statement), and for which
// operation: its assertion failed, and InTxRecovery(op) undoes it. The marker names an operation that has a
// savepoint; nothing else the server quotes holds the batch's nonce (mysqlTryEndOf).
func (m *MySQLBatch) GuardRaised(number uint16, message string) (op int, ok bool) {
	if number != mysqlErrSyntax || m.guardMarker == "" {
		return 0, false
	}
	op, ok = mysqlTryEndOf(message, m.guardMarker)
	if !ok || op >= m.nOps || m.flags[op]&opSavepoint == 0 {
		return 0, false
	}
	return op, true
}

// RecoverySQL is what a driver sends once the batch failed with a server error, to leave the connection clean and
// learn what happened: raised < 0 after any error but a raised guard, raised = op after GuardRaised.
//
//   - Own transaction: ROLLBACK, then SELECT @sqlgen_p (the operation that failed).
//   - In a transaction the caller began: SELECT @sqlgen_p,@sqlgen_b (RecoveryRan says whether the second names this
//     batch); the transaction is left as the error left it, as on the sequential path, with the savepoints the
//     batch had taken (named by Batch: never reused).
//   - A raised guard: ROLLBACK TO SAVEPOINT of the operation, RELEASE of the batch's first savepoint, and the
//     summary row (Apply), whose reading confirms that both ran.
//
// A batch whose end is a prepared statement deallocates it last; a failure there with error 1243 (TiDB: 8111, an
// unknown prepared statement) only says that there was none left, and stops the recovery: it comes last. Every
// recovery sets to NULL the session variables that hold argument values, as the batch's end would have (ArgVars).
func (m *MySQLBatch) RecoverySQL(raised int) string {
	if raised >= 0 {
		return "ROLLBACK TO SAVEPOINT " + m.savepointName(raised) + ";RELEASE SAVEPOINT " + m.savepointName(m.firstSP) +
			";" + m.summary + m.clear
	}
	q := "SELECT @sqlgen_p;"
	if m.own {
		q = "ROLLBACK;" + q
	} else {
		q = "SELECT @sqlgen_p,@sqlgen_b;" // RecoveryRan
	}
	if m.resetsID {
		q += mysqlRestoreID // the statement that failed may be one an operation's reset is around
	}
	q += m.clear
	if m.prepared || m.tries {
		q += "DEALLOCATE PREPARE sqlgen_s;"
	}
	return q
}

// RecoveryRan reports whether b, the second column of the recovery of a batch in a transaction the caller began,
// says that the batch began to run. A server that refuses the whole text before running any of it (TiDB parses all
// of it first) leaves @sqlgen_b as the connection's previous batch left it: then nothing of this batch ran.
func (m *MySQLBatch) RecoveryRan(b any) bool {
	n, ok := summaryInt(b)
	return ok && n >= 0 && uint64(n) == m.batchNum
}

// savepointName names the savepoint taken before operation i of a batch in a transaction the caller began. The
// names start like every savepoint of sqlgen's (DOCS, nested transactions) and differ from the others.
func (m *MySQLBatch) savepointName(i int) string {
	return "sqlgen_sp_a" + strconv.FormatUint(m.batchNum, 10) + "_" + strconv.Itoa(i)
}

// Apply feeds the summary row to the operations: affected-row counts, recorded conditions, and the
// first failed guard. For a failed guard it returns the index of the operation and the error the
// sequential path returns (op.AbortErr, or an *AssertionError with the row count), which it also stores
// in op.Err; otherwise (-1, nil). row holds the columns of the summary row.
func (m *MySQLBatch) Apply(ops []PipelineOp, row []any) (failed int, err error) {
	if len(row) != len(m.sum) {
		return -1, fmt.Errorf("sqlgen: summary row has %d columns, want %d", len(row), len(m.sum))
	}
	failed = -1
	refID := 0
	var caught []int64 // the state of a block that catches a forwarded value, followed by its value's ID
	for i, c := range m.sum {
		v, ok := summaryInt(row[i])
		if !ok {
			return -1, fmt.Errorf("sqlgen: summary column %d is %v, want an integer", i, row[i])
		}
		switch c.kind {
		case sumTryFail, sumTryRef:
			caught = append(caught, v)
		case sumRef:
			refID = int(v)
		case sumFail:
			failed = int(v)
		case sumCount:
			if op := &ops[c.op]; !op.HasResultCols {
				op.RowCount = v
			}
		case sumLastID:
			ops[c.op].lastID, ops[c.op].lastIDKnown = v, true
		case sumCond:
			ops[c.op].CondVal, ops[c.op].CondSet = v != 0, true
		case sumExtra:
			ec := &ops[c.op].ExtraConds[c.extra]
			ec.Val, ec.Set = v != 0, true
		}
	}
	// A block caught an unresolved forwarded value: the consumer reports it (its verdict, which the runtime's walk
	// reads), and the batch went on.
	for k := 0; k+1 < len(caught); k += 2 {
		state := caught[k]
		switch {
		case state >= int64(len(ops)) && state < 2*int64(len(ops)):
			if _, err := m.refFailed(ops, row, int(state)-len(ops), int(caught[k+1])); err != nil {
				return -1, err
			}
		case state < tryNotRunState || state >= int64(len(ops)):
			return -1, fmt.Errorf("sqlgen: summary gives a Try block the state %d of %d operations", state, len(ops))
		}
	}
	if failed < 0 {
		return -1, nil
	}
	if failed >= len(ops) && failed < 2*len(ops) {
		// A consumer whose forwarded value is unresolved (it did not run): failed is len(ops) + its index.
		failed -= len(ops)
		aerr, err := m.refFailed(ops, row, failed, refID)
		if err != nil {
			return -1, err
		}
		return failed, aerr
	}
	if failed >= len(ops) {
		return -1, fmt.Errorf("sqlgen: summary names operation %d of %d as failed", failed, len(ops))
	}
	op := &ops[failed]
	if op.Decorators.IsAbort {
		op.Err = op.AbortErr
		return failed, op.AbortErr
	}
	aerr := &AssertionError{Statement: op.stmtName(), Package: op.pkgName(), Op: op.opIdx, Label: op.label, Want: op.Decorators.AssertRows}
	for i, c := range m.sum {
		if c.kind == sumCount && c.op == failed {
			if n, ok := summaryInt(row[i]); ok {
				if op.IsSingleRow {
					n = min(n, 1)
				}
				aerr.Got, aerr.GotKnown = n, true
			}
		}
	}
	op.Err = aerr
	return failed, aerr
}

// refFailed stores in operation i of ops, a consumer of the forwarded value with the ID refID that the summary
// row says is unresolved, the *ArgError the sequential path returns, and returns it.
func (m *MySQLBatch) refFailed(ops []PipelineOp, row []any, i, refID int) (*ArgError, error) {
	op := &ops[i]
	r := op.refByID(refID)
	if r == nil {
		return nil, fmt.Errorf("sqlgen: summary names forwarded value %d, which operation %d does not use", refID, i)
	}
	var got int64
	known := false
	if j := opIndex(ops, r.op); j >= 0 {
		for k, c := range m.sum {
			if c.kind == sumCount && c.op == j {
				got, known = summaryInt(row[k])
			}
		}
	}
	aerr := r.argError(op, got, known)
	op.Err = aerr
	return aerr, nil
}

// opIndex returns the index in ops of the operation op (a pointer to the pipeline's own copy), or -1.
func opIndex(ops []PipelineOp, op *PipelineOp) int {
	for j := range ops {
		if ops[j].opIdx == op.opIdx {
			return j
		}
	}
	return -1
}

func summaryInt(v any) (int64, bool) {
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

// mysqlBeginSQL renders the statements that begin the transaction of an own-transaction batch.
func mysqlBeginSQL(b *strings.Builder, o *sql.TxOptions) error {
	if o != nil {
		switch o.Isolation {
		case sql.LevelDefault:
		case sql.LevelReadUncommitted:
			b.WriteString("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;")
		case sql.LevelReadCommitted:
			b.WriteString("SET TRANSACTION ISOLATION LEVEL READ COMMITTED;")
		case sql.LevelRepeatableRead:
			b.WriteString("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
		case sql.LevelSerializable:
			b.WriteString("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;")
		default:
			return NotApplicable(FallbackTxOptions, "isolation level %v has no MySQL equivalent", o.Isolation)
		}
	}
	b.WriteString("START TRANSACTION")
	if o != nil && o.ReadOnly {
		b.WriteString(" READ ONLY")
	}
	b.WriteByte(';')
	return nil
}

// condCounts reports, for an operation, whether its row count must be recorded server-side and how many
// ColPred leaves its conditions evaluate over a second copy of the statement.
func (op *PipelineOp) mysqlNeedsCount() bool {
	return !op.HasResultCols || op.Decorators.guarded()
}

type mysqlBatchRender struct {
	b      strings.Builder
	sb     strings.Builder // the text of a statement to prepare (statement)
	o      *MySQLRenderOptions
	ops    []PipelineOp
	args   [][]any
	batch  *MySQLBatch
	numBuf [24]byte
	spans  []int // start, end of every operation's SQL in the final text
	cur    streamCursor
	my     mysqlCursor
	st     mysqlArgs
	// failGate: an operation rendered so far may have failed an assertion or aborted (mysqlCursor.failGate).
	failGate bool
	// tr are the Try blocks of the batch (nil: none), at where the operation being rendered was queued, and
	// scope the condition of at (mysqlScope).
	tr    *tries
	at    blockRef
	scope string
	// catches holds, by block number, the kinds of verdict each block catches (tryCatchesVerdict, tryCatchesRef);
	// next is the next operation of the batch renderTries renders.
	catches []uint8
	next    int
}

// op renders operation i, queued at r.at.
func (r *mysqlBatchRender) op(i int) error {
	op := &r.ops[i]
	r.spans[2*i] = r.b.Len()
	if op.nRefs > 0 {
		r.failGate = true // the consumer itself is gated on its own check
	}
	if err := r.renderOp(i, op, r.failGate); err != nil {
		return fmt.Errorf("%s: %w", opLabel(op), err)
	}
	r.spans[2*i+1] = r.b.Len()
	if op.Decorators.IsAbort || op.Decorators.AssertRows >= 0 {
		r.failGate = true
	}
	return nil
}

func (r *mysqlBatchRender) num(n int) { r.b.Write(strconv.AppendInt(r.numBuf[:0], int64(n), 10)) }

// undoFailedGuard writes the end of a batch in a transaction the caller began. @sqlgen_p becomes CommitPos, so that
// a failure of the end (the summary included) is not taken for one of the last operation. If operations took
// savepoints, the one whose assertion failed, if one did, is rolled back to its savepoint (or, on a server that does
// not prepare ROLLBACK TO SAVEPOINT, a marker naming it stops the batch: GuardRaised), then the batch's first
// savepoint is released, and every later one with it.
func (r *mysqlBatchRender) undoFailedGuard() {
	m := r.batch
	r.b.WriteString("SET @sqlgen_p=")
	r.num(m.nOps)
	r.b.WriteByte(';')
	m.firstSP = slices.IndexFunc(m.flags, func(f uint8) bool { return f&opSavepoint != 0 })
	if m.firstSP < 0 {
		return
	}
	if !r.o.Flavor.PreparesSavepoints {
		m.guardMarker = newMySQLTryMarker()
	}
	r.b.WriteString("SET @sqlgen_q=CASE @sqlgen_f")
	for i, f := range m.flags {
		if f&opSavepoint == 0 {
			continue
		}
		r.b.WriteString(" WHEN ")
		r.num(i)
		r.b.WriteString(" THEN '")
		if m.guardMarker != "" {
			r.b.WriteString(m.guardMarker)
			r.num(i)
		} else {
			r.b.WriteString("ROLLBACK TO SAVEPOINT " + m.savepointName(i))
		}
		r.b.WriteByte('\'')
	}
	r.b.WriteString(" ELSE 'DO 0' END;PREPARE sqlgen_s FROM @sqlgen_q;EXECUTE sqlgen_s;DEALLOCATE PREPARE sqlgen_s;")
	r.b.WriteString("RELEASE SAVEPOINT " + m.savepointName(m.firstSP) + ";")
	m.prepared = true
}

// RenderMySQLBatch renders ops as one multi-statement text for WireFlavorMySQL and sets op.SQL of every
// operation to its part of it. Nothing is executed. An error wraps ErrWireNotApplicable: the batch cannot
// be expressed for this flavor (an argument that cannot be inlined, RETURNING without support, a
// transaction option without equivalent) and the caller must not send anything.
func RenderMySQLBatch(ops []PipelineOp, o MySQLRenderOptions) (*MySQLBatch, error) {
	if o.Flavor == nil {
		return nil, errors.New("sqlgen: RenderMySQLBatch needs a MySQLFlavor")
	}
	r := &mysqlBatchRender{
		o:   &o,
		ops: ops,
		batch: &MySQLBatch{
			nOps:     len(ops),
			own:      !o.InTx,
			flags:    make([]uint8, len(ops)),
			stmtAt:   make([]int, len(ops)),
			batchNum: o.Batch,
			firstSP:  -1,
		},
	}
	if !o.InTx && len(o.Preamble) > 0 {
		return nil, errors.New("sqlgen: a preamble needs a transaction the caller began (MySQLRenderOptions.InTx)")
	}
	// Reduce the arguments first: it validates them (nothing is rendered for a batch that cannot be
	// sent) and lets the estimate know the literal sizes.
	r.args = make([][]any, len(ops))
	r.spans = make([]int, 2*len(ops))
	est := 1024
	if len(ops) > 0 && ops[0].tries != nil {
		if o.InTx {
			return nil, NotApplicable(FallbackTry, "Try blocks in a transaction the caller began on the MySQL flavor")
		}
		r.tr = ops[0].tries
		r.batch.tries = true
		est += estimateMySQLTryBytes(r.tr)
	}
	for i := range ops {
		a, err := o.Flavor.normalize(ops[i].Args)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", opLabel(&ops[i]), err)
		}
		r.args[i] = a
		est += estimateMySQLOpBytes(o.Flavor, &ops[i], a)
	}
	r.b.Grow(est)

	hasFail, hasRefs := false, false
	nSum := 2 // the failed guard, the unresolved forwarded value
	for i := range ops {
		nSum++ // the row count
		if ops[i].Desc != nil && !ops[i].HasResultCols && (ops[i].Desc.StmtVerb == VerbInsert || ops[i].Desc.StmtVerb == VerbOther) {
			nSum++ // the generated key
		}
		if ops[i].Decorators.ProduceCond != nil {
			nSum += 1 + len(ops[i].Decorators.ExtraConds)
		}
		if ops[i].Decorators.IsAbort || ops[i].Decorators.AssertRows >= 0 || ops[i].nRefs > 0 {
			hasFail = true
		}
		if ops[i].nRefs > 0 || len(ops[i].Decorators.ValRecs) > 0 {
			if !o.Flavor.Forwarding {
				return nil, NotApplicable(FallbackServer, "%s: the server does not run what forwarded values are made of", opLabel(&ops[i]))
			}
			hasRefs = hasRefs || ops[i].nRefs > 0
		}
	}
	r.batch.sum = make([]sumCol, 0, nSum)
	if o.InTx {
		// The batch first refuses a session with autocommit off (1242): there SAVEPOINT would begin a transaction
		// of its own, so the check below would pass after the server rolled the caller's back. Nothing has run then,
		// and @sqlgen_b still names an earlier batch: the recovery sees a batch the server refused as a whole, as it
		// does when TiDB refuses a text it parses before running any of it, and the pipeline runs sequentially.
		// @sqlgen_b names the batch, so that its recovery tells those from a batch that ran up to @sqlgen_p.
		r.b.WriteString(mysqlAutocommitCheck)
		// One statement sets both, so that no failure leaves @sqlgen_p of an earlier batch behind @sqlgen_b of this one.
		r.b.WriteString("SET @sqlgen_b=")
		r.b.Write(strconv.AppendUint(r.numBuf[:0], o.Batch, 10))
		r.b.WriteString(",@sqlgen_p=")
		r.num(mysqlPosCheck)
		r.b.WriteString(";SAVEPOINT sqlgen_sp_tx;RELEASE SAVEPOINT sqlgen_sp_tx;")
		for j, s := range o.Preamble {
			r.b.WriteString("SET @sqlgen_p=")
			r.num(mysqlPosPreamble - j)
			r.b.WriteByte(';')
			r.b.WriteString(s)
			r.b.WriteByte(';')
		}
		r.batch.pre = len(o.Preamble)
	}
	r.b.WriteString("SET @sqlgen_p=-1;")
	if hasFail {
		r.b.WriteString("SET @sqlgen_f=-1;")
		r.batch.sum = append(r.batch.sum, sumCol{kind: sumFail})
	}
	if hasRefs {
		r.b.WriteString("SET @sqlgen_r=0;")
		r.batch.sum = append(r.batch.sum, sumCol{kind: sumRef})
	}
	if r.batch.own {
		if err := mysqlBeginSQL(&r.b, o.TxOpts); err != nil {
			return nil, err
		}
	}

	if r.tr == nil {
		for i := range ops {
			if err := r.op(i); err != nil {
				return nil, err
			}
		}
	} else if err := r.renderTries(); err != nil {
		return nil, err
	}

	if r.batch.own {
		r.b.WriteString("SET @sqlgen_p=")
		r.num(len(ops))
		r.b.WriteByte(';')
		if hasFail {
			r.batch.prepared = true
			r.b.WriteString("SET @sqlgen_q=IF(@sqlgen_f<0,'COMMIT','ROLLBACK');PREPARE sqlgen_s FROM @sqlgen_q;EXECUTE sqlgen_s;DEALLOCATE PREPARE sqlgen_s;")
		} else {
			r.b.WriteString("COMMIT;")
		}
	} else {
		r.undoFailedGuard()
	}
	sumAt := r.b.Len()
	if len(r.batch.sum) > 0 {
		r.b.WriteString("SELECT ")
		for i, c := range r.batch.sum {
			if i > 0 {
				r.b.WriteByte(',')
			}
			switch c.kind {
			case sumFail:
				r.b.WriteString("@sqlgen_f")
			case sumCount:
				r.b.WriteString("@sqlgen_n")
				r.num(c.op)
			case sumCond:
				r.b.WriteString("@sqlgen_c")
				r.num(ops[c.op].Decorators.CondID)
			case sumExtra:
				r.b.WriteString("@sqlgen_c")
				r.num(ops[c.op].ExtraConds[c.extra].CondID)
			case sumRef:
				r.b.WriteString("@sqlgen_r")
			case sumTryFail:
				r.b.WriteString(mysqlTryVar('t', c.op))
			case sumTryRef:
				r.b.WriteString(mysqlTryVar('u', c.op))
			case sumLastID:
				if c.extra > 0 {
					r.b.WriteString("@sqlgen_v")
					r.num(c.extra)
				} else {
					r.b.WriteString("@sqlgen_l")
					r.num(c.op)
				}
			}
		}
		r.b.WriteByte(';')
	}
	r.batch.summary = r.b.String()[sumAt:]
	r.clearValues(ops)
	r.b.WriteString(r.batch.clear)
	r.batch.SQL = r.b.String()
	for i := range ops {
		ops[i].SQL = r.batch.SQL[r.spans[2*i]:r.spans[2*i+1]]
	}
	return r.batch, nil
}
