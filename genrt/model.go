package genrt

// The data model the parts of the package share: statement descriptors (what generated code registers), the
// queued operations of a pipeline with their render input and decorators, and the conditions over them.
// What is done with them lives with each concern.

import (
	"context"
	"database/sql"
	"strconv"
	"sync/atomic"
)

// Dialect specifies the SQL parameter placeholder format.
type Dialect uint8

const (
	// DialectQuestion emits question-mark placeholders (?, ?, ...).
	DialectQuestion Dialect = iota
	// DialectDollar emits positional placeholders ($1, $2, ...).
	DialectDollar
)

// Engine is the database engine a generated package targets (the dialect: key of sqlgen.yaml). It fixes
// the placeholder Dialect. The engine of a pipeline is fixed when the pipeline is created or, for a pipeline
// of a sqlgen.DB, by the first operation queued on it. Operations and composed queries of a package generated
// for another engine fail with ErrInvalidArgument.
type Engine uint8

// The engines of the dialect: key of sqlgen.yaml. The zero Engine is not an engine.
const (
	EnginePostgres Engine = iota + 1
	EngineCockroachDB
	EngineMySQL
	EngineMariaDB
	EngineSQLite
)

// dialect returns the placeholder style of e.
func (e Engine) dialect() Dialect {
	if e == EnginePostgres || e == EngineCockroachDB {
		return DialectDollar
	}
	return DialectQuestion
}

// String returns the sqlgen.yaml dialect name of e.
func (e Engine) String() string {
	switch e {
	case EnginePostgres:
		return "postgres"
	case EngineCockroachDB:
		return "cockroachdb"
	case EngineMySQL:
		return "mysql"
	case EngineMariaDB:
		return "mariadb"
	case EngineSQLite:
		return "sqlite"
	}
	return "engine(" + strconv.Itoa(int(e)) + ")"
}

// StmtVerb identifies the top-level SQL DML/DQL verb of a statement.
type StmtVerb uint8

const (
	VerbOther StmtVerb = iota
	VerbSelect
	VerbInsert
	VerbUpdate
	VerbDelete
)

// Ungatable classifies the shape of a statement by whether the runtime can gate it: send it in a single-round-trip
// batch so that it does nothing when its gates are false (an If arm that is not taken; on the MySQL flavor also a
// Try block's state, or an earlier failed assertion), with the plain statement's meaning when they are true. The
// generator places the gates (the Slot kinds of the branch guards) and says here why a statement has no sound
// place for them; such a statement, gated, sends its pipeline down the sequential path (FallbackStatement).
type Ungatable uint8

const (
	GateOK                     Ungatable = iota // the gates have a sound place: a SELECT, an INSERT ... VALUES, an UPDATE, a DELETE
	UngatableStatement                          // not a SELECT, INSERT, UPDATE or DELETE: REPLACE, MERGE, UPSERT, CALL, ...
	UngatableInsertRows                         // an INSERT whose rows are not exactly one VALUES list: a query (SELECT, (SELECT ...), UNION, WITH, TABLE), SET, DEFAULT VALUES, several literal rows
	UngatableInsertValue                        // DEFAULT, (MySQL) a column of the row, or (DialectDollar) an untyped literal among the rows of a multi-row INSERT
	UngatableInsertTail                         // the VALUES list is followed by what INSERT ... SELECT cannot carry: a row alias (AS new)
	UngatableClauseInBlock                      // an UPDATE / DELETE whose WHERE, ORDER BY, LIMIT or RETURNING is in an optional block
	UngatableDataModCTE                         // a data-modifying WITH (DialectDollar), whose CTEs run whatever the statement's gates say
	UngatableExecutableComment                  // a MySQL executable comment (/*! ... */): SQL the generator does not read
	UngatableSelectInto                         // SELECT ... INTO: its gated form (wrapped, or a HAVING after INTO) is not valid
)

// String says why a statement of shape u cannot be gated ("" for GateOK).
func (u Ungatable) String() string {
	switch u {
	case GateOK:
		return ""
	case UngatableStatement:
		return "a statement that is not a SELECT, INSERT, UPDATE or DELETE (REPLACE, MERGE, UPSERT, CALL, CREATE, EXPLAIN, ...) has no place for gates"
	case UngatableInsertRows:
		return "an INSERT whose rows are not exactly one VALUES list the runtime can gate (a query: INSERT ... SELECT, (SELECT ...), UNION, WITH, TABLE; INSERT ... SET, DEFAULT VALUES, several literal rows)"
	case UngatableInsertValue:
		return "an INSERT with a DEFAULT value, a value naming a column of the row (MySQL) or an untyped literal among its rows, which its gated form (INSERT ... SELECT) cannot carry"
	case UngatableInsertTail:
		return "an INSERT whose VALUES list is followed by text its gated form (INSERT ... SELECT) cannot carry (a row alias VALUES (...) AS new, another row, an optional block)"
	case UngatableClauseInBlock:
		return "an UPDATE or DELETE with its WHERE, ORDER BY, LIMIT or RETURNING in an optional block, which the gates cannot precede"
	case UngatableDataModCTE:
		return "a statement with a data-modifying WITH, whose CTEs run whether or not the gates hold"
	case UngatableExecutableComment:
		return "a statement with a MySQL executable comment (/*! ... */), SQL the generator does not read and the gates could not be placed around"
	case UngatableSelectInto:
		return "a SELECT ... INTO, which has no gated form (a derived table cannot hold it, and nothing may follow its INTO)"
	}
	return "ungatable(" + strconv.Itoa(int(u)) + ")"
}

// SlotKind identifies a dynamic placeholder or structural directive in a QueryDescriptor.
type SlotKind uint8

const (
	SlotScalar                 SlotKind = iota // ? or $N
	SlotSlice                                  // ?, ? or $N, $N+1
	SlotTupleSlice                             // (?, ?), (?, ?)
	SlotQuery                                  // Composed sqlgen.Query
	SlotSelectCols                             // Dynamic SELECT column projection (ColMask)
	SlotOptBlock                               // Optional block {?Name: ...} (FlagMask)
	SlotSeek                                   // Keyset pagination WHERE predicate
	SlotOrder                                  // Custom multi-column ORDER BY
	SlotBranchGuardOpen                        // "(" + gates + ") AND (" after WHERE in UPDATE/DELETE
	SlotBranchGuardClose                       // ")" at end of WHERE in UPDATE/DELETE
	SlotBranchGuardWhere                       // " WHERE " + gates in UPDATE/DELETE without WHERE
	SlotInsertValuesOpen                       // "VALUES (" or "SELECT "
	SlotInsertValuesClose                      // ")" or " FROM (SELECT 1) AS _sqlgen_dual WHERE " + gates
	SlotInsertTupleValuesOpen                  // "VALUES " or "WITH _sqlgen_v AS (VALUES "
	SlotInsertTupleValuesClose                 // "" or ") SELECT * FROM _sqlgen_v WHERE " + gates
	// SlotColPreds marks the end of the top-level output column list (SELECT or RETURNING) of a statement
	// whose rows a condition predicate can be added to: one more column per RenderInput.ColPreds entry.
	SlotColPreds
	// SlotSelectGuardOpen / Close / Having carry the branch gates of a gated top-level SELECT in its own
	// HAVING clause on the MySQL flavor, so that no derived table (whose ORDER BY MariaDB and TiDB do not
	// keep) is needed: Open follows the statement's own top-level HAVING ("(" + gates + ") AND ("), Close
	// ends that HAVING (")"), Having adds the clause (" HAVING " + gates + " ") where the statement has
	// none, before WINDOW / ORDER BY / LIMIT / FOR / ... . MySQL applies a HAVING without GROUP BY to every
	// row (and to the single row of an aggregate). They write nothing on every other path.
	SlotSelectGuardOpen
	SlotSelectGuardClose
	SlotSelectGuardHaving
)

// TupleDescriptor describes the SQL template of a single tuple in a SlotTupleSlice.
type TupleDescriptor struct {
	Segments  []string // len(Segments) == NumFields + 1
	NumFields int
}

// Slot represents a single dynamic expansion site in a QueryDescriptor.
type Slot struct {
	Kind    SlotKind
	FlagBit uint8
	Tuple   *TupleDescriptor
	Inner   *QueryDescriptor
}

// QueryDescriptor holds the pre-parsed static SQL segments and dynamic slots for a statement. Generated
// code creates each one with RegisterDescriptor.
type QueryDescriptor struct {
	Name string // statement name, used in diagnostics
	// Package is the name of the generated package the statement belongs to (its package: key); with Name it
	// identifies the statement in an error, so that a failure in a pipeline that queues the statements of several
	// packages names the package that owns it. Set by the generator.
	Package string
	// StmtID identifies the statement in the statement caches. RegisterDescriptor assigns it from a
	// process-wide counter, so statements of independently generated packages never share an id: every
	// cache key and every composed-query shape tag is built from it.
	StmtID    uint32
	engine    Engine // set by RegisterDescriptor; zero only for descriptors built by hand in tests
	StmtVerb  StmtVerb
	StaticSQL string
	// Ungatable says why the statement has no sound gated form (GateOK: it has one). Set by the generator.
	Ungatable Ungatable
	// NotChunked says why the statement's own method never chunks its collections ("it binds more than
	// one collection ...", "it uses GROUP BY"): the Reason of the *CollectionTooLargeError of a call whose arguments
	// pass the engine's parameter limit. Empty for a statement without a collection or a composed query, and
	// for one its method chunks. Set by the generator.
	NotChunked     string
	Segments       []string // len(Segments) == len(Slots) + 1
	Slots          []Slot
	SelectColExprs []string
	OrderCols      []string
	// OrderSQL: what ORDER BY writes for each OrderCols entry when that is not the name itself: the qualified
	// name of an unaliased column ("a.grp" for the output column grp), which SQLite cannot tell from the
	// "grp" of another joined table. Empty when OrderCols already is that.
	OrderSQL []string
	// SeekExprs: the SQL each OrderCols entry stands for in the WHERE clause of a keyset predicate (the
	// select-list expression of the column, where OrderCols names the column as ORDER BY reads it: a WHERE
	// clause cannot read an output alias). Empty when OrderCols already is that.
	SeekExprs []string
	// ResultCols are the names of the output columns of a kind-one statement, and ResultExpr the
	// expression of the column when there is exactly one (what RowFuture.Arg forwards).
	ResultCols   []string
	ResultExpr   string
	HasReturning bool
	// DataModCTE: a CTE of the statement's top-level WITH is an INSERT, UPDATE, DELETE, MERGE or UPSERT.
	// PostgreSQL, CockroachDB and YugabyteDB accept such a WITH only at the top level of a statement, and run
	// it whether or not the statement reads it: the wrapper of the PostgreSQL flavor (an assertion, a recorded
	// condition or value) hoists the CTE list into its own WITH (HoistWith), and the statement cannot be gated
	// at all (UngatableDataModCTE). Set by the generator for the $N dialect.
	DataModCTE bool
	// HoistWith: the CTE list of the top-level WITH can be cut out of the statement. It ends in segment
	// WithSeg right after offset WithEnd (just past the closing parenthesis of the last CTE), and the
	// statement proper starts at offset WithMain of that segment. False when a CTE is named like one of the
	// wrapper's (_sqlgen_...) or an optional block sits among the CTEs.
	HoistWith                  bool
	WithSeg, WithEnd, WithMain int
	// TopOrderBy: the statement has a top-level ORDER BY, which a derived table around it would not keep.
	TopOrderBy bool
	// SortKeys / SortKeyMods: the sort keys of the statement's top-level ORDER BY, as select-list
	// expressions, so that the PostgreSQL flavor can restore that order outside a wrapper (a derived table
	// for its branch gates, the guard CTE for an assertion or a recorded condition / value), whose row
	// order SQL leaves unspecified (CockroachDB does not keep it). ", <key j> AS _sqlgen_k<j>" is written at
	// its SlotColPreds and the wrapper ends with "ORDER BY <alias>._sqlgen_k<j> <modifiers>, ...": the
	// statement still sorts and limits as written (a top-N sort stays one), the wrapper only re-sorts the
	// rows it returns. For a static ORDER BY SortKeyMods holds each item's modifiers (ASC / DESC / NULLS
	// / USING, "" for none), one per key; for an ORDER BY that is one sqlgen.Order directive it is empty,
	// the keys are the expressions of the OrderCols entries and the operation's OrderSpec gives the
	// directions. The generator sets them only when the keys provably sort like the statement's ORDER BY
	// (output aliases replaced by their expressions; no ordinal position, parameter, DISTINCT or compound
	// statement); a wrapped ordered SELECT without them runs on the sequential path.
	SortKeys    []string
	SortKeyMods []string
	NumSlices   int
	NumTuples   int
	NumSubs     int
	// readsLastID caches readsLastInsertID (0: not computed, 1: no, 2: yes).
	readsLastID atomic.Uint32
}

// BranchGate represents an enclosing Pipeline.If condition gate on a PipelineOp.
type BranchGate struct {
	CondID   int
	WantTrue bool
	Cond     *PipelineCond
}

// RenderInput carries the runtime shape coordinates needed to render a QueryDescriptor.
type RenderInput struct {
	ColMask     uint64
	FlagMask    uint64
	OrderSpec   Order
	HasSeek     bool
	SliceLens   []int
	TupleLens   []int
	Subs        []Query
	BranchGates []BranchGate
	// ColPreds are the condition predicates of a pipeline operation, rendered at SlotColPreds as extra
	// output columns "CASE WHEN (<SQL>) THEN 1 ELSE 0 END AS _sqlgen_wc<k>" (k from 1), after the
	// statement's own columns.
	ColPreds []ColPred
}

// ColPred is a condition predicate: a boolean SQL expression evaluated in the scope of the statement's
// output column list, with a PredMarker byte where each of the values of Args goes.
type ColPred struct {
	SQL  string
	Args []any
}

// OpDecorators describes pipeline assertions, condition producers, or aborts attached to an operation.
type OpDecorators struct {
	AssertRows  int64 // -1 when inactive
	IsAbort     bool
	ProduceCond *PipelineCond
	CondID      int
	// ExtraConds are further conditions over the same operation (a second If on the same future).
	// Rendered like ProduceCond, each recorded server-side under its own CondID. Pipeline.If keeps it in
	// step with PipelineOp.ExtraConds.
	ExtraConds []ProducedCond
	// LeafRecs record, server-side, the value of a leaf of a compound condition that is rooted in a LATER
	// operation (see PipelineCond.Recorded): this operation's statement evaluates the leaf over its own
	// rows and stores it under sqlgen.l<CondID>; the later statement combines the recorded values.
	// Val and Set of the entries are unused (nobody reads them back).
	LeafRecs []ProducedCond
	// ValRecs record, server-side, the values of this operation that later operations use as forwarded
	// arguments (RowFuture.Arg, ExecFuture.LastInsertIDArg).
	ValRecs []ValRec
	// tryRecord, set while renderPipelineBatch renders a pipeline with Try blocks, is 1 + the number of the
	// block that catches a failed assertion of the operation: the statement records the failure (try_wire.go)
	// instead of raising it. 0: the assertion raises its guard error.
	tryRecord int
}

// guarded reports whether the statement of an operation needs the WITH _sqlgen_op guard shape: an
// assertion, a condition that is recorded server-side, or the record of a leaf of someone else's
// compound condition. (ExtraConds only ever accompany a ProduceCond.)
func (d *OpDecorators) guarded() bool {
	return d.AssertRows >= 0 || d.ProduceCond != nil || len(d.LeafRecs) > 0 || len(d.ValRecs) > 0
}

// plain reports whether a batch sends the operation's statement as it is (its cached text, keyed by op.key):
// otherwise renderPipelineBatch renders a text of its own for the batch.
func (op *PipelineOp) plain() bool {
	return !op.Decorators.IsAbort &&
		!op.Decorators.guarded() &&
		len(op.Input.BranchGates) == 0 &&
		len(op.Input.ColPreds) == 0 &&
		op.nRefs == 0
}

// PipelineOp represents a single queued operation inside a Pipeline or PipelineTx.
type PipelineOp struct {
	opIdx int    // position in the pipeline's queue (AssertionError.Op)
	label string // set by the future's Label (AssertionError.Label)
	// argsRewritten is set when renderPipelineBatch replaced Args for the wire (condition arguments appended,
	// forwarded values removed); origArgs are the operation's own arguments, restored by dropCondArgs.
	origArgs      []any
	argsRewritten bool
	// countRows is set on a producer whose value is forwarded (RowFuture.Arg): the sequential path then counts
	// every row it returns, so that "more than one row" is detected as on the single-round-trip paths.
	countRows bool
	// unprepared is set on an operation of a pipeline whose view asked for no prepared statements
	// (WithPrepared(false)): it is never hot.
	unprepared bool
	// counted is set once touch counted a use of the statement for the cache's policy: a batch rendered again,
	// or run on the sequential path after a driver declined it, is the same use (peek).
	counted bool
	// renderCounted is set once hintRendered counted the use of the text rendered for the batch: a batch rendered
	// again for the same flush is the same use. (counted stays the plain statement's, for the sequential path.)
	renderCounted bool
	// renderHint is the cache that counts the text a driver that renders its batches itself renders for the
	// operation, when it is not plain (hintPipelineOps, RenderMySQLBatch); nil otherwise.
	renderHint *StmtCache
	// nRefs is the number of forwarded values among Args (BindForwarded).
	nRefs int
	// described is the cached description of the parameter types the operation was last rendered with, nil
	// when it needed none or they were described for that very batch.
	described  *paramShape
	stmtID     uint32
	Desc       *QueryDescriptor
	Input      RenderInput
	Decorators OpDecorators
	ExtraConds []ProducedCond
	key        VariantKey
	fastSlot   *atomic.Pointer[ManagedStmt]
	SQL        string
	Args       []any
	// Prepare, set by renderPipelineBatch on a driver marked with MarkInbandPreparer, is 0 for a statement
	// to run unprepared and, for a hot one, the number of statements a connection may keep prepared: the
	// driver prepares SQL in the batch that runs it and keeps at most that many.
	Prepare int
	// renderedSQL is the text renderPipelineBatch rendered for an operation that is not plain when SQL is that
	// text's replacement (it went stale, replaceStale); empty otherwise.
	renderedSQL string
	// Named is set by a driver that sent SQL as a statement prepared on the server, bound by name; the Trace of an
	// observed pipeline reports it (TraceStatement.Prepared).
	Named bool
	// CheckSQL, set by renderPipelineBatch (PostgreSQL flavor) on an operation that uses forwarded values,
	// is a statement the driver must send right before SQL, inside the same batch: it fails with a marked
	// error (TranslateWireError makes an *ArgError of it) when the operation would run and a forwarded value
	// is unresolved. Inside a transaction the caller began, take the operation's savepoint before it.
	CheckSQL string
	// Try is set by renderPipelineBatch (PostgreSQL flavor) in a pipeline with Try blocks, on an operation the
	// statements of the blocks travel with or whose verdicts a block catches (see WireTry); nil otherwise.
	Try *WireTry
	// tries are the Try blocks of the pipeline, set on every operation of one that has any when it runs:
	// RenderMySQLBatch lowers them (mysql_try.go). nil without blocks.
	tries *tries
	// colFail[k] is set when a row the statement returned had a value other than 1 in its condition column
	// _sqlgen_wc<k+1> (Input.ColPreds[k]); reset whenever the statement's rows are scanned again.
	colFail       []bool
	argBuf        *[]any
	HasResultCols bool
	IsSingleRow   bool
	// noOp marks an operation that has nothing to send: a statement whose multi-row VALUES collection was
	// empty (see QueueExecNoop). It never reaches a wire driver; its result is zero rows, no error.
	noOp bool
	// noOpDesc is the statement a multi-row NoOp stands for (Desc is nil: nothing is sent); conditions
	// declared on another statement are refused on it.
	noOpDesc     *QueryDescriptor
	execSeq      func(ctx context.Context, p *Pipeline, op *PipelineOp) error
	ScanWireRows func(rows *sql.Rows) (int64, error)
	OnSkipped    func()
	OnDone       func(rowCount int64, err error)
	AbortErr     error
	RowCount     int64
	// matched is, on the sequential path, the number of rows the statement of a producer matched (RowCount
	// of a one operation is at most 1): its value is forwarded only when that is exactly one.
	matched int64
	// lastID / lastIDKnown: the generated key of an INSERT that ran on the MySQL-family single-round-trip
	// path (read back in the batch's summary row), or 0 for a statement that generates none. Unknown (false)
	// where the path has no such value (the $N dialects).
	lastID      int64
	lastIDKnown bool
	Skipped     bool
	CondVal     bool
	CondSet     bool
	Err         error
	// overflowGuard is set by renderPipelineBatch for an operation whose guard was rendered for the
	// question dialect (SQLite, which the example suites use to simulate a wire driver): that dialect
	// cannot carry a marker in an error message, its guard is a constant integer overflow, and
	// TranslateWireError recognises that overflow instead of a marker.
	overflowGuard bool
	// queueErr is set on an operation queued after its pipeline ran (ErrPipelineRan): it never runs and
	// its future reports this error.
	queueErr error
}

// condKind identifies the type of boolean predicate in a PipelineCond AST.
type condKind uint8

const (
	condRowsEq condKind = iota
	condRowsGt
	condRowsGe
	condRowsLt
	condRowsLe
	condColPred
	condAnd
	condOr
	condNot
	condTryCommitted
	condTryRolledBack
)

// PipelineCond represents a composable boolean condition over a pipelined operation's result.
// Constructing PipelineCond values never performs string formatting or heap string builder allocations.
type PipelineCond struct {
	kind      condKind
	op        *PipelineOp
	threshold int64
	// col is the condition predicate of a condColPred leaf: the 1-based index into Op.Input.ColPreds,
	// whose value the operation's statement returns as its column _sqlgen_wc<col> (0: none, false).
	col   int
	left  *PipelineCond
	right *PipelineCond
	// block is the Try block of a condTryCommitted or condTryRolledBack leaf. No operation produces a
	// condition with such a leaf (OpDecorators.ProduceCond): its gates carry it, and its other leaves are
	// recorded by their operations.
	block *tryBlock
	// recorded is set only on the leaves of a condition bound by Pipeline.If whose operation is NOT the
	// operation that evaluates the condition (the latest one of a compound): it is the ID under which
	// that leaf's own operation recorded the leaf's value server-side (OpDecorators.LeafRecs). The
	// evaluating statement reads the recorded value instead of looking at its own rows.
	recorded int
}

// ProducedCond represents an additional boolean condition evaluated after a PipelineOp completes.
type ProducedCond struct {
	CondID int
	Cond   *PipelineCond
	// Val and Set are filled in by a wire driver that read the condition back from the server (as
	// PipelineOp.CondVal / CondSet are for the first condition). When Set is false the condition is
	// evaluated in Go after the results were scanned.
	Val, Set bool
}
