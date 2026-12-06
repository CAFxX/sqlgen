package rt

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// paramDescriber is the method set of wire.ParamDescriber: a PostgreSQL-flavor pipeliner that can tell the
// runtime which type the server gives each parameter of a statement.
type paramDescriber interface {
	DescribeParams(ctx context.Context, sqls []string) ([][]string, error)
}

// paramDescriberOf returns the connection's wire.ParamDescriber, or nil (see wirePipelinerOf).
func paramDescriberOf(driverConn any) paramDescriber {
	if w, ok := driverConn.(*pipelineConnWrapper); ok {
		d, _ := w.Conn.(paramDescriber)
		return d
	}
	d, _ := driverConn.(paramDescriber)
	return d
}

// maxParamTypeShapes bounds StmtCache.paramTypes; a full map is emptied (the next flush of each shape
// describes it again).
const maxParamTypeShapes = 4096

// paramShape is the cached description of one statement shape: its canonical plain statement (plainSQL) and
// the types the server gave its parameters. It is not modified once cached.
type paramShape struct {
	plain string
	types []string
}

func (c *StmtCache) lookupParamTypes(plain string) *paramShape {
	if c == nil {
		return nil
	}
	c.paramTypesMu.Lock()
	defer c.paramTypesMu.Unlock()
	return c.paramTypes[plain]
}

// storeParamTypes caches an answer that was asked for in epoch: one that arrives after descriptions were
// dropped may describe the schema of before.
func (c *StmtCache) storeParamTypes(epoch uint64, plain string, types []string) {
	if c == nil {
		return
	}
	c.paramTypesMu.Lock()
	defer c.paramTypesMu.Unlock()
	if epoch != c.paramEpoch {
		return
	}
	if c.paramTypes == nil || len(c.paramTypes) >= maxParamTypeShapes {
		c.paramTypes = make(map[string]*paramShape)
	}
	c.paramTypes[plain] = &paramShape{plain: plain, types: types}
}

// paramTypesEpoch is to be read before asking the server for a description.
func (c *StmtCache) paramTypesEpoch() uint64 {
	if c == nil {
		return 0
	}
	c.paramTypesMu.Lock()
	defer c.paramTypesMu.Unlock()
	return c.paramEpoch
}

// forgetParamTypes drops every cached parameter description (the schema they describe changed); the next
// flush of each shape describes it again.
func (c *StmtCache) forgetParamTypes() {
	c.paramTypesMu.Lock()
	defer c.paramTypesMu.Unlock()
	c.paramTypes = nil
	c.paramEpoch++
}

// doubtParamTypes drops the cached descriptions the single-round-trip batch ops cast with, when err, its
// failure, can come from one that a schema change made wrong: a data or type error (or a stale statement),
// not at COMMIT, whose outcome may be unknown, and not the caller's own Abort. Whatever comes next looks
// them up again. It returns the one the failed operation cast with, nil when that operation cast with none
// (or the driver names no operation): only a change of it can make running the batch again end otherwise.
func (c *StmtCache) doubtParamTypes(ops []PipelineOp, err error) *paramShape {
	var st interface{ SQLState() string }
	var commit *CommitError
	if c == nil || err == nil || errors.As(err, &commit) || errors.Is(err, ErrCommittedResultUnreadable) || !errors.As(err, &st) {
		return nil
	}
	if stale, _ := staleStatement(err); !stale && !strings.HasPrefix(st.SQLState(), "22") && !strings.HasPrefix(st.SQLState(), "42") {
		return nil
	}
	var doubted []*paramShape
	var failed *paramShape
	for i := range ops {
		if ops[i].Decorators.IsAbort && ops[i].AbortErr != nil && errors.Is(err, ops[i].AbortErr) {
			return nil
		}
		if s := ops[i].described; s != nil {
			doubted = append(doubted, s)
			if ops[i].Err != nil {
				failed = s
			}
		}
	}
	if len(doubted) == 0 {
		return nil
	}
	c.paramTypesMu.Lock()
	defer c.paramTypesMu.Unlock()
	c.paramEpoch++
	for _, s := range doubted {
		if c.paramTypes[s.plain] == s {
			delete(c.paramTypes, s.plain)
		}
	}
	return failed
}

// lookAgain describes the doubted statement on d, caches the answer and reports whether it differs: only
// then can running the batch again end otherwise.
func (c *StmtCache) lookAgain(ctx context.Context, d paramDescriber, doubted *paramShape) bool {
	if d == nil || doubted == nil {
		return false
	}
	epoch := c.paramTypesEpoch()
	got, err := d.DescribeParams(ctx, []string{doubted.plain})
	if err != nil || len(got) != 1 {
		return false
	}
	c.wireDescribes.Add(1)
	c.storeParamTypes(epoch, doubted.plain, got[0])
	return !slices.Equal(doubted.types, got[0])
}

// doubtError is the failure of a batch that ran in a transaction of sqlgen's, in an operation that cast
// with a cached parameter description that may be wrong. The aborted transaction cannot look it up again;
// the retry loop does, once the attempt is rolled back (describedAnew).
type doubtError struct {
	error
	db      *sql.DB
	cache   *StmtCache
	doubted *paramShape
}

func (e *doubtError) Unwrap() error { return e.error }

// describedAnew reports whether err ended a transaction attempt over a parameter description that, looked up
// again now that the attempt is rolled back, has changed.
func describedAnew(ctx context.Context, err error) bool {
	var e *doubtError
	if !errors.As(err, &e) || neverRetried(err) {
		return false
	}
	conn, cerr := e.db.Conn(ctx)
	if cerr != nil {
		return false
	}
	defer func() { _ = conn.Close() }()
	changed := false
	_ = conn.Raw(func(driverConn any) error {
		changed = e.cache.lookAgain(ctx, paramDescriberOf(driverConn), e.doubted)
		return nil
	})
	return changed
}

// hasInsertValues reports whether d is an INSERT whose value list the runtime can gate (a one-row VALUES
// list or the rows of a tuple slice).
func (d *QueryDescriptor) hasInsertValues() bool {
	for i := range d.Slots {
		if k := d.Slots[i].Kind; k == SlotInsertValuesOpen || k == SlotInsertTupleValuesOpen {
			return true
		}
	}
	return false
}

// gatedNeedsSequential returns why op, queued inside an If arm, cannot be sent gated on a single-round-trip
// path with the plain statement's meaning ("" when it can): an INSERT without a value list the runtime can
// gate (INSERT ... SELECT, several literal VALUES rows) would run whatever the branch, and an INSERT with a
// DEFAULT value, or an untyped literal among its rows, fails or stores another value in its gated form
// (QueryDescriptor.UngatableValues).
func (op *PipelineOp) gatedNeedsSequential() string {
	d := op.Desc
	if len(op.Input.BranchGates) == 0 || d == nil || d.StmtVerb != VerbInsert {
		return ""
	}
	switch {
	case !d.hasInsertValues():
		return "an INSERT inside an If arm whose rows are not a VALUES list the runtime can gate"
	case d.UngatableValues:
		return "an INSERT inside an If arm with a DEFAULT value or a literal among its rows"
	}
	return ""
}

// needsParamTypes reports whether rendering op for the PostgreSQL flavor needs the types the server gives
// the parameters of its plain statement: a forwarded value reaches the statement as text and is cast to its
// parameter's type, the rows of a gated INSERT ... VALUES (a CTE's VALUES, which the server types by
// themselves) cast their placeholders, and an argument whose meaning depends on its parameter's type is
// bound as the sequential path binds it for that type (hasTypedArg). Everything else is typed by the server
// from the statement itself, as in the plain statement: a gated one-row INSERT ... SELECT list is typed by
// its target columns.
func (op *PipelineOp) needsParamTypes(float4OnlyBinary bool) bool {
	if op.nRefs > 0 {
		return true
	}
	if len(op.Input.BranchGates) > 0 && op.Desc != nil {
		for i := range op.Desc.Slots {
			if op.Desc.Slots[i].Kind == SlotInsertTupleValuesOpen {
				return true
			}
		}
	}
	return op.hasTypedArg(float4OnlyBinary)
}

// mayChangeSchema reports whether op's statement may change the type of a column, or what a name resolves
// to, for a later statement, on CockroachDB where cockroach (changesSchema).
func (op *PipelineOp) mayChangeSchema(cockroach bool) bool {
	if op.Desc == nil { // an Abort
		return false
	}
	head := op.Desc.StaticSQL
	if len(op.Desc.Segments) > 0 {
		head = op.Desc.Segments[0]
	}
	return changesSchema(head, op.Desc.StmtVerb, cockroach)
}

// changesSchema reports whether a statement that begins with head, of verb verb, may change the type of a
// column or what a name resolves to, judged by its first keyword (comments skipped, as the server does):
//
//   - CREATE, except CREATE [UNIQUE] INDEX: a table, view, type, domain, function, schema or sequence may
//     shadow what a name resolved to (a temporary table shadows a table, whatever comes before CREATE);
//   - ALTER and DROP; IMPORT, which creates tables; DISCARD, which drops temporary tables;
//   - DO, CALL and EXECUTE, which may run any of these;
//   - SET and RESET (also SESSION and LOCAL) of search_path, SCHEMA, ROLE, SESSION AUTHORIZATION and, on
//     CockroachDB, database, and RESET ALL; USE, CockroachDB's SET database;
//   - on CockroachDB (cockroach), also any other statement that is not a query, a write, SET, RESET or SHOW
//     (TRUNCATE, COMMENT, ANALYZE, CREATE INDEX, GRANT, ...): CockroachDB commits the transaction before
//     such a schema statement (autocommit_before_ddl), which ends the transaction-local settings forwarded
//     values travel in.
//
// Nothing else does elsewhere: SELECT, INSERT, UPDATE, DELETE, WITH, VALUES, SET of any other setting, SET
// CONSTRAINTS, LOCK, TRUNCATE, NOTIFY, ANALYZE, COMMENT, REFRESH, GRANT, ... A function a SELECT calls may
// (set_config('search_path', ...)): that is not told. A statement whose head starts with no keyword (an
// argument, a block) is judged by its verb: anything but SELECT, INSERT, UPDATE and DELETE may.
func changesSchema(head string, verb StmtVerb, cockroach bool) bool {
	w, rest := leadingWord(head)
	switch {
	case w == "":
		return verb == VerbOther
	case cockroach && !anyFold(w, "select", "insert", "update", "delete", "upsert", "with", "values", "table",
		"set", "reset", "show"):
		return true
	case strings.EqualFold(w, "create"):
		w, rest = leadingWord(rest)
		if strings.EqualFold(w, "unique") {
			w, _ = leadingWord(rest)
		}
		return !strings.EqualFold(w, "index")
	case strings.EqualFold(w, "set") || strings.EqualFold(w, "reset"):
		w, rest = leadingWord(rest)
		if strings.EqualFold(w, "session") || strings.EqualFold(w, "local") {
			w, _ = leadingWord(rest) // SET SESSION AUTHORIZATION: AUTHORIZATION
		}
		return anyFold(w, "search_path", "schema", "role", "session", "authorization", "database", "all")
	}
	return anyFold(w, "alter", "drop", "import", "discard", "do", "call", "execute", "use")
}

// anyFold reports whether w is one of words, ignoring case.
func anyFold(w string, words ...string) bool {
	return slices.ContainsFunc(words, func(k string) bool { return strings.EqualFold(w, k) })
}

// plainSQL is the canonical plain statement of op: the statement the sequential path sends (no branch
// gates, no condition columns, a placeholder for every argument, forwarded values included), with at most one
// row in each tuple slot and at most one element in each list slot, so that one description serves every
// row count and list length (the rows of a slot have the same types, as have the elements of a list; see
// streamCursor.typeShift).
func (op *PipelineOp) plainSQL() string {
	in := oneRowEach(op.Input)
	in.BranchGates, in.ColPreds = nil, nil
	return BuildComposedSQL(op.Desc, &in, DialectDollar)
}

// argParamTypes returns the server's type of each argument of op (forwarded values included, in order),
// given types, those of the parameters of its plain statement: the same list unless a tuple slot has
// several rows or a list slot several elements, whose arguments have the type of the plain statement's
// single row or element. The arguments are found by rendering the statement again (nothing of it is sent;
// the branch gates and condition columns number no argument of op's own), only in that case.
func (op *PipelineOp) argParamTypes(types []string) []string {
	if !repeats(&op.Input) {
		return types
	}
	at := make([]string, len(op.Args))
	cur := streamCursor{dialect: DialectDollar, paramIdx: 1, types: types, argTypes: at}
	var b strings.Builder
	streamCoreStatement(&b, &cur, op.Desc, &op.Input)
	return at
}

// repeats reports whether in has a tuple slot with several rows or a list slot with several elements, its
// composed queries' included.
func repeats(in *RenderInput) bool {
	for _, n := range in.TupleLens {
		if n > 1 {
			return true
		}
	}
	for _, n := range in.SliceLens {
		if n > 1 {
			return true
		}
	}
	for i := range in.Subs {
		if repeats(&in.Subs[i].in) {
			return true
		}
	}
	return false
}

// oneRowEach returns in with every tuple slot cut to at most one row and every list slot to at most one
// element, its composed queries' included.
func oneRowEach(in RenderInput) RenderInput {
	if len(in.TupleLens) > 0 {
		lens := make([]int, len(in.TupleLens))
		for i, n := range in.TupleLens {
			lens[i] = min(n, 1)
		}
		in.TupleLens = lens
	}
	if len(in.SliceLens) > 0 {
		lens := make([]int, len(in.SliceLens))
		for i, n := range in.SliceLens {
			lens[i] = min(n, 1)
		}
		in.SliceLens = lens
	}
	if len(in.Subs) > 0 {
		subs := make([]Query, len(in.Subs))
		for i, s := range in.Subs {
			subs[i] = s
			subs[i].in = oneRowEach(s.in)
		}
		in.Subs = subs
	}
	return in
}

// describeParamTypes returns, per operation of ops, the server's type names of the parameters of its
// canonical plain statement (plainSQL), or nil for the operations that do not need them (needsParamTypes).
// The types come from cache, or from one DescribeParams call for every shape not seen before (one extra
// round trip, counted in CacheStats.WireDescribes). An error wraps ErrWireNotApplicable: nothing of the
// batch was sent, and the pipeline runs on the sequential path. That includes an operation that needs the
// types queued after one that may change the schema (mayChangeSchema) in the same flush: the description
// is taken (or was cached) before the batch runs, so it may describe a table that the batch has yet to
// create or alter.
func describeParamTypes(
	ctx context.Context, d paramDescriber, cache *StmtCache, ops []PipelineOp, float4OnlyBinary bool,
) ([][]string, error) {
	var (
		types  [][]string
		plains []string
		miss   []string
		seen   map[string]int
		judged int // the operations before it were judged by mayChangeSchema, none may change the schema
	)
	for i := range ops {
		op := &ops[i]
		op.described = nil
		if !op.needsParamTypes(float4OnlyBinary) {
			continue
		}
		for ; judged < i; judged++ { // only a flush with an operation that needs the types judges any
			if schema := &ops[judged]; schema.mayChangeSchema(float4OnlyBinary) { // the server is CockroachDB
				return nil, NotApplicable(FallbackStatement, "%s needs the server's types of its parameters, which "+
					"are described before the batch runs, and %s, queued before it in the same flush, may create or "+
					"alter what it refers to: flush the schema change first", opLabel(op), opLabel(schema))
			}
		}
		if types == nil {
			types, plains = make([][]string, len(ops)), make([]string, len(ops))
		}
		plain := op.plainSQL()
		plains[i] = plain
		if s := cache.lookupParamTypes(plain); s != nil {
			types[i], op.described = s.types, s
			continue
		}
		if seen == nil {
			seen = make(map[string]int)
		}
		if _, dup := seen[plain]; !dup {
			seen[plain] = len(miss)
			miss = append(miss, plain)
		}
	}
	if len(miss) == 0 {
		return types, nil
	}
	if d == nil {
		return nil, NotApplicable(FallbackServer, "the connection cannot describe the parameter types of a pipeline statement")
	}
	epoch := cache.paramTypesEpoch()
	got, err := d.DescribeParams(ctx, miss)
	if err == nil && len(got) != len(miss) {
		err = fmt.Errorf("described %d statements, want %d", len(got), len(miss))
	}
	if err != nil {
		return nil, NotApplicableCause(FallbackServer, err, "describing the parameter types of a pipeline statement")
	}
	if cache != nil {
		cache.wireDescribes.Add(1)
	}
	for i, plain := range miss {
		cache.storeParamTypes(epoch, plain, got[i])
	}
	for i := range ops {
		if types[i] == nil && plains[i] != "" {
			types[i] = got[seen[plains[i]]]
		}
	}
	return types, nil
}
