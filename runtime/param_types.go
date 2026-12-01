package runtime

import (
	"context"
	"fmt"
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

func (c *StmtCache) lookupParamTypes(plain string) ([]string, bool) {
	if c == nil {
		return nil, false
	}
	c.paramTypesMu.Lock()
	defer c.paramTypesMu.Unlock()
	t, ok := c.paramTypes[plain]
	return t, ok
}

func (c *StmtCache) storeParamTypes(plain string, types []string) {
	if c == nil {
		return
	}
	c.paramTypesMu.Lock()
	defer c.paramTypesMu.Unlock()
	if c.paramTypes == nil || len(c.paramTypes) >= maxParamTypeShapes {
		c.paramTypes = make(map[string][]string)
	}
	c.paramTypes[plain] = types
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
// parameter's type, and the rows of a gated INSERT ... VALUES (a CTE's VALUES, which the server types by
// themselves) cast their placeholders. Everything else is typed by the server from the statement itself, as
// in the plain statement: a gated one-row INSERT ... SELECT list is typed by its target columns.
func (op *PipelineOp) needsParamTypes() bool {
	if op.nRefs > 0 {
		return true
	}
	if len(op.Input.BranchGates) == 0 || op.Desc == nil {
		return false
	}
	for i := range op.Desc.Slots {
		if op.Desc.Slots[i].Kind == SlotInsertTupleValuesOpen {
			return true
		}
	}
	return false
}

// plainSQL is the canonical plain statement of op: the statement the sequential path sends (no branch
// gates, no WhereCol columns, a placeholder for every argument, forwarded values included), with at most one
// row in each tuple slot, so that one description serves every row count (the rows of a slot have the same
// types; see streamCursor.typeShift).
func (op *PipelineOp) plainSQL() string {
	in := oneRowEach(op.Input)
	in.BranchGates, in.ColPreds = nil, nil
	return BuildComposedSQL(op.Desc, &in, DialectDollar)
}

// oneRowEach returns in with every tuple slot, its composed queries' included, cut to at most one row.
func oneRowEach(in RenderInput) RenderInput {
	if len(in.TupleLens) > 0 {
		lens := make([]int, len(in.TupleLens))
		for i, n := range in.TupleLens {
			lens[i] = min(n, 1)
		}
		in.TupleLens = lens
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
// batch was sent, and the pipeline runs on the sequential path.
func describeParamTypes(ctx context.Context, d paramDescriber, cache *StmtCache, ops []PipelineOp) ([][]string, error) {
	var (
		types  [][]string
		plains []string
		miss   []string
		seen   map[string]int
	)
	for i := range ops {
		op := &ops[i]
		if op.NoOp || !op.needsParamTypes() {
			continue
		}
		if types == nil {
			types, plains = make([][]string, len(ops)), make([]string, len(ops))
		}
		plain := op.plainSQL()
		plains[i] = plain
		if t, ok := cache.lookupParamTypes(plain); ok {
			types[i] = t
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
		return nil, fmt.Errorf("the connection cannot describe the parameter types of a pipeline statement: %w", ErrWireNotApplicable)
	}
	got, err := d.DescribeParams(ctx, miss)
	if err == nil && len(got) != len(miss) {
		err = fmt.Errorf("described %d statements, want %d", len(got), len(miss))
	}
	if err != nil {
		return nil, fmt.Errorf("describing the parameter types of a pipeline statement: %w: %w", err, ErrWireNotApplicable)
	}
	if cache != nil {
		cache.wireDescribes.Add(1)
	}
	for i, plain := range miss {
		cache.storeParamTypes(plain, got[i])
	}
	for i := range ops {
		if types[i] == nil && plains[i] != "" {
			types[i] = got[seen[plains[i]]]
		}
	}
	return types, nil
}
