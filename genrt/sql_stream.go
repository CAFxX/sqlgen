package genrt

import (
	"context"
	"fmt"
	"strconv"
	"strings"
)

type streamCursor struct {
	dialect Dialect
	// gatedRows: inside the rows of a branch-gated INSERT ... VALUES under DialectDollar, whose
	// placeholders are cast to types.
	gatedRows bool
	// types (PostgreSQL flavor) are the server's type names of the parameters of the canonical plain
	// statement (see PipelineOp.plainSQL: every tuple slot with at most one row, every list slot with at
	// most one element); nil when the operation needs none (needsParamTypes). Parameter paramIdx is
	// canonical parameter paramIdx-typeShift, outside the rows of a tuple slot and the elements of a list
	// slot, which are its single row's or element's.
	types     []string
	typeShift int
	paramIdx  int
	// argTypes, when set (one per argument of the operation), collects the type (from types) of each
	// argument written, by its number (PipelineOp.argParamTypes).
	argTypes []string
	numBuf   [20]byte
	sliceIdx int
	tupleIdx int
	subIdx   int
	// colArgs collects the arguments of the condition columns written at SlotColPreds (nil: they are written
	// as literals on the MySQL flavor, or not at all). Under DialectDollar they are numbered after the
	// operation's own colBase arguments (the driver appends them); under DialectQuestion they must be
	// inserted after the first colAt of the operation's own arguments (the placeholders written before).
	colArgs *[]any
	colBase int
	colAt   int
	// my is non-nil when rendering for WireFlavorMySQL: placeholders become inlined literals and the
	// branch gates read session variables (see mysql_wire.go).
	my *mysqlCursor
	// refs is set (PostgreSQL flavor) when the operation's arguments hold forwarded values: refs.args are
	// the arguments, and refs.before[k] the number of forwarded values among args[:k]. A forwarded value's
	// slot reads the producer's record instead of a placeholder, and the later placeholders are numbered
	// without it (the driver receives the arguments without the forwarded values).
	refs *refSlots
	// sortKeys (PostgreSQL flavor): write the sort-key columns (see QueryDescriptor.SortKeys) at the
	// statement's SlotColPreds; sortKeysDone once written. err: the operation cannot be rendered for the
	// flavor (wraps ErrWireNotApplicable). inGuard: the statement is the body of the guard CTE, whose final
	// SELECT sorts by the keys.
	sortKeys     bool
	sortKeysDone bool
	inGuard      bool
	// hoist (PostgreSQL flavor) renders a statement with a data-modifying WITH in two passes over the same
	// descriptor: hoistHead writes its CTE list and stops, hoistBody resumes with the statement proper (see
	// QueryDescriptor.HoistWith).
	hoist hoistPass
	err   error
}

// hoistPass says which part of a statement streamDescriptorSQL writes.
type hoistPass uint8

const (
	hoistAll  hoistPass = iota // the whole statement
	hoistHead                  // up to the end of the top-level CTE list
	hoistBody                  // from the statement proper on
)

type refSlots struct {
	args   []any
	before []int32
}

// newRefSlots returns the refSlots of args, or nil when they hold no forwarded value.
func newRefSlots(args []any) *refSlots {
	var rs *refSlots
	for k, a := range args {
		if _, ok := a.(*argRef); ok && rs == nil {
			rs = &refSlots{args: args, before: make([]int32, len(args)+1)}
			for j := k; j < len(args); j++ {
				rs.before[j+1] = rs.before[j]
				if _, ok := args[j].(*argRef); ok {
					rs.before[j+1]++
				}
			}
		}
	}
	return rs
}

// ref returns the forwarded value of the idx-th (1-based) argument, or nil.
func (rs *refSlots) ref(idx int) *argRef {
	if rs == nil || idx < 1 || idx > len(rs.args) {
		return nil
	}
	r, _ := rs.args[idx-1].(*argRef)
	return r
}

// num returns the $N number of the idx-th (1-based) argument once the forwarded values are removed.
func (rs *refSlots) num(idx int) int {
	if rs == nil || idx < 1 {
		return idx
	}
	k := idx - 1
	if k > len(rs.args) {
		k = len(rs.args)
	}
	return idx - int(rs.before[k])
}

func (cur *streamCursor) writeDollar(b *strings.Builder, idx int) {
	b.WriteByte('$')
	b.Write(strconv.AppendInt(cur.numBuf[:0], int64(cur.refs.num(idx)), 10))
}

// noteArgType records (argTypes) that argument idx binds canonical parameter canon.
func (cur *streamCursor) noteArgType(idx, canon int) {
	if idx >= 1 && idx <= len(cur.argTypes) && canon >= 1 && canon <= len(cur.types) {
		cur.argTypes[idx-1] = cur.types[canon-1]
	}
}

// writePlaceholder writes the placeholder of the next argument, which binds canonical parameter canon.
func (cur *streamCursor) writePlaceholder(b *strings.Builder, canon int) {
	cur.noteArgType(cur.paramIdx, canon)
	if cur.my != nil {
		cur.my.writeArg(b, cur.paramIdx)
	} else if cur.dialect == DialectQuestion {
		b.WriteByte('?')
	} else {
		cur.writeDollar(b, cur.paramIdx)
	}
	cur.paramIdx++
}

// writeScalar writes the placeholder of a scalar slot: on the PostgreSQL flavor a forwarded value reads the
// producer's record, cast to the type the server gives the parameter in the plain statement (an explicit
// cast in the SQL follows it).
func (cur *streamCursor) writeScalar(b *strings.Builder) {
	r := cur.refs.ref(cur.paramIdx)
	idx := cur.paramIdx - cur.typeShift
	if r == nil || cur.my != nil {
		cur.writePlaceholder(b, idx)
		return
	}
	cur.paramIdx++
	b.WriteString("(CASE WHEN ")
	writeValSetting(b, cur.numBuf[:0], r.id)
	b.WriteString(" LIKE 'v%' THEN substr(")
	writeValSetting(b, cur.numBuf[:0], r.id)
	b.WriteString(", 2) END)")
	cur.writeParamType(b, idx)
}

// writeParamType writes "::<type>", the server's type of the idx-th (1-based) parameter of the canonical
// plain statement. A type the runtime was not given makes the operation unrenderable
// (ErrWireNotApplicable): without it the value would reach the statement as text.
func (cur *streamCursor) writeParamType(b *strings.Builder, idx int) {
	if idx < 1 || idx > len(cur.types) || cur.types[idx-1] == "" {
		if cur.err == nil {
			cur.err = NotApplicable(FallbackServer, "the server's type of parameter $%d is unknown", idx)
		}
		return
	}
	b.WriteString("::")
	b.WriteString(cur.types[idx-1])
}

// writeValSetting writes current_setting('sqlgen.v<id>', true): the record a producer made of a forwarded
// value, 'v<text>' (resolved), 'n' (resolved, NULL), 'x<rows>' (unresolved), NULL or ” (never recorded).
func writeValSetting(b *strings.Builder, numBuf []byte, id int) {
	b.WriteString("current_setting('sqlgen.v")
	b.Write(strconv.AppendInt(numBuf, int64(id), 10))
	b.WriteString("', true)")
}

// refSlotBytes bounds what writeScalar writes for a forwarded value, its cast excluded (the casts are
// counted by estimateWireOpBytes).
const refSlotBytes = 200

func formatOrderSQL(b *strings.Builder, orderCols []string, orderSpec Order) {
	cols, desc, count, _ := expandOrder(orderSpec, len(orderCols))
	for i := 0; i < count; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(orderCols[cols[i]])
		if desc[i] {
			b.WriteString(" DESC")
		} else {
			b.WriteString(" ASC")
		}
	}
}

func (cur *streamCursor) formatSeekSQL(b *strings.Builder, orderCols []string, orderSpec Order, hasSeek bool) {
	if !hasSeek || len(orderCols) == 0 {
		b.WriteString("TRUE")
		return
	}
	cols, desc, count, allSameDir := expandOrder(orderSpec, len(orderCols))
	writeParam := func(idx int) {
		cur.noteArgType(idx, idx-cur.typeShift)
		if cur.my != nil {
			cur.my.writeArg(b, idx)
		} else if cur.dialect == DialectQuestion {
			b.WriteByte('?')
		} else {
			cur.writeDollar(b, idx)
		}
	}
	if count == 1 {
		b.WriteString(orderCols[cols[0]])
		if desc[0] {
			b.WriteString(" < ")
		} else {
			b.WriteString(" > ")
		}
		writeParam(cur.paramIdx)
		cur.paramIdx++
		return
	}
	if allSameDir {
		b.WriteByte('(')
		for i := 0; i < count; i++ {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(orderCols[cols[i]])
		}
		if desc[0] {
			b.WriteString(") < (")
		} else {
			b.WriteString(") > (")
		}
		for i := 0; i < count; i++ {
			if i > 0 {
				b.WriteString(", ")
			}
			writeParam(cur.paramIdx)
			cur.paramIdx++
		}
		b.WriteByte(')')
		return
	}
	// Mixed ASC/DESC directions: emit index-friendly bounding-box + lexicographical OR branches
	baseParam := cur.paramIdx
	if cur.dialect == DialectDollar {
		cur.paramIdx += count
	}
	nextColParam := func(colPos int) int {
		if cur.dialect == DialectDollar {
			return baseParam + colPos
		}
		p := cur.paramIdx
		cur.paramIdx++
		return p
	}
	b.WriteByte('(')
	b.WriteString(orderCols[cols[0]])
	if desc[0] {
		b.WriteString(" <= ")
	} else {
		b.WriteString(" >= ")
	}
	writeParam(nextColParam(0))
	b.WriteString(" AND (")
	for i := 0; i < count; i++ {
		if i > 0 {
			b.WriteString(" OR (")
		}
		for j := 0; j < i; j++ {
			b.WriteString(orderCols[cols[j]])
			b.WriteString(" = ")
			writeParam(nextColParam(j))
			b.WriteString(" AND ")
		}
		b.WriteString(orderCols[cols[i]])
		if desc[i] {
			b.WriteString(" < ")
		} else {
			b.WriteString(" > ")
		}
		writeParam(nextColParam(i))
		if i > 0 {
			b.WriteByte(')')
		}
	}
	b.WriteString("))")
}

// hasGates reports whether the statements rendered for in must be gated: it has enclosing If branches
// or (MySQL flavor) an earlier operation of the batch may have failed an assertion or aborted, or it is in a
// Try block.
func (cur *streamCursor) hasGates(in *RenderInput) bool {
	return len(in.BranchGates) > 0 || (cur.my != nil && (cur.my.failGate || cur.my.scope != ""))
}

func (cur *streamCursor) writeBranchGates(b *strings.Builder, gates []BranchGate) {
	if cur.my != nil {
		cur.my.writeGates(b, gates, cur.numBuf[:0])
		return
	}
	for i, g := range gates {
		if i > 0 {
			b.WriteString(" AND ")
		}
		if g.Cond.overBlocks() {
			// No operation records a condition over the outcome of a Try block (produceCond): it is written
			// out, over the records of the blocks and of its other leaves, which are never NULL.
			if !g.WantTrue {
				b.WriteString("NOT ")
			}
			b.WriteByte('(')
			g.Cond.writeSQL(b, cur, nil)
			b.WriteByte(')')
			continue
		}
		b.WriteString("current_setting('sqlgen.c")
		b.Write(strconv.AppendInt(cur.numBuf[:0], int64(g.CondID), 10))
		if g.WantTrue {
			b.WriteString("', true) = 'true'")
		} else {
			b.WriteString("', true) = 'false'")
		}
	}
}

// Markers of the errors a guard raises on purpose. A guard must fail the statement with an error that
// cannot be mistaken for anything else the statement may raise: an operation of the caller can itself
// fail with a genuine integer overflow, which has to surface unchanged. The guard therefore casts a
// text that carries the marker to an integer; PostgreSQL and CockroachDB answer with
// `invalid input syntax for type integer: "sqlgen:assert:3"` (22P02), which names the marker and, for an
// assertion, the number of rows the operation actually produced. TranslateWireError matches the marker.
const (
	wireAssertMarker = "sqlgen:assert:"
	wireAbortMarker  = "sqlgen:abort:"
	wireRefMarker    = "sqlgen:ref:"
)

// writeGuardRaise writes an expression that raises the guard error for marker when, and only when, it is
// evaluated. rows is the SQL of the row count the marker carries.
//
// DialectDollar must not use a constant expression: PostgreSQL constant-folds it at plan time, even
// inside the unreached branch of a CASE, which once made every guarded statement fail unconditionally.
// The aggregate in rows keeps the planner from folding it, so it is only evaluated when the CASE branch
// is actually taken.
//
// DialectQuestion (SQLite) keeps a constant overflow: that dialect has no wire path, and SQLite
// evaluates lazily.
func writeGuardRaise(b *strings.Builder, dialect Dialect, marker, rows string) {
	if dialect == DialectDollar {
		b.WriteString("('")
		b.WriteString(marker)
		b.WriteString("' || ")
		b.WriteString(rows)
		b.WriteString("::text)::int")
	} else {
		b.WriteString("ABS(-9223372036854775808)")
	}
}

// gateUnits is what the estimates count gates in: one unit (56 bytes) per gate over a recorded condition, more
// for one over the outcome of a Try block, whose condition is written out (writeBranchGates).
func gateUnits(gates []BranchGate) int {
	n := len(gates)
	for _, g := range gates {
		if g.Cond.overBlocks() {
			n += (g.Cond.estimateBytes(0) + 8) / 56
		}
	}
	return n
}

// gateExtraBytes bounds what wrapping a leaf in "CASE WHEN (<gates>) THEN (...) ELSE FALSE END" adds.
func gateExtraBytes(numGates int) int {
	if numGates == 0 {
		return 0
	}
	return 48 + 56*numGates
}

// estimateBytes bounds the bytes writeSQL streams for c on an operation with numGates branch gates.
func (c *PipelineCond) estimateBytes(numGates int) int {
	if c == nil {
		return 8
	}
	switch c.kind {
	case condRowsEq, condRowsGt, condRowsGe, condRowsLt, condRowsLe:
		return 80 + gateExtraBytes(numGates)
	case condColPred:
		return 80 + gateExtraBytes(numGates)
	case condAnd:
		return 9 + c.left.estimateBytes(numGates) + c.right.estimateBytes(numGates)
	case condOr:
		return 8 + c.left.estimateBytes(numGates) + c.right.estimateBytes(numGates)
	case condNot:
		return 6 + c.left.estimateBytes(numGates)
	case condTryCommitted, condTryRolledBack:
		return tryOutcomeBytes
	default:
		return 16
	}
}

// writeSQL streams c as a boolean expression for the statement of an operation that has the given
// branch gates. The expression is evaluated inside an aggregate SELECT over that operation's rows
// (_sqlgen_op); a leaf over a different operation reads the value its own operation recorded.
func (c *PipelineCond) writeSQL(b *strings.Builder, cur *streamCursor, gates []BranchGate) {
	if c == nil {
		b.WriteString("TRUE")
		return
	}
	switch c.kind {
	case condRowsEq, condRowsGt, condRowsGe, condRowsLt, condRowsLe, condColPred:
		c.writeLeafSQL(b, cur, gates)
	case condAnd:
		b.WriteByte('(')
		c.left.writeSQL(b, cur, gates)
		b.WriteString(" AND ")
		c.right.writeSQL(b, cur, gates)
		b.WriteByte(')')
	case condOr:
		b.WriteByte('(')
		c.left.writeSQL(b, cur, gates)
		b.WriteString(" OR ")
		c.right.writeSQL(b, cur, gates)
		b.WriteByte(')')
	case condNot:
		b.WriteString("NOT (")
		c.left.writeSQL(b, cur, gates)
		b.WriteByte(')')
	case condTryCommitted:
		writeTryOutcome(b, c.block.num, true)
	case condTryRolledBack:
		writeTryOutcome(b, c.block.num, false)
	default:
		b.WriteString("TRUE")
	}
}

// rowCountSQL is the row count of an operation, over its rows: at most 1 for a one operation, as on the
// sequential path (see RowFuture.AssertFound). SQLite spells the smaller of two values MIN.
func rowCountSQL(dialect Dialect, singleRow bool) string {
	switch {
	case !singleRow:
		return "COUNT(*)"
	case dialect == DialectQuestion:
		return "MIN(COUNT(*),1)"
	}
	return "LEAST(COUNT(*),1)"
}

// comparison is the SQL operator of a row count condition.
func (k condKind) comparison() string {
	switch k {
	case condRowsGt:
		return " > "
	case condRowsGe:
		return " >= "
	case condRowsLt:
		return " < "
	case condRowsLe:
		return " <= "
	}
	return " = "
}

// writeLeafSQL streams a leaf. Its value is FALSE when its operation did not run (the operation's own
// branch gates are closed), exactly as PipelineCond.eval treats a skipped operation, so Not(leaf)
// is TRUE then; NULL gates (never recorded) count as closed.
func (c *PipelineCond) writeLeafSQL(b *strings.Builder, cur *streamCursor, gates []BranchGate) {
	if c.recorded != 0 {
		b.WriteString("COALESCE(current_setting('sqlgen.l")
		b.Write(strconv.AppendInt(cur.numBuf[:0], int64(c.recorded), 10))
		b.WriteString("', true) = 'true', false)")
		return
	}
	if c.op == nil {
		b.WriteString("FALSE") // no operation: eval is false
		return
	}
	if len(gates) > 0 {
		b.WriteString("CASE WHEN (")
		cur.writeBranchGates(b, gates)
		b.WriteString(") THEN (")
	}
	switch c.kind {
	case condRowsEq, condRowsGt, condRowsGe, condRowsLt, condRowsLe:
		b.WriteString(rowCountSQL(cur.dialect, c.op.IsSingleRow))
		b.WriteString(c.kind.comparison())
		b.Write(strconv.AppendInt(cur.numBuf[:0], c.threshold, 10))
	case condColPred:
		if c.col == 0 {
			b.WriteString("FALSE")
			break
		}
		b.WriteString("COUNT(*) > 0 AND MIN(_sqlgen_wc")
		b.Write(strconv.AppendInt(cur.numBuf[:0], int64(c.col), 10))
		b.WriteString(") = 1")
	}
	if len(gates) > 0 {
		b.WriteString(") ELSE FALSE END")
	}
}

type estCursor struct {
	sliceIdx int
	tupleIdx int
	subIdx   int
}

func estimateDescriptorBytes(rootDesc, desc *QueryDescriptor, in *RenderInput, cur *estCursor) int {
	if desc == nil {
		return 0
	}
	total := 0
	for _, seg := range desc.Segments {
		total += len(seg)
	}
	numGates := gateUnits(in.BranchGates)
	for _, slot := range desc.Slots {
		switch slot.Kind {
		case SlotScalar:
			total += 12
		case SlotSlice:
			n := 0
			if cur.sliceIdx < len(in.SliceLens) {
				n = in.SliceLens[cur.sliceIdx]
			}
			cur.sliceIdx++
			if n > 0 {
				total += 12 * n
			}
		case SlotTupleSlice:
			numRows := 0
			if cur.tupleIdx < len(in.TupleLens) {
				numRows = in.TupleLens[cur.tupleIdx]
			}
			cur.tupleIdx++
			if numRows > 0 && slot.Tuple != nil {
				rowBytes := 4
				for _, seg := range slot.Tuple.Segments {
					rowBytes += len(seg) + 12
				}
				total += numRows * rowBytes
			}
		case SlotQuery:
			var sub Query
			if cur.subIdx < len(in.Subs) {
				sub = in.Subs[cur.subIdx]
			}
			cur.subIdx++
			if sub.desc != nil {
				total += estimateOpBytes(sub.desc, &sub.in, nil)
			}
		case SlotSelectCols:
			for _, expr := range rootDesc.SelectColExprs {
				total += len(expr) + 2
			}
		case SlotOptBlock:
			active := (in.FlagMask & (uint64(1) << slot.FlagBit)) != 0
			if active && slot.Inner != nil {
				total += estimateDescriptorBytes(rootDesc, slot.Inner, in, cur)
			} else if slot.Inner != nil {
				cur.sliceIdx += slot.Inner.NumSlices
				cur.tupleIdx += slot.Inner.NumTuples
				cur.subIdx += slot.Inner.NumSubs
			}
		case SlotOrder:
			for _, col := range rootDesc.OrderSQL {
				total += len(col) + 7
			}
			for _, col := range rootDesc.OrderCols {
				total += len(col) + 7
			}
		case SlotSeek:
			if !in.HasSeek || len(rootDesc.OrderCols) == 0 {
				total += 4
			} else {
				k := len(rootDesc.OrderCols)
				maxColLen := 0
				for _, col := range rootDesc.SeekExprs {
					if len(col) > maxColLen {
						maxColLen = len(col)
					}
				}
				for _, col := range rootDesc.OrderSQL {
					if len(col) > maxColLen {
						maxColLen = len(col)
					}
				}
				for _, col := range rootDesc.OrderCols {
					if len(col) > maxColLen {
						maxColLen = len(col)
					}
				}
				total += (1+(k*(k+1))/2)*(maxColLen+24) + 32
			}
		case SlotInsertValuesOpen, SlotInsertValuesClose, SlotInsertTupleValuesOpen, SlotInsertTupleValuesClose:
			if numGates > 0 {
				total += 96 + 56*numGates
			} else {
				total += 16
			}
		case SlotBranchGuardOpen, SlotBranchGuardClose, SlotBranchGuardWhere:
			if numGates > 0 {
				total += 16 + 56*numGates
			}
		case SlotColPreds:
			total += colPredBytes(in.ColPreds)
		case SlotSelectGuardOpen, SlotSelectGuardClose, SlotSelectGuardHaving:
			total += 16 + 56*numGates
		}
	}
	return total
}

// valRecBytes bounds the recorder of a forwarded value (the column name excluded); checkRefBytes bounds
// what writeCheckSQL writes per forwarded value, checkBaseBytes the rest (gates excluded).
const (
	valRecBytes    = 520 // the recorder, its read in the final SELECT, and the WITH / LATERAL scaffolding
	checkRefBytes  = 200
	checkBaseBytes = 64
)

// estimateWireOpBytes bounds what renderPipelineBatch writes for op: its SQL, for an operation that uses
// forwarded values the slots that read them and its CheckSQL, and the casts to types (the server's types
// of its parameters; each parameter is cast at most once).
func estimateWireOpBytes(op *PipelineOp, types []string) int {
	n := estimateOpBytes(op.Desc, &op.Input, &op.Decorators)
	if op.nRefs > 0 {
		n += op.nRefs*(refSlotBytes+checkRefBytes) + checkBaseBytes + 56*gateUnits(op.Input.BranchGates)
	}
	for _, t := range types {
		n += len(t) + 2
	}
	return n
}

// estimateOpBytes computes a provable mathematical upper bound on the byte length
// of the SQL string rendered for (desc, in, dec).
func estimateOpBytes(desc *QueryDescriptor, in *RenderInput, dec *OpDecorators) int {
	var emptyIn RenderInput
	if in == nil {
		in = &emptyIn
	}
	numGates := gateUnits(in.BranchGates)
	if dec != nil && dec.IsAbort {
		return 144 + 56*numGates
	}
	cur := estCursor{}
	total := estimateDescriptorBytes(desc, desc, in, &cur)
	if desc != nil && desc.StmtVerb == VerbSelect && numGates > 0 {
		total += 48 + 56*numGates
	}
	if desc != nil && desc.TopOrderBy && (numGates > 0 || (dec != nil && dec.guarded())) {
		total += sortKeyBytes(desc)
	}
	if dec != nil {
		if dec.AssertRows >= 0 {
			total += 400 + 56*numGates
		}
		if dec.ProduceCond != nil {
			total += 480 + dec.ProduceCond.estimateBytes(numGates)
			for i := range dec.ExtraConds {
				total += 480 + dec.ExtraConds[i].Cond.estimateBytes(numGates)
			}
		}
		for i := range dec.LeafRecs {
			total += 480 + dec.LeafRecs[i].Cond.estimateBytes(numGates)
		}
		for i := range dec.ValRecs {
			total += valRecBytes + len(dec.ValRecs[i].Col)
		}
	}
	if total < 8 {
		total = 8
	}
	return total
}

func streamDescriptorSQL(b *strings.Builder, rootDesc, desc *QueryDescriptor, in *RenderInput, cur *streamCursor) {
	if desc == nil {
		return
	}
	first := 0
	if cur.hoist == hoistBody && desc == rootDesc {
		first = desc.WithSeg
	}
	for i := first; i < len(desc.Slots); i++ {
		slot := desc.Slots[i]
		if !cur.writeSegment(b, rootDesc, desc, i) {
			return
		}
		switch slot.Kind {
		case SlotSelectCols:
			numCols := len(rootDesc.SelectColExprs)
			if numCols > 0 {
				validMask := (uint64(1) << uint(numCols)) - 1
				effectiveMask := in.ColMask & validMask
				if effectiveMask == 0 {
					effectiveMask = validMask
				}
				first := true
				for bit := 0; bit < numCols; bit++ {
					if (effectiveMask & (uint64(1) << uint(bit))) != 0 {
						if !first {
							b.WriteString(", ")
						}
						first = false
						b.WriteString(rootDesc.SelectColExprs[bit])
					}
				}
			}

		case SlotScalar:
			cur.writeScalar(b)

		case SlotSlice:
			n := 0
			if cur.sliceIdx < len(in.SliceLens) {
				n = in.SliceLens[cur.sliceIdx]
			}
			cur.sliceIdx++
			base := cur.paramIdx - cur.typeShift // every element is the canonical statement's only one
			for j := 0; j < n; j++ {
				if j > 0 {
					b.WriteString(", ")
				}
				cur.writePlaceholder(b, base)
			}
			if n > 1 {
				cur.typeShift += n - 1
			}

		case SlotTupleSlice:
			numRows := 0
			if cur.tupleIdx < len(in.TupleLens) {
				numRows = in.TupleLens[cur.tupleIdx]
			}
			cur.tupleIdx++
			td := slot.Tuple
			if td != nil && cur.my != nil && cur.hasGates(in) {
				// Gated multi-row INSERT on MySQL/MariaDB: there is no VALUES table constructor that can be
				// filtered (and ROW() is not portable), so every row is a SELECT with the gates, glued by
				// UNION ALL. No derived table: it would need unique column names.
				for r := 0; r < numRows; r++ {
					if r > 0 {
						b.WriteString(" UNION ALL ")
					}
					b.WriteString("SELECT ")
					for f := 0; f < td.NumFields; f++ {
						b.WriteString(td.Segments[f])
						cur.writePlaceholder(b, 0) // MySQL flavor: no parameter types
					}
					b.WriteString(td.Segments[td.NumFields])
					b.WriteString(" FROM DUAL WHERE ")
					cur.writeBranchGates(b, in.BranchGates)
				}
			} else if td != nil {
				// Gated rows are a CTE's VALUES, which the server types by themselves, not by the target
				// columns: every placeholder is cast to the server's type of its parameter, the same in every
				// row (row r of the slot is the canonical statement's only row).
				base := cur.paramIdx - cur.typeShift
				for r := 0; r < numRows; r++ {
					if r > 0 {
						b.WriteString(", ")
					}
					b.WriteByte('(')
					for f := 0; f < td.NumFields; f++ {
						b.WriteString(td.Segments[f])
						cur.writePlaceholder(b, base+f)
						if cur.gatedRows {
							cur.writeParamType(b, base+f)
						}
					}
					b.WriteString(td.Segments[td.NumFields])
					b.WriteByte(')')
				}
				if numRows > 1 {
					cur.typeShift += (numRows - 1) * td.NumFields
				}
			}

		case SlotQuery:
			var sub Query
			if cur.subIdx < len(in.Subs) {
				sub = in.Subs[cur.subIdx]
			}
			cur.subIdx++
			if sub.desc != nil {
				subCur := streamCursor{
					dialect:   cur.dialect,
					paramIdx:  cur.paramIdx,
					my:        cur.my.forSub(),
					refs:      cur.refs,
					types:     cur.types,
					typeShift: cur.typeShift,
					argTypes:  cur.argTypes,
				}
				streamDescriptorSQL(b, sub.desc, sub.desc, &sub.in, &subCur)
				cur.paramIdx, cur.typeShift = subCur.paramIdx, subCur.typeShift
			}

		case SlotOptBlock:
			active := (in.FlagMask & (uint64(1) << slot.FlagBit)) != 0
			if active && slot.Inner != nil {
				streamDescriptorSQL(b, rootDesc, slot.Inner, in, cur)
			} else if slot.Inner != nil {
				cur.sliceIdx += slot.Inner.NumSlices
				cur.tupleIdx += slot.Inner.NumTuples
				cur.subIdx += slot.Inner.NumSubs
			}

		case SlotOrder:
			orderCols := rootDesc.OrderSQL
			if len(orderCols) == 0 {
				orderCols = rootDesc.OrderCols
			}
			formatOrderSQL(b, orderCols, in.OrderSpec)

		case SlotSeek:
			seekCols := rootDesc.SeekExprs
			if len(seekCols) == 0 {
				seekCols = rootDesc.OrderCols
			}
			cur.formatSeekSQL(b, seekCols, in.OrderSpec, in.HasSeek)

		case SlotInsertValuesOpen:
			if cur.hasGates(in) {
				// No casts: PostgreSQL, CockroachDB and YugabyteDB type an untyped value of a one-row
				// INSERT ... SELECT list by its target column, as in VALUES.
				b.WriteString("SELECT ")
			} else {
				b.WriteString("VALUES (")
			}

		case SlotInsertValuesClose:
			if cur.hasGates(in) {
				b.WriteString(" FROM (SELECT 1) AS _sqlgen_dual WHERE ")
				cur.writeBranchGates(b, in.BranchGates)
			} else {
				b.WriteByte(')')
			}

		case SlotInsertTupleValuesOpen:
			if cur.my != nil && cur.hasGates(in) {
				// the rows are SELECTs (see SlotTupleSlice): no prefix
			} else if cur.hasGates(in) {
				cur.gatedRows = cur.dialect == DialectDollar
				b.WriteString("WITH _sqlgen_v AS (VALUES ")
			} else {
				b.WriteString("VALUES ")
			}

		case SlotInsertTupleValuesClose:
			cur.gatedRows = false
			if cur.my == nil && cur.hasGates(in) {
				b.WriteString(") SELECT * FROM _sqlgen_v WHERE ")
				cur.writeBranchGates(b, in.BranchGates)
			}

		case SlotBranchGuardOpen:
			if cur.hasGates(in) {
				b.WriteByte('(')
				cur.writeBranchGates(b, in.BranchGates)
				b.WriteString(") AND (")
			}

		case SlotBranchGuardClose:
			if cur.hasGates(in) {
				b.WriteByte(')')
			}

		case SlotBranchGuardWhere:
			if cur.hasGates(in) {
				b.WriteString(" WHERE ")
				cur.writeBranchGates(b, in.BranchGates)
			}

		case SlotColPreds:
			cur.writeColPreds(b, in.ColPreds)
			if cur.sortKeys && !cur.sortKeysDone && rootDesc == desc && len(desc.SortKeys) > 0 {
				cur.sortKeysDone = true
				writeSortKeyCols(b, desc)
			}

		case SlotSelectGuardOpen:
			if cur.my != nil && cur.hasGates(in) {
				b.WriteByte('(')
				cur.writeBranchGates(b, in.BranchGates)
				b.WriteString(") AND (")
			}

		case SlotSelectGuardClose:
			if cur.my != nil && cur.hasGates(in) {
				b.WriteString(") ")
			}

		case SlotSelectGuardHaving:
			if cur.my != nil && cur.hasGates(in) {
				if w := b.String(); len(w) > 0 && w[len(w)-1] != ' ' && w[len(w)-1] != '\n' {
					b.WriteByte(' ')
				}
				b.WriteString("HAVING ")
				cur.writeBranchGates(b, in.BranchGates)
				b.WriteByte(' ')
			}
		}
	}
	if len(desc.Segments) > len(desc.Slots) && len(desc.Slots) >= first {
		cur.writeSegment(b, rootDesc, desc, len(desc.Slots))
	}
}

// writeSegment writes the i-th text segment of desc, or of it what the pass of cur.hoist asks for. It reports
// false when the pass ends there (the end of the CTE list).
func (cur *streamCursor) writeSegment(b *strings.Builder, rootDesc, desc *QueryDescriptor, i int) bool {
	seg := desc.Segments[i]
	if cur.hoist != hoistAll && desc == rootDesc && i == desc.WithSeg {
		if cur.hoist == hoistHead {
			b.WriteString(seg[:desc.WithEnd])
			return false
		}
		seg = seg[desc.WithMain:]
	}
	b.WriteString(seg)
	return true
}

// colPredBytes bounds what writeColPreds writes for preds, their arguments' placeholders included (the
// literals of the MySQL flavor excluded: estimateMySQLOpBytes adds them).
func colPredBytes(preds []ColPred) int {
	n := 0
	for i := range preds {
		n += 64 + len(preds[i].SQL) + 12*len(preds[i].Args)
	}
	return n
}

// writeColPreds writes the condition columns: ", CASE WHEN (<pred>) THEN 1 ELSE 0 END AS _sqlgen_wc<k>" per
// predicate, then a space (the slot may sit right before FROM). The CASE makes the column 1 exactly when
// the predicate is TRUE, on every engine (a bare boolean is a bool on PostgreSQL, an integer elsewhere).
func (cur *streamCursor) writeColPreds(b *strings.Builder, preds []ColPred) {
	if len(preds) == 0 {
		return
	}
	if cur.colArgs != nil && cur.dialect == DialectQuestion {
		cur.colAt = cur.paramIdx - 1
	}
	for k := range preds {
		pr := &preds[k]
		var lits []any
		if cur.my != nil && len(pr.Args) > 0 {
			var err error
			if lits, err = cur.my.st.fl.normalize(pr.Args); err != nil && cur.my.st.err == nil {
				cur.my.st.err = fmt.Errorf("condition: %w", err)
			}
		}
		b.WriteString(", CASE WHEN (")
		n := writePred(b, pr.SQL, func(j int) {
			switch {
			case cur.my != nil:
				var v any // NULL
				if j < len(lits) {
					v = lits[j]
				}
				cur.my.st.writeValue(b, v)
			case cur.dialect == DialectQuestion:
				b.WriteByte('?')
			default:
				n := cur.colBase + 1
				if cur.colArgs != nil {
					n += len(*cur.colArgs)
				}
				b.WriteByte('$')
				b.Write(strconv.AppendInt(cur.numBuf[:0], int64(n), 10))
			}
			if cur.my == nil && cur.colArgs != nil && j < len(pr.Args) {
				*cur.colArgs = append(*cur.colArgs, pr.Args[j])
			}
		})
		if n != len(pr.Args) && cur.err == nil {
			cur.err = invalidArgument("condition: the predicate has " + strconv.Itoa(n) + " placeholders but " +
				strconv.Itoa(len(pr.Args)) + " arguments were given")
		}
		b.WriteString(") THEN 1 ELSE 0 END AS _sqlgen_wc")
		b.Write(strconv.AppendInt(cur.numBuf[:0], int64(k+1), 10))
	}
	b.WriteByte(' ')
}

// sortKeyPrefix names the sort-key columns of a wrapped ordered SELECT (see QueryDescriptor.SortKeys):
// _sqlgen_k0, _sqlgen_k1, ..., the last of the statement's result columns, which the wire scanner drops.
const sortKeyPrefix = "_sqlgen_k"

// writeSortKeyCols writes the sort-key columns of desc (see QueryDescriptor.SortKeys), then a space.
func writeSortKeyCols(b *strings.Builder, desc *QueryDescriptor) {
	for j, k := range desc.SortKeys {
		b.WriteString(", ")
		b.WriteString(k)
		b.WriteString(" AS " + sortKeyPrefix)
		b.WriteString(strconv.Itoa(j))
	}
	b.WriteByte(' ')
}

// writeSortKeyOrder writes the ORDER BY of the wrapper of desc, aliased alias, over its sort-key columns.
func writeSortKeyOrder(b *strings.Builder, desc *QueryDescriptor, in *RenderInput, alias string) {
	b.WriteString(" ORDER BY ")
	key := func(j int) {
		b.WriteString(alias)
		b.WriteString("." + sortKeyPrefix)
		b.WriteString(strconv.Itoa(j))
	}
	if len(desc.SortKeyMods) == len(desc.SortKeys) {
		for j, m := range desc.SortKeyMods {
			if j > 0 {
				b.WriteString(", ")
			}
			key(j)
			if m != "" {
				b.WriteByte(' ')
				b.WriteString(m)
			}
		}
		return
	}
	cols, dirs, count, _ := expandOrder(in.OrderSpec, len(desc.SortKeys))
	for i := 0; i < count; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		key(cols[i])
		if dirs[i] {
			b.WriteString(" DESC")
		} else {
			b.WriteString(" ASC")
		}
	}
}

// sortKeyBytes bounds what the sort keys of desc add to a wrapped statement: the key columns and the
// wrapper's ORDER BY.
func sortKeyBytes(desc *QueryDescriptor) int {
	n := 16
	for j, k := range desc.SortKeys {
		n += len(k) + 64
		if j < len(desc.SortKeyMods) {
			n += len(desc.SortKeyMods[j])
		}
	}
	return n
}

// spliceColArgs returns the arguments of a statement rendered with condition columns: own (the operation's
// arguments as sent) with the columns' arguments, appended under DialectDollar, inserted at their
// placeholders' position under DialectQuestion. It never writes into own.
func spliceColArgs(dialect Dialect, own, col []any, at int) []any {
	out := make([]any, 0, len(own)+len(col))
	if dialect == DialectQuestion {
		at = min(max(at, 0), len(own))
		out = append(out, own[:at]...)
		out = append(out, col...)
		return append(out, own[at:]...)
	}
	out = append(out, own...)
	return append(out, col...)
}

// renderColPredSQL renders op (a statement with condition columns) for the sequential path, with its
// arguments.
func renderColPredSQL(dialect Dialect, op *PipelineOp) (string, []any) {
	var b strings.Builder
	b.Grow(estimateOpBytes(op.Desc, &op.Input, nil))
	var col []any
	cur := streamCursor{dialect: dialect, paramIdx: 1, colArgs: &col, colBase: len(op.Args)}
	streamCoreStatement(&b, &cur, op.Desc, &op.Input)
	return b.String(), spliceColArgs(dialect, op.Args, col, cur.colAt)
}

// RenderWithCondColumns renders desc with the condition columns of in.ColPreds as the sequential path sends it
// (the verification of a configuration prepares exactly this), and returns the arguments in binding order:
// own, the statement's own arguments, with those of the conditions at their placeholders.
func RenderWithCondColumns(desc *QueryDescriptor, in *RenderInput, dialect Dialect, own []any) (string, []any) {
	return renderColPredSQL(dialect, &PipelineOp{Desc: desc, Input: *in, Args: own})
}

// hasSelectGuard reports whether the statement carries its gates in its own HAVING (MySQL flavor).
func (d *QueryDescriptor) hasSelectGuard() bool {
	for i := range d.Slots {
		if k := d.Slots[i].Kind; k == SlotSelectGuardClose || k == SlotSelectGuardHaving {
			return true
		}
	}
	return false
}

func streamCoreStatement(b *strings.Builder, cur *streamCursor, desc *QueryDescriptor, in *RenderInput) {
	if desc == nil {
		return
	}
	hasGates := cur.hasGates(in)
	if desc.StmtVerb == VerbSelect && hasGates && cur.my == nil && desc.TopOrderBy {
		// The derived table below does not keep the statement's ORDER BY (SQL leaves the order of its rows
		// unspecified, and CockroachDB drops it): the rows carry their sort keys out of it.
		cur.sortKeys = true
	}
	if desc.StmtVerb == VerbSelect && hasGates && cur.my != nil {
		// The gates go into the statement's own HAVING: a derived table would lose its ORDER BY on
		// MariaDB and TiDB (SQL leaves the order of a derived table's rows unspecified).
		if desc.hasSelectGuard() {
			streamDescriptorSQL(b, desc, desc, in, cur)
			return
		}
		if desc.TopOrderBy && cur.my.st.err == nil {
			cur.my.st.err = NotApplicable(FallbackStatement, "a gated SELECT whose ORDER BY a derived table would not keep (a UNION, or a clause in an optional block)")
		}
	}
	if desc.StmtVerb == VerbSelect && hasGates {
		b.WriteString("SELECT * FROM (")
	}
	streamDescriptorSQL(b, desc, desc, in, cur)
	if desc.StmtVerb == VerbSelect && hasGates {
		b.WriteString(") AS _sqlgen_if WHERE ")
		cur.writeBranchGates(b, in.BranchGates)
		if cur.sortKeys && !cur.inGuard {
			writeSortKeyOrder(b, desc, in, "_sqlgen_if")
		}
	}
	cur.checkSortKeys()
}

// checkSortKeys records in cur.err that the ordered SELECT being wrapped could not write its sort keys (see
// QueryDescriptor.SortKeys): its rows would leave the wrapper in an unspecified order.
func (cur *streamCursor) checkSortKeys() {
	if cur.sortKeys && !cur.sortKeysDone && cur.err == nil {
		cur.err = NotApplicable(FallbackStatement, "an ordered SELECT whose ORDER BY the single-round-trip wrapper cannot carry (an ordinal position, a parameter, DISTINCT, a UNION, or a clause in an optional block)")
	}
}

// streamOpSQL writes the SQL of one operation. The arguments of its condition columns are appended to
// *colArgs (see streamCursor.colArgs; nil when in has none), numbered after the colBase arguments the
// operation sends itself; it returns the colAt of the cursor. An error (wrapping ErrWireNotApplicable)
// means the operation cannot be rendered for the flavor with its semantics (the SQL written is then
// unusable).
func streamOpSQL(b *strings.Builder, dialect Dialect, desc *QueryDescriptor, in *RenderInput, dec *OpDecorators, singleRow bool, colArgs *[]any, colBase int, refs *refSlots, types []string) (colAt int, err error) {
	var emptyIn RenderInput
	if in == nil {
		in = &emptyIn
	}
	cur := streamCursor{
		dialect:  dialect,
		paramIdx: 1,
		colArgs:  colArgs,
		colBase:  colBase,
		refs:     refs,
		types:    types,
	}
	defer func() { colAt, err = cur.colAt, cur.err }()
	hasGates := len(in.BranchGates) > 0
	if dec != nil && dec.IsAbort {
		if hasGates {
			b.WriteString("SELECT CASE WHEN (")
			cur.writeBranchGates(b, in.BranchGates)
			b.WriteString(") THEN ")
			writeGuardRaise(b, dialect, wireAbortMarker, "(SELECT COUNT(*))")
			b.WriteString(" ELSE 1 END")
		} else {
			b.WriteString("SELECT ")
			writeGuardRaise(b, dialect, wireAbortMarker, "(SELECT COUNT(*))")
		}
		return
	}

	if hasGates && desc != nil && desc.DataModCTE {
		// The data-modifying CTEs of a statement run whether or not anything reads them, so no gate could
		// keep them from running in an If arm that is not taken.
		cur.err = NotApplicable(FallbackStatement, "a statement with a data-modifying WITH inside an If arm (its CTEs run whether or not the arm's conditions hold)")
		return
	}
	hasAssert := dec != nil && dec.AssertRows >= 0
	hasCond := dec != nil && dec.ProduceCond != nil
	var leafRecs []ProducedCond
	var valRecs []ValRec
	if dec != nil {
		leafRecs = dec.LeafRecs
		valRecs = dec.ValRecs
	}
	if !hasAssert && !hasCond && len(leafRecs) == 0 && len(valRecs) == 0 {
		streamCoreStatement(b, &cur, desc, in)
		return
	}

	if desc != nil && desc.StmtVerb == VerbSelect && desc.TopOrderBy {
		// The final SELECT reads the rows from the CTE, whose order SQL leaves unspecified (CockroachDB
		// does not keep it): the rows carry their sort keys out of it.
		cur.sortKeys, cur.inGuard = true, true
	}
	if desc != nil && desc.DataModCTE {
		// PostgreSQL accepts a data-modifying WITH only at the top level: the statement's CTE list becomes the
		// head of the wrapper's own, "WITH <its CTEs>, _sqlgen_op AS (<the statement proper>)". The names the
		// wrapper adds start with _sqlgen_, which the generator checked the list does not use.
		if !desc.HoistWith {
			cur.err = NotApplicable(FallbackStatement, "a data-modifying WITH whose CTE list the wrapper cannot hoist (a CTE named _sqlgen_..., or an optional block among the CTEs)")
			return
		}
		cur.hoist = hoistHead
		streamDescriptorSQL(b, desc, desc, in, &cur)
		b.WriteString(", _sqlgen_op AS (")
		cur.hoist = hoistBody
		streamCoreStatement(b, &cur, desc, in)
		cur.hoist = hoistAll
	} else {
		b.WriteString("WITH _sqlgen_op AS (")
		streamCoreStatement(b, &cur, desc, in)
	}
	if desc != nil && desc.StmtVerb != VerbSelect && !desc.HasReturning {
		b.WriteString(" RETURNING 1")
	}
	b.WriteByte(')')

	if hasAssert {
		b.WriteString(", _sqlgen_chk AS (SELECT CASE WHEN ")
		if hasGates {
			b.WriteString("NOT (")
			cur.writeBranchGates(b, in.BranchGates)
			b.WriteString(") OR ")
		}
		count := rowCountSQL(dialect, singleRow)
		b.WriteString(count)
		b.WriteString(" = ")
		b.Write(strconv.AppendInt(cur.numBuf[:0], dec.AssertRows, 10))
		b.WriteString(" THEN 1 ELSE ")
		if dec.tryRecord > 0 {
			writeTryRecord(b, dec.tryRecord-1, count)
		} else {
			writeGuardRaise(b, dialect, wireAssertMarker, count)
		}
		b.WriteString(" END AS _ok FROM _sqlgen_op)")
	}

	// Each recorded condition is a CTE that stores its value with the transaction-local set_config under
	// sqlgen.<kind><ID>. COUNT(*) makes the SELECT aggregate, so it yields exactly one row whatever
	// _sqlgen_op returned, and the CTE can be read by a scalar subquery.
	// writeName writes base followed by id (no suffix when id is 0).
	writeName := func(base string, id int) {
		b.WriteString(base)
		if id != 0 {
			b.Write(strconv.AppendInt(cur.numBuf[:0], int64(id), 10))
		}
	}
	writeRecorder := func(cteBase string, kind byte, id int, cond *PipelineCond, cteID int) {
		b.WriteString(", ")
		writeName(cteBase, cteID)
		b.WriteString(" AS (SELECT COUNT(*) AS _cnt, set_config('sqlgen.")
		b.WriteByte(kind)
		b.Write(strconv.AppendInt(cur.numBuf[:0], int64(id), 10))
		b.WriteString("', CASE WHEN (")
		cond.writeSQL(b, &cur, in.BranchGates)
		b.WriteString(") THEN 'true' ELSE 'false' END, true) = 'true' AS _ok FROM _sqlgen_op)")
	}
	if hasCond {
		writeRecorder("_sqlgen_cond", 'c', dec.CondID, dec.ProduceCond, 0)
		for i := range dec.ExtraConds {
			ec := &dec.ExtraConds[i]
			writeRecorder("_sqlgen_x", 'c', ec.CondID, ec.Cond, ec.CondID)
		}
	}
	for i := range leafRecs {
		writeRecorder("_sqlgen_l", 'l', leafRecs[i].CondID, leafRecs[i].Cond, leafRecs[i].CondID)
	}
	// A forwarded value is recorded as 'v' || its text when the operation yielded exactly one row ('n' for
	// NULL), otherwise as 'x' || the row count; the consumer casts the text back (see writeScalar). MIN is
	// the row itself when there is one, and works for every type through text (bool, json, uuid have no MIN).
	for i := range valRecs {
		b.WriteString(", ")
		writeName("_sqlgen_v", valRecs[i].ID)
		b.WriteString(" AS (SELECT set_config('sqlgen.v")
		b.Write(strconv.AppendInt(cur.numBuf[:0], int64(valRecs[i].ID), 10))
		b.WriteString("', CASE COUNT(*) WHEN 1 THEN COALESCE('v' || MIN((")
		b.WriteString(valRecs[i].Col)
		b.WriteString(")::text), 'n') ELSE 'x' || COUNT(*)::text END, true) AS _ok FROM _sqlgen_op)")
	}

	// The guards, in the order of the CTEs: the alias (the column name in the final SELECT) and the CTE
	// name are each a base plus the condition ID (0: none).
	guards := func(yield func(aliasBase, cteBase string, id int)) {
		if hasAssert {
			yield("_a", "_sqlgen_chk", 0)
		}
		if hasCond {
			yield("_c", "_sqlgen_cond", 0)
			for i := range dec.ExtraConds {
				yield("_x", "_sqlgen_x", dec.ExtraConds[i].CondID)
			}
		}
		for i := range leafRecs {
			yield("_l", "_sqlgen_l", leafRecs[i].CondID)
		}
		for i := range valRecs {
			yield("_v", "_sqlgen_v", valRecs[i].ID)
		}
	}
	writeGuardRead := func(aliasBase, cteBase string, id int) {
		b.WriteString(", (SELECT _ok FROM ")
		writeName(cteBase, id)
		b.WriteString(") AS ")
		writeName(aliasBase, id)
	}

	hasResultCols := desc != nil && (desc.StmtVerb == VerbSelect || desc.HasReturning)
	if hasResultCols {
		// _f carries the assertion / condition CTEs; they have side effects (an error, set_config) that
		// MUST run exactly when the batch runs, even if _sqlgen_op yields no rows. A plain join against
		// _f let PostgreSQL prune its unused columns and never evaluate the CTEs. Making _f the outer
		// side of a LATERAL join whose inner side references every _f column forces it to be evaluated
		// first, whatever the planner decides about join order or column pruning.
		b.WriteString(" SELECT _r.* FROM (SELECT 1 AS _o")
		guards(writeGuardRead)
		b.WriteString(") AS _f CROSS JOIN LATERAL (SELECT * FROM _sqlgen_op WHERE _f._o IS NOT NULL")
		guards(func(aliasBase, _ string, id int) {
			b.WriteString(" AND _f.")
			writeName(aliasBase, id)
			b.WriteString(" IS NOT NULL")
		})
		b.WriteString(") AS _r")
		if cur.sortKeys {
			writeSortKeyOrder(b, desc, in, "_r")
		}
		return
	}
	// Every guard is read by a scalar subquery in the target list, which a statement can never drop:
	// an unreferenced CTE (here an assertion whose only trace would be an overflow error, or a
	// set_config) is pruned by PostgreSQL. The first column is the affected-row count.
	b.WriteString(" SELECT (SELECT COUNT(*) FROM _sqlgen_op) AS _cnt")
	guards(writeGuardRead)
	return
}

// BuildComposedSQL renders desc with in for dialect using a single pre-sized strings.Builder.
func BuildComposedSQL(desc *QueryDescriptor, in *RenderInput, dialect Dialect) string {
	if desc == nil {
		return ""
	}
	var emptyIn RenderInput
	if in == nil {
		in = &emptyIn
	}
	if desc.StaticSQL != "" && len(in.BranchGates) == 0 && in.ColMask == 0 && in.FlagMask == 0 && len(in.ColPreds) == 0 {
		if len(desc.Slots) == 0 || (dialect == DialectDollar) == strings.Contains(desc.StaticSQL, "$1") {
			return desc.StaticSQL
		}
	}
	est := estimateOpBytes(desc, in, nil)
	var b strings.Builder
	b.Grow(est)
	_, _ = streamOpSQL(&b, dialect, desc, in, nil, false, nil, 0, nil, nil) // no guard; gates only in tests
	return b.String()
}

// dropCondArgs undoes what renderPipelineBatch changed in the operations besides their SQL: it restores their
// own Args where it rewrote them (condition arguments appended, forwarded values removed) and drops what it set
// for the Try blocks, so that a batch a pipeliner declined (ErrWireNotApplicable) runs
// sequentially as queued, and a batch rendered again starts from the operations as queued.
func dropCondArgs(ops []PipelineOp) {
	for i := range ops {
		op := &ops[i]
		if op.argsRewritten {
			op.Args = op.origArgs
			op.origArgs = nil
			op.argsRewritten = false
		}
		op.CheckSQL = ""
		op.Try, op.Decorators.tryRecord = nil, 0
	}
}

// writeCheckSQL writes the statement that fails (22P02 with the marker sqlgen:ref:<ID>:<record>) when op's
// branch gates are open and one of its forwarded values is unresolved: the first in argument order, so
// that the error names the same producer as on the sequential path. With tryRecord > 0 (1 + the number of the
// Try block that catches the failure) it records u<ID>:<record> as the block's outcome instead (try_wire.go).
func writeCheckSQL(b *strings.Builder, op *PipelineOp, tryRecord int) {
	var numBuf [20]byte
	b.WriteString("SELECT CASE")
	if gates := op.Input.BranchGates; len(gates) > 0 {
		cur := streamCursor{dialect: DialectDollar}
		b.WriteString(" WHEN (")
		cur.writeBranchGates(b, gates)
		b.WriteString(") IS NOT TRUE THEN 1")
	}
	op.forEachRef(func(r *argRef) {
		b.WriteString(" WHEN COALESCE(left(")
		writeValSetting(b, numBuf[:0], r.id)
		b.WriteString(", 1), '') NOT IN ('v', 'n') THEN ")
		if tryRecord > 0 {
			b.WriteString("length(set_config('sqlgen.t")
			b.Write(strconv.AppendInt(numBuf[:0], int64(tryRecord-1), 10))
			b.WriteString("', '" + string(tryUnresolved))
		} else {
			b.WriteString("('" + wireRefMarker)
		}
		b.Write(strconv.AppendInt(numBuf[:0], int64(r.id), 10))
		b.WriteString(":' || COALESCE(")
		writeValSetting(b, numBuf[:0], r.id)
		if tryRecord > 0 {
			b.WriteString(", '?'), true))")
		} else {
			b.WriteString(", '?'))::int")
		}
	})
	b.WriteString(" ELSE 1 END")
}

// plain reports whether op runs its statement's text as the cache holds it: no gate, predicate, guard or
// forwarded value of the batch's makes the runtime render it for the batch.
func (op *PipelineOp) plain() bool {
	return !op.Decorators.IsAbort &&
		!op.Decorators.guarded() &&
		len(op.Input.BranchGates) == 0 &&
		len(op.Input.ColPreds) == 0 &&
		op.nRefs == 0
}

// hintPipelineOps sets PipelineOp.Prepare for a batch its driver renders itself (mysqlwire), as
// renderPipelineBatch does for one the runtime renders, and leaves op.SQL alone. An operation whose input is its
// statement's own counts towards making the statement hot (touch), guarded or not: a guard only adds statements
// of its own around it, and touch caches the text of the input, which is the plain statement's. One whose input
// carries the batch's gates, predicates or forwarded values only reads the cache (renderedHint).
func hintPipelineOps(cache *StmtCache, dialect Dialect, ops []PipelineOp) {
	if cache == nil || cache.mode.Load() != modeInband {
		return
	}
	for i := range ops {
		op := &ops[i]
		switch {
		case op.Decorators.IsAbort:
			op.Prepare = 0
		case len(op.Input.BranchGates) == 0 && len(op.Input.ColPreds) == 0 && op.nRefs == 0:
			_, op.Prepare, _ = cache.touch(op, dialect)
		default:
			op.Prepare = cache.renderedHint(op)
		}
	}
}

// renderPipelineBatch renders all PipelineOp SQL strings for a batch using at most a single strings.Builder.
// The operations that need the server's parameter types (needsParamTypes) get them from cache or from d
// (describeParamTypes). An error (wrapping ErrWireNotApplicable) means the batch cannot be rendered for the
// PostgreSQL flavor: forwarded values need the $N dialect (set_config / current_setting), and the
// parameter types must be known.
func renderPipelineBatch(ctx context.Context, d paramDescriber, dialect Dialect, cache *StmtCache, tr *tries, ops []PipelineOp) error {
	if len(ops) == 0 {
		return nil
	}
	dropCondArgs(ops) // a batch rendered again (retried) binds them once
	if tr != nil {
		if dialect != DialectDollar {
			return NotApplicable(FallbackTry, "Try blocks need the $N dialect on this flavor")
		}
		prepareTries(tr, ops)
	}
	type opSpan struct {
		start  int
		end    int
		render bool
	}
	var stackSpans [32]opSpan
	var spans []opSpan
	if len(ops) <= len(stackSpans) {
		spans = stackSpans[:len(ops)]
	} else {
		spans = make([]opSpan, len(ops))
	}

	totalEst := 0
	for i := range ops {
		op := &ops[i]
		if (op.nRefs > 0 || len(op.Decorators.ValRecs) > 0) && dialect != DialectDollar {
			return NotApplicable(FallbackServer, "%s: forwarded values need the $N dialect on this flavor", opLabel(op))
		}
		if why := op.gatedNeedsSequential(len(op.Input.BranchGates) > 0); why != "" {
			return NotApplicable(FallbackStatement, "%s: %s", opLabel(op), why)
		}
		if op.plain() {
			if text, prepare, ok := cache.touch(op, dialect); ok {
				op.SQL, op.Prepare, op.renderedSQL = text, prepare, ""
				continue
			}
		}
		op.Prepare, op.renderedSQL = 0, "" // until its text is final (hintRendered)
		spans[i].render = true
	}

	var types [][]string
	if dialect == DialectDollar {
		var err error
		cockroach := float4OnlyBinary(d)
		if types, err = describeParamTypes(ctx, d, cache, ops, cockroach); err != nil {
			return err
		}
		if err = bindAsSequential(ops, types, cockroach); err != nil {
			return err
		}
	}
	for i := range ops {
		if spans[i].render {
			var t []string
			if types != nil {
				t = types[i]
			}
			totalEst += estimateWireOpBytes(&ops[i], t)
		}
	}
	if totalEst == 0 {
		if tr != nil {
			lowerTries(tr, ops)
		}
		return nil
	}

	var b strings.Builder
	b.Grow(totalEst)

	var extra []any
	var checks []int // per op with forwarded values: start, end of its CheckSQL in the master string
	for i := range ops {
		if !spans[i].render {
			continue
		}
		op := &ops[i]
		var refs *refSlots
		if op.nRefs > 0 {
			refs = newRefSlots(op.Args)
			checks = append(checks, i, b.Len())
			writeCheckSQL(&b, op, 0)
			checks = append(checks, b.Len())
		}
		spans[i].start = b.Len()
		extra = extra[:0]
		own := len(op.Args) - op.nRefs
		var opTypes []string
		if types != nil {
			opTypes = types[i]
		}
		at, err := streamOpSQL(&b, dialect, op.Desc, &op.Input, &op.Decorators, op.IsSingleRow, &extra, own, refs, opTypes)
		if err != nil {
			return fmt.Errorf("%s: %w", opLabel(op), err) // the caller restores the arguments (dropCondArgs)
		}
		if len(extra) > 0 || refs != nil {
			// never into the pooled argument buffer
			args := make([]any, 0, own)
			for _, a := range op.Args {
				if _, isRef := a.(*argRef); !isRef {
					args = append(args, a)
				}
			}
			if !op.argsRewritten {
				op.origArgs, op.argsRewritten = op.Args, true
			}
			op.Args = spliceColArgs(dialect, args, extra, at)
		}
		op.overflowGuard = dialect != DialectDollar && (op.Decorators.IsAbort || op.Decorators.AssertRows >= 0)
		spans[i].end = b.Len()
	}

	master := b.String()
	for i := range ops {
		if spans[i].render {
			ops[i].SQL = master[spans[i].start:spans[i].end]
		}
	}
	for k := 0; k < len(checks); k += 3 {
		ops[checks[k]].CheckSQL = master[checks[k+1]:checks[k+2]]
	}
	if tr != nil {
		lowerTries(tr, ops)
	}
	for i := range ops {
		if spans[i].render { // its final text: lowerTries rewrites an Abort's
			cache.hintRendered(&ops[i])
		}
	}
	return nil
}
