package genrt

import (
	"errors"
	"slices"
	"strconv"
	"strings"
)

func opLabel(op *PipelineOp) string {
	if n := op.qualName(); n != "" {
		return n
	}
	return "pipeline statement"
}

// cursor returns the (reused) placeholder cursor, reset for one statement of operation i. At most one
// statement is being written at a time, so one cursor serves the whole batch.
func (r *mysqlBatchRender) cursor(i int, failGate bool) *streamCursor {
	r.st = mysqlArgs{fl: r.o.Flavor, args: r.args[i]}
	r.my = mysqlCursor{st: &r.st, failGate: failGate, scope: r.scope}
	r.cur = streamCursor{dialect: DialectQuestion, paramIdx: 1, my: &r.my}
	return &r.cur
}

// writeOwnGates writes the condition under which the operation being rendered runs, given that no earlier guard
// failed: the gates of its enclosing If branches and the scope of the Try blocks around it (1 when it has none).
func (r *mysqlBatchRender) writeOwnGates(gates []BranchGate) {
	if len(gates) == 0 && r.scope == "" {
		r.b.WriteByte('1')
		return
	}
	m := mysqlCursor{scope: r.scope}
	m.writeGates(&r.b, gates, r.numBuf[:0])
}

// failVar is the variable a verdict of the operation being rendered is recorded in: @sqlgen_f (it fails the
// batch), or @sqlgen_t<n> of the Try block n that catches it. caught reports the latter.
func (r *mysqlBatchRender) failVar() (name string, caught bool) {
	if c := r.at.catcher(); c != nil {
		return mysqlTryVar('t', c.num), true
	}
	return "@sqlgen_f", false
}

// writeFailSet writes the statement that records operation i as the first failed guard when it is not
// already failed, its own gates are open and, for an assertion, the recorded count differs from want.
// writeCount writes the row count of operation i, op: at most 1 for a one operation, as on the sequential
// path (see RowFuture.AssertFound).
func (r *mysqlBatchRender) writeCount(i int, op *PipelineOp) {
	if op.IsSingleRow {
		r.b.WriteString("LEAST(@sqlgen_n")
		r.num(i)
		r.b.WriteString(",1)")
		return
	}
	r.b.WriteString("@sqlgen_n")
	r.num(i)
}

func (r *mysqlBatchRender) writeFailSet(i int, gates []BranchGate, want *int64) {
	v, caught := r.failVar()
	r.b.WriteString("SET " + v + "=IF(")
	if !caught { // in a block, the scope says that the block has not failed yet
		r.b.WriteString(v + "<0 AND ")
	}
	r.b.WriteByte('(')
	r.writeOwnGates(gates)
	r.b.WriteByte(')')
	if want != nil {
		r.b.WriteString(" AND NOT (")
		r.writeCount(i, &r.ops[i])
		r.b.WriteString("<=>")
		r.b.Write(strconv.AppendInt(r.numBuf[:0], *want, 10))
		r.b.WriteByte(')')
	}
	r.b.WriteByte(',')
	r.num(i)
	r.b.WriteString("," + v + ");")
}

func (r *mysqlBatchRender) renderOp(i int, op *PipelineOp, failGate bool) error {
	dec := &op.Decorators
	r.b.WriteString("SET @sqlgen_p=")
	r.num(i)
	r.b.WriteByte(';')
	if dec.IsAbort {
		r.writeFailSet(i, op.Input.BranchGates, nil)
		return nil
	}
	desc := op.Desc
	if desc == nil {
		return errors.New("operation without a statement descriptor")
	}
	if why := op.gatedNeedsSequential(len(op.Input.BranchGates) > 0 || r.scope != ""); why != "" {
		return NotApplicable(FallbackStatement, "%s", why)
	}
	if desc.readsLastInsertID() {
		// the batch resets the server's value around every INSERT to read the key it generated
		return NotApplicable(FallbackStatement, "the statement reads LAST_INSERT_ID() itself, which the batch resets around INSERTs to report LastInsertId")
	}
	hasRes := op.HasResultCols
	isSelect := desc.StmtVerb == VerbSelect
	if hasRes && !isSelect && !r.o.Flavor.Returning {
		return NotApplicable(FallbackServer, "a statement with RETURNING has no equivalent on this server")
	}
	guarded := dec.guarded()
	counter := hasRes && !isSelect && guarded
	if r.o.InTx && dec.AssertRows >= 0 {
		r.b.WriteString("SAVEPOINT ")
		r.b.WriteString(r.batch.savepointName(i))
		r.b.WriteByte(';')
		r.batch.flags[i] |= opSavepoint
	}
	if op.nRefs > 0 {
		if err := r.writeRefChecks(i, op); err != nil {
			return err
		}
	}
	if counter {
		r.b.WriteString("SET @sqlgen_k=0;")
		r.batch.flags[i] |= opTrim
	}
	if hasRes {
		r.batch.sets = append(r.batch.sets, i)
	}
	// Forwarded values this operation produces: a row value is assigned while the row is returned (an
	// extra, trimmed column), the generated id is read after the statement. Every variable is reset first.
	//
	//
	// The generated key an INSERT reports as LastInsertId is read the same way (LAST_INSERT_ID() after the
	// statement, reset before it so that "no key generated" reads 0 as the OK packet does), and the session's
	// value is restored behind it (writeLastIDReset). A statement that reads LAST_INSERT_ID() itself would see
	// the reset, so such a batch runs sequentially.
	var rowRec *ValRec
	capID, resetID := false, false
	op.lastID, op.lastIDKnown = 0, false
	if !hasRes && (desc.StmtVerb == VerbInsert || desc.StmtVerb == VerbOther) {
		capID, resetID = true, true
		r.writeLastIDReset(op.Input.BranchGates)
	} else if !hasRes {
		op.lastID, op.lastIDKnown = 0, true // an UPDATE / DELETE generates no key
	}
	for k := range dec.ValRecs {
		vr := &dec.ValRecs[k]
		if vr.LastInsertID {
			if !resetID {
				r.writeLastIDReset(nil)
				resetID = true
			}
			continue
		}
		if !hasRes || rowRec != nil || vr.Col == "" {
			return NotApplicable(FallbackStatement, "a forwarded value needs a statement with one result column")
		}
		rowRec = vr
		r.b.WriteString("SET @sqlgen_v")
		r.num(vr.ID)
		r.b.WriteString("=NULL;")
		r.batch.flags[i] |= opTrimVal
	}

	// The condition columns a condition recorded by this operation reads: each is folded, while the rows are
	// returned, into @sqlgen_w<col> (1 until a row has a 0 in the column), so that the SELECT runs once and
	// the condition comes from the rows it returned.
	var wcCols []int
	if isSelect && hasRes {
		wcCols = r.colPredCols(op)
	}
	if len(wcCols) > 0 && !r.o.Flavor.Forwarding {
		return NotApplicable(FallbackServer, "the server does not run an assignment inside an expression, which a condition on a column needs")
	}
	for _, k := range wcCols {
		r.b.WriteString("SET @sqlgen_w")
		r.num(k)
		r.b.WriteString("=1;")
	}
	if len(wcCols) > 0 {
		r.batch.setExtraTrim(i, len(wcCols))
	}

	if err := r.statement(i, op, failGate, opStatement{counter: counter, rowRec: rowRec, wcCols: wcCols}); err != nil {
		return err
	}

	if op.mysqlNeedsCount() {
		r.b.WriteString("SET @sqlgen_n")
		r.num(i)
		switch {
		case counter:
			r.b.WriteString("=@sqlgen_k;")
		case hasRes:
			r.b.WriteString("=FOUND_ROWS();")
		default:
			r.b.WriteString("=ROW_COUNT();")
		}
		if !hasRes || dec.AssertRows >= 0 || len(dec.ValRecs) > 0 {
			r.batch.sum = append(r.batch.sum, sumCol{kind: sumCount, op: i})
		}
	}
	idVal := 0 // the forwarded value that already holds the key (LastInsertIDArg), if any
	for k := range dec.ValRecs {
		if vr := &dec.ValRecs[k]; vr.LastInsertID {
			r.b.WriteString("SET @sqlgen_v")
			r.num(vr.ID)
			r.b.WriteString("=" + mysqlReadID + ";")
			idVal = vr.ID
		}
	}
	if capID {
		if idVal == 0 {
			r.b.WriteString("SET @sqlgen_l")
			r.num(i)
			r.b.WriteString("=" + mysqlReadID + ";")
		}
		r.batch.sum = append(r.batch.sum, sumCol{kind: sumLastID, op: i, extra: idVal})
	}
	if resetID {
		r.b.WriteString(mysqlRestoreID)
	}
	if dec.AssertRows >= 0 {
		r.writeFailSet(i, op.Input.BranchGates, &dec.AssertRows)
	}
	if dec.ProduceCond != nil {
		if err := r.writeRecord('c', dec.CondID, dec.ProduceCond, i, op); err != nil {
			return err
		}
		r.batch.sum = append(r.batch.sum, sumCol{kind: sumCond, op: i})
		for j := range dec.ExtraConds {
			ec := &dec.ExtraConds[j]
			if err := r.writeRecord('c', ec.CondID, ec.Cond, i, op); err != nil {
				return err
			}
			r.batch.sum = append(r.batch.sum, sumCol{kind: sumExtra, op: i, extra: j})
		}
	}
	for j := range dec.LeafRecs {
		lr := &dec.LeafRecs[j]
		if err := r.writeRecord(mysqlLeafKind, lr.CondID, lr.Cond, i, op); err != nil {
			return err
		}
	}
	return nil
}

// opStatement is how renderOp decided to write an operation's statement: with the counter of the rows a RETURNING
// statement returned, assigning a forwarded value from its rows (rowRec), and folding condition columns (wcCols).
type opStatement struct {
	counter bool
	rowRec  *ValRec
	wcCols  []int
}

// mysqlMaxPlaceholders is the most placeholders a prepared statement may have (MySQL, MariaDB and TiDB).
const mysqlMaxPlaceholders = 65535

// statement writes operation i's statement, ';' included. A hot operation (PipelineOp.Prepare) runs as a
// statement prepared on the connection, when the batch has a preparer that has room for it: its text, with a
// placeholder for every value, is prepared under the name the preparer gives (PREPARE, unless the connection
// holds it already), and executed with the values bound through session variables. That is the only
// difference from the literal statement, which it replaces at the same place of the batch (StatementAt): what
// runs before and after it, and what it does, are the same. Only a SELECT, INSERT, UPDATE or DELETE is prepared:
// the server prepares any of them, and none can raise what the driver takes for its EXECUTE's failure (a statement
// the session does not hold, too many prepared statements), as a CALL or other statement of the application's
// could after doing some of its work.
func (r *mysqlBatchRender) statement(i int, op *PipelineOp, failGate bool, s opStatement) error {
	r.batch.stmtAt[i] = r.b.Len()
	if (op.Prepare > 0 || op.renderHint != nil) && r.o.Preparer != nil && op.Desc.StmtVerb != VerbOther {
		r.sb.Reset()
		if err := r.writeStatement(&r.sb, i, op, failGate, s, true); err != nil {
			return err
		}
		if op.Prepare == 0 { // the text rendered for the batch is the statement its hotness counts
			_, op.Prepare, _ = op.renderHint.countRendered(op, r.sb.String())
		}
		if op.Prepare > 0 && r.named(i, op) {
			return nil
		}
	}
	if err := r.writeStatement(&r.b, i, op, failGate, s, false); err != nil {
		return err
	}
	r.b.WriteByte(';')
	return nil
}

// writeStatement writes operation i's statement to w, its values as literals or, with placeholders, as '?'
// (collected in r.st.bind).
func (r *mysqlBatchRender) writeStatement(w *strings.Builder, i int, op *PipelineOp, failGate bool, s opStatement, placeholders bool) error {
	num := func(n int) { w.Write(strconv.AppendInt(r.numBuf[:0], int64(n), 10)) }
	desc := op.Desc
	isSelect := desc.StmtVerb == VerbSelect
	cur := r.cursor(i, failGate)
	cur.my.st.placeholders = placeholders
	cur.my.keepResultSet = op.HasResultCols && desc.StmtVerb == VerbDelete
	wrapped := isSelect && (s.rowRec != nil || len(s.wcCols) > 0)
	if wrapped {
		// The assignments run over the rows actually returned: a derived table fixes the evaluation order
		// relative to ORDER BY / LIMIT (unspecified for a user variable in the select list otherwise).
		w.WriteString("SELECT _sqlgen_op.*")
		if s.rowRec != nil {
			w.WriteString(",(@sqlgen_v")
			num(s.rowRec.ID)
			w.WriteString(":=_sqlgen_op.")
			w.WriteString(s.rowRec.Col)
			w.WriteByte(')')
		}
		for _, k := range s.wcCols {
			w.WriteString(",(@sqlgen_w")
			num(k)
			w.WriteString(":=@sqlgen_w")
			num(k)
			w.WriteString(" AND _sqlgen_op._sqlgen_wc")
			num(k)
			w.WriteByte(')')
		}
		w.WriteString(" FROM (")
	}
	streamCoreStatement(w, cur, desc, &op.Input)
	if s.counter {
		w.WriteString(", (@sqlgen_k:=@sqlgen_k+1)")
	}
	if wrapped {
		w.WriteString(") AS _sqlgen_op")
	} else if s.rowRec != nil {
		// MariaDB INSERT / DELETE ... RETURNING: one more item of the RETURNING list.
		w.WriteString(", (@sqlgen_v")
		num(s.rowRec.ID)
		w.WriteString(":=")
		w.WriteString(s.rowRec.Expr)
		w.WriteByte(')')
	}
	if cur.my.st.err != nil {
		return cur.my.st.err
	}
	if r.scope != "" && !cur.my.gated {
		// Only a statement that generated code did not render lacks the slots for its gates. In a Try block it would
		// run whatever the block's state says: in an Else, after the block committed.
		return NotApplicable(FallbackStatement, "the statement has no place for the gates of the Try blocks around it")
	}
	return nil
}

// named writes operation i's statement, rendered with placeholders in r.sb (values in r.st.bind), as the
// execution of a statement prepared on the connection, and reports whether it did: not when the text cannot be
// quoted as it is (a backslash, whose meaning depends on sql_mode, or a character set where a quote may hide in a
// multi-byte character), has too many placeholders, or the preparer has no room for it. Plain values are bound
// through @sqlgen_a<k> (k: the placeholder's position), forwarded values through their own variables.
func (r *mysqlBatchRender) named(i int, op *PipelineOp) bool {
	text, bind := r.sb.String(), r.st.bind
	if len(bind) > mysqlMaxPlaceholders || !r.o.Flavor.plainQuotable(text) {
		return false
	}
	name, prepare, ok := r.o.Preparer.Plan(i, text, op.Prepare)
	if !ok {
		return false
	}
	sep := "SET "
	if prepare {
		if r.batch.prepMark == "" {
			r.batch.prepMark = newMySQLTryMarker()
		}
		r.batch.flags[i] |= opPrepares
		// @sqlgen_m tells a PREPARE that failed (PrepareFailed) from any other statement of the operation
		r.b.WriteString("SET @sqlgen_m=")
		r.o.Flavor.writeString(&r.b, r.batch.prepValue(i, false))
		r.b.WriteString(";PREPARE " + name + " FROM ")
		r.o.Flavor.writeString(&r.b, text)
		r.b.WriteString(";SET @sqlgen_m=")
		r.o.Flavor.writeString(&r.b, r.batch.prepValue(i, true))
		sep = ","
	}
	for k, v := range bind {
		if _, ref := v.(*argRef); ref {
			continue
		}
		r.b.WriteString(sep + "@sqlgen_a")
		r.num(k + 1)
		r.b.WriteByte('=')
		r.o.Flavor.writeLiteral(&r.b, v)
		sep = ","
		r.batch.args = max(r.batch.args, k+1)
	}
	if sep == "," {
		r.b.WriteByte(';')
	}
	r.b.WriteString("EXECUTE " + name)
	sep = " USING "
	for k, v := range bind {
		r.b.WriteString(sep)
		sep = ","
		if ref, ok := v.(*argRef); ok {
			r.b.WriteString("@sqlgen_v")
			r.num(ref.id)
			continue
		}
		r.b.WriteString("@sqlgen_a")
		r.num(k + 1)
	}
	r.b.WriteByte(';')
	r.batch.flags[i] |= opNamed
	return true
}

// clearValues renders the batch's last statement (MySQLBatch.clear): it sets to NULL the session variables that hold
// its argument values (the @sqlgen_a<k> of its prepared statements, at least MySQLRenderOptions.ClearArgs of them)
// and its forwarded values, so that none outlives the batch in a session that goes back to the pool. It comes after
// everything that reads them; the values are constants, so one SET assigns them all.
func (r *mysqlBatchRender) clearValues(ops []PipelineOp) {
	var b strings.Builder
	sep := "SET "
	for k := 1; k <= max(r.batch.args, r.o.ClearArgs); k++ {
		b.WriteString(sep + "@sqlgen_a" + strconv.Itoa(k) + "=NULL")
		sep = ","
	}
	for i := range ops {
		for _, vr := range ops[i].Decorators.ValRecs {
			b.WriteString(sep + "@sqlgen_v" + strconv.Itoa(vr.ID) + "=NULL")
			sep = ","
		}
	}
	if sep == "," {
		b.WriteByte(';')
	}
	r.batch.clear = b.String()
}

const (
	// mysqlNoID is what LAST_INSERT_ID() is set to before an INSERT: no id is generated while the value is
	// still this one. It is not 0 because TiDB does not take LAST_INSERT_ID(0) (a value that is not
	// positive leaves the previous one in place). No AUTO_INCREMENT column reaches it.
	mysqlNoID = "9223372036854775807"
	// mysqlReadID is the id an INSERT generated: its first one, or 0 when it generated none.
	mysqlReadID = "IF(LAST_INSERT_ID()=" + mysqlNoID + ",0,LAST_INSERT_ID())"
	// mysqlRestoreID gives the session back the LAST_INSERT_ID() it had before the reset (@sqlgen_lid) when the
	// statement generated no key: the value the sequential path leaves. Otherwise it sets the value it has. The
	// value to restore is never 0 (see writeLastIDReset), which TiDB would not take. The condition is in the
	// argument: TiDB evaluates LAST_INSERT_ID(x) inside an IF whatever the condition.
	mysqlRestoreID = "DO LAST_INSERT_ID(IF(LAST_INSERT_ID()=" + mysqlNoID + ",@sqlgen_lid,LAST_INSERT_ID()));"
)

// writeLastIDReset writes the statements that reset the server's LAST_INSERT_ID() to mysqlNoID before an
// INSERT, after saving the session's value in @sqlgen_lid (mysqlRestoreID gives it back). The reset happens when
// the operation's own If gates are open (a statement that does not run leaves the value alone) and the value is not
// 0: from 0, a statement that generates no key leaves 0, which reads as "none" already. Otherwise the value is set
// to what it is (see mysqlRestoreID for why the condition is in the argument).
func (r *mysqlBatchRender) writeLastIDReset(gates []BranchGate) {
	r.batch.resetsID = true
	r.b.WriteString("SET @sqlgen_lid=LAST_INSERT_ID();DO LAST_INSERT_ID(IF(")
	if len(gates) > 0 || r.scope != "" {
		r.b.WriteByte('(')
		r.writeOwnGates(gates)
		r.b.WriteString(") AND ")
	}
	r.b.WriteString("@sqlgen_lid<>0," + mysqlNoID + ",@sqlgen_lid));")
}

// readsLastInsertID reports whether the statement's own SQL mentions LAST_INSERT_ID (a child INSERT that takes
// its parent's key from the server, for one). The answer is cached.
func (d *QueryDescriptor) readsLastInsertID() bool {
	switch d.readsLastID.Load() {
	case 1:
		return false
	case 2:
		return true
	}
	v := uint32(1)
	if descMentions(d, "last_insert_id", 0) {
		v = 2
	}
	d.readsLastID.Store(v)
	return v == 2
}

func descMentions(d *QueryDescriptor, lower string, depth int) bool {
	if d == nil || depth > 8 {
		return false
	}
	for _, s := range d.Segments {
		if containsFold(s, lower) {
			return true
		}
	}
	for i := range d.Slots {
		if descMentions(d.Slots[i].Inner, lower, depth+1) {
			return true
		}
	}
	return false
}

// containsFold reports whether s contains lower (ASCII lower case) ignoring the case of s.
func containsFold(s, lower string) bool {
	n := len(lower)
	for i := 0; i+n <= len(s); i++ {
		j := 0
		for ; j < n; j++ {
			c := s[i+j]
			if 'A' <= c && c <= 'Z' {
				c += 'a' - 'A'
			}
			if c != lower[j] {
				break
			}
		}
		if j == n {
			return true
		}
	}
	return false
}

// writeRefChecks writes, for consumer i, one check per forwarded value it uses (in argument order): when
// its gates are open, no earlier guard failed and the value is unresolved, it records the value's ID in
// @sqlgen_r and len(ops)+i in @sqlgen_f, which gates the consumer and everything after it off (nothing of
// the consumer ran, so no savepoint is needed); MySQLBatch.Apply builds the *ArgError. A Try block n that
// catches the verdict records them in @sqlgen_u<n> and @sqlgen_t<n> instead.
func (r *mysqlBatchRender) writeRefChecks(i int, op *PipelineOp) error {
	var err error
	fail, caught := r.failVar()
	vars := [2]string{"@sqlgen_r", fail}
	if c := r.at.catcher(); caught {
		vars[0] = mysqlTryVar('u', c.num)
	}
	op.forEachRef(func(ref *argRef) {
		j := opIndex(r.ops, ref.op)
		if j < 0 || j >= i {
			if err == nil {
				err = NotApplicable(FallbackStatement, "a forwarded value's producer is not an earlier operation of the batch")
			}
			return
		}
		for k, v := range vars {
			r.b.WriteString("SET " + v + "=IF(")
			if !caught { // in a block, the scope says that the block has not failed yet
				r.b.WriteString(fail + "<0 AND ")
			}
			r.b.WriteByte('(')
			r.writeOwnGates(op.Input.BranchGates)
			r.b.WriteString(") AND NOT COALESCE(@sqlgen_n")
			r.num(j)
			r.b.WriteString("=1")
			if ref.lastID {
				r.b.WriteString(" AND @sqlgen_v")
				r.num(ref.id)
				r.b.WriteString("<>0")
			}
			r.b.WriteString(",0),")
			if k == 0 {
				r.num(ref.id)
			} else {
				r.num(len(r.ops) + i)
			}
			r.b.WriteString("," + v + ");")
		}
	})
	return err
}

// colPredCols lists, in order, the distinct condition columns (1-based) that the conditions op records read
// from its own rows.
func (r *mysqlBatchRender) colPredCols(op *PipelineOp) []int {
	var cols []int
	var walk func(c *PipelineCond)
	walk = func(c *PipelineCond) {
		if c == nil {
			return
		}
		switch c.kind {
		case condColPred:
			if c.recorded == 0 && c.op != nil && c.col != 0 && !slices.Contains(cols, c.col) {
				cols = append(cols, c.col)
			}
		case condAnd, condOr:
			walk(c.left)
			walk(c.right)
		case condNot:
			walk(c.left)
		}
	}
	dec := &op.Decorators
	walk(dec.ProduceCond)
	for i := range dec.ExtraConds {
		walk(dec.ExtraConds[i].Cond)
	}
	for i := range dec.LeafRecs {
		walk(dec.LeafRecs[i].Cond)
	}
	slices.Sort(cols)
	return cols
}

// countColPred counts the column leaves of c over the rows of the statement that evaluates it.
func (c *PipelineCond) countColPred() int {
	if c == nil {
		return 0
	}
	switch c.kind {
	case condColPred:
		if c.recorded == 0 && c.op != nil {
			return 1
		}
		return 0
	case condAnd, condOr:
		return c.left.countColPred() + c.right.countColPred()
	case condNot:
		return c.left.countColPred()
	}
	return 0
}

// mysqlLeafKind names the session variable @sqlgen_e<ID> that records the leaf of a compound condition whose
// condition ID is ID (OpDecorators.LeafRecs). Each kind of variable has a letter of its own: @sqlgen_l<i> is the
// key the INSERT at operation i generated, and condition IDs and operation indexes overlap.
const mysqlLeafKind = 'e'

// writeRecord writes `SET @sqlgen_<kind><id>=COALESCE(<cond>,0);`.
func (r *mysqlBatchRender) writeRecord(kind byte, id int, c *PipelineCond, i int, op *PipelineOp) error {
	r.b.WriteString("SET @sqlgen_")
	r.b.WriteByte(kind)
	r.num(id)
	r.b.WriteString("=COALESCE(")
	if err := r.writeCond(c, i, op); err != nil {
		return err
	}
	r.b.WriteString(",0);")
	return nil
}

// writeCond writes c as an expression over the session variables of the statements already run. A leaf
// over another operation reads the value that operation recorded; a leaf over this operation is 0 when
// the operation's own gates are closed (it did not run), as PipelineCond.eval treats a skipped one.
func (r *mysqlBatchRender) writeCond(c *PipelineCond, i int, op *PipelineOp) error {
	if c == nil {
		r.b.WriteByte('1')
		return nil
	}
	switch c.kind {
	case condAnd, condOr:
		r.b.WriteByte('(')
		if err := r.writeCond(c.left, i, op); err != nil {
			return err
		}
		if c.kind == condAnd {
			r.b.WriteString(" AND ")
		} else {
			r.b.WriteString(" OR ")
		}
		if err := r.writeCond(c.right, i, op); err != nil {
			return err
		}
		r.b.WriteByte(')')
	case condNot:
		r.b.WriteString("NOT (")
		if err := r.writeCond(c.left, i, op); err != nil {
			return err
		}
		r.b.WriteByte(')')
	default:
		return r.writeLeaf(c, i, op)
	}
	return nil
}

func (r *mysqlBatchRender) writeLeaf(c *PipelineCond, i int, op *PipelineOp) error {
	if c.recorded != 0 {
		r.b.WriteString("COALESCE(@sqlgen_")
		r.b.WriteByte(mysqlLeafKind)
		r.num(c.recorded)
		r.b.WriteString(",0)")
		return nil
	}
	if c.op == nil {
		r.b.WriteByte('0')
		return nil
	}
	gated := len(op.Input.BranchGates) > 0 || r.scope != ""
	if gated {
		r.b.WriteString("IF(")
		r.writeOwnGates(op.Input.BranchGates)
		r.b.WriteByte(',')
	}
	switch c.kind {
	case condRowsEq, condRowsGt, condRowsGe, condRowsLt, condRowsLe:
		r.writeCount(i, op)
		switch c.kind {
		case condRowsEq:
			r.b.WriteByte('=')
		case condRowsGt:
			r.b.WriteByte('>')
		case condRowsGe:
			r.b.WriteString(">=")
		case condRowsLt:
			r.b.WriteByte('<')
		case condRowsLe:
			r.b.WriteString("<=")
		}
		r.b.Write(strconv.AppendInt(r.numBuf[:0], c.threshold, 10))
	case condColPred:
		if op.Desc == nil || op.Desc.StmtVerb != VerbSelect {
			return NotApplicable(FallbackStatement, "a column condition over a statement that is not a SELECT cannot run it twice")
		}
		if c.col == 0 {
			r.b.WriteByte('0')
			break
		}
		// At least one row, and the column was 1 in every row the statement returned (renderOp folded it into
		// @sqlgen_w<col> while the rows were sent): the condition comes from the rows the client got.
		r.b.WriteString("(@sqlgen_n")
		r.num(i)
		r.b.WriteString(">0 AND @sqlgen_w")
		r.num(c.col)
		r.b.WriteString("=1)")
	}
	if gated {
		r.b.WriteString(",0)")
	}
	return nil
}

// dummyGates pads a RenderInput so that the shared descriptor estimator counts one more gate.
var dummyGates [65]BranchGate

// estimateMySQLOpBytes bounds the bytes RenderMySQLBatch writes for op (args are its normalized
// arguments), summary included.
func estimateMySQLOpBytes(fl *MySQLFlavor, op *PipelineOp, args []any) int {
	in := op.Input
	// A gate over the outcome of a Try block is written out, and each block around the operation adds a term.
	numGates := gateUnits(in.BranchGates) + mysqlScopeTerms(op)
	// The failure gate counts as one more gate.
	if numGates+1 < len(dummyGates) {
		in.BranchGates = dummyGates[:numGates+1]
	} else {
		in.BranchGates = make([]BranchGate, numGates+1)
	}
	g := 56 * (numGates + 1)
	dec := &op.Decorators
	total := 160 + 20 // SET @sqlgen_p, SAVEPOINT, counter, summary column
	if dec.IsAbort {
		return total + 120 + g
	}
	lits := 0
	for _, a := range args {
		lits += fl.literalBound(a)
	}
	var core int
	if op.Desc != nil {
		cur := estCursor{}
		core = estimateDescriptorBytes(op.Desc, op.Desc, &in, &cur) + lits
		if op.Desc.StmtVerb == VerbSelect {
			core += 48 + g
		}
		// gated multi-row INSERT: every row is a SELECT ... FROM DUAL WHERE <gates>
		rows := 0
		for _, n := range in.TupleLens {
			rows += n
		}
		core += rows * (40 + g)
		core += 64 // RETURNING counter
		if op.Desc.StmtVerb == VerbInsert || op.Desc.StmtVerb == VerbOther {
			core += 200 + g // the generated key: reset, read, summary column
		}
	}
	total += core + 160 + g
	add := func(c *PipelineCond) {
		total += 480 + c.estimateBytes(numGates+1)
		if k := c.countColPred(); k > 0 {
			total += k * 120 // the column's fold in the wrapper
		}
	}
	if dec.ProduceCond != nil {
		add(dec.ProduceCond)
		for i := range dec.ExtraConds {
			add(dec.ExtraConds[i].Cond)
		}
	}
	for i := range dec.LeafRecs {
		add(dec.LeafRecs[i].Cond)
	}
	// the condition columns' literals, in the statement and in every copy of it a condition runs
	if n := colPredLitBound(fl, in.ColPreds); n > 0 {
		total += n
	}
	for i := range dec.ValRecs {
		total += 160 + len(dec.ValRecs[i].Col) + len(dec.ValRecs[i].Expr)
	}
	// per forwarded value of a consumer: the two checks (writeRefChecks)
	total += op.nRefs * (2*(120+g) + 64)
	return total
}

// colPredLitBound bounds the bytes of the literals of every condition argument of preds.
func colPredLitBound(fl *MySQLFlavor, preds []ColPred) int {
	n := 0
	for i := range preds {
		if lits, err := fl.normalize(preds[i].Args); err == nil {
			for _, a := range lits {
				n += fl.literalBound(a)
			}
		}
	}
	return n
}
