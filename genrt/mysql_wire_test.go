package genrt

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"testing"
	"time"
)

// --- literals -------------------------------------------------------------------------------------

type valuerOf struct{ v any }

func (v valuerOf) Value() (driver.Value, error) { return v.v, nil }

type namedInt int32
type namedStr string

func renderLit(t *testing.T, fl *MySQLFlavor, arg any) string {
	t.Helper()
	norm, err := fl.normalize([]any{arg})
	if err != nil {
		t.Fatalf("normalize(%#v): %v", arg, err)
	}
	var b strings.Builder
	fl.writeLiteral(&b, norm[0])
	if bound := fl.literalBound(norm[0]); len(b.String()) > bound {
		t.Errorf("literalBound(%#v) = %d < %d (%s)", arg, bound, b.Len(), b.String())
	}
	return b.String()
}

func TestMySQLLiterals(t *testing.T) {
	t.Parallel()
	rome, _ := time.LoadLocation("Europe/Rome")
	fl := &MySQLFlavor{}
	gbk := &MySQLFlavor{Charset: "gbk"}
	romeFl := &MySQLFlavor{Loc: rome}
	ptr := func(v int) *int { return &v }
	cases := []struct {
		name string
		fl   *MySQLFlavor
		in   any
		want string
	}{
		{"nil", fl, nil, "NULL"},
		{"int", fl, 42, "42"},
		{"int64 min", fl, int64(math.MinInt64), "-9223372036854775808"},
		{"uint64 max", fl, uint64(math.MaxUint64), "18446744073709551615"},
		{"uint8", fl, uint8(7), "7"},
		{"named int", fl, namedInt(-3), "-3"},
		{"bool true", fl, true, "1"},
		{"bool false", fl, false, "0"},
		{"float", fl, 0.1, "1e-01"},
		{"float32 is widened like the driver does", fl, float32(0.5), "5e-01"},
		{"negative zero", fl, math.Copysign(0, -1), "-0e+00"},
		{"string", fl, "plain", "'plain'"},
		{"named string", fl, namedStr("x"), "'x'"},
		{"empty string", fl, "", "''"},
		{"quote doubled", fl, "it's", "'it''s'"},
		{"only quotes", fl, "'''", "''''''''"},
		{"semicolon and comment stay inside the literal", fl, "a; -- /* ? */ b", "'a; -- /* ? */ b'"},
		{"double quote untouched", fl, `say "hi"`, `'say "hi"'`},
		{"backslash goes through hex", fl, `a\b`, "_utf8mb4 0x615c62"},
		{"backslash then quote", fl, `\'`, "_utf8mb4 0x5c27"},
		{"unsafe charset goes through hex", gbk, "abc", "_gbk 0x616263"},
		{"bytes", fl, []byte{0, 1, 0xff}, "_binary 0x0001ff"},
		{"empty bytes", fl, []byte{}, "''"},
		{"nil bytes", fl, []byte(nil), "NULL"},
		{"valid UTF-8 bytes travel as text", fl, namedBytes("hi's"), "'hi''s'"},
		{"valid UTF-8 bytes with a backslash", fl, []byte(`a\b`), "_utf8mb4 0x615c62"},
		{"bytes in a gbk session stay binary", gbk, []byte("hi"), "_binary 0x6869"},
		{"midnight is a bare date", fl, time.Date(2024, 3, 31, 0, 0, 0, 0, time.UTC), "'2024-03-31'"},
		{"nil pointer", fl, (*int)(nil), "NULL"},
		{"pointer", fl, ptr(5), "5"},
		{"valuer", fl, valuerOf{"x'y"}, "'x''y'"},
		{"valuer chain", fl, valuerOf{valuerOf{int64(9)}}, "9"},
		{"sql.NullString valid", fl, sql.NullString{String: "s", Valid: true}, "'s'"},
		{"sql.NullInt64 null", fl, sql.NullInt64{}, "NULL"},
		{"time UTC keeps every digit", fl, time.Date(2024, 2, 29, 23, 59, 59, 123456789, time.UTC), "'2024-02-29 23:59:59.123456789'"},
		{"time without fraction", fl, time.Date(2024, 2, 29, 23, 59, 59, 0, time.UTC), "'2024-02-29 23:59:59'"},
		{"time converted to Loc", romeFl, time.Date(2024, 7, 1, 10, 0, 0, 0, time.UTC), "'2024-07-01 12:00:00'"},
		{"zero time", fl, time.Time{}, "'0000-00-00'"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := renderLit(t, tc.fl, tc.in); got != tc.want {
				t.Fatalf("literal = %s, want %s", got, tc.want)
			}
		})
	}
}

type namedBytes []byte

type recursiveValuer struct{}

func (recursiveValuer) Value() (driver.Value, error) { return recursiveValuer{}, nil }

type failingValuer struct{}

func (failingValuer) Value() (driver.Value, error) { return nil, errors.New("boom") }

type selfPtr struct{ next *selfPtr }

func TestMySQLArgumentsThatCannotBeInlined(t *testing.T) {
	t.Parallel()
	fl := &MySQLFlavor{}
	for name, arg := range map[string]any{
		"NaN":                 math.NaN(),
		"+Inf":                math.Inf(1),
		"-Inf":                math.Inf(-1),
		"struct":              struct{ A int }{1},
		"map":                 map[string]int{"a": 1},
		"slice of ints":       []int{1, 2},
		"chan":                make(chan int),
		"uuid array":          [16]byte{},
		"year 10000":          time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC),
		"negative year":       time.Date(-1, 1, 1, 0, 0, 0, 0, time.UTC),
		"valuer error":        failingValuer{},
		"valuer chain":        recursiveValuer{},
		"pointer to struct":   &struct{ A int }{1},
		"pointer chain":       func() any { p := &selfPtr{}; p.next = p; return p }(),
		"valuer of a NaN":     valuerOf{math.NaN()},
		"valuer of a struct":  valuerOf{struct{}{}},
		"pointer to a valuer": &failingValuer{},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := fl.normalize([]any{1, arg})
			if !errors.Is(err, ErrWireNotApplicable) {
				t.Fatalf("normalize = %v, want ErrWireNotApplicable", err)
			}
			if !strings.Contains(err.Error(), "argument 2") {
				t.Fatalf("error does not name the argument: %v", err)
			}
		})
	}
}

// On a server that reads _charset 0x... as a number (TiDB) a string that needs that form is not inlined;
// every other string, and bytes, still are.
func TestMySQLNormalizeHexLiteralIsNumber(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		charset string
		arg     any
		inline  bool
	}{
		{"", "plain", true},
		{"", "", true},
		{"", "it's", true},
		{"", `a\b`, false},
		{"", []byte(`a\b`), true},
		{"gbk", "plain", false},
		{"gbk", "", true},
		{"latin1", `\`, false},
	} {
		fl := &MySQLFlavor{Charset: c.charset, HexLiteralIsNumber: true}
		_, err := fl.normalize([]any{c.arg})
		if got := err == nil; got != c.inline || (err != nil && !errors.Is(err, ErrWireNotApplicable)) {
			t.Errorf("%s %q: normalize err = %v, want inlined=%v", c.charset, c.arg, err, c.inline)
		}
		fl.HexLiteralIsNumber = false
		if _, err := fl.normalize([]any{c.arg}); err != nil {
			t.Errorf("%s %q without HexLiteralIsNumber: %v", c.charset, c.arg, err)
		}
	}
}

//sqlgen:serial testing.AllocsPerRun counts the allocations of the whole process (and panics in a parallel test)
func TestMySQLNormalizeAllocatesOnlyWhenNeeded(t *testing.T) {
	fl := &MySQLFlavor{}
	args := []any{int64(1), "x", []byte("b"), nil, true, 2.5, time.Time{}, uint64(3)}
	out, err := fl.normalize(args)
	if err != nil || &out[0] != &args[0] {
		t.Fatalf("plain arguments must be returned as they are: %v", err)
	}
	if n := testing.AllocsPerRun(100, func() { _, _ = fl.normalize(args) }); n != 0 {
		t.Fatalf("normalize of plain arguments allocates %v times", n)
	}
	mixed := []any{1, "x"}
	out, err = fl.normalize(mixed)
	if err != nil || out[0] != int64(1) || mixed[0] != 1 {
		t.Fatalf("normalize must copy, not modify, the caller's arguments: %v %v %v", out, mixed, err)
	}
}

// --- shape ----------------------------------------------------------------------------------------

type shapeDesc struct {
	name   string
	desc   *QueryDescriptor
	args   int // placeholders, with in.SliceLens / TupleLens as below
	in     RenderInput
	hasRes bool
}

func shapeDescs() []shapeDesc {
	return []shapeDesc{
		{name: "select", hasRes: true, args: 1,
			desc: &QueryDescriptor{Name: "sel", StmtVerb: VerbSelect, Segments: []string{"SELECT id ", "FROM t WHERE id = ", ""}, Slots: []Slot{{Kind: SlotColPreds}, {Kind: SlotScalar}}}},
		{name: "update", args: 4, in: RenderInput{SliceLens: []int{2}},
			desc: &QueryDescriptor{Name: "upd", StmtVerb: VerbUpdate,
				Segments: []string{"UPDATE t SET score = score + ", "\nWHERE ", "id IN (", ") AND org_id = ", "", ""},
				Slots:    []Slot{{Kind: SlotScalar}, {Kind: SlotBranchGuardOpen}, {Kind: SlotSlice}, {Kind: SlotScalar}, {Kind: SlotBranchGuardClose}}, NumSlices: 1}},
		{name: "update-no-where", args: 1,
			desc: &QueryDescriptor{Name: "all", StmtVerb: VerbUpdate, Segments: []string{"UPDATE t SET status = ", "", ""}, Slots: []Slot{{Kind: SlotScalar}, {Kind: SlotBranchGuardWhere}}}},
		{name: "delete", args: 2, in: RenderInput{SliceLens: []int{2}},
			desc: &QueryDescriptor{Name: "del", StmtVerb: VerbDelete, Segments: []string{"DELETE FROM t WHERE ", "id IN (", ")", ""},
				Slots: []Slot{{Kind: SlotBranchGuardOpen}, {Kind: SlotSlice}, {Kind: SlotBranchGuardClose}}, NumSlices: 1}},
		{name: "insert-values", args: 3,
			desc: &QueryDescriptor{Name: "ins", StmtVerb: VerbInsert, Segments: []string{"INSERT INTO t (id, name, score)\n", "", ", ", ", ", "", ""},
				Slots: []Slot{{Kind: SlotInsertValuesOpen}, {Kind: SlotScalar}, {Kind: SlotScalar}, {Kind: SlotScalar}, {Kind: SlotInsertValuesClose}}}},
		{name: "insert-tuples", args: 6, in: RenderInput{TupleLens: []int{2}},
			desc: &QueryDescriptor{Name: "insn", StmtVerb: VerbInsert, Segments: []string{"INSERT INTO t (id, name, score)\n", "", " ON DUPLICATE KEY UPDATE score = VALUES(score)", ""},
				Slots: []Slot{{Kind: SlotInsertTupleValuesOpen}, {Kind: SlotTupleSlice, Tuple: &TupleDescriptor{Segments: []string{"", ", ", ", ", ""}, NumFields: 3}}, {Kind: SlotInsertTupleValuesClose}}, NumTuples: 1}},
		{name: "select-ordered", hasRes: true, args: 2,
			desc: &QueryDescriptor{Name: "selo", StmtVerb: VerbSelect, TopOrderBy: true,
				Segments: []string{"SELECT k, SUM(v) AS s ", "FROM t WHERE id > ", " GROUP BY k HAVING ", "SUM(v) > ", " ", "ORDER BY s DESC"},
				Slots:    []Slot{{Kind: SlotColPreds}, {Kind: SlotScalar}, {Kind: SlotSelectGuardOpen}, {Kind: SlotScalar}, {Kind: SlotSelectGuardClose}}}},
		{name: "select-limit", hasRes: true, args: 1,
			desc: &QueryDescriptor{Name: "sell", StmtVerb: VerbSelect, TopOrderBy: true,
				Segments: []string{"SELECT id ", "FROM t WHERE id > ", "", " ORDER BY id DESC LIMIT 2"},
				Slots:    []Slot{{Kind: SlotColPreds}, {Kind: SlotScalar}, {Kind: SlotSelectGuardHaving}}}},
	}
}

func shapeArgs(n int) []any {
	pool := []any{int64(7), "o'k", []byte{1, 2}, nil, 2.5, true, time.Date(2024, 1, 2, 3, 4, 5, 6, time.UTC)}
	out := make([]any, n)
	for i := range out {
		out[i] = pool[i%len(pool)]
	}
	return out
}

func mkOp(sd shapeDesc, gates []BranchGate, dec OpDecorators) PipelineOp {
	in := sd.in
	in.BranchGates = gates
	return PipelineOp{Desc: sd.desc, Input: in, Decorators: dec, Args: shapeArgs(sd.args), HasResultCols: sd.hasRes}
}

// mysqlInTxCheck is how a batch in a transaction the caller began starts.
const mysqlInTxCheck = mysqlAutocommitCheck +
	"SET @sqlgen_b=0,@sqlgen_p=-2;SAVEPOINT sqlgen_sp_tx;RELEASE SAVEPOINT sqlgen_sp_tx;"

var (
	sqlgenVarRe = regexp.MustCompile(`@sqlgen_[a-z]+[0-9]*`)
	setVarRe    = regexp.MustCompile(`^SET (@sqlgen_[a-z]+[0-9]*)=(.*)$`)
	prepareRe   = regexp.MustCompile(`^PREPARE|^EXECUTE|^DEALLOCATE`)
	savepointRe = regexp.MustCompile(`^SAVEPOINT sqlgen_sp_a\d+_(\d+)$`)
	summaryRe   = regexp.MustCompile(`^SELECT (@sqlgen_.*)$`)
)

// checkMySQLBatch pins the structural invariants every rendered batch must have, whatever the statement
// shapes: a variable is only read after the same batch assigned it (session variables outlive a batch on
// a pooled connection), one assignment per SET, the summary names variables the batch assigned, and the
// transaction brackets and savepoints are what the mode requires.
func checkMySQLBatch(t *testing.T, name string, b *MySQLBatch, ops []PipelineOp, fl *MySQLFlavor, inTx bool) {
	t.Helper()
	checkValuesCleared(t, name, b)
	stmts := strings.Split(strings.TrimSuffix(b.SQL, ";"), ";")
	assigned := map[string]bool{}
	nAssign := map[string]int{}
	savepoints := map[int]bool{}
	begins, commits := 0, 0
	if inTx {
		// the check of autocommit, the batch's name and the check that the transaction is open come first
		if len(stmts) < 4 || stmts[0]+";" != mysqlAutocommitCheck || !strings.HasPrefix(stmts[1], "SET @sqlgen_b=") ||
			!strings.HasSuffix(stmts[1], ",@sqlgen_p=-2") || stmts[2] != "SAVEPOINT sqlgen_sp_tx" ||
			stmts[3] != "RELEASE SAVEPOINT sqlgen_sp_tx" {
			t.Errorf("%s: a batch in the caller's transaction must start by checking that it is open:\n%s", name, b.SQL)
		}
		stmts = stmts[4:]
	}
	if stmts[0] != "SET @sqlgen_p=-1" {
		t.Errorf("%s: the batch must start by resetting @sqlgen_p:\n%s", name, b.SQL)
	}
	for _, s := range stmts {
		if m := setVarRe.FindStringSubmatch(s); m != nil && hasTopLevelComma(m[2]) && readsVariable(m[2]) {
			t.Errorf("%s: more than one assignment in one SET (MySQL evaluates them left to right with the old values): %s", name, s)
		}
		rhs := s
		if m := setVarRe.FindStringSubmatch(s); m != nil {
			rhs = m[2]
		}
		for _, v := range sqlgenVarRe.FindAllString(rhs, -1) {
			if !assigned[v] {
				t.Errorf("%s: %s is read before this batch assigned it: %s\n%s", name, v, s, b.SQL)
			}
		}
		if m := setVarRe.FindStringSubmatch(s); m != nil {
			assigned[m[1]] = true
			nAssign[m[1]]++
		}
		if m := savepointRe.FindStringSubmatch(s); m != nil {
			var i int
			fmt.Sscan(m[1], &i)
			savepoints[i] = true
		}
		if s == "START TRANSACTION" || strings.HasPrefix(s, "START TRANSACTION READ") {
			begins++
		}
		if s == "COMMIT" || strings.Contains(s, "'COMMIT'") {
			commits++
		}
		if m := summaryRe.FindStringSubmatch(s); m != nil {
			for _, v := range strings.Split(m[1], ",") {
				if !assigned[v] {
					t.Errorf("%s: the summary selects %s which the batch never assigned", name, v)
				}
			}
		}
		if inTx && (s == "COMMIT" || s == "ROLLBACK" || strings.Contains(s, "'COMMIT'") || strings.Contains(s, "'ROLLBACK'")) {
			t.Errorf("%s: a batch inside the caller's transaction must not end it: %s", name, s)
		}
	}
	for v, n := range nAssign {
		if strings.HasPrefix(v, "@sqlgen_n") && n != 1 {
			t.Errorf("%s: %s assigned %d times", name, v, n)
		}
	}
	if inTx && begins != 0 || !inTx && (begins != 1 || commits != 1) {
		t.Errorf("%s: START TRANSACTION x%d, COMMIT x%d for inTx=%v:\n%s", name, begins, commits, inTx, b.SQL)
	}
	var wantSets int
	for i := range ops {
		op := &ops[i]
		if !assigned[fmt.Sprintf("@sqlgen_p")] {
			t.Errorf("%s: @sqlgen_p never assigned", name)
		}
		if op.HasResultCols && !op.Decorators.IsAbort {
			wantSets++
		}
		hasSP := b.flags[i]&opSavepoint != 0
		if want := inTx && op.Decorators.AssertRows >= 0 && !op.Decorators.IsAbort; hasSP != want || savepoints[i] != want {
			t.Errorf("%s: op %d savepoint = %v/%v, want %v", name, i, hasSP, savepoints[i], want)
		}
		if op.SQL == "" || !strings.Contains(b.SQL, op.SQL) {
			t.Errorf("%s: op %d SQL is not a part of the batch", name, i)
		}
		if est := estimateMySQLOpBytes(fl, op, op.Args); len(op.SQL) > est {
			t.Errorf("%s: op %d estimate %d < rendered %d:\n%s", name, i, est, len(op.SQL), op.SQL)
		}
	}
	if len(b.ResultSetOps()) != wantSets {
		t.Errorf("%s: %d result sets, want %d", name, len(b.ResultSetOps()), wantSets)
	}
}

func TestMySQLShapeMatrix(t *testing.T) {
	t.Parallel()
	fl := &MySQLFlavor{Returning: true, Forwarding: true}
	rows := func(k condKind, n int64) *PipelineCond { return &PipelineCond{kind: k, threshold: n} }
	type condShape struct {
		build func(self *PipelineOp) (*PipelineCond, []ProducedCond)
		pred  bool
	}
	condShapes := map[string]condShape{
		"none": {build: func(*PipelineOp) (*PipelineCond, []ProducedCond) { return nil, nil }},
		"single": {build: func(self *PipelineOp) (*PipelineCond, []ProducedCond) {
			c := rows(condRowsGt, 0)
			c.op = self
			return c, nil
		}},
		"single+2x": {build: func(self *PipelineOp) (*PipelineCond, []ProducedCond) {
			a, b, c := rows(condRowsGt, 0), rows(condRowsEq, 1), rows(condRowsLe, 5)
			a.op, b.op, c.op = self, self, self
			return a, []ProducedCond{{CondID: 7, Cond: b}, {CondID: 8, Cond: c}}
		}},
		"colpred": {pred: true, build: func(self *PipelineOp) (*PipelineCond, []ProducedCond) {
			self.Input.ColPreds = []ColPred{{SQL: markPred("score > ? AND name <> ?"), Args: []any{int64(1), "it's"}}}
			self.colFail = make([]bool, 1)
			return &PipelineCond{kind: condColPred, op: self, col: 1}, nil
		}},
		"recorded": {build: func(self *PipelineOp) (*PipelineCond, []ProducedCond) {
			return &PipelineCond{kind: condOr, left: &PipelineCond{kind: condRowsEq, recorded: 30, op: &PipelineOp{}}, right: &PipelineCond{kind: condRowsGt, op: self}}, nil
		}},
		"not(and)+ge+lt": {build: func(self *PipelineOp) (*PipelineCond, []ProducedCond) {
			return &PipelineCond{kind: condNot, left: &PipelineCond{kind: condAnd,
				left: &PipelineCond{kind: condRowsGe, op: self, threshold: 2}, right: &PipelineCond{kind: condRowsLt, op: self, threshold: 3}}}, nil
		}},
		"no op": {build: func(*PipelineOp) (*PipelineCond, []ProducedCond) {
			return &PipelineCond{kind: condRowsEq}, nil
		}},
	}
	for _, sd := range shapeDescs() {
		for cn, cs := range condShapes {
			for _, assert := range []int64{-1, 1} {
				for _, nLeaf := range []int{0, 2} {
					for _, nGates := range []int{0, 2} {
						for _, inTx := range []bool{false, true} {
							for _, prior := range []bool{false, true} {
								name := fmt.Sprintf("%s/%s/assert=%d/leafrecs=%d/gates=%d/inTx=%v/prior=%v", sd.name, cn, assert, nLeaf, nGates, inTx, prior)
								var gates []BranchGate
								for g := 0; g < nGates; g++ {
									gates = append(gates, BranchGate{CondID: 20 + g, WantTrue: g%2 == 0})
								}
								ops := make([]PipelineOp, 0, 4)
								// an earlier operation that records what the gates and the recorded leaf read (conditions
								// 20, 21 and leaf record 30)
								pre := mkOp(shapeDescs()[2], nil, OpDecorators{AssertRows: -1})
								pre.Decorators.ProduceCond, pre.Decorators.CondID = &PipelineCond{kind: condRowsGt, op: &pre}, 20
								pre.Decorators.ExtraConds = []ProducedCond{{CondID: 21, Cond: &PipelineCond{kind: condRowsEq, op: &pre}}}
								pre.ExtraConds = pre.Decorators.ExtraConds
								pre.Decorators.LeafRecs = []ProducedCond{{CondID: 30, Cond: &PipelineCond{kind: condRowsGt, op: &pre}}}
								ops = append(ops, pre)
								if prior {
									ops = append(ops, PipelineOp{Decorators: OpDecorators{AssertRows: -1, IsAbort: true}, AbortErr: errors.New("stop")})
								}
								idx := len(ops)
								ops = append(ops, mkOp(sd, gates, OpDecorators{AssertRows: assert}))
								self := &ops[idx]
								cond, extra := cs.build(self)
								self.Decorators.ProduceCond, self.Decorators.CondID, self.Decorators.ExtraConds = cond, 3, extra
								self.ExtraConds = extra
								for l := 0; l < nLeaf; l++ {
									self.Decorators.LeafRecs = append(self.Decorators.LeafRecs, ProducedCond{CondID: 40 + l, Cond: &PipelineCond{kind: condRowsEq, op: self, threshold: int64(l)}})
								}
								// a trailing gated op, to see the conditions used as gates
								if cond != nil {
									ops = append(ops, mkOp(shapeDescs()[2], []BranchGate{{CondID: 3, WantTrue: true}}, OpDecorators{AssertRows: -1}))
								}
								self = &ops[idx] // ops was re-sliced by append: re-point the conditions' leaves
								if cond != nil {
									repoint(cond, self)
									for _, e := range extra {
										repoint(e.Cond, self)
									}
									for _, e := range self.Decorators.LeafRecs {
										repoint(e.Cond, self)
									}
								}
								b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl, InTx: inTx})
								if cs.pred && sd.desc.StmtVerb != VerbSelect {
									if !errors.Is(err, ErrWireNotApplicable) {
										t.Errorf("%s: a column condition over a non-SELECT must not be applicable, got %v", name, err)
									}
									continue
								}
								if err != nil {
									t.Errorf("%s: %v", name, err)
									continue
								}
								checkMySQLBatch(t, name, b, ops, fl, inTx)
								// a SELECT with its own HAVING guard is gated there, never in a derived table
								if g := ops[idx].SQL; sd.desc.hasSelectGuard() && (nGates > 0 || prior) &&
									(strings.Contains(g, "_sqlgen_if") || !strings.Contains(g, "HAVING")) {
									t.Errorf("%s: gated SELECT not guarded by its HAVING:\n%s", name, g)
								}
								if prior || assert >= 0 {
									// every statement of an operation after a possible failure is gated on it
									for i := range ops {
										if i > idx || prior && i == idx {
											if !strings.Contains(ops[i].SQL, "@sqlgen_f<0") {
												t.Errorf("%s: op %d is not gated on a failed guard:\n%s", name, i, ops[i].SQL)
											}
										}
									}
								}
								checkNamedEquivalent(t, name, ops, MySQLRenderOptions{Flavor: fl, InTx: inTx})
							}
						}
					}
				}
			}
		}
	}
}

// repoint makes every leaf of c that referred to some operation (other than the recorded ones) refer to op.
func repoint(c *PipelineCond, op *PipelineOp) {
	if c == nil {
		return
	}
	switch c.kind {
	case condAnd, condOr, condNot:
		repoint(c.left, op)
		repoint(c.right, op)
	default:
		if c.op != nil && c.recorded == 0 {
			c.op = op
		}
	}
}

// hasTopLevelComma reports whether s has a comma outside parentheses and quotes: in a SET that would be a
// second assignment.
var valueVarRe = regexp.MustCompile(`@sqlgen_[av][0-9]+`)

// checkValuesCleared checks that the batch ends, and each of its recoveries too, by setting to NULL every session
// variable of its that holds an argument or forwarded value, in one statement of constants.
func checkValuesCleared(t *testing.T, name string, b *MySQLBatch) {
	t.Helper()
	body := strings.TrimSuffix(b.SQL, b.clear)
	if !strings.HasSuffix(b.SQL, b.clear) || strings.Count(b.clear, ";") > 1 {
		t.Fatalf("%s: the batch does not end with its clearing:\n%s", name, b.SQL)
	}
	for _, v := range valueVarRe.FindAllString(body, -1) {
		if !strings.Contains(b.clear+",", v+"=NULL,") && !strings.Contains(b.clear, v+"=NULL;") {
			t.Fatalf("%s: %s is not cleared at the end of the batch: %q", name, v, b.clear)
		}
	}
	// only the DEALLOCATE of the batch's end, which fails when the end did not run, may come after the clearing
	for _, raised := range []int{-1, max(b.firstSP, 0)} {
		rec := strings.TrimSuffix(b.RecoverySQL(raised), "DEALLOCATE PREPARE sqlgen_s;")
		if !strings.HasSuffix(rec, b.clear) {
			t.Fatalf("%s: the recovery does not clear the values before anything that may fail: %s",
				name, b.RecoverySQL(raised))
		}
	}
}

// readsVariable reports whether a value of the assignments list s (what follows "SET @x=") reads a variable, which
// an assignment of the same SET may have changed: a list of constants (NULLs, literals) is safe in one SET.
func readsVariable(s string) bool {
	for k, a := range splitTop(s, ',') {
		if k > 0 {
			_, a, _ = strings.Cut(a, "=")
		}
		if strings.Contains(stripQuoted(a), "@") {
			return true
		}
	}
	return false
}

// stripQuoted is s without its quoted strings.
func stripQuoted(s string) string {
	var b strings.Builder
	var quote byte
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case quote != 0 && c == quote:
			quote = 0
		case quote != 0:
		case c == '\'' || c == '"':
			quote = c
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

func hasTopLevelComma(s string) bool {
	depth, quote := 0, byte(0)
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '\'':
			quote = c
		case c == '(':
			depth++
		case c == ')':
			depth--
		case c == ',' && depth == 0:
			return true
		}
	}
	return false
}

// --- golden shapes --------------------------------------------------------------------------------

func TestMySQLGoldenShapes(t *testing.T) {
	t.Parallel()
	fl := &MySQLFlavor{Returning: true, Forwarding: true}
	descs := map[string]shapeDesc{}
	for _, sd := range shapeDescs() {
		descs[sd.name] = sd
	}
	t.Run("plain statements commit unconditionally", func(t *testing.T) {
		t.Parallel()
		ops := []PipelineOp{mkOp(descs["update"], nil, OpDecorators{AssertRows: -1}), mkOp(descs["select"], nil, OpDecorators{AssertRows: -1})}
		b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl})
		if err != nil {
			t.Fatal(err)
		}
		want := "SET @sqlgen_p=-1;START TRANSACTION;" +
			"SET @sqlgen_p=0;UPDATE t SET score = score + 7\nWHERE id IN ('o''k', '\x01\x02') AND org_id = NULL;SET @sqlgen_n0=ROW_COUNT();" +
			"SET @sqlgen_p=1;SELECT id FROM t WHERE id = 7;" +
			"SET @sqlgen_p=2;COMMIT;SELECT @sqlgen_n0;"
		if b.SQL != want {
			t.Fatalf("got\n%s\nwant\n%s", b.SQL, want)
		}
		if got := b.ResultSetOps(); len(got) != 1 || got[0] != 1 || !b.HasSummary() || b.SummaryLen() != 1 || b.CommitPos() != 2 || !b.own || b.UsesPrepare() {
			t.Fatalf("layout: sets=%v summary=%d commit=%d own=%v prepare=%v", got, b.SummaryLen(), b.CommitPos(), b.own, b.UsesPrepare())
		}
	})

	t.Run("read-only batch has no summary", func(t *testing.T) {
		t.Parallel()
		ops := []PipelineOp{mkOp(descs["select"], nil, OpDecorators{AssertRows: -1})}
		b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl, TxOpts: &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelSerializable}})
		if err != nil {
			t.Fatal(err)
		}
		want := "SET @sqlgen_p=-1;SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;START TRANSACTION READ ONLY;SET @sqlgen_p=0;SELECT id FROM t WHERE id = 7;SET @sqlgen_p=1;COMMIT;"
		if b.SQL != want || b.HasSummary() {
			t.Fatalf("got %q summary=%v", b.SQL, b.HasSummary())
		}
	})

	t.Run("assertion, condition and a gated statement", func(t *testing.T) {
		t.Parallel()
		ops := []PipelineOp{mkOp(descs["update"], nil, OpDecorators{AssertRows: 1}), mkOp(descs["update-no-where"], []BranchGate{{CondID: 1, WantTrue: true}}, OpDecorators{AssertRows: -1})}
		ops[0].Decorators.ProduceCond = &PipelineCond{kind: condRowsGt, op: &ops[0]}
		ops[0].Decorators.CondID = 1
		b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl})
		if err != nil {
			t.Fatal(err)
		}
		want := "SET @sqlgen_p=-1;SET @sqlgen_f=-1;START TRANSACTION;" +
			"SET @sqlgen_p=0;UPDATE t SET score = score + 7\nWHERE id IN ('o''k', '\x01\x02') AND org_id = NULL;SET @sqlgen_n0=ROW_COUNT();" +
			"SET @sqlgen_f=IF(@sqlgen_f<0 AND (1) AND NOT (@sqlgen_n0<=>1),0,@sqlgen_f);SET @sqlgen_c1=COALESCE(@sqlgen_n0>0,0);" +
			"SET @sqlgen_p=1;UPDATE t SET status = 7 WHERE @sqlgen_f<0 AND @sqlgen_c1=1;SET @sqlgen_n1=ROW_COUNT();" +
			"SET @sqlgen_p=2;SET @sqlgen_q=IF(@sqlgen_f<0,'COMMIT','ROLLBACK');PREPARE sqlgen_s FROM @sqlgen_q;EXECUTE sqlgen_s;DEALLOCATE PREPARE sqlgen_s;" +
			"SELECT @sqlgen_f,@sqlgen_n0,@sqlgen_c1,@sqlgen_n1;"
		if b.SQL != want {
			t.Fatalf("got\n%s\nwant\n%s", b.SQL, want)
		}
		if !b.UsesPrepare() {
			t.Fatal("a batch with a guard ends its transaction through a prepared statement")
		}
	})

	t.Run("inside the caller's transaction", func(t *testing.T) {
		t.Parallel()
		// An Abort (no savepoint: it writes nothing), a plain update and two asserted ones (a savepoint each), with
		// the preamble of a nested transaction.
		abort := PipelineOp{
			Decorators: OpDecorators{AssertRows: -1, IsAbort: true}, AbortErr: errors.New("stop"),
			Input: RenderInput{BranchGates: []BranchGate{{CondID: 4, WantTrue: false}}},
		}
		ops := func() []PipelineOp {
			return []PipelineOp{
				mkOp(descs["update-no-where"], nil, OpDecorators{AssertRows: 2}),
				abort,
				mkOp(descs["update-no-where"], nil, OpDecorators{AssertRows: -1}),
				mkOp(descs["update-no-where"], nil, OpDecorators{AssertRows: 0}),
			}
		}
		const head = mysqlAutocommitCheck +
			"SET @sqlgen_b=7,@sqlgen_p=-2;SAVEPOINT sqlgen_sp_tx;RELEASE SAVEPOINT sqlgen_sp_tx;" +
			"SET @sqlgen_p=-3;RELEASE SAVEPOINT sqlgen_sp1_1;SET @sqlgen_p=-4;SAVEPOINT sqlgen_sp1_2;" +
			"SET @sqlgen_p=-1;SET @sqlgen_f=-1;" +
			"SET @sqlgen_p=0;SAVEPOINT sqlgen_sp_a7_0;UPDATE t SET status = 7;SET @sqlgen_n0=ROW_COUNT();" +
			"SET @sqlgen_f=IF(@sqlgen_f<0 AND (1) AND NOT (@sqlgen_n0<=>2),0,@sqlgen_f);" +
			"SET @sqlgen_p=1;SET @sqlgen_f=IF(@sqlgen_f<0 AND (@sqlgen_c4=0),1,@sqlgen_f);" +
			"SET @sqlgen_p=2;UPDATE t SET status = 7 WHERE @sqlgen_f<0;SET @sqlgen_n2=ROW_COUNT();" +
			"SET @sqlgen_p=3;SAVEPOINT sqlgen_sp_a7_3;" +
			"UPDATE t SET status = 7 WHERE @sqlgen_f<0;SET @sqlgen_n3=ROW_COUNT();" +
			"SET @sqlgen_f=IF(@sqlgen_f<0 AND (1) AND NOT (@sqlgen_n3<=>0),3,@sqlgen_f);" +
			"SET @sqlgen_p=4;SET @sqlgen_q=CASE @sqlgen_f WHEN 0 THEN '%s' WHEN 3 THEN '%s' ELSE 'DO 0' END;" +
			"PREPARE sqlgen_s FROM @sqlgen_q;EXECUTE sqlgen_s;DEALLOCATE PREPARE sqlgen_s;" +
			"RELEASE SAVEPOINT sqlgen_sp_a7_0;"
		const summary = "SELECT @sqlgen_f,@sqlgen_n0,@sqlgen_n2,@sqlgen_n3;"
		pre := []string{"RELEASE SAVEPOINT sqlgen_sp1_1", "SAVEPOINT sqlgen_sp1_2"}
		for _, prepares := range []bool{true, false} {
			f := *fl
			f.PreparesSavepoints = prepares
			b, err := RenderMySQLBatch(ops(), MySQLRenderOptions{Flavor: &f, InTx: true, Preamble: pre, Batch: 7})
			if err != nil {
				t.Fatal(err)
			}
			undo0, undo3 := "ROLLBACK TO SAVEPOINT sqlgen_sp_a7_0", "ROLLBACK TO SAVEPOINT sqlgen_sp_a7_3"
			if !prepares {
				if !strings.HasPrefix(b.guardMarker, mysqlTryMarker) {
					t.Fatalf("marker %q", b.guardMarker)
				}
				undo0, undo3 = b.guardMarker+"0", b.guardMarker+"3"
			}
			if want := fmt.Sprintf(head, undo0, undo3) + summary; b.SQL != want {
				t.Fatalf("prepares=%v: got\n%s\nwant\n%s", prepares, b.SQL, want)
			}
			if b.OwnsTx() || !b.UsesPrepare() || b.CommitPos() != 4 {
				t.Fatal("a batch in the caller's transaction owns nothing and ends through a prepared statement")
			}
			// Where the batch stopped says how much of the preamble ran, and whether the transaction was open.
			for p, want := range map[int]int{-2: 0, -3: 0, -4: 1, -5: 2, -1: 2, 0: 2, 4: 2} {
				if got := b.PreambleDone(p); got != want {
					t.Errorf("PreambleDone(%d) = %d, want %d", p, got, want)
				}
				if b.NotInTx(p) != (p == -2) {
					t.Errorf("NotInTx(%d)", p)
				}
			}
			// The recovery's @sqlgen_b names this batch only when it began to run.
			for _, c := range []struct {
				v    any
				want bool
			}{{int64(7), true}, {[]byte("7"), true}, {int64(6), false}, {int64(-7), false}, {nil, false}, {"x", false}} {
				if b.RecoveryRan(c.v) != c.want {
					t.Errorf("RecoveryRan(%#v) != %v", c.v, c.want)
				}
			}
			if got, want := b.RecoverySQL(-1), "SELECT @sqlgen_p,@sqlgen_b;DEALLOCATE PREPARE sqlgen_s;"; got != want {
				t.Fatalf("recovery %q, want %q", got, want)
			}
			want := "ROLLBACK TO SAVEPOINT sqlgen_sp_a7_3;RELEASE SAVEPOINT sqlgen_sp_a7_0;" + summary
			if got := b.RecoverySQL(3); got != want {
				t.Fatalf("recovery of a raised guard %q, want %q", got, want)
			}
			// Only the marker of an operation with a savepoint, quoted as the server quotes it, is a raised guard.
			raised := func(n uint16, msg string) int {
				op, ok := b.GuardRaised(n, msg)
				if !ok {
					return -1
				}
				return op
			}
			near := func(s string) string { return "You have an error in your SQL syntax; near '" + s + "' at line 1" }
			if prepares {
				if raised(1064, near(mysqlTryMarker+"x:3")) != -1 {
					t.Fatal("a batch that prepares its undo raises nothing")
				}
				continue
			}
			for msg, want := range map[string]int{
				near(b.guardMarker + "3"): 3, near(b.guardMarker + "0"): 0, near(b.guardMarker + "1"): -1,
				near(b.guardMarker + "9"): -1, near("sg:other:3"): -1, near(b.guardMarker + "03"): -1,
			} {
				if got := raised(1064, msg); got != want {
					t.Errorf("GuardRaised(%q) = %d, want %d", msg, got, want)
				}
			}
			if raised(1146, near(b.guardMarker+"3")) != -1 {
				t.Fatal("only a syntax error is a raised guard")
			}
		}
		// Without an assertion there is nothing to undo, and the batch ends with its summary.
		b, err := RenderMySQLBatch([]PipelineOp{abort}, MySQLRenderOptions{Flavor: fl, InTx: true})
		if err != nil {
			t.Fatal(err)
		}
		want := mysqlInTxCheck + "SET @sqlgen_p=-1;SET @sqlgen_f=-1;" +
			"SET @sqlgen_p=0;SET @sqlgen_f=IF(@sqlgen_f<0 AND (@sqlgen_c4=0),0,@sqlgen_f);" +
			"SET @sqlgen_p=1;SELECT @sqlgen_f;"
		if b.SQL != want || b.UsesPrepare() || b.PreambleDone(-1) != 0 {
			t.Fatalf("got\n%s\nwant\n%s", b.SQL, want)
		}
		if got := b.RecoverySQL(-1); got != "SELECT @sqlgen_p,@sqlgen_b;" {
			t.Fatalf("recovery %q", got)
		}
		if _, err := RenderMySQLBatch([]PipelineOp{abort}, MySQLRenderOptions{Flavor: fl, Preamble: pre}); err == nil {
			t.Fatal("a preamble outside a transaction the caller began")
		}
	})

	t.Run("own transaction recovery rolls back", func(t *testing.T) {
		t.Parallel()
		op := mkOp(descs["update-no-where"], nil, OpDecorators{AssertRows: 1})
		b, err := RenderMySQLBatch([]PipelineOp{op}, MySQLRenderOptions{Flavor: fl})
		if err != nil {
			t.Fatal(err)
		}
		want := "ROLLBACK;SELECT @sqlgen_p;DEALLOCATE PREPARE sqlgen_s;"
		if got := b.RecoverySQL(-1); got != want || !b.OwnsTx() || b.NotInTx(-2) {
			t.Fatalf("recovery %q, want %q", got, want)
		}
		if _, ok := b.GuardRaised(1064, "near '"+mysqlTryMarker+"x:0'"); ok {
			t.Fatal("an own-transaction batch raises no guard")
		}
	})

	t.Run("a gated INSERT of several rows is a UNION of gated SELECTs", func(t *testing.T) {
		t.Parallel()
		ops := []PipelineOp{mkOp(descs["insert-tuples"], []BranchGate{{CondID: 2, WantTrue: true}}, OpDecorators{AssertRows: -1})}
		ops[0].Args = []any{int64(1), "a", int64(2), int64(3), "b", int64(4)}
		b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl, InTx: true})
		if err != nil {
			t.Fatal(err)
		}
		want := "INSERT INTO t (id, name, score)\nSELECT 1, 'a', 2 FROM DUAL WHERE @sqlgen_c2=1 UNION ALL SELECT 3, 'b', 4 FROM DUAL WHERE @sqlgen_c2=1 ON DUPLICATE KEY UPDATE score = VALUES(score);"
		if !strings.Contains(b.SQL, want) {
			t.Fatalf("got\n%s\nwant it to contain\n%s", b.SQL, want)
		}
	})

	t.Run("a gated INSERT of one row selects from DUAL", func(t *testing.T) {
		t.Parallel()
		ops := []PipelineOp{mkOp(descs["insert-values"], []BranchGate{{CondID: 2, WantTrue: false}}, OpDecorators{AssertRows: -1})}
		ops[0].Args = []any{int64(1), "a", int64(2)}
		b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl, InTx: true})
		if err != nil {
			t.Fatal(err)
		}
		want := "INSERT INTO t (id, name, score)\nSELECT 1, 'a', 2 FROM (SELECT 1) AS _sqlgen_dual WHERE @sqlgen_c2=0;"
		if !strings.Contains(b.SQL, want) {
			t.Fatalf("got\n%s\nwant it to contain\n%s", b.SQL, want)
		}
	})

	t.Run("a column condition folds the WhereCol column over the rows the select returns", func(t *testing.T) {
		t.Parallel()
		ops := []PipelineOp{mkOp(descs["select"], []BranchGate{{CondID: 9, WantTrue: true}}, OpDecorators{AssertRows: -1})}
		ops[0].Args = []any{int64(5)}
		ops[0].Input.ColPreds = []ColPred{{SQL: markPred("score > ?"), Args: []any{int64(1)}}}
		ops[0].Decorators.ProduceCond = &PipelineCond{kind: condColPred, op: &ops[0], col: 1}
		ops[0].Decorators.CondID = 2
		b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl, InTx: true})
		if err != nil {
			t.Fatal(err)
		}
		if b.TrimColumns(0) != 1 || strings.Count(b.SQL, "FROM t WHERE id = 5") != 1 {
			t.Fatalf("trim %d; the select must run once:\n%s", b.TrimColumns(0), b.SQL)
		}
		want := "SET @sqlgen_w1=1;SELECT _sqlgen_op.*,(@sqlgen_w1:=@sqlgen_w1 AND _sqlgen_op._sqlgen_wc1) FROM (SELECT * FROM (SELECT id , CASE WHEN (score > 1) THEN 1 ELSE 0 END AS _sqlgen_wc1 FROM t WHERE id = 5) AS _sqlgen_if WHERE @sqlgen_c9=1) AS _sqlgen_op;SET @sqlgen_n0=FOUND_ROWS();" +
			"SET @sqlgen_c2=COALESCE(IF(@sqlgen_c9=1,(@sqlgen_n0>0 AND @sqlgen_w1=1),0),0);"
		if !strings.Contains(b.SQL, want) {
			t.Fatalf("got\n%s\nwant it to contain\n%s", b.SQL, want)
		}
	})
}

// A WhereCol condition folds its column in an assignment inside the SELECT: a server that does not run
// those (the capability probe of forwarded values) keeps the pipeline sequential.
func TestMySQLWhereColNeedsInExpressionAssignment(t *testing.T) {
	t.Parallel()
	var sel shapeDesc
	for _, d := range shapeDescs() {
		if d.name == "select" {
			sel = d
			break
		}
	}
	ops := []PipelineOp{mkOp(sel, nil, OpDecorators{AssertRows: -1})}
	ops[0].Input.ColPreds = []ColPred{{SQL: markPred("score > 1")}}
	ops[0].Decorators.ProduceCond = &PipelineCond{kind: condColPred, op: &ops[0], col: 1}
	ops[0].Decorators.CondID = 2
	_, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: &MySQLFlavor{}, InTx: true})
	if !errors.Is(err, ErrWireNotApplicable) || fallbackReasonOf(err) != FallbackServer {
		t.Fatalf("err = %v (reason %v)", err, fallbackReasonOf(err))
	}
}

// --- MariaDB RETURNING ------------------------------------------------------------------------------

func TestMySQLReturning(t *testing.T) {
	t.Parallel()
	ret := &QueryDescriptor{Name: "ret", StmtVerb: VerbInsert, HasReturning: true, Segments: []string{"INSERT INTO t (id) VALUES (", ") RETURNING id"}, Slots: []Slot{{Kind: SlotScalar}}}
	mk := func(dec OpDecorators) []PipelineOp {
		return []PipelineOp{{Desc: ret, HasResultCols: true, Decorators: dec, Args: []any{int64(3)}}}
	}
	t.Run("without support the batch is not applicable", func(t *testing.T) {
		t.Parallel()
		_, err := RenderMySQLBatch(mk(OpDecorators{AssertRows: -1}), MySQLRenderOptions{Flavor: &MySQLFlavor{}})
		if !errors.Is(err, ErrWireNotApplicable) {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("unguarded", func(t *testing.T) {
		t.Parallel()
		ops := mk(OpDecorators{AssertRows: -1})
		b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: &MySQLFlavor{Returning: true}, InTx: true})
		if err != nil {
			t.Fatal(err)
		}
		if b.SQL != mysqlInTxCheck+"SET @sqlgen_p=-1;SET @sqlgen_p=0;INSERT INTO t (id) VALUES (3) RETURNING id;SET @sqlgen_p=1;" || b.TrimColumns(0) != 0 {
			t.Fatalf("got %q trim=%v", b.SQL, b.TrimColumns(0))
		}
	})
	t.Run("a guard counts the returned rows in a counter column", func(t *testing.T) {
		t.Parallel()
		ops := mk(OpDecorators{AssertRows: 1})
		b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: &MySQLFlavor{Returning: true}, InTx: true})
		if err != nil {
			t.Fatal(err)
		}
		want := "SET @sqlgen_p=0;SAVEPOINT sqlgen_sp_a0_0;SET @sqlgen_k=0;INSERT INTO t (id) VALUES (3) RETURNING id, (@sqlgen_k:=@sqlgen_k+1);SET @sqlgen_n0=@sqlgen_k;"
		if !strings.Contains(b.SQL, want) || b.TrimColumns(0) != 1 {
			t.Fatalf("got %q trim=%v", b.SQL, b.TrimColumns(0))
		}
	})
	t.Run("a column condition over it is not applicable", func(t *testing.T) {
		t.Parallel()
		ops := mk(OpDecorators{AssertRows: -1})
		ops[0].Input.ColPreds = []ColPred{{SQL: markPred("id > 1")}}
		ops[0].Decorators.ProduceCond = &PipelineCond{kind: condColPred, op: &ops[0], col: 1}
		_, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: &MySQLFlavor{Returning: true}, InTx: true})
		if !errors.Is(err, ErrWireNotApplicable) {
			t.Fatalf("err = %v", err)
		}
	})
}

// --- not applicable -------------------------------------------------------------------------------

func TestMySQLRenderNotApplicable(t *testing.T) {
	t.Parallel()
	sds := shapeDescs()
	fl := &MySQLFlavor{}
	t.Run("argument that cannot be inlined", func(t *testing.T) {
		t.Parallel()
		ops := []PipelineOp{mkOp(sds[0], nil, OpDecorators{AssertRows: -1})}
		ops[0].Args = []any{math.NaN()}
		_, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl})
		if !errors.Is(err, ErrWireNotApplicable) || !strings.Contains(err.Error(), "sel") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("missing argument", func(t *testing.T) {
		t.Parallel()
		ops := []PipelineOp{mkOp(sds[0], nil, OpDecorators{AssertRows: -1})}
		ops[0].Args = nil
		_, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl})
		if !errors.Is(err, ErrWireNotApplicable) {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("isolation without a MySQL equivalent", func(t *testing.T) {
		t.Parallel()
		ops := []PipelineOp{mkOp(sds[0], nil, OpDecorators{AssertRows: -1})}
		_, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl, TxOpts: &sql.TxOptions{Isolation: sql.LevelSnapshot}})
		if !errors.Is(err, ErrWireNotApplicable) {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("isolation levels", func(t *testing.T) {
		t.Parallel()
		for lvl, want := range map[sql.IsolationLevel]string{
			sql.LevelReadUncommitted: "READ UNCOMMITTED", sql.LevelReadCommitted: "READ COMMITTED",
			sql.LevelRepeatableRead: "REPEATABLE READ", sql.LevelSerializable: "SERIALIZABLE",
		} {
			ops := []PipelineOp{mkOp(sds[0], nil, OpDecorators{AssertRows: -1})}
			b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl, TxOpts: &sql.TxOptions{Isolation: lvl}})
			if err != nil || !strings.Contains(b.SQL, "SET TRANSACTION ISOLATION LEVEL "+want+";START TRANSACTION;") {
				t.Fatalf("%v: %v %q", lvl, err, b.SQL)
			}
		}
	})
	t.Run("no flavor", func(t *testing.T) {
		t.Parallel()
		if _, err := RenderMySQLBatch(nil, MySQLRenderOptions{}); err == nil {
			t.Fatal("expected an error")
		}
	})
	t.Run("operation without a descriptor", func(t *testing.T) {
		t.Parallel()
		if _, err := RenderMySQLBatch([]PipelineOp{{}}, MySQLRenderOptions{Flavor: fl}); err == nil {
			t.Fatal("expected an error")
		}
	})
}

// --- the summary row --------------------------------------------------------------------------------

func TestMySQLApply(t *testing.T) {
	t.Parallel()
	sds := shapeDescs()
	fl := &MySQLFlavor{}
	build := func(t *testing.T, abortFirst bool) ([]PipelineOp, *MySQLBatch) {
		t.Helper()
		ops := []PipelineOp{
			mkOp(sds[2], nil, OpDecorators{AssertRows: -1}),
			mkOp(sds[2], nil, OpDecorators{AssertRows: 1}),
			mkOp(sds[0], nil, OpDecorators{AssertRows: -1}),
		}
		ops[0].Decorators.ProduceCond, ops[0].Decorators.CondID = &PipelineCond{kind: condRowsGt, op: &ops[0]}, 5
		ops[0].Decorators.ExtraConds = []ProducedCond{{CondID: 6, Cond: &PipelineCond{kind: condRowsEq, op: &ops[0]}}}
		ops[0].ExtraConds = ops[0].Decorators.ExtraConds
		ops[1].Desc = &QueryDescriptor{Name: "named", StmtVerb: VerbUpdate, Segments: []string{"UPDATE t SET a = 1", ""}}
		ops[1].Args = nil
		ops[2].Decorators.AssertRows = 4 // a row-returning operation with an assertion
		if abortFirst {
			ops = append(ops, PipelineOp{Decorators: OpDecorators{AssertRows: -1, IsAbort: true}, AbortErr: errStopTest})
		}
		b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl})
		if err != nil {
			t.Fatal(err)
		}
		return ops, b
	}
	// columns: f, n0, c5, c6, n1, n2 (assertion on a row-returning op records its count)
	_, b := build(t, true)
	if b.SummaryLen() != 6 {
		t.Fatalf("summary has %d columns: %s", b.SummaryLen(), b.SQL)
	}
	t.Run("success", func(t *testing.T) {
		t.Parallel()
		ops, b := build(t, true)
		f, err := b.Apply(ops, []any{int64(-1), []byte("2"), uint64(1), 0.0, "1", []byte("4")})
		if f != -1 || err != nil {
			t.Fatalf("Apply = %d, %v", f, err)
		}
		if ops[0].RowCount != 2 || !ops[0].CondSet || !ops[0].CondVal || !ops[0].ExtraConds[0].Set || ops[0].ExtraConds[0].Val || ops[1].RowCount != 1 {
			t.Fatalf("ops = %+v / %+v", ops[0], ops[1])
		}
		if ops[2].RowCount != 0 {
			t.Fatalf("the rows of a row-returning operation are counted by the scan, not the summary: %d", ops[2].RowCount)
		}
	})
	t.Run("assertion failure reports the statement and the counts", func(t *testing.T) {
		t.Parallel()
		ops, b := build(t, true)
		f, err := b.Apply(ops, []any{int64(1), int64(0), int64(0), int64(0), int64(3), int64(4)})
		var ae *AssertionError
		if f != 1 || !errors.As(err, &ae) || ae.Statement != "named" || ae.Want != 1 || ae.Got != 3 || !ae.GotKnown || !errors.Is(err, ErrAssertionFailed) || ops[1].Err != err {
			t.Fatalf("Apply = %d, %v (%+v)", f, err, ae)
		}
	})
	t.Run("abort failure returns the caller's error", func(t *testing.T) {
		t.Parallel()
		ops, b := build(t, true)
		f, err := b.Apply(ops, []any{int64(3), int64(0), int64(0), int64(0), int64(1), int64(4)})
		if f != 3 || err != errStopTest || ops[3].Err != errStopTest {
			t.Fatalf("Apply = %d, %v", f, err)
		}
	})
	t.Run("bad summaries are errors, never silent", func(t *testing.T) {
		t.Parallel()
		ops, b := build(t, true)
		for name, row := range map[string][]any{
			"short":         {int64(-1)},
			"NULL":          {int64(-1), nil, int64(0), int64(0), int64(0), int64(0)},
			"not a number":  {int64(-1), []byte("x"), int64(0), int64(0), int64(0), int64(0)},
			"out of range":  {int64(17), int64(0), int64(0), int64(0), int64(0), int64(0)},
			"unknown value": {int64(-1), struct{}{}, int64(0), int64(0), int64(0), int64(0)},
		} {
			if f, err := b.Apply(ops, row); err == nil || f >= 0 {
				t.Errorf("%s: Apply = %d, %v", name, f, err)
			}
		}
	})
}

var errStopTest = errors.New("stop")

// --- the estimate ---------------------------------------------------------------------------------

// The estimate is what the renderer pre-sizes its builder with; it must never be below what is written.
func FuzzEstimateMySQLOpBytesUpperBound(f *testing.F) {
	f.Add(uint8(0), uint8(2), uint8(1), true, int64(1), uint8(3), uint8(0), "it's")
	f.Add(uint8(3), uint8(5), uint8(9), false, int64(-1), uint8(0), uint8(2), `back\slash`)
	f.Fuzz(func(t *testing.T, descRaw, nGatesRaw, nArgsRaw uint8, inTx bool, assertRows int64, condRaw, charsetRaw uint8, text string) {
		sds := shapeDescs()
		sd := sds[int(descRaw)%len(sds)]
		var gates []BranchGate
		for g := 0; g < int(nGatesRaw%6); g++ {
			gates = append(gates, BranchGate{CondID: 1 + g*1000003, WantTrue: g%2 == 0})
		}
		if assertRows < -1 {
			assertRows = -1
		}
		op := mkOp(sd, gates, OpDecorators{AssertRows: assertRows % 10})
		pool := []any{text, []byte(text), time.Unix(int64(nArgsRaw)*1e6, int64(nArgsRaw)*1e7).UTC(), math.MaxInt64, uint64(math.MaxUint64), 1.5e300, true, nil, "", fmt.Sprint(text, text)}
		for i := range op.Args {
			op.Args[i] = pool[(i+int(nArgsRaw))%len(pool)]
		}
		leaf := &PipelineCond{kind: condRowsEq + condKind(condRaw%5), op: &op, threshold: int64(nArgsRaw)}
		switch condRaw % 4 {
		case 1:
			op.Decorators.ProduceCond, op.Decorators.CondID = leaf, math.MaxInt32
		case 2:
			op.Decorators.ProduceCond, op.Decorators.CondID = &PipelineCond{kind: condNot, left: leaf}, 3
			op.Decorators.LeafRecs = []ProducedCond{{CondID: 9, Cond: leaf}}
		case 3:
			if sd.desc.StmtVerb == VerbSelect {
				// WhereCol columns with inlined arguments (and placeholders in text, which bind NULL)
				k := int(nArgsRaw)
				op.Input.ColPreds = []ColPred{{SQL: markPred(text + " = ?"), Args: []any{pool[k%len(pool)]}}, {SQL: markPred("? <> ?"), Args: []any{pool[(k+1)%len(pool)], pool[(k+2)%len(pool)]}}}
				op.colFail = make([]bool, 2)
				op.Decorators.ProduceCond, op.Decorators.CondID = &PipelineCond{kind: condOr, left: &PipelineCond{kind: condColPred, op: &op, col: 1},
					right: &PipelineCond{kind: condAnd, left: leaf, right: &PipelineCond{kind: condColPred, op: &op, col: 2}}}, 4
			}
		}
		fl := &MySQLFlavor{Charset: []string{"", "gbk", "binary", "utf8mb4"}[charsetRaw%4]}
		ops := []PipelineOp{op}
		b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl, InTx: inTx})
		if err != nil {
			if errors.Is(err, ErrWireNotApplicable) {
				return
			}
			t.Fatal(err)
		}
		if est := estimateMySQLOpBytes(fl, &ops[0], ops[0].Args); len(ops[0].SQL) > est {
			t.Fatalf("estimate %d < rendered %d:\n%s", est, len(ops[0].SQL), b.SQL)
		}
	})
}

// Rendering a batch must stay allocation-lean: the text is built in one pre-sized builder, the cursor is
// reused, and plain arguments are inlined without copying.
//
//sqlgen:serial testing.AllocsPerRun counts the allocations of the whole process (and panics in a parallel test)
func TestMySQLRenderAllocations(t *testing.T) {
	sds := shapeDescs()
	fl := &MySQLFlavor{}
	ops := make([]PipelineOp, 0, 8)
	for i := 0; i < 8; i++ {
		ops = append(ops, mkOp(sds[1+i%2], nil, OpDecorators{AssertRows: -1}))
		ops[i].Args = shapeArgs(sds[1+i%2].args)
	}
	allocs := testing.AllocsPerRun(50, func() {
		if _, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl}); err != nil {
			t.Fatal(err)
		}
	})
	// batch struct, flags, args table, spans, the builder, its string, the summary slice growth
	if allocs > 16 {
		t.Fatalf("RenderMySQLBatch of 8 operations allocates %v times", allocs)
	}
	t.Logf("allocations for 8 operations: %v", allocs)
}

func BenchmarkRenderMySQLBatch(b *testing.B) {
	sds := shapeDescs()
	fl := &MySQLFlavor{}
	ops := make([]PipelineOp, 0, 8)
	for i := 0; i < 8; i++ {
		ops = append(ops, mkOp(sds[1+i%2], nil, OpDecorators{AssertRows: 1}))
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl}); err != nil {
			b.Fatal(err)
		}
	}
}
