package genrt

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
)

// namePreparer is a MySQLPreparer that names every text by the order it first saw it in, prepares a text the first
// time it sees it (or always, with again), and refuses what refuse says.
type namePreparer struct {
	names  map[string]string
	again  bool
	refuse func(op int, text string) bool
	plans  []int // the operations Plan was asked about, in order
}

func (p *namePreparer) Plan(op int, text string, limit int) (string, bool, bool) {
	p.plans = append(p.plans, op)
	if limit <= 0 || p.refuse != nil && p.refuse(op, text) {
		return "", false, false
	}
	if p.names == nil {
		p.names = map[string]string{}
	}
	name, held := p.names[text]
	if !held {
		name = "sqlgen_stmt" + strconv.Itoa(len(p.names))
		p.names[text] = name
	}
	return name, p.again || !held, true
}

// splitTop splits s at sep outside single-quoted strings (a quote inside one is doubled).
func splitTop(s string, sep byte) []string {
	var out []string
	in := false
	start := 0
	for i := 0; i < len(s); i++ {
		switch {
		case s[i] == '\'':
			in = !in
		case s[i] == sep && !in:
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	return append(out, s[start:])
}

// unquote reads the single-quoted string at the start of s (quotes doubled inside) and returns it and the rest.
func unquote(t *testing.T, s string) (string, string) {
	t.Helper()
	if !strings.HasPrefix(s, "'") {
		t.Fatalf("no quoted string at %.60q", s)
	}
	var b strings.Builder
	for i := 1; i < len(s); i++ {
		if s[i] != '\'' {
			b.WriteByte(s[i])
			continue
		}
		if i+1 < len(s) && s[i+1] == '\'' {
			b.WriteByte('\'')
			i++
			continue
		}
		return b.String(), s[i+1:]
	}
	t.Fatalf("unterminated string in %.60q", s)
	return "", ""
}

// expandNamed returns the batch n with the PREPARE, SET and EXECUTE of each operation it runs prepared replaced by
// the prepared text, each placeholder replaced by what was bound to it: the literal assigned right before, in the
// same SET, or the forwarded value's variable. held are the texts prepared before the batch, by name; the batch's own
// PREPAREs are added to it.
func expandNamed(t *testing.T, n *MySQLBatch, held map[string]string) string {
	t.Helper()
	var out strings.Builder
	at := 0
	for i := 0; i < n.nOps; i++ {
		if !n.Named(i) {
			continue
		}
		s := n.StatementAt(i)
		out.WriteString(n.SQL[at:s])
		rest := n.SQL[s:]
		before := "SET @sqlgen_m='" + n.prepValue(i, false) + "';PREPARE "
		if prepares := strings.HasPrefix(rest, before); prepares != n.Prepares(i) ||
			prepares && !strings.Contains(rest, ";SET @sqlgen_m=") {
			t.Fatalf("op %d: Prepares %v, but the batch has %.60q", i, n.Prepares(i), rest)
		}
		rest = strings.TrimPrefix(rest, before[:len(before)-len("PREPARE ")])
		if strings.HasPrefix(rest, "PREPARE ") {
			name, after, _ := strings.Cut(rest[len("PREPARE "):], " FROM ")
			var text string
			text, rest = unquote(t, after)
			rest = strings.TrimPrefix(rest, ";")
			held[name] = text
		}
		vals := map[string]string{}
		if strings.HasPrefix(rest, "SET @sqlgen_a") || strings.HasPrefix(rest, "SET @sqlgen_m=") {
			// the first ';' outside quotes ends the SET
			set := splitTop(rest[len("SET "):], ';')[0]
			after := rest[len("SET ")+len(set)+1:]
			for _, a := range splitTop(set, ',') {
				v, lit, ok := strings.Cut(a, "=")
				switch {
				case ok && strings.HasPrefix(v, "@sqlgen_a"):
					vals[v] = lit
				case ok && v == "@sqlgen_m":
					if want := "'" + n.prepValue(i, true) + "'"; lit != want || !n.Prepares(i) {
						t.Fatalf("op %d: @sqlgen_m=%s, want %s right behind the batch's PREPARE", i, lit, want)
					}
				default:
					t.Fatalf("op %d: unexpected assignment %q", i, a)
				}
			}
			rest = after
		}
		if !strings.HasPrefix(rest, "EXECUTE ") {
			t.Fatalf("op %d: no EXECUTE at %.80q", i, rest)
		}
		exec, after, _ := strings.Cut(rest[len("EXECUTE "):], ";")
		name, using, _ := strings.Cut(exec, " USING ")
		text, ok := held[name]
		if !ok {
			t.Fatalf("op %d: EXECUTE %s, which nothing prepared", i, name)
		}
		var vars []string
		if using != "" {
			vars = strings.Split(using, ",")
		}
		pieces := splitTop(text, '?')
		if len(pieces) != len(vars)+1 {
			t.Fatalf("op %d: %d placeholders, %d values bound", i, len(pieces)-1, len(vars))
		}
		for k, p := range pieces {
			out.WriteString(p)
			if k == len(vars) {
				break
			}
			v := vars[k]
			switch {
			case strings.HasPrefix(v, "@sqlgen_v"):
				out.WriteString(v)
			case v == "@sqlgen_a"+strconv.Itoa(k+1):
				lit, ok := vals[v]
				if !ok {
					t.Fatalf("op %d: %s is bound but not assigned by its SET", i, v)
				}
				out.WriteString(lit)
			default:
				t.Fatalf("op %d: placeholder %d is bound to %s", i, k+1, v)
			}
		}
		out.WriteByte(';')
		at = len(n.SQL) - len(after)
	}
	out.WriteString(n.SQL[at:])
	return out.String()
}

// checkNamedEquivalent renders ops as hot (every one may be prepared) with a preparer, twice (the second time the
// connection holds every text), and checks that each batch, its prepared statements expanded, is the batch rendered
// with literals, and that every hot operation that has a statement was prepared.
func checkNamedEquivalent(t *testing.T, name string, ops []PipelineOp, o MySQLRenderOptions) {
	t.Helper()
	for i := range ops {
		ops[i].Prepare = 256
	}
	defer func() {
		for i := range ops {
			ops[i].Prepare = 0
		}
	}()
	p := &namePreparer{}
	o.Preparer = p
	held := map[string]string{}
	for round := range 2 {
		n, err := RenderMySQLBatch(ops, o)
		if err != nil {
			t.Fatalf("%s round %d: %v", name, round, err)
		}
		got := expandNamed(t, n, held)
		// the literal batch that clears what the prepared one set, as one that goes on from it does
		lo := o
		lo.Preparer, lo.ClearArgs = nil, n.ArgVars()
		lit, err := RenderMySQLBatch(ops, lo)
		if err != nil {
			t.Fatalf("%s round %d: %v", name, round, err)
		}
		// the markers of a rendering are its own (a nonce)
		for _, m := range [][2]string{{n.guardMarker, lit.guardMarker}, {n.tryMarker, lit.tryMarker}} {
			if m[0] != "" {
				got = strings.ReplaceAll(got, m[0], m[1])
			}
		}
		if got != lit.SQL {
			k := 0
			for k < min(len(got), len(lit.SQL)) && got[k] == lit.SQL[k] {
				k++
			}
			t.Fatalf("%s round %d: the prepared batch is not the literal one: at %d, expanded %.120q, "+
				"literal %.120q\nprepared batch:\n%s",
				name, round, k, got[k:], lit.SQL[k:], n.SQL)
		}
		for i := range ops {
			if want := !ops[i].Decorators.IsAbort; n.Named(i) != want {
				t.Errorf("%s round %d: op %d named %v, want %v", name, round, i, n.Named(i), want)
			}
		}
		if prepares := strings.Count(n.SQL, "PREPARE sqlgen_stmt"); round == 1 && prepares != 0 {
			t.Errorf("%s: the second batch prepared %d statements the connection holds", name, prepares)
		}
	}
}

// A hot operation runs as PREPARE (first time) + SET of its values + EXECUTE, in place of its statement and with
// the same effect: expanded, the batch is exactly the literal one, for every shape, gate, condition, assertion and
// transaction mode of the shape matrix (TestMySQLShapeMatrix calls checkNamedEquivalent), and below for forwarded
// values, Try blocks and the refusals.
func TestMySQLNamedStatements(t *testing.T) {
	t.Parallel()
	fl := &MySQLFlavor{Returning: true, Forwarding: true}
	sds := shapeDescs()

	t.Run("every shape", func(t *testing.T) {
		t.Parallel()
		for _, inTx := range []bool{false, true} {
			var ops []PipelineOp
			for _, sd := range sds {
				ops = append(ops, mkOp(sd, []BranchGate{{CondID: 20, WantTrue: true}}, OpDecorators{AssertRows: 1}))
			}
			pre := mkOp(sds[2], nil, OpDecorators{
				AssertRows: -1, ProduceCond: &PipelineCond{kind: condRowsGt}, CondID: 20})
			ops = append([]PipelineOp{pre}, ops...)
			ops[0].Decorators.ProduceCond.op = &ops[0]
			o := MySQLRenderOptions{Flavor: fl, InTx: inTx, Batch: 3}
			checkNamedEquivalent(t, fmt.Sprintf("inTx=%v", inTx), ops, o)
		}
	})

	t.Run("the same text twice in a batch is prepared once", func(t *testing.T) {
		t.Parallel()
		ops := []PipelineOp{
			mkOp(sds[2], nil, OpDecorators{AssertRows: -1}),
			mkOp(sds[2], nil, OpDecorators{AssertRows: -1}),
		}
		ops[0].Prepare, ops[1].Prepare = 4, 4
		b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl, Preparer: &namePreparer{}})
		if err != nil {
			t.Fatal(err)
		}
		prepares := strings.Count(b.SQL, "PREPARE sqlgen_stmt0 FROM")
		if prepares != 1 || strings.Count(b.SQL, "EXECUTE sqlgen_stmt0 USING @sqlgen_a1;") != 2 {
			t.Fatalf("want one PREPARE and two EXECUTEs:\n%s", b.SQL)
		}
	})

	t.Run("cold operations and refusals stay literal", func(t *testing.T) {
		t.Parallel()
		backslash := shapeDesc{desc: &QueryDescriptor{
			Name: "bs", StmtVerb: VerbUpdate,
			Segments: []string{`UPDATE t SET name = '\\' WHERE id = `, ""}, Slots: []Slot{{Kind: SlotScalar}},
		}, args: 1}
		call := shapeDesc{desc: &QueryDescriptor{
			Name: "call", StmtVerb: VerbOther,
			Segments: []string{`CALL p(`, ")"}, Slots: []Slot{{Kind: SlotScalar}},
		}, args: 1}
		ops := []PipelineOp{
			mkOp(sds[2], nil, OpDecorators{AssertRows: -1}),    // cold
			mkOp(backslash, nil, OpDecorators{AssertRows: -1}), // its text has a backslash
			mkOp(sds[1], nil, OpDecorators{AssertRows: -1}),    // the preparer refuses
			mkOp(sds[4], nil, OpDecorators{AssertRows: -1}),    // prepared
			mkOp(call, nil, OpDecorators{}),                    // neither SELECT, INSERT, UPDATE nor DELETE
		}
		ops[1].Prepare, ops[2].Prepare, ops[3].Prepare, ops[4].Prepare = 8, 8, 8, 8
		p := &namePreparer{refuse: func(op int, _ string) bool { return op == 2 }}
		b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl, Preparer: p})
		if err != nil {
			t.Fatal(err)
		}
		got := fmt.Sprint(b.Named(0), b.Named(1), b.Named(2), b.Named(3), b.Named(4))
		if got != "false false false true false" {
			t.Fatalf("named: %s\n%s", got, b.SQL)
		}
		if fmt.Sprint(p.plans) != "[2 3]" {
			t.Fatalf("the preparer was asked about %v, want [2 3]: never about a cold operation "+
				"or a text it cannot quote", p.plans)
		}
		// a character set where a quote can hide in a multi-byte character: nothing is prepared
		gbk := &MySQLFlavor{Charset: "gbk"}
		b, err = RenderMySQLBatch(ops[3:4], MySQLRenderOptions{Flavor: gbk, Preparer: &namePreparer{}})
		if err != nil || b.Named(0) {
			t.Fatalf("gbk: named %v, err %v", b != nil && b.Named(0), err)
		}
	})

	t.Run("more placeholders than a prepared statement takes", func(t *testing.T) {
		t.Parallel()
		sd := sds[5] // insert-tuples: 3 per row
		sd.in = RenderInput{TupleLens: []int{mysqlMaxPlaceholders/3 + 1}}
		sd.args = 3 * sd.in.TupleLens[0]
		op := mkOp(sd, nil, OpDecorators{AssertRows: -1})
		op.Prepare = 8
		b, err := RenderMySQLBatch([]PipelineOp{op}, MySQLRenderOptions{Flavor: fl, Preparer: &namePreparer{}})
		if err != nil || b.Named(0) {
			t.Fatalf("named %v, err %v", b != nil && b.Named(0), err)
		}
	})

	t.Run("forwarded values are bound from their variables", func(t *testing.T) {
		t.Parallel()
		ops := forwardedOps()
		checkNamedEquivalent(t, "forwarded", ops, MySQLRenderOptions{Flavor: fl})
		for i := range ops {
			ops[i].Prepare = 8
		}
		b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl, Preparer: &namePreparer{}})
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(b.SQL, "USING @sqlgen_v") {
			t.Fatalf("no forwarded value bound by its variable:\n%s", b.SQL)
		}
	})

	t.Run("Try blocks", func(t *testing.T) {
		t.Parallel()
		for _, fl := range []*MySQLFlavor{{Forwarding: true}, {Forwarding: true, PreparesSavepoints: true}} {
			for seed := range uint64(200) {
				if ops, n := tryOps(t, seed); n > 0 {
					name := fmt.Sprintf("seed %d, PreparesSavepoints=%v", seed, fl.PreparesSavepoints)
					checkNamedEquivalent(t, name, ops, MySQLRenderOptions{Flavor: fl})
				}
			}
		}
	})

	t.Run("an error in the statement discards it", func(t *testing.T) {
		t.Parallel()
		op := mkOp(sds[2], nil, OpDecorators{AssertRows: -1})
		op.Args, op.Prepare = nil, 8 // its placeholder has no argument
		_, err := RenderMySQLBatch([]PipelineOp{op}, MySQLRenderOptions{Flavor: fl, Preparer: &namePreparer{}})
		if !errors.Is(err, ErrWireNotApplicable) {
			t.Fatalf("got %v", err)
		}
	})
}

// forwardedOps are the operations of a pipeline that forwards a row's value, a RETURNING value and a generated key.
func forwardedOps() []PipelineOp {
	p := fwdPipeline(EngineSQLite)
	sel := fwdRow(p, fwdGetOrder, "alice").Label("lookup")
	ins := fwdRow(p, fwdInsertOrder, "bob")
	lid := fwdPlain(p, fwdInsertPlain, "carol")
	fwdExec(p, fwdInsertLine, bound(p, sel.Arg()), bound(p, ins.Arg()), bound(p, lid.LastInsertIDArg()))
	return fwdOps(p)
}

// PrepareFailed holds only for the value set right ahead of the operation's own PREPARE, in this batch.
func TestMySQLPrepareFailed(t *testing.T) {
	t.Parallel()
	sd := shapeDescs()[2]
	ops := []PipelineOp{
		mkOp(sd, nil, OpDecorators{AssertRows: -1}),
		mkOp(sd, nil, OpDecorators{AssertRows: -1}),
	}
	for i := range ops {
		ops[i].Prepare = 4
	}
	o := MySQLRenderOptions{Flavor: &MySQLFlavor{}, Preparer: &namePreparer{again: true}}
	b, err := RenderMySQLBatch(ops, o)
	if err != nil {
		t.Fatal(err)
	}
	other, err := RenderMySQLBatch(ops, o)
	if err != nil {
		t.Fatal(err)
	}
	if !b.HasPrepares() || !b.Prepares(1) {
		t.Fatal("the batch prepares nothing")
	}
	for _, tc := range []struct {
		mark any
		want bool
	}{
		{[]byte(b.prepValue(1, false)), true},
		{b.prepValue(1, false), true},
		{[]byte(b.prepValue(1, true)), false},  // the PREPARE ran
		{[]byte(b.prepValue(0, false)), false}, // another operation's
		{[]byte(other.prepValue(1, false)), false},
		{nil, false},
		{int64(1), false},
	} {
		if got := b.PrepareFailed(1, tc.mark); got != tc.want {
			t.Errorf("PrepareFailed(1, %v) = %v", tc.mark, got)
		}
	}
}
