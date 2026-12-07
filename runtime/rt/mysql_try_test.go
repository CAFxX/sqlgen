package rt

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// The lowering of Try blocks to a batch of the MySQL flavor (mysql_try.go). What the batches do on the engines,
// against the sequential path, is the differential fuzz of the integration module.

// tryOne is a query of one row and one column, whose value can be forwarded.
var tryOne = &QueryDescriptor{Name: "One", StmtID: 210, StmtVerb: VerbSelect,
	Segments: []string{"SELECT id ", "FROM t WHERE id = ", ""},
	Slots:    []Slot{{Kind: SlotColPreds}, {Kind: SlotScalar}}, ResultCols: []string{"id"}, ResultExpr: "id"}

// tryExec is a statement with a WHERE clause for its gates, as generated code renders every one.
var tryExec = &QueryDescriptor{Name: "Exec", StmtID: 211, StmtVerb: VerbUpdate,
	Segments: []string{"UPDATE t SET status = ", "", ""},
	Slots:    []Slot{{Kind: SlotScalar}, {Kind: SlotBranchGuardWhere}}}

// tryPipeline builds random pipelines of statements, assertions, Aborts, forwarded values, Try blocks with and
// without an Else, and If chains over the outcomes of blocks and the row counts of statements.
type tryPipeline struct {
	rng   *rand.Rand
	conds []PipelineCond // the conditions code queued here may use
	avail []Arg[int64]   // the forwarded values code queued here may use
	tries int
}

func (g *tryPipeline) build(p *Pipeline, depth int) {
	args := []any{int64(7)}
	key := func(d *QueryDescriptor) VariantKey { return MakeVariantKey(d.StmtID, 0, 0, 0) }
	for range 1 + g.rng.IntN(3) {
		switch k := g.rng.IntN(9); {
		case k == 0 && depth > 0:
			g.tries++
			marks, mark := len(g.conds), len(g.avail)
			part := func(p *Pipeline) {
				g.build(p, depth-1)
				g.conds, g.avail = g.conds[:marks], g.avail[:mark]
			}
			b := try(p, part)
			if g.rng.IntN(2) == 0 {
				b.Else(part)
			}
			g.conds = append(g.conds, b.Committed(), b.RolledBack())
		case k == 1 && depth > 0 && len(g.conds) > 0:
			c := g.conds[g.rng.IntN(len(g.conds))]
			if g.rng.IntN(3) == 0 {
				c = c.And(g.conds[g.rng.IntN(len(g.conds))]).Not()
			}
			marks, mark := len(g.conds), len(g.avail)
			ch := ifThen(p, c, func(p *Pipeline) {
				g.build(p, depth-1)
				g.conds, g.avail = g.conds[:marks], g.avail[:mark]
			})
			if g.rng.IntN(2) == 0 {
				ch.Else(func(p *Pipeline) {
					g.build(p, depth-1)
					g.conds, g.avail = g.conds[:marks], g.avail[:mark]
				})
			}
		case k == 2 && g.rng.IntN(3) == 0:
			p.Abort(errApp)
		case k == 3:
			f := QueueRow[int64](p, tryOne.StmtID, tryOne, RenderInput{}, key(tryOne), nil, &args, nil, nil)
			if g.rng.IntN(2) == 0 {
				f.AssertFound()
			}
			g.conds = append(g.conds, f.RowsGt(0))
			g.avail = append(g.avail, f.Arg())
		case k == 4 && len(g.avail) > 0:
			a := g.avail[g.rng.IntN(len(g.avail))]
			f := p.QueueExec(tryExec.StmtID, tryExec, RenderInput{}, key(tryExec), nil, &[]any{bound(p, a)}, nil)
			p.BindForwarded()
			g.conds = append(g.conds, f.RowsEq(1))
		default:
			f := p.QueueExec(tryExec.StmtID, tryExec, RenderInput{}, key(tryExec), nil, &args, nil)
			if g.rng.IntN(2) == 0 {
				f.AssertRows(int64(g.rng.IntN(2)))
			}
			g.conds = append(g.conds, f.RowsGt(0))
		}
	}
}

// tryOps builds the pipeline of seed and returns its operations as the runtime hands them to a wire driver.
func tryOps(t *testing.T, seed uint64) ([]PipelineOp, int) {
	t.Helper()
	g := &tryPipeline{rng: rand.New(rand.NewPCG(seed, 31))}
	p := NewPipeline(context.Background(), nil, NewStmtCache(), nil, false, EngineMySQL)
	g.build(p, 3)
	if p.buildErr != nil {
		t.Fatalf("seed %d: %v", seed, p.buildErr)
	}
	p.syncOpsFromPtrs()
	for i := range p.ops {
		p.ops[i].tries = p.tries
	}
	return p.ops, g.tries
}

var (
	tryStateRe = regexp.MustCompile(`^SET @sqlgen_t(\d+)=IF\(.*,-1,-2\)$`)
	trySpRe    = regexp.MustCompile(`^(SAVEPOINT|RELEASE SAVEPOINT) sqlgen_sp_t(\d+)b$`)
	tryUndoRe  = regexp.MustCompile(`^SET @sqlgen_q=IF\(@sqlgen_t(\d+)>=0,(.*),'DO 0'\)$`)
	tryNonceRe = regexp.MustCompile(`^sqlgen:try:[A-Z2-7]{26}:$`)
)

// Every batch of a random pipeline with Try blocks has the invariants of every batch (checkMySQLBatch), and
// those of the blocks: each block sets its state before anything reads it, a block that catches a verdict has a
// savepoint that its end releases, the savepoints nest, the end undoes the block when it was rolled back (on
// MySQL, by asking the driver: TryResume) and every operation in a block is gated on it.
func TestPropertyMySQLTryBatches(t *testing.T) {
	t.Parallel()
	var blocks, undos, resumes, caughtRefs int
	for _, fl := range []*MySQLFlavor{{Forwarding: true}, {Forwarding: true, PreparesSavepoints: true}} {
		for seed := range uint64(500) {
			ops, n := tryOps(t, seed)
			if n == 0 {
				continue
			}
			name := fmt.Sprintf("seed %d, PreparesSavepoints=%v", seed, fl.PreparesSavepoints)
			b, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: fl})
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			checkMySQLBatch(t, name, b, ops, fl, false)
			if !b.HasTryBlocks() {
				t.Fatalf("%s: the batch does not say it runs Try blocks", name)
			}
			if (b.tryEnds == nil) != fl.PreparesSavepoints || (b.tryEnds == nil) != (b.tryMarker == "") {
				t.Fatalf("%s: tryEnds = %v, marker %q", name, b.tryEnds, b.tryMarker)
			}
			if b.tryEnds != nil {
				checkNoMySQLTryEnd(t, name, b)
			}
			blocks += n
			starts, at := make([]int, len(ops)), 0 // where in the batch each operation begins
			for i := range ops {
				j := strings.Index(b.SQL[at:], ops[i].SQL)
				starts[i], at = at+j, at+j+len(ops[i].SQL)
			}
			var open []string // the savepoints open
			states := map[string]bool{}
			pos := 0
			for _, s := range strings.Split(strings.TrimSuffix(b.SQL, ";"), ";") {
				pos += len(s) + 1
				if m := tryStateRe.FindStringSubmatch(s); m != nil {
					states[m[1]] = true
					// a block runs only where it was queued: in the blocks around it
					num, _ := strconv.Atoi(m[1])
					if scope := mysqlScope(ops[0].tries.blocks[num].at); !strings.Contains(s, scope) {
						t.Fatalf("%s: block %d starts outside %q: %s", name, num, scope, s)
					}
				}
				if strings.HasPrefix(s, "SELECT @sqlgen_") { // the summary
					for i := range ops {
						c := ops[i].tries.placeOf(ops[i].opIdx).catcher()
						if ops[i].nRefs == 0 || c == nil {
							continue
						}
						caughtRefs++
						if !strings.Contains(s+",", mysqlTryVar('t', c.num)+","+mysqlTryVar('u', c.num)+",") {
							t.Fatalf("%s: block %d catches the forwarded value of op %d, "+
								"which the summary does not report: %s",
								name, c.num, i, s)
						}
					}
				}
				if m := trySpRe.FindStringSubmatch(s); m != nil {
					if !states[m[2]] {
						t.Fatalf("%s: savepoint of block %s before its state:\n%s", name, m[2], b.SQL)
					}
					if m[1] == "SAVEPOINT" {
						open = append(open, m[2])
						continue
					}
					if len(open) == 0 || open[len(open)-1] != m[2] {
						t.Fatalf("%s: block %s releases its savepoint inside %v:\n%s", name, m[2], open, b.SQL)
					}
					open = open[:len(open)-1]
				}
				m := tryUndoRe.FindStringSubmatch(s)
				if m == nil {
					continue
				}
				undos++
				if len(open) == 0 || open[len(open)-1] != m[1] {
					t.Fatalf("%s: block %s ends inside %v:\n%s", name, m[1], open, b.SQL)
				}
				num, _ := strconv.Atoi(m[1])
				sp := trySavepoint('b', num)
				if fl.PreparesSavepoints {
					if m[2] != "'ROLLBACK TO SAVEPOINT "+sp+"'" {
						t.Fatalf("%s: block %s is undone by %q", name, m[1], m[2])
					}
					continue
				}
				if m[2] != "CONCAT('"+b.tryMarker+"',"+m[1]+")" {
					t.Fatalf("%s: block %s asks to be undone by %q", name, m[1], m[2])
				}
				marker := b.tryMarker + m[1] // what the end's PREPARE parses and the server quotes
				e := b.tryEnds[num]
				rest := b.SQL[e.resume:]
				if !strings.HasPrefix(rest, "RELEASE SAVEPOINT "+sp+";") ||
					!strings.HasSuffix(b.SQL[:e.resume], "DEALLOCATE PREPARE sqlgen_s;") {
					t.Fatalf("%s: block %d resumes at %d: %q", name, num, e.resume, rest)
				}
				if e.resume <= pos || strings.Contains(b.SQL[pos:e.resume], ";SET ") {
					t.Fatalf("%s: block %d resumes at %d, not after its end at %d", name, num, e.resume, pos)
				}
				// the result sets the batch returned before it stopped at the end of the block
				sets := 0
				for _, i := range b.ResultSetOps() {
					if starts[i] < e.resume {
						sets++
					}
				}
				if e.sets != sets {
					t.Fatalf("%s: block %d ends after %d result sets, recorded %d", name, num, sets, e.sets)
				}
				for _, msg := range []string{
					// MySQL
					"You have an error in your SQL syntax; check the manual ... near '" + marker + "' at line 1",
					// TiDB
					`[parser:1064]You have an error in your SQL syntax; ... near "` + marker + `" `,
				} {
					text, next, ok := b.TryResume(mysqlErrSyntax, msg, e.sets, 0)
					if !ok || next != e.resume || text != "ROLLBACK TO SAVEPOINT "+sp+";"+rest ||
						len(text) >= len(b.SQL) {
						t.Fatalf("%s: TryResume of block %s = %q, %d, %v", name, m[1], text, next, ok)
					}
					resumes++
				}
			}
			if len(open) != 0 {
				t.Fatalf("%s: savepoints %v never released:\n%s", name, open, b.SQL)
			}
			for i := range ops {
				for r := ops[i].tries.placeOf(ops[i].opIdx); r.b != nil; r = r.b.at {
					want := mysqlTryVar('t', r.b.num) + "=-1"
					if r.alt {
						want = mysqlTryVar('t', r.b.num) + ">=0"
					}
					if !strings.Contains(ops[i].SQL, want) {
						t.Fatalf("%s: op %d in block %d (Else: %v) is not gated on it:\n%s",
							name, i, r.b.num, r.alt, ops[i].SQL)
					}
					if !r.alt {
						break
					}
				}
			}
		}
	}
	if blocks < 250 || undos < 200 || resumes < 200 || caughtRefs < 20 {
		t.Fatalf("%d blocks, %d ends, %d resumptions, %d caught forwarded values: too few to mean anything",
			blocks, undos, resumes, caughtRefs)
	}
}

// The driver goes on past the end of a block only for the error that end raises, where the batch stopped there.
// checkNoMySQLTryEnd checks that a syntax error of no statement of batch b but the PREPARE of an end can be taken
// for an end: the server quotes up to 80 characters of the batch from where a statement failed, which may be
// anywhere, so the batch holds no marker (its nonce, a colon, a digit) anywhere, and no such quote is one.
func checkNoMySQLTryEnd(t *testing.T, name string, b *MySQLBatch) {
	t.Helper()
	if !tryNonceRe.MatchString(b.tryMarker) {
		t.Fatalf("%s: the markers begin with %q", name, b.tryMarker)
	}
	if loc := regexp.MustCompile(regexp.QuoteMeta(b.tryMarker) + `\d`).FindStringIndex(b.SQL); loc != nil {
		t.Fatalf("%s: the batch holds a marker at %d:\n%s", name, loc[0], b.SQL)
	}
	for p := range len(b.SQL) {
		frag := b.SQL[p:min(p+80, len(b.SQL))]
		for _, msg := range []string{"near '" + frag + "' at line 1", `near "` + frag + `" at line 1`} {
			if n, ok := mysqlTryEndOf(msg, b.tryMarker); ok {
				t.Fatalf("%s: a syntax error at %d is taken for the end of block %d: %s", name, p, n, msg)
			}
		}
	}
}

func TestMySQLTryResumeDeclines(t *testing.T) {
	t.Parallel()
	var b *MySQLBatch
	var ops0 []PipelineOp
	for seed := uint64(0); b == nil || len(b.tryEnds) < 2; seed++ {
		ops, n := tryOps(t, seed)
		if n == 0 {
			continue
		}
		var err error
		if b, err = RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: &MySQLFlavor{Forwarding: true}}); err != nil {
			t.Fatal(err)
		}
		ops0 = ops
		if b.tryEnds != nil && b.tryEnds[0].resume == 0 {
			b = nil // block 0 has no end: it catches nothing
		}
	}
	e, marker := b.tryEnds[0], b.tryMarker
	msg := func(n string) string { return "near '" + marker + n + "' at line 1" }
	if _, _, ok := b.TryResume(mysqlErrSyntax, msg("0"), e.sets, 0); !ok {
		t.Fatal("the end of block 0 is not recognised")
	}
	// The same pipeline rendered again: another nonce, whose ends are not this batch's.
	again, err := RenderMySQLBatch(ops0, MySQLRenderOptions{Flavor: &MySQLFlavor{Forwarding: true}})
	if err != nil || again.tryMarker == marker {
		t.Fatalf("rendered again: %v, the same marker %q", err, marker)
	}
	other := "near '" + again.tryMarker + "0' at line 1"
	for _, c := range []struct {
		name    string
		number  uint16
		message string
		sets    int
		at      int
	}{
		{"another error", 1062, msg("0"), e.sets, 0},
		{"no marker", mysqlErrSyntax, "near 'sqlgen:tr' at line 1", e.sets, 0},
		{"no digits", mysqlErrSyntax, msg(""), e.sets, 0},
		{"a leading zero", mysqlErrSyntax, msg("00"), e.sets, 0},
		{"a sign", mysqlErrSyntax, msg("+0"), e.sets, 0},
		{"beyond any int", mysqlErrSyntax, msg("99999999999999999999"), e.sets, 0},
		{"a fragment that begins with the end", mysqlErrSyntax, msg("0 x"), e.sets, 0},
		{"quotes that do not match", mysqlErrSyntax, `near '` + marker + `0" at line 1`, e.sets, 0},
		{"one quote", mysqlErrSyntax, "near '" + marker + "0", e.sets, 0},
		{"no quotes", mysqlErrSyntax, "near " + marker + "0", e.sets, 0},
		{"the marker of another batch", mysqlErrSyntax, other, e.sets, 0},
		{"a marker without the nonce", mysqlErrSyntax, "near 'sqlgen:try:0' at line 1", e.sets, 0},
		{"the end as the batch quotes it", mysqlErrSyntax,
			"near ' );SET @sqlgen_p=-1;SET @sqlgen_q=IF(@sqlgen_t0>=0,CONCAT('" +
				marker + "',0),'DO 0');PREPARE s' at line 1",
			e.sets, 0},
		{"no such block", mysqlErrSyntax, msg(strconv.Itoa(len(b.tryEnds))), e.sets, 0},
		{"not at its end: fewer result sets", mysqlErrSyntax, msg("0"), e.sets - 1, 0},
		{"not at its end: more result sets", mysqlErrSyntax, msg("0"), e.sets + 1, 0},
		{"already past it", mysqlErrSyntax, msg("0"), e.sets, e.resume},
	} {
		if text, _, ok := b.TryResume(c.number, c.message, c.sets, c.at); ok {
			t.Errorf("%s: resumed with %q", c.name, text)
		}
	}
	// The server says it in its own language, with the fragment where its translation puts it.
	for _, c := range localizedSyntaxErrors {
		if _, _, ok := b.TryResume(mysqlErrSyntax, c.message(marker+"0"), e.sets, 0); !ok {
			t.Errorf("%s: the end of block 0 is not recognised", c.name)
		}
	}
	b.tryEnds = nil // a server that prepares ROLLBACK TO SAVEPOINT never stops at the end of a block
	if _, _, ok := b.TryResume(mysqlErrSyntax, msg("0"), e.sets, 0); ok {
		t.Error("resumed a batch without ends")
	}
}

// Try blocks in a transaction the caller began take the sequential path, as do blocks around an INSERT whose rows
// cannot be gated.
func TestMySQLTryNotApplicable(t *testing.T) {
	t.Parallel()
	var ops []PipelineOp
	for seed, n := uint64(0), 0; n == 0; seed++ {
		ops, n = tryOps(t, seed)
	}
	_, err := RenderMySQLBatch(ops, MySQLRenderOptions{Flavor: &MySQLFlavor{Forwarding: true}, InTx: true})
	if !errors.Is(err, ErrWireNotApplicable) || fallbackReasonOf(err) != FallbackTry {
		t.Fatalf("in the caller's transaction: %v", err)
	}

	p := NewPipeline(context.Background(), nil, NewStmtCache(), nil, false, EngineMySQL)
	ins := *shapeDescs()[5].desc // a multi-row INSERT with a literal among its rows
	ins.UngatableValues = true
	try(p, func(p *Pipeline) {
		p.QueueExec(9, &ins, RenderInput{TupleLens: []int{1}}, MakeVariantKey(9, 0, 0, 0), nil,
			&[]any{"DEFAULT", "x", int64(1)}, nil)
	})
	p.syncOpsFromPtrs()
	for i := range p.ops {
		p.ops[i].tries = p.tries
	}
	if _, err := RenderMySQLBatch(p.ops,
		MySQLRenderOptions{Flavor: &MySQLFlavor{}}); !errors.Is(err, ErrWireNotApplicable) {
		t.Fatalf("an INSERT in a block whose rows cannot be gated: %v", err)
	}

	// a statement without a slot for its gates (only one that generated code did not render)
	noSlot := &QueryDescriptor{Name: "NoSlot", StmtID: 212, StmtVerb: VerbUpdate,
		Segments: []string{"UPDATE t SET a = 1"}}
	p = NewPipeline(context.Background(), nil, NewStmtCache(), nil, false, EngineMySQL)
	try(p, func(p *Pipeline) {
		p.QueueExec(noSlot.StmtID, noSlot, RenderInput{}, MakeVariantKey(noSlot.StmtID, 0, 0, 0), nil, nil, nil)
	})
	p.syncOpsFromPtrs()
	for i := range p.ops {
		p.ops[i].tries = p.tries
	}
	if _, err := RenderMySQLBatch(p.ops,
		MySQLRenderOptions{Flavor: &MySQLFlavor{}}); fallbackReasonOf(err) != FallbackStatement {
		t.Fatalf("a statement in a block with no place for its gates: %v", err)
	}
}

// The summary gives each block that catches a forwarded value its state and the value's ID: a state that names a
// consumer reports its unresolved value there, the batch going on; a state out of range is an error.
func TestMySQLTryApplyCaughtValues(t *testing.T) {
	t.Parallel()
	b := &MySQLBatch{nOps: 2, sum: []sumCol{
		{kind: sumCount, op: 0}, {kind: sumTryFail, op: 0}, {kind: sumTryRef, op: 0},
	}}
	for _, c := range []struct {
		state, ref int64
		wantErr    bool
		wantArg    bool
	}{
		{tryRunningState, 0, false, false},
		{tryNotRunState, 0, false, false},
		{1, 0, false, false},                 // an assertion: the walk reads the row counts
		{2 + 1, 5, false, true},              // the consumer's value is unresolved
		{2 + 1, 6, true, false},              // which it does not use
		{tryNotRunState - 1, 0, true, false}, // no such state
		{2 * 2, 0, true, false},              // nor operation
		{2 + 0, 5, true, false},              // the producer uses no value
	} {
		ops := []PipelineOp{{opIdx: 0}, {opIdx: 1, nRefs: 1}}
		ops[1].Args = []any{&argRef{id: 5, op: &ops[0]}}
		failed, err := b.Apply(ops, []any{int64(0), c.state, c.ref})
		if gotErr := err != nil && failed < 0 && !errors.Is(err, ErrArgUnresolved); gotErr != c.wantErr {
			t.Errorf("state %d, ref %d: Apply = %d, %v", c.state, c.ref, failed, err)
		}
		var ae *ArgError
		if gotArg := errors.As(ops[1].Err, &ae); gotArg != c.wantArg || failed >= 0 {
			t.Errorf("state %d, ref %d: the consumer's error is %v, failed %d", c.state, c.ref, ops[1].Err, failed)
		}
	}
}

// A condition over the outcomes of blocks reads their states, and the records of its other leaves.
func TestMySQLBlockCond(t *testing.T) {
	t.Parallel()
	b0, b1 := &tryBlock{num: 0}, &tryBlock{num: 1}
	c := PipelineCond{kind: CondTryCommitted, block: b0}.
		And(PipelineCond{kind: CondTryRolledBack, block: b1}.Not()).
		Or(PipelineCond{kind: CondRowsGt, recorded: 4})
	var sb strings.Builder
	writeMySQLBlockCond(&sb, &c, nil)
	if want := "((@sqlgen_t0=-1 AND NOT (@sqlgen_t1>=0)) OR COALESCE(@sqlgen_e4,0))"; sb.String() != want {
		t.Fatalf("got  %s\nwant %s", sb.String(), want)
	}
}

// localizedSyntaxErrors are the messages of error 1064 as the servers render them, the fragment they could not parse
// (%s) quoted where the language puts it (lc_messages, settable per session): MySQL and MariaDB with their
// en_US, hu_HU, ko_KR and sr_RS messages, TiDB.
var localizedSyntaxErrors = []localizedSyntaxError{
	{"MySQL en_US", "You have an error in your SQL syntax; check the manual that corresponds to your MySQL " +
		"server version for the right syntax to use near '%s' at line 1"},
	{"MariaDB en_US", "You have an error in your SQL syntax; check the manual that corresponds to your MariaDB " +
		"server version for the right syntax to use near '%s' at line 1"},
	{"TiDB", `[parser:1064]You have an error in your SQL syntax; check the manual that corresponds to your TiDB ` +
		`version for the right syntax to use near "%s" at line 1`},
	{"hu_HU", "A Szintaktikai hiba a '%s'-hez kozeli a 1 sorban"},
	{"ko_KR", "'SQL 구문에 오류가 있습니다.' 에러 같읍니다. ('%s' 명령어 라인 1)"},
	{"sr_RS", "'Imate grešku u vašoj SQL sintaksi' u iskazu '%s' na liniji 1"},
}

type localizedSyntaxError struct{ name, format string }

func (c localizedSyntaxError) message(fragment string) string { return fmt.Sprintf(c.format, fragment) }

// The end of a block is the marker quoted anywhere in the message, however the language words the rest; a quoted
// text that is not exactly the marker and a number as the end renders it is none, and the first one that is wins.
// In the cases below, sqlgen:try: stands for the batch's marker m, nonce included.
func TestMySQLTryEndOf(t *testing.T) {
	t.Parallel()
	const m = "sqlgen:try:N0NCE:"
	for _, c := range localizedSyntaxErrors {
		for _, n := range []int{0, 7, 1234567} {
			if got, ok := mysqlTryEndOf(c.message(m+strconv.Itoa(n)), m); !ok || got != n {
				t.Errorf("%s, block %d: got %d, %v", c.name, n, got, ok)
			}
		}
	}
	for _, c := range []struct {
		name, message string
		n             int
		ok            bool
	}{
		{"a quote of something else before it", `'x' near 'sqlgen:try:3' 'y'`, 3, true},
		{"double quotes", `[parser:1064] near "sqlgen:try:3"`, 3, true},
		{"the quote is the opening one", `it's near 'sqlgen:try:3'`, 3, true},
		{"a malformed one, then an end", `near 'sqlgen:try:03' and 'sqlgen:try:4'`, 4, true},
		{"one beyond any int, then an end", `near 'sqlgen:try:99999999999999999999' and 'sqlgen:try:5'`, 5, true},
		{"the marker twice, an end the second time", `near 'sqlgen:try:x' 'sqlgen:try:6'`, 6, true},
		// the position tells (TryResume)
		{"the end of a text that is quoted", `near 'SELECT 'sqlgen:try:2' FROM t'`, 2, true},
		{"no message", "", 0, false},
		{"the marker is not quoted", `near sqlgen:try:3 at line 1`, 0, false},
		{"the message begins with the marker", `sqlgen:try:3' near`, 0, false},
		{"the message is the marker", `sqlgen:try:3`, 0, false},
		{"only an opening quote", `near 'sqlgen:try:3`, 0, false},
		{"another quote closes it", `near 'sqlgen:try:3"`, 0, false},
		{"more text in the quotes", `near 'sqlgen:try:3 x'`, 0, false},
		{"text before the marker in the quotes", `near 'x sqlgen:try:3'`, 0, false},
		{"no digits", `near 'sqlgen:try:'`, 0, false},
		{"a sign", `near 'sqlgen:try:-3' 'sqlgen:try:+3'`, 0, false},
		{"a leading zero", `near 'sqlgen:try:00'`, 0, false},
		{"beyond any int", `near 'sqlgen:try:99999999999999999999'`, 0, false},
	} {
		msg := strings.ReplaceAll(c.message, mysqlTryMarker, m)
		if n, ok := mysqlTryEndOf(msg, m); ok != c.ok || n != c.n {
			t.Errorf("%s: %q gives %d, %v; want %d, %v", c.name, msg, n, ok, c.n, c.ok)
		}
	}
	for _, c := range []struct{ name, message, marker string }{
		{"no nonce", `near 'sqlgen:try:3'`, m},
		{"another nonce", `near 'sqlgen:try:OTHER:3'`, m},
		{"the nonce's prefix", `near 'sqlgen:try:N0N:3'`, m},
		{"the end as the batch quotes it", `near 'IF(@sqlgen_t3>=0,CONCAT('` + m + `',3),'DO 0')'`, m},
		{"no marker: the batch has no ends", `near '` + m + `3'`, ""},
	} {
		if n, ok := mysqlTryEndOf(c.message, c.marker); ok {
			t.Errorf("%s: %q is the end of block %d", c.name, c.message, n)
		}
	}
}
