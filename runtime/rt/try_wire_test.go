package rt

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

// What a pipeline with Try blocks hands a wire driver that runs them (try_wire.go). What the statements do on the
// engines, against the sequential path, is the differential fuzz of the integration module.

// recordTries records, behind the batch, the statements of the blocks and the operations of ops in the order a
// driver sends them (tryEntry).
func (d *logDriver) recordTries(ops []PipelineOp) {
	for i := range ops {
		op := &ops[i]
		if op.Try != nil {
			for _, s := range op.Try.Before {
				_ = d.record(d.withUndo(tryEntry(s), s.Undo))
				if d.unresolved && s.Kind == TryStepVerdict && strings.Contains(s.SQL, wireRefMarker) {
					s.Op.Err = &ArgError{Op: s.Op.opIdx}
				}
			}
		}
		e, undo := fmt.Sprint("op ", op.opIdx), ""
		if op.Try != nil {
			undo = op.Try.Undo
		}
		if op.Try != nil && op.Try.Caught {
			e += " caught, undo " + undo
		}
		if strings.Contains(op.SQL, "set_config('sqlgen.t") {
			e += ", records"
		}
		_ = d.record(d.withUndo(e, undo))
	}
	if last := &ops[len(ops)-1]; last.Try != nil {
		for _, s := range last.Try.After {
			_ = d.record(d.withUndo(tryEntry(s), s.Undo))
		}
	}
}

// undoSep separates an entry from its Undo (logDriver.undos).
const undoSep = " | undo "

func (d *logDriver) withUndo(e, undo string) string {
	if !d.undos {
		return e
	}
	return e + undoSep + undo
}

func tryEntry(s TryStep) string {
	switch s.Kind {
	case TryStepOpen:
		return "open " + s.Savepoint + ": " + s.SQL
	case TryStepClose:
		return "close " + s.Savepoint + ": " + s.SQL
	case TryStepVerdict:
		return fmt.Sprint("verdict of op ", s.Op.opIdx, ": ", s.SQL)
	case TryStepSkip:
		return "skip: " + s.SQL
	case TryStepSync:
		return "sync"
	}
	return s.SQL
}

// The statements of nested blocks, an Else, verdicts caught in a body and a condition over a block, in order.
func TestTryWireStatements(t *testing.T) {
	t.Parallel()
	e := newLogEnv(t, &logDriver{wire: 1, tries: true}, WithWire(WireRequired))
	must(t, DBPipelineTx(e.ctx, &e.db, nil, func(p *Pipeline) error {
		queueOn(p, stepDesc)
		b := try(p, func(p *Pipeline) {
			queueOn(p, stepDesc).AssertRows(1)
			try(p, func(p *Pipeline) { p.Abort(errApp) })
		}).Else(func(p *Pipeline) { queueElse(p) })
		ifThen(p, b.Committed(), func(p *Pipeline) { queueOn(p, stepDesc) })
		return nil
	}))
	setting := func(n string) string { return "current_setting('sqlgen.t" + n + "', true)" }
	verdict := func(n, kind, marker string) string {
		return "SELECT CASE WHEN left(" + setting(n) + ", 1) = '" + kind + "' THEN ('" + marker + "' || substr(" + setting(n) + ", 2))::int ELSE 1 END"
	}
	check := func(n, firsts string) string {
		return "SELECT CASE WHEN left(" + setting(n) + ", 1) IN (" + firsts + ") THEN 1 ELSE ('sqlgen:try:" + n + ":' || COALESCE(" + setting(n) + ", ''))::int END"
	}
	e.wantLog("BEGIN", "batch",
		"op 0",
		"open sqlgen_sp_t0o: SAVEPOINT sqlgen_sp_t0o",
		"SELECT set_config('sqlgen.t0', 'r', true)",
		"SAVEPOINT sqlgen_sp_t0b",
		"op 1 caught, undo sqlgen_sp_t0o, records",
		"SAVEPOINT sqlgen_sp_t0m",
		"verdict of op 1: "+verdict("0", "f", "sqlgen:assert:"),
		"RELEASE SAVEPOINT sqlgen_sp_t0m",
		"open sqlgen_sp_t1o: SAVEPOINT sqlgen_sp_t1o",
		"SELECT set_config('sqlgen.t1', 'r', true)",
		"SAVEPOINT sqlgen_sp_t1b",
		"op 2 caught, undo sqlgen_sp_t0o, records",
		"SAVEPOINT sqlgen_sp_t1m",
		"verdict of op 2: "+verdict("1", "a", "sqlgen:abort:"),
		"RELEASE SAVEPOINT sqlgen_sp_t1m",
		"SELECT set_config('sqlgen.t1', 'ok', true)",
		"SAVEPOINT sqlgen_sp_t1b",
		"SAVEPOINT sqlgen_sp_t1m",
		"sync",
		"ROLLBACK TO SAVEPOINT sqlgen_sp_t1m",
		check("1", "'o', 'n', 'f', 'a', 'u'"),
		"ROLLBACK TO SAVEPOINT sqlgen_sp_t1b",
		"close sqlgen_sp_t1o: RELEASE SAVEPOINT sqlgen_sp_t1o",
		"SELECT set_config('sqlgen.t0', 'ok', true)",
		"SAVEPOINT sqlgen_sp_t0b",
		"SAVEPOINT sqlgen_sp_t0m",
		"sync",
		"ROLLBACK TO SAVEPOINT sqlgen_sp_t0m",
		check("0", "'o', 'n', 'f', 'a', 'u'"),
		"ROLLBACK TO SAVEPOINT sqlgen_sp_t0b",
		"SAVEPOINT sqlgen_sp_t0e",
		"skip: SELECT CASE WHEN "+setting("0")+" = 'r' THEN 1 ELSE ('sqlgen:skip:' || COALESCE("+setting("0")+", ''))::int END",
		"RELEASE SAVEPOINT sqlgen_sp_t0e",
		"op 3",
		"SELECT set_config('sqlgen.t0', 'e', true)",
		"SAVEPOINT sqlgen_sp_t0e",
		"sync",
		"ROLLBACK TO SAVEPOINT sqlgen_sp_t0e",
		check("0", "'o', 'n', 'e'"),
		"close sqlgen_sp_t0o: RELEASE SAVEPOINT sqlgen_sp_t0o",
		"op 4",
		"COMMIT")
}

// The statements of blocks in If arms and of blocks behind the last operation, and an unresolved forwarded value
// caught in a body.
func TestTryWireStatementsAtTheEdges(t *testing.T) {
	t.Parallel()
	e := newLogEnv(t, &logDriver{wire: 1, tries: true}, WithWire(WireRequired))
	must(t, DBPipelineTx(e.ctx, &e.db, nil, func(p *Pipeline) error {
		f := queueOn(p, stepDesc)
		ifThen(p, f.Found(), func(p *Pipeline) { try(p, func(p *Pipeline) { queueOn(p, stepDesc) }) })
		try(p, nil)
		return nil
	}))
	got := e.drv.entries()
	if !slices.Contains(got, "SELECT set_config('sqlgen.t0', CASE WHEN current_setting('sqlgen.c1', true) = 'true' THEN 'ok' ELSE 'n' END, true)") ||
		got[len(got)-2] != "close sqlgen_sp_t1o: RELEASE SAVEPOINT sqlgen_sp_t1o" {
		t.Errorf("sent:\n  %s", strings.Join(got, "\n  "))
	}
}

// Random programs of blocks: whatever the nesting, the statements a driver is handed open and close the blocks in
// order, end every segment with the recovery of a savepoint set before it followed by the check of its block's
// outcome, and put each verdict and skip behind a savepoint released right after it, each verdict right behind the
// statement that records it; and give each statement and operation the Undo of where it is.
func TestTryWireStatementsProperty(t *testing.T) {
	t.Parallel()
	for seed := range uint64(200) {
		rnd := rand.New(rand.NewPCG(seed, 7))
		e := newLogEnv(t, &logDriver{wire: 1, tries: true, undos: true}, WithWire(WireRequired))
		var gen func(p *Pipeline, depth int)
		gen = func(p *Pipeline, depth int) {
			for range 1 + rnd.IntN(3) {
				switch k := rnd.IntN(6); {
				case k == 0 && depth > 0:
					p.Abort(errApp)
				case k == 1:
					queueOn(p, stepDesc).AssertRows(int64(rnd.IntN(2)))
				case k == 2 && depth > 0:
					ifThen(p, queueOn(p, stepDesc).Found(), func(p *Pipeline) { p.Abort(errApp) })
				case k >= 4 && depth < 3:
					b := try(p, func(p *Pipeline) { gen(p, depth+1) })
					if rnd.IntN(2) == 0 {
						b.Else(func(p *Pipeline) { gen(p, depth+1) })
					}
				default:
					queueOn(p, stepDesc)
				}
			}
		}
		err := DBPipelineTx(e.ctx, &e.db, nil, func(p *Pipeline) error { gen(p, 0); return nil })
		var ae *AssertionError
		if err != nil && !errors.As(err, &ae) && !errors.Is(err, errApp) {
			t.Fatalf("seed %d: %v", seed, err)
		}
		if why := checkTrySteps(e.drv.entries()); why != "" {
			t.Fatalf("seed %d: %s\n  %s", seed, why, strings.Join(e.drv.entries(), "\n  "))
		}
	}
}

// checkTrySteps returns what is wrong with the statements of the blocks in log ("" if nothing).
func checkTrySteps(entries []string) string {
	type block struct {
		savepoint string
		body      bool // what comes now is in its body (its own statements up to the end of the body included)
	}
	var open []block
	undo := func() string { // what comes now is in the body of the outermost block whose body it is in
		for _, b := range open {
			if b.body {
				return b.savepoint
			}
		}
		return ""
	}
	log, undos := make([]string, len(entries)), make([]string, len(entries))
	for i, e := range entries {
		log[i], undos[i], _ = strings.Cut(e, undoSep)
	}
	set := map[string]bool{} // the savepoints set so far
	for i, s := range log {
		name := s[strings.LastIndexByte(s, ' ')+1:]
		if strings.HasPrefix(s, "close ") { // a block's RELEASE is outside it
			if len(open) == 0 || open[len(open)-1].savepoint != name {
				return fmt.Sprintf("entry %d closes %s, open %v", i, name, open)
			}
			open = open[:len(open)-1]
		}
		if strings.Contains(entries[i], undoSep) && undos[i] != undo() {
			return fmt.Sprintf("entry %d: undo %q, want %q", i, undos[i], undo())
		}
		switch {
		case strings.HasPrefix(s, "open "):
			open = append(open, block{name, true})
		case len(open) > 0 && s == "ROLLBACK TO SAVEPOINT "+strings.TrimSuffix(open[len(open)-1].savepoint, "o")+"b":
			open[len(open)-1].body = false // the end of its body
		case strings.HasPrefix(s, "SAVEPOINT "):
			set[name] = true
		case s == "sync":
			next := log[i+1]
			if !strings.HasPrefix(next, "ROLLBACK TO SAVEPOINT ") || !set[next[len("ROLLBACK TO SAVEPOINT "):]] {
				return fmt.Sprintf("entry %d: the segment after it starts with %q", i, next)
			}
			block := strings.TrimSuffix(strings.TrimPrefix(next, "ROLLBACK TO SAVEPOINT sqlgen_sp_t"), next[len(next)-1:])
			if !strings.HasPrefix(log[i+2], "SELECT CASE WHEN left(current_setting('sqlgen.t"+block+"', true), 1) IN (") ||
				!strings.Contains(log[i+2], tryStateMarker+block+":") {
				return fmt.Sprintf("entry %d: the recovery is not followed by the check of block %s: %q", i, block, log[i+2])
			}
		case strings.HasPrefix(s, "verdict "), strings.HasPrefix(s, "skip: "):
			if !strings.HasPrefix(log[i-1], "SAVEPOINT ") || log[i+1] != "RELEASE "+log[i-1] {
				return fmt.Sprintf("entry %d is not between a SAVEPOINT and its RELEASE", i)
			}
			if strings.HasPrefix(s, "verdict ") && !strings.Contains(log[i-2], "records") {
				return fmt.Sprintf("entry %d does not follow the record of its verdict: %q", i, log[i-2])
			}
		}
	}
	if len(open) != 0 {
		return fmt.Sprint("blocks left open: ", open)
	}
	return ""
}

// A gate over the outcome of a block is written out, and counted as such by the estimates.
func TestTryWireGates(t *testing.T) {
	t.Parallel()
	b := &tryBlock{num: 3}
	gates := []BranchGate{
		{CondID: 1, WantTrue: true},
		{WantTrue: false, Cond: &PipelineCond{kind: CondTryCommitted, block: b}},
		{WantTrue: true, Cond: &PipelineCond{kind: CondOr, left: &PipelineCond{kind: CondTryRolledBack, block: b}, right: &PipelineCond{kind: CondTryCommitted, block: b}}},
	}
	var sb strings.Builder
	cur := streamCursor{dialect: DialectDollar}
	cur.writeBranchGates(&sb, gates)
	want := "current_setting('sqlgen.c1', true) = 'true'" +
		" AND NOT (COALESCE(current_setting('sqlgen.t3', true) = 'ok', false))" +
		" AND ((COALESCE(current_setting('sqlgen.t3', true) IN ('r', 'e'), false) OR COALESCE(current_setting('sqlgen.t3', true) = 'ok', false)))"
	if sb.String() != want {
		t.Fatalf("got  %s\nwant %s", sb.String(), want)
	}
	if est := gateExtraBytes(gateUnits(gates)); est < len(want) {
		t.Errorf("estimate %d < %d", est, len(want))
	}
}

// An unresolved forwarded value in a body: its check, which records it, and its verdict, behind a savepoint, go
// ahead of the operation, and the block catches the verdict the driver reports.
func TestTryWireUnresolvedValue(t *testing.T) {
	t.Parallel()
	e := newLogEnv(t, &logDriver{wire: 1, tries: true, unresolved: true}, WithWire(WireRequired))
	var b *Try[*Pipeline]
	var line *ExecFuture
	order, insert := *fwdInsertOrder, *fwdInsertLine
	order.engine, insert.engine = EnginePostgres, EnginePostgres
	must(t, DBPipelineTx(e.ctx, &e.db, nil, func(p *Pipeline) error {
		id := fwdRow(p, &order, "alice").Arg()
		b = try(p, func(p *Pipeline) { line = fwdExec(p, &insert, bound(p, id), "sku", int64(2)) })
		return nil
	}))
	if err := b.Err(); !errors.Is(err, ErrRolledBack) || !errors.Is(err, ErrArgUnresolved) {
		t.Errorf("block: %v", err)
	}
	if _, err := line.RowsAffected(); !errors.Is(err, ErrRolledBack) {
		t.Errorf("consumer: %v", err)
	}
	got := e.drv.entries()
	at := slices.IndexFunc(got, func(s string) bool {
		return strings.HasPrefix(s, "verdict of op 1: ") && strings.Contains(s, wireRefMarker)
	})
	if at < 2 || got[at-1] != "SAVEPOINT sqlgen_sp_t0m" || got[at+2] != "op 1 caught, undo sqlgen_sp_t0o" ||
		!strings.Contains(got[at-2], "THEN length(set_config('sqlgen.t0', 'u") {
		t.Errorf("sent:\n  %s", strings.Join(got, "\n  "))
	}
}

// TryStep.Caught tells the errors a step raises on purpose from others.
func TestTryStepCaught(t *testing.T) {
	t.Parallel()
	asserted := &PipelineOp{Decorators: OpDecorators{AssertRows: 1}}
	aborted := &PipelineOp{Decorators: OpDecorators{AssertRows: -1, IsAbort: true}, AbortErr: errApp}
	uncomparable := &PipelineOp{Decorators: OpDecorators{AssertRows: -1, IsAbort: true}, AbortErr: sliceErr{"x"}}
	plain := &PipelineOp{Decorators: OpDecorators{AssertRows: -1}}
	marked := func(m string) error {
		return sqlStateErr{state: "22P02", msg: `invalid input syntax for type integer: "` + m + `"`}
	}
	for _, c := range []struct {
		step TryStep
		err  error
		want bool
	}{
		{TryStep{Kind: TryStepVerdict, Op: asserted}, marked(wireAssertMarker + "0"), true},
		{TryStep{Kind: TryStepVerdict, Op: aborted}, marked(wireAbortMarker + "0"), true},
		{TryStep{Kind: TryStepVerdict, Op: uncomparable}, marked(wireAbortMarker), true}, // not compared: == panics
		{TryStep{Kind: TryStepVerdict, Op: aborted}, sqlStateErr{state: "22P02", msg: wireAbortMarker}, true},
		{TryStep{Kind: TryStepVerdict, Op: aborted}, errors.New(wireAbortMarker), false},
		{TryStep{Kind: TryStepVerdict, Op: plain}, marked(wireAssertMarker + "0"), false},
		{TryStep{Kind: TryStepVerdict, Op: asserted}, sqlStateErr{state: "22012"}, false},
		{TryStep{Kind: TryStepSkip}, marked(trySkipMarker + "ok"), true},
		{TryStep{Kind: TryStepSkip}, marked(wireAssertMarker + "0"), false},
		{TryStep{Kind: TryStepSkip}, errors.New(trySkipMarker), false},
		{TryStep{Kind: TryStepPlain}, marked(trySkipMarker), false},
	} {
		if got := c.step.Caught(c.err); got != c.want {
			t.Errorf("%v on %v: %v", c.err, c.step.Kind, got)
		}
	}
}

// sliceErr is an error of a type == cannot compare.
type sliceErr []string

func (e sliceErr) Error() string { return strings.Join(e, ",") }

// Pipelines with blocks that one batch does not run go sequentially, for a reason of their own.
func TestTryWireDeclines(t *testing.T) {
	t.Parallel()
	// the question-mark flavor
	e := newLogEnv(t, &logDriver{wire: 1, tries: true})
	err := renderPipelineBatch(e.ctx, nil, DialectQuestion, nil, &tries{}, []PipelineOp{{}})
	if !errors.Is(err, ErrWireNotApplicable) || fallbackReasonOf(err) != FallbackTry {
		t.Errorf("question-mark flavor: %v", err)
	}
	// a level busy reading rows: as sequentially, the block refuses to start, and nothing of the batch is sent
	e = newLogEnv(t, &logDriver{wire: 2, tries: true, rows: int64(1)})
	var runErr error
	_ = e.inTx(func(tx *Tx) error {
		end := e.readRows(tx)
		defer end()
		runErr = TxRun(e.ctx, tx, func(p *Pipeline) { try(p, func(p *Pipeline) { queueOn(p, stepDesc) }) })
		return nil
	})
	if !strings.Contains(fmt.Sprint(runErr), "a Try block cannot start") || DBStats(&e.db).FallbackReasons[FallbackTry] != 1 {
		t.Errorf("busy: %v, %v", runErr, DBStats(&e.db).FallbackReasons)
	}
	e.wantLog("BEGIN", "stmt", "ROLLBACK")
}
