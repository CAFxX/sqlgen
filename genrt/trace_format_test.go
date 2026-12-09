package genrt

import (
	"errors"
	"math/rand/v2"
	"strings"
	"testing"
	"time"
)

// Trace.String of a built Trace: every part of the grammar, in order. Only the durations are chosen here; a real
// Trace differs from this one in nothing but its values.
func TestTraceStringRendersEveryPart(t *testing.T) {
	t.Parallel()
	tr := &Trace{
		Kind: TraceInTx, Attempt: 2, Tx: TxCommitted, Turns: 4, Duration: 1500 * time.Microsecond, Omitted: 3,
		Units: []*Trace{
			{Kind: TraceCall, Name: "s.Get", Turns: 1, Duration: 20 * time.Microsecond, Statements: []TraceStatement{{
				Name: "s.Get", SQL: "SELECT  id\r\n  FROM t WHERE id = $1\n", Rows: 1, Prepared: true,
				Args: []any{int64(7), "x\"y", []byte{1, 2, 3}, nil, []byte{9}},
			}}},
			{Kind: TracePipeline, Wire: true, Turns: -1, Tx: TxCommitted, Statements: []TraceStatement{
				{Name: "s.A", SQL: "UPDATE a\n\nSET x = 1", Rows: -1, Skipped: true},
				{Name: "s.B", Rows: -1, Err: errors.New("bad\nthing")},
				{Name: "s.C", SQL: "DELETE FROM c;", Rows: 0, Branch: "Try > ElseIf 2", Prepared: true,
					RolledBack: true},
				{Name: "s.E", Rows: -1},
				{Rows: -1, Skipped: true},
			}},
			{Kind: TracePipelineTx, Fallback: FallbackWireOff, Turns: 0, Tx: TxUnknown,
				Err: errors.New("lost"), Attempt: 1, Statements: []TraceStatement{{Name: "s.D", Rows: 2}}},
			{Kind: TracePipeline, Fallback: FallbackNotWireConn, Tx: TxRolledBack, Turns: -1},
		},
	}
	want := `/* InTx (attempt 2): 4 units, 4 network turns, committed, 1.5ms */
BEGIN;
  /* call s.Get: 1 statement, 1 network turn, 20µs */
    /* 1 row, prepared */
    SELECT  id
      FROM t WHERE id = $1;
    /* args: $1=7, $2="x\"y", $3=3 bytes, $4=NULL, $5=1 byte */
  /* Pipeline: one batch, 5 statements, committed, 0s */
  BEGIN;
    /* s.A: skipped */
    -- UPDATE a
    --
    -- SET x = 1;
    /* s.B: error: bad thing */
    /* s.C: Try > ElseIf 2, 0 rows, prepared, rolled back */
    DELETE FROM c;
    /* s.E */
    /* skipped */
  COMMIT;
  /* PipelineTx: sequential (wire-off), 1 statement, 0 network turns, outcome unknown, 0s, error: lost */
  BEGIN;
    /* s.D: 2 rows */
  COMMIT; /* outcome unknown */
  /* Pipeline: sequential (not-wire-connection), 0 statements, rolled back, 0s */
  BEGIN;
  ROLLBACK;
  /* ... 3 more */
COMMIT;
`
	if got := tr.String(); got != want {
		t.Fatalf("rendering:\n%s\nwant:\n%s", got, want)
	}
	// a unit renders the same alone as inside its transaction, less the indentation
	wantAlone := `/* call s.Get: 1 statement, 1 network turn, 20µs */
  /* 1 row, prepared */
  SELECT  id
    FROM t WHERE id = $1;
  /* args: $1=7, $2="x\"y", $3=3 bytes, $4=NULL, $5=1 byte */
`
	if got := tr.Units[0].String(); got != wantAlone {
		t.Fatalf("a unit alone:\n%s\nwant:\n%s", got, wantAlone)
	}
}

// The traces of the README's showcase and of its neighbours, as built Traces: what the script of each reads like.
func TestTraceStringGoldens(t *testing.T) {
	t.Parallel()
	const (
		takeStock = "UPDATE items SET score = score - $1\nWHERE id = $2 AND score >= $3"
		getItem   = "SELECT id, score FROM items WHERE id = $1"
		setStatus = "UPDATE items SET status = $1 WHERE id = $2"
	)
	for _, tc := range []struct {
		name string
		tr   *Trace
		want string
	}{{
		name: "pipeline in one batch",
		tr: &Trace{Kind: TracePipelineTx, Wire: true, Tx: TxCommitted, Turns: 1, Duration: 1902 * time.Microsecond,
			Statements: []TraceStatement{
				{Name: "store.TakeStock", SQL: takeStock, Branch: "Try", Rows: 1},
				{Name: "store.GetItem", SQL: getItem, Branch: "Try", Rows: 1, Prepared: true},
				{Name: "store.SetStatus", SQL: setStatus, Branch: "Try > If", Rows: -1, Skipped: true, Prepared: true},
				{Name: "store.SetStatus", SQL: setStatus, Branch: "Try > ElseIf", Rows: 1, Prepared: true},
			}},
		want: `/* PipelineTx: one batch, 4 statements, 1 network turn, committed, 1.902ms */
BEGIN;
  /* store.TakeStock: Try, 1 row */
  UPDATE items SET score = score - $1
  WHERE id = $2 AND score >= $3;
  /* store.GetItem: Try, 1 row, prepared */
  SELECT id, score FROM items WHERE id = $1;
  /* store.SetStatus: Try > If, skipped, prepared */
  -- UPDATE items SET status = $1 WHERE id = $2;
  /* store.SetStatus: Try > ElseIf, 1 row, prepared */
  UPDATE items SET status = $1 WHERE id = $2;
COMMIT;
`}, {
		name: "sequential fallback",
		tr: &Trace{Kind: TracePipeline, Fallback: FallbackWireOff, Turns: 2, Duration: 300 * time.Microsecond,
			Statements: []TraceStatement{
				{Name: "a.One", SQL: "INSERT INTO t VALUES ($1)", Rows: 1},
				{Name: "a.Two", SQL: "DELETE FROM t WHERE id = $1", Rows: 0},
			}},
		want: `/* Pipeline: sequential (wire-off), 2 statements, 2 network turns, 300µs */
  /* a.One: 1 row */
  INSERT INTO t VALUES ($1);
  /* a.Two: 0 rows */
  DELETE FROM t WHERE id = $1;
`}, {
		name: "failed Try rolled back, its branches skipped",
		tr: &Trace{Kind: TracePipelineTx, Wire: true, Tx: TxCommitted, Turns: 1, Duration: 1806 * time.Microsecond,
			Statements: []TraceStatement{
				{Name: "store.TakeStock", SQL: takeStock, Branch: "Try", Rows: -1, RolledBack: true,
					Err: errors.New("assertion failed on \"store.TakeStock\": expected 1 rows, got 0")},
				{Name: "store.GetItem", SQL: getItem, Branch: "Try", Rows: -1, Skipped: true},
				{Name: "store.SetStatus", SQL: setStatus, Branch: "Try > Else", Rows: -1, Skipped: true,
					Prepared: true},
				{Name: "store.SetStatus", SQL: setStatus, Branch: "Try Else", Rows: 1, Prepared: true},
			}},
		want: `/* PipelineTx: one batch, 4 statements, 1 network turn, committed, 1.806ms */
BEGIN;
  /* store.TakeStock: Try, rolled back, error: assertion failed on "store.TakeStock": expected 1 rows, got 0 */
  UPDATE items SET score = score - $1
  WHERE id = $2 AND score >= $3;
  /* store.GetItem: Try, skipped */
  -- SELECT id, score FROM items WHERE id = $1;
  /* store.SetStatus: Try > Else, skipped, prepared */
  -- UPDATE items SET status = $1 WHERE id = $2;
  /* store.SetStatus: Try Else, 1 row, prepared */
  UPDATE items SET status = $1 WHERE id = $2;
COMMIT;
`}, {
		name: "mysqlwire with observed arguments",
		tr: &Trace{Kind: TracePipeline, Wire: true, Tx: TxCommitted, Turns: -1, Duration: 90 * time.Microsecond,
			Statements: []TraceStatement{
				{Name: "my.Bump", SQL: "UPDATE items SET n = ? WHERE id = ?", Args: []any{int64(5), "o'k"}, Rows: 1},
				{Name: "my.Bump", SQL: "UPDATE items SET n = ? WHERE id = ?", Args: []any{nil, int64(2)}, Rows: 0},
			}},
		want: `/* Pipeline: one batch, 2 statements, committed, 90µs */
BEGIN;
  /* my.Bump: 1 row */
  UPDATE items SET n = ? WHERE id = ?;
  /* args: $1=5, $2="o'k" */
  /* my.Bump: 0 rows */
  UPDATE items SET n = ? WHERE id = ?;
  /* args: $1=NULL, $2=2 */
COMMIT;
`}, {
		name: "comment closers in SQL, arguments and errors",
		tr: &Trace{Kind: TraceCall, Name: "s.Weird", Turns: -1, Err: errors.New("boom */ /*x"),
			Statements: []TraceStatement{
				{Name: "s.Weird", SQL: "SELECT '*/' -- tail", Args: []any{"x*/y /*"}, Rows: 1},
				{Name: "s.Weird", SQL: "SELECT 1 /* a */\n-- end", Rows: -1, Skipped: true},
			}},
		want: `/* call s.Weird: 2 statements, 0s, error: boom * / / *x */
  /* 1 row */
  SELECT '*/' -- tail
  ;
  /* args: $1="x* /y / *" */
  /* skipped */
  -- SELECT 1 /* a */
  -- -- end
  -- ;
`}} {
		if got := tc.tr.String(); got != tc.want {
			t.Errorf("%s:\n%s\nwant:\n%s", tc.name, got, tc.want)
		}
	}
}

// Nothing of a statement is shortened: its text, and the errors, are in the rendering whole, however long.
func TestTraceStringDoesNotShorten(t *testing.T) {
	t.Parallel()
	long := "SELECT " + strings.Repeat("column, ", 600) + "x FROM t"
	boom := errors.New(strings.Repeat("e", 4000))
	tr := &Trace{Kind: TraceCall, Name: "s.Long", Turns: -1, Err: boom,
		Statements: []TraceStatement{{Name: "s.Long", SQL: long, Rows: -1, Err: boom}}}
	got := tr.String()
	if !strings.Contains(got, long+";\n") || strings.Count(got, boom.Error()) != 2 || strings.Contains(got, "...") {
		t.Fatalf("rendering is not whole:\n%.300s", got)
	}
	if tr.Statements[0].SQL != long || tr.Err != boom {
		t.Fatal("rendering changed the Trace")
	}
}

// randText is n runes of the alphabet, the one of comment closers and openers, quotes, white space and line comments.
func randText(rng *rand.Rand, alphabet []string, n int) string {
	var b strings.Builder
	for range n {
		b.WriteString(alphabet[rng.IntN(len(alphabet))])
	}
	return b.String()
}

// commentSafe over random text: one line, no "*/" and no "/*", and the text's own words unless they held either.
func TestCommentSafeProperties(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(5, 6))
	alphabet := []string{"*", "/", "*/", "/*", " ", "\n", "\t", "\r", "a", "é", "-", "'"}
	for round := range 5000 {
		src := randText(rng, alphabet, rng.IntN(40))
		got := commentSafe(src)
		flat := strings.Join(strings.Fields(src), " ")
		switch {
		case strings.Contains(got, "*/") || strings.Contains(got, "/*"):
			t.Fatalf("round %d: %q of %q can end or open a comment", round, got, src)
		case strings.ContainsAny(got, "\n\r\t") || strings.Contains(got, "  "):
			t.Fatalf("round %d: %q of %q is not one clean line", round, got, src)
		case !strings.Contains(flat, "*/") && !strings.Contains(flat, "/*") && got != flat:
			t.Fatalf("round %d: %q changed %q, which had nothing to neutralize", round, got, flat)
		case strings.ReplaceAll(got, " ", "") != strings.ReplaceAll(flat, " ", ""):
			t.Fatalf("round %d: %q lost characters of %q", round, got, flat)
		}
	}
}

// writeSQL over random text, commented out or not: the text is there as it was (its white space at the ends and its
// line ends apart), line by line past the prefix, ended with one ";" that no comment of its last line can hide, and
// a commented statement has the prefix on every line.
func TestWriteSQLProperties(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(9, 10))
	alphabet := []string{"*/", "/*", "*", "/", " ", "\n", "\r\n", "\r", "a", "-- ", "--", "#", "'", ";", "\t", "é"}
	for round := range 5000 {
		src := "S" + randText(rng, alphabet, rng.IntN(30)) + "E" + randText(rng, alphabet[4:7], rng.IntN(3))
		for _, commented := range []bool{false, true} {
			var b strings.Builder
			writeSQL(&b, "  ", src, commented)
			prefix := "  "
			if commented {
				prefix += "-- "
			}
			out := strings.Split(strings.TrimSuffix(b.String(), "\n"), "\n")
			for i, l := range out {
				rest, ok := strings.CutPrefix(l, prefix)
				if !ok && l != strings.TrimRight(prefix, " ") { // an empty line has no trailing white space
					t.Fatalf("round %d: line %q of %q lacks the prefix %q", round, l, src, prefix)
				}
				if !ok {
					rest = ""
				}
				out[i] = rest
			}
			body := strings.Join(out, "\n")
			norm := strings.NewReplacer("\r\n", "\n", "\r", "\n").Replace(strings.TrimSpace(src))
			lastLine := norm[strings.LastIndexByte(norm, '\n')+1:]
			switch {
			case strings.Contains(lastLine, "--") || strings.Contains(lastLine, "#"):
				if body != norm+"\n;" {
					t.Fatalf("round %d: %q does not end %q on a line of its own", round, body, norm)
				}
			case strings.HasSuffix(lastLine, ";"):
				if body != norm {
					t.Fatalf("round %d: %q changed a terminated statement %q", round, body, norm)
				}
			default:
				if body != norm+";" {
					t.Fatalf("round %d: %q is not %q ended", round, body, norm)
				}
			}
		}
	}
}

// Whatever the names, errors, arguments and SQL hold, the lines of a rendering that are not SQL that ran are each one
// complete block comment, "-- " (a statement that did not run), or BEGIN, COMMIT or ROLLBACK: nothing in them can
// open or close a comment, or put anything to run in the script. Statements here have no text, or did not run.
func TestTraceStringCommentsCannotBreakOut(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(11, 12))
	alphabet := []string{"*/", "/*", "*", "/", " ", "\n", "a", "-- ", "#", "'", ";", "\t", "\"", "$1"}
	text := func() string { return "S" + randText(rng, alphabet, rng.IntN(25)) + "E" }
	statement := func() TraceStatement {
		st := TraceStatement{Name: text(), Branch: text(), Rows: int64(rng.IntN(3) - 1), Skipped: rng.IntN(2) == 0,
			Prepared: rng.IntN(2) == 0, RolledBack: rng.IntN(2) == 0, Args: []any{text(), []byte(text()), nil}}
		if rng.IntN(2) == 0 {
			st.SQL = text()
			st.Skipped = true // the text of a statement that ran is the script's own
		}
		if rng.IntN(2) == 0 {
			st.Err = errors.New(text())
		}
		return st
	}
	unit := func(kind TraceKind) *Trace {
		tr := &Trace{Kind: kind, Name: text(), Wire: rng.IntN(2) == 0, Tx: TxOutcome(rng.IntN(4)),
			Fallback: FallbackWireOff, Turns: rng.IntN(3) - 1, Attempt: rng.IntN(3), Omitted: rng.IntN(2)}
		if rng.IntN(2) == 0 {
			tr.Err = errors.New(text())
		}
		for range rng.IntN(4) {
			tr.Statements = append(tr.Statements, statement())
		}
		return tr
	}
	for round := range 2000 {
		tr := unit(TraceInTx)
		for range 1 + rng.IntN(3) {
			tr.Units = append(tr.Units, unit(TraceKind(rng.IntN(3))))
		}
		out := tr.String()
		for _, l := range strings.Split(strings.TrimSuffix(out, "\n"), "\n") {
			l = strings.TrimSpace(l)
			switch {
			case strings.HasPrefix(l, "-- "), l == "--", l == "BEGIN;", l == "COMMIT;", l == "ROLLBACK;":
			case l == "COMMIT; /* outcome unknown */":
			case strings.HasPrefix(l, "/* ") && strings.HasSuffix(l, " */") &&
				!strings.Contains(l[2:len(l)-2], "*/") && !strings.Contains(l[2:len(l)-2], "/*"):
			default:
				t.Fatalf("round %d: %q is no comment, commented out SQL or BEGIN/COMMIT/ROLLBACK:\n%s", round, l, out)
			}
		}
	}
}
