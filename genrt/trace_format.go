package genrt

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// maxTraceSQL bounds the text of a statement in the rendering of a Trace (Trace.String); the Trace keeps it all.
const maxTraceSQL = 96

// String renders t for people: a line for the unit (what it is, the path, the turns, the transaction, the time,
// the error), then a line per statement, BEGIN and COMMIT (or ROLLBACK) of a transaction of its own included, and
// the units of an InTx transaction indented below it. Statement texts are put on one line and shortened.
func (t *Trace) String() string {
	var b strings.Builder
	t.render(&b, "")
	return b.String()
}

func (t *Trace) render(b *strings.Builder, indent string) {
	b.WriteString(indent)
	b.WriteString(t.Kind.String())
	if t.Name != "" {
		b.WriteByte(' ')
		b.WriteString(t.Name)
	}
	if t.Attempt > 1 {
		b.WriteString(" (attempt ")
		b.WriteString(strconv.Itoa(t.Attempt))
		b.WriteByte(')')
	}
	b.WriteString(": ")
	switch {
	case t.Wire:
		b.WriteString("one batch, ")
	case t.Kind == TracePipeline || t.Kind == TracePipelineTx:
		b.WriteString("one statement at a time (")
		b.WriteString(t.Fallback.String())
		b.WriteString("), ")
	}
	if t.Kind == TraceInTx {
		writeCount(b, int64(len(t.Units)), "unit")
	} else {
		writeCount(b, int64(len(t.Statements)), "statement")
	}
	if t.Turns >= 0 {
		b.WriteString(", ")
		writeCount(b, int64(t.Turns), "network turn")
	}
	if t.Tx != TxNone {
		b.WriteString(", ")
		b.WriteString(t.Tx.String())
	}
	b.WriteString(", ")
	b.WriteString(t.Duration.Round(time.Microsecond).String())
	if t.Err != nil {
		b.WriteString(", error: ")
		b.WriteString(oneLine(t.Err.Error(), 2*maxTraceSQL))
	}
	b.WriteByte('\n')

	in := indent + "  "
	if t.Tx != TxNone {
		b.WriteString(in)
		b.WriteString("BEGIN\n")
	}
	for i := range t.Statements {
		t.Statements[i].render(b, in, t.Kind == TraceCall)
	}
	for _, u := range t.Units {
		u.render(b, in)
	}
	if t.Omitted > 0 {
		b.WriteString(in)
		b.WriteString("... ")
		writeCount(b, int64(t.Omitted), "more")
		b.WriteByte('\n')
	}
	switch t.Tx {
	case TxCommitted:
		b.WriteString(in)
		b.WriteString("COMMIT\n")
	case TxRolledBack:
		b.WriteString(in)
		b.WriteString("ROLLBACK\n")
	case TxUnknown:
		b.WriteString(in)
		b.WriteString("COMMIT (outcome unknown)\n")
	}
}

// render writes the statement's line; a call's statement goes without the name the call's line gives.
func (s *TraceStatement) render(b *strings.Builder, indent string, unnamed bool) {
	b.WriteString(indent)
	named := s.Name != "" && !unnamed
	if named {
		b.WriteString(s.Name)
	}
	if s.SQL != "" { // a skipped statement of the sequential path was never rendered
		if named {
			b.WriteString(": ")
		}
		b.WriteString(oneLine(s.SQL, maxTraceSQL))
	}
	var notes []string
	if s.Branch != "" {
		notes = append(notes, s.Branch)
	}
	switch {
	case s.Skipped:
		notes = append(notes, "skipped")
	case s.Rows >= 0:
		notes = append(notes, countOf(s.Rows, "row"))
	}
	if s.Prepared {
		notes = append(notes, "prepared")
	}
	if s.RolledBack {
		notes = append(notes, "rolled back")
	}
	if len(s.Args) > 0 {
		notes = append(notes, "args "+oneLine(argsText(s.Args), maxTraceSQL))
	}
	if s.Err != nil {
		notes = append(notes, "error: "+oneLine(s.Err.Error(), maxTraceSQL))
	}
	if len(notes) > 0 {
		b.WriteString("  [")
		b.WriteString(strings.Join(notes, ", "))
		b.WriteByte(']')
	}
	b.WriteByte('\n')
}

// oneLine is s with every run of white space made one space, shortened to at most max runes ("..." ends a
// shortened one).
func oneLine(s string, max int) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > max {
		return string(r[:max-3]) + "..."
	}
	return s
}

func argsText(args []any) string {
	var b strings.Builder
	for i, a := range args {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(argText(a))
	}
	return b.String()
}

func argText(a any) string {
	switch v := a.(type) {
	case nil:
		return "NULL"
	case string:
		return strconv.Quote(v)
	case []byte:
		return countOf(int64(len(v)), "byte")
	}
	return fmt.Sprint(a)
}

func writeCount(b *strings.Builder, n int64, what string) { b.WriteString(countOf(n, what)) }

func countOf(n int64, what string) string {
	s := strconv.FormatInt(n, 10) + " " + what
	if n != 1 && !strings.HasSuffix(what, "more") {
		s += "s"
	}
	return s
}
