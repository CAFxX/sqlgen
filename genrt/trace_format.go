package genrt

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// String renders t as the SQL script the unit sent, annotated with comments, so that it reads, and pastes into psql
// or mysql, as SQL:
//
//   - a block comment heads the unit: what it is, the path (one batch, or sequential and why), the statement count,
//     the network turns when known, the transaction's outcome, the duration, the error;
//   - BEGIN; and COMMIT; (or ROLLBACK;) of a transaction of the unit's own, at the unit's indentation;
//   - each statement, indented below the unit, after a block comment naming its method and what is known of it (its
//     branch, rows, prepared, rolled back, error), whole as it was sent and ended with ";" (one whose last line may
//     end in a comment, "--" or "#" in it, gets its ";" on a line of its own; one already ended with it has none
//     added), with its
//     arguments (WithObservedArgs) in a comment below;
//   - a statement that did not run (skipped) is commented out, "-- " before every line, so that the text is still
//     whole and nothing of it runs;
//   - the units of an InTx transaction, indented below it.
//
// Nothing of a statement is shortened and its words are untouched: only the white space around it, its line ends
// and the indentation of its lines are the rendering's. Text that is not SQL (names, errors, arguments, notes) is
// kept on one line and cannot end or open a block comment: "*/" and "/*" in it are written "* /" and "/ *".
func (t *Trace) String() string {
	var b strings.Builder
	t.render(&b, "")
	return b.String()
}

func (t *Trace) render(b *strings.Builder, indent string) {
	writeLine(b, indent, "/* "+commentSafe(t.header())+" */")
	if t.Tx != TxNone {
		writeLine(b, indent, "BEGIN;")
	}
	in := indent + "  "
	for i := range t.Statements {
		t.Statements[i].render(b, in, t.Kind == TraceCall)
	}
	for _, u := range t.Units {
		u.render(b, in)
	}
	if t.Omitted > 0 {
		writeLine(b, in, "/* ... "+countOf(int64(t.Omitted), "more")+" */")
	}
	switch t.Tx {
	case TxCommitted:
		writeLine(b, indent, "COMMIT;")
	case TxRolledBack:
		writeLine(b, indent, "ROLLBACK;")
	case TxUnknown:
		writeLine(b, indent, "COMMIT; /* outcome unknown */")
	}
}

// header is the text of the comment that heads the unit.
func (t *Trace) header() string {
	var b strings.Builder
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
		b.WriteString("sequential (")
		b.WriteString(t.Fallback.String())
		b.WriteString("), ")
	}
	if t.Kind == TraceInTx {
		b.WriteString(countOf(int64(len(t.Units)), "unit"))
	} else {
		b.WriteString(countOf(int64(len(t.Statements)), "statement"))
	}
	if t.Turns >= 0 {
		b.WriteString(", ")
		b.WriteString(countOf(int64(t.Turns), "network turn"))
	}
	if t.Tx != TxNone {
		b.WriteString(", ")
		b.WriteString(t.Tx.String())
	}
	b.WriteString(", ")
	b.WriteString(t.Duration.Round(time.Microsecond).String())
	if t.Err != nil {
		b.WriteString(", error: ")
		b.WriteString(t.Err.Error())
	}
	return b.String()
}

// render writes the statement: its comment, its text (commented out when it did not run), its arguments. A call's
// statement goes without the name the call's header gives.
func (s *TraceStatement) render(b *strings.Builder, indent string, unnamed bool) {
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
	if s.Err != nil {
		notes = append(notes, "error: "+s.Err.Error())
	}
	text := strings.Join(notes, ", ")
	switch {
	case s.Name == "" || unnamed:
	case text == "":
		text = s.Name
	default:
		text = s.Name + ": " + text
	}
	if text != "" {
		writeLine(b, indent, "/* "+commentSafe(text)+" */")
	}
	// A skipped statement of the sequential path was never rendered: it has no text.
	if strings.TrimSpace(s.SQL) != "" {
		writeSQL(b, indent, s.SQL, s.Skipped)
	}
	if len(s.Args) > 0 {
		writeLine(b, indent, "/* args: "+commentSafe(argsText(s.Args))+" */")
	}
}

// writeSQL writes the text of a statement, one line per line of it, ended with ";". commented puts "-- " before
// every line: the statement did not run.
func writeSQL(b *strings.Builder, indent, sql string, commented bool) {
	lines := strings.Split(strings.NewReplacer("\r\n", "\n", "\r", "\n").Replace(strings.TrimSpace(sql)), "\n")
	// The ";" follows the text on its line, unless it would be hidden by a comment to the end of the line.
	switch last := &lines[len(lines)-1]; {
	case strings.Contains(*last, "--") || strings.Contains(*last, "#"):
		lines = append(lines, ";")
	case strings.HasSuffix(*last, ";"):
	default:
		*last += ";"
	}
	if commented {
		indent += "-- "
	}
	for _, l := range lines {
		if l == "" { // no white space at the end of a line
			writeLine(b, strings.TrimRight(indent, " "), "")
			continue
		}
		writeLine(b, indent, l)
	}
}

func writeLine(b *strings.Builder, indent, text string) {
	b.WriteString(indent)
	b.WriteString(text)
	b.WriteByte('\n')
}

// commentSafe is s on one line (its runs of white space made one space) that can be put in a block comment: it holds
// neither "*/", which would end the comment, nor "/*", which PostgreSQL nests. They are written "* /" and "/ *".
func commentSafe(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	return strings.ReplaceAll(strings.ReplaceAll(s, "*/", "* /"), "/*", "/ *")
}

// argsText lists the arguments by position ($1 is the first, whatever the placeholder of the engine).
func argsText(args []any) string {
	var b strings.Builder
	for i, a := range args {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteByte('$')
		b.WriteString(strconv.Itoa(i + 1))
		b.WriteByte('=')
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

func countOf(n int64, what string) string {
	s := strconv.FormatInt(n, 10) + " " + what
	if n != 1 && !strings.HasSuffix(what, "more") {
		s += "s"
	}
	return s
}
