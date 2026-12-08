package gen

import (
	"fmt"
	"slices"
	"strings"

	"github.com/CAFxX/sqlgen/genrt"
)

// checkRenderedPlaceholders renders the statement as the runtime does and reads the result as the server
// does (sqlLexer): the placeholders the server would see must be exactly the ones the renderer wrote. The
// statement parser already reads every comment, string and quoted identifier of the text, but the runtime
// joins pieces of it (the text around an optional block that is left out, the values of a collection, the
// columns of a condition), and two pieces may join into a token neither holds (a "-" before an optional
// block that starts with "-", a quote next to an inlined literal). A disagreement is an error here, before
// any code is generated, instead of a placeholder the server reads as text (or text it reads as a
// placeholder) at run time, where the MySQL flavor inlines the values as literals.
//
// The statement is rendered with every optional block off, every one on, and each one alone flipped.
func checkRenderedPlaceholders(cs *compiledStmt, sd stmtDialect) error {
	if !sd.known {
		return nil
	}
	desc := blockDescriptor(cs, &cs.Root, true)
	desc.StaticSQL = ""
	in := genrt.RenderInput{}
	for range cs.TotalSlices {
		in.SliceLens = append(in.SliceLens, 2)
	}
	for range cs.TotalTuples {
		in.TupleLens = append(in.TupleLens, 2)
	}
	in.HasSeek = cs.HasSeek
	for _, c := range cs.Conds {
		in.ColPreds = append(in.ColPreds, genrt.ColPred{SQL: c.Marked, Args: make([]any, len(c.Args))})
	}
	all := uint64(1)<<len(cs.Blocks) - 1
	masks := []uint64{0, all}
	for _, f := range cs.Blocks {
		masks = append(masks, uint64(1)<<f.Bit, all&^(uint64(1)<<f.Bit))
	}
	slices.Sort(masks)
	for _, mask := range slices.Compact(masks) {
		in.FlagMask = mask
		// The runtime writes more after the statement (the next statement of a batch, a wrapper): a
		// placeholder after it must still be one.
		q := genrt.BuildComposedSQL(desc, &in, genrt.DialectQuestion) + ";?"
		d := genrt.BuildComposedSQL(desc, &in, genrt.DialectDollar) + ";$1"
		if err := checkPlaceholderReading(cs.lx, sd.style, q, d); err != nil {
			var on []string
			for _, f := range cs.Blocks {
				if mask&(uint64(1)<<f.Bit) != 0 {
					on = append(on, f.Name)
				}
			}
			state := "with no optional block"
			if len(on) > 0 {
				state = "with the optional blocks " + strings.Join(on, ", ")
			}
			return fmt.Errorf("statement %s: the SQL sqlgen generates %s does not read as sqlgen wrote it: %w. Write the text around parameters and optional blocks so that it does not join into a comment, a string or a quoted identifier (a space between them is enough)", cs.Name, state, err)
		}
	}
	return nil
}

// checkPlaceholderReading compares the placeholders a renderer wrote with the ones the server reads. q and d
// are the same rendering with '?' and with $n placeholders: walked side by side, they differ only at the
// placeholders, which gives where the renderer wrote them. The text the server gets (q on the '?' style, d
// on the $n style) is then read with lx: every placeholder it sees must be one the renderer wrote, and every
// one the renderer wrote must be outside comments, strings and quoted identifiers.
func checkPlaceholderReading(lx sqlLexer, style genrt.Dialect, q, d string) error {
	var atQ, atD []int // where the renderer wrote each placeholder, in q and in d
	i, j := 0, 0
	for i < len(q) && j < len(d) {
		switch {
		case q[i] == '?' && d[j] == '$':
			if i+1 < len(q) && isPGIdentCont(q[i+1]) {
				// $1 then 0 reads as $10, an inlined -1 then 0 as -10, $1 then x as junk after a parameter.
				return fmt.Errorf("a letter, digit, _ or $ is written right after a parameter (%s), which would join it with the parameter", excerpt(q, max(i-8, 0)))
			}
			atQ, atD = append(atQ, i), append(atD, j)
			i++
			for j++; j < len(d) && d[j] >= '0' && d[j] <= '9'; j++ {
			}
		case q[i] == d[j]:
			i, j = i+1, j+1
		default:
			return fmt.Errorf("internal error: the renderings with '?' and $n placeholders differ at %s", excerpt(q, i))
		}
	}
	if i != len(q) || j != len(d) {
		return fmt.Errorf("internal error: the renderings with '?' and $n placeholders differ at the end")
	}
	text, wrote := q, atQ
	if style == genrt.DialectDollar {
		text, wrote = d, atD
	}
	var seen []int
	for k := 0; k < len(text); {
		end, kind, err := lx.token(text, k)
		if err != nil {
			return err
		}
		if kind != tokNone {
			if w, ok := slices.BinarySearch(wrote, k); ok || w < len(wrote) && wrote[w] < end {
				return fmt.Errorf("a parameter is inside %s", excerpt(text, k))
			}
			k = end
			continue
		}
		switch c := text[k]; {
		case c == '?' && style == genrt.DialectQuestion:
			seen = append(seen, k)
		case c == '$' && style == genrt.DialectDollar && k+1 < len(text) && text[k+1] >= '0' && text[k+1] <= '9' && (k == 0 || !isPGIdentCont(text[k-1])):
			seen = append(seen, k)
		}
		k++
	}
	if !slices.Equal(seen, wrote) {
		return fmt.Errorf("the server would read %d parameters where sqlgen wrote %d", len(seen), len(wrote))
	}
	if lx.fam == lexMySQL {
		// The MySQL flavor writes each value as a literal ('...', -1, X'..', _binary 0x...) in place of the
		// '?': a quote, a backslash or an @ right before it, or a quote right after it, would join the two.
		for _, k := range wrote {
			if k > 0 && strings.IndexByte("'\"`\\@", text[k-1]) >= 0 || k+1 < len(text) && strings.IndexByte("'\"`", text[k+1]) >= 0 {
				return fmt.Errorf("a parameter is written right next to a quote, a backslash or an @ (%s), which would join the value inlined there with the text around it", excerpt(text, max(k-8, 0)))
			}
		}
	}
	return nil
}
