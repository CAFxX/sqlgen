package sqlgen

import "fmt"

// checkNoUnresolvedParams fails when the SQL the statement will be generated with still holds text that reads as a
// :name placeholder: sqlgen replaces every placeholder it understands, so one that is left would reach the server
// as ":name" (a syntax error at run time, after generation said nothing). Literals, quoted identifiers,
// dollar-quoted strings, comments, "::" casts, ":=" and, on SQLite, [bracket-quoted] identifiers are not placeholders
// (a ":" that follows an identifier character, as in "arr[lo:hi]" or a "name:type" annotation, is not either: the
// statement scanner's own rule).
func checkNoUnresolvedParams(stmt string, root *parsedBlock, family string) error {
	var walk func(blk *parsedBlock) error
	check := func(seg string) error {
		if name, ok := leftoverParam(lexerFor(family), seg); ok {
			return fmt.Errorf("statement %s: unresolved parameter reference :%s is left in the SQL; a placeholder is written :name:type at its first use and :name after it, outside string literals, comments and quoted identifiers", stmt, name)
		}
		return nil
	}
	walk = func(blk *parsedBlock) error {
		for _, seg := range blk.Segments {
			if err := check(seg); err != nil {
				return err
			}
		}
		for _, sl := range blk.Slots {
			if sl.Inner != nil {
				if err := walk(sl.Inner); err != nil {
					return err
				}
			}
			if sl.Tuple != nil {
				for _, seg := range sl.Tuple.Segments {
					if err := check(seg); err != nil {
						return err
					}
				}
			}
		}
		return nil
	}
	return walk(root)
}

// leftoverParam returns the name of the first :name placeholder in seg, outside what SQL does not read as such.
func leftoverParam(lx sqlLexer, seg string) (string, bool) {
	depth := 0 // [ ] nesting where brackets are not a quote: "x[f(i):j]" is a slice, not a parameter
	for i := 0; i < len(seg); {
		if end, kind, _ := lx.token(seg, i); kind != tokNone {
			i = end
			continue
		}
		switch c := seg[i]; {
		case c == '[':
			depth++
			i++
		case c == ']':
			depth--
			i++
		case c == ':':
			if i+1 < len(seg) && seg[i+1] == ':' {
				i += 2 // a cast
				continue
			}
			if i+1 < len(seg) && isIdentStartByte(seg[i+1]) && (i == 0 || !isIdentContByte(seg[i-1])) && !(depth > 0 && i > 0 && isSliceBoundEnd(seg[i-1])) {
				j := i + 2
				for j < len(seg) && isIdentContByte(seg[j]) {
					j++
				}
				return seg[i+1 : j], true
			}
			i++
		default:
			i++
		}
	}
	return "", false
}

// isSliceBoundEnd reports whether b, right before a colon inside [...], ends the lower bound of an array slice
// (x[f(i):j], x[a[1]:j], x["lo":j]) rather than starting a parameter.
func isSliceBoundEnd(b byte) bool { return b == ')' || b == ']' || b == '"' }
