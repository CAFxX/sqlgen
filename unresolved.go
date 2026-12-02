package sqlgen

import (
	"fmt"
	"strings"
)

// checkNoUnresolvedParams fails when the SQL the statement will be generated with still holds text that reads as a
// :name placeholder: sqlgen replaces every placeholder it understands, so one that is left would reach the server
// as ":name" (a syntax error at run time, after generation said nothing). Literals, quoted identifiers,
// dollar-quoted strings, comments, "::" casts, ":=" and, on SQLite, [bracket-quoted] identifiers are not placeholders
// (a ":" that follows an identifier character, as in "arr[lo:hi]" or a "name:type" annotation, is not either: the
// statement scanner's own rule).
func checkNoUnresolvedParams(stmt string, root *parsedBlock, family string) error {
	var walk func(blk *parsedBlock) error
	check := func(seg string) error {
		if name, ok := leftoverParam(seg, family == "sqlite"); ok {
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
func leftoverParam(seg string, bracketQuotes bool) (string, bool) {
	depth := 0 // [ ] nesting where brackets are not a quote: "x[f(i):j]" is a slice, not a parameter
	for i := 0; i < len(seg); {
		switch c := seg[i]; {
		case c == '\'' || c == '"' || c == '`':
			j := i + 1
			for ; j < len(seg); j++ {
				if seg[j] == c {
					if j+1 < len(seg) && seg[j+1] == c {
						j++
						continue
					}
					break
				}
			}
			i = j + 1
		case c == '$':
			if tag, ok := matchDollarQuoteTag(seg, i); ok {
				if k := strings.Index(seg[i+len(tag):], tag); k >= 0 {
					i += len(tag) + k + len(tag)
				} else {
					i = len(seg)
				}
			} else {
				i++
			}
		case c == '-' && strings.HasPrefix(seg[i:], "--"):
			if k := strings.IndexByte(seg[i:], '\n'); k >= 0 {
				i += k
			} else {
				i = len(seg)
			}
		case c == '/' && strings.HasPrefix(seg[i:], "/*"):
			if k := strings.Index(seg[i+2:], "*/"); k >= 0 {
				i += 2 + k + 2
			} else {
				i = len(seg)
			}
		case c == '[' && bracketQuotes:
			if k := strings.IndexByte(seg[i+1:], ']'); k >= 0 {
				i += k + 2
			} else {
				i = len(seg)
			}
		case c == '[' && !bracketQuotes:
			depth++
			i++
		case c == ']' && !bracketQuotes:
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
