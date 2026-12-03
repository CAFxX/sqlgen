package sqlgen

import (
	"fmt"
	"strings"

	"go.yaml.in/yaml/v3"
)

// checkSQLScalars refuses every sql: value (of a statement, of a condition, wherever an anchor or a merge key
// puts it) whose YAML form can silently lose or move text, as YAML reads it before sqlgen does:
//
//   - a plain scalar followed by a comment: " #" starts a YAML comment, so "sql: DELETE ... WHERE a = 1 #AND
//     b = 2" is "DELETE ... WHERE a = 1";
//   - a scalar that YAML folds (a folded block scalar ">", or a plain or quoted scalar over several lines):
//     the line breaks become spaces, so a "--" comment of the SQL swallows the lines after it.
//
// A literal block scalar (sql: |) keeps the text as written; a plain or quoted scalar on one line has nothing
// to fold.
// The line returned with an error is the one of the value.
func checkSQLScalars(data []byte) (int, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return 0, nil // the strict decoder reports it
	}
	line := 0
	lines := strings.Split(string(data), "\n")
	var walk func(n *yaml.Node) error
	walk = func(n *yaml.Node) error {
		if n == nil {
			return nil
		}
		if n.Kind == yaml.MappingNode {
			for i := 0; i+1 < len(n.Content); i += 2 {
				k := n.Content[i]
				for k.Kind == yaml.AliasNode && k.Alias != nil { // an alias used as the key
					k = k.Alias
				}
				if k.Kind == yaml.ScalarNode && k.Value == "sql" {
					if err := checkSQLScalar(n, n.Content[i], n.Content[i+1], lines); err != nil {
						line = resolve(n.Content[i+1]).Line
						return err
					}
				}
			}
		}
		for _, c := range n.Content {
			if err := walk(c); err != nil {
				return err
			}
		}
		return nil
	}
	err := walk(&doc)
	return line, err
}

// checkSQLScalar checks the sql: value v of the key k of the mapping m (see checkSQLScalars).
func checkSQLScalar(m, k, v *yaml.Node, lines []string) error {
	for v.Kind == yaml.AliasNode && v.Alias != nil {
		v = v.Alias
	}
	if v.Kind != yaml.ScalarNode || v.Value == "" {
		return nil // not text, or none: the strict decoder or the statement compiler reports it
	}
	where := "the sql: value"
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == "name" && m.Content[i+1].Kind == yaml.ScalarNode {
			where = fmt.Sprintf("%s (of %q)", where, m.Content[i+1].Value)
		}
	}
	const fix = "write it as a literal block scalar (sql: | and the SQL on the lines below, indented), which YAML keeps exactly as written"
	var line string
	if v.Line >= 1 && v.Line <= len(lines) {
		line = strings.TrimRight(lines[v.Line-1], "\r")
	}
	rest := ""
	if at := runeOffset(line, v.Column-1); at >= 0 {
		rest = line[at:] // yaml.v3 counts columns in characters
	}
	for rest != "" && (rest[0] == '&' || rest[0] == '!') { // an anchor or a tag before the value
		if k := strings.IndexAny(rest, " \t"); k >= 0 {
			rest = strings.TrimLeft(rest[k:], " \t")
		} else {
			rest = ""
		}
	}
	switch {
	case v.Style&yaml.LiteralStyle != 0:
		return nil
	case v.Style&yaml.FoldedStyle != 0:
		return fmt.Errorf("%s is a folded block scalar (>), which joins its lines with spaces: a -- comment of the SQL would swallow the lines after it; %s", where, fix)
	case v.Style&yaml.SingleQuotedStyle != 0:
		if quotedEnd(rest, '\'') < 0 {
			return fmt.Errorf("%s is a quoted scalar over several lines, which YAML joins with spaces: a -- comment of the SQL would swallow the lines after it; %s", where, fix)
		}
		return nil
	case v.Style&yaml.DoubleQuotedStyle != 0:
		if quotedEnd(rest, '"') < 0 {
			return fmt.Errorf("%s is a quoted scalar over several lines, which YAML joins with spaces: a -- comment of the SQL would swallow the lines after it; %s", where, fix)
		}
		return nil
	}
	// a plain scalar: on one line, and nothing after it but the end of a flow collection
	if !strings.HasPrefix(rest, v.Value) {
		return fmt.Errorf("%s is a plain scalar over several lines, which YAML joins with spaces: a -- comment of the SQL would swallow the lines after it; %s", where, fix)
	}
	after := strings.TrimLeft(rest[len(v.Value):], " \t")
	if after != "" && !strings.ContainsRune(",]}", rune(after[0])) {
		return fmt.Errorf("%s is followed by %q: in a plain scalar, \" #\" starts a YAML comment, which silently drops the rest of the SQL; %s (or quote it)", where, excerptText(after), fix)
	}
	if after == "" {
		// The value ends its line in block context: a line below it indented deeper than its key would be a
		// continuation of it (and is refused above as a scalar over several lines) unless it is a comment,
		// which YAML drops. Every such line, up to the next one that is not blank or a comment, is refused.
		indent := len(line) - len(strings.TrimLeft(line, " \t")) // the value's own key is elsewhere (an alias)
		if k.Line == v.Line {
			indent = runeOffset(line, k.Column-1)
		}
		for _, l := range lines[v.Line:] {
			l = strings.TrimRight(l, "\r")
			t := strings.TrimLeft(l, " \t")
			if t == "" {
				continue
			}
			if t[0] != '#' {
				break
			}
			if len(l)-len(t) > indent {
				return fmt.Errorf("%s is followed by the more indented line %q, which YAML reads as a comment and drops rather than as more SQL; %s, or indent the comment no deeper than the sql: key", where, excerptText(t), fix)
			}
		}
	}
	return nil
}

// runeOffset returns the byte offset of the character at index col of line, or -1 past its end.
func runeOffset(line string, col int) int {
	if col < 0 {
		return -1
	}
	for at := range line {
		if col == 0 {
			return at
		}
		col--
	}
	if col == 0 {
		return len(line)
	}
	return -1
}

// quotedEnd returns the offset after the quote that closes the YAML quoted scalar s starts with ('...' with ”
// for a quote, "..." with backslash escapes), or -1 when it does not close on this line.
func quotedEnd(s string, q byte) int {
	if s == "" || s[0] != q {
		return -1
	}
	for j := 1; j < len(s); j++ {
		switch {
		case q == '"' && s[j] == '\\':
			j++
		case s[j] == q && q == '\'' && j+1 < len(s) && s[j+1] == q:
			j++
		case s[j] == q:
			return j + 1
		}
	}
	return -1
}

// excerptText is the start of s, for an error message.
func excerptText(s string) string {
	if len(s) > 32 {
		return s[:32] + "..."
	}
	return s
}
