package gen

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"
)

// Every error about a configuration has one form, "<where>: <message>", where <where> is "<file>:<line>" for a
// configuration read from a file and "sqlgen: line <line>" for one given as bytes (a Config built in Go has
// no lines: "sqlgen: <message>"). The line is the one of the offending key, else of the statement's name:.
// The message about a statement starts with "statement <name>".

// configSource is where a parsed Config came from.
type configSource struct {
	file string     // "" for bytes
	root *yaml.Node // the top-level mapping; nil when the document could not be read
	// names are the statement names as parsed, in the order of the document.
	names []string
}

// configError is a located error about a configuration.
type configError struct {
	file string
	line int
	err  error
}

func (e *configError) Error() string {
	msg := strings.TrimPrefix(e.err.Error(), "sqlgen: ")
	switch {
	case e.file != "" && e.line > 0:
		return fmt.Sprintf("%s:%d: %s", e.file, e.line, msg)
	case e.file != "":
		return e.file + ": " + msg
	case e.line > 0:
		return fmt.Sprintf("sqlgen: line %d: %s", e.line, msg)
	}
	return "sqlgen: " + msg
}

func (e *configError) Unwrap() error { return e.err }

// pathError marks the key of the configuration an error is about: map keys (string) and list indexes (int).
type pathError struct {
	path []any
	err  error
}

func (e *pathError) Error() string { return e.err.Error() }
func (e *pathError) Unwrap() error { return e.err }

// at marks err (nil stays nil) as being about the key at path.
func at(err error, path ...any) error {
	if err == nil {
		return nil
	}
	return &pathError{path, err}
}

// inStatement marks err as being about statement i; a path it already carries is relative to the statement.
func inStatement(i int, err error) error {
	if err == nil {
		return nil
	}
	path := []any{"statements", i}
	if pe := (*pathError)(nil); errors.As(err, &pe) {
		path = append(path, pe.path...)
	}
	return &pathError{path, err}
}

// locate turns an error of Generate into its final form.
func (s *configSource) locate(cfg Config, err error) error {
	var pe *pathError
	var path []any
	if errors.As(err, &pe) {
		path = pe.path
	}
	i, name := -1, "" // the statement the error is about
	if len(path) >= 2 && path[0] == "statements" {
		i, _ = path[1].(int)
		name = cfg.Statements[i].Name
		if msg := strings.TrimPrefix(err.Error(), "sqlgen: "); !strings.HasPrefix(msg, "statement") {
			err = fmt.Errorf("statement %s: %s", name, msg)
		}
	}
	e := &configError{err: err}
	if s == nil {
		return e
	}
	e.file = s.file
	if i >= 0 {
		// The caller may have reordered or edited the statements of a parsed Config: find this one by name.
		j := s.statementIndex(i, name)
		if j < 0 {
			return e
		}
		path = slices.Clone(path)
		path[1] = j
	}
	e.line = s.line(path...)
	return e
}

// resolve follows aliases.
func resolve(n *yaml.Node) *yaml.Node {
	for n != nil && n.Kind == yaml.AliasNode {
		n = n.Alias
	}
	return n
}

// lookup returns the key and value of name in the mapping n, merge keys (<<) included.
func lookup(n *yaml.Node, name string) (key, value *yaml.Node) {
	return lookupDepth(n, name, 0)
}

func lookupDepth(n *yaml.Node, name string, depth int) (key, value *yaml.Node) {
	n = resolve(n)
	if n == nil || n.Kind != yaml.MappingNode || depth > 16 {
		return nil, nil
	}
	var merged []*yaml.Node
	for i := 0; i+1 < len(n.Content); i += 2 {
		switch k := resolve(n.Content[i]); {
		case k.Value == name:
			return n.Content[i], n.Content[i+1]
		case k.Value == "<<":
			if v := resolve(n.Content[i+1]); v.Kind == yaml.SequenceNode {
				merged = append(merged, v.Content...)
			} else {
				merged = append(merged, v)
			}
		}
	}
	for _, m := range merged {
		if k, v := lookupDepth(m, name, depth+1); k != nil {
			return k, v
		}
	}
	return nil, nil
}

// items returns the list at the key name of the top-level mapping.
func (s *configSource) items(name string) []*yaml.Node {
	_, v := lookup(s.root, name)
	if v = resolve(v); v == nil || v.Kind != yaml.SequenceNode {
		return nil
	}
	return v.Content
}

// statementIndex returns the index in the document of the statement called name, preferring i; -1 when
// there is none.
func (s *configSource) statementIndex(i int, name string) int {
	if i < len(s.names) && s.names[i] == name {
		return i
	}
	return slices.Index(s.names, name)
}

// line returns the line of the key at path, or of the deepest part of path that exists (a statement or a list
// item is on the line of its name:). 0 when there is no document.
func (s *configSource) line(path ...any) int {
	n := s.root
	if n == nil {
		return 0
	}
	line := n.Line
	for _, p := range path {
		switch p := p.(type) {
		case string:
			k, v := lookup(n, p)
			if k == nil {
				return line
			}
			line, n = k.Line, v
		case int:
			l := resolve(n)
			if l == nil || l.Kind != yaml.SequenceNode || p >= len(l.Content) {
				return line
			}
			n = l.Content[p]
			line = n.Line
			if k, _ := lookup(n, "name"); k != nil {
				line = k.Line
			}
		}
	}
	return line
}

// yamlNames describes, for error messages, the types of the configuration the YAML decoder names.
var yamlNames = map[string]string{
	"bool":                "true or false",
	"string":              "a string",
	"[]string":            "a list of strings",
	"gen.QueryKind":       "a string",
	"gen.Config":          "a mapping of the configuration's keys",
	"[]gen.StatementSpec": "a list of statements",
	"gen.StatementSpec":   "a statement (a mapping)",
	"[]gen.CondSpec":      "a list of conditions",
	"gen.CondSpec":        "a condition (a mapping)",
}

// yamlMappings are the types of the configuration that are mappings, with what they are called.
var yamlMappings = map[string]struct {
	what string
	typ  reflect.Type
}{
	"gen.Config":        {"at the top level", reflect.TypeFor[Config]()},
	"gen.StatementSpec": {"in a statement", reflect.TypeFor[StatementSpec]()},
	"gen.CondSpec":      {"in a condition", reflect.TypeFor[CondSpec]()},
}

var (
	yamlLineRE      = regexp.MustCompile(`^(?:yaml: )?line (\d+): (.*)$`)
	yamlUnknownRE   = regexp.MustCompile(`^field (.*) not found in type (\S+)$`)
	yamlTypeRE      = regexp.MustCompile("(?s)^cannot unmarshal !!(\\w+)(?: `(.*)`)? into (\\S+)$")
	yamlDuplicateRE = regexp.MustCompile(`^mapping key (".*") already defined at line (\d+)$`)
	yamlAnchorRE    = regexp.MustCompile(`unknown anchor '(.*)' referenced`)
	goQualifier     = regexp.MustCompile(`\bgen\.`) // this package, qualifying a Go type name
)

// yamlParserProblems are the messages of yaml.v3's parser (as opposed to its scanner), whose line numbers
// count from 0.
var yamlParserProblems = []string{
	"did not find expected <stream-start>", "did not find expected <document start>", "found undefined tag handle",
	"did not find expected node content", "did not find expected '-' indicator", "did not find expected key",
	"did not find expected ',' or ']'", "did not find expected ',' or '}'", "found duplicate %YAML directive",
	"found incompatible YAML document", "found duplicate %TAG directive",
}

// yamlError rewrites an error of the YAML decoder: one located error per problem, without Go type names.
func (s *configSource) yamlError(data []byte, err error) error {
	var te *yaml.TypeError
	if !errors.As(err, &te) {
		line, msg := 0, strings.TrimPrefix(err.Error(), "yaml: ")
		if m := yamlLineRE.FindStringSubmatch(err.Error()); m != nil {
			line, _ = strconv.Atoi(m[1])
			msg = m[2]
		}
		switch m := yamlAnchorRE.FindStringSubmatch(msg); {
		case slices.Contains(yamlParserProblems, msg):
			line = min(line+1, lineOf(data, len(bytes.TrimRight(data, " \t\r\n"))))
		case m != nil:
			line = lineOf(data, bytes.Index(data, []byte("*"+m[1])))
		case line == 0:
			line = lineOf(data, firstBadByte(data))
		}
		return &configError{s.file, max(line, 1), fmt.Errorf("invalid YAML: %s", msg)}
	}
	var out []error
	for _, problem := range te.Errors {
		line, msg := 0, problem
		if m := yamlLineRE.FindStringSubmatch(problem); m != nil {
			line, _ = strconv.Atoi(m[1])
			msg = m[2]
		}
		out = append(out, &configError{s.file, line, errors.New(s.inContext(line, s.yamlProblem(line, msg)))})
	}
	return errors.Join(out...)
}

// yamlProblem rewrites one problem of a yaml.TypeError.
func (s *configSource) yamlProblem(line int, msg string) string {
	if m := yamlUnknownRE.FindStringSubmatch(msg); m != nil {
		mapping := yamlMappings[m[2]]
		out := fmt.Sprintf("unknown key %q %s", m[1], mapping.what)
		if repl, ok := removedYAMLKeys[m[1]]; ok {
			return out + fmt.Sprintf(" (%s was removed: use %s)", m[1], repl)
		}
		if best := closest(m[1], yamlKeys(mapping.typ)); best != "" {
			out += fmt.Sprintf(" (did you mean %q?)", best)
		}
		return out
	}
	if m := yamlTypeRE.FindStringSubmatch(msg); m != nil {
		found := map[string]string{"map": "a mapping", "seq": "a list", "str": "the string", "int": "the number", "float": "the number", "bool": "the value", "timestamp": "the time"}[m[1]]
		if found == "" {
			found = "a " + m[1]
		}
		if strings.HasPrefix(found, "the ") {
			found += " " + strconv.Quote(m[2])
		}
		out := fmt.Sprintf("found %s where %s is expected", found, yamlNames[m[3]])
		if _, mapping := yamlMappings[m[3]]; !mapping { // a mapping is only ever a list item (or the document)
			if key := s.keyOfValueAt(line, "!!"+m[1], strings.TrimSuffix(m[2], "...")); key != "" {
				out = key + ": " + out
			}
		}
		return out
	}
	if m := yamlDuplicateRE.FindStringSubmatch(msg); m != nil {
		return fmt.Sprintf("duplicate key %s (first defined at line %s)", m[1], m[2])
	}
	return goQualifier.ReplaceAllString(msg, "")
}

// inContext prefixes msg with the statement that holds line.
func (s *configSource) inContext(line int, msg string) string {
	name := ""
	next, _ := lookup(s.root, "statements")
	if next == nil || line <= next.Line {
		return msg
	}
	for _, item := range s.items("statements") {
		if item.Line > line {
			break
		}
		name = ""
		if _, v := lookup(item, "name"); v != nil && resolve(v).Kind == yaml.ScalarNode {
			name = resolve(v).Value
		}
	}
	// a top-level key after the list is outside every statement
	for i := 0; i+1 < len(s.root.Content); i += 2 {
		if k := s.root.Content[i]; k.Line > next.Line && k.Line <= line {
			return msg
		}
	}
	if name == "" {
		return msg
	}
	return "statement " + name + ": " + msg
}

// keyOfValueAt returns the outermost key whose value starts on line, has the tag and, for a scalar, starts
// with value.
func (s *configSource) keyOfValueAt(line int, tag, value string) string {
	found := ""
	var walk func(n *yaml.Node)
	walk = func(n *yaml.Node) {
		if n.Kind == yaml.MappingNode {
			for i := 0; i+1 < len(n.Content); i += 2 {
				v := n.Content[i+1]
				if found == "" && v.Line == line && v.ShortTag() == tag && (v.Kind != yaml.ScalarNode || strings.HasPrefix(v.Value, value)) {
					found = n.Content[i].Value
				}
			}
		}
		for _, c := range n.Content {
			walk(c)
		}
	}
	if s.root != nil {
		walk(s.root)
	}
	return found
}

// yamlKeys lists the keys of a mapping of the configuration.
func yamlKeys(t reflect.Type) []string {
	var out []string
	for i := range t.NumField() {
		if tag := t.Field(i).Tag.Get("yaml"); tag != "" {
			out = append(out, tag)
		}
	}
	return out
}

// closest returns the candidate within two edits of s (and closer to it than rewriting it), or "".
func closest(s string, candidates []string) string {
	best, dist := "", min(3, len(s))
	for _, c := range candidates {
		if d := levenshtein(strings.ToLower(s), c); d < dist {
			best, dist = c, d
		}
	}
	return best
}

// lineOf returns the line of data[i], 1 when i is negative.
func lineOf(data []byte, i int) int {
	return bytes.Count(data[:max(i, 0)], []byte("\n")) + 1
}

// firstBadByte returns the offset of the first control character or invalid UTF-8 of data, or -1.
func firstBadByte(data []byte) int {
	for i := 0; i < len(data); {
		r, n := utf8.DecodeRune(data[i:])
		if r == utf8.RuneError && n == 1 || r < ' ' && r != '\n' && r != '\r' && r != '\t' {
			return i
		}
		i += n
	}
	return -1
}

// parseConfig is ParseYAML for the file called file ("" for bytes).
func parseConfig(file string, data []byte) (Config, error) {
	src := &configSource{file: file}
	fail := func(line int, format string, args ...any) (Config, error) {
		return Config{}, &configError{file, line, fmt.Errorf(format, args...)}
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return fail(1, "empty YAML configuration")
	}
	var doc yaml.Node
	if yaml.Unmarshal(data, &doc) == nil && len(doc.Content) > 0 {
		src.root = doc.Content[0]
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		if errors.Is(err, io.EOF) {
			return fail(1, "empty YAML configuration")
		}
		return Config{}, src.yamlError(data, err)
	}
	var trailing yaml.Node
	if err := dec.Decode(&trailing); err != io.EOF {
		if err == nil {
			return fail(max(trailing.Line, 1), "trailing YAML document is not allowed")
		}
		return Config{}, src.yamlError(data, err)
	}
	if line, err := checkSQLScalars(data); err != nil {
		return Config{}, &configError{file, line, errors.New(src.inContext(line, err.Error()))}
	}
	for _, st := range cfg.Statements {
		src.names = append(src.names, st.Name)
	}
	cfg.src = src
	return cfg, nil
}
