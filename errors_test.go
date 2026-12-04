package sqlgen

import (
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

// TestConfigErrorsNameFileAndLine: every error about a configuration reads "<file>:<line>: <message>" (or
// "sqlgen: line <line>: <message>" for bytes), the line being the offending key's, else the statement's.
func TestConfigErrorsNameFileAndLine(t *testing.T) {
	t.Parallel()
	const head = "package: p\ndialect: sqlite\nstatements:\n" // lines 1-3
	const ok = "  - name: A\n    kind: exec\n    sql: DELETE FROM t\n"
	stmt := func(lines ...string) string { return head + strings.Join(lines, "\n") + "\n" }
	cases := []struct {
		name, yaml string
		want       []string // "<line>: <start of the message>", one per line of the error
	}{
		// the YAML itself
		{"empty", "  \n", []string{"1: empty YAML configuration"}},
		{"only comments", "# nothing\n", []string{"1: empty YAML configuration"}},
		{"unclosed flow", "package: p\ndialect: sqlite\nstatements: [a, b\nout: x\n", []string{"3: invalid YAML: "}},
		{"unclosed at the end", "a: [\n", []string{"1: invalid YAML: "}},
		{"stray item", "package: p\ndialect: sqlite\n- x\n", []string{"3: invalid YAML: did not find expected key"}},
		{"bad indentation", head + "  - name: A\n    kind: exec\n    sql: x\n  y: z\n", []string{"4: invalid YAML: did not find expected '-' indicator"}},
		{"mapping value", "package: p\n  dialect: x\n", []string{"2: invalid YAML: mapping values are not allowed"}},
		{"unknown anchor", "package: p\ndialect: *nope\n", []string{"2: invalid YAML: unknown anchor 'nope' referenced"}},
		{"control character", "package: p\n\x01\n", []string{"2: invalid YAML: control characters are not allowed"}},
		{"second document", head + ok + "---\npackage: q\n", []string{"7: trailing YAML document is not allowed"}},
		{"bad second document", head + ok + "---\na: b: c\n", []string{"8: invalid YAML: mapping values"}},
		// keys and their types: no Go type names
		{"unknown top key", "package: p\ndialect: sqlite\npakage: x\n" + "statements:\n" + ok, []string{`3: unknown key "pakage" at the top level (did you mean "package"?)`}},
		{"unknown statement key", stmt("  - name: A", "    kidn: exec", "    sql: DELETE FROM t"), []string{`5: statement A: unknown key "kidn" in a statement (did you mean "kind"?)`}},
		{"removed key", stmt("  - name: A", "    kind: exec", "    params_struct: true", "    sql: DELETE FROM t"), []string{`6: statement A: unknown key "params_struct" in a statement (params_struct was removed: use args: struct)`}},
		{"two unknown keys", stmt("  - name: A", "    kind: exec", "    zzzzzz: 1", "    sql: DELETE FROM t", "    conds:", "      - nam: C") + "extra: 1\n",
			[]string{`6: statement A: unknown key "zzzzzz" in a statement`, `9: statement A: unknown key "nam" in a condition (did you mean "name"?)`, `10: unknown key "extra" at the top level`}},
		{"bool", stmt("  - name: A", "    kind: exec", "    allow_unfiltered: yes please", "    sql: DELETE FROM t"), []string{`6: statement A: allow_unfiltered: found the string "yes please" where true or false is expected`}},
		{"list of statements", "package: p\ndialect: sqlite\nstatements: {a: 1}\n", []string{"3: statements: found a mapping where a list of statements is expected"}},
		{"statement", stmt("  - hello"), []string{`4: found the string "hello" where a statement (a mapping) is expected`}},
		{"list of strings", "package: p\nextra_imports: 7\n", []string{`2: extra_imports: found the number "7" where a list of strings is expected`}},
		{"conditions", stmt("  - name: A", "    conds: true"), []string{`5: statement A: conds: found the value "true" where a list of conditions is expected`}},
		{"condition", stmt("  - name: A", "    conds:", "      - [x]"), []string{"6: statement A: found a list where a condition (a mapping) is expected"}},
		{"string", stmt("  - name: A", "    kind: [x]"), []string{"5: statement A: kind: found a list where a string is expected"}},
		{"configuration", "hello\n", []string{`1: found the string "hello" where a mapping of the configuration's keys is expected`}},
		{"duplicate key", stmt("  - name: A", "    kind: exec", "    kind: one"), []string{`6: statement A: duplicate key "kind" (first defined at line 5)`}},
		{"sql on the next line", stmt("  - name: A", "    kind: exec", "    sql:", "      DELETE", "      FROM t"), []string{`6: statement A: the sql: value (of "A") is`}},
		{"folded sql", stmt("  - name: A", "    kind: exec", "    sql: >", "      DELETE FROM t"), []string{`6: statement A: the sql: value (of "A") is a folded block scalar`}},
		// the configuration
		{"package", "package: a b\ndialect: sqlite\nstatements:\n" + ok, []string{`1: invalid package name "a b"`}},
		{"dialect", "package: p\ndialect: oracle\nstatements:\n" + ok, []string{`2: unsupported dialect "oracle"`}},
		{"no dialect", "package: p\nstatements:\n" + ok, []string{"1: dialect is required"}},
		{"no statements", "package: p\ndialect: sqlite\nstatements: []\n", []string{"3: configuration must contain at least one statement"}},
		// statements: the offending key, else name:
		{"duplicate name", head + ok + ok, []string{`7: statement A: duplicate statement name "A"`}},
		{"name", stmt("  - kind: exec", "    name: a", "    sql: DELETE FROM t"), []string{`5: statement name "a" must be an exported Go identifier`}},
		{"null name", stmt("  - name: ~", "    kind: exec"), []string{`4: statement : invalid statement name ""`}},
		{"invalid name", stmt("  - name: a b", "    kind: exec", "    sql: DELETE FROM t"), []string{`4: statement a b: invalid statement name "a b"`}},
		{"kind", stmt("  - name: A", "    sql: DELETE FROM t", "    kind: nope"), []string{`6: statement A: invalid kind "nope"`}},
		{"no kind", stmt("  - name: A", "    sql: DELETE FROM t"), []string{`4: statement A: invalid kind ""`}},
		{"no sql", stmt("  - doc: x", "    name: A", "    kind: exec"), []string{"5: statement A: SQL is empty"}},
		{"result_type", stmt("  - name: A", "    kind: one", "    sql: SELECT a:int64 FROM t", "    result_type: int"), []string{`7: statement A: result_type "int" is a predeclared`}},
		{"args", stmt("  - name: A", "    kind: exec", "    args: nope", "    sql: DELETE FROM t"), []string{`6: statement A: unknown args value "nope"`}},
		{"sql", stmt("  - name: A", "    kind: exec", "    sql: |", "      DELETE FROM t", "      WHERE a = :a"), []string{"6: statement A: "}},
		{"type typo", stmt("  - name: A", "    kind: exec", "    sql: DELETE FROM t WHERE a = :a:in64"), []string{`6: statement A param "a": unknown Go predeclared type "in64" (did you mean "int64"?)`}},
		{"columns on exec", stmt("  - name: A", "    kind: exec", "    sql: SELECT a:int64 FROM t"), []string{`5: statement A: kind "exec" cannot declare output columns`}},
		{"no columns", stmt("  - name: A", "    kind: many", "    sql: SELECT 1"), []string{`6: statement A: kind "many" requires at least one output column`}},
		{"order column", stmt("  - name: A", "    kind: many", "    args: struct", "    sql: SELECT a:int64 FROM t ORDER BY :s:sqlgen.Order(b)"), []string{`7: statement A: sqlgen.Order column "b"`}},
		{"type import", stmt("  - name: A", "    kind: exec", "    sql: DELETE FROM t WHERE a = :a:uuid.UUID"), []string{`6: statement A: type "uuid.UUID" uses package "uuid"`}},
		{"cond type import", stmt("  - name: A", "    kind: one", "    sql: SELECT a:int64 FROM t", "    conds:", "      - name: C", "        sql: a = :b:uuid.UUID"), []string{`9: statement A: cond "C": type "uuid.UUID"`}},
		{"cond name", stmt("  - name: A", "    kind: one", "    sql: SELECT a:int64 FROM t", "    conds:", "      - sql: a > 1", "        name: c"), []string{`9: statement A: cond "c": the name must be an exported`}},
		{"cond sql", stmt("  - name: A", "    kind: one", "    sql: SELECT a:int64 FROM t", "    conds:", "      - name: C", "        sql: a > 1", "      - name: D", "        sql: a >"), []string{`11: statement A: cond "D": `}},
		{"cond doc", stmt("  - name: A", "    kind: one", "    sql: SELECT a:int64 FROM t", "    conds:", "      - name: C", "        doc: \"\\x01\"", "        sql: a > 1"), []string{`9: statement A: cond "C": the doc contains`}},
		{"conds on exec", stmt("  - name: A", "    kind: exec", "    sql: DELETE FROM t", "    conds:", "      - name: C", "        sql: a > 1"), []string{"7: statement A: conds: need kind"}},
		{"unneeded allow_unfiltered", stmt("  - name: A", "    kind: exec", "    sql: DELETE FROM t", "    allow_unfiltered: true"), []string{"7: statement A: allow_unfiltered: true is not needed"}},
		{"unfiltered write", stmt("  - name: A", "    kind: exec", "    sql: 'DELETE FROM t {?B: WHERE a = 1}'"), []string{"6: statement A: "}},
		{"scalar_functions", stmt("  - name: A", "    kind: exec", "    scalar_functions: [zz]", "    sql: DELETE FROM t"), []string{"6: statement A: scalar_functions has no effect"}},
		{"shared result_type", stmt("  - name: A", "    kind: one", "    result_type: R", "    sql: SELECT a:int64 FROM t", "  - name: B", "    kind: one", "    result_type: R", "    sql: SELECT a:string FROM t"), []string{`10: statement B: conflicting shared result_type "R"`}},
		{"tuple struct", stmt("  - name: A", "    kind: exec", "    sql: INSERT INTO t (a) VALUES :r:[]R(A:int64)", "  - name: B", "    kind: exec", "    sql: INSERT INTO t (a) VALUES :r:[]R(A:string)"), []string{`9: statement B: conflicting tuple struct "R"`}},
		{"block options", stmt("  - name: A", "    kind: exec", "    sql: 'DELETE FROM t WHERE x = 1 {?F: AND a = :a:int64}'", "  - name: B", "    kind: exec", "    sql: 'DELETE FROM t WHERE x = 1 {?F: AND a = :a:string}'"), []string{"9: statement B: optional block {?F: ...} has different parameters"}},
		{"generated name", stmt("  - name: A", "    kind: many", "    result_type: ACols", "    sql: SELECT a:int64, b:int64 FROM t"), []string{"6: statement A: "}},
		{"merged key", "package: p\ndialect: sqlite\nstatements:\n  - &base\n    name: A\n    kind: nope\n    sql: DELETE FROM t\n", []string{`6: statement A: invalid kind`}},
		{"merge", "package: p\ndialect: sqlite\nstatements:\n  - &base\n    name: A\n    kind: exec\n    args: nope\n    sql: DELETE FROM t\n  - <<: *base\n    name: B\n    args: auto\n    kind: bad\n", []string{`7: statement A: unknown args value`}},
		{"inherited key", "package: p\ndialect: sqlite\nstatements:\n  - &base\n    name: A\n    kind: exec\n    sql: DELETE FROM t\n  - <<: *base\n    name: B\n    kind: many\n", []string{`7: statement B: kind "many" requires`}},
	}
	dir := t.TempDir()
	for i, tc := range cases {
		path := filepath.Join(dir, strconv.Itoa(i)+".yaml")
		if err := os.WriteFile(path, []byte(tc.yaml), 0o644); err != nil {
			t.Fatal(err)
		}
		for _, form := range []struct {
			prefix string
			err    error
		}{
			{path + ":", GenerateFromYAMLFile(path, filepath.Join(dir, "out.go"))},
			{"sqlgen: line ", func() error { _, err := GenerateFromYAML([]byte(tc.yaml)); return err }()},
		} {
			if form.err == nil {
				t.Errorf("%s: no error", tc.name)
				continue
			}
			got := strings.Split(form.err.Error(), "\n")
			if len(got) != len(tc.want) {
				t.Errorf("%s: %d lines, want %d:\n%v", tc.name, len(got), len(tc.want), form.err)
				continue
			}
			for j, w := range tc.want {
				if !strings.HasPrefix(got[j], form.prefix+w) {
					t.Errorf("%s:\n got %s\nwant %s%s", tc.name, got[j], form.prefix, w)
				}
				if strings.Contains(got[j], "sqlgen.StatementSpec") || strings.Contains(got[j], "sqlgen.Config") || strings.Contains(got[j], "!!") {
					t.Errorf("%s: internal names in %s", tc.name, got[j])
				}
			}
		}
	}
}

// TestConfigErrorsWithoutLines: a Config built in Go has no lines; one parsed and then edited still finds its
// statements by name; the out: key is located too.
func TestConfigErrorsWithoutLines(t *testing.T) {
	t.Parallel()
	bad := StatementSpec{Name: "B", Kind: "nope", SQL: "DELETE FROM t"}
	good := StatementSpec{Name: "A", Kind: KindExec, SQL: "DELETE FROM t"}
	check := func(name string, err error, want string) {
		t.Helper()
		if err == nil || !strings.HasPrefix(err.Error(), want) {
			t.Errorf("%s: %v, want %q", name, err, want)
		}
	}
	_, err := Generate(Config{PackageName: "p", Dialect: "sqlite", Statements: []StatementSpec{bad}})
	check("built", err, "sqlgen: statement B: invalid kind")

	dir := t.TempDir()
	path := filepath.Join(dir, "c.yaml")
	if err := os.WriteFile(path, []byte("package: p\ndialect: sqlite\nout: x.go\nstatements:\n  - name: A\n    kind: exec\n    sql: DELETE FROM t\n  - name: B\n    kind: exec\n    sql: DELETE FROM t\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := ParseYAMLFile(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Statements = []StatementSpec{bad, good}
	_, err = Generate(cfg)
	check("reordered", err, path+":9: statement B: invalid kind")
	cfg.Statements = []StatementSpec{{Name: "New", Kind: "nope", SQL: "x"}}
	_, err = Generate(cfg)
	check("added", err, path+": statement New: invalid kind")

	if filepath.Separator == '/' { // elsewhere a backslash separates
		cfg.Out = `a\b.go`
		_, err = OutputPath(path, cfg, "")
		check("out", err, path+`:3: output path "a\\b.go" contains a backslash`)
		_, err = OutputPath(path, cfg, `c\d.go`)
		check("-out", err, `sqlgen: output path "c\\d.go"`)
	}

	if err := os.WriteFile(filepath.Join(dir, "x.go"), []byte("package p\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	check("overwrite", GenerateFromYAMLFile(path, ""), path+":3: refusing to overwrite")
	_, err = ParseYAMLFile(filepath.Join(dir, "none.yaml"))
	check("missing", err, "sqlgen: read ")
}

// TestYAMLNamesCoverTheConfiguration: the decoder's errors name every type of the configuration; each has a
// description, so none leaks.
func TestYAMLNamesCoverTheConfiguration(t *testing.T) {
	t.Parallel()
	var walk func(reflect.Type)
	walk = func(typ reflect.Type) {
		if _, ok := yamlNames[typ.String()]; !ok {
			t.Errorf("no description of %s in yamlNames", typ)
		}
		switch typ.Kind() {
		case reflect.Slice:
			walk(typ.Elem())
		case reflect.Struct:
			if _, ok := yamlMappings[typ.String()]; !ok {
				t.Errorf("%s is not in yamlMappings", typ)
			}
			for i := range typ.NumField() {
				if f := typ.Field(i); f.IsExported() {
					walk(f.Type)
				}
			}
		}
	}
	walk(reflect.TypeFor[Config]())
}
