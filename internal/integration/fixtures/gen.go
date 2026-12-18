// Command fixtures renders the integration fixtures that differ only by engine from ONE template each:
// the sqlgen.yaml of every generated test package (pgq/myq/mdbq, fzpg/fzmy/fzsl) and the Go adapters that
// map those packages onto the engine-agnostic test APIs. The output is committed; `make gen` rewrites it and
// `make check` (go run ./fixtures -check) fails on drift.
//
// Run from the integration directory: go run ./fixtures [-check]
package main

import (
	"bytes"
	"embed"
	"flag"
	"fmt"
	"go/format"
	"os"
	"path/filepath"
	"strings"
	"text/template"
)

//go:embed *.tmpl
var templates embed.FS

// engine describes one generated test package. Flavor selects the engine-specific statements of main.yaml.tmpl
// (RETURNING and ::cast support differ); BumpReturning says whether the fuzz fixture has UPDATE ... RETURNING.
type engine struct {
	Pkg, Dialect, Flavor string
	BumpReturning        bool
	Domain               string // cross.yaml.tmpl: which of the cross-package packages (xcat, xord, xled)
}

// Title is Pkg with its first letter upper-cased (the suffix of the adapter helper names).
func (e engine) Title() string { return strings.ToUpper(e.Pkg[:1]) + e.Pkg[1:] }

// FlavorTitle is Flavor with its first letter upper-cased.
func (e engine) FlavorTitle() string { return strings.ToUpper(e.Flavor[:1]) + e.Flavor[1:] }

var (
	mainEngines = []engine{
		{Pkg: "pgq", Dialect: "postgres", Flavor: "pg"},
		{Pkg: "myq", Dialect: "mysql", Flavor: "mysql"},
		{Pkg: "mdbq", Dialect: "mariadb", Flavor: "mariadb"},
	}
	adapterEngines = mainEngines[:2] // mdbq is exercised through the myq adapter's statements only
	fuzzEngines    = []engine{
		{Pkg: "fzpg", Dialect: "postgres", BumpReturning: true},
		{Pkg: "fzmy", Dialect: "mariadb"},
		{Pkg: "fzsl", Dialect: "sqlite", BumpReturning: true},
	}
	// crossEngines are the dialects of the cross-package tests: three packages each (crossDomains).
	crossEngines = []engine{
		{Dialect: "postgres", Flavor: "pg"},
		{Dialect: "mysql", Flavor: "my"},
		{Dialect: "mariadb", Flavor: "md"},
		{Dialect: "sqlite", Flavor: "sl"},
	}
	crossDomains = []string{"xcat", "xord", "xled"}
	// keysetEngines: the keyset-over-a-join fixture, one package per SQL dialect (PostgreSQL covers CockroachDB and
	// YugabyteDB, MySQL covers TiDB).
	keysetEngines = []engine{
		{Pkg: "kspg", Dialect: "postgres", Flavor: "pg"},
		{Pkg: "ksmy", Dialect: "mysql", Flavor: "mysql"},
		{Pkg: "ksmd", Dialect: "mariadb", Flavor: "mariadb"},
		{Pkg: "kssl", Dialect: "sqlite", Flavor: "sqlite"},
	}
)

// ksStmt is one statement of keyset.yaml.tmpl as keyset_test.go.tmpl binds it: its sort columns, by the name they
// are listed under and by the Go field name the generated OrderBy<Field> constants use. Args are the fields of its
// Params struct other than After, Sort and Limit, as Go (`X: 2, `).
type ksStmt struct {
	Name, Label, Var, Args string
	Cols                   []ksCol
}

type ksCol struct{ Name, Field string }

func ksStatements() []ksStmt {
	return []ksStmt{
		{"KsAlias", "aliases of qualified columns", "alias", "", []ksCol{{"score", "Score"}, {"label", "Label"}, {"a_id", "AID"}, {"b_id", "BID"}}},
		{"KsExpr", "aliases of expressions and an alias that is a real column name", "expr", "", []ksCol{{"lbl", "Lbl"}, {"rnk", "Rnk"}, {"id", "ID"}}},
		{"KsShared", "bare names that both tables have", "shared", "", []ksCol{{"grp", "Grp"}, {"score", "Score"}, {"id", "ID"}}},
		{"KsQualified", "qualified names", "qualified", "", []ksCol{{"b.score", "Score"}, {"b.id", "ID"}}},
		{"KsParam", "a parameterized expression under a table column's name", "param", "X: 2, ", []ksCol{{"score", "Score"}, {"id", "ID"}}},
	}
}

type output struct {
	path, tmpl string
	e          engine
}

func outputs() []output {
	var out []output
	for _, e := range mainEngines {
		out = append(out, output{e.Pkg + "/sqlgen.yaml", "main.yaml.tmpl", e})
	}
	for _, e := range adapterEngines {
		out = append(out, output{"adapter_" + e.Pkg + "_test.go", "adapter_test.go.tmpl", e})
	}
	for _, e := range fuzzEngines {
		out = append(out,
			output{e.Pkg + "/sqlgen.yaml", "fuzz.yaml.tmpl", e},
			output{"fuzz_adapter_" + e.Pkg + "_test.go", "fuzz_adapter_test.go.tmpl", e},
			output{"fuzz_bump_" + e.Pkg + "_test.go", "fuzz_bump_test.go.tmpl", e})
	}
	for _, e := range crossEngines {
		for _, d := range crossDomains {
			pe := e
			pe.Domain, pe.Pkg = d, d+e.Flavor
			out = append(out, output{"xpkg/" + pe.Pkg + "/sqlgen.yaml", "cross.yaml.tmpl", pe})
		}
		out = append(out, output{"cross_" + e.Flavor + "_test.go", "cross_test.go.tmpl", e})
	}
	for _, e := range keysetEngines {
		out = append(out,
			output{e.Pkg + "/sqlgen.yaml", "keyset.yaml.tmpl", e},
			output{"keyset_" + e.Pkg + "_test.go", "keyset_test.go.tmpl", e})
	}
	return out
}

func render(o output) ([]byte, error) {
	t, err := template.New(o.tmpl).Delims("<%", "%>").Funcs(template.FuncMap{"ksStatements": ksStatements}).ParseFS(templates, o.tmpl)
	if err != nil {
		return nil, err
	}
	var b bytes.Buffer
	if strings.HasSuffix(o.path, ".go") {
		fmt.Fprintf(&b, "// Code generated by internal/integration/fixtures from %s; DO NOT EDIT.\n\n", o.tmpl)
	}
	if err := t.ExecuteTemplate(&b, o.tmpl, o.e); err != nil {
		return nil, err
	}
	if strings.HasSuffix(o.path, ".go") {
		return format.Source(b.Bytes())
	}
	return b.Bytes(), nil
}

func main() {
	check := flag.Bool("check", false, "fail if a committed output differs from its template instead of rewriting it")
	flag.Parse()
	failed := false
	for _, o := range outputs() {
		want, err := render(o)
		if err != nil {
			fmt.Fprintf(os.Stderr, "fixtures: %s: %v\n", o.path, err)
			os.Exit(1)
		}
		have, _ := os.ReadFile(o.path)
		if bytes.Equal(have, want) {
			continue
		}
		if *check {
			fmt.Fprintf(os.Stderr, "fixtures: %s is out of date with %s (run `make gen`)\n", o.path, o.tmpl)
			failed = true
			continue
		}
		if err := os.MkdirAll(filepath.Dir(o.path), 0o755); err != nil {
			fmt.Fprintln(os.Stderr, "fixtures:", err)
			os.Exit(1)
		}
		if err := os.WriteFile(o.path, want, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "fixtures:", err)
			os.Exit(1)
		}
	}
	if failed {
		os.Exit(1)
	}
}
