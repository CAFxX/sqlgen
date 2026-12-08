package gen

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"unicode"
)

func parseGenerated(t *testing.T, name string, src []byte) *ast.File {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), name, src, 0)
	if err != nil {
		t.Fatalf("%s: generated code does not parse: %v", name, err)
	}
	return f
}

func isLowerInitial(s string) bool {
	for _, r := range s {
		return unicode.IsLower(r) || r == '_'
	}
	return false
}

// TestReservedNamesCoverGeneratedLocals fails when generated function bodies declare a local identifier
// that reservedParamNames does not know about: a SQL parameter of that name would shadow or redeclare it.
func TestReservedNamesCoverGeneratedLocals(t *testing.T) {
	t.Parallel()
	configs, err := filepath.Glob("../../examples/*/sqlgen.yaml")
	if err != nil || len(configs) == 0 {
		t.Fatalf("no example configs found: %v", err)
	}
	configs = append(configs, "../../internal/integration/pgq/sqlgen.yaml",
		"../../internal/integration/myq/sqlgen.yaml")
	missing := map[string][]string{}
	for _, cfgPath := range configs {
		data, err := os.ReadFile(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		src, err := GenerateFromYAML(data)
		if err != nil {
			t.Fatalf("%s: %v", cfgPath, err)
		}
		f := parseGenerated(t, cfgPath, src)
		add := func(id *ast.Ident) {
			// toGoParamName never keeps an underscore, so no parameter can take a name that has one.
			if id == nil || !isLowerInitial(id.Name) || reservedParamNames[id.Name] || strings.Contains(id.Name, "_") {
				return
			}
			missing[id.Name] = append(missing[id.Name], cfgPath)
		}
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			ast.Inspect(fd.Body, func(n ast.Node) bool {
				switch n := n.(type) {
				case *ast.AssignStmt:
					if n.Tok == token.DEFINE {
						for _, l := range n.Lhs {
							if id, ok := l.(*ast.Ident); ok {
								add(id)
							}
						}
					}
				case *ast.ValueSpec:
					for _, id := range n.Names {
						add(id)
					}
				case *ast.RangeStmt:
					if n.Tok == token.DEFINE {
						if id, ok := n.Key.(*ast.Ident); ok {
							add(id)
						}
						if id, ok := n.Value.(*ast.Ident); ok {
							add(id)
						}
					}
				case *ast.FuncLit:
					for _, fl := range n.Type.Params.List {
						for _, id := range fl.Names {
							add(id)
						}
					}
				}
				return true
			})
		}
	}
	if len(missing) > 0 {
		var names []string
		for n := range missing {
			names = append(names, n)
		}
		sort.Strings(names)
		t.Errorf("generated locals missing from reservedParamNames: %s (first seen in %s)",
			strings.Join(names, " "), missing[names[0]][0])
	}
}

// TestReservedNamesCoverGeneratedDeclarations fails when the generated file declares an exported
// package-level name or a method on *Queries / *Pipeline that is not in the reserved lists, so a
// statement, result_type or tuple struct could silently collide with it.
func TestReservedNamesCoverGeneratedDeclarations(t *testing.T) {
	t.Parallel()
	src, err := GenerateFromYAML([]byte(`package: zz
dialect: postgres
statements:
  - name: Zzz
    kind: exec
    sql: DELETE FROM t
`))
	if err != nil {
		t.Fatal(err)
	}
	f := parseGenerated(t, "zz", src)
	var types, methods []string
	for _, d := range f.Decls {
		switch d := d.(type) {
		case *ast.FuncDecl:
			if d.Recv != nil {
				methods = append(methods, d.Name.Name)
			} else {
				types = append(types, d.Name.Name)
			}
		case *ast.GenDecl:
			for _, s := range d.Specs {
				switch s := s.(type) {
				case *ast.TypeSpec:
					types = append(types, s.Name.Name)
				case *ast.ValueSpec:
					for _, id := range s.Names {
						types = append(types, id.Name)
					}
				}
			}
		}
	}
	var missing []string
	for _, n := range types {
		if n == "sqlDialect" || !ast.IsExported(n) || strings.Contains(n, "Zzz") || reservedTypeNames[n] {
			continue
		}
		missing = append(missing, "type/package-level "+n)
	}
	for _, n := range methods {
		if !ast.IsExported(n) || strings.Contains(n, "Zzz") || reservedStatementNames[n] {
			continue
		}
		missing = append(missing, "method "+n)
	}
	if len(missing) > 0 {
		t.Errorf("generated declarations missing from reserved name lists: %s", strings.Join(missing, ", "))
	}

	// The generated Pipeline holds the genrt pipeline in an unexported field: no genrt method is
	// promoted onto it (a statement name could collide with one, and users would reach queue plumbing).
	if !strings.Contains(string(src), "type Pipeline struct {\n\tp *genrt.Pipeline\n") {
		t.Error("the generated Pipeline must hold *genrt.Pipeline in the unexported field p, not embed it")
	}
}

// Every name the generated file declares at package level, but for its row and tuple structs, is refused as the
// spelling of a type of the configuration. The names are read from real output, so a new kind of declaration
// cannot be forgotten.
func TestEveryGeneratedDeclarationIsRefusedAsADeclaredType(t *testing.T) {
	t.Parallel()
	const config = `package: zz
dialect: postgres
statements:
  - name: List
    kind: many
    args: struct
    result_type: Account
    sql: |
      SELECT id:int64, role:string FROM u WHERE (id, role) IN (:keys:[]Key(ID:int64 ASC, Role:string))
      AND id <> :skip:Arg[int64] AND :after:sqlgen.Seek {?ByRole: AND role = :role:Arg[string]}
      ORDER BY :sort:sqlgen.Order(role, id)
    conds:
      - name: Positive
        sql: id > :min:int64
  - name: Get
    kind: one
    sql: SELECT id:int64, role:string FROM u WHERE id = :id:int64
`
	src, err := GenerateFromYAML([]byte(config))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for name := range parseGenerated(t, "zz", src).Scope.Objects {
		if ast.IsExported(name) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	// One of each kind, so that the loop below cannot pass by covering less than it claims.
	for _, want := range []string{"Account", "ByRole", "ByRoleArg", "GetRow", "Key", "ListCols", "ListColsAll",
		"ListConds", "ListOption", "ListOrder", "ListOrderByRole", "ListParams", "ListPipelineOption",
		"ListPipelineParams", "ListQuery", "ListSeek", "ListSeekKey", "ListWhere", "Queries", "WrapPipeline"} {
		if !slices.Contains(names, want) {
			t.Fatalf("the configuration no longer generates %s: %v", want, names)
		}
	}
	for _, name := range names {
		user := "  - name: User\n    kind: exec\n    sql: DELETE FROM t WHERE a = :a:" + name + "\n"
		_, err := GenerateFromYAML([]byte(config + user))
		want := `parameter "a" has type "` + name + `", and ` + name + ` is also the name of `
		if name == "Account" || name == "GetRow" || name == "Key" { // the row and tuple structs
			if err != nil {
				t.Errorf("%s: %v", name, err)
			}
		} else if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want one containing %q", name, err, want)
		}
	}
}
