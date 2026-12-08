package gen_test

import (
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/internal/gen"
)

// Generated code imports sqlgen's own packages as sqlgen and genrt: a configuration may use either as its own
// package name or as a parameter (renamed), but cannot import a type package of that name. Nothing else is taken:
// runtime (the standard library's included) and rt are names like any other.
func TestNamesOfTheGeneratedImports(t *testing.T) {
	t.Parallel()
	const stmts = `dialect: postgres
extra_imports: ["runtime"]
statements:
  - name: Many
    kind: many
    args: positional
    sql: SELECT id:int64 FROM t WHERE a IN (:sqlgen:[]int64) AND b = :genrt:int64 AND c = :rt:int64
  - name: One
    kind: one
    args: positional
    sql: SELECT f:runtime.Frame, g:int64 FROM t WHERE a = :runtime:string AND b = :genrt:int64
`
	for _, pkg := range []string{"p", "sqlgen", "genrt"} {
		src, err := gen.GenerateFromYAML([]byte("package: " + pkg + "\n" + stmts))
		if err != nil {
			t.Fatalf("package %s: %v", pkg, err)
		}
		typeCheckGenerated(t, "generated_import_names_"+pkg, src)
		for _, want := range []string{
			"sqlgenParam []int64, genrtParam int64, rt int64", "runtimeParam string, genrtParam int64",
		} {
			if !strings.Contains(string(src), want) {
				t.Errorf("package %s: missing %q", pkg, want)
			}
		}
	}

	for _, tc := range []struct{ sql, want string }{
		{"SELECT a:sqlgen.ID FROM t", `type "sqlgen.ID": the package name "sqlgen" is taken`},
		{"SELECT a:int64 FROM t WHERE b = :b:genrt.ID", `type "genrt.ID": the package name "genrt" is taken`},
		{"SELECT a:int64 FROM t WHERE b IN (:b:[]sqlgen.ID)", `the package name "sqlgen" is taken`},
		{"INSERT INTO t (a) VALUES :rows:[]Row(A:*genrt.ID) RETURNING id:int64",
			`type "*genrt.ID": the package name "genrt" is taken`},
		{"SELECT a:int64 FROM t WHERE b = :b:Arg[sqlgen.ID]", "Arg[sqlgen.ID] is not a forwardable type"},
		{"SELECT a:int64 FROM t WHERE b IN (:sub:runtime.Query)", "the directives are spelled :name:sqlgen.Query"},
		{"SELECT a:runtime.Frame FROM t", `uses package "runtime" which is not imported`},
	} {
		_, err := genYAML("postgres", "  - name: S\n    kind: many\n    sql: "+tc.sql+"\n")
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %v, want one containing %q", tc.sql, err, tc.want)
		}
	}
}

// A parameter spelled like the package of a declared type is renamed, as the other parameter names the
// generated code needs for itself are: it would otherwise hide the package in the functions that take it.
func TestParameterNamedLikeATypePackageIsRenamed(t *testing.T) {
	t.Parallel()
	src, err := gen.GenerateFromYAML([]byte(`package: p
dialect: postgres
extra_imports: ["log/slog"]
statements:
  - name: Many
    kind: many
    args: positional
    sql: SELECT a:slog.Level, b:int64 FROM t WHERE a = :slog:slog.Level AND c = :slog_param:int64
  - name: One
    kind: one
    args: positional
    sql: SELECT a:slog.Level FROM t WHERE c = :slog:int64
`))
	if err != nil {
		t.Fatal(err)
	}
	typeCheckGenerated(t, "package_shadow", src)
	want := []string{"slogParamParam slog.Level, slogParam int64", "slogParam int64) (slog.Level, error)"}
	for _, want := range want {
		if !strings.Contains(string(src), want) {
			t.Errorf("missing %q", want)
		}
	}
}

// stmtYAML is one statement; extra holds further keys of it, each indented and terminated by a newline.
func stmtYAML(name, kind, sql string, extra ...string) string {
	return "  - name: " + name + "\n    kind: " + kind + "\n" + strings.Join(extra, "") +
		"    sql: |\n      " + sql + "\n"
}

func resultYAML(name string) string { return "    result_type: " + name + "\n" }

const condBelowYAML = "    conds:\n      - name: Below\n        sql: a < :max:Ord\n"

// A row or tuple struct is a type like any other: the configuration may name it wherever Go allows it.
func TestGeneratedStructsAsDeclaredTypes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, stmts string }{
		{
			"slice of the row struct of another statement",
			stmtYAML("GetUser", "one", "SELECT a:int64, b:int64 FROM u", resultYAML("User")) +
				stmtYAML("GetTeam", "one", "SELECT id:int64, members:[]User FROM t"),
		},
		{
			"pointer to the default row struct of another statement",
			stmtYAML("GetUser", "one", "SELECT a:int64, b:int64 FROM u") +
				stmtYAML("GetTeam", "one", "SELECT id:int64, owner:*GetUserRow FROM t"),
		},
		{
			"parameter of the row struct of another statement",
			stmtYAML("GetUser", "one", "SELECT a:int64, b:int64 FROM u", resultYAML("User")) +
				stmtYAML("Put", "exec", "UPDATE t SET owner = :u:User WHERE id = 1"),
		},
		{
			"pointer to itself",
			stmtYAML("GetNode", "many", "SELECT id:int64, parent:*Node, kids:[]Node FROM n", resultYAML("Node")),
		},
		{
			"condition parameter of the row struct of its statement",
			stmtYAML("Q", "many", "SELECT a:int64 FROM t", resultYAML("Ord"), condBelowYAML),
		},
		{
			// DRow is reached twice, through BRow and through CRow, without being on a cycle.
			"structs holding one another by value without a cycle",
			stmtYAML("A", "one", "SELECT b:BRow, c:CRow FROM t") +
				stmtYAML("B", "one", "SELECT d:DRow, x:int64 FROM t") +
				stmtYAML("C", "one", "SELECT d:DRow, x:int64 FROM t") +
				stmtYAML("D", "one", "SELECT k:Key, x:int64 FROM t") +
				stmtYAML("E", "exec", "INSERT INTO t(a, b) VALUES :rows:[]Key(A:int64, B:*ARow)"),
		},
		{
			// A single column without a result_type is returned as is: the statement declares no struct.
			"scalar result of a row struct",
			stmtYAML("A", "one", "SELECT x:BRow FROM t") + stmtYAML("B", "one", "SELECT a:int64, b:int64 FROM t"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			src, err := genYAML("postgres", tc.stmts)
			if err != nil {
				t.Fatal(err)
			}
			typeCheckGenerated(t, "struct_types", src)
		})
	}
}

// A configuration whose generated file would declare one name twice, resolve a type written in the
// configuration to a declaration of its own that cannot be meant (a function), or declare a struct that holds
// itself by value, is refused with an error that names both sides.
func TestGeneratorRejectsNameClashes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, stmts, want string }{
		{
			"column type is its own row struct (fuzz 4345b581)",
			stmtYAML("A", "many", "SELECT x:A FROM t", resultYAML("A")),
			`statement A: column "x" has type "A", so struct A holds itself by value (A -> A)`,
		},
		{
			"two row structs hold each other",
			stmtYAML("A", "one", "SELECT b:BRow, x:int64 FROM t") +
				stmtYAML("B", "one", "SELECT a:ARow, x:int64 FROM t"),
			`statement B: column "a" has type "ARow", so struct ARow holds itself by value (ARow -> BRow -> ARow)`,
		},
		{
			// The cycle does not go through the first struct of the search.
			"row and tuple structs hold each other",
			stmtYAML("A", "one", "SELECT b:BRow, x:int64 FROM t") +
				stmtYAML("B", "one", "SELECT k:Key, x:int64 FROM t") +
				stmtYAML("C", "exec", "INSERT INTO t(a) VALUES :rows:[]Key(A:BRow)"),
			`field "A" of tuple struct Key has type "BRow", so struct BRow holds itself by value (BRow -> Key -> BRow)`,
		},
		{
			"package of a type is a row struct",
			stmtYAML("Q", "many", "SELECT a:Ord.T FROM t", resultYAML("Ord")) + "extra_imports: [example.com/Ord]\n",
			`column "a" has type "Ord.T", and Ord is also the name of the row struct of statement Q`,
		},
		{
			"parameter type is a function of every file",
			stmtYAML("Q", "exec", "DELETE FROM t WHERE a = :x:New"),
			`parameter "x" has type "New", and New is also the name of a declaration of every generated file`,
		},
		{
			"slice element type is a name generated for the statement",
			stmtYAML("Q", "many", "SELECT a:int64, b:int64 FROM t WHERE a IN (:ks:[]QCols)"),
			`parameter "ks" has type "[]QCols", and QCols is also the name of a name generated for statement Q`,
		},
		{
			"tuple field type is its own tuple struct",
			stmtYAML("Q", "exec", "INSERT INTO t(a) VALUES :rows:[]Key(A:Key)"),
			`field "A" of tuple struct Key has type "Key", so struct Key holds itself by value (Key -> Key)`,
		},
		{
			"column type is an option constructor",
			stmtYAML("Q", "many", "SELECT a:ByA, b:int64 FROM t WHERE 1=1 {?ByA: AND x = 1}"),
			`ByA is also the name of the option constructor ByA`,
		},
		{
			"result_type is also a tuple struct",
			stmtYAML("Q", "many", "SELECT a:int64, b:int64 FROM t WHERE a IN (:ks:[]Key(A:int64))", resultYAML("Key")),
			`tuple struct "Key" collides with the row struct of statement Q`,
		},
		{
			"tuple struct is the default row struct",
			stmtYAML("Q", "many", "SELECT a:int64, b:int64 FROM t WHERE a IN (:ks:[]QRow(A:int64))"),
			`tuple struct "QRow" collides with the row struct of statement Q`,
		},
		{
			"two statements generate one helper",
			stmtYAML("A", "exec", "DELETE FROM t WHERE a = :x:Arg[int64]") +
				stmtYAML("APipeline", "exec", "DELETE FROM t WHERE a = :y:int64"),
			`statements A and APipeline both generate the name expandAPipelineParams`,
		},
		{
			"tuple chunk pool is a statement's descriptor",
			stmtYAML("FooChunkPool", "exec", "DELETE FROM t WHERE a = 1") +
				stmtYAML("Q", "exec", "INSERT INTO t(a) VALUES :rows:[]DescFoo(A:int64)"),
			`tuple struct "DescFoo" collides with a name generated for statement FooChunkPool`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := genYAML("postgres", tc.stmts); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want error containing %q, got %v", tc.want, err)
			}
		})
	}
}
