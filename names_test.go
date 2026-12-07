package sqlgen_test

import (
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen"
)

// A parameter spelled like the package of a declared type is renamed, as the other parameter names the
// generated code needs for itself are: it would otherwise hide the package in the functions that take it.
func TestParameterNamedLikeATypePackageIsRenamed(t *testing.T) {
	t.Parallel()
	src, err := sqlgen.GenerateFromYAML([]byte(`package: p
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

// A configuration whose generated file would declare one name twice, or would resolve a type written in the
// configuration to one of its own declarations (a struct holding itself, a function used as a type), is refused
// with an error that names both sides.
func TestGeneratorRejectsNameClashes(t *testing.T) {
	t.Parallel()
	// stmt is one statement; extra holds further keys of it, each indented and terminated by a newline.
	stmt := func(name, kind, sql string, extra ...string) string {
		return "  - name: " + name + "\n    kind: " + kind + "\n" + strings.Join(extra, "") +
			"    sql: |\n      " + sql + "\n"
	}
	result := func(name string) string { return "    result_type: " + name + "\n" }
	const condBelow = "    conds:\n      - name: Below\n        sql: a < :max:Ord\n"
	for _, tc := range []struct{ name, stmts, want string }{
		{
			"column type is its own row struct (fuzz 4345b581)",
			stmt("A", "many", "SELECT x:A FROM t", result("A")),
			`statement A: column "x" has type "A", and A is also the name of the row struct of statement A`,
		},
		{
			"column type is the row struct of another statement",
			stmt("Q", "many", "SELECT a:int64, b:int64 FROM t") + stmt("R", "one", "SELECT x:[]*QRow FROM t"),
			`statement R: column "x" has type "[]*QRow", and QRow is also the name of the row struct of statement Q`,
		},
		{
			"parameter type is a function of every file",
			stmt("Q", "exec", "DELETE FROM t WHERE a = :x:New"),
			`parameter "x" has type "New", and New is also the name of a declaration of every generated file`,
		},
		{
			"slice element type is a name generated for the statement",
			stmt("Q", "many", "SELECT a:int64, b:int64 FROM t WHERE a IN (:ks:[]QCols)"),
			`parameter "ks" has type "[]QCols", and QCols is also the name of a name generated for statement Q`,
		},
		{
			"tuple field type is its own tuple struct",
			stmt("Q", "exec", "INSERT INTO t(a) VALUES :rows:[]Key(A:Key)"),
			`field "A" of tuple struct Key has type "Key", and Key is also the name of the tuple struct of statement Q`,
		},
		{
			"condition parameter type is the row struct",
			stmt("Q", "many", "SELECT a:int64 FROM t", result("Ord"), condBelow),
			`statement Q: cond "Below": parameter "max" has type "Ord", and Ord is also the name of the row struct`,
		},
		{
			"column type is an option constructor",
			stmt("Q", "many", "SELECT a:ByA, b:int64 FROM t WHERE 1=1 {?ByA: AND x = 1}"),
			`ByA is also the name of the option constructor ByA`,
		},
		{
			"result_type is also a tuple struct",
			stmt("Q", "many", "SELECT a:int64, b:int64 FROM t WHERE a IN (:ks:[]Key(A:int64))", result("Key")),
			`tuple struct "Key" collides with the row struct of statement Q`,
		},
		{
			"tuple struct is the default row struct",
			stmt("Q", "many", "SELECT a:int64, b:int64 FROM t WHERE a IN (:ks:[]QRow(A:int64))"),
			`tuple struct "QRow" collides with the row struct of statement Q`,
		},
		{
			"two statements generate one helper",
			stmt("A", "exec", "DELETE FROM t WHERE a = :x:Arg[int64]") +
				stmt("APipeline", "exec", "DELETE FROM t WHERE a = :y:int64"),
			`statements A and APipeline both generate the name expandAPipelineParams`,
		},
		{
			"tuple chunk pool is a statement's descriptor",
			stmt("FooChunkPool", "exec", "DELETE FROM t WHERE a = 1") +
				stmt("Q", "exec", "INSERT INTO t(a) VALUES :rows:[]DescFoo(A:int64)"),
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
