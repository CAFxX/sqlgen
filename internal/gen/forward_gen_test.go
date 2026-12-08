package gen_test

import (
	"bytes"
	"errors"
	"go/types"
	"slices"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/internal/gen"
)

func fwdYAML(dialect, kind, sql string) string {
	return "package: p\ndialect: " + dialect + "\nstatements:\n  - name: S\n    kind: " + kind + "\n    sql: " + sql + "\n"
}

// Arg[T] is validated when the code is generated: only scalar T, never in a statement without a Pipeline
// method.
func TestForwardGenerateErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, dialect, kind, sql, want string
	}{
		{"slice of Arg", "postgres", "exec", "DELETE FROM t WHERE id IN (:ids:[]Arg[int64])", "forwards one scalar value"},
		{"Arg of slice", "postgres", "exec", "UPDATE t SET v = :x:Arg[[]int64]", "not a slice"},
		{"Arg of a directive", "mysql", "exec", "UPDATE t SET v = :x:Arg[sqlgen.Query]", "not a forwardable type"},
		{"Arg of Query", "mysql", "exec", "UPDATE t SET v = :x:Arg[Query]", "not a forwardable type"},
		{"nested Arg", "mysql", "exec", "UPDATE t SET v = :x:Arg[Arg[int64]]", "invalid type in Arg"},
		{"empty Arg", "mysql", "exec", "UPDATE t SET v = :x:Arg[]", "invalid type in Arg"},
		{"unterminated", "mysql", "exec", "UPDATE t SET v = :x:Arg[int64", "unterminated Arg"},
		{"unknown type", "mysql", "exec", "UPDATE t SET v = :x:Arg[strng]", "did you mean"},
		{"subquery", "postgres", "subquery", "SELECT id FROM t WHERE v = :x:Arg[int64]", "kind subquery"},
		{"plain then Arg", "mysql", "exec", "UPDATE t SET v = :x:int64 WHERE w = :x:Arg[int64]", "both as Arg"},
		{"Arg then plain", "mysql", "exec", "UPDATE t SET v = :x:Arg[int64] WHERE w = :x:int64", "both as Arg"},
		{"tuple field", "mysql", "exec", "INSERT INTO t (a) VALUES :rows:[]R(a:Arg[int64])", "not a tuple field type"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := gen.GenerateFromYAML([]byte(fwdYAML(tc.dialect, tc.kind, tc.sql)))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}

// NULL is written only where a parameter is nullable: runtime.Null is an Arg of a pointer, and a positional
// value of a non-nullable type has no nil.
func TestNullDoesNotCompileWhereNotNullable(t *testing.T) {
	t.Parallel()
	src, err := gen.GenerateFromYAML([]byte(fwdYAML("postgres", "exec", "UPDATE t SET v = :v:Arg[int64], n = :n:Arg[*int64] WHERE w = :w:int64")))
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct{ name, call, want string }{
		{"values and NULL", "p.S(runtime.Val[int64](0), runtime.Null[int64](), 0)", ""},
		{"NULL for an Arg[int64]", "p.S(runtime.Null[int64](), runtime.Null[int64](), 0)", "runtime.Null[int64]()"},
		{"nil for an Arg[int64]", "p.S(nil, runtime.Null[int64](), 0)", "nil"},
		{"nil for a positional int64", "p.S(runtime.Val[int64](0), runtime.Null[int64](), nil)", "nil"},
	}
	// One type check of all the calls, one per line; errors are told apart by their line.
	use := slices.Clone(src)
	use = append(use, "\nfunc use(p *Pipeline) {\n"...)
	first := bytes.Count(use, []byte("\n")) + 1
	for _, tc := range cases {
		use = append(use, "\t"+tc.call+"\n"...)
	}
	errs, err := typeCheckErrors("p", append(use, "}\n"...))
	if err != nil {
		t.Fatal(err)
	}
	got := map[int][]string{}
	for _, e := range errs {
		var te types.Error
		if !errors.As(e, &te) {
			t.Fatal(e)
		}
		i := te.Fset.Position(te.Pos).Line - first
		if i < 0 || i >= len(cases) {
			t.Fatalf("type error outside the calls: %v", e)
		}
		got[i] = append(got[i], te.Msg)
	}
	for i, tc := range cases {
		switch {
		case tc.want == "" && len(got[i]) != 0:
			t.Errorf("%s: %v", tc.name, got[i])
		case tc.want != "" && (len(got[i]) != 1 || !strings.Contains(got[i][0], tc.want)):
			t.Errorf("%s: type errors %v, want one about %s", tc.name, got[i], tc.want)
		}
	}
}

func TestForwardGenerateAccepts(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, dialect, kind, sql string
		want                     []string
	}{
		// On $N the runtime casts a forwarded value to the type the server gives its parameter: no cast is
		// written in the SQL, and none is derived from the Go type.
		{"no cast on $N", "postgres", "exec", "UPDATE t SET v = :x:Arg[int64], u = :u:Arg[string], n = :n:Arg[sql.NullInt64] WHERE ts < :ts:Arg[time.Time] AND w = :u",
			[]string{"func (pl *Pipeline) S(x runtime.Arg[int64], u runtime.Arg[string], n runtime.Arg[sql.NullInt64], ts runtime.Arg[time.Time]) *runtime.ExecFuture", "func (q *Queries) S(ctx context.Context, x int64, u string, n sql.NullInt64, ts time.Time)"}},
		{"explicit casts are kept", "cockroachdb", "exec", "UPDATE t SET u = :u:Arg[string]::uuid, w = :u::uuid",
			[]string{`"UPDATE t SET u = ", "::uuid, w = ", "::uuid"`}},
		{"question dialect needs no cast", "mysql", "one", "SELECT COUNT(*) AS n:int64 FROM t WHERE s = :s:Arg[string]",
			[]string{"func (pl *Pipeline) S(s runtime.Arg[string]) *runtime.RowFuture[int64]", `ResultCols: []string{"n"}`, `ResultExpr: "COUNT(*)"`}},
		{"struct style", "mariadb", "one", "INSERT INTO t (a, b) VALUES (:a:Arg[int64], :b:string) RETURNING id AS order_id:int64",
			[]string{"type SPipelineParams struct", "A runtime.Arg[int64]", `ResultExpr: "id"`, "func (pl *Pipeline) S(pa SPipelineParams)"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			y := fwdYAML(tc.dialect, tc.kind, tc.sql)
			if tc.name == "struct style" {
				y += "    args: struct\n"
			}
			src, err := gen.GenerateFromYAML([]byte(y))
			if err != nil {
				t.Fatal(err)
			}
			for _, w := range tc.want {
				if !strings.Contains(string(src), w) {
					t.Errorf("generated code lacks %q", w)
				}
			}
		})
	}
}
