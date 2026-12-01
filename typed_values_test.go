package sqlgen_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"strings"
	"testing"
)

// The values that belong to one statement (its column mask, order and cursor) have a type of that statement
// alone, so misuse does not compile (DESIGN-PRINCIPLES 3). The generated package is type-checked as a
// package of its own and the misuse is written in a consumer package that imports it, which is what a user
// sees: unexported fields cannot be reached and a cursor cannot be built by hand.

const typedValuesStatements = `  - name: A
    kind: many
    args: struct
    sql: |
      SELECT x:int64, id:int64 FROM a WHERE :After:sqlgen.Seek ORDER BY :Sort:sqlgen.Order(x, id)
  - name: B
    kind: many
    args: struct
    sql: |
      SELECT y:int64, id:int64 FROM b WHERE :After:sqlgen.Seek ORDER BY :Sort:sqlgen.Order(y, id)
  - name: C
    kind: one
    sql: |
      SELECT id:int64, name:string FROM c WHERE id = :id:int64
  - name: D
    kind: one
    sql: |
      SELECT id:int64, name:string FROM d WHERE id = :id:int64
`

type importerFunc func(path string) (*types.Package, error)

func (f importerFunc) Import(path string) (*types.Package, error) { return f(path) }

func TestPerStatementValuesDoNotMix(t *testing.T) {
	src, err := genYAML("sqlite", typedValuesStatements)
	if err != nil {
		t.Fatal(err)
	}
	typeCheckMu.Lock()
	defer typeCheckMu.Unlock()
	file, err := parser.ParseFile(typeCheckFset, "p_gen.go", src, parser.AllErrors)
	if err != nil {
		t.Fatal(err)
	}
	pkg, err := (&types.Config{Importer: typeCheckImp}).Check("example.com/p", typeCheckFset, []*ast.File{file}, nil)
	if err != nil {
		t.Fatalf("generated package: %v", err)
	}
	// check type-checks body (the declarations of a consumer package) and returns its errors.
	check := func(body string) []error {
		cf, err := parser.ParseFile(typeCheckFset, "main.go", "package main\n\nimport (\n\t\"context\"\n\t\"github.com/CAFxX/sqlgen/runtime\"\n\tp \"example.com/p\"\n)\n\nvar _ context.Context\nvar _ runtime.Order\n\n"+body, parser.AllErrors)
		if err != nil {
			t.Fatal(err)
		}
		var errs []error
		conf := types.Config{
			Error: func(err error) { errs = append(errs, err) },
			Importer: importerFunc(func(path string) (*types.Package, error) {
				if path == "example.com/p" {
					return pkg, nil
				}
				return typeCheckImp.Import(path)
			}),
		}
		_, _ = conf.Check("main", typeCheckFset, []*ast.File{cf}, nil)
		return errs
	}

	if errs := check(`
func _(ctx context.Context, q *p.Queries) {
	o := p.AOrderOf(p.AOrderByX.Asc(), p.AOrderByID.Desc())
	c := p.ASeekAt(o, p.ASeekKey{X: 1, ID: 2})
	_, _ = q.A(ctx, p.AParams{Sort: o, After: c, SelectCols: p.AColX | p.AColID})
	_, _ = q.A(ctx, p.AParams{}) // zero values: first page, default order, every column
	_, _ = q.C(ctx, 1, p.CColID, p.CColName)
	_, _ = q.C(ctx, 1)
	_, _ = q.B(ctx, p.BParams{Sort: p.BOrderOf(p.BOrderByY.Desc())})
}
`); len(errs) != 0 {
		t.Fatalf("the matching values must type-check: %v", errs)
	}

	for name, body := range map[string]string{
		// Invariant 1: a value of statement A cannot be used with statement B.
		"order of another statement":       `var _ = p.BParams{Sort: p.AOrderOf()}`,
		"cursor of another statement":      `var _ = p.BParams{After: p.ASeekAt(p.AOrderOf(), p.ASeekKey{})}`,
		"mask of another statement":        `var _ = p.BParams{SelectCols: p.AColX}`,
		"positional mask of another stmt":  `func _(ctx context.Context, q *p.Queries) { _, _ = q.D(ctx, 1, p.CColID) }`,
		"positional mask, scratch case 3b": `func _(ctx context.Context, q *p.Queries) { _, _ = q.C(ctx, 1, p.AColX) }`,
		"term of another statement":        `var _ = p.AOrderOf(p.BOrderByY.Asc())`,
		"column without a direction":       `var _ = p.AOrderOf(p.AOrderByX)`,
		"column of another statement":      `var _ = p.BOrderOf(p.AOrderByX.Asc())`,
		"plain uint8 as a term":            `var _ = p.AOrderOf(uint8(2))`,
		// Invariant 2: a mask is not an order, an order is not a cursor, and none is a number.
		"mask as an order":        `var _ = p.AParams{Sort: p.AColX}`,
		"order as a mask":         `var _ = p.AParams{SelectCols: p.AOrderOf()}`,
		"order as a cursor":       `var _ = p.AParams{After: p.AOrderOf()}`,
		"cursor as an order":      `var _ = p.AParams{Sort: p.ASeek{}}`,
		"number as an order":      `var _ = p.AParams{Sort: 0}`,
		"number as a cursor":      `var _ = p.AParams{After: 0}`,
		"mask as a runtime.Order": `var _ runtime.Order = p.AColX`,
		// The runtime types are not the statement's: scratch cases 3 and 4.
		"runtime.Seek as a cursor":  `var _ = p.AParams{After: runtime.Seek{}}`,
		"runtime.Order as an order": `var _ = p.AParams{Sort: runtime.Order(0)}`,
		"uint64 as a mask":          `func _(m uint64) { _ = p.AParams{SelectCols: m} }`,
		// Invariant 4: no cursor, order or mask is built by hand.
		"runtime.Seek with values": `var _ = runtime.Seek{Values: nil}`,
		"cursor with its field":    `var _ = p.ASeek{s: runtime.Seek{}}`,
		"reading the cursor field": `var _ = p.ASeek{}.s`,
		"cursor by position":       `var _ = p.ASeek{runtime.Seek{}}`,
		"order by position":        `var _ = p.AOrder{runtime.Order(5)}`,
		"order with its field":     `var _ = p.AOrder{o: 5}`,
		"reading the order field":  `var _ = p.AOrder{}.o`,
	} {
		errs := check(body)
		if len(errs) == 0 {
			t.Errorf("%s: must not compile", name)
			continue
		}
		t.Logf("%s: %v", name, errs[0])
	}
}

// Every per-statement name starts with the statement's name (completion after `Stmt` lists them all): the
// only exported top-level names that do not are the fixed ones and the user's own result and tuple types.
// The helpers exist for every shape of statement: a row result, a scalar result (the cursor is built from
// the value) and a subquery (no row type: only the key form).
func TestPerStatementNamesStartWithTheStatementName(t *testing.T) {
	src, err := genYAML("sqlite", `  - name: Rows
    kind: many
    sql: |
      SELECT x:int64, id:int64 FROM a WHERE :After:sqlgen.Seek ORDER BY :Sort:sqlgen.Order(x, id)
  - name: Ids
    kind: many
    sql: |
      SELECT id:int64 FROM a WHERE :After:sqlgen.Seek ORDER BY :Sort:sqlgen.Order(id)
  - name: Sub
    kind: subquery
    sql: |
      SELECT x:int64, id:int64 FROM a WHERE :After:sqlgen.Seek ORDER BY :Sort:sqlgen.Order(x, id)
  - name: Plain
    kind: many
    sql: |
      SELECT x:int64, id:int64 FROM a ORDER BY :Sort:sqlgen.Order(x, id)
`)
	if err != nil {
		t.Fatal(err)
	}
	typeCheckGenerated(t, "p", src)
	file, err := parser.ParseFile(token.NewFileSet(), "p_gen.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	stmts := []string{"Rows", "Ids", "Sub", "Plain"}
	fixed := map[string]bool{"Queries": true, "Pipeline": true, "New": true, "WrapPipeline": true, "RowsRow": true, "IdsRow": true, "SubRow": true, "PlainRow": true}
	got := map[string]bool{}
	for _, d := range file.Decls {
		var names []string
		switch d := d.(type) {
		case *ast.FuncDecl:
			if d.Recv == nil {
				names = append(names, d.Name.Name)
			}
		case *ast.GenDecl:
			for _, sp := range d.Specs {
				switch sp := sp.(type) {
				case *ast.TypeSpec:
					names = append(names, sp.Name.Name)
				case *ast.ValueSpec:
					for _, n := range sp.Names {
						names = append(names, n.Name)
					}
				}
			}
		}
		for _, n := range names {
			got[n] = true
			if !ast.IsExported(n) || fixed[n] {
				continue
			}
			ok := false
			for _, s := range stmts {
				ok = ok || strings.HasPrefix(n, s)
			}
			if !ok {
				t.Errorf("exported name %s does not start with a statement name", n)
			}
		}
	}
	for _, want := range []string{
		"RowsCols", "RowsColX", "RowsColsAll", "RowsOrder", "RowsOrderCol", "RowsOrderTerm", "RowsOrderByX", "RowsOrderOf",
		"RowsSeek", "RowsSeekKey", "RowsSeekAt", "RowsSeekAfter",
		"IdsSeekAfter", "IdsSeekAt", "SubSeekKey", "SubSeekAt", "PlainOrder", "PlainOrderOf",
	} {
		if !got[want] {
			t.Errorf("missing generated name %s", want)
		}
	}
	for _, bad := range []string{"SubSeekAfter", "PlainSeek", "PlainSeekAt", "IdsCols", "OrderRows", "SeekRows", "NewSeekRows", "RowsSortCol", "RowsSortTerm"} {
		if got[bad] {
			t.Errorf("unexpected generated name %s", bad)
		}
	}
	// The scalar statement's cursor is built from the value itself.
	if !strings.Contains(string(src), "func IdsSeekAfter(row int64, order IdsOrder) IdsSeek") {
		t.Error("the scalar statement's SeekAfter must take the value")
	}
}

// An sqlgen.Order column is matched to the output column it names (its expression first, then its name or
// alias), so the cursor reads the field of that column and no other; a name that two columns answer to, a
// column listed twice, and a result_type spelled like a generated name are generate-time errors.
func TestOrderColumnsAreMatchedExactly(t *testing.T) {
	src, err := genYAML("sqlite", `  - name: J
    kind: many
    sql: |
      SELECT a.id:int64, b.id AS bid:int64, a.v:int64 FROM a JOIN b ON b.a_id = a.id WHERE :After:sqlgen.Seek ORDER BY :Sort:sqlgen.Order(a.v, b.id)
`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(src), "[]any{row.V, row.Bid}") {
		t.Errorf("the cursor of Order(a.v, b.id) must read V and Bid:\n%s", src)
	}
	for name, tc := range map[string]struct{ stmts, want string }{
		"column twice": {`  - name: D
    kind: many
    sql: |
      SELECT x:int64, id:int64 FROM a WHERE :After:sqlgen.Seek ORDER BY :Sort:sqlgen.Order(x, x, id)
`, "twice"},
		"result_type of a generated name": {`  - name: A
    kind: many
    result_type: ACols
    sql: |
      SELECT x:int64, id:int64 FROM a WHERE :After:sqlgen.Seek ORDER BY :Sort:sqlgen.Order(x, id)
`, "collides with a name generated for statement A"},
	} {
		_, err := genYAML("sqlite", tc.stmts)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want one containing %q", name, err, tc.want)
		}
	}
}
