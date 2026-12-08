package gen_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/internal/gen"
)

// The doc: key of a statement is the Go doc comment of every method the statement generates (the *Queries
// method and its Seq / Stream variants, the Pipeline method, the <Name>Query constructor), so that a module
// that re-exports a statement does not need a hand-written forwarder to carry its documentation.
func TestStatementDocBecomesTheDocCommentOfEveryGeneratedMethod(t *testing.T) {
	t.Parallel()
	src, err := gen.GenerateFromYAML([]byte(`package: store
dialect: postgres
statements:
  - name: Bulk
    kind: exec
    doc: |
      Bulk inserts rows.

      It is chunked.
    sql: INSERT INTO t (a, b) VALUES :rows:[]Row(A:int64, B:string)
  - name: List
    kind: many
    doc: List returns the rows with the given ids.
    sql: SELECT id:int64, name:string FROM t WHERE id IN (:ids:[]int64)
  - name: Insert
    kind: many
    doc: Insert adds rows and returns them.
    sql: INSERT INTO t (a, b) VALUES :rows:[]Row(A:int64, B:string) RETURNING id:int64
  - name: One
    kind: one
    doc: "\n\nOne reads a single value.\n\n"
    sql: SELECT n:int64 FROM t WHERE id = :id:int64
  - name: Pick
    kind: subquery
    doc: Pick selects ids.
    sql: SELECT id FROM t WHERE grp = :g:int64
  - name: NoDoc
    kind: exec
    doc: "   \n"
    sql: DELETE FROM t WHERE id = :id:int64
`))
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "store.go", src, parser.ParseComments)
	if err != nil {
		t.Fatal(err)
	}
	docs := map[string]string{} // "Queries.Bulk", "Pipeline.Bulk", "BulkQuery"
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok {
			continue
		}
		key := fn.Name.Name
		if fn.Recv != nil {
			key = strings.TrimPrefix(fn.Recv.List[0].Type.(*ast.StarExpr).X.(*ast.Ident).Name, "") + "." + key
		}
		if fn.Doc != nil {
			docs[key] = fn.Doc.Text()
		}
	}
	for key, want := range map[string]string{
		"Queries.Bulk":          "Bulk inserts rows.\n\nIt is chunked.\n",
		"Queries.BulkStream":    "BulkStream runs Bulk over the rows rows pulled from seq, in chunks, and sums the results.\nseq provides the rows of the collection parameter.\nAn empty seq inserts nothing (a successful no-op).\n\nBulk inserts rows.\n\nIt is chunked.\n",
		"Pipeline.Bulk":         "Bulk inserts rows.\n\nIt is chunked.\n",
		"Queries.List":          "List returns the rows with the given ids.\n",
		"Queries.ListSeq":       "ListSeq is List returning the rows as an iterator.\n\nList returns the rows with the given ids.\n",
		"Queries.ListStream":    "ListStream runs List over the ids rows pulled from seq, in chunks, and returns their rows in order.\nseq provides the rows of the collection parameter.\nAn empty seq is runtime.ErrEmptySliceParam, like an empty IN list.\n\nList returns the rows with the given ids.\n",
		"Queries.ListStreamSeq": "ListStreamSeq runs List over the ids rows pulled from seq, in chunks, and yields their rows in order.\nseq provides the rows of the collection parameter.\nAn empty seq is runtime.ErrEmptySliceParam, like an empty IN list.\n\nList returns the rows with the given ids.\n",
		"Pipeline.List":         "List returns the rows with the given ids.\n",
		"ListQuery":             "ListQuery constructs a composable runtime.Query without executing it (stateless: no Queries or DB needed).\n\nList returns the rows with the given ids.\n",
		"Queries.Insert":        "Insert adds rows and returns them.\n",
		"Queries.InsertSeq":     "InsertSeq is Insert returning the rows as an iterator.\n\nInsert adds rows and returns them.\n",
		"Pipeline.Insert":       "Insert adds rows and returns them.\n",
		"Queries.One":           "One reads a single value.\n",
		"Pipeline.One":          "One reads a single value.\n",
		"OneQuery":              "OneQuery constructs a composable runtime.Query without executing it (stateless: no Queries or DB needed).\n\nOne reads a single value.\n",
		"PickQuery":             "PickQuery constructs a composable runtime.Query without executing it (stateless: no Queries or DB needed).\n\nPick selects ids.\n",
	} {
		if got, ok := docs[key]; !ok || got != want {
			t.Errorf("%s: doc comment %q, want %q", key, got, want)
		}
	}
	for _, key := range []string{"Queries.NoDoc", "Pipeline.NoDoc"} {
		if got, ok := docs[key]; ok {
			t.Errorf("%s has a doc comment %q: a blank doc: is no doc", key, got)
		}
	}
}
