package sqlgen

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// userSurface is the whole exported surface of package sqlgen: every symbol an application may use. It is
// the classification of design-audit item #13: a symbol belongs here only if an application plausibly needs
// it in a signature, an error check or an option. Anything that generated code or a wire driver needs, and
// whose misuse would corrupt a pipeline or the statement cache, belongs in package genrt instead.
// Adding a symbol to package sqlgen fails TestSurfaceIsClassified until it is listed here, on purpose.
var userSurface = []string{
	// errors and their types
	"var ErrArgUnresolved", "var ErrAssertionFailed", "var ErrBranchNotTaken", "var ErrCollectionTooLarge",
	"var ErrCommitOutcomeUnknown", "var ErrCommittedResultUnreadable", "var ErrEmptySliceParam", "var ErrFlushInPipelineTx", "var ErrFutureNotReady",
	"var ErrInvalidArgument", "var ErrLastInsertIDNotAvailable", "var ErrNilArgument", "var ErrPipelineRan",
	"var ErrRolledBack", "var ErrTxAborted", "var ErrTxRollbackOnly", "var ErrUninitializedQuery", "var ErrWireNotApplicable",
	"type ArgError", "type AssertionError", "type CollectionTooLargeError", "type PipelineRanError", "type RolledBackError", "type TxFailedError",
	// options and telemetry
	"type CacheOption", "type CacheStats", "type TxOption", "type TxRetryPolicy",
	"func DefaultRetryPolicy", "func WithMaxBatchParams", "func WithMaxPreparedStmts", "func WithMaxSQLVariants", "func WithTxRetry",
	"func WithWire", "type WireMode", "type WireRequiredError", "const WirePreferred", "const WireRequired", "const WireOff",
	"func WithPrepared", "func ReadOnly", "func Isolation",
	"func WithObserver", "func WithObservedArgs", "func TraceTo", "type Trace", "type TraceStatement",
	"const MaxTraceEntries",
	"type TraceKind", "const TraceCall", "const TracePipeline", "const TracePipelineTx", "const TraceInTx",
	"type TxOutcome", "const TxNone", "const TxCommitted", "const TxRolledBack", "const TxUnknown",
	// handles: the statement cache and the transactions every generated package shares
	"func Open", "type DB", "method DB.CacheStats", "method DB.Close", "method DB.InTx", "method DB.Join",
	"method DB.Pipeline", "method DB.PipelineTx",
	"type Tx", "method Tx.Close", "method Tx.InTx", "method Tx.Run", "method Tx.SQL",
	"type Handle",
	"type FallbackReason", "const FallbackOther", "const FallbackNotWireConn",
	"const FallbackStatement", "const FallbackArgument", "const FallbackTxOptions", "const FallbackPacketSize", "const FallbackServer", "const FallbackSession",
	"const FallbackWireOff", "const FallbackTry", "const FallbackProbing", "const NumFallbackReasons",
	"func WrapConnector",
	// values the generated API takes and returns
	"type Query", "type Arg", "func Val", "func Null",
	// pipelines: handle, futures, conditions, chains
	"type Pipeline", "method Pipeline.Abort", "method Pipeline.If", "method Pipeline.Try",
	"type Try", "method Try.Committed", "method Try.Else", "method Try.Err", "method Try.Label", "method Try.RolledBack",
	"type PipelineCond", "method PipelineCond.And", "method PipelineCond.Not", "method PipelineCond.Or",
	"type IfChain", "method IfChain.Else", "method IfChain.ElseIf", "method IfChain.Skipped", "method IfChain.Taken",
	"type ExecFuture",
	"method ExecFuture.AssertFound", "method ExecFuture.AssertRows", "method ExecFuture.Found", "method ExecFuture.Label",
	"method ExecFuture.LastInsertIDArg", "method ExecFuture.NotFound", "method ExecFuture.Result", "method ExecFuture.RowsAffected",
	"method ExecFuture.RowsEq", "method ExecFuture.RowsGe", "method ExecFuture.RowsGt", "method ExecFuture.RowsLe", "method ExecFuture.RowsLt",
	"type RowFuture",
	"method RowFuture.Arg", "method RowFuture.AssertFound", "method RowFuture.AssertRows", "method RowFuture.Found", "method RowFuture.Get",
	"method RowFuture.Label", "method RowFuture.NotFound", "method RowFuture.RowsEq", "method RowFuture.RowsGe", "method RowFuture.RowsGt",
	"method RowFuture.RowsLe", "method RowFuture.RowsLt",
	"type SliceFuture",
	"method SliceFuture.AssertFound", "method SliceFuture.AssertRows", "method SliceFuture.Found", "method SliceFuture.Get",
	"method SliceFuture.Label", "method SliceFuture.NotFound", "method SliceFuture.RowsEq", "method SliceFuture.RowsGe", "method SliceFuture.RowsGt",
	"method SliceFuture.RowsLe", "method SliceFuture.RowsLt",
	// iterators
	"func AppendTo", "func FromSeq", "func FromSlice", "func MapSeq2",
}

// aliasMethods lists, per type of package sqlgen that is an alias of a package genrt type, the exported methods
// of the genrt type: they are callable on the alias, so each must be something an application may call.
var aliasMethods = map[string][]string{
	"ArgError":                {"Error", "Unwrap"},
	"AssertionError":          {"Error", "Unwrap"},
	"CollectionTooLargeError": {"Error", "Unwrap"},
	"PipelineRanError":        {"Error", "Unwrap"},
	"RolledBackError":         {"Error", "Is", "Unwrap"},
	"TxFailedError":           {"Error", "Is", "Unwrap"},
	"Query":                   {"IsValid"},
	"Arg":                     nil,
	"FallbackReason":          {"String"},
	"Trace":                   {"String"},
	"TraceStatement":          nil,
	"TraceKind":               {"String"},
	"TxOutcome":               {"String"},
	"WireMode":                nil,
	"WireRequiredError":       {"Error", "Unwrap"},
	"CacheStats":              nil,
	"CacheOption":             nil,
	"TxOption":                nil,
	"TxRetryPolicy":           nil,
}

func parsePkg(t *testing.T, dir string) []*ast.File {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	var files []*ast.File
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, dir+"/"+e.Name(), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, f)
	}
	return files
}

func recvName(e ast.Expr) string {
	switch x := e.(type) {
	case *ast.StarExpr:
		return recvName(x.X)
	case *ast.Ident:
		return x.Name
	case *ast.IndexExpr:
		return recvName(x.X)
	case *ast.IndexListExpr:
		return recvName(x.X)
	}
	return ""
}

// TestSurfaceIsClassified fails when an exported symbol, method or struct field appears in (or disappears
// from) package sqlgen without being classified in userSurface.
func TestSurfaceIsClassified(t *testing.T) {
	t.Parallel()
	var got []string
	for _, f := range parsePkg(t, ".") {
		for _, d := range f.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if !d.Name.IsExported() {
					continue
				}
				if d.Recv == nil {
					got = append(got, "func "+d.Name.Name)
				} else if r := recvName(d.Recv.List[0].Type); ast.IsExported(r) {
					got = append(got, "method "+r+"."+d.Name.Name)
				}
			case *ast.GenDecl:
				for _, sp := range d.Specs {
					switch sp := sp.(type) {
					case *ast.TypeSpec:
						if !sp.Name.IsExported() {
							continue
						}
						got = append(got, "type "+sp.Name.Name)
						if st, ok := sp.Type.(*ast.StructType); ok {
							for _, fl := range st.Fields.List {
								for _, n := range fl.Names {
									if n.IsExported() {
										got = append(got, "field "+sp.Name.Name+"."+n.Name)
									}
								}
							}
						}
					case *ast.ValueSpec:
						for _, n := range sp.Names {
							if n.IsExported() {
								got = append(got, d.Tok.String()+" "+n.Name)
							}
						}
					}
				}
			}
		}
	}
	want := slices.Clone(userSurface)
	slices.Sort(got)
	slices.Sort(want)
	for _, g := range got {
		if !slices.Contains(want, g) {
			t.Errorf("package sqlgen exports %q, which is not classified as application-facing: if generated code or a wire driver needs it, declare it in genrt; if applications need it, add it to userSurface (design-audit #13)", g)
		}
	}
	for _, w := range want {
		if !slices.Contains(got, w) {
			t.Errorf("userSurface lists %q, which package sqlgen does not export", w)
		}
	}
}

// TestAliasTargetsExposeOnlyUserMethods checks the types of package sqlgen that are aliases of package genrt types:
// an alias carries every exported method of its target, so an SPI method on such a target would be callable
// by applications.
func TestAliasTargetsExposeOnlyUserMethods(t *testing.T) {
	t.Parallel()
	aliasOf := map[string]string{} // runtime name -> genrt name
	for _, f := range parsePkg(t, ".") {
		for _, d := range f.Decls {
			g, ok := d.(*ast.GenDecl)
			if !ok {
				continue
			}
			for _, sp := range g.Specs {
				ts, ok := sp.(*ast.TypeSpec)
				if !ok || !ts.Assign.IsValid() || !ts.Name.IsExported() {
					continue
				}
				switch x := ts.Type.(type) {
				case *ast.SelectorExpr:
					aliasOf[ts.Name.Name] = x.Sel.Name
				case *ast.IndexExpr:
					aliasOf[ts.Name.Name] = x.X.(*ast.SelectorExpr).Sel.Name
				default:
					t.Fatalf("alias %s: unexpected form %T", ts.Name.Name, ts.Type)
				}
			}
		}
	}
	for name := range aliasOf {
		if _, ok := aliasMethods[name]; !ok {
			t.Errorf("type %s is an alias of a package genrt type: list its exported methods in aliasMethods", name)
		}
	}
	methods := map[string][]string{}
	for _, f := range parsePkg(t, "genrt") {
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if ok && fd.Recv != nil && fd.Name.IsExported() {
				r := recvName(fd.Recv.List[0].Type)
				methods[r] = append(methods[r], fd.Name.Name)
			}
		}
	}
	for name, target := range aliasOf {
		got := slices.Clone(methods[target])
		want := slices.Clone(aliasMethods[name])
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("%s = genrt.%s: genrt declares the exported methods %v, applications may use %v: make the others unexported or functions (an alias carries every method)",
				name, target, got, want)
		}
	}
}

// Generated code refers to the contract guard in package genrt only: generated code of another contract (which
// says runtime.GeneratedCodeV1) must fail to compile, so package sqlgen declares no such symbol.
func TestGeneratedCodeGuardLivesInRt(t *testing.T) {
	t.Parallel()
	for _, f := range parsePkg(t, ".") {
		for _, d := range f.Decls {
			if g, ok := d.(*ast.GenDecl); ok {
				for _, sp := range g.Specs {
					if vs, ok := sp.(*ast.ValueSpec); ok {
						for _, n := range vs.Names {
							if strings.HasPrefix(n.Name, "GeneratedCode") {
								t.Errorf("package sqlgen declares %s: the guard belongs to package genrt only", n.Name)
							}
						}
					}
				}
			}
		}
	}
	found := false
	for _, f := range parsePkg(t, "genrt") {
		for _, d := range f.Decls {
			if g, ok := d.(*ast.GenDecl); ok {
				for _, sp := range g.Specs {
					if vs, ok := sp.(*ast.ValueSpec); ok {
						for _, n := range vs.Names {
							found = found || n.Name == "GeneratedCodeV5"
						}
					}
				}
			}
		}
	}
	if !found {
		t.Error(fmt.Sprint("package genrt does not declare GeneratedCodeV5"))
	}
}

// The method set and the fields of every application-facing type, as the compiler sees them: this includes
// what the syntactic checks above cannot, the methods promoted from embedded fields and the exported fields
// of alias targets. Only the classified methods are callable, and only the data types have exported fields.
func TestTypesExposeOnlyClassifiedMethodsAndFields(t *testing.T) {
	t.Parallel()
	types := map[string]reflect.Type{
		"Pipeline":                reflect.TypeFor[*Pipeline](),
		"PipelineCond":            reflect.TypeFor[*PipelineCond](),
		"IfChain":                 reflect.TypeFor[*IfChain[int]](),
		"ExecFuture":              reflect.TypeFor[*ExecFuture](),
		"RowFuture":               reflect.TypeFor[*RowFuture[int]](),
		"SliceFuture":             reflect.TypeFor[*SliceFuture[int]](),
		"Query":                   reflect.TypeFor[*Query](),
		"Arg":                     reflect.TypeFor[*Arg[int]](),
		"ArgError":                reflect.TypeFor[*ArgError](),
		"AssertionError":          reflect.TypeFor[*AssertionError](),
		"CollectionTooLargeError": reflect.TypeFor[*CollectionTooLargeError](),
		"PipelineRanError":        reflect.TypeFor[*PipelineRanError](),
		"CacheStats":              reflect.TypeFor[*CacheStats](),
		"CacheOption":             reflect.TypeFor[*CacheOption](),
		"TxOption":                reflect.TypeFor[*TxOption](),
		"TxRetryPolicy":           reflect.TypeFor[*TxRetryPolicy](),
		"DB":                      reflect.TypeFor[*DB](), // embeds a genrt type: nothing may be promoted
		"Tx":                      reflect.TypeFor[*Tx](),
	}
	dataTypes := map[string]bool{"ArgError": true, "AssertionError": true, "CollectionTooLargeError": true,
		"PipelineRanError": true, "CacheStats": true, "TxRetryPolicy": true}
	for name, ty := range types {
		var want []string
		if m, ok := aliasMethods[name]; ok {
			want = slices.Clone(m)
		} else {
			for _, e := range userSurface {
				if after, ok := strings.CutPrefix(e, "method "+name+"."); ok {
					want = append(want, after)
				}
			}
		}
		var got []string
		for i := range ty.NumMethod() {
			got = append(got, ty.Method(i).Name)
		}
		slices.Sort(want)
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("%s: the callable methods are %v, the classified ones %v", name, got, want)
		}
		if st := ty.Elem(); st.Kind() == reflect.Struct && !dataTypes[name] {
			for f := range st.Fields() {
				if f.IsExported() {
					t.Errorf("%s has the exported field %s: it is not a data type", name, f.Name)
				}
			}
		}
	}
}
