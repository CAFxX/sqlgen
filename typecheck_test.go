package sqlgen_test

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
)

// typeCheckFset holds the positions of every file the tests parse and of every imported package.
var typeCheckFset = token.NewFileSet()

// The imports of the type-checked sources are read from the compiler's export data (`go list -export`, so
// the build cache) instead of being type-checked from source. go/types completes parts of an imported
// package lazily, on first use, so packages are never shared between goroutines: parallel tests each borrow
// a typeChecker, which has the packages it imported to itself, and only the list of export data files is
// common.
var typeCheckers = struct {
	sync.Mutex
	free  []*typeChecker
	files map[string]string // import path -> export data file
}{files: map[string]string{}}

// typeChecker type-checks packages against one set of imported packages; one goroutine at a time.
type typeChecker struct {
	gc    types.Importer
	local map[string]*types.Package // packages checked since it was borrowed, importable by later checks
}

// borrowTypeChecker returns a checker for the test's own use until it calls release.
func borrowTypeChecker() (c *typeChecker, release func()) {
	typeCheckers.Lock()
	defer typeCheckers.Unlock()
	if n := len(typeCheckers.free); n > 0 {
		c, typeCheckers.free = typeCheckers.free[n-1], typeCheckers.free[:n-1]
	} else {
		c = &typeChecker{gc: importer.ForCompiler(typeCheckFset, "gc", openExportData)}
	}
	c.local = map[string]*types.Package{}
	return c, func() {
		typeCheckers.Lock()
		defer typeCheckers.Unlock()
		typeCheckers.free = append(typeCheckers.free, c)
	}
}

// check type-checks file as the package path.
func (c *typeChecker) check(path string, file *ast.File, onError func(error)) (*types.Package, error) {
	conf := types.Config{Error: onError, Importer: c}
	pkg, err := conf.Check(path, typeCheckFset, []*ast.File{file}, nil)
	c.local[path] = pkg
	return pkg, err
}

func (c *typeChecker) Import(path string) (*types.Package, error) {
	if p, ok := c.local[path]; ok {
		return p, nil
	}
	return c.gc.Import(path)
}

// openExportData opens the export data of a package. The first call lists the runtime packages with all
// their dependencies, which is nearly everything generated code imports, so that one `go list` serves almost
// the whole test binary; any other package is listed when it is first asked for.
func openExportData(path string) (io.ReadCloser, error) {
	typeCheckers.Lock()
	defer typeCheckers.Unlock()
	file, listed := typeCheckers.files[path]
	if !listed {
		paths := []string{path}
		if len(typeCheckers.files) == 0 {
			paths = append(paths, "github.com/CAFxX/sqlgen/runtime", "github.com/CAFxX/sqlgen/runtime/rt")
		}
		if err := listExportData(typeCheckers.files, paths); err != nil {
			return nil, err
		}
		file = typeCheckers.files[path]
	}
	if file == "" {
		return nil, fmt.Errorf("no export data for %q", path)
	}
	return os.Open(file)
}

// listExportData records in files the export data file of each of paths and of their dependencies ("" for a
// package the go command cannot build).
func listExportData(files map[string]string, paths []string) error {
	args := []string{"list", "-e", "-export", "-deps", "-f", "{{.ImportPath}}\t{{.Export}}"}
	if raceBuild {
		args = append(args, "-race") // the build cache the test binary itself came from
	}
	cmd := exec.Command("go", append(append(args, "--"), paths...)...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("go list -export: %w: %s", err, stderr.Bytes())
	}
	for line := range strings.Lines(string(out)) {
		if path, file, ok := strings.Cut(strings.TrimSuffix(line, "\n"), "\t"); ok {
			files[path] = file
		}
	}
	return nil
}

// typeCheckGenerated parses and fully type-checks generated Go source (imports resolved from the compiler's
// export data), so redeclarations, shadowing, unused variables/imports and type errors fail the test exactly
// as the Go compiler would, instead of only being caught when a user builds the generated file.
func typeCheckGenerated(t *testing.T, name string, src []byte) {
	t.Helper()
	errs, err := typeCheckErrors(name, src)
	if err != nil {
		t.Fatalf("%s: parse: %v\n%s", name, err, src)
	}
	for i, e := range errs {
		if i >= 5 {
			t.Errorf("... and %d more type errors", len(errs)-i)
			break
		}
		t.Errorf("%s: type error: %v", name, e)
	}
	if len(errs) > 0 {
		t.FailNow()
	}
}

// typeCheckErrors is typeCheckGenerated without the testing plumbing: it returns the parse error, or the
// list of type errors (empty when the source type-checks).
func typeCheckErrors(name string, src []byte) (errs []error, parseErr error) {
	file, err := parser.ParseFile(typeCheckFset, name+".go", src, parser.AllErrors)
	if err != nil {
		return nil, err
	}
	c, release := borrowTypeChecker()
	defer release()
	_, _ = c.check(file.Name.Name, file, func(err error) { errs = append(errs, err) })
	return errs, nil
}

// The importer the generated-code tests rest on reports what the compiler would: it resolves packages
// outside the runtime's dependencies on demand, rejects wrong uses of them and unknown ones.
func TestTypeCheckImporter(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, src, want string }{
		{"runtime", `import "github.com/CAFxX/sqlgen/runtime"; var _ = runtime.ErrInvalidArgument`, ""},
		{"loaded on demand", `import "container/ring"; var _ *ring.Ring = ring.New(1)`, ""},
		{"unsafe", `import "unsafe"; var _ = unsafe.Sizeof(0)`, ""},
		{"type error against an import", `import "container/heap"; var _ int = heap.Pop`, "cannot use"},
		{"missing name", `import "context"; var _ = context.Nothing`, "undefined: context.Nothing"},
		{"unused import", `import "context"`, "imported and not used"},
		{"unknown package", `import "example.invalid/nothing"; var _ = nothing.X`, "could not import example.invalid/nothing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			errs, err := typeCheckErrors("p", []byte("package p; "+tc.src))
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == "" {
				if len(errs) != 0 {
					t.Fatalf("errors: %v", errs)
				}
			} else if len(errs) == 0 || !strings.Contains(errs[0].Error(), tc.want) {
				t.Fatalf("errors = %v, want the first to contain %q", errs, tc.want)
			}
		})
	}
}
