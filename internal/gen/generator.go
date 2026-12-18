// Package gen is the sqlgen generator: it reads a configuration (sqlgen.yaml) and writes the Go code of its
// statements. cmd/sqlgen is its command; sqlgen-verify gets from it the plan it checks (internal/plan).
package gen

import (
	"bytes"
	"errors"
	"fmt"
	"go/format"
	"go/token"
	"go/types"
	"io"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/internal/plan"
)

// QueryKind specifies the execution and return cardinality of a SQL statement.
type QueryKind string

const (
	KindExec     QueryKind = "exec"
	KindOne      QueryKind = "one"
	KindMany     QueryKind = "many"
	KindSubquery QueryKind = "subquery"
)

// engineStyle maps the five dialect names accepted by the dialect: key of sqlgen.yaml (and no others) to
// the placeholder style the engine uses.
var engineStyle = map[string]genrt.Dialect{
	"postgres":    genrt.DialectDollar,
	"cockroachdb": genrt.DialectDollar,
	"mysql":       genrt.DialectQuestion,
	"mariadb":     genrt.DialectQuestion,
	"sqlite":      genrt.DialectQuestion,
}

// engineConst names the genrt.Engine of each dialect name (the sqlEngine constant of the generated code).
var engineConst = map[string]string{
	"postgres":    "genrt.EnginePostgres",
	"cockroachdb": "genrt.EngineCockroachDB",
	"mysql":       "genrt.EngineMySQL",
	"mariadb":     "genrt.EngineMariaDB",
	"sqlite":      "genrt.EngineSQLite",
}

const dialectList = "postgres, cockroachdb, mysql, mariadb, sqlite"

// StatementSpec defines a single SQL statement in the YAML configuration.
type StatementSpec struct {
	Name       string    `yaml:"name"`
	Kind       QueryKind `yaml:"kind"`
	ResultType string    `yaml:"result_type"`
	// Doc is free text that becomes the Go doc comment of the statement's generated methods (the *Queries
	// method and its variants, the Pipeline method, the <Name>Query constructor).
	Doc string `yaml:"doc"`
	// Args selects the argument style of the generated methods of this statement, see ArgsStyle. Empty is auto.
	Args string `yaml:"args"`
	SQL  string `yaml:"sql"`
	// AllowUnfiltered permits an UPDATE or DELETE whose restricting condition can disappear when options of
	// its optional blocks (or of a composed query) are absent (see checkWrites). It is an error on a statement
	// that does not need it.
	AllowUnfiltered bool `yaml:"allow_unfiltered"`
	// ScalarFunctions names the functions ([schema.]name, as the SQL calls them) that the statement's select
	// list calls and that sqlgen cannot know about, user functions above all, declaring that none of them is
	// an aggregate: without it such a statement is never split into chunks (a collection too large for one
	// statement is then an error). sqlgen-verify checks the declaration against the database's catalog. An
	// entry the statement does not need is an error.
	ScalarFunctions []string `yaml:"scalar_functions"`
	// Conds are the conditions of the statement's rows that pipelines can branch on (see CondSpec). They are
	// generated as the methods of <Name>Conds, the only way application code expresses a condition over a column.
	Conds []CondSpec `yaml:"conds"`
}

// Argument styles of the args: key of a statement. The style is a presentation choice of the statement's
// required parameters (those used outside the optional blocks): every statement is compiled and emitted the
// same way, only the signature of its generated methods differs. The parameters of an optional block travel
// in the block's option. A new style is a new constant here plus its case in resolveArgsStyle, and its branch
// where the method signature and the local params value are built (emitStatementCode, buildStreamSignatures,
// emitArgsInit, emitOptionsInit).
const (
	// ArgsAuto (the default) is ArgsPositional.
	ArgsAuto = "auto"
	// ArgsPositional passes each required parameter as a Go argument: q.Name(ctx, a, b, opts...).
	ArgsPositional = "positional"
	// ArgsStruct passes one generated <Name>Params struct: q.Name(ctx, NameParams{A: a, B: b}, opts...).
	ArgsStruct = "struct"
)

// argsStyleList names the accepted values of the args: key, for error messages.
const argsStyleList = ArgsAuto + ", " + ArgsPositional + ", " + ArgsStruct

// resolveArgsStyle turns the args: value of a statement into the concrete style (ArgsPositional or
// ArgsStruct) and rejects unknown values.
func resolveArgsStyle(name, args string) (string, error) {
	switch args {
	case "", ArgsAuto, ArgsPositional:
		return ArgsPositional, nil
	case ArgsStruct:
		return ArgsStruct, nil
	}
	return "", fmt.Errorf("statement %s: unknown args value %q; valid values: %s", name, args, argsStyleList)
}

// Config represents the top-level YAML configuration schema (sqlgen.yaml).
type Config struct {
	PackageName  string          `yaml:"package"`
	Out          string          `yaml:"out"`
	ExtraImports []string        `yaml:"extra_imports"`
	Dialect      string          `yaml:"dialect"`
	Statements   []StatementSpec `yaml:"statements"`

	src *configSource // where ParseYAML read it, for error messages; nil for a Config built in Go
}

// colList formats output columns as "Field GoType, ..." for diagnostics.
func colList(cols []colDef) string {
	parts := make([]string, len(cols))
	for i, c := range cols {
		parts[i] = c.FieldName + " " + c.GoType
	}
	return strings.Join(parts, ", ")
}

// removedYAMLKeys maps configuration keys that no longer exist to what replaces them.
var removedYAMLKeys = map[string]string{
	"params_struct": "args: struct",
}

// ParseYAML strictly decodes a sqlgen YAML configuration using KnownFields(true). Its errors, and those
// of Generate on the returned Config, name the line of the offending key; use ParseYAMLFile to have them name
// the file too.
func ParseYAML(data []byte) (Config, error) {
	return parseConfig("", data)
}

// ParseYAMLFile is ParseYAML of the file at path, which its errors and those of Generate on the returned
// Config name: "path:line: message".
func ParseYAMLFile(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("sqlgen: read %s: %w", path, err)
	}
	return parseConfig(path, data)
}

// GenerateFromYAML parses YAML configuration bytes and generates formatted Go source code.
func GenerateFromYAML(data []byte) ([]byte, error) {
	cfg, err := ParseYAML(data)
	if err != nil {
		return nil, err
	}
	return Generate(cfg)
}

// WriteFileAtomic writes data to targetPath atomically using a temporary file in the same directory.
//
// A symbolic link at targetPath is followed, so the file it points to is replaced and the link survives. An
// existing file keeps its permission bits; a new file gets 0666 filtered by the process umask. The data is
// flushed to disk before the rename, so a crash leaves either the old file or the new one, never a
// truncated one.
func WriteFileAtomic(targetPath string, data []byte) error {
	targetPath = resolveSymlinkTarget(targetPath)
	dir := filepath.Dir(targetPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("sqlgen: create output directory: %w", err)
	}
	tmp, err := createTempFile(dir)
	if err != nil {
		return fmt.Errorf("sqlgen: create temp file: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = os.Remove(tmpName)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("sqlgen: write temp file: %w", err)
	}
	if fi, err := os.Stat(targetPath); err == nil && fi.Mode().IsRegular() {
		if err := tmp.Chmod(fi.Mode().Perm()); err != nil {
			_ = tmp.Close()
			cleanup()
			return fmt.Errorf("sqlgen: chmod temp file: %w", err)
		}
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("sqlgen: sync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return fmt.Errorf("sqlgen: close temp file: %w", err)
	}
	if err := os.Rename(tmpName, targetPath); err != nil {
		cleanup()
		return fmt.Errorf("sqlgen: rename %s: %w", targetPath, err)
	}
	return nil
}

// createTempFile creates a new file with a unique ".sqlgen-*.tmp" name in dir. Unlike os.CreateTemp it asks
// for mode 0666, so the umask (not a hard-coded mode) decides the permissions of a file that is new.
func createTempFile(dir string) (*os.File, error) {
	var lastErr error
	for range 16 {
		name := filepath.Join(dir, ".sqlgen-"+strconv.FormatUint(rand.Uint64(), 36)+".tmp")
		f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o666)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, err
		}
		lastErr = err
	}
	return nil, lastErr
}

// resolveSymlinkTarget returns the path a write to p must replace: p itself unless it is a symbolic link,
// in which case the (possibly not yet existing) file the chain of links ends at.
func resolveSymlinkTarget(p string) string {
	for range 40 {
		fi, err := os.Lstat(p)
		if err != nil || fi.Mode()&os.ModeSymlink == 0 {
			return p
		}
		dest, err := os.Readlink(p)
		if err != nil {
			return p
		}
		if !filepath.IsAbs(dest) {
			dest = filepath.Join(filepath.Dir(p), dest)
		}
		p = dest
	}
	return p
}

// generatedHeader starts every file sqlgen writes.
const generatedHeader = "// Code generated by sqlgen."

// checkOverwritable refuses to replace a file sqlgen did not write: the configuration itself (a mistyped
// -out or out: would otherwise destroy it) or any other non-empty file that lacks the generated-code header
// (hand-written code that happens to share the output name).
func checkOverwritable(outPath, cfgPath string) error {
	fi, err := os.Stat(resolveSymlinkTarget(outPath))
	if err != nil || !fi.Mode().IsRegular() {
		return nil // absent: nothing to protect; not a regular file: the write reports its own error
	}
	if cfgFi, err := os.Stat(cfgPath); err == nil && os.SameFile(fi, cfgFi) {
		return fmt.Errorf("sqlgen: refusing to overwrite the configuration file %s with generated code", outPath)
	}
	if fi.Size() == 0 {
		return nil
	}
	f, err := os.Open(resolveSymlinkTarget(outPath))
	if err != nil {
		return nil
	}
	defer f.Close()
	head := make([]byte, len(generatedHeader))
	n, _ := io.ReadFull(f, head)
	if string(head[:n]) != generatedHeader {
		return fmt.Errorf("sqlgen: refusing to overwrite %s: it was not generated by sqlgen (no %q header); remove it or choose another out path", outPath, generatedHeader)
	}
	return nil
}

// OutputPath returns the file sqlgen writes (and -check compares) for the configuration at cfgPath: the
// override when given, taken as is (relative to the working directory), otherwise cfg.Out, which is relative
// to the directory of the configuration file, defaulting to "sqlgen_gen.go".
func OutputPath(cfgPath string, cfg Config, outOverride string) (string, error) {
	outPath := outOverride
	if outPath == "" {
		outPath = cfg.Out
	}
	if outPath == "" {
		outPath = "sqlgen_gen.go"
	}
	// A configuration written on Windows says `out: gen\x.go`; where the separator is a slash that would
	// silently create a file whose name contains a backslash instead of a file in a directory.
	if filepath.Separator == '/' && strings.Contains(outPath, "\\") {
		err := fmt.Errorf("sqlgen: output path %q contains a backslash; write paths with forward slashes", outPath)
		if outOverride == "" {
			return "", cfg.src.locate(cfg, at(err, "out"))
		}
		return "", err
	}
	if !filepath.IsAbs(outPath) && outOverride == "" {
		outPath = filepath.Join(filepath.Dir(cfgPath), outPath)
	}
	return outPath, nil
}

// GenerateFromYAMLFile reads a YAML file from cfgPath, generates Go source code, and writes it atomically.
func GenerateFromYAMLFile(cfgPath, outOverride string) error {
	cfg, err := ParseYAMLFile(cfgPath)
	if err != nil {
		return err
	}
	src, err := Generate(cfg)
	if err != nil {
		return err
	}
	outPath, err := OutputPath(cfgPath, cfg, outOverride)
	if err != nil {
		return err
	}
	if err := checkOverwritable(outPath, cfgPath); err != nil {
		if outOverride == "" {
			return cfg.src.locate(cfg, at(err, "out"))
		}
		return err
	}
	return WriteFileAtomic(outPath, src)
}

var predeclaredGoTypes = []string{
	"bool", "string",
	"int", "int8", "int16", "int32", "int64",
	"uint", "uint8", "uint16", "uint32", "uint64", "uintptr",
	"byte", "rune",
	"float32", "float64",
	"any",
}

// countScalarPlaceholders returns how many bind arguments the scalar slots of a statement add to every
// execution: one per occurrence, so a parameter that appears three times in the SQL counts three times
// (len(Params) counts it once), and parameters of optional blocks count as if the block were enabled.
func countScalarPlaceholders(slots []slotRef) int {
	n := 0
	for _, sl := range slots {
		switch sl.Kind {
		case genrt.SlotScalar:
			n++
		case genrt.SlotOptBlock:
			if sl.Inner != nil {
				n += countScalarPlaceholders(sl.Inner.Slots)
			}
		}
	}
	return n
}

func isPredeclaredGoType(t string) bool {
	return slices.Contains(predeclaredGoTypes, t)
}

func isOrderableGoType(t string) bool {
	switch t {
	case "int", "int8", "int16", "int32", "int64",
		"uint", "uint8", "uint16", "uint32", "uint64", "uintptr",
		"byte", "rune", "float32", "float64", "string",
		"time.Time", "[]byte", "[]uint8":
		return true
	default:
		return false
	}
}

func levenshtein(a, b string) int {
	la, lb := len(a), len(b)
	if la == 0 {
		return lb
	}
	if lb == 0 {
		return la
	}
	prev := make([]int, lb+1)
	curr := make([]int, lb+1)
	for j := 0; j <= lb; j++ {
		prev[j] = j
	}
	for i := 1; i <= la; i++ {
		curr[0] = i
		for j := 1; j <= lb; j++ {
			cost := 0
			if a[i-1] != b[j-1] {
				cost = 1
			}
			curr[j] = min(
				prev[j]+1,
				min(curr[j-1]+1, prev[j-1]+cost),
			)
		}
		prev, curr = curr, prev
	}
	return prev[lb]
}

func validateGoType(rawType string) error {
	t := strings.TrimSpace(rawType)
	if t == "" {
		return errors.New("empty Go type")
	}
	for {
		if strings.HasPrefix(t, "[]") {
			t = strings.TrimPrefix(t, "[]")
			continue
		}
		if strings.HasPrefix(t, "*") {
			t = strings.TrimPrefix(t, "*")
			continue
		}
		break
	}
	if t == "" {
		return fmt.Errorf("invalid Go type %q", rawType)
	}
	// The blank identifier is an identifier that names no type.
	if dot := strings.IndexByte(t, '.'); dot >= 0 {
		pkg := t[:dot]
		sel := t[dot+1:]
		if !isValidGoIdent(pkg) || !isValidGoIdent(sel) || pkg == "_" || sel == "_" {
			return fmt.Errorf("invalid qualified Go type %q", rawType)
		}
		return nil
	}
	if !isValidGoIdent(t) || t == "_" {
		return fmt.Errorf("invalid Go type identifier %q", rawType)
	}
	first := t[0]
	if first >= 'a' && first <= 'z' {
		if !isPredeclaredGoType(t) {
			best := ""
			bestDist := 999
			for _, cand := range predeclaredGoTypes {
				d := levenshtein(t, cand)
				if d < bestDist {
					bestDist = d
					best = cand
				}
			}
			if best != "" && bestDist <= 3 {
				return fmt.Errorf("unknown Go predeclared type %q (did you mean %q?)", t, best)
			}
			return fmt.Errorf("unknown Go predeclared type %q", t)
		}
	}
	return nil
}

func isNullableGoType(t string) bool {
	trimmed := strings.TrimSpace(t)
	if strings.HasPrefix(trimmed, "*") || strings.HasPrefix(trimmed, "[]") {
		return true
	}
	if strings.HasPrefix(trimmed, "sql.Null") {
		return true
	}
	return false
}

func isValidGoIdent(s string) bool {
	if s == "" || token.Lookup(s).IsKeyword() {
		return false
	}
	for i, r := range s {
		if i == 0 {
			if !unicode.IsLetter(r) && r != '_' {
				return false
			}
		} else {
			if !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' {
				return false
			}
		}
	}
	return true
}

var commonInitialisms = map[string]string{
	"id":    "ID",
	"ids":   "IDs",
	"sku":   "SKU",
	"skus":  "SKUs",
	"url":   "URL",
	"urls":  "URLs",
	"uri":   "URI",
	"uuid":  "UUID",
	"uuids": "UUIDs",
	"sql":   "SQL",
	"api":   "API",
	"http":  "HTTP",
	"https": "HTTPS",
	"ip":    "IP",
	"json":  "JSON",
	"xml":   "XML",
	"html":  "HTML",
	"cpu":   "CPU",
}

func splitIdentWords(s string) []string {
	var words []string
	for _, part := range strings.Split(s, "_") {
		if part == "" {
			continue
		}
		runes := []rune(part)
		start := 0
		for i := 1; i < len(runes); i++ {
			prev := runes[i-1]
			curr := runes[i]
			if unicode.IsLower(prev) && unicode.IsUpper(curr) {
				words = append(words, string(runes[start:i]))
				start = i
			} else if unicode.IsUpper(prev) && unicode.IsUpper(curr) && i+1 < len(runes) && unicode.IsLower(runes[i+1]) {
				if curr == 'S' || (runes[i+1] == 's' && (i+2 == len(runes) || unicode.IsUpper(runes[i+2]))) {
					continue
				}
				words = append(words, string(runes[start:i]))
				start = i
			}
		}
		words = append(words, string(runes[start:]))
	}
	return words
}

func toGoFieldName(s string) string {
	words := splitIdentWords(s)
	if len(words) == 0 {
		return "Field"
	}
	var buf []byte
	for _, w := range words {
		low := strings.ToLower(w)
		if initCap, ok := commonInitialisms[low]; ok {
			buf = append(buf, initCap...)
		} else {
			runes := []rune(low)
			runes[0] = unicode.ToUpper(runes[0])
			buf = append(buf, string(runes)...)
		}
	}
	out := string(buf)
	if !unicode.IsLetter(rune(out[0])) && out[0] != '_' {
		out = "F" + out
	}
	return out
}

func toGoParamName(s string) string {
	words := splitIdentWords(s)
	if len(words) == 0 {
		return "param"
	}
	var buf []byte
	for i, w := range words {
		low := strings.ToLower(w)
		if i == 0 {
			buf = append(buf, low...)
			continue
		}
		if initCap, ok := commonInitialisms[low]; ok {
			buf = append(buf, initCap...)
		} else {
			runes := []rune(low)
			runes[0] = unicode.ToUpper(runes[0])
			buf = append(buf, string(runes)...)
		}
	}
	out := string(buf)
	if token.Lookup(out).IsKeyword() || reservedParamNames[out] {
		out += "Param"
	}
	return out
}

// reservedParamNames are identifiers a generated function declares or uses in its own scope: a SQL
// parameter with one of these names becomes a Go parameter that would redeclare or shadow it (for
// example `:in:string` vs the generated `in := genrt.RenderInput{}`). TestReservedNamesCoverGeneratedLocals
// derives the locals from real generated code, so this list cannot silently go stale.
var reservedParamNames = func() map[string]bool {
	m := map[string]bool{}
	for _, n := range strings.Fields(`
		_ selectCols sqlDialect sqlEngine approxArgs argBuf padLimit autoTx batchRes bufPtr chunk chunkBytes chunkCap chunkP chunkRows chunkSize colMask cp d0 d1
		dst eFn effMask elems err expandErr firstChunk flagMask flushChunk hasSeek i idx idxBuf in item j k maxRows call
		offset orderKey orderSpec out p r res row rs run scan scanBuf scanCount scanDest scanSlice shapeLens shapeTag
		sliceLensBuf sortedIdx sqlRow sqlRows sub subsBuf tFn targetQ tc totalRows tupleLensBuf txQ v vk
		yield zero
		ctx q pl fn seq fut pa slot opts args optErr bfwd
		sql sqlgen genrt context iter slices sync atomic time json big netip url driver errors strconv
		append cap clear close complete copy delete imag len make max min new panic print println real recover
		any bool byte comparable complex128 complex64 error float32 float64 int int16 int32 int64 int8 rune string
		uint uint16 uint32 uint64 uint8 uintptr true false iota nil`) {
		m[n] = true
	}
	return m
}()

// reservedTypeNames are package-level names every generated file declares; a result_type or tuple struct
// with one of these names would redeclare it. reservedStatementNames are the methods generated on
// *Queries and *Pipeline.
// TestReservedNamesCoverGeneratedDeclarations checks both against real generated output.
var (
	reservedTypeNames      = setOf("New", "Pipeline", "Queries", "WrapPipeline")
	reservedStatementNames = setOf("CacheStats", "Close", "If", "InTx", "Pipeline", "PipelineTx",
		"WithPrepared", "WithTx", "Tx", "Abort", "Flush", "Runtime", "Try")
)

func setOf(names ...string) map[string]bool {
	m := make(map[string]bool, len(names))
	for _, n := range names {
		m[n] = true
	}
	return m
}

func lowerFirstIdent(s string) string {
	if s == "" {
		return "v"
	}
	runes := []rune(s)
	runes[0] = unicode.ToLower(runes[0])
	return string(runes)
}

type paramKind uint8

const (
	paramScalar paramKind = iota
	paramSlice
	paramTupleSlice
	paramSubquery
	paramOrder
	paramSeek
)

type tupleFieldDef struct {
	RawName   string
	FieldName string
	GoType    string
	HasSort   bool
	Desc      bool
}

type tupleStructDef struct {
	Name     string
	Fields   []tupleFieldDef
	Segments []string
	HasSort  bool
}

type paramDef struct {
	RawName    string
	FieldName  string
	ParamName  string
	Kind       paramKind
	GoType     string
	ElemGoType string
	Tuple      *tupleStructDef
	HasSort    bool
	Desc       bool
	InOptBlock bool
	// blockSet holds the bits of the optional blocks the parameter appears in. Block is the bit of the block
	// that owns it (it is used nowhere else, so the block's option carries it), or -1 for a required one.
	blockSet uint64
	Block    int
	// IsArg: declared :name:Arg[T] (GoType is T). The statement's Pipeline method takes a sqlgen.Arg[T]
	// for it, a plain value or one forwarded from an earlier pipeline operation; every other method T.
	IsArg bool
}

type colDef struct {
	RawName   string
	FieldName string
	GoType    string
	SQLExpr   string
	CondBlock string
	UncondIdx int
}

// blockDef is an optional block {?Name: ...} of a statement: Name is its option constructor, Bit its bit in the
// block mask of a call.
type blockDef struct {
	Name string
	Bit  uint8
}

type slotRef struct {
	Kind     genrt.SlotKind
	ParamIdx int
	FlagBit  uint8
	Tuple    *tupleStructDef
	Inner    *parsedBlock
	// InList: a 1D slice that is provably the whole list of an IN (...) / NOT IN (...) (sliceContext), where
	// duplicates change nothing, so the generated code pads it (genrt.PadLen). A slice whose context could not
	// be judged is sent as it is.
	InList bool
}

// sentLen is the Go expression of the number of elements the 1D slice slot sl sends for the slice acc: its
// length, padded (genrt.PadLen) to at most limit when it is an IN list.
func (sl slotRef) sentLen(acc, limit string) string {
	if !sl.InList {
		return "len(" + acc + ")"
	}
	return fmt.Sprintf("genrt.PadLen(len(%s), %s)", acc, limit)
}

type parsedBlock struct {
	Segments  []string
	Slots     []slotRef
	NumSlices int
	NumTuples int
	NumSubs   int
}

type orderColRef struct {
	RawRef    string
	ColIdx    int
	FieldName string
	GoType    string
}

type compiledStmt struct {
	ID           uint32
	Name         string
	Doc          string // normalizeDoc of the statement's doc: key; empty when there is none
	Pkg          string // the name of the generated package (the package: key), for the descriptor's diagnostics
	Kind         QueryKind
	StmtVerb     genrt.StmtVerb
	HasReturning bool
	TopOrderBy   bool
	// SortKeys / SortKeyMods: see genrt.QueryDescriptor.SortKeys (stmtParser.sortKeys).
	SortKeys     []string
	SortKeyMods  []string
	RowTypeName  string
	ScalarResult bool
	StructArgs   bool // args style is ArgsStruct; false is ArgsPositional
	// SelectCols reports whether the statement has the row projection (SelectCols mask / variadic selectCols).
	SelectCols bool
	// ForcedCols are the SelectCols bits that every non-zero mask also selects (see forcedColBits).
	ForcedCols uint64
	CanBatch   bool
	CanStream  bool
	// Decomposable reports whether a CanBatch statement may be chunked: its result is the concatenation
	// of the per-chunk results (see decomposable). A non-decomposable one never chunks: a collection that
	// does not fit one statement is sqlgen.ErrCollectionTooLarge, and it has no Stream form.
	Decomposable bool
	// ChunkCalls are the function calls of a decomposable SELECT's select list, for sqlgen-verify.
	ChunkCalls []plan.Call
	dialect    string // the dialect: key
	// NotDecomposableWhy is the reason a CanBatch statement is not decomposable (for diagnostics/docs).
	NotDecomposableWhy string
	BatchParamIdx      int
	// ValuesParamIdx is the parameter index of the multi-row VALUES tuple slice of an INSERT
	// (INSERT ... VALUES :rows:[]T(...)), or -1. An empty collection there is a no-op, see the X5 rule in
	// DOCS: it is the only place where emptiness means "nothing to do" instead of an invalid statement.
	ValuesParamIdx int
	BatchIsTuple   bool
	ScalarParamCnt int
	BatchArity     int
	MaxRowsPerStmt int
	IsStatic       bool
	StaticSQL      string
	lx             sqlLexer // the lexical reading of the statement's dialect
	// HasArgs: some parameter is declared :name:Arg[T] (see paramDef.IsArg).
	HasArgs bool
	// Dollar: the statement is generated for the $N dialect.
	Dollar bool
	// With: the top-level WITH clause of a statement generated for PostgreSQL or CockroachDB (see analyzeWith).
	With withSplit
	// ungatable: why the parser found no sound place for the statement's gates (see gateShape).
	ungatable genrt.Ungatable

	Root           parsedBlock
	SelectColExprs []string
	Params         []paramDef
	Cols           []colDef
	UncondCols     []colDef
	CondCols       []colDef
	Blocks         []blockDef
	OrderCols      []orderColRef
	// SeekExprs: the SQL each OrderCols entry stands for in the WHERE clause of sqlgen.Seek (seekExprs).
	SeekExprs []string
	// OrderSQL: what ORDER BY writes for each OrderCols entry (orderSQL).
	OrderSQL    []string
	HasOrder    bool
	HasSeek     bool
	TotalSlices int
	TotalTuples int
	TotalSubs   int
	// Conds are the compiled conds: of the statement (compileConds).
	Conds []compiledCond
}

// stmtDialect tells the statement compiler which engine it is generating for. The zero value (used by
// the SQL-only parser tests) disables every dialect-dependent diagnostic.
type stmtDialect struct {
	known  bool
	style  genrt.Dialect
	family string // the dialect name
}

// parseDialect validates the dialect: key, which is required, and returns the engine's placeholder style.
func parseDialect(name string) (genrt.Dialect, error) {
	if name == "" {
		return 0, fmt.Errorf("sqlgen: dialect is required; set dialect: to one of %s", dialectList)
	}
	style, ok := engineStyle[name]
	if !ok {
		return 0, fmt.Errorf("sqlgen: unsupported dialect %q (valid dialects: %s)", name, dialectList)
	}
	return style, nil
}

var sliceContextRE = regexp.MustCompile(`(?is)\bin\s*\(\s*$`)

// sliceContext reports whether a 1D slice parameter may sit between the SQL text seg and span[next:] (ok): it
// expands to a comma-separated list of placeholders, which only an IN (...) / NOT IN (...) list accepts
// (`x = :x:[]int64` would render `x = ?, ?`), and whether it provably is that whole list (inList). An empty
// seg (the previous token was another parameter or block) cannot be judged: it is accepted, not inList.
func sliceContext(seg []byte, span string, next int) (ok, inList bool) {
	if len(bytes.TrimSpace(seg)) == 0 {
		return true, false
	}
	inList = sliceContextRE.Match(seg) && strings.HasPrefix(strings.TrimLeft(span[next:], " \t\r\n"), ")")
	return inList, inList
}

var tupleSliceContextRE = regexp.MustCompile(`(?is)(\bin\s*\(|\bvalues)\s*$`)

func sliceContextErr(stmt, ident, goType string) error {
	return fmt.Errorf("statement %s: slice parameter :%s:%s is only valid as the whole list of IN (...) / NOT IN (...): it expands to a comma-separated list of placeholders (for a single value use a scalar type, e.g. :%s:%s)", stmt, ident, goType, ident, strings.TrimPrefix(goType, "[]"))
}

// tupleSliceContextOK reports whether a tuple slice parameter may follow the SQL text seg: it expands to a
// comma-separated list of parenthesised rows, which only VALUES and IN (...) accept. An empty seg (the
// previous token was another parameter or block) cannot be judged and is accepted.
func tupleSliceContextOK(seg []byte) bool {
	if len(bytes.TrimSpace(seg)) == 0 {
		return true
	}
	return tupleSliceContextRE.Match(seg)
}

func isIdentStartByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_'
}

func isIdentContByte(b byte) bool {
	return isIdentStartByte(b) || (b >= '0' && b <= '9')
}

func isSpaceByte(b byte) bool {
	return b == ' ' || b == '\t' || b == '\r' || b == '\n'
}

// selectGuardWords are the words of the main SELECT where its HAVING guard goes: its own HAVING, or the
// first clause that follows the place of one.
var selectGuardWords = map[string]bool{
	"having": true, "window": true, "order": true, "limit": true, "offset": true, "fetch": true, "for": true,
	"lock": true, "union": true, "intersect": true, "except": true,
}

// OFFSET and FETCH (a clause without LIMIT on MariaDB) are not reserved by MySQL, so a column may be named
// so: they place no guard, the statement is wrapped instead (or runs sequentially when ordered).

var projectionTerminators = map[string]bool{
	"from":      true,
	"into":      true,
	"where":     true,
	"group":     true,
	"having":    true,
	"window":    true,
	"order":     true,
	"limit":     true,
	"offset":    true,
	"fetch":     true,
	"for":       true,
	"union":     true,
	"intersect": true,
	"except":    true,
}

// findConditionalBlockClose returns the offset of the '}' that closes the optional block whose body starts
// at s[bodyStart].
func findConditionalBlockClose(lx sqlLexer, s string, bodyStart int) (int, error) {
	for i := bodyStart; i < len(s); {
		if end, kind, err := lx.token(s, i); err != nil {
			return -1, fmt.Errorf("inside conditional block: %w", err)
		} else if kind != tokNone {
			i = end
			continue
		}
		if s[i] == '{' && i+1 < len(s) && s[i+1] == '?' {
			return -1, errors.New("nested conditional {?...} blocks are not allowed")
		}
		if s[i] == '}' {
			return i, nil
		}
		i++
	}
	return -1, errors.New("unclosed conditional {?...} block")
}

func isEndOfProjectionItem(lx sqlLexer, span string, pos int) bool {
	i := pos
	for i < len(span) {
		if isSpaceByte(span[i]) {
			i++
			continue
		}
		if end, kind, _ := lx.token(span, i); kind == tokComment {
			i = end // a comment the statement parser refuses is reported when it gets there
			continue
		}
		if span[i] == '{' && i+1 < len(span) && span[i+1] == '?' {
			closeBrace, err := findConditionalBlockClose(lx, span, i+2)
			if err != nil {
				return false
			}
			i = closeBrace + 1
			continue
		}
		break
	}
	if i >= len(span) || span[i] == ',' {
		return true
	}
	if isIdentStartByte(span[i]) {
		wEnd := i + 1
		for wEnd < len(span) && isIdentContByte(span[wEnd]) {
			wEnd++
		}
		if wEnd < len(span) && span[wEnd] == ':' {
			return false
		}
		w := strings.ToLower(span[i:wEnd])
		return projectionTerminators[w]
	}
	return false
}

func scanGoType(s string, pos int) (goType string, nextPos int, ok bool) {
	i := pos
	for i < len(s) {
		if strings.HasPrefix(s[i:], "[]") {
			i += 2
			continue
		}
		if s[i] == '*' {
			i++
			continue
		}
		break
	}
	if i >= len(s) || !isIdentStartByte(s[i]) {
		return "", pos, false
	}
	id1End := i + 1
	for id1End < len(s) && isIdentContByte(s[id1End]) {
		id1End++
	}
	end := id1End
	if end < len(s) && s[end] == '.' && !strings.HasPrefix(s[end:], "...") {
		if end+1 < len(s) && isIdentStartByte(s[end+1]) {
			id2End := end + 2
			for id2End < len(s) && isIdentContByte(s[id2End]) {
				id2End++
			}
			end = id2End
		} else {
			return "", pos, false
		}
	}
	return s[pos:end], end, true
}

// scanOptionalSortModifier checks if s[pos:] has horizontal whitespace followed by ASC or DESC.
func scanOptionalSortModifier(s string, pos int) (hasSort bool, desc bool, nextPos int) {
	i := pos
	for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
		i++
	}
	if i == pos || i >= len(s) || !isIdentStartByte(s[i]) {
		return false, false, pos
	}
	wEnd := i + 1
	for wEnd < len(s) && isIdentContByte(s[wEnd]) {
		wEnd++
	}
	if wEnd < len(s) && s[wEnd] == ':' {
		return false, false, pos
	}
	word := strings.ToLower(s[i:wEnd])
	if word != "asc" && word != "desc" {
		return false, false, pos
	}
	return true, word == "desc", wEnd
}

// scanOptionalTypecastSuffix scans an optional PostgreSQL ::type[(...)] suffix starting at s[pos:].
func scanOptionalTypecastSuffix(s string, pos int) (suffix string, nextPos int) {
	if pos+2 >= len(s) || s[pos] != ':' || s[pos+1] != ':' || !isIdentStartByte(s[pos+2]) {
		return "", pos
	}
	end := pos + 3
	for end < len(s) && isIdentContByte(s[end]) {
		end++
	}
	if end < len(s) && s[end] == '(' {
		closeParen := strings.IndexByte(s[end:], ')')
		if closeParen > 0 {
			end += closeParen + 1
		}
	}
	if strings.HasPrefix(s[end:], "[]") {
		end += 2
	}
	return s[pos:end], end
}

// normalizeScalarOrSliceType classifies a declared parameter type: a []T (other than []byte, which is a
// scalar) is a slice of T, anything else a scalar.
func normalizeScalarOrSliceType(rawType string) (isSlice bool, fullGoType string, elemGoType string, err error) {
	t := strings.TrimSpace(rawType)
	if err := validateGoType(t); err != nil {
		return false, "", "", err
	}
	if t == "[]byte" || t == "[]uint8" {
		return false, t, "", nil
	}
	if elem, ok := strings.CutPrefix(t, "[]"); ok {
		return true, t, elem, nil
	}
	return false, t, "", nil
}

func findMatchingParen(lx sqlLexer, s string, openPos int) (int, error) {
	depth := 1
	for i := openPos + 1; i < len(s); {
		if end, kind, err := lx.token(s, i); err != nil {
			return -1, fmt.Errorf("inside parentheses: %w", err)
		} else if kind != tokNone {
			i = end
			continue
		}
		if s[i] == '(' {
			depth++
		} else if s[i] == ')' {
			depth--
			if depth == 0 {
				return i, nil
			}
		}
		i++
	}
	return -1, errors.New("unclosed parenthesis")
}

func parseTupleBody(lx sqlLexer, structName, body string) (*tupleStructDef, error) {
	if !isValidGoIdent(structName) {
		return nil, fmt.Errorf("invalid tuple struct name %q", structName)
	}
	if !token.IsExported(structName) {
		return nil, fmt.Errorf("tuple struct name %q must be an exported Go identifier (start with an upper-case letter): the generated file declares unexported names of its own", structName)
	}
	if reservedTypeNames[structName] {
		return nil, fmt.Errorf("tuple struct name %q collides with a type or function declared in every generated file; rename it", structName)
	}
	td := &tupleStructDef{
		Name: structName,
	}
	var seg []byte
	seenFields := make(map[string]bool)
	i := 0
	for i < len(body) {
		ch := body[i]
		if end, kind, err := lx.token(body, i); err != nil {
			return nil, fmt.Errorf("tuple body: %w", err)
		} else if kind != tokNone {
			if kind == tokComment && lx.fam == lexMySQL && body[i] == '/' {
				if _, runs := mysqlExecutableBody(body[i+2 : end-2]); runs && body[i+2] != '+' {
					return nil, fmt.Errorf("tuple %s: an executable comment (/*! ... */) is not allowed in a tuple template: it is SQL the rows' placement does not read", structName)
				}
			}
			seg = append(seg, body[i:end]...)
			if kind == tokComment && body[i] != '/' && end == len(body) {
				// A line comment is copied verbatim (SPEC 4.1) and always terminated, so a comment at the very
				// end of the body cannot swallow the ")" that closes each rendered row.
				seg = append(seg, '\n')
			}
			i = end
			continue
		}
		if ch == ';' {
			return nil, fmt.Errorf("tuple %s: ';' is not allowed in a tuple template: a statement is one SQL statement", structName)
		}
		if ch == ':' && i+1 < len(body) && (body[i+1] == ':' || body[i+1] == '=') {
			seg = append(seg, body[i:i+2]...)
			i += 2
			continue
		}
		if ch == ':' && i+1 < len(body) && isIdentStartByte(body[i+1]) {
			// Every placeholder of a row is a field of the tuple: a statement parameter here would be bound
			// once per row and is not supported.
			wEnd := i + 2
			for wEnd < len(body) && isIdentContByte(body[wEnd]) {
				wEnd++
			}
			return nil, fmt.Errorf("parameter %q inside the tuple template of %s: a tuple template holds only fields (Name:Type) and literal SQL; make it a field (%s:Type) and set it in every row", body[i:wEnd], structName, toGoFieldName(body[i+1:wEnd]))
		}
		if isIdentStartByte(ch) && (i == 0 || !isIdentContByte(body[i-1])) {
			wEnd := i + 1
			for wEnd < len(body) && isIdentContByte(body[wEnd]) {
				wEnd++
			}
			ident := body[i:wEnd]
			if wEnd < len(body) && body[wEnd] == ':' && (wEnd+1 >= len(body) || (body[wEnd+1] != ':' && body[wEnd+1] != '=')) {
				goType, nextPos, ok := scanGoType(body, wEnd+1)
				if !ok || strings.HasPrefix(body[nextPos:], "...") {
					return nil, fmt.Errorf("invalid tuple field type annotation for %q in %s", ident, structName)
				}
				if nextPos < len(body) && body[nextPos] == '[' {
					return nil, fmt.Errorf("tuple %s field %q: %s[...] is not a tuple field type (Arg[T] is only for a scalar parameter :name:Arg[T])", structName, ident, goType)
				}
				if err := validateGoType(goType); err != nil {
					return nil, fmt.Errorf("tuple %s field %q: %w", structName, ident, err)
				}
				if strings.HasPrefix(goType, "[]") && goType != "[]byte" && goType != "[]uint8" {
					return nil, fmt.Errorf("tuple %s field %q cannot be slice type %q", structName, ident, goType)
				}
				fieldName := toGoFieldName(ident)
				if seenFields[fieldName] {
					return nil, fmt.Errorf("duplicate field %q in tuple struct %s", fieldName, structName)
				}
				seenFields[fieldName] = true

				// Check for optional ::typecast suffix and optional ASC / DESC modifier
				castSuffix, afterCast := scanOptionalTypecastSuffix(body, nextPos)
				hasSort, desc, afterSort := scanOptionalSortModifier(body, afterCast)
				if hasSort {
					if !isOrderableGoType(goType) {
						return nil, fmt.Errorf("tuple %s field %q of type %q is not orderable for ASC/DESC presorting", structName, ident, goType)
					}
					td.HasSort = true
					nextPos = afterSort
				} else {
					nextPos = afterCast
				}

				td.Segments = append(td.Segments, string(seg))
				seg = seg[:0]
				if castSuffix != "" {
					seg = append(seg, castSuffix...)
				}
				td.Fields = append(td.Fields, tupleFieldDef{
					RawName:   ident,
					FieldName: fieldName,
					GoType:    goType,
					HasSort:   hasSort,
					Desc:      desc,
				})
				i = nextPos
				continue
			}
			seg = append(seg, ident...)
			i = wEnd
			continue
		}
		seg = append(seg, ch)
		i++
	}
	td.Segments = append(td.Segments, string(seg))
	if len(td.Fields) == 0 {
		return nil, fmt.Errorf("tuple struct %s must contain at least one Field:Type annotation", structName)
	}
	return td, nil
}

type stmtParser struct {
	spec          StatementSpec
	prevWordLow   string // previous plain SQL word, lower-cased (for IS [NOT] DISTINCT FROM)
	paramsByCanon map[string]int
	blocksByName  map[string]uint8
	rawOrderCols  []string
	inOptBlock    bool
	currentBlock  string
	currentBit    uint8

	parenDepth   int
	bracketDepth int
	// queryParens holds, per open parenthesis, whether it opens a query (a derived table, CTE, subquery);
	// queryDepth counts the true ones. topClause is the last clause word of the statement's own level
	// (seekClauseWords). Both place sqlgen.Seek: a condition of the outermost WHERE or HAVING.
	queryParens  []bool
	queryDepth   int
	topClause    string
	seenMainSel  bool
	inProjection bool

	// The gates of a write (genrt.Ungatable): verbKnown once the statement's verb is decided, inWithList while
	// the leading WITH list (the only words before the verb) is read; hasTopWhere / needBranchGuardClose place an
	// UPDATE's or DELETE's gates in its WHERE; pastRowList once an INSERT is past the place of its VALUES row list
	// (the list was read, or the rows come from SELECT, SET, TABLE or DEFAULT VALUES: a later VALUES is not the
	// row list), inSingleInsertValues inside a one-row list.
	verbKnown            bool
	inWithList           bool
	hasTopWhere          bool
	needBranchGuardClose bool
	pastRowList          bool
	inSingleInsertValues bool

	// projTop: the output column list being parsed (inProjection) is the statement's own, at the top level
	// and outside any optional block; colPredSlot: its SlotColPreds was emitted; selDistinct / compound:
	// the main SELECT is DISTINCT, the statement has a top-level UNION / INTERSECT / EXCEPT (no condition
	// column can be added to either: the slot is removed again).
	projTop     bool
	colPredSlot bool
	selDistinct bool
	compound    bool
	// distinctOn: the main SELECT is DISTINCT ON (...); topCompound: the UNION / INTERSECT / EXCEPT is the
	// statement's own (outside any parentheses), not one of a subquery. Neither a plain DISTINCT (it would
	// keep other rows) nor such a compound statement (only its first SELECT would be projected) gets a
	// SelectCols projection; nor does one that names an output column by position (refersByPosition) or
	// whose first column starts with a select modifier (startsWithSelectModifier).
	distinctOn  bool
	topCompound bool

	// The HAVING guard of the main SELECT (SlotSelectGuard*, see genrt.SlotSelectGuardHaving):
	// selGuardDone once placed, selGuardClose while a HAVING of the statement's own is open, selGuardBad
	// when it cannot be placed reliably (a HAVING or a later clause inside an optional block): the slots
	// are removed again, as for a compound statement.
	selGuardDone  bool
	selGuardClose bool
	selGuardBad   bool

	projActive        bool
	projStartSegIdx   int
	projStartByteIdx  int
	projEndSegIdx     int
	projEndByteIdx    int
	projItemStartSeg  int
	projItemStartByte int
	projHasParamSlot  bool
	projHasOptBlock   bool

	cs *compiledStmt
	sd stmtDialect
	lx sqlLexer
}

// checkInsertTail records (compiledStmt.ungatable) that what follows an INSERT's VALUES list at pos cannot follow
// it in the gated form, INSERT ... SELECT ... WHERE <gates>, as well: only nothing, ON (ON CONFLICT, ON DUPLICATE
// KEY UPDATE) or RETURNING can; not a row alias (VALUES (...) AS new) nor an optional block.
func (p *stmtParser) checkInsertTail(span string, pos int, seg []byte) []byte {
	if pos < len(span) && !isSpaceByte(span[pos]) {
		seg = append(seg, ' ') // the gated form ends in a value: "...=1ON DUPLICATE" would read as one word
	}
	if pos = p.lx.skipBlank(span, pos); pos == len(span) || followedBy(span, pos, "on") || followedBy(span, pos, "returning") {
		return seg
	}
	if p.cs.ungatable == genrt.GateOK {
		p.cs.ungatable = genrt.UngatableInsertTail
	}
	return seg
}

// insertRowSourceWords start, at an INSERT's top level, rows that are not one VALUES list (a query, MySQL's SET,
// DEFAULT VALUES): a VALUES after one of them is not the row list.
var insertRowSourceWords = map[string]bool{
	"select": true, "with": true, "table": true, "union": true, "intersect": true, "except": true, "set": true,
	"default": true,
}

// startsQuery reports whether the text at pos (inside a parenthesis), after white space, comments and further
// opening parentheses, starts a query: SELECT, WITH, VALUES or TABLE.
// seekClauseWords are the words that start a clause of a statement's own level, as sqlgen.Seek placement reads
// them (topClause). FROM is not one: IS DISTINCT FROM is a WHERE condition, and the FROM clause has no conditions
// of its own besides ON / USING.
var seekClauseWords = map[string]bool{
	"select": true, "on": true, "using": true, "where": true, "group": true, "having": true, "window": true,
	"qualify": true, "order": true, "limit": true, "set": true, "returning": true, "values": true,
	"union": true, "intersect": true, "except": true,
}

func startsQuery(lx sqlLexer, span string, pos int) bool {
	for {
		pos = lx.skipBlank(span, pos)
		if pos >= len(span) || span[pos] != '(' {
			break
		}
		pos++
	}
	for _, w := range [...]string{"select", "with", "values", "table"} {
		if followedBy(span, pos, w) {
			return true
		}
	}
	return false
}

// followedBy reports whether the text at pos, after white space, is word (a keyword, matched without case and
// not as the prefix of a longer name) or, for "(", that parenthesis.
func followedBy(span string, pos int, word string) bool {
	for pos < len(span) && isSpaceByte(span[pos]) {
		pos++
	}
	if word == "(" {
		return pos < len(span) && span[pos] == '('
	}
	end := pos + len(word)
	return end <= len(span) && strings.EqualFold(span[pos:end], word) && (end == len(span) || !isIdentContByte(span[end]))
}

// removeSlotKind removes every slot of kind from blk (top level), joining the segments around it. Only
// for slots that consume no argument.
func removeSlotKind(blk *parsedBlock, kind genrt.SlotKind) {
	for i := 0; i < len(blk.Slots); i++ {
		if blk.Slots[i].Kind != kind {
			continue
		}
		blk.Segments[i] += blk.Segments[i+1]
		blk.Segments = append(blk.Segments[:i+1], blk.Segments[i+2:]...)
		blk.Slots = append(blk.Slots[:i], blk.Slots[i+1:]...)
		i--
	}
}

// stmtScopedParamName is toGoParamName plus the package-level identifiers generated for statement stmt: a
// parameter named like one of them (a statement Foo with a parameter descFoo) would shadow it inside the
// statement's own methods and stop the file from compiling.
func stmtScopedParamName(stmt, rawName string) string {
	n := toGoParamName(rawName)
	switch n {
	case "desc" + stmt, "stmtID" + stmt, "params" + stmt, "compute" + stmt + "Key",
		"expand" + stmt + "Params", "expand" + stmt + "Args", "scan" + stmt + "Row",
		"newParams" + stmt, "newPipelineParams" + stmt:
		return n + "Param"
	}
	return n
}

// paramKey is what makes two names one Go parameter: their words, whatever their case and separators (:userId
// and :user_id are both userID, so a statement may use only one of them: declaredParam). (The Go name may carry a
// suffix, which must not make :opts and :opts_param one.)
func paramKey(rawName string) string {
	return strings.ToLower(strings.Join(splitIdentWords(rawName), ""))
}

// nameStart returns where the name that ends at span[end] starts: the run of identifier and non-ASCII bytes.
func nameStart(span string, end int) int {
	for end > 0 && (span[end-1] >= utf8.RuneSelf || isIdentContByte(span[end-1])) {
		end--
	}
	return end
}

// nonASCIINameErr refuses the annotated name span[start:end], which has a non-ASCII letter: a parameter when a
// colon precedes it, else an output column (of type typ).
func (p *stmtParser) nonASCIINameErr(span string, start, end int, typ string) error {
	const rule = "a name with a type annotation must be an ASCII identifier (letters, digits and _)"
	if start > 0 && span[start-1] == ':' {
		return fmt.Errorf("statement %s: parameter %q: %s; rename it", p.spec.Name, span[start-1:end], rule)
	}
	return fmt.Errorf("statement %s: output column %q: %s; write an ASCII alias (AS name:%s)", p.spec.Name, span[start:end], rule, typ)
}

// declaredParam returns the parameter rawName refers to, if it is declared. Two spellings of one key (:userId and
// :user_id) would be one Go parameter, so one value bound to what reads as two: refused.
func (p *stmtParser) declaredParam(rawName string) (idx int, exists bool, err error) {
	idx, exists = p.paramsByCanon[paramKey(rawName)]
	if !exists {
		return 0, false, nil
	}
	if first := p.cs.Params[idx]; first.RawName != rawName {
		return 0, false, fmt.Errorf("statement %s: :%s and :%s are two spellings of the parameter %s; spell it the same way at every use, or give two values two names", p.spec.Name, first.RawName, rawName, first.ParamName)
	}
	return idx, true, nil
}

func (p *stmtParser) addOrGetParam(rawName string, kind paramKind, goType, elemGoType string, tuple *tupleStructDef, hasSort, desc, isArg bool) (int, error) {
	idx, exists, err := p.declaredParam(rawName)
	if err != nil {
		return -1, err
	}
	if exists {
		existing := &p.cs.Params[idx]
		if existing.Kind != kind || existing.GoType != goType {
			return -1, fmt.Errorf("statement %s: parameter %q redeclared with conflicting types (%s vs %s)", p.spec.Name, rawName, existing.GoType, goType)
		}
		if existing.IsArg != isArg {
			return -1, fmt.Errorf("statement %s: parameter %q is declared both as Arg[%s] and as a plain %s; declare it :%s:Arg[%s] at every occurrence", p.spec.Name, rawName, goType, goType, rawName, goType)
		}
		if existing.HasSort && hasSort && existing.Desc != desc {
			return -1, fmt.Errorf("statement %s: parameter %q redeclared with conflicting sort directions", p.spec.Name, rawName)
		}
		if hasSort {
			existing.HasSort = true
			existing.Desc = desc
		}
		p.noteUse(idx)
		return idx, nil
	}
	if hasSort && kind != paramTupleSlice {
		targetType := elemGoType
		if targetType == "" {
			targetType = goType
		}
		if !isOrderableGoType(targetType) {
			return -1, fmt.Errorf("statement %s: parameter %q of type %q is not orderable for ASC/DESC presorting", p.spec.Name, rawName, targetType)
		}
	}
	fieldName := toGoFieldName(rawName)
	paramName := stmtScopedParamName(p.spec.Name, rawName)
	for slices.ContainsFunc(p.cs.Params, func(other paramDef) bool { return other.ParamName == paramName }) {
		paramName += "Param"
	}
	idx = len(p.cs.Params)
	p.cs.Params = append(p.cs.Params, paramDef{
		RawName:    rawName,
		FieldName:  fieldName,
		ParamName:  paramName,
		Kind:       kind,
		GoType:     goType,
		ElemGoType: elemGoType,
		Tuple:      tuple,
		HasSort:    hasSort,
		Desc:       desc,
		InOptBlock: p.inOptBlock,
		IsArg:      isArg,
		Block:      -1,
	})
	if p.inOptBlock {
		p.cs.Params[idx].blockSet = 1 << p.currentBit
	}
	p.paramsByCanon[paramKey(rawName)] = idx
	return idx, nil
}

// noteUse records where a parameter that was already declared is used again: outside the optional blocks, or
// in which of them.
func (p *stmtParser) noteUse(idx int) {
	if !p.inOptBlock {
		p.cs.Params[idx].InOptBlock = false
	} else {
		p.cs.Params[idx].blockSet |= 1 << p.currentBit
	}
}

// findMatchingBracket returns the index of the ']' that closes the '[' at s[open].
func findMatchingBracket(s string, open int) (int, error) {
	depth := 0
	for i := open; i < len(s); i++ {
		switch s[i] {
		case '[':
			depth++
		case ']':
			depth--
			if depth == 0 {
				return i, nil
			}
		}
	}
	return -1, errors.New("unterminated Arg[...]")
}

// addArgParam declares the forwardable scalar parameter :ident:Arg[inner]; rest is the SQL that follows
// the annotation. Arg[T] is only for a scalar T (a forwarded value is one value). On the $N dialect a
// forwarded value travels as text and the runtime casts it to the type the server gives the parameter.
func (p *stmtParser) addArgParam(ident, inner, rest string) (int, error) {
	t, end, ok := scanGoType(inner, 0)
	if !ok || end != len(inner) {
		return -1, fmt.Errorf("statement %s: parameter %q: invalid type in Arg[%s]", p.spec.Name, ident, inner)
	}
	switch {
	case t == "Arg" || strings.HasPrefix(t, "sqlgen."):
		return -1, fmt.Errorf("statement %s: parameter %q: Arg[%s] is not a forwardable type; Arg[T] takes a scalar Go type such as int64, string or time.Time", p.spec.Name, ident, t)
	}
	switch t {
	case "Query", "Seek", "Order":
		return -1, fmt.Errorf("statement %s: parameter %q: Arg[%s] is not a forwardable type; Arg[T] takes a scalar Go type such as int64, string or time.Time", p.spec.Name, ident, t)
	}
	isSlice, fullType, _, err := normalizeScalarOrSliceType(t)
	if err != nil {
		return -1, fmt.Errorf("statement %s param %q: %w", p.spec.Name, ident, err)
	}
	if isSlice {
		return -1, fmt.Errorf("statement %s: parameter %q: Arg[%s]: a forwarded value is one scalar value, not a slice", p.spec.Name, ident, t)
	}
	if p.cs.Kind == KindSubquery {
		return -1, fmt.Errorf("statement %s: parameter %q: Arg[T] parameters are for pipeline methods, and a statement of kind subquery has none; declare it :%s:%s", p.spec.Name, ident, ident, fullType)
	}
	p.cs.HasArgs = true
	return p.addOrGetParam(ident, paramScalar, fullType, "", nil, false, false, true)
}

// addOrGetBlock returns the bit of the optional block name. The name is the constructor of the block's
// option, so it is an exported Go identifier, used exactly as written.
func (p *stmtParser) addOrGetBlock(name string) (uint8, error) {
	if bit, ok := p.blocksByName[name]; ok {
		return bit, nil
	}
	if !isValidGoIdent(name) || !token.IsExported(name) {
		return 0, fmt.Errorf("statement %s: optional block {?%s: ...}: the block name is the constructor of its option, so it must be an exported Go identifier (start with an upper-case letter, e.g. %q)", p.spec.Name, name, toGoFieldName(name))
	}
	if len(p.cs.Blocks) >= 64 {
		return 0, fmt.Errorf("statement %s: exceeds maximum of 64 optional blocks", p.spec.Name)
	}
	bit := uint8(len(p.cs.Blocks))
	p.cs.Blocks = append(p.cs.Blocks, blockDef{Name: name, Bit: bit})
	p.blocksByName[name] = bit
	return bit, nil
}

func (p *stmtParser) addColumn(rawName, goType, sqlExpr string) error {
	if err := validateGoType(goType); err != nil {
		return fmt.Errorf("statement %s column %q: %w", p.spec.Name, rawName, err)
	}
	fieldName := toGoFieldName(rawName)
	for _, c := range p.cs.Cols {
		if c.FieldName == fieldName || strings.EqualFold(c.RawName, rawName) {
			return fmt.Errorf("statement %s: duplicate output column %q", p.spec.Name, rawName)
		}
	}
	col := colDef{
		RawName:   rawName,
		FieldName: fieldName,
		GoType:    goType,
		SQLExpr:   strings.TrimSpace(sqlExpr),
		CondBlock: p.currentBlock,
		UncondIdx: -1,
	}
	if p.currentBlock == "" {
		if len(p.cs.CondCols) > 0 {
			return fmt.Errorf("statement %s: unconditional output column %q follows a conditional {?...: ...} column; put every conditional column after all unconditional ones (the unconditional projection is spliced as one unit and scanned first)", p.spec.Name, rawName)
		}
		if len(p.cs.UncondCols) >= 64 {
			return fmt.Errorf("statement %s: more than 64 unconditional output columns (the SelectCols projection mask is 64 bits wide); split the query or return a narrower row", p.spec.Name)
		}
		col.UncondIdx = len(p.cs.UncondCols)
		p.cs.UncondCols = append(p.cs.UncondCols, col)
	} else {
		p.cs.CondCols = append(p.cs.CondCols, col)
	}
	p.cs.Cols = append(p.cs.Cols, col)
	return nil
}

func extractCurrentItemExpr(segments []string, curSeg string, itemSegIdx, itemByteIdx int) string {
	var buf []byte
	allSegs := append(slices.Clone(segments), curSeg)
	for sIdx := itemSegIdx; sIdx < len(allSegs); sIdx++ {
		seg := allSegs[sIdx]
		if sIdx == itemSegIdx {
			if itemByteIdx < len(seg) {
				buf = append(buf, seg[itemByteIdx:]...)
			}
		} else {
			buf = append(buf, seg...)
		}
	}
	return strings.TrimSpace(string(buf))
}

func (p *stmtParser) scanSpan(span string, blk *parsedBlock, isTopLevel bool) error {
	var seg []byte
	i := 0
	lastQuoted := [2]int{-1, -1} // the bounds of the last quoted identifier read

	emitSlot := func(s slotRef) {
		if p.inProjection && !p.inOptBlock && s.Kind != genrt.SlotOptBlock && !p.projHasOptBlock {
			p.projHasParamSlot = true
		}
		blk.Segments = append(blk.Segments, string(seg))
		seg = seg[:0]
		blk.Slots = append(blk.Slots, s)
		switch s.Kind {
		case genrt.SlotSlice:
			blk.NumSlices++
			p.cs.TotalSlices++
		case genrt.SlotTupleSlice:
			blk.NumTuples++
			p.cs.TotalTuples++
		case genrt.SlotQuery:
			blk.NumSubs++
			p.cs.TotalSubs++
		case genrt.SlotOptBlock:
			if s.Inner != nil {
				blk.NumSlices += s.Inner.NumSlices
				blk.NumTuples += s.Inner.NumTuples
				blk.NumSubs += s.Inner.NumSubs
			}
		}
	}

	// endProjection ends the statement's own output column list where it is (before FROM, or at the end of
	// a RETURNING clause or of a SELECT without FROM) and emits SlotColPreds there.
	endProjection := func() {
		if !p.inProjection {
			return
		}
		p.inProjection = false
		if p.projTop && isTopLevel && !p.inOptBlock && !p.colPredSlot {
			p.colPredSlot = true
			emitSlot(slotRef{Kind: genrt.SlotColPreds, ParamIdx: -1})
		}
	}

	// flushSelectGuard places the HAVING guard of the main SELECT where its clauses after HAVING start (or
	// where the statement ends): it closes the statement's own HAVING, or adds one.
	flushSelectGuard := func() {
		if p.cs.StmtVerb != genrt.VerbSelect || !p.seenMainSel || p.selGuardDone {
			return
		}
		if !isTopLevel || p.inOptBlock {
			p.selGuardBad = true
			return
		}
		p.selGuardDone = true
		if p.selGuardClose {
			p.selGuardClose = false
			emitSlot(slotRef{Kind: genrt.SlotSelectGuardClose, ParamIdx: -1})
		} else {
			emitSlot(slotRef{Kind: genrt.SlotSelectGuardHaving, ParamIdx: -1})
		}
	}

	// flushBranchGuardBeforeEnd ends an UPDATE's or DELETE's WHERE with its gates (or adds a WHERE of them) where
	// the statement ends or, clause set, where a later clause starts (ORDER BY, LIMIT, RETURNING). The white space
	// before the clause follows the gates, which may end in a digit (@sqlgen_c1=1), unless it ends a line comment.
	flushBranchGuardBeforeEnd := func(clause bool) {
		if !isTopLevel || p.inOptBlock || p.cs.StmtVerb != genrt.VerbUpdate && p.cs.StmtVerb != genrt.VerbDelete {
			return
		}
		kind := genrt.SlotBranchGuardClose
		switch {
		case p.needBranchGuardClose:
			p.needBranchGuardClose = false
		case !p.hasTopWhere:
			p.hasTopWhere = true
			kind = genrt.SlotBranchGuardWhere
		default:
			return
		}
		body := bytes.TrimRight(seg, " \t\r\n")
		if p.lx.endsInLineComment(string(body)) {
			body = seg
		}
		space := string(seg[len(body):])
		if clause && space == "" {
			space = " "
		}
		seg = body
		emitSlot(slotRef{Kind: kind, ParamIdx: -1})
		seg = append(seg, space...)
	}

	for i < len(span) {
		ch := span[i]

		// Comments, string literals and quoted identifiers, read as the server reads them (sqlLexer): copied
		// through, never searched for parameters.
		if end, kind, err := p.lx.token(span, i); err != nil {
			return fmt.Errorf("statement %s: %w", p.spec.Name, err)
		} else if kind != tokNone {
			if kind == tokQuotedIdent {
				lastQuoted = [2]int{i, end}
			}
			if kind == tokComment && p.lx.fam == lexMySQL && span[i] == '/' {
				// An executable comment is SQL to the server: one statement there too, and SQL the gates' placement
				// does not read (/*!80000 LIMIT 1 */, /*! AS new */). An optimizer hint (/*+ ... */) is not.
				if body, runs := mysqlExecutableBody(span[i+2 : end-2]); runs {
					if strings.IndexByte(body, ';') >= 0 {
						return fmt.Errorf("statement %s: ';' is not allowed, in an executable comment either: a statement is one SQL statement", p.spec.Name)
					}
					if span[i+2] != '+' && p.cs.ungatable == genrt.GateOK {
						p.cs.ungatable = genrt.UngatableExecutableComment
					}
				}
			}
			seg = append(seg, span[i:end]...)
			if kind == tokComment && end == len(span) && span[i] != '/' {
				// A line comment that ends the text is ended, so that whatever the runtime writes after the
				// statement (the next statement of a batch, a guard, a wrapper) is not in the comment.
				seg = append(seg, '\n')
			}
			i = end
			continue
		}

		// A hand-written placeholder would collide with the numbering/arguments sqlgen generates.
		if p.sd.known {
			if ch == '$' && p.sd.style == genrt.DialectDollar && i+1 < len(span) && span[i+1] >= '0' && span[i+1] <= '9' {
				j := i + 1
				for j < len(span) && span[j] >= '0' && span[j] <= '9' {
					j++
				}
				return fmt.Errorf("statement %s: literal placeholder %q in SQL; sqlgen numbers the placeholders itself, bind a value with :name:type instead", p.spec.Name, span[i:j])
			}
			// MySQL, MariaDB and SQLite have no ? operator, so outside literals, comments and quoted identifiers a
			// ? can only be a hand-written placeholder. (PostgreSQL's jsonb ? operators are left alone.)
			if ch == '?' && p.sd.style == genrt.DialectQuestion {
				return fmt.Errorf("statement %s: literal placeholder %q in SQL; sqlgen generates the placeholders itself, bind a value with :name:type instead", p.spec.Name, "?")
			}
			// SQLite also reads @name, #name, $name and :NNN as parameters.
			if p.sd.family == "sqlite" && i+1 < len(span) && (ch == '@' || ch == '#' || ch == '$' && (i == 0 || !isSQLiteIdChar(span[i-1])) ||
				ch == ':' && span[i+1] >= '0' && span[i+1] <= '9' && (i == 0 || !isIdentContByte(span[i-1]))) && isSQLiteIdChar(span[i+1]) {
				j := i + 1
				for j < len(span) && isSQLiteIdChar(span[j]) {
					j++
				}
				return fmt.Errorf("statement %s: %q is a parameter on SQLite; sqlgen generates the placeholders itself, bind a value with :name:type instead (and quote an identifier that contains such a character)", p.spec.Name, span[i:j])
			}
		}

		// Brackets. SQLite quotes an identifier as [name] (read above as a quoted identifier). On every other
		// dialect they are the array constructor and subscripts (ARRAY[:a, :b], col[1], '{1}'::int[]): they
		// only nest, and what is inside them is SQL like any other (a parameter, a string, a cast).
		if ch == '[' {
			p.bracketDepth++
			seg = append(seg, ch)
			i++
			continue
		}
		if ch == ']' {
			if p.bracketDepth <= 0 {
				return fmt.Errorf("statement %s: unmatched closing bracket ']'", p.spec.Name)
			}
			p.bracketDepth--
			seg = append(seg, ch)
			i++
			continue
		}

		// Parenthesis depth tracking
		if ch == '(' {
			if p.parenDepth == 0 && p.bracketDepth == 0 && p.cs.StmtVerb == genrt.VerbInsert && !p.pastRowList &&
				startsQuery(p.lx, span, i+1) {
				// INSERT INTO t (cols) (SELECT ...) ...: rows from a query, not a VALUES list
				p.pastRowList = true
			}
			p.parenDepth++
			q := startsQuery(p.lx, span, i+1)
			p.queryParens = append(p.queryParens, q)
			if q {
				p.queryDepth++
			}
			seg = append(seg, ch)
			i++
			continue
		}
		if ch == ')' {
			if p.parenDepth <= 0 {
				return fmt.Errorf("statement %s: unmatched closing parenthesis ')'", p.spec.Name)
			}
			p.parenDepth--
			if n := len(p.queryParens); n > 0 { // none for the parenthesis an INSERT's VALUES row opened
				if p.queryParens[n-1] {
					p.queryDepth--
				}
				p.queryParens = p.queryParens[:n-1]
			}
			if isTopLevel && p.inSingleInsertValues && p.parenDepth == 0 {
				p.inSingleInsertValues = false
				emitSlot(slotRef{Kind: genrt.SlotInsertValuesClose, ParamIdx: -1})
				i++
				seg = p.checkInsertTail(span, i, seg)
				continue
			}
			seg = append(seg, ch)
			i++
			continue
		}

		// One statement per text: a prepared statement holds one on every engine, so several cannot run with
		// parameters, and the single-round-trip path writes its gates and wrappers around the one statement.
		if ch == ';' {
			return fmt.Errorf("statement %s: ';' is not allowed: a statement is one SQL statement, without a terminating ';' (queue several statements on one pipeline instead)", p.spec.Name)
		}

		// Track top-level comma separating unconditional projection items
		if ch == ',' && p.inProjection && p.parenDepth == 0 && p.bracketDepth == 0 && !p.inOptBlock {
			seg = append(seg, ch)
			i++
			p.projItemStartSeg = len(blk.Segments)
			p.projItemStartByte = len(seg)
			continue
		}

		// 8. Colon operators :: and :=
		if ch == ':' && i+1 < len(span) && (span[i+1] == ':' || span[i+1] == '=') {
			seg = append(seg, span[i:i+2]...)
			i += 2
			continue
		}

		// Conditional block {?Name: body }
		if ch == '{' && i+1 < len(span) && span[i+1] == '?' {
			if p.inOptBlock {
				return fmt.Errorf("statement %s: nested conditional {?...} blocks are not allowed", p.spec.Name)
			}
			flagStart := i + 2
			if flagStart >= len(span) || !isIdentStartByte(span[flagStart]) {
				return fmt.Errorf("statement %s: expected the block name after '{?'", p.spec.Name)
			}
			flagEnd := flagStart + 1
			for flagEnd < len(span) && isIdentContByte(span[flagEnd]) {
				flagEnd++
			}
			blockName := span[flagStart:flagEnd]
			if flagEnd >= len(span) || span[flagEnd] != ':' {
				return fmt.Errorf("statement %s: expected ':' after the optional block name %q", p.spec.Name, blockName)
			}
			bodyStart := flagEnd + 1
			closeBrace, err := findConditionalBlockClose(p.lx, span, bodyStart)
			if err != nil {
				return fmt.Errorf("statement %s: %w", p.spec.Name, err)
			}
			blockBit, err := p.addOrGetBlock(blockName)
			if err != nil {
				return err
			}
			if p.inProjection && p.parenDepth == 0 {
				p.projHasOptBlock = true
			}

			innerBody := span[bodyStart:closeBrace]
			innerBlk := &parsedBlock{}
			p.inOptBlock = true
			p.currentBlock = blockName
			p.currentBit = blockBit
			if err := p.scanSpan(innerBody, innerBlk, false); err != nil {
				return err
			}
			p.inOptBlock = false
			p.currentBlock = ""

			emitSlot(slotRef{
				Kind:     genrt.SlotOptBlock,
				ParamIdx: -1,
				FlagBit:  blockBit,
				Inner:    innerBlk,
			})
			i = closeBrace + 1
			continue
		}

		// Names in annotations are ASCII identifiers. Any other name before a colon is refused for what it is,
		// never read as a shorter name (ñame:int64 as the column ame) or as the parameter after the colon
		// (été:int64, :ñ:int64, "abc":int64 as :int64).
		if ch == ':' && i > 0 && i+1 < len(span) && (isIdentStartByte(span[i+1]) || span[i+1] == '*' || span[i+1] == '[') &&
			p.bracketDepth == 0 {
			typ, next := "int64", i+1
			if gt, n, ok := scanGoType(span, i+1); ok {
				typ, next = gt, n
			}
			switch {
			case span[i-1] >= utf8.RuneSelf:
				return p.nonASCIINameErr(span, nameStart(span, i), i, typ)
			case lastQuoted[1] != i:
			case p.inProjection && p.parenDepth == 0 && p.bracketDepth == 0 && isEndOfProjectionItem(p.lx, span, next):
				return fmt.Errorf("statement %s: output column %q: a quoted name cannot carry a type annotation; write an unquoted ASCII alias (AS name:%s)", p.spec.Name, span[lastQuoted[0]:i], typ)
			default:
				return fmt.Errorf("statement %s: %q:%s is not an output column (\"col:Type\" declares one only at the end of a top-level SELECT/RETURNING item, after an unquoted ASCII name)", p.spec.Name, span[lastQuoted[0]:i], typ)
			}
		}

		// An annotated token is a parameter (":name:Type", or ":name" to repeat one) or an output column
		// ("col:Type"). A plain word is copied through.
		hasLeadingColon := false
		tokenStart := i
		identStart := i
		if ch == ':' && i+1 < len(span) && isIdentStartByte(span[i+1]) && (i == 0 || !isIdentContByte(span[i-1])) &&
			!(p.bracketDepth > 0 && i > 0 && isSliceBoundEnd(span[i-1])) {
			hasLeadingColon = true
			identStart = i + 1
		}

		if hasLeadingColon || (isIdentStartByte(ch) && (i == 0 || !isIdentContByte(span[i-1]))) {
			identEnd := identStart + 1
			for identEnd < len(span) && isIdentContByte(span[identEnd]) {
				identEnd++
			}
			ident := span[identStart:identEnd]
			afterIdent := identEnd
			// "ids...", ":ids...", "ids...:T": the removed variadic spelling ("..." is never valid SQL after a name).
			if strings.HasPrefix(span[afterIdent:], "...") {
				return fmt.Errorf("statement %s: %q: the \"...\" slice spelling is not supported; declare a slice as :%s:[]Type", p.spec.Name, ident+"...", ident)
			}

			// "name:Type" declares an output column (or, after a leading colon, a parameter); inside brackets a
			// colon after a name is an array slice (arr[lo:hi]).
			hasTypeColon := afterIdent < len(span) && span[afterIdent] == ':' &&
				(afterIdent+1 >= len(span) || (span[afterIdent+1] != ':' && span[afterIdent+1] != '=')) &&
				(hasLeadingColon || p.bracketDepth == 0)
			switch {
			case hasLeadingColon && afterIdent < len(span) && span[afterIdent] >= utf8.RuneSelf:
				// :naïve: the parameter's name goes on past its ASCII part.
				end := afterIdent
				for end < len(span) && (span[end] >= utf8.RuneSelf || isIdentContByte(span[end])) {
					end++
				}
				return p.nonASCIINameErr(span, identStart, end, "int64")
			case !hasLeadingColon && hasTypeColon && i > 0 && span[i-1] >= utf8.RuneSelf:
				// ñame:int64: the column's name starts before its ASCII part.
				typ := "int64"
				if gt, _, ok := scanGoType(span, afterIdent+1); ok {
					typ = gt
				}
				return p.nonASCIINameErr(span, nameStart(span, i), afterIdent, typ)
			}

			if !hasTypeColon {
				if hasLeadingColon {
					// Repeat reference ":name" (optionally ":name ASC|DESC" for a slice) to a parameter
					// declared earlier in the statement.
					existingIdx, exists, err := p.declaredParam(ident)
					if err != nil {
						return err
					}
					if exists {
						ep := p.cs.Params[existingIdx]
						if ep.Kind != paramScalar && ep.Kind != paramSlice {
							return fmt.Errorf("statement %s: parameter %q cannot be referenced again as :%s; only scalar and slice parameters can", p.spec.Name, ident, ident)
						}
						sk := genrt.SlotScalar
						if ep.Kind == paramSlice {
							sk = genrt.SlotSlice
						}
						hasSort, desc, nextAfterSort := scanOptionalSortModifier(span, afterIdent)
						if hasSort && sk == genrt.SlotSlice {
							if _, err := p.addOrGetParam(ident, ep.Kind, ep.GoType, ep.ElemGoType, nil, hasSort, desc, ep.IsArg); err != nil {
								return err
							}
							afterIdent = nextAfterSort
						}
						inList := false
						if sk == genrt.SlotSlice {
							var ok bool
							if ok, inList = sliceContext(seg, span, afterIdent); !ok {
								return sliceContextErr(p.spec.Name, ident, ep.GoType)
							}
						}
						p.noteUse(existingIdx)
						emitSlot(slotRef{Kind: sk, ParamIdx: existingIdx, InList: inList})
						i = afterIdent
						continue
					}
					if p.inProjection && p.parenDepth == 0 && p.bracketDepth == 0 && i > 0 && span[i-1] == ')' {
						// "COUNT(*):int64": a type annotation can only follow a plain column name or alias.
						expr := strings.TrimSpace(string(seg))
						if !p.inOptBlock && p.projActive {
							expr = extractCurrentItemExpr(blk.Segments, string(seg), p.projItemStartSeg, p.projItemStartByte)
						}
						typ := ident
						if gt, _, ok := scanGoType(span, identStart); ok {
							typ = gt
						}
						return fmt.Errorf("statement %s: output column expression %q needs an alias: write %s AS name:%s", p.spec.Name, expr, expr, typ)
					}
					return fmt.Errorf("statement %s: parameter :%s is used before it is declared; declare its type at its first use (:%s:int64)", p.spec.Name, ident, ident)
				}

				// Plain SQL word (identifier or keyword)
				if p.parenDepth == 0 && p.bracketDepth == 0 {
					low := strings.ToLower(ident)
					// t.limit, @limit, a$limit: a name, not a keyword
					qualified := tokenStart > 0 && strings.IndexByte(".@$", span[tokenStart-1]) >= 0
					if !p.verbKnown {
						// The verb is the statement's first top-level word, after a leading WITH list (its CTE
						// names, AS, RECURSIVE, [NOT] MATERIALIZED; the bodies are in parentheses). Any other
						// first word (CREATE TABLE ... AS SELECT, GRANT UPDATE, EXPLAIN, ...) is VerbOther.
						p.inWithList = p.inWithList || low == "with"
						p.verbKnown = true
						switch low {
						case "select":
							p.cs.StmtVerb = genrt.VerbSelect
						case "insert":
							p.cs.StmtVerb = genrt.VerbInsert
						case "update":
							p.cs.StmtVerb = genrt.VerbUpdate
						case "delete":
							p.cs.StmtVerb = genrt.VerbDelete
						case "replace", "merge", "upsert":
							// VerbOther (no place for gates), unless the word names a function or a CTE: replace(...),
							// WITH merge AS (...).
							p.verbKnown = !p.inWithList || !followedBy(span, identEnd, "(") && !followedBy(span, identEnd, "as")
						default:
							p.verbKnown = !p.inWithList
						}
					}
					if p.inOptBlock && (p.cs.StmtVerb == genrt.VerbUpdate || p.cs.StmtVerb == genrt.VerbDelete) && !qualified &&
						(low == "where" || low == "order" || low == "limit" || low == "returning") && p.cs.ungatable == genrt.GateOK {
						p.cs.ungatable = genrt.UngatableClauseInBlock
					}
					if p.cs.StmtVerb == genrt.VerbInsert && !qualified && insertRowSourceWords[low] {
						p.pastRowList = true
					}
					if p.cs.StmtVerb == genrt.VerbSelect && low == "into" && !qualified && p.cs.ungatable == genrt.GateOK {
						p.cs.ungatable = genrt.UngatableSelectInto
					}

					if !qualified && seekClauseWords[low] {
						p.topClause = low
					}
					if low == "union" || low == "intersect" || low == "except" {
						p.compound = true
						if p.parenDepth == 0 && p.bracketDepth == 0 {
							p.topCompound = true
						}
					}
					if low == "order" && p.cs.StmtVerb == genrt.VerbSelect {
						p.cs.TopOrderBy = true
					}
					if p.seenMainSel && !p.selGuardDone && selectGuardWords[low] && !(tokenStart > 0 && span[tokenStart-1] == '.') {
						endProjection() // a SELECT without FROM
						switch low {
						case "having":
							if !isTopLevel || p.inOptBlock || p.cs.StmtVerb != genrt.VerbSelect {
								p.selGuardBad = true
								break
							}
							seg = append(seg, span[tokenStart:identEnd]...)
							i = identEnd
							for i < len(span) && isSpaceByte(span[i]) {
								seg = append(seg, span[i])
								i++
							}
							p.selGuardClose = true
							emitSlot(slotRef{Kind: genrt.SlotSelectGuardOpen, ParamIdx: -1})
							p.prevWordLow = low
							continue
						case "offset", "fetch":
							p.selGuardBad = true
						default:
							flushSelectGuard()
						}
					}
					if low == "select" && p.cs.StmtVerb == genrt.VerbSelect && !p.seenMainSel {
						p.inProjection = true
						p.projTop = isTopLevel && !p.inOptBlock
						p.seenMainSel = true
						seg = append(seg, span[tokenStart:identEnd]...)
						i = identEnd
						for i < len(span) && isSpaceByte(span[i]) {
							seg = append(seg, span[i])
							i++
						}
						if i+8 <= len(span) && strings.EqualFold(span[i:i+8], "distinct") && (i+8 == len(span) || !isIdentContByte(span[i+8])) {
							p.selDistinct = true
							seg = append(seg, span[i:i+8]...)
							i += 8
							for i < len(span) && isSpaceByte(span[i]) {
								seg = append(seg, span[i])
								i++
							}
							// PostgreSQL "DISTINCT ON (expr, ...)" is part of the projection prefix: without this
							// the first output column's expression would become "ON (a) a" and a SelectCols mask
							// that omits it would silently drop the DISTINCT ON.
							if i+2 <= len(span) && strings.EqualFold(span[i:i+2], "on") && (i+2 == len(span) || !isIdentContByte(span[i+2])) {
								j := i + 2
								for j < len(span) && isSpaceByte(span[j]) {
									j++
								}
								if j < len(span) && span[j] == '(' {
									if closeParen, err := findMatchingParen(p.lx, span, j); err == nil {
										p.distinctOn = true
										seg = append(seg, span[i:closeParen+1]...)
										i = closeParen + 1
										for i < len(span) && isSpaceByte(span[i]) {
											seg = append(seg, span[i])
											i++
										}
									}
								}
							}
						}
						if isTopLevel {
							p.projActive = true
							p.projStartSegIdx = len(blk.Segments)
							p.projStartByteIdx = len(seg)
							p.projItemStartSeg = p.projStartSegIdx
							p.projItemStartByte = p.projStartByteIdx
						}
						continue
					} else if low == "returning" {
						if p.sd.family == "mysql" {
							return fmt.Errorf("statement %s: MySQL has no RETURNING clause (MariaDB 10.5+, PostgreSQL, CockroachDB and SQLite do); use dialect: mariadb for MariaDB, or read the rows back with a SELECT", p.spec.Name)
						}
						if isTopLevel && !p.inOptBlock {
							flushBranchGuardBeforeEnd(true)
						}
						p.inProjection = true
						p.projTop = isTopLevel && !p.inOptBlock
						p.cs.HasReturning = true
						seg = append(seg, span[tokenStart:identEnd]...)
						i = identEnd
						for i < len(span) && isSpaceByte(span[i]) {
							seg = append(seg, span[i])
							i++
						}
						if isTopLevel && len(p.cs.UncondCols) == 0 {
							p.projActive = true
							p.projStartSegIdx = len(blk.Segments)
							p.projStartByteIdx = len(seg)
							p.projItemStartSeg = p.projStartSegIdx
							p.projItemStartByte = p.projStartByteIdx
						}
						continue
					} else if isTopLevel && !p.inOptBlock && (low == "order" || low == "limit") && (p.cs.StmtVerb == genrt.VerbUpdate || p.cs.StmtVerb == genrt.VerbDelete) &&
						!qualified {
						// MySQL's UPDATE / DELETE ... [WHERE ...] ORDER BY ... LIMIT ...: the gates go before them.
						flushBranchGuardBeforeEnd(true)
					} else if isTopLevel && !p.inOptBlock && low == "where" && (p.cs.StmtVerb == genrt.VerbUpdate || p.cs.StmtVerb == genrt.VerbDelete) && !p.hasTopWhere && !qualified {
						p.inProjection = false
						p.hasTopWhere = true
						p.needBranchGuardClose = true
						seg = append(seg, span[tokenStart:identEnd]...)
						i = identEnd
						for i < len(span) && isSpaceByte(span[i]) {
							seg = append(seg, span[i])
							i++
						}
						emitSlot(slotRef{Kind: genrt.SlotBranchGuardOpen, ParamIdx: -1})
						continue
					} else if isTopLevel && !p.inOptBlock && (low == "values" || low == "value" && followedBy(span, identEnd, "(")) &&
						p.cs.StmtVerb == genrt.VerbInsert && !p.pastRowList && !qualified {
						// The INSERT's row list (MySQL also spells it VALUE); a later VALUES is the function of ON
						// DUPLICATE KEY UPDATE (VALUES(n)). Any other form (VALUES ROW(...), several rows) is not one
						// list the runtime can gate.
						p.pastRowList = true
						p.inProjection = false
						j := identEnd
						for j < len(span) && isSpaceByte(span[j]) {
							j++
						}
						if j < len(span) && span[j] == '(' {
							if closeParen, err := findMatchingParen(p.lx, span, j); err == nil {
								k := closeParen + 1
								for k < len(span) && isSpaceByte(span[k]) {
									k++
								}
								if k >= len(span) || span[k] != ',' {
									emitSlot(slotRef{Kind: genrt.SlotInsertValuesOpen, ParamIdx: -1})
									p.parenDepth = 1
									p.inSingleInsertValues = true
									i = j + 1
									continue
								}
							}
						} else if j < len(span) && span[j] == ':' {
							// Check if VALUES is followed by a tuple_slice_param: ":" ident ":" "[]" go_ident "(" ... ")"
							tStart := j + 1
							tEnd := tStart
							for tEnd < len(span) && isIdentContByte(span[tEnd]) {
								tEnd++
							}
							if tEnd > tStart && strings.HasPrefix(span[tEnd:], ":[]") {
								stStart := tEnd + 3
								stEnd := stStart
								for stEnd < len(span) && isIdentContByte(span[stEnd]) {
									stEnd++
								}
								if stEnd > stStart && stEnd < len(span) && span[stEnd] == '(' {
									if closeParen, err := findMatchingParen(p.lx, span, stEnd); err == nil {
										tIdent := span[tStart:tEnd]
										structName := span[stStart:stEnd]
										tupleBody := span[stEnd+1 : closeParen]
										td, err := parseTupleBody(p.lx, structName, tupleBody)
										if err != nil {
											return fmt.Errorf("statement %s: %w", p.spec.Name, err)
										}
										pIdx, err := p.addOrGetParam(tIdent, paramTupleSlice, "[]"+structName, structName, td, td.HasSort, false, false)
										if err != nil {
											return err
										}
										p.cs.ValuesParamIdx = pIdx
										emitSlot(slotRef{Kind: genrt.SlotInsertTupleValuesOpen, ParamIdx: -1})
										emitSlot(slotRef{Kind: genrt.SlotTupleSlice, ParamIdx: pIdx, Tuple: td})
										emitSlot(slotRef{Kind: genrt.SlotInsertTupleValuesClose, ParamIdx: -1})
										i = closeParen + 1
										seg = p.checkInsertTail(span, i, seg)
										continue
									}
								}
							}
						}
					} else if p.inProjection && projectionTerminators[low] &&
						!(low == "from" && p.prevWordLow == "distinct") && // IS [NOT] DISTINCT FROM
						!qualified {
						endProjection()
					}
				}

				p.prevWordLow = strings.ToLower(ident)
				seg = append(seg, span[tokenStart:identEnd]...)
				i = identEnd
				continue
			}

			// ident is followed by a type annotation: ':' at afterIdent, the type starts at rhsStart.
			rhsStart := afterIdent + 1
			goType, nextPos, ok := scanGoType(span, rhsStart)
			if !ok {
				return fmt.Errorf("statement %s: invalid type annotation after %q", p.spec.Name, ident+":")
			}

			if !hasLeadingColon {
				// Without a leading ':' the annotation can only declare an output column: the last thing in a
				// top-level SELECT / RETURNING item, as in "col:Type" or "expr AS alias:Type".
				if !(p.inProjection && p.parenDepth == 0 && p.bracketDepth == 0 && isEndOfProjectionItem(p.lx, span, nextPos)) {
					return fmt.Errorf("statement %s: %s:%s is not an output column (\"col:Type\" declares one only at the end of a top-level SELECT/RETURNING item); declare a parameter with a leading colon: :%s:%s", p.spec.Name, ident, goType, ident, goType)
				}
				seg = append(seg, ident...)
				var colExpr string
				if !p.inOptBlock && p.projActive {
					colExpr = extractCurrentItemExpr(blk.Segments, string(seg), p.projItemStartSeg, p.projItemStartByte)
					p.projEndSegIdx = len(blk.Segments)
					p.projEndByteIdx = len(seg)
				} else {
					colExpr = ident
				}
				if err := p.addColumn(ident, goType, colExpr); err != nil {
					return err
				}
				i = nextPos
				continue
			}

			// ":name:Type": a parameter.
			rhs := span[rhsStart:]

			// Tuple slice ":name:[]Struct(tuple_body)".
			if strings.HasPrefix(rhs, "[]") && nextPos < len(span) && span[nextPos] == '(' && isIdentStartByte(span[rhsStart+2]) && !strings.Contains(goType, ".") {
				structName := goType[2:]
				stEnd := nextPos
				closeParen, err := findMatchingParen(p.lx, span, stEnd)
				if err != nil {
					return fmt.Errorf("statement %s tuple %s: %w", p.spec.Name, ident, err)
				}
				tupleBody := span[stEnd+1 : closeParen]
				td, err := parseTupleBody(p.lx, structName, tupleBody)
				if err != nil {
					return fmt.Errorf("statement %s: %w", p.spec.Name, err)
				}
				if !tupleSliceContextOK(seg) {
					return fmt.Errorf("statement %s: tuple slice parameter :%s:[]%s(...) is only valid after VALUES or inside IN (...): it expands to a comma-separated list of parenthesised rows", p.spec.Name, ident, structName)
				}
				pIdx, err := p.addOrGetParam(ident, paramTupleSlice, "[]"+structName, structName, td, td.HasSort, false, false)
				if err != nil {
					return err
				}
				emitSlot(slotRef{
					Kind:     genrt.SlotTupleSlice,
					ParamIdx: pIdx,
					Tuple:    td,
				})
				i = closeParen + 1
				continue
			}

			// Order directive ":name:sqlgen.Order(col1, col2, ...)".
			if strings.HasPrefix(rhs, "sqlgen.Order(") {
				openParen := rhsStart + len("sqlgen.Order")
				closeParen, err := findMatchingParen(p.lx, span, openParen)
				if err != nil {
					return fmt.Errorf("statement %s Order directive: %w", p.spec.Name, err)
				}
				colListStr := strings.TrimSpace(span[openParen+1 : closeParen])
				if colListStr == "" {
					return fmt.Errorf("statement %s: sqlgen.Order(...) requires at least one column", p.spec.Name)
				}
				parts := strings.Split(colListStr, ",")
				if len(parts) > genrt.MaxOrderCols {
					return fmt.Errorf("statement %s: sqlgen.Order(...) supports at most %d columns (got %d)", p.spec.Name, genrt.MaxOrderCols, len(parts))
				}
				var cols []string
				for _, pt := range parts {
					cRef := strings.TrimSpace(pt)
					if cRef == "" {
						return fmt.Errorf("statement %s: empty column in sqlgen.Order(...)", p.spec.Name)
					}
					cols = append(cols, cRef)
				}
				p.rawOrderCols = cols
				p.cs.HasOrder = true
				pIdx, err := p.addOrGetParam(ident, paramOrder, p.spec.Name+"Order", "", nil, false, false, false)
				if err != nil {
					return err
				}
				emitSlot(slotRef{
					Kind:     genrt.SlotOrder,
					ParamIdx: pIdx,
				})
				i = closeParen + 1
				continue
			}

			// Forwardable scalar ":name:Arg[T]": the Pipeline method takes a sqlgen.Arg[T].
			if nextPos < len(span) && span[nextPos] == '[' && (goType == "Arg" || strings.HasSuffix(goType, "Arg")) {
				if goType != "Arg" {
					return fmt.Errorf("statement %s: parameter %q: Arg[T] forwards one scalar value; write :%s:Arg[T] (not %s[...]), and use a plain slice for a collection", p.spec.Name, ident, ident, goType)
				}
				closeBr, err := findMatchingBracket(span, nextPos)
				if err != nil {
					return fmt.Errorf("statement %s: parameter %q: %w", p.spec.Name, ident, err)
				}
				pIdx, err := p.addArgParam(ident, strings.TrimSpace(span[nextPos+1:closeBr]), span[closeBr+1:])
				if err != nil {
					return err
				}
				emitSlot(slotRef{
					Kind:     genrt.SlotScalar,
					ParamIdx: pIdx,
				})
				i = closeBr + 1
				continue
			}

			if strings.HasPrefix(span[nextPos:], "...") {
				return fmt.Errorf("statement %s: %q: the \"...\" slice spelling is not supported; declare a slice as :%s:[]%s", p.spec.Name, ident+":"+goType+"...", ident, goType)
			}

			switch goType {
			case "Query", "Seek", "Order", "runtime.Query", "rt.Seek", "rt.Order", "sqlgen.Order":
				return fmt.Errorf("statement %s: %q is not a parameter type; the directives are spelled :name:sqlgen.Query, :name:sqlgen.Seek and :name:sqlgen.Order(col, ...)", p.spec.Name, goType)
			}

			// Seek directive ":name:sqlgen.Seek".
			if goType == "sqlgen.Seek" {
				if p.queryDepth != 0 || p.bracketDepth != 0 {
					// inside a derived table, a CTE or a subquery it compares that level's columns, not the rows
					// the statement's ORDER BY sorts (an outer alias may be an inner table column: bug H17)
					return fmt.Errorf("statement %s: sqlgen.Seek must be a condition of the outermost SELECT (its WHERE or HAVING), not of a derived table, CTE or subquery: put it outside that query's parentheses", p.spec.Name)
				}
				if p.cs.StmtVerb != genrt.VerbSelect {
					// INSERT ... SELECT, UPDATE / DELETE ... RETURNING: the cursor reads the written row, which
					// the predicate does not compare, and RETURNING has no order
					return fmt.Errorf("statement %s: sqlgen.Seek pages a SELECT statement only", p.spec.Name)
				}
				if p.topClause != "where" && p.topClause != "having" {
					// in the ON of an outer join it would keep every row of the preserved side on every page
					return fmt.Errorf("statement %s: sqlgen.Seek must be a condition of the outermost WHERE or HAVING, not of its %s clause", p.spec.Name, strings.ToUpper(p.topClause))
				}
				p.cs.HasSeek = true
				pIdx, err := p.addOrGetParam(ident, paramSeek, p.spec.Name+"Seek", "", nil, false, false, false)
				if err != nil {
					return err
				}
				emitSlot(slotRef{
					Kind:     genrt.SlotSeek,
					ParamIdx: pIdx,
				})
				i = nextPos
				continue
			}

			// Composed query ":name:sqlgen.Query".
			if goType == "sqlgen.Query" {
				pIdx, err := p.addOrGetParam(ident, paramSubquery, "sqlgen.Query", "", nil, false, false, false)
				if err != nil {
					return err
				}
				emitSlot(slotRef{
					Kind:     genrt.SlotQuery,
					ParamIdx: pIdx,
				})
				i = nextPos
				continue
			}

			// Scalar ":name:Type" or slice ":name:[]Type" with an optional ASC / DESC presort modifier.
			isSlice, fullType, elemType, err := normalizeScalarOrSliceType(goType)
			if err != nil {
				return fmt.Errorf("statement %s param %q: %w", p.spec.Name, ident, err)
			}
			pk := paramScalar
			sk := genrt.SlotScalar
			hasSort, desc, inList := false, false, false
			if isSlice {
				pk = paramSlice
				sk = genrt.SlotSlice
				if hs, d, afterSort := scanOptionalSortModifier(span, nextPos); hs {
					hasSort = true
					desc = d
					nextPos = afterSort
				}
				var ok bool
				if ok, inList = sliceContext(seg, span, nextPos); !ok {
					return sliceContextErr(p.spec.Name, ident, fullType)
				}
			}
			pIdx, err := p.addOrGetParam(ident, pk, fullType, elemType, nil, hasSort, desc, false)
			if err != nil {
				return err
			}
			emitSlot(slotRef{
				Kind:     sk,
				ParamIdx: pIdx,
				InList:   inList,
			})
			i = nextPos
			continue
		}

		seg = append(seg, ch)
		i++
	}

	if isTopLevel {
		if p.parenDepth != 0 {
			return fmt.Errorf("statement %s: unbalanced parentheses in SQL", p.spec.Name)
		}
		if p.bracketDepth != 0 {
			return fmt.Errorf("statement %s: unbalanced brackets in SQL", p.spec.Name)
		}
		endProjection()
		flushSelectGuard()
		flushBranchGuardBeforeEnd(false)
	}

	blk.Segments = append(blk.Segments, string(seg))
	return nil
}

// normalizeDoc trims the doc: text of a statement: line ends are \n, no trailing whitespace on a line, no
// blank line at either end. Empty (or only whitespace) means the statement has no doc.
func normalizeDoc(doc string) string {
	lines := strings.Split(strings.ReplaceAll(doc, "\r\n", "\n"), "\n")
	for i, l := range lines {
		lines[i] = strings.TrimRight(l, " \t\r")
	}
	return strings.Trim(strings.Join(lines, "\n"), "\n")
}

// docParagraph is the statement's doc: text as a paragraph that follows the comment a generated method already
// has: "//" and the "//" lines of the text, or nothing for a statement without a doc.
func (cs *compiledStmt) docParagraph() string {
	if cs.Doc == "" {
		return ""
	}
	return "//\n" + cs.docComment("")
}

// docVariant is docComment for a form of the statement's method (Seq, Stream): the comment exists only when the
// statement has a doc, so that a statement without one generates what it always did.
func (cs *compiledStmt) docVariant(lead string) string {
	if cs.Doc == "" {
		return ""
	}
	return cs.docComment(lead)
}

// docComment is the Go doc comment of one generated method of the statement: lead (the sentence that says what
// the method is, when it is not the statement's own method) and the statement's doc: text, as "//" lines, each
// ending in a newline. It is empty for a statement without a doc and a method without a lead.
func (cs *compiledStmt) docComment(lead string) string {
	var b bytes.Buffer
	if lead != "" {
		b.WriteString("// " + lead + "\n")
	}
	if cs.Doc != "" {
		if lead != "" {
			b.WriteString("//\n")
		}
		for _, l := range strings.Split(cs.Doc, "\n") {
			if l == "" {
				b.WriteString("//\n")
			} else {
				b.WriteString("// " + l + "\n")
			}
		}
	}
	return b.String()
}

func compileStatement(id uint32, spec StatementSpec, sd stmtDialect) (*compiledStmt, error) {
	if !isValidGoIdent(spec.Name) {
		return nil, at(fmt.Errorf("sqlgen: invalid statement name %q", spec.Name), "name")
	}
	if first, _ := utf8.DecodeRuneInString(spec.Name); !unicode.IsUpper(first) {
		return nil, at(fmt.Errorf("sqlgen: statement name %q must be an exported Go identifier (start with an upper-case letter), e.g. %q", spec.Name, strings.ToUpper(spec.Name[:1])+spec.Name[1:]), "name")
	}
	if reservedStatementNames[spec.Name] {
		return nil, at(fmt.Errorf("statement name %q collides with a method generated on *Queries / *Pipeline; rename it", spec.Name), "name")
	}
	kind := spec.Kind
	switch kind {
	case KindExec, KindOne, KindMany, KindSubquery:
	default:
		return nil, at(fmt.Errorf("statement %s: invalid kind %q (must be exec, one, many, or subquery)", spec.Name, spec.Kind), "kind")
	}
	if spec.ResultType != "" {
		if kind == KindExec || kind == KindSubquery {
			return nil, at(fmt.Errorf("statement %s: result_type %q is not allowed on kind %q", spec.Name, spec.ResultType, kind), "result_type")
		}
		if !isValidGoIdent(spec.ResultType) {
			return nil, at(fmt.Errorf("statement %s: invalid result_type identifier %q", spec.Name, spec.ResultType), "result_type")
		}
		if types.Universe.Lookup(spec.ResultType) != nil {
			return nil, at(fmt.Errorf("statement %s: result_type %q is a predeclared Go identifier; result_type names the generated row struct, so pick another name (a statement with a single output column and no result_type returns that column's value directly)", spec.Name, spec.ResultType), "result_type")
		}
		if !token.IsExported(spec.ResultType) {
			return nil, at(fmt.Errorf("statement %s: result_type %q must be an exported Go identifier (start with an upper-case letter): the generated file declares unexported names of its own", spec.Name, spec.ResultType), "result_type")
		}
		if reservedTypeNames[spec.ResultType] {
			return nil, at(fmt.Errorf("statement %s: result_type %q collides with a type or function declared in every generated file; rename it", spec.Name, spec.ResultType), "result_type")
		}
	}
	trimmedSQL := strings.TrimSpace(spec.SQL)
	if trimmedSQL == "" {
		return nil, at(fmt.Errorf("statement %s: SQL is empty", spec.Name), "sql")
	}

	cs := &compiledStmt{
		lx:             lexerFor(sd.family),
		ID:             id,
		Name:           spec.Name,
		Doc:            normalizeDoc(spec.Doc),
		Kind:           kind,
		BatchParamIdx:  -1,
		ValuesParamIdx: -1,
		dialect:        sd.family,
	}

	parser := &stmtParser{
		spec:          spec,
		paramsByCanon: make(map[string]int),
		blocksByName:  make(map[string]uint8),
		cs:            cs,
		sd:            sd,
		lx:            lexerFor(sd.family),
	}

	if err := parser.scanSpan(trimmedSQL, &cs.Root, true); err != nil {
		return nil, at(err, "sql")
	}
	if parser.selDistinct || parser.compound {
		// A condition column would change which rows a DISTINCT keeps, and only the first SELECT of a
		// compound statement would get it.
		removeSlotKind(&cs.Root, genrt.SlotColPreds)
	}
	if parser.compound || parser.selGuardBad || parser.selGuardClose {
		// The HAVING guard would only filter the first SELECT of a compound statement, and cannot be
		// placed around an optional block; the MySQL flavor wraps such a statement instead (or, when it
		// is ordered, runs it on the sequential path).
		removeSlotKind(&cs.Root, genrt.SlotSelectGuardOpen)
		removeSlotKind(&cs.Root, genrt.SlotSelectGuardClose)
		removeSlotKind(&cs.Root, genrt.SlotSelectGuardHaving)
	}

	if kind == KindExec && len(cs.Cols) > 0 {
		return nil, at(fmt.Errorf("statement %s: kind \"exec\" cannot declare output columns (use \"one\" or \"many\" for RETURNING)", spec.Name), "kind")
	}
	if (kind == KindOne || kind == KindMany) && len(cs.Cols) == 0 {
		return nil, at(fmt.Errorf("statement %s: kind %q requires at least one output column", spec.Name, kind), "sql")
	}

	if cs.HasSeek && !cs.HasOrder {
		return nil, at(fmt.Errorf("statement %s: sqlgen.Seek requires a paired sqlgen.Order(...) directive in the same statement", spec.Name), "sql")
	}
	if cs.HasSeek && parser.topCompound {
		// it would filter one arm only: the rows of the others would come back on every page
		return nil, at(fmt.Errorf("statement %s: sqlgen.Seek cannot page a UNION, INTERSECT or EXCEPT (it would filter one arm only); select from the compound statement as a derived table and put sqlgen.Seek outside it", spec.Name), "sql")
	}
	if cs.HasOrder {
		for _, rawRef := range parser.rawOrderCols {
			// The column is named by its output name or alias, or by its expression ("b.id"), in that order of
			// preference, the order in which ORDER BY reads a bare name ("x AS y, (x + 1) AS x" sorts x by
			// x + 1); the first kind that matches decides, and two columns of that kind are an error (the
			// cursor would otherwise read the wrong row field). A qualified name is never matched by its last
			// part: "b.score" next to "abs(b.score - 2) AS score" is the table column for ORDER BY and the
			// keyset predicate, while the cursor would read the alias.
			byExpr := func(c colDef) bool {
				return strings.EqualFold(c.SQLExpr, rawRef) || strings.EqualFold(selectItemExpr(c.SQLExpr), rawRef)
			}
			byName := func(c colDef) bool { return strings.EqualFold(c.RawName, rawRef) }
			matchedIdx := -1
			for _, kind := range []func(c colDef) bool{byName, byExpr} {
				for idx, col := range cs.Cols {
					if col.CondBlock != "" || !kind(col) {
						continue
					}
					if matchedIdx >= 0 {
						return nil, at(fmt.Errorf("statement %s: sqlgen.Order column %q matches the output columns %s and %s; write the expression of the one you mean (for example %s)", spec.Name, rawRef, cs.Cols[matchedIdx].FieldName, col.FieldName, cs.Cols[matchedIdx].SQLExpr), "sql")
					}
					matchedIdx = idx
				}
				if matchedIdx >= 0 {
					break
				}
			}
			for _, prev := range cs.OrderCols {
				if prev.ColIdx == matchedIdx {
					return nil, at(fmt.Errorf("statement %s: sqlgen.Order lists the column %q twice", spec.Name, rawRef), "sql")
				}
			}
			if matchedIdx < 0 {
				hint := ""
				if dot := strings.LastIndexByte(rawRef, '.'); dot >= 0 {
					short := rawRef[dot+1:]
					if slices.ContainsFunc(cs.Cols, func(c colDef) bool { return c.CondBlock == "" && strings.EqualFold(c.RawName, short) }) {
						hint = fmt.Sprintf(" (a qualified name must be the expression of a selected column; to sort by the output column %s, write %s)", short, short)
					}
				}
				return nil, at(fmt.Errorf("statement %s: sqlgen.Order column %q does not match any unconditional SELECT output column%s", spec.Name, rawRef, hint), "sql")
			}
			matchedCol := cs.Cols[matchedIdx]
			for idx, col := range cs.Cols {
				// a conditional column (never matched) of that output name is what ORDER BY sorts by when selected
				if idx != matchedIdx && byName(col) {
					return nil, at(fmt.Errorf("statement %s: sqlgen.Order column %q names the output column %s and is the output name of the conditional column %s, which ORDER BY sorts by when it is selected; rename one of them", spec.Name, rawRef, matchedCol.FieldName, col.FieldName), "sql")
				}
			}
			if cs.HasSeek && isNullableGoType(matchedCol.GoType) {
				return nil, at(fmt.Errorf("statement %s: nullable sort column %q (%s) cannot be used with sqlgen.Seek; wrap the column in COALESCE(%s, default) AS %s:<non-null-type>", spec.Name, rawRef, matchedCol.GoType, rawRef, matchedCol.RawName), "sql")
			}
			cs.OrderCols = append(cs.OrderCols, orderColRef{
				RawRef:    rawRef,
				ColIdx:    matchedIdx,
				FieldName: matchedCol.FieldName,
				GoType:    matchedCol.GoType,
			})
		}
	}

	// Section 4.4: Unconditional SlotSelectCols splicing whenever len(UncondCols) > 1
	if len(cs.UncondCols) > 1 && parser.projActive && !parser.projHasParamSlot &&
		parser.projStartSegIdx == parser.projEndSegIdx &&
		!parser.topCompound && (!parser.selDistinct || parser.distinctOn) &&
		!startsWithSelectModifier(parser.lx, cs.UncondCols[0].SQLExpr) && !refersByPosition(parser.lx, flatSQL(&cs.Root)) {
		segIdx := parser.projStartSegIdx
		origSeg := cs.Root.Segments[segIdx]
		prefix := origSeg[:parser.projStartByteIdx]
		suffix := origSeg[parser.projEndByteIdx:]

		newSegs := make([]string, 0, len(cs.Root.Segments)+1)
		newSegs = append(newSegs, cs.Root.Segments[:segIdx]...)
		newSegs = append(newSegs, prefix, suffix)
		newSegs = append(newSegs, cs.Root.Segments[segIdx+1:]...)

		newSlots := make([]slotRef, 0, len(cs.Root.Slots)+1)
		newSlots = append(newSlots, cs.Root.Slots[:segIdx]...)
		newSlots = append(newSlots, slotRef{Kind: genrt.SlotSelectCols, ParamIdx: -1})
		newSlots = append(newSlots, cs.Root.Slots[segIdx:]...)

		cs.Root.Segments = newSegs
		cs.Root.Slots = newSlots
		for _, uc := range cs.UncondCols {
			e := uc.SQLExpr
			if parser.lx.endsInLineComment(e) {
				e += "\n" // the projection writes ", " and the next column after it
			}
			cs.SelectColExprs = append(cs.SelectColExprs, e)
		}
	}

	cs.SelectCols = len(cs.SelectColExprs) > 0
	if cs.SelectCols {
		cs.ForcedCols = cs.forcedColBits()
	}
	if err := checkNoUnresolvedParams(spec.Name, &cs.Root, sd.family); err != nil {
		return nil, at(err, "sql")
	}
	cs.SortKeys, cs.SortKeyMods = parser.sortKeys()
	if cs.HasSeek {
		exprs, err := parser.seekExprs()
		if err != nil {
			return nil, at(err, "sql")
		}
		cs.SeekExprs = exprs
	}
	if cs.HasOrder {
		cs.OrderSQL = parser.orderSQL()
	}
	if sd.known && sd.style == genrt.DialectDollar {
		cs.With = analyzeWith(cs.lx, cs.Root.Segments)
	}

	style, err := resolveArgsStyle(spec.Name, spec.Args)
	if err != nil {
		return nil, at(err, "args")
	}
	cs.StructArgs = style == ArgsStruct

	if cs.Conds, err = compileConds(spec, cs, sd); err != nil {
		return nil, err
	}

	if err := cs.assignBlockParams(); err != nil {
		return nil, at(err, "sql")
	}

	// Fields of the generated params structs (the argument of the struct style, the internal value of every
	// method) share one namespace: parameters and the SelectCols projection mask. A collision would otherwise
	// surface as a Go compile error in the generated file. The struct style reserves SelectCols for every
	// statement, a positional one only when it has the projection.
	owners := map[string]string{}
	if cs.StructArgs || cs.SelectCols {
		owners["SelectCols"] = "the generated SelectCols projection mask"
	}
	if cs.StructArgs && cs.hasBlocks() {
		owners[cs.Name+"Params"] = "the embedded " + cs.Name + "Params of the statement's internal params value"
	}
	for _, prm := range cs.Params {
		if prev, dup := owners[prm.FieldName]; dup {
			return nil, at(fmt.Errorf("statement %s: parameter %q maps to Go field %q, which collides with %s; rename it", spec.Name, prm.RawName, prm.FieldName, prev), "sql")
		}
		owners[prm.FieldName] = fmt.Sprintf("parameter %q", prm.RawName)
	}

	if kind == KindOne || kind == KindMany {
		switch {
		case spec.ResultType != "":
			// result_type only names (and shares) the row struct, even for a single column.
			cs.RowTypeName = spec.ResultType
		case len(cs.Cols) == 1 && cs.Cols[0].CondBlock == "":
			// One output column and no result_type: the statement returns the column's value itself.
			cs.RowTypeName = cs.Cols[0].GoType
			cs.ScalarResult = true
		default:
			cs.RowTypeName = spec.Name + "Row"
		}
	}

	// Section 4.6.3: Exact CanBatch and CanStream predicates
	collectionOccs := cs.TotalSlices + cs.TotalTuples
	if (kind == KindExec || kind == KindMany) &&
		collectionOccs == 1 &&
		cs.TotalSubs == 0 &&
		!cs.HasOrder &&
		!cs.HasSeek {
		for _, sl := range cs.Root.Slots {
			if sl.Kind == genrt.SlotTupleSlice {
				cs.CanBatch = true
				cs.CanStream = true
				cs.BatchParamIdx = sl.ParamIdx
				cs.BatchIsTuple = true
				cs.BatchArity = len(sl.Tuple.Fields)
				cs.ScalarParamCnt = countScalarPlaceholders(cs.Root.Slots)
				cs.MaxRowsPerStmt = max(1, (32766-cs.ScalarParamCnt)/max(1, cs.BatchArity))
				break
			}
			if sl.Kind == genrt.SlotSlice {
				cs.CanBatch = true
				cs.CanStream = true
				cs.BatchParamIdx = sl.ParamIdx
				cs.BatchIsTuple = false
				cs.BatchArity = 1
				cs.ScalarParamCnt = countScalarPlaceholders(cs.Root.Slots)
				cs.MaxRowsPerStmt = max(1, 32766-cs.ScalarParamCnt)
				break
			}
		}
	}

	if id != 0 { // 0: the probe statement of a condition, checked with the statement it is declared on
		if err := checkChunking(cs, spec.ScalarFunctions); err != nil {
			return nil, at(err, "scalar_functions")
		}
		if cs.CanBatch && !cs.Decomposable {
			cs.CanStream = false
		}
	}

	cs.IsStatic = cs.TotalSlices == 0 &&
		cs.TotalTuples == 0 &&
		cs.TotalSubs == 0 &&
		len(cs.Blocks) == 0 &&
		!cs.StructArgs &&
		!cs.HasOrder &&
		!cs.HasSeek

	if id != 0 { // 0: the probe statement of a condition, checked with the statement it is declared on
		if err := checkRenderedPlaceholders(cs, sd); err != nil {
			return nil, at(err, "sql")
		}
	}
	return cs, nil
}

var autoImportPrefixes = map[string]string{
	"time.":   "time",
	"json.":   "encoding/json",
	"big.":    "math/big",
	"netip.":  "net/netip",
	"url.":    "net/url",
	"driver.": "database/sql/driver",
}

// importPackageNames returns the package names an import path can plausibly declare: every path segment,
// without a ".vN" suffix and without a "go-" prefix ("github.com/x/go-uuid", "gopkg.in/x/uuid.v1",
// "github.com/gofrs/uuid/v5" all provide "uuid").
func importPackageNames(path string) []string {
	var names []string
	for _, seg := range strings.Split(path, "/") {
		if i := strings.LastIndex(seg, ".v"); i > 0 {
			seg = seg[:i]
		}
		names = append(names, seg, strings.TrimPrefix(seg, "go-"))
	}
	return names
}

// qualifiedPackages lists the package qualifiers ("uuid" in "[]uuid.UUID") a Go type expression refers to.
func qualifiedPackages(t string) []string {
	var out []string
	for i := 0; i < len(t); i++ {
		if !isIdentStartByte(t[i]) || (i > 0 && isIdentContByte(t[i-1])) {
			continue
		}
		j := i + 1
		for j < len(t) && isIdentContByte(t[j]) {
			j++
		}
		if j+1 < len(t) && t[j] == '.' && isIdentStartByte(t[j+1]) {
			out = append(out, t[i:j])
		}
		i = j - 1
	}
	return out
}

func resolveImports(cfg *Config, stmts []*compiledStmt, rootPkg, genrtPkg string) ([]string, error) {
	impSet := map[string]bool{
		"context":      true,
		"database/sql": true,
		rootPkg:        true,
		genrtPkg:       true,
	}
	hasStatic := false
	hasSort := false
	hasByteSliceSort := false
	hasStream := false
	hasIter := false

	for _, s := range stmts {
		if s.IsStatic && s.Kind != KindSubquery {
			hasStatic = true
		}
		if s.Kind == KindMany || s.CanStream {
			hasIter = true
		}
		if s.CanStream {
			hasStream = true
		}
		for _, p := range s.Params {
			if p.HasSort {
				hasSort = true
				if p.ElemGoType == "[]byte" || p.ElemGoType == "[]uint8" {
					hasByteSliceSort = true
				}
			}
			if p.Tuple != nil {
				if p.Tuple.HasSort {
					hasSort = true
				}
				for _, f := range p.Tuple.Fields {
					if f.HasSort && (f.GoType == "[]byte" || f.GoType == "[]uint8") {
						hasByteSliceSort = true
					}
				}
			}
		}
	}
	used := declaredTypes(stmts)
	for _, u := range used {
		for prefix, pkg := range autoImportPrefixes {
			search := u.goType
			for {
				idx := strings.Index(search, prefix)
				if idx < 0 {
					break
				}
				if idx == 0 || !isIdentContByte(search[idx-1]) {
					impSet[pkg] = true
					break
				}
				search = search[idx+len(prefix):]
			}
		}
	}
	if hasStatic {
		impSet["sync/atomic"] = true
	}
	if hasIter {
		impSet["iter"] = true
	}
	if hasStream {
		impSet["sync"] = true
	}
	if hasSort {
		impSet["slices"] = true
	}
	if hasByteSliceSort {
		impSet["bytes"] = true
	}
	for _, extra := range cfg.ExtraImports {
		trimmed := strings.TrimSpace(extra)
		if trimmed != "" {
			impSet[trimmed] = true
		}
	}
	// A qualified type whose package is not imported would only fail later, in the generated file.
	known := map[string]bool{"sql": true}
	for imp := range impSet {
		for _, n := range importPackageNames(imp) {
			known[n] = true
		}
	}
	for _, u := range used {
		for _, pkg := range qualifiedPackages(u.goType) {
			// The generated file names sqlgen's own packages so: a configuration cannot import another of that name.
			if pkg == path.Base(rootPkg) || pkg == path.Base(genrtPkg) {
				return nil, inStatement(u.index, at(fmt.Errorf("statement %s: type %q: the package name %q is taken by sqlgen's own import in the generated file; give the package of your type another name", u.owner, u.goType, pkg), u.at...))
			}
			if !known[pkg] {
				return nil, inStatement(u.index, at(fmt.Errorf("statement %s: type %q uses package %q which is not imported; add its import path to extra_imports", u.owner, u.goType, pkg), u.at...))
			}
		}
	}
	out := make([]string, 0, len(impSet))
	for k := range impSet {
		out = append(out, k)
	}
	slices.Sort(out)
	return out, nil
}

// valuesNeedPlainInsert reports whether the values of an INSERT ... VALUES list (segs: the text around its
// placeholders, one value list) contain one that the gated form of the INSERT (INSERT ... SELECT) cannot carry
// with the plain statement's meaning. Such an INSERT, when gated, runs on the sequential path
// (genrt.UngatableInsertValue). The values that cannot be carried:
//   - DEFAULT, or DEFAULT(col): an INSERT ... SELECT has none;
//   - on the MySQL flavor, a column name (bare or quoted): VALUES may refer to a column set earlier in the
//     row, a SELECT may not (a word the scan does not know as a keyword counts as one: a false positive only
//     costs the batch); a subquery's own names are its tables' and are not read;
//   - for the rows of a multi-row INSERT on the PostgreSQL flavor (rows), a value that is only a string
//     literal or NULL, which the plain statement types by the target column and the gated rows (a CTE's
//     VALUES) type as text.
func valuesNeedPlainInsert(lx sqlLexer, segs []string, rows bool) bool {
	const field = "\x00" // where a placeholder goes, between two segments
	joined := strings.Join(segs, field)
	depth := 0
	var item []string // the significant tokens of the current value: "'" for a string, a word, or a byte
	for i := 0; i <= len(joined); i++ {
		if i == len(joined) || joined[i] == ',' && depth == 0 {
			if rows && len(item) == 1 && (item[0] == "'" || item[0] == "null") {
				return true
			}
			item = item[:0]
			continue
		}
		end, kind, _ := lx.token(joined, i)
		switch {
		case kind == tokComment:
		case kind == tokString:
			if n := len(item); n > 0 && item[n-1] != "'" && isIdentStartByte(item[n-1][0]) &&
				isIdentContByte(joined[i-1]) {
				item = item[:n-1] // a literal's prefix (E'...', _utf8mb4'...', X'...'): one string
			}
			item = append(item, "'")
		case kind == tokQuotedIdent:
			if lx.fam == lexMySQL {
				return true // `col`
			}
			item = append(item, "\"")
		case joined[i] == '(' && startsQuery(lx, joined, i+1):
			// a subquery: its names are its own tables' (and an INSERT ... SELECT gives it the same outer scope)
			close, err := findMatchingParen(lx, joined, i)
			if err != nil {
				close = len(joined) - 1
			}
			item = append(item, "(")
			end = close + 1
		case isIdentStartByte(joined[i]) || joined[i] >= '0' && joined[i] <= '9':
			end = i + 1
			for end < len(joined) && isIdentContByte(joined[end]) {
				end++
			}
			word := strings.ToLower(joined[i:end])
			item = append(item, word)
			qualified := i > 0 && strings.IndexByte(".@$", joined[i-1]) >= 0
			if qualified || joined[i] <= '9' {
				break // a name's part, a variable, a number
			}
			if word == "default" {
				return true
			}
			call := followedBy(joined, lx.skipBlank(joined, end), "(")
			if lx.fam == lexMySQL && !call && !mysqlValueWords[word] && !(end < len(joined) && (joined[end] == '\'' || joined[end] == '"')) {
				return true // a column of the row (a word followed by a quote prefixes a literal)
			}
		default:
			end = i + 1
			switch joined[i] {
			case '(', '[':
				depth++
			case ')', ']':
				depth--
			}
			if !isSpaceByte(joined[i]) {
				item = append(item, joined[i:end])
			}
		}
		if end > i {
			i = end - 1
		}
	}
	return false
}

// mysqlValueWords are the MySQL keywords a value of an INSERT's VALUES list may hold that are not columns:
// any other word not followed by "(" is read as a column (valuesNeedPlainInsert).
var mysqlValueWords = func() map[string]bool {
	m := map[string]bool{}
	for _, w := range strings.Fields(`null true false unknown and or not xor is in between like regexp rlike escape
		sounds member of case when then else end as interval binary collate div mod distinct using
		current_timestamp current_date current_time current_user localtime localtimestamp utc_date utc_time
		utc_timestamp microsecond second minute hour day week month quarter year second_microsecond
		minute_microsecond minute_second hour_microsecond hour_second hour_minute day_microsecond day_second
		day_minute day_hour year_month signed unsigned integer int char nchar date datetime time decimal
		double float real json`) {
		m[w] = true
	}
	return m
}()

func buildRuntimeDescriptor(cs *compiledStmt, blk *parsedBlock) *genrt.QueryDescriptor {
	d := &genrt.QueryDescriptor{
		Name:           cs.Name,
		StmtID:         cs.ID,
		StmtVerb:       cs.StmtVerb,
		HasReturning:   cs.HasReturning,
		TopOrderBy:     cs.TopOrderBy,
		SortKeys:       cs.SortKeys,
		SortKeyMods:    cs.SortKeyMods,
		SelectColExprs: cs.SelectColExprs,
		Segments:       blk.Segments,
	}
	for _, sl := range blk.Slots {
		d.Slots = append(d.Slots, genrt.Slot{Kind: sl.Kind})
	}
	return d
}

// resultExpr returns the expression of an output column without its alias ("id AS order_id" -> "id",
// "COUNT(*) n" -> "COUNT(*)"): what a MariaDB RETURNING list can reference to forward the column's value.
func resultExpr(c colDef) string {
	e := strings.TrimSpace(c.SQLExpr)
	if e == "" {
		return c.RawName
	}
	name := regexp.QuoteMeta(c.RawName)
	for _, re := range []string{`(?is)\s+AS\s+` + name + `$`, `(?is)\s+` + name + `$`} {
		if loc := regexp.MustCompile(re).FindStringIndex(e); loc != nil {
			return strings.TrimSpace(e[:loc[0]])
		}
	}
	return e
}

func sanitizeTypeIdent(t string) string {
	var buf []byte
	for i := 0; i < len(t); i++ {
		c := t[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			buf = append(buf, c)
		} else {
			buf = append(buf, '_')
		}
	}
	return string(buf)
}

func emitCompareExpr(b *bytes.Buffer, goType, lhs, rhs string, desc bool) {
	a, bExpr := lhs, rhs
	if desc {
		a, bExpr = rhs, lhs
	}
	switch goType {
	case "time.Time":
		fmt.Fprintf(b, "if c := %s.Compare(%s); c != 0 {\n\t\treturn c\n\t}\n", a, bExpr)
	case "[]byte", "[]uint8":
		fmt.Fprintf(b, "if c := bytes.Compare(%s, %s); c != 0 {\n\t\treturn c\n\t}\n", a, bExpr)
	default:
		fmt.Fprintf(b, "if %s < %s {\n\t\treturn -1\n\t}\n\tif %s > %s {\n\t\treturn 1\n\t}\n", a, bExpr, a, bExpr)
	}
}

// Generate validates cfg and generates formatted Go source code.
//
// An error names where in the configuration it is: see ParseYAML and ParseYAMLFile.
func Generate(cfg Config) ([]byte, error) {
	out, err := generate(cfg)
	if err != nil {
		return nil, cfg.src.locate(cfg, err)
	}
	return out, nil
}

func generate(cfg Config) ([]byte, error) {
	if !isValidGoIdent(cfg.PackageName) {
		return nil, at(fmt.Errorf("sqlgen: invalid package name %q", cfg.PackageName), "package")
	}
	dialect, err := parseDialect(cfg.Dialect)
	if err != nil {
		return nil, at(err, "dialect")
	}
	if len(cfg.Statements) == 0 {
		return nil, at(errors.New("sqlgen: configuration must contain at least one statement"), "statements")
	}

	const rootImport = "github.com/CAFxX/sqlgen"
	const genrtImport = "github.com/CAFxX/sqlgen/genrt"

	seenStmts := make(map[string]bool, len(cfg.Statements))
	compiled := make([]*compiledStmt, 0, len(cfg.Statements))

	rowStructs := make(map[string][]colDef)
	rowStructOwner := make(map[string]string) // the statement that first declared a shared result_type
	rowProjected := make(map[string]bool)     // a statement returning the row type has the SelectCols projection
	var rowStructOrder []string
	tupleStructs := make(map[string]*tupleStructDef)
	var tupleStructOrder []string
	streamTupleStructs := make(map[string]bool)

	for i, spec := range cfg.Statements {
		if seenStmts[spec.Name] {
			return nil, inStatement(i, fmt.Errorf("sqlgen: duplicate statement name %q", spec.Name))
		}
		seenStmts[spec.Name] = true

		cs, err := compileStatement(uint32(i+1), spec, stmtDialect{known: true, style: dialect, family: cfg.Dialect})
		if err != nil {
			return nil, inStatement(i, err)
		}
		if err := checkWrites(cs, cfg.Dialect, spec.AllowUnfiltered); err != nil {
			key := "sql"
			if spec.AllowUnfiltered {
				key = "allow_unfiltered"
			}
			return nil, inStatement(i, at(err, key))
		}
		cs.Pkg = cfg.PackageName
		cs.Dollar = dialect == genrt.DialectDollar
		if cs.IsStatic {
			rtDesc := buildRuntimeDescriptor(cs, &cs.Root)
			cs.StaticSQL = genrt.BuildComposedSQL(rtDesc, &genrt.RenderInput{}, dialect)
		}
		compiled = append(compiled, cs)

		if cs.hasRowStruct() {
			rowProjected[cs.RowTypeName] = rowProjected[cs.RowTypeName] || cs.SelectCols
			if prevCols, exists := rowStructs[cs.RowTypeName]; exists {
				owner := rowStructOwner[cs.RowTypeName]
				if len(prevCols) != len(cs.Cols) {
					return nil, inStatement(i, at(fmt.Errorf("sqlgen: conflicting shared result_type %q: statement %s declares %d columns (%s), statement %s declares %d (%s); a shared result_type needs the same columns in the same order",
						cs.RowTypeName, owner, len(prevCols), colList(prevCols), cs.Name, len(cs.Cols), colList(cs.Cols)), "result_type"))
				}
				for cIdx := range prevCols {
					if prevCols[cIdx].FieldName != cs.Cols[cIdx].FieldName || prevCols[cIdx].GoType != cs.Cols[cIdx].GoType {
						return nil, inStatement(i, at(fmt.Errorf("sqlgen: conflicting shared result_type %q: column %d is %s %s in statement %s but %s %s in statement %s; a shared result_type needs the same columns in the same order",
							cs.RowTypeName, cIdx+1,
							prevCols[cIdx].FieldName, prevCols[cIdx].GoType, owner,
							cs.Cols[cIdx].FieldName, cs.Cols[cIdx].GoType, cs.Name,
						), "result_type"))
					}
				}
			} else {
				rowStructs[cs.RowTypeName] = cs.Cols
				rowStructOwner[cs.RowTypeName] = cs.Name
				rowStructOrder = append(rowStructOrder, cs.RowTypeName)
			}
		}

		for _, p := range cs.Params {
			if p.Kind == paramTupleSlice && p.Tuple != nil {
				if prevT, exists := tupleStructs[p.Tuple.Name]; exists {
					if len(prevT.Fields) != len(p.Tuple.Fields) {
						return nil, inStatement(i, at(fmt.Errorf("sqlgen: conflicting tuple struct %q in statement %s", p.Tuple.Name, cs.Name), "sql"))
					}
					for fIdx := range prevT.Fields {
						if prevT.Fields[fIdx].FieldName != p.Tuple.Fields[fIdx].FieldName || prevT.Fields[fIdx].GoType != p.Tuple.Fields[fIdx].GoType {
							return nil, inStatement(i, at(fmt.Errorf("sqlgen: conflicting tuple struct %q field %d in statement %s", p.Tuple.Name, fIdx, cs.Name), "sql"))
						}
					}
					if p.Tuple.HasSort {
						prevT.HasSort = true
						for fIdx := range p.Tuple.Fields {
							if p.Tuple.Fields[fIdx].HasSort {
								prevT.Fields[fIdx].HasSort = true
								prevT.Fields[fIdx].Desc = p.Tuple.Fields[fIdx].Desc
							}
						}
					}
				} else {
					tupleStructs[p.Tuple.Name] = p.Tuple
					tupleStructOrder = append(tupleStructOrder, p.Tuple.Name)
				}
				if cs.CanStream {
					streamTupleStructs[p.Tuple.Name] = true
				}
			}
		}
	}

	imports, err := resolveImports(&cfg, compiled, rootImport, genrtImport)
	if err != nil {
		return nil, err
	}
	renamePackageShadows(compiled)
	var b bytes.Buffer

	b.WriteString("// Code generated by sqlgen. DO NOT EDIT.\n\n")
	fmt.Fprintf(&b, "package %s\n\n", cfg.PackageName)
	b.WriteString("import (\n")
	for _, imp := range imports {
		fmt.Fprintf(&b, "\t%s\n", strconv.Quote(imp))
	}
	b.WriteString(")\n\n")

	dialectConst := "genrt.DialectDollar"
	if dialect == genrt.DialectQuestion {
		dialectConst = "genrt.DialectQuestion"
	}
	b.WriteString("// The runtime contract this file was generated for: it does not compile against another.\n")
	b.WriteString("const _ = genrt.GeneratedCodeV5\n\n")
	fmt.Fprintf(&b, "const sqlDialect = %s\n", dialectConst)
	fmt.Fprintf(&b, "const sqlEngine = %s\n\n", engineConst[cfg.Dialect])

	numStatic := 0
	staticIdxByStmt := make(map[uint32]int)
	for _, cs := range compiled {
		if cs.IsStatic && cs.Kind != KindSubquery {
			staticIdxByStmt[cs.ID] = numStatic
			numStatic++
		}
	}

	b.WriteString("// Queries executes strongly-typed SQL statements backed by a two-tier adaptive statement cache.\n")
	b.WriteString("type Queries struct {\n")
	b.WriteString("\tdb          *sql.DB\n")
	b.WriteString("\tcache       *genrt.StmtCache\n")
	b.WriteString("\ttxCache     *genrt.TxStmtCache\n")
	b.WriteString("\tusePrepared bool\n")
	if numStatic > 0 {
		fmt.Fprintf(&b, "\tfastSlots   *[%d]atomic.Pointer[genrt.ManagedStmt]\n", numStatic)
	}
	b.WriteString("}\n\n")

	b.WriteString("// New creates a new Queries instance with a dedicated StmtCache configured by opts. The views made by\n")
	b.WriteString("// WithTx and WithPrepared share it.\n")
	b.WriteString("func New(db *sql.DB, opts ...sqlgen.CacheOption) *Queries {\n")
	b.WriteString("\treturn &Queries{\n")
	b.WriteString("\t\tdb:          db,\n")
	b.WriteString("\t\tcache:       genrt.NewStmtCache(opts...),\n")
	b.WriteString("\t\tusePrepared: true,\n")
	if numStatic > 0 {
		fmt.Fprintf(&b, "\t\tfastSlots:   new([%d]atomic.Pointer[genrt.ManagedStmt]),\n", numStatic)
	}
	b.WriteString("\t}\n")
	b.WriteString("}\n\n")

	b.WriteString("// CacheStats returns aggregated telemetry across all 16 statement cache shards.\n")
	b.WriteString("func (q *Queries) CacheStats() sqlgen.CacheStats { return q.cache.Stats() }\n\n")

	b.WriteString("// Close closes the underlying StmtCache.\n")
	b.WriteString("func (q *Queries) Close() error {\n")
	b.WriteString("\tif q.txCache != nil {\n")
	b.WriteString("\t\treturn q.txCache.Close()\n")
	b.WriteString("\t}\n")
	b.WriteString("\treturn q.cache.Close()\n")
	b.WriteString("}\n\n")

	b.WriteString("// WithPrepared returns a shallow copy of q with Tier-2 prepared statement usage toggled.\n")
	b.WriteString("func (q *Queries) WithPrepared(enabled bool) *Queries {\n")
	b.WriteString("\tcp := *q\n")
	b.WriteString("\tcp.usePrepared = enabled\n")
	b.WriteString("\treturn &cp\n")
	b.WriteString("}\n\n")

	b.WriteString("// Tx returns the transaction q runs in: the one of the *Queries an InTx callback receives, or of a WithTx view.\n")
	b.WriteString("// Other generated packages join it with their own WithTx(tx) (and Close that view when they are done), so\n")
	b.WriteString("// that one InTx, which owns the retries, covers all of them. It is nil when q is not in a transaction. In a\n")
	b.WriteString("// nested InTx call it on that one's *Queries, so that what you run on the transaction is part of it.\n")
	b.WriteString("func (q *Queries) Tx() *sql.Tx {\n")
	b.WriteString("\tif q.txCache == nil {\n\t\treturn nil\n\t}\n")
	b.WriteString("\treturn q.txCache.Tx()\n")
	b.WriteString("}\n\n")

	b.WriteString("// WithTx returns a Queries view bound to tx with safe ManagedStmt reference tracking. tx must not be nil.\n")
	b.WriteString("func (q *Queries) WithTx(tx *sql.Tx) *Queries {\n")
	b.WriteString("\tcp := *q\n")
	b.WriteString("\tcp.txCache = genrt.NewTxStmtCache(tx)\n")
	b.WriteString("\treturn &cp\n")
	b.WriteString("}\n\n")

	b.WriteString("// InTx executes fn inside a database transaction with optional retry policy. Called on a view that is\n")
	b.WriteString("// already in a transaction (WithTx, or the *Queries of an enclosing InTx) it runs fn in that transaction\n")
	b.WriteString("// and does not retry: the outermost InTx owns the retries, the commit and the rollback. txOpts must then be nil.\n")
	b.WriteString("func (q *Queries) InTx(ctx context.Context, txOpts *sql.TxOptions, fn func(*Queries) error, opts ...sqlgen.TxOption) error {\n")
	b.WriteString("\tif fn == nil {\n\t\treturn sqlgen.ErrNilArgument\n\t}\n")
	b.WriteString("\treturn genrt.RunTxWithRetry(ctx, q.db, q.cache, q.txCache, txOpts, opts, func(tc *genrt.TxStmtCache) error {\n")
	b.WriteString("\t\ttxQ := *q\n")
	b.WriteString("\t\ttxQ.txCache = tc\n")
	b.WriteString("\t\treturn fn(&txQ)\n")
	b.WriteString("\t})\n")
	b.WriteString("}\n\n")

	// Emit Pipeline wrapper type
	b.WriteString("// Pipeline queues strongly-typed SQL operations for single-roundtrip execution or sequential fallback.\n")
	b.WriteString("type Pipeline struct {\n")
	b.WriteString("\tp *genrt.Pipeline\n")
	b.WriteString("\tq *Queries // nil for a view made by WrapPipeline\n")
	b.WriteString("}\n\n")

	b.WriteString("// Pipeline creates a new Pipeline bound to ctx.\n")
	b.WriteString("func (q *Queries) Pipeline(ctx context.Context) *Pipeline {\n")
	b.WriteString("\treturn &Pipeline{p: genrt.NewPipeline(ctx, q.db, q.cache, q.txCache, q.usePrepared, sqlEngine), q: q}\n")
	b.WriteString("}\n\n")

	b.WriteString("// PipelineTx executes a transactional pipeline batch with optional retry policy.\n")
	b.WriteString("func (q *Queries) PipelineTx(ctx context.Context, txOpts *sql.TxOptions, fn func(*Pipeline) error, opts ...sqlgen.TxOption) error {\n")
	b.WriteString("\tif fn == nil {\n\t\treturn sqlgen.ErrNilArgument\n\t}\n")
	b.WriteString("\treturn genrt.RunPipelineTx(ctx, q.db, q.cache, q.txCache, q.usePrepared, sqlEngine, txOpts, opts, func(p *genrt.Pipeline) error {\n")
	b.WriteString("\t\treturn fn(&Pipeline{p: p, q: q})\n")
	b.WriteString("\t})\n")
	b.WriteString("}\n\n")

	b.WriteString("// WrapPipeline returns this package's view of p, a pipeline (or If arm) of another generated package\n")
	b.WriteString("// (pass its Runtime()): the operations queued on the view join p, in queue order, in p's transaction\n")
	b.WriteString("// and round trip. p keeps its database, transaction, cache and lifecycle; the view cannot Flush it. An\n")
	b.WriteString("// operation fails the pipeline with sqlgen.ErrInvalidArgument when p runs on another engine.\n")
	b.WriteString("func WrapPipeline(p *sqlgen.Pipeline) *Pipeline {\n")
	b.WriteString("\tif !genrt.ValidPipeline((*genrt.Pipeline)(p)) {\n")
	b.WriteString("\t\tpanic(\"sqlgen: WrapPipeline of a nil or zero *sqlgen.Pipeline: pass the Runtime() of a pipeline\")\n")
	b.WriteString("\t}\n")
	b.WriteString("\treturn &Pipeline{p: (*genrt.Pipeline)(p)}\n")
	b.WriteString("}\n\n")

	b.WriteString("// Runtime returns the pipeline pl queues on, for the WrapPipeline of another generated package.\n")
	b.WriteString("func (pl *Pipeline) Runtime() *sqlgen.Pipeline { return (*sqlgen.Pipeline)(pl.p) }\n\n")

	b.WriteString("// Abort fails the pipeline with err when the operation runs (inside an If arm: when the arm is taken);\n")
	b.WriteString("// the transaction rolls back, or, inside a Try block, that block does.\n")
	b.WriteString("func (pl *Pipeline) Abort(err error) { pl.p.Abort(err) }\n\n")

	b.WriteString("// Flush runs the queued operations (outside PipelineTx). A view made by\n")
	b.WriteString("// WrapPipeline cannot flush: the pipeline's owner does.\n")
	b.WriteString("func (pl *Pipeline) Flush() error {\n")
	b.WriteString("\tif pl.q == nil {\n")
	b.WriteString("\t\treturn genrt.RefuseViewFlush(pl.p)\n")
	b.WriteString("\t}\n")
	b.WriteString("\treturn pl.p.Flush()\n")
	b.WriteString("}\n\n")

	b.WriteString("// If starts an If chain on pl: fn queues the arm's operations on the handle it receives, which runs\n")
	b.WriteString("// them only when cond holds. That handle can queue only while fn runs, and no other handle can meanwhile.\n")
	b.WriteString("// Add arms with ElseIf and Else (at most one arm runs); Taken(i) reports which one ran.\n")
	b.WriteString("func (pl *Pipeline) If(cond sqlgen.PipelineCond, fn func(*Pipeline)) *sqlgen.IfChain[*Pipeline] {\n")
	b.WriteString("\treturn (*sqlgen.IfChain[*Pipeline])(genrt.If(pl.p, genrt.PipelineCond(cond), fn, pl.arm))\n")
	b.WriteString("}\n\n")
	b.WriteString("// Try queues a Try block on pl: fn queues the operations of its body on the handle it receives, and their\n")
	b.WriteString("// writes stand only if all of them succeed. A failed assertion, an Abort or an unresolved forwarded argument\n")
	b.WriteString("// rolls the block back, runs the alternative added with Else, and lets the pipeline go on; any other error\n")
	b.WriteString("// fails the pipeline. Err says what became of the block once the pipeline ran.\n")
	b.WriteString("func (pl *Pipeline) Try(fn func(*Pipeline)) *sqlgen.Try[*Pipeline] {\n")
	b.WriteString("\treturn (*sqlgen.Try[*Pipeline])(genrt.QueueTry(pl.p, fn, pl.arm))\n")
	b.WriteString("}\n\n")
	b.WriteString("func (pl *Pipeline) arm(h *genrt.Pipeline) *Pipeline { return &Pipeline{p: h, q: pl.q} }\n\n")

	// Emit tuple struct definitions, chunk pools, and presort comparators
	for _, tName := range tupleStructOrder {
		td := tupleStructs[tName]
		fmt.Fprintf(&b, "type %s struct {\n", td.Name)
		for _, f := range td.Fields {
			fmt.Fprintf(&b, "\t%s %s\n", f.FieldName, f.GoType)
		}
		b.WriteString("}\n\n")

		if streamTupleStructs[tName] {
			poolName := lowerFirstIdent(td.Name) + "ChunkPool"
			fmt.Fprintf(&b, "var %s = sync.Pool{\n", poolName)
			fmt.Fprintf(&b, "\tNew: func() any {\n\t\ts := make([]%s, 0, 256)\n\t\treturn &s\n\t},\n", td.Name)
			b.WriteString("}\n\n")
		}

		if td.HasSort {
			fmt.Fprintf(&b, "func compare%s(a, b %s) int {\n", td.Name, td.Name)
			for _, f := range td.Fields {
				if !f.HasSort {
					continue
				}
				b.WriteString("\t")
				emitCompareExpr(&b, f.GoType, "a."+f.FieldName, "b."+f.FieldName, f.Desc)
			}
			b.WriteString("\treturn 0\n}\n\n")

			fmt.Fprintf(&b, "func is%sSorted(rows []%s) bool {\n", td.Name, td.Name)
			b.WriteString("\tfor i := 1; i < len(rows); i++ {\n")
			fmt.Fprintf(&b, "\t\tif compare%s(rows[i-1], rows[i]) > 0 {\n\t\t\treturn false\n\t\t}\n", td.Name)
			b.WriteString("\t}\n\treturn true\n}\n\n")
		}
	}

	// Chunk buffers of the Stream methods of 1D-slice statements, one pool per element type (the pools of
	// tuple-slice statements are declared with their tuple struct above).
	emittedStreamPool := make(map[string]bool)
	for _, cs := range compiled {
		if !cs.CanStream || cs.BatchIsTuple {
			continue
		}
		elem := cs.Params[cs.BatchParamIdx].ElemGoType
		if name := streamPoolName(cs); !emittedStreamPool[name] {
			emittedStreamPool[name] = true
			fmt.Fprintf(&b, "var %s = sync.Pool{\n", name)
			fmt.Fprintf(&b, "\tNew: func() any {\n\t\ts := make([]%s, 0, 256)\n\t\treturn &s\n\t},\n", elem)
			b.WriteString("}\n\n")
		}
	}

	// Emit 1D slice presort helpers for each unique (elemGoType, desc) pair
	emittedSliceSort := make(map[string]bool)
	for _, cs := range compiled {
		for _, p := range cs.Params {
			if p.Kind == paramSlice && p.HasSort {
				dirTag := "Asc"
				if p.Desc {
					dirTag = "Desc"
				}
				typeIdent := sanitizeTypeIdent(p.ElemGoType)
				key := typeIdent + "_" + dirTag
				if emittedSliceSort[key] {
					continue
				}
				emittedSliceSort[key] = true

				fmt.Fprintf(&b, "func compare%s%s(a, b %s) int {\n\t", typeIdent, dirTag, p.ElemGoType)
				emitCompareExpr(&b, p.ElemGoType, "a", "b", p.Desc)
				b.WriteString("\treturn 0\n}\n\n")

				fmt.Fprintf(&b, "func is%s%sSorted(s []%s) bool {\n", typeIdent, dirTag, p.ElemGoType)
				b.WriteString("\tfor i := 1; i < len(s); i++ {\n")
				fmt.Fprintf(&b, "\t\tif compare%s%s(s[i-1], s[i]) > 0 {\n\t\t\treturn false\n\t\t}\n", typeIdent, dirTag)
				b.WriteString("\t}\n\treturn true\n}\n\n")
			}
		}
	}

	options, err := checkPackageNames(compiled, rowStructOrder, rowStructOwner, tupleStructOrder)
	if err != nil {
		return nil, err
	}

	// Emit result row struct definitions
	for _, rName := range rowStructOrder {
		cols := rowStructs[rName]
		emitRowDoc(&b, rName, cols, rowProjected[rName])
		fmt.Fprintf(&b, "type %s struct {\n", rName)
		for _, c := range cols {
			fmt.Fprintf(&b, "\t%s %s\n", c.FieldName, c.GoType)
		}
		b.WriteString("}\n\n")
	}

	for _, cs := range compiled {
		emitStatementCode(&b, cs, staticIdxByStmt)
		emitConds(&b, cs)
	}
	for _, o := range options {
		emitBlockOption(&b, o)
	}

	formatted, err := format.Source(b.Bytes())
	if err != nil {
		return nil, fmt.Errorf("sqlgen: gofmt failed: %w\n--- raw source ---\n%s", err, b.String())
	}
	return formatted, nil
}

// blockDescriptor builds the runtime descriptor of a statement block (the root block with isRoot), the value
// that emitBlockLiteral writes into the generated file. Building the value first gives the generated code
// and the verification plan (plan.go) one source: a plan renders exactly the SQL the generated code renders.
func blockDescriptor(cs *compiledStmt, blk *parsedBlock, isRoot bool) *genrt.QueryDescriptor {
	d := &genrt.QueryDescriptor{Segments: blk.Segments, NumSlices: blk.NumSlices, NumTuples: blk.NumTuples, NumSubs: blk.NumSubs}
	if isRoot {
		d.Name = cs.Name
		d.Package = cs.Pkg
		d.StmtVerb = cs.StmtVerb
		d.TopOrderBy = cs.TopOrderBy
		d.SortKeys = cs.SortKeys
		d.SortKeyMods = cs.SortKeyMods
		d.HasReturning = cs.HasReturning
		d.DataModCTE = cs.With.dataMod
		d.Ungatable = cs.gateShape()
		if cs.With.dataMod && cs.With.hoistable {
			d.HoistWith, d.WithSeg, d.WithEnd, d.WithMain = true, cs.With.seg, cs.With.end, cs.With.main
		}
		d.StaticSQL = cs.StaticSQL
		d.SelectColExprs = cs.SelectColExprs
		if cs.Kind == KindOne {
			// what RowFuture.Arg forwards (it needs exactly one column)
			d.ResultCols = make([]string, len(cs.Cols))
			for i, c := range cs.Cols {
				d.ResultCols[i] = c.RawName
			}
			if len(cs.Cols) == 1 {
				if d.ResultExpr = resultExpr(cs.Cols[0]); cs.lx.endsInLineComment(d.ResultExpr) {
					d.ResultExpr += "\n" // the runtime writes more after it
				}
			}
		}
		for _, oc := range cs.OrderCols {
			d.OrderCols = append(d.OrderCols, oc.RawRef)
		}
		if !slices.Equal(cs.SeekExprs, d.OrderCols) {
			d.SeekExprs = cs.SeekExprs
		}
		if !slices.Equal(cs.OrderSQL, d.OrderCols) {
			d.OrderSQL = cs.OrderSQL
		}
	}
	for _, sl := range blk.Slots {
		rs := genrt.Slot{Kind: sl.Kind}
		switch sl.Kind {
		case genrt.SlotTupleSlice:
			rs.Tuple = &genrt.TupleDescriptor{Segments: sl.Tuple.Segments, NumFields: len(sl.Tuple.Fields)}
		case genrt.SlotOptBlock:
			rs.FlagBit = sl.FlagBit
			rs.Inner = blockDescriptor(cs, sl.Inner, false)
		}
		d.Slots = append(d.Slots, rs)
	}
	return d
}

// gateShape classifies the statement for its gated form (see genrt.Ungatable): the gates a gated operation
// needs (an If arm; on the MySQL flavor also a Try block, or an earlier assertion) have a sound place in a
// SELECT (around it, or in its HAVING), in an UPDATE's or DELETE's WHERE (before ORDER BY, LIMIT and RETURNING),
// and in an INSERT whose rows are one VALUES list (INSERT ... SELECT <row> ... WHERE <gates>); every other
// statement, gated, runs on the sequential path.
func (cs *compiledStmt) gateShape() genrt.Ungatable {
	switch {
	case cs.With.dataMod:
		return genrt.UngatableDataModCTE
	case cs.StmtVerb == genrt.VerbOther:
		return genrt.UngatableStatement
	case cs.StmtVerb != genrt.VerbInsert:
		return cs.ungatable
	}
	blk, rows := &cs.Root, false
	for i, sl := range blk.Slots {
		switch sl.Kind {
		case genrt.SlotInsertValuesOpen:
			// the one-row value list: the segments up to the matching close
			rows = true
			for j := i + 1; j < len(blk.Slots); j++ {
				if blk.Slots[j].Kind == genrt.SlotInsertValuesClose {
					if valuesNeedPlainInsert(cs.lx, blk.Segments[i+1:j+1], false) {
						return genrt.UngatableInsertValue
					}
					break
				}
			}
		case genrt.SlotInsertTupleValuesOpen:
			rows = true
			if valuesNeedPlainInsert(cs.lx, blk.Slots[i+1].Tuple.Segments, cs.Dollar) {
				return genrt.UngatableInsertValue
			}
		}
	}
	if !rows {
		return genrt.UngatableInsertRows
	}
	return cs.ungatable
}

// ungatableNames spells each statement shape as the generated code writes it (GateOK, the zero value, omitted).
var ungatableNames = map[genrt.Ungatable]string{
	genrt.UngatableStatement:         "genrt.UngatableStatement",
	genrt.UngatableInsertRows:        "genrt.UngatableInsertRows",
	genrt.UngatableInsertValue:       "genrt.UngatableInsertValue",
	genrt.UngatableInsertTail:        "genrt.UngatableInsertTail",
	genrt.UngatableClauseInBlock:     "genrt.UngatableClauseInBlock",
	genrt.UngatableDataModCTE:        "genrt.UngatableDataModCTE",
	genrt.UngatableExecutableComment: "genrt.UngatableExecutableComment",
	genrt.UngatableSelectInto:        "genrt.UngatableSelectInto",
}

// slotKindNames spells each slot kind as the generated code writes it.
var slotKindNames = map[genrt.SlotKind]string{
	genrt.SlotScalar:                 "genrt.SlotScalar",
	genrt.SlotSlice:                  "genrt.SlotSlice",
	genrt.SlotTupleSlice:             "genrt.SlotTupleSlice",
	genrt.SlotQuery:                  "genrt.SlotQuery",
	genrt.SlotSelectCols:             "genrt.SlotSelectCols",
	genrt.SlotOptBlock:               "genrt.SlotOptBlock",
	genrt.SlotSeek:                   "genrt.SlotSeek",
	genrt.SlotOrder:                  "genrt.SlotOrder",
	genrt.SlotBranchGuardOpen:        "genrt.SlotBranchGuardOpen",
	genrt.SlotBranchGuardClose:       "genrt.SlotBranchGuardClose",
	genrt.SlotBranchGuardWhere:       "genrt.SlotBranchGuardWhere",
	genrt.SlotInsertValuesOpen:       "genrt.SlotInsertValuesOpen",
	genrt.SlotInsertValuesClose:      "genrt.SlotInsertValuesClose",
	genrt.SlotInsertTupleValuesOpen:  "genrt.SlotInsertTupleValuesOpen",
	genrt.SlotInsertTupleValuesClose: "genrt.SlotInsertTupleValuesClose",
	genrt.SlotColPreds:               "genrt.SlotColPreds",
	genrt.SlotSelectGuardOpen:        "genrt.SlotSelectGuardOpen",
	genrt.SlotSelectGuardClose:       "genrt.SlotSelectGuardClose",
	genrt.SlotSelectGuardHaving:      "genrt.SlotSelectGuardHaving",
}

// stmtVerbNames spells the statement verbs the generated code writes (VerbOther is the zero value, omitted).
var stmtVerbNames = map[genrt.StmtVerb]string{
	genrt.VerbSelect: "genrt.VerbSelect",
	genrt.VerbInsert: "genrt.VerbInsert",
	genrt.VerbUpdate: "genrt.VerbUpdate",
	genrt.VerbDelete: "genrt.VerbDelete",
}

// emitBlockLiteral writes d (built by blockDescriptor) as a Go composite literal.
func emitBlockLiteral(b *bytes.Buffer, d *genrt.QueryDescriptor, isRoot bool) {
	b.WriteString("&genrt.QueryDescriptor{\n")
	if isRoot {
		fmt.Fprintf(b, "\tName: %s,\n", strconv.Quote(d.Name))
		if d.Package != "" {
			fmt.Fprintf(b, "\tPackage: %s,\n", strconv.Quote(d.Package))
		}
		if v, ok := stmtVerbNames[d.StmtVerb]; ok {
			b.WriteString("\tStmtVerb: " + v + ",\n")
		}
		if d.TopOrderBy {
			b.WriteString("\tTopOrderBy: true,\n")
		}
		emitStringSlice(b, "SortKeys", d.SortKeys)
		emitStringSlice(b, "SortKeyMods", d.SortKeyMods)
		if d.HasReturning {
			b.WriteString("\tHasReturning: true,\n")
		}
		if d.DataModCTE {
			b.WriteString("\tDataModCTE: true,\n")
		}
		if d.HoistWith {
			fmt.Fprintf(b, "\tHoistWith: true, WithSeg: %d, WithEnd: %d, WithMain: %d,\n", d.WithSeg, d.WithEnd, d.WithMain)
		}
		if d.StaticSQL != "" {
			fmt.Fprintf(b, "\tStaticSQL: %s,\n", strconv.Quote(d.StaticSQL))
		}
		if d.Ungatable != genrt.GateOK {
			v, ok := ungatableNames[d.Ungatable]
			if !ok {
				// a shape left out would be written as GateOK, and gated without a place for its gates
				panic(fmt.Sprintf("sqlgen: statement %s: no name for its gate shape %d", d.Name, d.Ungatable))
			}
			b.WriteString("\tUngatable: " + v + ",\n")
		}
	}
	b.WriteString("\tSegments: []string{")
	for i, seg := range d.Segments {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(strconv.Quote(seg))
	}
	b.WriteString("},\n")
	if len(d.Slots) > 0 {
		b.WriteString("\tSlots: []genrt.Slot{\n")
		for _, sl := range d.Slots {
			b.WriteString("\t\t{Kind: " + slotKindNames[sl.Kind])
			switch sl.Kind {
			case genrt.SlotTupleSlice:
				b.WriteString(", Tuple: &genrt.TupleDescriptor{Segments: []string{")
				for j, ts := range sl.Tuple.Segments {
					if j > 0 {
						b.WriteString(", ")
					}
					b.WriteString(strconv.Quote(ts))
				}
				fmt.Fprintf(b, "}, NumFields: %d}", sl.Tuple.NumFields)
			case genrt.SlotOptBlock:
				fmt.Fprintf(b, ", FlagBit: %d, Inner: ", sl.FlagBit)
				emitBlockLiteral(b, sl.Inner, false)
			}
			b.WriteString("},\n")
		}
		b.WriteString("\t},\n")
	}
	if isRoot {
		emitStringSlice(b, "SelectColExprs", d.SelectColExprs)
		if d.ResultCols != nil {
			b.WriteString("\tResultCols: []string{")
			for i, c := range d.ResultCols {
				if i > 0 {
					b.WriteString(", ")
				}
				b.WriteString(strconv.Quote(c))
			}
			b.WriteString("},\n")
			if len(d.ResultCols) == 1 {
				fmt.Fprintf(b, "\tResultExpr: %s,\n", strconv.Quote(d.ResultExpr))
			}
		}
		emitStringSlice(b, "OrderCols", d.OrderCols)
		emitStringSlice(b, "OrderSQL", d.OrderSQL)
		emitStringSlice(b, "SeekExprs", d.SeekExprs)
	}
	if d.NumSlices > 0 {
		fmt.Fprintf(b, "\tNumSlices: %d,\n", d.NumSlices)
	}
	if d.NumTuples > 0 {
		fmt.Fprintf(b, "\tNumTuples: %d,\n", d.NumTuples)
	}
	if d.NumSubs > 0 {
		fmt.Fprintf(b, "\tNumSubs: %d,\n", d.NumSubs)
	}
	b.WriteString("}")
}

// emitRowDoc documents, once and in the place a user reads it, that a row field a call did not fill holds its
// zero value: a column left out of the SelectCols mask of the call, and a column of an optional block
// {?Name: ...} whose option the call did not pass. The zero value is also a real value, so it cannot tell the two apart.
func emitRowDoc(b *bytes.Buffer, name string, cols []colDef, projected bool) {
	var flagged []string
	for _, c := range cols {
		if c.CondBlock != "" {
			flagged = append(flagged, c.FieldName)
		}
	}
	if !projected && len(flagged) == 0 {
		return
	}
	fmt.Fprintf(b, "// %s is a row of the statements that return it. A field the call did not fill holds its zero value:\n", name)
	if projected {
		b.WriteString("// a column left out of the call's SelectCols mask.\n")
	}
	if len(flagged) > 0 {
		fmt.Fprintf(b, "// A column of an optional block (%s) is filled only when the call passes the option of its block.\n", strings.Join(flagged, ", "))
	}
}

func emitSlotArgExpansion(b *bytes.Buffer, cs *compiledStmt, blk *parsedBlock, paramAccess func(p paramDef) string) {
	for _, sl := range blk.Slots {
		switch sl.Kind {
		case genrt.SlotScalar:
			p := cs.Params[sl.ParamIdx]
			fmt.Fprintf(b, "\t*dst = append(*dst, %s)\n", paramAccess(p))
		case genrt.SlotOrder:
			for _, op := range cs.Params {
				if op.Kind == paramOrder {
					fmt.Fprintf(b, "\tif err := genrt.CheckOrder(%q, %q, desc%s.OrderCols, %s.o); err != nil {\n\t\treturn err\n\t}\n", cs.qualName(), op.FieldName, cs.Name, paramAccess(op))
					break
				}
			}
		case genrt.SlotSlice:
			p := cs.Params[sl.ParamIdx]
			acc := paramAccess(p)
			fmt.Fprintf(b, "\tif len(%s) == 0 {\n\t\treturn %s\n\t}\n", acc, emptySliceErr(cs, p))
			if p.HasSort {
				dirTag := "Asc"
				if p.Desc {
					dirTag = "Desc"
				}
				typeIdent := sanitizeTypeIdent(p.ElemGoType)
				fmt.Fprintf(b, "\tif is%s%sSorted(%s) {\n", typeIdent, dirTag, acc)
				fmt.Fprintf(b, "\t\tfor _, v := range %s {\n\t\t\t*dst = append(*dst, v)\n\t\t}\n", acc)
				b.WriteString("\t} else {\n")
				fmt.Fprintf(b, "\t\tidxBuf := genrt.AcquireIndices(len(%s))\n", acc)
				b.WriteString("\t\tidx := *idxBuf\n")
				fmt.Fprintf(b, "\t\tslices.SortFunc(idx, func(i, j int) int { return compare%s%s(%s[i], %s[j]) })\n", typeIdent, dirTag, acc, acc)
				fmt.Fprintf(b, "\t\tfor _, k := range idx {\n\t\t\t*dst = append(*dst, %s[k])\n\t\t}\n", acc)
				b.WriteString("\t\tgenrt.ReleaseIndices(idxBuf)\n")
				b.WriteString("\t}\n")
			} else {
				fmt.Fprintf(b, "\tfor _, v := range %s {\n\t\t*dst = append(*dst, v)\n\t}\n", acc)
			}
			if sl.InList {
				// Copies of the last element, the largest (smallest) of a sorted list: the list stays sorted.
				fmt.Fprintf(b, "\tgenrt.PadArgs(dst, len(%s), padLimit)\n", acc)
			}
		case genrt.SlotTupleSlice:
			p := cs.Params[sl.ParamIdx]
			acc := paramAccess(p)
			fmt.Fprintf(b, "\tif len(%s) == 0 {\n\t\treturn %s\n\t}\n", acc, emptySliceErr(cs, p))
			if sl.Tuple.HasSort {
				fmt.Fprintf(b, "\tif is%sSorted(%s) {\n", sl.Tuple.Name, acc)
				fmt.Fprintf(b, "\t\tfor i := range %s {\n", acc)
				for _, f := range sl.Tuple.Fields {
					fmt.Fprintf(b, "\t\t\t*dst = append(*dst, %s[i].%s)\n", acc, f.FieldName)
				}
				b.WriteString("\t\t}\n\t} else {\n")
				fmt.Fprintf(b, "\t\tidxBuf := genrt.AcquireIndices(len(%s))\n", acc)
				b.WriteString("\t\tidx := *idxBuf\n")
				fmt.Fprintf(b, "\t\tslices.SortFunc(idx, func(i, j int) int { return compare%s(%s[i], %s[j]) })\n", sl.Tuple.Name, acc, acc)
				b.WriteString("\t\tfor _, k := range idx {\n")
				for _, f := range sl.Tuple.Fields {
					fmt.Fprintf(b, "\t\t\t*dst = append(*dst, %s[k].%s)\n", acc, f.FieldName)
				}
				b.WriteString("\t\t}\n\t\tgenrt.ReleaseIndices(idxBuf)\n\t}\n")
			} else {
				fmt.Fprintf(b, "\tfor i := range %s {\n", acc)
				for _, f := range sl.Tuple.Fields {
					fmt.Fprintf(b, "\t\t*dst = append(*dst, %s[i].%s)\n", acc, f.FieldName)
				}
				b.WriteString("\t}\n")
			}
		case genrt.SlotQuery:
			p := cs.Params[sl.ParamIdx]
			acc := paramAccess(p)
			fmt.Fprintf(b, "\tif err := genrt.AppendQueryArgs(&%s, dst, sqlEngine, %q, %q); err != nil {\n\t\treturn err\n\t}\n", acc, cs.qualName(), p.FieldName)
		case genrt.SlotSeek:
			p := cs.Params[sl.ParamIdx]
			acc := paramAccess(p)
			orderExpr, orderField := "genrt.Order(0)", ""
			for _, op := range cs.Params {
				if op.Kind == paramOrder {
					orderExpr, orderField = paramAccess(op)+".o", op.FieldName
					break
				}
			}
			fmt.Fprintf(b, "\tif %s.s.IsActive() {\n", acc)
			fmt.Fprintf(b, "\t\tif err := genrt.AppendSeekArgs(dst, dialect, %q, %q, %q, desc%s.OrderCols, %s, %s.s); err != nil {\n\t\t\treturn err\n\t\t}\n", cs.qualName(), p.FieldName, orderField, cs.Name, orderExpr, acc)
			b.WriteString("\t}\n")
		case genrt.SlotOptBlock:
			fmt.Fprintf(b, "\tif %s {\n", blockCond("p", sl.FlagBit))
			emitSlotArgExpansion(b, cs, sl.Inner, paramAccess)
			b.WriteString("\t}\n")
		}
	}
}

// generatedNames are the exported package-level identifiers generated for the statement besides its methods
// and block constructors: the params structs, the option, mask, order and cursor types, their constants and
// constructors.
// hasRowStruct reports whether the statement returns a row struct (RowTypeName) rather than nothing or the
// value of its one column.
func (cs *compiledStmt) hasRowStruct() bool {
	return (cs.Kind == KindOne || cs.Kind == KindMany) && !cs.ScalarResult
}

func (cs *compiledStmt) generatedNames() []string {
	n := cs.Name
	var names []string
	if cs.StructArgs {
		names = append(names, n+"Params")
		if cs.hasRequiredArgs() {
			names = append(names, n+"PipelineParams")
		}
	}
	if cs.hasBlocks() {
		names = append(names, cs.optionType())
		if cs.hasBlockArgs() {
			names = append(names, cs.pipeOptionType())
		}
	}
	if cs.Kind == KindSubquery || (cs.Kind != KindExec && cs.StmtVerb == genrt.VerbSelect) {
		names = append(names, n+"Query")
	}
	if cs.SelectCols {
		names = append(names, n+"Cols", n+"ColsAll")
		for _, c := range cs.UncondCols {
			names = append(names, n+"Col"+c.FieldName)
		}
	}
	if cs.HasOrder {
		names = append(names, n+"Order", n+"OrderCol", n+"OrderTerm", n+"OrderOf")
		for _, c := range cs.OrderCols {
			names = append(names, n+"OrderBy"+c.FieldName)
		}
	}
	if cs.HasSeek {
		names = append(names, n+"Seek", n+"SeekKey", n+"SeekAt", n+"SeekAfter")
	}
	if len(cs.Conds) > 0 {
		names = append(names, n+"Conds", n+"Where")
	}
	// The unexported helpers that another statement's name, or a tuple struct's, can spell.
	names = append(names, "desc"+n, "expand"+n+"Params")
	if cs.HasArgs {
		names = append(names, "expand"+n+"PipelineParams")
	}
	return names
}

// aliasSuffix matches the "AS alias" that ends a select item.
var aliasSuffix = regexp.MustCompile(`(?i)\s+AS\s+[^\s]+$`)

// selectItemExpr is a select item without its trailing "AS alias".
func selectItemExpr(item string) string {
	return strings.TrimSpace(aliasSuffix.ReplaceAllString(item, ""))
}

// emitMaskCheck emits, at the start of a params expansion, the check that SelectCols holds only bits of the
// statement's columns (a bit the statement does not have is an error, not silently ignored).
func emitMaskCheck(b *bytes.Buffer, cs *compiledStmt) {
	if !cs.SelectCols {
		return
	}
	fmt.Fprintf(b, "\tif err := genrt.CheckCols(%q, uint64(p.SelectCols), uint64(%sColsAll)); err != nil {\n\t\treturn err\n\t}\n", cs.qualName(), cs.Name)
}

// qualName is the statement as the argument errors of its generated code name it: "pkg.Name".
func (cs *compiledStmt) qualName() string { return cs.Pkg + "." + cs.Name }

// emptySliceErr is the expression of the error of the empty collection p of the statement.
func emptySliceErr(cs *compiledStmt, p paramDef) string {
	return fmt.Sprintf("genrt.EmptySliceError(%q, %q)", cs.qualName(), p.FieldName)
}

// emitChunkedMaskCheck is emitMaskCheck for a chunked form, whose chunks expand their arguments without
// looking at errors (and, in sorted order, without expand<Name>Params).
func emitChunkedMaskCheck(b *bytes.Buffer, cs *compiledStmt, indent, onErr string) {
	if !cs.SelectCols {
		return
	}
	fmt.Fprintf(b, "%sif err := genrt.CheckCols(%q, uint64(p.SelectCols), uint64(%sColsAll)); err != nil {\n%s\t%s\n%s}\n", indent, cs.qualName(), cs.Name, indent, onErr, indent)
}

// emitSortHelpers emits the per-statement sort vocabulary. Every type is distinct per statement, so the tokens
// of one statement cannot be passed to another (a compile error): <Stmt>OrderCol (a sort column) and
// <Stmt>OrderTerm (a column with a direction), the <Stmt>OrderBy<Col> constants (each with .Asc() / .Desc()),
// the <Stmt>Order value the statement takes and <Stmt>OrderOf(terms...) that builds it.
func emitSortHelpers(b *bytes.Buffer, tag string, orderCols []orderColRef) {
	fmt.Fprintf(b, "// %sOrderCol is a sort column of %s: %sOrderBy<Col>.Asc() or .Desc() gives it a direction.\n", tag, tag, tag)
	fmt.Fprintf(b, "type %sOrderCol uint8\n\n", tag)
	fmt.Fprintf(b, "// %sOrderTerm is a sort column with a direction, accepted by %sOrderOf.\n", tag, tag)
	fmt.Fprintf(b, "type %sOrderTerm uint8\n\n", tag)
	fmt.Fprintf(b, "func (c %sOrderCol) Asc() %sOrderTerm  { return %sOrderTerm(genrt.Asc(uint8(c))) }\n", tag, tag, tag)
	fmt.Fprintf(b, "func (c %sOrderCol) Desc() %sOrderTerm { return %sOrderTerm(genrt.Desc(uint8(c))) }\n\n", tag, tag, tag)

	b.WriteString("const (\n")
	for idx, oc := range orderCols {
		fmt.Fprintf(b, "\t%sOrderBy%s %sOrderCol = %d\n", tag, oc.FieldName, tag, idx)
	}
	b.WriteString(")\n\n")

	fmt.Fprintf(b, "// %sOrder is the sort of %s, built by %sOrderOf. The zero %sOrder is the order the statement lists:\n", tag, tag, tag, tag)
	fmt.Fprintf(b, "// every sort column, in that order, ascending. A cursor (%sSeek) is only valid with the order it was built under.\n", tag)
	fmt.Fprintf(b, "type %sOrder struct{ o genrt.Order }\n\n", tag)
	fmt.Fprintf(b, "// %sOrderOf returns the sort of the given terms in their order; the last sort column, which breaks every\n", tag)
	b.WriteString("// tie, is appended ascending (or descending after a descending term) when not named. No term is the zero\n")
	b.WriteString("// order. A term list that repeats a column makes the statement fail with sqlgen.ErrInvalidArgument.\n")
	fmt.Fprintf(b, "func %sOrderOf(terms ...%sOrderTerm) %sOrder {\n", tag, tag, tag)
	fmt.Fprintf(b, "\treturn %sOrder{genrt.PackOrder(%d, terms...)}\n", tag, len(orderCols))
	b.WriteString("}\n\n")
}

// emitSeekConstructors emits the keyset cursor of a statement: <Stmt>Seek (the value the statement takes; it
// remembers the order it was built under and is only valid with it), <Stmt>SeekKey (the values of the
// sqlgen.Order columns, by name, so that none can be swapped), <Stmt>SeekAt(order, key) and, when the
// statement has a row type, <Stmt>SeekAfter(row, order).
func emitSeekConstructors(b *bytes.Buffer, cs *compiledStmt) {
	tag := cs.Name
	cols := make([]string, len(cs.OrderCols))
	for i, oc := range cs.OrderCols {
		cols[i] = oc.RawRef
	}
	fmt.Fprintf(b, "// %sSeek is the keyset cursor of %s: the position after one row in the sort order it was built with\n", tag, tag)
	fmt.Fprintf(b, "// (%sSeekAfter, %sSeekAt). It is only valid with that order: any other order makes the statement\n", tag, tag)
	b.WriteString("// fail with sqlgen.ErrInvalidArgument. The zero value is the first page.\n")
	fmt.Fprintf(b, "type %sSeek struct{ s genrt.Seek }\n\n", tag)

	fmt.Fprintf(b, "// %sSeekKey holds the values of the sort columns (%s) of the row a page follows, for\n", tag, strings.Join(cols, ", "))
	fmt.Fprintf(b, "// example the values of a decoded page token. Pass it to %sSeekAt.\n", tag)
	fmt.Fprintf(b, "type %sSeekKey struct {\n", tag)
	for _, oc := range cs.OrderCols {
		fmt.Fprintf(b, "\t%s %s\n", oc.FieldName, oc.GoType)
	}
	b.WriteString("}\n\n")

	fmt.Fprintf(b, "// %sSeekAt returns the cursor positioned after the row with the sort column values key, in order.\n", tag)
	fmt.Fprintf(b, "func %sSeekAt(order %sOrder, key %sSeekKey) %sSeek {\n", tag, tag, tag, tag)
	vals := make([]string, len(cs.OrderCols))
	for i, oc := range cs.OrderCols {
		vals[i] = "key." + oc.FieldName
	}
	// The vals literal is spelled in the function itself and NewSeek is inlined, so a cursor that does not
	// escape the caller costs no allocation for its slice.
	fmt.Fprintf(b, "\treturn %sSeek{genrt.NewSeek(order.o, []any{%s})}\n}\n\n", tag, strings.Join(vals, ", "))
	if cs.RowTypeName == "" {
		return
	}
	fmt.Fprintf(b, "// %sSeekAfter returns the cursor positioned after row in the sort order order: the rows that follow row\n", tag)
	b.WriteString("// when the rows are sorted by order. Use it with that same order as the statement's sort.\n")
	fmt.Fprintf(b, "func %sSeekAfter(row %s, order %sOrder) %sSeek {\n", tag, cs.RowTypeName, tag, tag)
	rowVals := make([]string, len(cs.OrderCols))
	for i, oc := range cs.OrderCols {
		if cs.ScalarResult {
			rowVals[i] = "row"
		} else {
			rowVals[i] = "row." + oc.FieldName
		}
	}
	fmt.Fprintf(b, "\treturn %sSeek{genrt.NewSeek(order.o, []any{%s})}\n}\n\n", tag, strings.Join(rowVals, ", "))
}

// emitColMaskConstants emits the projection mask type of a statement, <Stmt>Cols (distinct per statement, so
// the constants of one statement cannot be passed to another and a mask is not an Order: a compile error),
// and its constants <Stmt>Col<X> and <Stmt>ColsAll.
func emitColMaskConstants(b *bytes.Buffer, prefix string, uncondCols []colDef) {
	fmt.Fprintf(b, "// %sCols selects output columns of %s: OR the %sCol<X> constants together. The zero value\n", prefix, prefix, prefix)
	b.WriteString("// selects every column; a bit that is not one of the constants makes the call fail with\n// sqlgen.ErrInvalidArgument.\n")
	fmt.Fprintf(b, "type %sCols uint64\n\n", prefix)
	b.WriteString("const (\n")
	for i, uc := range uncondCols {
		fmt.Fprintf(b, "\t%sCol%s %sCols = 1 << %d\n", prefix, uc.FieldName, prefix, i)
	}
	fmt.Fprintf(b, "\t%sColsAll %sCols = (1 << %d) - 1\n", prefix, prefix, len(uncondCols))
	b.WriteString(")\n\n")
}

func emitStatementCode(
	b *bytes.Buffer,
	cs *compiledStmt,
	staticIdxByStmt map[uint32]int,
) {
	// SelectCols bitmask constants: one set per statement, <Stmt>Col<X> (a result type shared by several
	// statements does not share them: each statement projects its own columns). Only a statement that has
	// the projection gets them: elsewhere nothing could use them.
	if cs.SelectCols {
		emitColMaskConstants(b, cs.Name, cs.UncondCols)
	}

	// Order and Seek helpers: one set per statement (a result type shared by several statements does not
	// share them: each statement declares its own sqlgen.Order list, so its own sort vocabulary).
	if cs.HasOrder {
		emitSortHelpers(b, cs.Name, cs.OrderCols)
		if cs.HasSeek {
			emitSeekConstructors(b, cs)
		}
	}

	paramsStructName := cs.paramsType()
	emitParamsStructs(b, cs)
	emitOptionTypes(b, cs)

	fmt.Fprintf(b, "var desc%s = genrt.RegisterDescriptor(sqlEngine, ", cs.Name)
	emitBlockLiteral(b, blockDescriptor(cs, &cs.Root, true), true)
	b.WriteString(")\n\n")

	padParam := ""
	if cs.padsLists() {
		padParam = ", padLimit int"
	}
	fmt.Fprintf(b, "func expand%sParams(dst *[]any, dialect genrt.Dialect, p %s%s) error {\n", cs.Name, paramsStructName, padParam)
	b.WriteString("\t_ = dialect\n\t_ = p\n")
	emitMaskCheck(b, cs)
	emitSlotArgExpansion(b, cs, &cs.Root, func(p paramDef) string {
		return "p." + p.FieldName
	})
	b.WriteString("\treturn nil\n")
	b.WriteString("}\n\n")

	// Arg[T] parameters: the Pipeline method takes sqlgen.Arg[T] for them (a value, NULL or one forwarded
	// from an earlier operation) and expands them with genrt.BindArg, which refuses an unset one; every other
	// method keeps T.
	var argParams []int
	for i, prm := range cs.Params {
		if prm.IsArg {
			argParams = append(argParams, i)
		}
	}
	if cs.HasArgs {
		if cs.StructArgs && cs.hasRequiredArgs() {
			name := cs.Name + "PipelineParams"
			fmt.Fprintf(b, "// %s is %sParams for the Pipeline method: an Arg[T] parameter takes a value (sqlgen.Val, or\n// sqlgen.Null for SQL NULL) or one forwarded from an earlier operation of the pipeline (a RowFuture's Arg, an\n// ExecFuture's LastInsertIDArg). An Arg field left unset fails the pipeline (sqlgen.ErrInvalidArgument).\n", name, cs.Name)
			fmt.Fprintf(b, "type %s struct {\n", name)
			for _, prm := range cs.requiredParams() {
				if prm.IsArg {
					fmt.Fprintf(b, "\t%s sqlgen.Arg[%s]\n", prm.FieldName, prm.GoType)
				} else {
					fmt.Fprintf(b, "\t%s %s\n", prm.FieldName, prm.GoType)
				}
			}
			if cs.SelectCols {
				fmt.Fprintf(b, "\tSelectCols %sCols\n", cs.Name)
			}
			b.WriteString("}\n\n")
		}
		fmt.Fprintf(b, "func expand%sPipelineParams(dst *[]any, dialect genrt.Dialect, p %s%s, h *genrt.Pipeline", cs.Name, paramsStructName, padParam)
		for k, pi := range argParams {
			fmt.Fprintf(b, ", fwd%d sqlgen.Arg[%s]", k, cs.Params[pi].GoType)
		}
		b.WriteString(") error {\n")
		b.WriteString("\t_ = dialect\n\t_ = p\n")
		emitMaskCheck(b, cs)
		emitSlotArgExpansion(b, cs, &cs.Root, func(prm paramDef) string {
			for k, pi := range argParams {
				if cs.Params[pi].RawName == prm.RawName {
					return bindArgExpr(cs, "h", prm, fmt.Sprintf("fwd%d", k))
				}
			}
			return "p." + prm.FieldName
		})
		b.WriteString("\treturn nil\n")
		b.WriteString("}\n\n")
	}

	if cs.Kind != KindExec {
		fmt.Fprintf(b, "func expand%sArgs(dst *[]any, dialect genrt.Dialect, params any) error {\n", cs.Name)
		if len(cs.Params) > 0 || len(cs.Blocks) > 0 {
			// A composed query pads its lists as a statement that cannot bound its parameters does.
			fmt.Fprintf(b, "\treturn expand%sParams(dst, dialect, params.(%s)%s)\n", cs.Name, paramsStructName, cs.padArg("genrt.PadListLimit"))
		} else {
			fmt.Fprintf(b, "\treturn expand%sParams(dst, dialect, %s{})\n", cs.Name, paramsStructName)
		}
		b.WriteString("}\n\n")
	}

	sigStr, callStr := cs.signature(false)
	pipeSigStr, _ := cs.signature(true) // Arg[T] parameters take sqlgen.Arg[T]
	sigWithLeadingComma := ""
	callWithLeadingComma := ""
	if sigStr != "" {
		sigWithLeadingComma = ", " + sigStr
		callWithLeadingComma = ", " + callStr
	}

	// Zero-allocation compute<Name>Key helper
	fmt.Fprintf(b, "func compute%sKey(p %s%s) (genrt.VariantKey, uint64, uint64, int) {\n", cs.Name, paramsStructName, padParam)
	b.WriteString("\t_ = p\n")
	b.WriteString("\tvar colMask uint64\n")
	if cs.SelectCols {
		// 0 is the canonical "every column": the static SQL, fast slot and one variant cover it.
		fmt.Fprintf(b, "\tcolMask = uint64(p.SelectCols & %sColsAll)\n", cs.Name)
		if bits := cs.ForcedCols; bits != 0 {
			// The sort/cursor columns (<Name>SeekAfter(row, order) builds the next cursor from them) and the columns the
			// SQL names outside the select list are always selected.
			fmt.Fprintf(b, "\tif colMask != 0 {\n\t\tcolMask |= %#x\n\t}\n", bits)
		}
		fmt.Fprintf(b, "\tif colMask == uint64(%sColsAll) {\n\t\tcolMask = 0\n\t}\n", cs.Name)
	}
	if cs.hasBlocks() {
		b.WriteString("\tflagMask := p.blocks\n")
	} else {
		b.WriteString("\tvar flagMask uint64\n")
	}
	b.WriteString("\tvar orderSpec genrt.Order\n")
	b.WriteString("\tvar hasSeek bool\n")
	for _, p := range cs.Params {
		if p.Kind == paramOrder {
			fmt.Fprintf(b, "\torderSpec = p.%s.o\n", p.FieldName)
		}
		if p.Kind == paramSeek {
			fmt.Fprintf(b, "\thasSeek = p.%s.s.IsActive()\n", p.FieldName)
		}
	}
	b.WriteString("\torderKey := genrt.EncodeOrderKey(orderSpec, hasSeek)\n")
	fmt.Fprintf(b, "\tapproxArgs := %d\n", len(cs.Params)+4)

	totalDims := cs.TotalSlices + cs.TotalTuples + cs.TotalSubs
	// The expansion also fails on an invalid SelectCols mask or Order, and on a cursor of another order.
	canFailExpand := totalDims > 0 || cs.HasSeek || cs.HasOrder || cs.SelectCols
	dimIdx := 0
	var emitFastDims func(blk *parsedBlock, activeCond string)
	emitFastDims = func(blk *parsedBlock, activeCond string) {
		for _, sl := range blk.Slots {
			switch sl.Kind {
			case genrt.SlotSlice:
				n := sl.sentLen("p."+cs.Params[sl.ParamIdx].FieldName, "padLimit")
				dVar := fmt.Sprintf("d%d", dimIdx)
				dimIdx++
				fmt.Fprintf(b, "\tvar %s uint64\n", dVar)
				if activeCond == "" {
					fmt.Fprintf(b, "\t%s = uint64(%s)\n", dVar, n)
					fmt.Fprintf(b, "\tapproxArgs += int(%s)\n", dVar)
				} else {
					fmt.Fprintf(b, "\tif %s {\n\t\t%s = uint64(%s)\n\t\tapproxArgs += int(%s)\n\t}\n", activeCond, dVar, n, dVar)
				}
			case genrt.SlotTupleSlice:
				p := cs.Params[sl.ParamIdx]
				dVar := fmt.Sprintf("d%d", dimIdx)
				dimIdx++
				nf := len(sl.Tuple.Fields)
				fmt.Fprintf(b, "\tvar %s uint64\n", dVar)
				if activeCond == "" {
					fmt.Fprintf(b, "\t%s = uint64(len(p.%s))\n", dVar, p.FieldName)
					fmt.Fprintf(b, "\tapproxArgs += len(p.%s) * %d\n", p.FieldName, nf)
				} else {
					fmt.Fprintf(b, "\tif %s {\n\t\t%s = uint64(len(p.%s))\n\t\tapproxArgs += len(p.%s) * %d\n\t}\n", activeCond, dVar, p.FieldName, p.FieldName, nf)
				}
			case genrt.SlotQuery:
				p := cs.Params[sl.ParamIdx]
				dVar := fmt.Sprintf("d%d", dimIdx)
				dimIdx++
				fmt.Fprintf(b, "\tvar %s uint64\n", dVar)
				if activeCond == "" {
					fmt.Fprintf(b, "\t%s = genrt.QueryShapeTag(p.%s)\n", dVar, p.FieldName)
				} else {
					fmt.Fprintf(b, "\tif %s {\n\t\t%s = genrt.QueryShapeTag(p.%s)\n\t}\n", activeCond, dVar, p.FieldName)
				}
			case genrt.SlotOptBlock:
				emitFastDims(sl.Inner, blockCond("p", sl.FlagBit))
			}
		}
	}
	emitFastDims(&cs.Root, "")

	fmt.Fprintf(b, "\tvk := genrt.MakeVariantKey(desc%s.StmtID, colMask, flagMask, orderKey", cs.Name)
	for di := 0; di < totalDims; di++ {
		fmt.Fprintf(b, ", d%d", di)
	}
	b.WriteString(")\n")
	b.WriteString("\treturn vk, colMask, flagMask, approxArgs\n")
	b.WriteString("}\n\n")

	// Helper to emit stack-allocated RenderInput construction (zero heap allocations on cache hits)
	emitStackRenderInput := func(indent, pVar, padLimit string) {
		var orderField, seekField string
		for _, p := range cs.Params {
			if p.Kind == paramOrder {
				orderField = pVar + "." + p.FieldName + ".o"
			}
			if p.Kind == paramSeek {
				seekField = pVar + "." + p.FieldName + ".s.IsActive()"
			}
		}
		if cs.TotalSlices > 0 {
			fmt.Fprintf(b, "%svar sliceLensBuf [%d]int\n", indent, cs.TotalSlices)
		}
		if cs.TotalTuples > 0 {
			fmt.Fprintf(b, "%svar tupleLensBuf [%d]int\n", indent, cs.TotalTuples)
		}
		if cs.TotalSubs > 0 {
			fmt.Fprintf(b, "%svar subsBuf [%d]sqlgen.Query\n", indent, cs.TotalSubs)
		}
		sc := 0
		tc := 0
		subc := 0
		var fillCoords func(blk *parsedBlock, cond string)
		fillCoords = func(blk *parsedBlock, cond string) {
			for _, sl := range blk.Slots {
				switch sl.Kind {
				case genrt.SlotSlice:
					n := sl.sentLen(pVar+"."+cs.Params[sl.ParamIdx].FieldName, padLimit)
					idx := sc
					sc++
					if cond == "" {
						fmt.Fprintf(b, "%ssliceLensBuf[%d] = %s\n", indent, idx, n)
					} else {
						fmt.Fprintf(b, "%sif %s {\n%s\tsliceLensBuf[%d] = %s\n%s}\n", indent, cond, indent, idx, n, indent)
					}
				case genrt.SlotTupleSlice:
					p := cs.Params[sl.ParamIdx]
					idx := tc
					tc++
					if cond == "" {
						fmt.Fprintf(b, "%stupleLensBuf[%d] = len(%s.%s)\n", indent, idx, pVar, p.FieldName)
					} else {
						fmt.Fprintf(b, "%sif %s {\n%s\ttupleLensBuf[%d] = len(%s.%s)\n%s}\n", indent, cond, indent, idx, pVar, p.FieldName, indent)
					}
				case genrt.SlotQuery:
					p := cs.Params[sl.ParamIdx]
					idx := subc
					subc++
					if cond == "" {
						fmt.Fprintf(b, "%ssubsBuf[%d] = %s.%s\n", indent, idx, pVar, p.FieldName)
					} else {
						fmt.Fprintf(b, "%sif %s {\n%s\tsubsBuf[%d] = %s.%s\n%s}\n", indent, cond, indent, idx, pVar, p.FieldName, indent)
					}
				case genrt.SlotOptBlock:
					fillCoords(sl.Inner, blockCond(pVar, sl.FlagBit))
				}
			}
		}
		fillCoords(&cs.Root, "")

		fmt.Fprintf(b, "%sin := genrt.RenderInput{\n", indent)
		fmt.Fprintf(b, "%s\tColMask:  colMask,\n", indent)
		fmt.Fprintf(b, "%s\tFlagMask: flagMask,\n", indent)
		if orderField != "" {
			fmt.Fprintf(b, "%s\tOrderSpec: %s,\n", indent, orderField)
		}
		if seekField != "" {
			fmt.Fprintf(b, "%s\tHasSeek: %s,\n", indent, seekField)
		}
		if cs.TotalSlices > 0 {
			fmt.Fprintf(b, "%s\tSliceLens: sliceLensBuf[:],\n", indent)
		}
		if cs.TotalTuples > 0 {
			fmt.Fprintf(b, "%s\tTupleLens: tupleLensBuf[:],\n", indent)
		}
		if cs.TotalSubs > 0 {
			fmt.Fprintf(b, "%s\tSubs: subsBuf[:],\n", indent)
		}
		fmt.Fprintf(b, "%s}\n", indent)
	}

	// 1. Currying Constructor (<Name>Query): only for a SELECT (incl. WITH ... SELECT) statement or a kind:
	// subquery, the only shapes a composition slot (IN (...), a CTE body, a derived table) can embed; a
	// data-modifying statement (INSERT/UPDATE/DELETE ... RETURNING) is rejected there by the engines.
	if cs.Kind == KindSubquery || (cs.Kind != KindExec && cs.StmtVerb == genrt.VerbSelect) {
		b.WriteString(cs.docComment(cs.Name + "Query constructs a composable sqlgen.Query without executing it (stateless: no Queries or DB needed)."))
		fmt.Fprintf(b, "func %sQuery(%s) sqlgen.Query {\n", cs.Name, sigStr)
		emitOptionsInit(b, cs, "\t", false, "return genrt.NewInvalidQuery(optErr)")
		emitArgsInit(b, cs, "\t", paramsStructName)
		fmt.Fprintf(b, "\t_, colMask, flagMask, _ := compute%sKey(p%s)\n", cs.Name, cs.padArg("genrt.PadListLimit"))
		emitStackRenderInput("\t", "p", "genrt.PadListLimit")
		fmt.Fprintf(b, "\treturn genrt.NewQuery(desc%s, in, p, expand%sArgs)\n", cs.Name, cs.Name)
		b.WriteString("}\n\n")

	}

	if cs.Kind == KindSubquery {
		return
	}

	fastSlotExpr := "nil"
	pipelineFastSlotExpr := "nil"
	// emitPipeSlot emits, in a Pipeline method, the fast slot of the statement: the one of the Queries that
	// made the pipeline, none on a view made by WrapPipeline (whose pipeline belongs to another cache).
	emitPipeSlot := func() {}
	if slotIdx, ok := staticIdxByStmt[cs.ID]; ok {
		fastSlotExpr = fmt.Sprintf("&q.fastSlots[%d]", slotIdx)
		pipelineFastSlotExpr = "slot"
		if cs.SelectCols {
			// The slot caches one statement; a projected call renders other SQL and must not use it.
			fastSlotExpr = fmt.Sprintf("genrt.FastSlot(colMask, %s)", fastSlotExpr)
			pipelineFastSlotExpr = "genrt.FastSlot(colMask, slot)"
		}
		emitPipeSlot = func() {
			fmt.Fprintf(b, "\tvar slot *atomic.Pointer[genrt.ManagedStmt]\n\tif pl.q != nil {\n\t\tslot = &pl.q.fastSlots[%d]\n\t}\n", slotIdx)
		}
	}

	emitLocalParamsInit := func(indent string) { emitArgsInit(b, cs, indent, paramsStructName) }

	// pipeLocalInit builds p in a Pipeline method. A statement with blocks already built it, with the options
	// (emitOptionsInit, at the top of the method); one with required Arg[T] parameters builds the plain params
	// without them (they only matter to the expansion).
	pipeLocalInit := func() {
		switch {
		case cs.hasBlocks():
		case cs.hasRequiredArgs():
			fmt.Fprintf(b, "\tp := %s\n", cs.paramsLiteral(true))
		default:
			emitLocalParamsInit("\t")
		}
	}
	// emitPadLimit declares padLimit, the longest a call of a statement that is not chunked pads its lists to.
	emitPadLimit := func(indent string) {
		if cs.padsLists() {
			fmt.Fprintf(b, "%spadLimit := genrt.PadListLimit\n", indent)
		}
	}
	// emitPadFallback emits, after the expansion, what makes the key and the arguments again with the lists as
	// they are (padLimit 0) when padding took the statement past the wire's parameter limit: the generated code
	// does not bound the parameters of a statement that is not chunked, and padding must never fail a statement
	// that fits without it. guard prefixes the condition; redo expands again (where the first expansion did not
	// fail, neither does it).
	emitPadFallback := func(indent, guard, redo string) {
		if !cs.padsLists() {
			return
		}
		fmt.Fprintf(b, "%sif %sgenrt.PastParamLimit(sqlDialect, len(*argBuf)) {\n", indent, guard)
		fmt.Fprintf(b, "%s\tpadLimit = 0\n", indent)
		fmt.Fprintf(b, "%s\tvk, _, _, _ = compute%sKey(p, padLimit)\n", indent, cs.Name)
		fmt.Fprintf(b, "%s\t*argBuf = (*argBuf)[:0]\n", indent)
		fmt.Fprintf(b, "%s\t%s\n", indent, redo)
		fmt.Fprintf(b, "%s}\n", indent)
	}
	// emitMethodArgs emits, in a method of a statement that is not chunked, its key (vk, colMask, flagMask) and its
	// arguments in argBuf, released when the method returns; onErr fails the method with err.
	emitMethodArgs := func(indent, onErr string) {
		emitPadLimit(indent)
		fmt.Fprintf(b, "%svk, colMask, flagMask, approxArgs := compute%sKey(p%s)\n", indent, cs.Name, cs.padArg("padLimit"))
		fmt.Fprintf(b, "%sargBuf := genrt.AcquireArgsCap(approxArgs)\n", indent)
		fmt.Fprintf(b, "%sdefer genrt.ReleaseArgs(argBuf)\n", indent)
		expand := fmt.Sprintf("expand%sParams(argBuf, sqlDialect, p%s)", cs.Name, cs.padArg("padLimit"))
		if !canFailExpand {
			fmt.Fprintf(b, "%s_ = %s\n", indent, expand)
		} else {
			fmt.Fprintf(b, "%sif err := %s; err != nil {\n%s\t%s\n%s}\n", indent, expand, indent, onErr, indent)
		}
		emitPadFallback(indent, "", "_ = "+expand)
	}
	pipeExpand := func() {
		var call string
		if !cs.HasArgs {
			call = fmt.Sprintf("expand%sParams(argBuf, sqlDialect, p%s)", cs.Name, cs.padArg("padLimit"))
		} else {
			call = fmt.Sprintf("expand%sPipelineParams(argBuf, sqlDialect, p%s, pl.p", cs.Name, cs.padArg("padLimit"))
			for _, prm := range cs.Params {
				if prm.IsArg {
					call += ", " + cs.argSource(prm)
				}
			}
			call += ")"
		}
		if cs.hasBlocks() {
			// A bad option fails the pipeline before anything is sent, like a bad argument.
			fmt.Fprintf(b, "\texpandErr := optErr\n\tif expandErr == nil {\n\t\texpandErr = %s\n\t}\n", call)
		} else {
			fmt.Fprintf(b, "\texpandErr := %s\n", call)
		}
		emitPadFallback("\t", "expandErr == nil && ", "expandErr = "+call)
	}
	pipeQueue := func() string { return "\tfut := " }
	// pipeReturn emits the end of a Pipeline method: the queued future (a package genrt value) is handed to
	// the caller as its runtime type.
	pipeReturn := func(futType string) {
		if cs.HasArgs {
			b.WriteString("\tpl.p.BindForwarded()\n")
		}
		fmt.Fprintf(b, "\treturn (*%s)(fut)\n", futType)
	}

	// 2. KindExec methods
	if cs.Kind == KindExec {
		b.WriteString(cs.docComment(""))
		fmt.Fprintf(b, "func (q *Queries) %s(ctx context.Context%s) (sql.Result, error) {\n", cs.Name, sigWithLeadingComma)
		emitOptionsInit(b, cs, "\t", false, "return nil, optErr")
		if acc := cs.valuesAccess(); acc != "" {
			// An empty multi-row VALUES collection inserts nothing: a successful no-op, no SQL, no transaction.
			fmt.Fprintf(b, "\tif len(%s) == 0 {\n\t\treturn genrt.BatchExecResult{}, nil\n\t}\n", acc)
		}
		if cs.CanBatch {
			emitExecChunkedBody(b, cs, paramsStructName, emitStackRenderInput)
		} else {
			emitLocalParamsInit("\t")
			emitMethodArgs("\t", "return nil, err")
			emitStackRenderInput("\t", "p", "padLimit")
			fmt.Fprintf(b, "\treturn q.cache.Exec(ctx, q.db, q.txCache, q.usePrepared, vk, desc%s.StmtID, genrt.ComputeBatchShapeTag(colMask, flagMask), 0, %s, sqlDialect, desc%s, &in, (*argBuf)...)\n", cs.Name, fastSlotExpr, cs.Name)
		}
		b.WriteString("}\n\n")

		// Pipeline queuing method for KindExec
		b.WriteString(cs.docComment(""))
		fmt.Fprintf(b, "func (pl *Pipeline) %s(%s) *sqlgen.ExecFuture {\n", cs.Name, pipeSigStr)
		emitOptionsInit(b, cs, "\t", true, "")
		emitPipelineNoop(b, cs, "(*sqlgen.ExecFuture)(pl.p.QueueExecNoop())")
		pipeLocalInit()
		emitPadLimit("\t")
		fmt.Fprintf(b, "\tvk, colMask, flagMask, approxArgs := compute%sKey(p%s)\n", cs.Name, cs.padArg("padLimit"))
		b.WriteString("\targBuf := genrt.AcquireArgsCap(approxArgs)\n")
		pipeExpand()
		emitPipelineTooLargeGuard(b, cs)
		emitStackRenderInput("\t", "p", "padLimit")
		emitPipeSlot()
		fmt.Fprintf(b, "%spl.p.QueueExec(desc%s.StmtID, desc%s, in, vk, %s, argBuf, expandErr)\n", pipeQueue(), cs.Name, cs.Name, pipelineFastSlotExpr)
		pipeReturn("sqlgen.ExecFuture")
		b.WriteString("}\n\n")

		if cs.CanStream {
			emitExecStream(b, cs, paramsStructName)
		}
		return
	}

	emitScanSetup := func(indent string) {
		fmt.Fprintf(b, "%svar item %s\n", indent, cs.RowTypeName)
		if cs.ScalarResult {
			fmt.Fprintf(b, "%sscanDest := [1]any{&item}\n", indent)
			fmt.Fprintf(b, "%sscanSlice := scanDest[:1]\n", indent)
			return
		}
		fmt.Fprintf(b, "%svar scanBuf [%d]any\n", indent, len(cs.Cols))
		if cs.SelectCols {
			fmt.Fprintf(b, "%sscanCount := 0\n", indent)
			fmt.Fprintf(b, "%seffMask := colMask\n", indent)
			fmt.Fprintf(b, "%sif effMask == 0 {\n%s\teffMask = uint64(%sColsAll)\n%s}\n", indent, indent, cs.Name, indent)
			for i, uc := range cs.UncondCols {
				fmt.Fprintf(b, "%sif (effMask & (1 << %d)) != 0 {\n", indent, i)
				fmt.Fprintf(b, "%s\tscanBuf[scanCount] = &item.%s\n", indent, uc.FieldName)
				fmt.Fprintf(b, "%s\tscanCount++\n", indent)
				fmt.Fprintf(b, "%s}\n", indent)
			}
		} else if len(cs.CondCols) > 0 {
			fmt.Fprintf(b, "%sscanCount := %d\n", indent, len(cs.UncondCols))
			for i, uc := range cs.UncondCols {
				fmt.Fprintf(b, "%sscanBuf[%d] = &item.%s\n", indent, i, uc.FieldName)
			}
		} else {
			for i, c := range cs.Cols {
				fmt.Fprintf(b, "%sscanBuf[%d] = &item.%s\n", indent, i, c.FieldName)
			}
			fmt.Fprintf(b, "%sscanSlice := scanBuf[:%d]\n", indent, len(cs.Cols))
			return
		}
		for _, cc := range cs.CondCols {
			fmt.Fprintf(b, "%sif flagMask&(1<<%d) != 0 {\n", indent, cs.blockBit(cc.CondBlock))
			fmt.Fprintf(b, "%s\tscanBuf[scanCount] = &item.%s\n", indent, cc.FieldName)
			fmt.Fprintf(b, "%s\tscanCount++\n", indent)
			fmt.Fprintf(b, "%s}\n", indent)
		}
		fmt.Fprintf(b, "%sscanSlice := scanBuf[:scanCount]\n", indent)
	}

	// The row scanner needs, of the params, only the block mask (and only when a block adds columns): the
	// pipeline closures that scan later capture no more than that.
	blocksSig, blocksArg := "", ""
	if len(cs.CondCols) > 0 {
		blocksSig, blocksArg = ", flagMask uint64", ", flagMask"
	}

	// Emit single unified scan<Name>Row helper (accepts both *sql.Row and *sql.Rows)
	fmt.Fprintf(b, "func scan%sRow(scanner interface{ Scan(...any) error }, dst *%s, colMask uint64%s) error {\n", cs.Name, cs.RowTypeName, blocksSig)
	b.WriteString("\t_ = colMask\n")
	emitScanSetup("\t")
	b.WriteString("\tif err := scanner.Scan(scanSlice...); err != nil {\n\t\treturn err\n\t}\n")
	b.WriteString("\t*dst = item\n\treturn nil\n}\n\n")

	// 3. KindOne method
	if cs.Kind == KindOne {
		b.WriteString(cs.docComment(""))
		fmt.Fprintf(b, "func (q *Queries) %s(ctx context.Context%s) (%s, error) {\n", cs.Name, sigWithLeadingComma, cs.RowTypeName)
		fmt.Fprintf(b, "\tvar zero %s\n", cs.RowTypeName)
		emitOptionsInit(b, cs, "\t", false, "return zero, optErr")
		emitLocalParamsInit("\t")
		emitMethodArgs("\t", "return zero, err")
		b.WriteString("\t_ = colMask\n")
		emitStackRenderInput("\t", "p", "padLimit")
		b.WriteString("\tdefer genrt.BeginParts(q.txCache, true).End() // the row is read after the statement's admission\n")
		fmt.Fprintf(b, "\tsqlRow, call, err := q.cache.QueryRow(ctx, q.db, q.txCache, q.usePrepared, vk, desc%s.StmtID, genrt.ComputeBatchShapeTag(colMask, flagMask), 0, %s, sqlDialect, desc%s, &in, (*argBuf)...)\n", cs.Name, fastSlotExpr, cs.Name)
		b.WriteString("\tif err != nil {\n")
		b.WriteString("\t\treturn zero, err\n")
		b.WriteString("\t}\n")
		fmt.Fprintf(b, "\tvar item %s\n", cs.RowTypeName)
		fmt.Fprintf(b, "\terr = call.EndRow(ctx, q.txCache, sqlEngine, sqlRow, scan%sRow(sqlRow, &item, colMask%s))\n", cs.Name, blocksArg)
		b.WriteString("\tif err != nil {\n")
		b.WriteString("\t\treturn zero, err\n")
		b.WriteString("\t}\n")
		b.WriteString("\treturn item, nil\n")
		b.WriteString("}\n\n")

		// Pipeline queuing method for KindOne
		b.WriteString(cs.docComment(""))
		fmt.Fprintf(b, "func (pl *Pipeline) %s(%s) *sqlgen.RowFuture[%s] {\n", cs.Name, pipeSigStr, cs.RowTypeName)
		emitOptionsInit(b, cs, "\t", true, "")
		pipeLocalInit()
		emitPadLimit("\t")
		fmt.Fprintf(b, "\tvk, colMask, flagMask, approxArgs := compute%sKey(p%s)\n", cs.Name, cs.padArg("padLimit"))
		b.WriteString("\targBuf := genrt.AcquireArgsCap(approxArgs)\n")
		pipeExpand()
		emitStackRenderInput("\t", "p", "padLimit")
		emitPipeSlot()
		fmt.Fprintf(b, "%sgenrt.QueueRow(pl.p, desc%s.StmtID, desc%s, in, vk, %s, argBuf, expandErr,\n", pipeQueue(), cs.Name, cs.Name, pipelineFastSlotExpr)
		emitScanFunc(b, cs, blocksArg)
		b.WriteString("\t)\n")
		pipeReturn("sqlgen.RowFuture[" + cs.RowTypeName + "]")
		b.WriteString("}\n\n")
		return
	}

	// 4. KindMany methods: <Name> (the rows as a slice) and <Name>Seq (the same rows as an iterator).
	b.WriteString(cs.docComment(""))
	fmt.Fprintf(b, "func (q *Queries) %s(ctx context.Context%s) ([]%s, error) {\n", cs.Name, sigWithLeadingComma, cs.RowTypeName)
	if cs.CanBatch && cs.readsOnly() {
		emitSelectChunkedCollect(b, cs, paramsStructName, blocksArg, emitStackRenderInput)
	} else if cs.CanBatch {
		emitManyChunkedCollect(b, cs, paramsStructName, callWithLeadingComma)
	} else {
		if acc := cs.valuesAccess(); acc != "" {
			if cs.hasBlocks() {
				// A bad option fails even a call that inserts nothing.
				emitOptionsInit(b, cs, "\t", false, "return nil, optErr")
				b.WriteString("\t_ = p\n")
			}
			fmt.Fprintf(b, "\tif len(%s) == 0 {\n\t\treturn nil, nil\n\t}\n", acc)
		}
		fmt.Fprintf(b, "\treturn sqlgen.AppendTo(nil, q.%sSeq(ctx%s))\n", cs.Name, callWithLeadingComma)
	}
	b.WriteString("}\n\n")

	if cs.CanBatch {
		emitManyChunkedSeq(b, cs, sigWithLeadingComma, paramsStructName, blocksArg, emitStackRenderInput)
	} else {
		b.WriteString(cs.docVariant(cs.Name + "Seq is " + cs.Name + " returning the rows as an iterator."))
		fmt.Fprintf(b, "func (q *Queries) %sSeq(ctx context.Context%s) iter.Seq2[%s, error] {\n", cs.Name, sigWithLeadingComma, cs.RowTypeName)
		b.WriteString("\treturn func(yield func(" + cs.RowTypeName + ", error) bool) {\n")
		fmt.Fprintf(b, "\t\tvar zero %s\n", cs.RowTypeName)
		emitSeqOptionsInit(b, cs, "\t\t")
		if acc := cs.valuesAccess(); acc != "" {
			fmt.Fprintf(b, "\t\tif len(%s) == 0 {\n\t\t\treturn\n\t\t}\n", acc)
		}
		emitLocalParamsInit("\t\t")
		emitMethodArgs("\t\t", "yield(zero, err)\n\t\t\treturn")
		b.WriteString("\t\t_ = colMask\n")
		emitStackRenderInput("\t\t", "p", "padLimit")
		emitRowsGuard(b)
		fmt.Fprintf(b, "\t\tsqlRows, call, err := q.cache.Query(ctx, q.db, q.txCache, q.usePrepared, vk, desc%s.StmtID, genrt.ComputeBatchShapeTag(colMask, flagMask), 0, %s, sqlDialect, desc%s, &in, (*argBuf)...)\n", cs.Name, fastSlotExpr, cs.Name)
		b.WriteString("\t\tif err != nil {\n")
		b.WriteString("\t\t\tyield(zero, err)\n")
		b.WriteString("\t\t\treturn\n")
		b.WriteString("\t\t}\n")
		// The deferred release covers a panic in the caller's loop body (or in a Scanner); the explicit one frees
		// the connection before an error is handed to the caller (ReleaseRows is idempotent).
		b.WriteString("\t\tdefer genrt.ReleaseRows(q.txCache, sqlEngine, &sqlRows, &call, nil)\n")
		fmt.Fprintf(b, "\t\tvar item %s\n", cs.RowTypeName)
		b.WriteString("\t\tfor sqlRows.Next() {\n")
		b.WriteString("\t\t\tcall.Row()\n")
		fmt.Fprintf(b, "\t\t\tif err := scan%sRow(sqlRows, &item, colMask%s); err != nil {\n", cs.Name, blocksArg)
		b.WriteString("\t\t\t\tgenrt.ReleaseRows(q.txCache, sqlEngine, &sqlRows, &call, err)\n")
		b.WriteString("\t\t\t\tyield(zero, err)\n")
		b.WriteString("\t\t\t\treturn\n")
		b.WriteString("\t\t\t}\n")
		b.WriteString("\t\t\tif !yield(item, nil) {\n")
		b.WriteString("\t\t\t\treturn\n")
		b.WriteString("\t\t\t}\n")
		b.WriteString("\t\t}\n")
		b.WriteString("\t\terr = sqlRows.Err()\n")
		b.WriteString("\t\tgenrt.ReleaseRows(q.txCache, sqlEngine, &sqlRows, &call, err)\n")
		b.WriteString("\t\tif err != nil {\n")
		b.WriteString("\t\t\tyield(zero, err)\n")
		b.WriteString("\t\t}\n")
		b.WriteString("\t}\n")
		b.WriteString("}\n\n")
	}

	// Pipeline queuing method for KindMany
	b.WriteString(cs.docComment(""))
	fmt.Fprintf(b, "func (pl *Pipeline) %s(%s) *sqlgen.SliceFuture[%s] {\n", cs.Name, pipeSigStr, cs.RowTypeName)
	emitOptionsInit(b, cs, "\t", true, "")
	emitPipelineNoop(b, cs, fmt.Sprintf("(*sqlgen.SliceFuture[%s])(genrt.QueueSliceNoop[%s](pl.p, desc%s))", cs.RowTypeName, cs.RowTypeName, cs.Name))
	pipeLocalInit()
	emitPadLimit("\t")
	fmt.Fprintf(b, "\tvk, colMask, flagMask, approxArgs := compute%sKey(p%s)\n", cs.Name, cs.padArg("padLimit"))
	b.WriteString("\targBuf := genrt.AcquireArgsCap(approxArgs)\n")
	pipeExpand()
	emitPipelineTooLargeGuard(b, cs)
	emitStackRenderInput("\t", "p", "padLimit")
	emitPipeSlot()
	fmt.Fprintf(b, "%sgenrt.QueueSlice(pl.p, desc%s.StmtID, desc%s, in, vk, %s, argBuf, expandErr,\n", pipeQueue(), cs.Name, cs.Name, pipelineFastSlotExpr)
	emitScanFunc(b, cs, blocksArg)
	b.WriteString("\t)\n")
	pipeReturn("sqlgen.SliceFuture[" + cs.RowTypeName + "]")
	b.WriteString("}\n\n")

	if cs.CanStream {
		emitManyStream(b, cs, paramsStructName)
	}
}

// emitBatchGlobalPresortSetup emits global index sorting before chunk slicing when the batched collection has HasSort == true.
func emitBatchGlobalPresortSetup(b *bytes.Buffer, cs *compiledStmt, indent, collAccess string) {
	batchParam := cs.Params[cs.BatchParamIdx]
	if cs.BatchIsTuple && batchParam.Tuple != nil && batchParam.Tuple.HasSort {
		fmt.Fprintf(b, "%svar sortedIdx *[]int\n", indent)
		fmt.Fprintf(b, "%sif !is%sSorted(%s) {\n", indent, batchParam.Tuple.Name, collAccess)
		fmt.Fprintf(b, "%s\tsortedIdx = genrt.AcquireIndices(totalRows)\n", indent)
		fmt.Fprintf(b, "%s\tdefer genrt.ReleaseIndices(sortedIdx)\n", indent)
		fmt.Fprintf(b, "%s\tslices.SortFunc(*sortedIdx, func(i, j int) int { return compare%s(%s[i], %s[j]) })\n", indent, batchParam.Tuple.Name, collAccess, collAccess)
		fmt.Fprintf(b, "%s}\n", indent)
	} else if !cs.BatchIsTuple && batchParam.HasSort {
		dirTag := "Asc"
		if batchParam.Desc {
			dirTag = "Desc"
		}
		typeIdent := sanitizeTypeIdent(batchParam.ElemGoType)
		fmt.Fprintf(b, "%svar sortedIdx *[]int\n", indent)
		fmt.Fprintf(b, "%sif !is%s%sSorted(%s) {\n", indent, typeIdent, dirTag, collAccess)
		fmt.Fprintf(b, "%s\tsortedIdx = genrt.AcquireIndices(totalRows)\n", indent)
		fmt.Fprintf(b, "%s\tdefer genrt.ReleaseIndices(sortedIdx)\n", indent)
		fmt.Fprintf(b, "%s\tslices.SortFunc(*sortedIdx, func(i, j int) int { return compare%s%s(%s[i], %s[j]) })\n", indent, typeIdent, dirTag, collAccess, collAccess)
		fmt.Fprintf(b, "%s}\n", indent)
	}
}

// emitBatchChunkExpansion emits argument expansion for a single batch chunk [offset : offset+chunkSize],
// using sortedIdx if non-nil so global presort order is preserved across chunks without mutating caller memory.
func emitBatchChunkExpansion(b *bytes.Buffer, cs *compiledStmt, indent, collAccess, _ string) {
	batchParam := cs.Params[cs.BatchParamIdx]
	hasSort := (cs.BatchIsTuple && batchParam.Tuple != nil && batchParam.Tuple.HasSort) || (!cs.BatchIsTuple && batchParam.HasSort)
	if !hasSort {
		fmt.Fprintf(b, "%s_ = expand%sParams(argBuf, sqlDialect, chunkP%s)\n", indent, cs.Name, cs.padArg("maxRows"))
		return
	}

	// When HasSort is true and sortedIdx == nil, chunkP is already sorted so expand<Name>Params handles it directly.
	fmt.Fprintf(b, "%sif sortedIdx == nil {\n", indent)
	fmt.Fprintf(b, "%s\t_ = expand%sParams(argBuf, sqlDialect, chunkP%s)\n", indent, cs.Name, cs.padArg("maxRows"))
	fmt.Fprintf(b, "%s} else {\n", indent)
	for _, sl := range cs.Root.Slots {
		switch sl.Kind {
		case genrt.SlotScalar:
			p := cs.Params[sl.ParamIdx]
			fmt.Fprintf(b, "%s\t*argBuf = append(*argBuf, chunkP.%s)\n", indent, p.FieldName)
		case genrt.SlotSlice:
			fmt.Fprintf(b, "%s\tidx := (*sortedIdx)[offset : offset+chunkSize]\n", indent)
			fmt.Fprintf(b, "%s\tfor _, k := range idx {\n%s\t\t*argBuf = append(*argBuf, %s[k])\n%s\t}\n", indent, indent, collAccess, indent)
			if sl.InList {
				fmt.Fprintf(b, "%s\tgenrt.PadArgs(argBuf, chunkSize, maxRows)\n", indent)
			}
		case genrt.SlotTupleSlice:
			fmt.Fprintf(b, "%s\tidx := (*sortedIdx)[offset : offset+chunkSize]\n", indent)
			fmt.Fprintf(b, "%s\tfor _, k := range idx {\n", indent)
			for _, f := range sl.Tuple.Fields {
				fmt.Fprintf(b, "%s\t\t*argBuf = append(*argBuf, %s[k].%s)\n", indent, collAccess, f.FieldName)
			}
			fmt.Fprintf(b, "%s\t}\n", indent)
		case genrt.SlotOptBlock:
			fmt.Fprintf(b, "%s\tif %s {\n", indent, blockCond("chunkP", sl.FlagBit))
			for _, innerSl := range sl.Inner.Slots {
				if innerSl.Kind == genrt.SlotScalar {
					ip := cs.Params[innerSl.ParamIdx]
					fmt.Fprintf(b, "%s\t\t*argBuf = append(*argBuf, chunkP.%s)\n", indent, ip.FieldName)
				}
			}
			fmt.Fprintf(b, "%s\t}\n", indent)
		}
	}
	fmt.Fprintf(b, "%s}\n", indent)
}

func buildStreamSignatures(cs *compiledStmt) (sigStream, callBatchArgs string) {
	batchParam := cs.Params[cs.BatchParamIdx]
	seqType := "iter.Seq2[" + batchParam.ElemGoType + ", error]"
	var sig []string
	if cs.StructArgs {
		sig = append(sig, cs.structVar()+" "+cs.Name+"Params", "seq "+seqType)
	} else {
		for _, p := range cs.requiredParams() {
			if p.RawName == batchParam.RawName {
				sig = append(sig, "seq "+seqType)
			} else {
				sig = append(sig, p.ParamName+" "+p.GoType)
			}
		}
		if cs.colsAreVariadic() {
			sig = append(sig, selectColsSig(cs))
		}
	}
	if cs.hasBlocks() {
		sig = append(sig, "opts ..."+cs.optionType())
	}
	chunk := "chunk"
	if cs.StructArgs {
		chunk = "chunkP"
	}
	return ", " + strings.Join(sig, ", "), streamCall(cs, chunk)
}

// streamCall is the argument list (after ctx) that forwards the arguments of a Stream method, with collection in
// place of the batched collection (with the struct style: in place of the params struct).
func streamCall(cs *compiledStmt, collection string) string {
	batchParam := cs.Params[cs.BatchParamIdx]
	var call []string
	if cs.StructArgs {
		call = append(call, collection)
	} else {
		for _, p := range cs.requiredParams() {
			if p.RawName == batchParam.RawName {
				call = append(call, collection)
			} else {
				call = append(call, p.ParamName)
			}
		}
		if cs.colsAreVariadic() {
			call = append(call, selectColsCall)
		}
	}
	if cs.hasBlocks() {
		call = append(call, "opts...")
	}
	return ", " + strings.Join(call, ", ")
}

// The row projection of a positional statement is a trailing variadic argument: the column constants to
// return, combined (OR-ed) into the mask that struct-style statements carry in the SelectCols field. No
// argument returns every column.
const selectColsCall = "selectCols..."

// selectColsSig is the variadic parameter of a positional statement: the statement's own mask type, so the
// constants of another statement do not compile.
func selectColsSig(cs *compiledStmt) string { return "selectCols ..." + cs.Name + "Cols" }

// valuesAccess returns the Go expression of the multi-row VALUES collection of an INSERT statement
// (see compiledStmt.ValuesParamIdx), or "" when the statement has none.
func (cs *compiledStmt) valuesAccess() string {
	if cs.ValuesParamIdx < 0 {
		return ""
	}
	p := cs.Params[cs.ValuesParamIdx]
	if cs.StructArgs {
		return "p." + p.FieldName
	}
	return p.ParamName
}

// forcedColBits returns the SelectCols bits that every non-zero mask also selects, computed once when the
// statement is compiled (cs.ForcedCols):
//   - the sqlgen.Order columns, the columns a Seek cursor is built from;
//   - every column whose output name the statement's SQL outside its select list uses (ORDER BY total,
//     GROUP BY k, HAVING total > 0, in an optional block or not): dropping the column would leave that
//     reference dangling, or rebind it to a table column of the same name.
//
// The name match is deliberately conservative, since selecting a column too many costs a few bytes and
// selecting one too few is invalid SQL: it ignores case and quoting ("total", `total`, [total]) and does
// not skip string literals or comments. It leaves out only a name qualified by a table (t.total, which is
// never the output column), a name followed by "(" (a function call), and a column that is the bare
// column of the same name (SELECT id ... ORDER BY id: without it, id is the same table column) unless the
// name follows a HAVING (MySQL and MariaDB resolve a HAVING name against the select list only).
func (cs *compiledStmt) forcedColBits() uint64 {
	var bits uint64
	for _, oc := range cs.OrderCols {
		bits |= 1 << uint(cs.Cols[oc.ColIdx].UncondIdx)
	}
	aliased, bare := map[string]uint64{}, map[string]uint64{}
	for _, c := range cs.UncondCols {
		if strings.EqualFold(c.SQLExpr, c.RawName) {
			bare[strings.ToLower(c.RawName)] = 1 << uint(c.UncondIdx)
		} else {
			aliased[strings.ToLower(c.RawName)] = 1 << uint(c.UncondIdx)
		}
	}
	for _, ref := range unqualifiedNames(flatSQL(&cs.Root)) {
		bits |= aliased[ref.name]
		if ref.afterHaving {
			bits |= bare[ref.name]
		}
	}
	return bits
}

// flatSQL joins the text of blk and of its optional blocks and tuple templates, in order, with a NUL
// (surrounded by spaces) for each slot: an argument, a block boundary or a generated fragment.
func flatSQL(blk *parsedBlock) string {
	var flat []byte
	var walk func(blk *parsedBlock)
	walk = func(blk *parsedBlock) {
		for i, seg := range blk.Segments {
			flat = append(flat, seg...)
			if i < len(blk.Slots) {
				flat = append(flat, " \x00 "...)
				if sl := blk.Slots[i]; sl.Inner != nil {
					walk(sl.Inner)
					flat = append(flat, " \x00 "...)
				} else if sl.Tuple != nil {
					walk(&parsedBlock{Segments: sl.Tuple.Segments})
					flat = append(flat, " \x00 "...)
				}
			}
		}
	}
	walk(blk)
	return string(flat)
}

// refersByPosition reports whether the SQL may name an output column by its ordinal position: an integer
// item of a BY list (ORDER BY 2, GROUP BY 1, 3), of a ROLLUP / CUBE / GROUPING SETS list or of a DISTINCT ON
// list. A projection would move or remove the column the position names. A slot (the NUL of flatSQL) is
// transparent, so that both states of an optional block count: it may report a position that is not
// there, never miss one.
func refersByPosition(lx sqlLexer, s string) bool {
	posList := map[int]bool{} // the list at this parenthesis depth holds output column references
	depth, itemStart := 0, false
	prev, prev2 := "", "" // the last two words
	for i := 0; i < len(s); {
		if strings.HasPrefix(s[i:], "-- \x00") {
			i += 2 // "--" right before a slot: on MySQL not a comment once the slot is rendered
			continue
		}
		if j, kind, _ := lx.token(s, i); kind != tokNone {
			if kind != tokComment {
				itemStart, prev, prev2 = false, "", prev // a quoted item is not an integer
			}
			i = j
			continue
		}
		c := s[i]
		switch {
		case isSpaceByte(c) || c == 0:
			i++
			continue
		case isIdentStartByte(c):
			j := i
			for j < len(s) && isIdentContByte(s[j]) {
				j++
			}
			w := strings.ToLower(s[i:j])
			switch w {
			case "by":
				posList[depth] = true
				prev, prev2 = w, prev
				i, itemStart = j, true
				continue
			case "from", "where", "having", "window", "limit", "offset", "fetch", "for", "union", "intersect", "except", "order", "group", "returning", "qualify", "select":
				posList[depth] = false
			}
			prev, prev2 = w, prev
			i = j
		case c >= '0' && c <= '9':
			j := i
			for j < len(s) && isIdentContByte(s[j]) {
				j++
			}
			if itemStart && posList[depth] && (j == len(s) || s[j] != '.') {
				// an integer that starts an item: an ordinal position when it is the whole key
				k := j
				for k < len(s) {
					if e, kind, _ := lx.token(s, k); kind == tokComment {
						k = e
					} else if isSpaceByte(s[k]) || s[k] == 0 {
						k++
					} else {
						break
					}
				}
				if k == len(s) || s[k] == ',' || s[k] == ')' || isIdentStartByte(s[k]) {
					return true
				}
			}
			prev, prev2 = "", prev
			i = j
		case c == '(':
			// a grouping-set list, a DISTINCT ON list, or a parenthesised item of a positional list
			inner := prev == "rollup" || prev == "cube" || prev == "sets" || (prev == "on" && prev2 == "distinct") ||
				(itemStart && posList[depth])
			depth++
			posList[depth] = inner
			prev, prev2 = "", ""
			i++
			itemStart = inner
			continue
		case c == ')':
			posList[depth] = false
			depth--
			i++
		case c == ',' && posList[depth]:
			i, itemStart = i+1, true
			continue
		case (c == '+' || c == '-') && itemStart:
			i++ // a unary sign: SQLite reads ORDER BY +2 as a position
			continue
		default:
			i++
		}
		itemStart = false
	}
	return false
}

// nameRef is an identifier that may name an output column (see unqualifiedNames).
type nameRef struct {
	name        string
	afterHaving bool // a HAVING comes before it
}

// unqualifiedNames returns the identifiers of an SQL text, lower-cased and unquoted ("x", `x` and [x] are
// x), that may name an output column: it leaves out an identifier qualified by a dot (t.x, t."x") and one
// followed by "(" (a function call). It reads string literals and comments as SQL, so its callers see a
// superset of the real references.
func unqualifiedNames(s string) []nameRef {
	var out []nameRef
	afterHaving := false
	for i := 0; i < len(s); {
		c := s[i]
		if !isIdentStartByte(c) && !(c >= '0' && c <= '9') {
			i++
			continue
		}
		start := i
		for i < len(s) && isIdentContByte(s[i]) {
			i++
		}
		if c >= '0' && c <= '9' {
			continue // a number, or a word that cannot be an identifier
		}
		name := strings.ToLower(s[start:i])
		if name == "having" {
			afterHaving = true
		}
		before := start - 1
		if before >= 0 && (s[before] == '"' || s[before] == '`' || s[before] == '[') {
			before--
		}
		for before >= 0 && isSpaceByte(s[before]) {
			before--
		}
		if before >= 0 && s[before] == '.' {
			continue
		}
		after := i
		if after < len(s) && (s[after] == '"' || s[after] == '`' || s[after] == ']') {
			after++
		}
		for after < len(s) && isSpaceByte(s[after]) {
			after++
		}
		if after < len(s) && s[after] == '(' {
			continue
		}
		out = append(out, nameRef{name, afterHaving})
	}
	return out
}

// selectModifiers are the words that may follow SELECT before its first output column. One there (or a
// comment, an optimizer hint) sits in the first column's text, which a projection may drop: DISTINCT /
// DISTINCTROW after a hint, or a modifier that changes the result (SQL_CALC_FOUND_ROWS).
var selectModifiers = map[string]bool{
	"distinct": true, "distinctrow": true, "all": true, "high_priority": true, "straight_join": true,
	"sql_small_result": true, "sql_big_result": true, "sql_buffer_result": true, "sql_no_cache": true,
	"sql_cache": true, "sql_calc_found_rows": true,
}

// startsWithSelectModifier reports whether a first output column's text starts with a comment or a
// select modifier (see selectModifiers).
func startsWithSelectModifier(lx sqlLexer, expr string) bool {
	expr = strings.TrimSpace(expr)
	if expr != "" && lx.isComment(expr, 0) {
		return true
	}
	j := 0
	for j < len(expr) && isIdentContByte(expr[j]) {
		j++
	}
	return selectModifiers[strings.ToLower(expr[:j])]
}

// batchAccess returns the Go expression of the collection a CanBatch statement chunks.
func (cs *compiledStmt) batchAccess() string {
	p := cs.Params[cs.BatchParamIdx]
	if cs.StructArgs {
		return "p." + p.FieldName
	}
	return p.ParamName
}

// padsLists reports whether cs has an IN list the generated code pads (slotRef.InList): its compute<Name>Key,
// expand<Name>Params and RenderInput then take padLimit, the longest the call may pad a list to.
func (cs *compiledStmt) padsLists() bool {
	var pads func(blk *parsedBlock) bool
	pads = func(blk *parsedBlock) bool {
		for _, sl := range blk.Slots {
			if sl.InList || sl.Kind == genrt.SlotOptBlock && pads(sl.Inner) {
				return true
			}
		}
		return false
	}
	return pads(&cs.Root)
}

// padArg is the padLimit argument of a call of compute<Name>Key, expand<Name>Params or the RenderInput built
// with emitStackRenderInput (", " and limit), or nothing for a statement without lists to pad.
func (cs *compiledStmt) padArg(limit string) string {
	if !cs.padsLists() {
		return ""
	}
	return ", " + limit
}

// batchIsValues reports whether the chunked collection is the INSERT VALUES list, whose emptiness is a
// no-op (every other collection is an IN list or similar, where emptiness is an error).
func (cs *compiledStmt) batchIsValues() bool {
	return cs.BatchParamIdx >= 0 && cs.BatchParamIdx == cs.ValuesParamIdx
}

// emitArgsInit declares p from the positional arguments; with the struct style p already is the argument, and
// with optional blocks emitOptionsInit declared it.
func emitArgsInit(b *bytes.Buffer, cs *compiledStmt, indent, _ string) {
	if cs.StructArgs || cs.hasBlocks() {
		return
	}
	fmt.Fprintf(b, "%sp := %s\n", indent, cs.paramsLiteral(false))
}

// emitPipelineTooLargeGuard emits, in the pipeline method of a one-collection statement, the check that
// the collection fits one statement at all (the wire parameter limit, not the WithMaxBatchParams chunk
// size: a pipeline operation is never chunked), so a larger one fails the pipeline's build (nothing is
// sent) with a CollectionTooLargeError instead of reaching the database.
func emitPipelineTooLargeGuard(b *bytes.Buffer, cs *compiledStmt) {
	if !cs.CanBatch {
		return
	}
	// No new locals: they could shadow a parameter of the same name.
	coll := "len(p." + cs.Params[cs.BatchParamIdx].FieldName + ")"
	limit := fmt.Sprintf("genrt.MaxRowsPerStatement(sqlDialect, %d, %d)", cs.ScalarParamCnt, cs.BatchArity)
	fmt.Fprintf(b, "\tif %s > %s && expandErr == nil {\n", coll, limit)
	fmt.Fprintf(b, "\t\texpandErr = %s\n\t}\n", tooLargeErr(cs, "\t\t", coll, limit, true))
}

// tooLargeErr is the literal of the *sqlgen.CollectionTooLargeError of cs, a field per line (indent is the
// line's own).
func tooLargeErr(cs *compiledStmt, indent, items, limit string, pipeline bool) string {
	lit := fmt.Sprintf("&sqlgen.CollectionTooLargeError{\n%[1]s\tStatement: %[2]q,\n%[1]s\tPackage: %[3]q,\n%[1]s\tItems: %[4]s,\n%[1]s\tLimit: %[5]s,\n",
		indent, cs.Name, cs.Pkg, items, limit)
	if pipeline {
		lit += indent + "\tPipeline: true,\n"
	} else if cs.NotDecomposableWhy != "" {
		lit += fmt.Sprintf("%s\tReason: %q,\n", indent, cs.NotDecomposableWhy)
	}
	return lit + indent + "}"
}

// emitTooLargeGuard emits, for a non-decomposable statement (which never chunks), the check that its
// collection fits one statement: otherwise the method fails before sending anything. ret is the start of
// the failing statement ("return nil, " or "yield(zero, ").
func emitTooLargeGuard(b *bytes.Buffer, cs *compiledStmt, indent, ret string) {
	if cs.Decomposable {
		return
	}
	limit := fmt.Sprintf("q.cache.MaxRowsPerBatch(sqlDialect, %d, %d)", cs.ScalarParamCnt, cs.BatchArity)
	fmt.Fprintf(b, "%sif totalRows > %s {\n", indent, limit)
	err := tooLargeErr(cs, indent+"\t", "totalRows", limit, false)
	if strings.HasPrefix(ret, "yield") {
		fmt.Fprintf(b, "%s\t%s%s)\n%s\treturn\n", indent, ret, err, indent)
	} else {
		fmt.Fprintf(b, "%s\t%s%s\n", indent, ret, err)
	}
	fmt.Fprintf(b, "%s}\n", indent)
}

// emitExecChunkedBody emits the body of an exec statement whose single collection parameter is split into
// wire-safe chunks: see emitChunkedRun. The result is the sum of the chunks' results.
func emitExecChunkedBody(
	b *bytes.Buffer,
	cs *compiledStmt,
	paramsStructName string,
	emitStackRenderInput func(indent, pVar, padLimit string),
) {
	emitChunkedRun(b, cs, paramsStructName, emitStackRenderInput, func() {
		b.WriteString("\t\tif err := run.Exec(vk, chunkSize, in, argBuf); err != nil {\n")
	})
	b.WriteString("\treturn run.Finish()\n")
}

// readsOnly reports whether running cs changes nothing: a SELECT without a data-modifying CTE or a RETURNING clause.
func (cs *compiledStmt) readsOnly() bool {
	return cs.StmtVerb == genrt.VerbSelect && !cs.With.dataMod && !cs.HasReturning
}

// emitSelectChunkedCollect emits the body of the slice form of a SELECT whose single collection parameter is split
// into chunks: the rows of the chunks, in order, from a genrt.ChunkRun (so, on a wire pool, one network round trip).
// The Seq form reads its chunks lazily, one after the other, and a statement that writes (INSERT ... RETURNING)
// reads its rows after the transaction committed on a wire pool: neither is run this way.
func emitSelectChunkedCollect(
	b *bytes.Buffer,
	cs *compiledStmt,
	paramsStructName, blocksArg string,
	emitStackRenderInput func(indent, pVar, padLimit string),
) {
	emitOptionsInit(b, cs, "\t", false, "return nil, optErr")
	fmt.Fprintf(b, "\tvar out []%s\n", cs.RowTypeName)
	emitChunkedRun(b, cs, paramsStructName, emitStackRenderInput, func() {
		flagParam := "_"
		if blocksArg != "" {
			flagParam = "flagMask"
		}
		fmt.Fprintf(b, "\t\tscan := func(rs genrt.RowScanner, dst *%s, colMask, %s uint64) error { return scan%sRow(rs, dst, colMask%s) }\n", cs.RowTypeName, flagParam, cs.Name, blocksArg)
		b.WriteString("\t\tif err := genrt.QueryChunk(&run, &out, vk, chunkSize, in, argBuf, scan); err != nil {\n")
	})
	b.WriteString("\tif err := run.Commit(); err != nil {\n\t\treturn nil, err\n\t}\n")
	b.WriteString("\treturn out, nil\n")
}

// emitChunkElems emits maxRows, the most elements of the collection one statement takes, and returns the expression
// of the elements to split into chunks. A repeated element of an IN list or of the rows a VALUES list joins into an
// UPDATE / DELETE changes nothing within one statement, but each chunk it lands in would match it again (an
// increment applied twice, a row returned twice): so a collection that does not fit one statement loses its repeats
// first (genrt.DistinctElems), and its chunks do what the one statement would. The rows of an INSERT are all inserted.
func emitChunkElems(b *bytes.Buffer, cs *compiledStmt, indent string) string {
	fmt.Fprintf(b, "%smaxRows := q.cache.MaxRowsPerBatch(sqlDialect, %d, %d)\n", indent, cs.ScalarParamCnt, cs.BatchArity)
	coll := cs.batchAccess()
	if !cs.Decomposable || cs.batchIsValues() {
		return coll
	}
	fmt.Fprintf(b, "%selems := %s\n", indent, coll)
	fmt.Fprintf(b, "%sif totalRows > maxRows {\n", indent)
	fmt.Fprintf(b, "%s\telems = genrt.DistinctElems(elems)\n", indent)
	fmt.Fprintf(b, "%s\ttotalRows = len(elems)\n", indent)
	fmt.Fprintf(b, "%s}\n", indent)
	return "elems"
}

// emitChunkedRun emits what runs the chunks of a statement whose single collection parameter is split into
// wire-safe chunks: global presort, chunk planning, a genrt.ChunkRun (all or nothing when there is more than one
// chunk, in one network turn per group on a wire pool), and the loop over the chunks. emitChunkCall writes the call
// that runs one chunk (vk, chunkSize, in and argBuf are in scope) up to the line that opens the if on its error.
func emitChunkedRun(
	b *bytes.Buffer,
	cs *compiledStmt,
	paramsStructName string,
	emitStackRenderInput func(indent, pVar, padLimit string),
	emitChunkCall func(),
) {
	batchParam := cs.Params[cs.BatchParamIdx]
	collAccess := cs.batchAccess()

	fmt.Fprintf(b, "\ttotalRows := len(%s)\n", collAccess)
	if !cs.batchIsValues() {
		fmt.Fprintf(b, "\tif totalRows == 0 {\n\t\treturn nil, %s\n\t}\n", emptySliceErr(cs, batchParam))
	}
	emitTooLargeGuard(b, cs, "\t", "return nil, ")
	emitArgsInit(b, cs, "\t", paramsStructName)
	emitChunkedMaskCheck(b, cs, "\t", "return nil, err")
	collAccess = emitChunkElems(b, cs, "\t")
	emitBatchGlobalPresortSetup(b, cs, "\t", collAccess)
	fmt.Fprintf(b, "\t_, colMask, flagMask, _ := compute%sKey(p%s)\n", cs.Name, cs.padArg("maxRows"))
	b.WriteString("\tshapeTag := genrt.ComputeBatchShapeTag(colMask, flagMask)\n")
	fmt.Fprintf(b, "\tfirstChunk := q.cache.PlanBatchChunk(desc%s.StmtID, colMask, flagMask, totalRows, maxRows, true)\n", cs.Name)
	b.WriteString("\tvar run genrt.ChunkRun\n")
	b.WriteString("\tif err := run.Begin(ctx, q.db, q.cache, q.txCache, q.usePrepared, sqlEngine,\n")
	fmt.Fprintf(b, "\t\tdesc%s, shapeTag, genrt.ChunkCount(totalRows, firstChunk)); err != nil {\n\t\treturn nil, err\n\t}\n", cs.Name)
	b.WriteString("\tdefer run.Close()\n")
	b.WriteString("\tfor offset := 0; offset < totalRows; {\n")
	b.WriteString("\t\tchunkSize := firstChunk\n")
	b.WriteString("\t\tif offset > 0 {\n")
	fmt.Fprintf(b, "\t\t\tchunkSize = q.cache.PlanBatchChunk(desc%s.StmtID, colMask, flagMask, totalRows-offset, maxRows, false)\n", cs.Name)
	b.WriteString("\t\t}\n")
	fmt.Fprintf(b, "\t\tchunkRows := %s[offset : offset+chunkSize]\n", collAccess)
	b.WriteString("\t\tchunkP := p\n")
	fmt.Fprintf(b, "\t\tchunkP.%s = chunkRows\n", batchParam.FieldName)
	fmt.Fprintf(b, "\t\tvk, _, _, approxArgs := compute%sKey(chunkP%s)\n", cs.Name, cs.padArg("maxRows"))
	b.WriteString("\t\targBuf := genrt.AcquireArgsCap(approxArgs)\n")
	emitBatchChunkExpansion(b, cs, "\t\t", collAccess, "")
	emitStackRenderInput("\t\t", "chunkP", "maxRows")
	emitChunkCall()
	b.WriteString("\t\t\treturn nil, err\n")
	b.WriteString("\t\t}\n")
	b.WriteString("\t\toffset += chunkSize\n")
	b.WriteString("\t}\n")
}

// emitStreamRowBytes emits the line that adds the payload of the row just buffered (item) to chunkBytes, as
// genrt.ArgsBytes counts the arguments of the rows: genrt.ArgBytes per value, and the text or data it holds. A
// Stream closes its batch when the rows hold genrt.MaxBatchBytes of it, whatever their number. The Go type of a field
// is known here only as written: numbers and booleans are counted by their kind, a string or a byte slice by length,
// and any other type (pointers, slices, named and imported types) by genrt.ValueBytes, which measures what it holds.
func emitStreamRowBytes(b *bytes.Buffer, cs *compiledStmt, indent string) {
	batchParam := cs.Params[cs.BatchParamIdx]
	fixed := 0
	var terms []string
	add := func(goType, expr string) {
		switch goType {
		case "bool", "int", "int8", "int16", "int32", "int64", "uint", "uint8", "uint16", "uint32", "uint64",
			"float32", "float64":
			fixed++
		case "string", "[]byte":
			fixed++
			terms = append(terms, "len("+expr+")")
		default:
			terms = append(terms, "genrt.ValueBytes("+expr+")")
		}
	}
	if cs.BatchIsTuple {
		for _, f := range batchParam.Tuple.Fields {
			add(f.GoType, "item."+f.FieldName)
		}
	} else {
		add(batchParam.ElemGoType, "item")
	}
	sum := ""
	if fixed > 0 {
		sum = fmt.Sprintf("%d*genrt.ArgBytes", fixed)
	}
	for _, t := range terms {
		if sum != "" {
			sum += " + "
		}
		sum += t
	}
	fmt.Fprintf(b, "%schunkBytes += %s\n", indent, sum)
}

// streamPoolName is the sync.Pool of the chunk buffers of cs's Stream methods: per tuple struct for a
// tuple slice (declared with the struct), per element type for a 1D slice.
func streamPoolName(cs *compiledStmt) string {
	elem := cs.Params[cs.BatchParamIdx].ElemGoType
	if cs.BatchIsTuple {
		return lowerFirstIdent(elem) + "ChunkPool"
	}
	return "chunkPool_" + sanitizeTypeIdent(elem)
}

// emitExecStream emits <Name>Stream of an exec statement: the same statement fed from an iterator, in
// pooled batches of genrt.StreamBatchRows rows, each run as one call of <Name> (so, on a wire pool, one turn).
func emitExecStream(b *bytes.Buffer, cs *compiledStmt, paramsStructName string) {
	batchParam := cs.Params[cs.BatchParamIdx]
	sigStream, callBatchArgs := buildStreamSignatures(cs)
	poolName := streamPoolName(cs)

	emitStreamDoc(b, cs, cs.Name+"Stream", "and sums the results")
	b.WriteString(cs.docParagraph())
	fmt.Fprintf(b, "func (q *Queries) %sStream(ctx context.Context%s) (sql.Result, error) {\n", cs.Name, sigStream)
	b.WriteString("\tif seq == nil {\n\t\treturn nil, sqlgen.ErrNilArgument\n\t}\n")
	if cs.hasBlocks() {
		// Bad options fail the call before seq is consumed, and every chunk gets the options checked here,
		// whatever happens to the caller's slice meanwhile.
		fmt.Fprintf(b, "\topts = append([]%s(nil), opts...)\n", cs.optionType())
		fmt.Fprintf(b, "\tif _, optErr := newParams%s(%s{}, opts); optErr != nil {\n\t\treturn nil, optErr\n\t}\n", cs.Name, cs.paramsType())
	}
	if cs.StructArgs {
		fmt.Fprintf(b, "\tif len(%s.%s) != 0 {\n\t\treturn nil, %s\n\t}\n", cs.structVar(), batchParam.FieldName, streamFieldSetErr(cs))
	}
	if !cs.batchIsValues() {
		b.WriteString("\ttotalRows := 0\n")
	}
	b.WriteString("\tchunkCap := genrt.StreamBatchRows\n")
	b.WriteString("\tchunkBytes := 0 // the payload of the buffered rows, as genrt.ArgsBytes counts it\n")
	fmt.Fprintf(b, "\tbufPtr := %s.Get().(*[]%s)\n", poolName, batchParam.ElemGoType)
	b.WriteString("\tchunk := (*bufPtr)[:0]\n")
	b.WriteString("\tdefer func() {\n\t\tclear(chunk[:cap(chunk)])\n\t\t*bufPtr = chunk[:0]\n")
	fmt.Fprintf(b, "\t\t%s.Put(bufPtr)\n\t}()\n", poolName)
	b.WriteString("\tvar batchRes genrt.BatchExecResult\n")
	b.WriteString("\tdefer genrt.BeginParts(q.txCache, true).End()\n")
	b.WriteString("\tflushChunk := func() error {\n")
	b.WriteString("\t\tif len(chunk) == 0 {\n\t\t\treturn nil\n\t\t}\n")
	if cs.StructArgs {
		fmt.Fprintf(b, "\t\tchunkP := %s\n", cs.structVar())
		fmt.Fprintf(b, "\t\tchunkP.%s = chunk\n", batchParam.FieldName)
	}
	fmt.Fprintf(b, "\t\tres, err := q.%s(ctx%s)\n", cs.Name, callBatchArgs)
	b.WriteString("\t\tif err != nil {\n\t\t\treturn err\n\t\t}\n")
	b.WriteString("\t\tgenrt.AddResult(&batchRes, res)\n")
	b.WriteString("\t\tchunk, chunkBytes = chunk[:0], 0\n\t\treturn nil\n\t}\n")
	b.WriteString("\tfor item, err := range seq {\n")
	b.WriteString("\t\tif err != nil {\n\t\t\treturn nil, err\n\t\t}\n")
	if !cs.batchIsValues() {
		b.WriteString("\t\ttotalRows++\n")
	}
	b.WriteString("\t\tchunk = append(chunk, item)\n")
	emitStreamRowBytes(b, cs, "\t\t")
	b.WriteString("\t\tif len(chunk) >= chunkCap || chunkBytes >= genrt.MaxBatchBytes {\n")
	b.WriteString("\t\t\tif err := flushChunk(); err != nil {\n\t\t\t\treturn nil, err\n\t\t\t}\n")
	b.WriteString("\t\t}\n\t}\n")
	if !cs.batchIsValues() {
		// An empty IN list is invalid on every entry point; only an empty INSERT VALUES list is a no-op.
		fmt.Fprintf(b, "\tif totalRows == 0 {\n\t\treturn nil, %s\n\t}\n", emptySliceErr(cs, batchParam))
	}
	b.WriteString("\tif err := flushChunk(); err != nil {\n\t\treturn nil, err\n\t}\n")
	b.WriteString("\treturn batchRes, nil\n")
	b.WriteString("}\n\n")
}

// emitManyChunkedCollect emits the body of the slice form of a many statement whose single collection
// parameter is chunked: like the exec form, more than one chunk runs in an implicit transaction (the rows
// of an INSERT ... RETURNING are then all or nothing) and the rows of all chunks are concatenated in order.
func emitManyChunkedCollect(b *bytes.Buffer, cs *compiledStmt, paramsStructName, callWithLeadingComma string) {
	emitOptionsInit(b, cs, "\t", false, "return nil, optErr")
	collAccess := cs.batchAccess()
	if cs.batchIsValues() {
		fmt.Fprintf(b, "\tif len(%s) == 0 {\n\t\treturn nil, nil\n\t}\n", collAccess)
	}
	fmt.Fprintf(b, "\ttotalRows := len(%s)\n", collAccess)
	emitTooLargeGuard(b, cs, "\t", "return nil, ")
	emitArgsInit(b, cs, "\t", paramsStructName)
	emitChunkedMaskCheck(b, cs, "\t", "return nil, err") // before a transaction is begun
	fmt.Fprintf(b, "\tmaxRows := q.cache.MaxRowsPerBatch(sqlDialect, %d, %d)\n", cs.ScalarParamCnt, cs.BatchArity)
	if cs.Decomposable && !cs.batchIsValues() {
		// The rows the Seq below chunks: without the repeats it drops (emitChunkElems), which may fit one statement.
		fmt.Fprintf(b, "\tif totalRows > maxRows {\n\t\ttotalRows = len(genrt.DistinctElems(%s))\n\t}\n", collAccess)
	}
	fmt.Fprintf(b, "\t_, colMask, flagMask, _ := compute%sKey(p%s)\n", cs.Name, cs.padArg("maxRows"))
	// isFirstChunk false: this call only decides whether an implicit transaction is needed (the size does not
	// depend on it); the iterator collected below plans and counts the first chunk, so the size is counted once.
	fmt.Fprintf(b, "\tfirstChunk := q.cache.PlanBatchChunk(desc%s.StmtID, colMask, flagMask, totalRows, maxRows, false)\n", cs.Name)
	b.WriteString("\ttargetQ := q\n")
	b.WriteString("\tvar autoTx *sql.Tx\n")
	b.WriteString("\tif q.txCache == nil && firstChunk < totalRows {\n")
	b.WriteString("\t\tvar err error\n")
	b.WriteString("\t\tautoTx, err = q.db.BeginTx(ctx, nil)\n")
	b.WriteString("\t\tif err != nil {\n\t\t\treturn nil, err\n\t\t}\n")
	b.WriteString("\t\ttargetQ = q.WithTx(autoTx)\n")
	b.WriteString("\t\tdefer func() { _ = targetQ.Close() }()\n")
	b.WriteString("\t}\n")
	fmt.Fprintf(b, "\tout, err := sqlgen.AppendTo(nil, targetQ.%sSeq(ctx%s))\n", cs.Name, callWithLeadingComma)
	b.WriteString("\tif autoTx != nil {\n")
	b.WriteString("\t\tif err != nil {\n\t\t\t_ = autoTx.Rollback()\n\t\t\treturn nil, err\n\t\t}\n")
	b.WriteString("\t\tif err := genrt.CommitTx(ctx, autoTx); err != nil {\n\t\t\treturn nil, err\n\t\t}\n")
	b.WriteString("\t}\n")
	b.WriteString("\treturn out, err\n")
}

// emitRowsGuard emits the guard of the rows of a Seq in the caller's transaction, which are read after the
// admission of their statement: InTx does not commit while they are. It comes before the statement, so that no
// moment lies between the two, and before the release of the rows, so that it ends after the release has
// observed what ended them.
func emitRowsGuard(b *bytes.Buffer) {
	b.WriteString("\t\tdefer genrt.BeginParts(q.txCache, true).End()\n")
}

// emitManyChunkedSeq emits <Name>Seq of a many statement whose single collection parameter is chunked:
// the chunks run one after the other and their rows are yielded in order.
func emitManyChunkedSeq(
	b *bytes.Buffer,
	cs *compiledStmt,
	sigWithLeadingComma, paramsStructName, chunkBlocks string,
	emitStackRenderInput func(indent, pVar, padLimit string),
) {
	batchParam := cs.Params[cs.BatchParamIdx]
	collAccess := cs.batchAccess()

	b.WriteString(cs.docVariant(cs.Name + "Seq is " + cs.Name + " returning the rows as an iterator."))
	fmt.Fprintf(b, "func (q *Queries) %sSeq(ctx context.Context%s) iter.Seq2[%s, error] {\n", cs.Name, sigWithLeadingComma, cs.RowTypeName)
	b.WriteString("\treturn func(yield func(" + cs.RowTypeName + ", error) bool) {\n")
	fmt.Fprintf(b, "\t\tvar zero %s\n", cs.RowTypeName)
	emitSeqOptionsInit(b, cs, "\t\t")
	fmt.Fprintf(b, "\t\ttotalRows := len(%s)\n", collAccess)
	if cs.batchIsValues() {
		b.WriteString("\t\tif totalRows == 0 {\n\t\t\treturn\n\t\t}\n")
	} else {
		fmt.Fprintf(b, "\t\tif totalRows == 0 {\n\t\t\tyield(zero, %s)\n\t\t\treturn\n\t\t}\n", emptySliceErr(cs, batchParam))
	}
	emitTooLargeGuard(b, cs, "\t\t", "yield(zero, ")
	emitArgsInit(b, cs, "\t\t", paramsStructName)
	emitChunkedMaskCheck(b, cs, "\t\t", "yield(zero, err)\n\t\t\treturn")
	collAccess = emitChunkElems(b, cs, "\t\t")
	emitBatchGlobalPresortSetup(b, cs, "\t\t", collAccess)
	fmt.Fprintf(b, "\t\t_, colMask, flagMask, _ := compute%sKey(p%s)\n", cs.Name, cs.padArg("maxRows"))
	b.WriteString("\t\tshapeTag := genrt.ComputeBatchShapeTag(colMask, flagMask)\n")
	fmt.Fprintf(b, "\t\tfirstChunk := q.cache.PlanBatchChunk(desc%s.StmtID, colMask, flagMask, totalRows, maxRows, true)\n", cs.Name)
	b.WriteString("\t\tvar sqlRows *sql.Rows\n")
	b.WriteString("\t\tvar call genrt.Call\n")
	emitRowsGuard(b) // and of the chunks still to run
	b.WriteString("\t\tdefer genrt.ReleaseRows(q.txCache, sqlEngine, &sqlRows, &call, nil)\n")
	b.WriteString("\t\tfor offset := 0; offset < totalRows; {\n")
	b.WriteString("\t\t\tchunkSize := firstChunk\n")
	b.WriteString("\t\t\tif offset > 0 {\n")
	fmt.Fprintf(b, "\t\t\t\tchunkSize = q.cache.PlanBatchChunk(desc%s.StmtID, colMask, flagMask, totalRows-offset, maxRows, false)\n", cs.Name)
	b.WriteString("\t\t\t}\n")
	fmt.Fprintf(b, "\t\t\tchunkRows := %s[offset : offset+chunkSize]\n", collAccess)
	b.WriteString("\t\t\tchunkP := p\n")
	fmt.Fprintf(b, "\t\t\tchunkP.%s = chunkRows\n", batchParam.FieldName)
	fmt.Fprintf(b, "\t\t\tvk, _, _, approxArgs := compute%sKey(chunkP%s)\n", cs.Name, cs.padArg("maxRows"))
	b.WriteString("\t\t\targBuf := genrt.AcquireArgsCap(approxArgs)\n")
	emitBatchChunkExpansion(b, cs, "\t\t\t", collAccess, "")
	emitStackRenderInput("\t\t\t", "chunkP", "maxRows")
	b.WriteString("\t\t\tvar err error\n")
	fmt.Fprintf(b, "\t\t\tsqlRows, call, err = q.cache.Query(ctx, q.db, q.txCache, q.usePrepared, vk, desc%s.StmtID, shapeTag, chunkSize, nil, sqlDialect, desc%s, &in, (*argBuf)...)\n", cs.Name, cs.Name)
	b.WriteString("\t\t\tgenrt.ReleaseArgs(argBuf)\n")
	b.WriteString("\t\t\tif err != nil {\n")
	b.WriteString("\t\t\t\tyield(zero, err)\n")
	b.WriteString("\t\t\t\treturn\n")
	b.WriteString("\t\t\t}\n")
	fmt.Fprintf(b, "\t\t\tvar item %s\n", cs.RowTypeName)
	b.WriteString("\t\t\tfor sqlRows.Next() {\n")
	b.WriteString("\t\t\t\tcall.Row()\n")
	fmt.Fprintf(b, "\t\t\t\tif err := scan%sRow(sqlRows, &item, colMask%s); err != nil {\n", cs.Name, chunkBlocks)
	b.WriteString("\t\t\t\t\tgenrt.ReleaseRows(q.txCache, sqlEngine, &sqlRows, &call, err)\n")
	b.WriteString("\t\t\t\t\tyield(zero, err)\n")
	b.WriteString("\t\t\t\t\treturn\n")
	b.WriteString("\t\t\t\t}\n")
	b.WriteString("\t\t\t\tif !yield(item, nil) {\n")
	b.WriteString("\t\t\t\t\treturn\n")
	b.WriteString("\t\t\t\t}\n")
	b.WriteString("\t\t\t}\n")
	b.WriteString("\t\t\terr = sqlRows.Err()\n")
	b.WriteString("\t\t\tgenrt.ReleaseRows(q.txCache, sqlEngine, &sqlRows, &call, err)\n")
	b.WriteString("\t\t\tif err != nil {\n")
	b.WriteString("\t\t\t\tyield(zero, err)\n")
	b.WriteString("\t\t\t\treturn\n")
	b.WriteString("\t\t\t}\n")
	b.WriteString("\t\t\toffset += chunkSize\n")
	b.WriteString("\t\t}\n")
	b.WriteString("\t}\n")
	b.WriteString("}\n\n")
}

// emitManyStream emits <Name>StreamSeq and <Name>Stream of a many statement with a chunked (tuple- or 1D-slice)
// collection: the statement fed from an iterator in pooled chunks, each flushed through <Name>Seq.
// emitStreamDoc emits the doc comment of a Stream method: which argument provides the rows.
func emitStreamDoc(b *bytes.Buffer, cs *compiledStmt, method, what string) {
	f := cs.Params[cs.BatchParamIdx]
	fmt.Fprintf(b, "// %s runs %s over the %s rows pulled from seq, in chunks, %s.\n", method, cs.Name, f.RawName, what)
	if cs.StructArgs {
		fmt.Fprintf(b, "// seq provides the rows: %s.%s must be empty (sqlgen.ErrInvalidArgument otherwise).\n", cs.structVar(), f.FieldName)
	} else {
		b.WriteString("// seq provides the rows of the collection parameter.\n")
	}
	if !cs.batchIsValues() {
		b.WriteString("// An empty seq is sqlgen.ErrEmptySliceParam, like an empty IN list.\n")
	} else {
		b.WriteString("// An empty seq inserts nothing (a successful no-op).\n")
	}
}

// streamFieldSetErr is the error a struct-style Stream method returns when the collection field of its
// params struct is set: the rows come from seq, and silently ignoring the field would hide a mistake.
func streamFieldSetErr(cs *compiledStmt) string {
	return fmt.Sprintf("genrt.ArgumentError(%q, %q, %q)", cs.qualName(), cs.Params[cs.BatchParamIdx].FieldName, "must be empty: Stream takes the rows from seq")
}

func emitManyStream(b *bytes.Buffer, cs *compiledStmt, paramsStructName string) {
	batchParam := cs.Params[cs.BatchParamIdx]
	sigStream, callBatchArgs := buildStreamSignatures(cs)
	poolName := streamPoolName(cs)

	emitStreamDoc(b, cs, cs.Name+"StreamSeq", "and yields their rows in order")
	b.WriteString(cs.docParagraph())
	fmt.Fprintf(b, "func (q *Queries) %sStreamSeq(ctx context.Context%s) iter.Seq2[%s, error] {\n", cs.Name, sigStream, cs.RowTypeName)
	b.WriteString("\treturn func(yield func(" + cs.RowTypeName + ", error) bool) {\n")
	fmt.Fprintf(b, "\t\tvar zero %s\n", cs.RowTypeName)
	b.WriteString("\t\tif seq == nil {\n\t\t\tyield(zero, sqlgen.ErrNilArgument)\n\t\t\treturn\n\t\t}\n")
	if cs.hasBlocks() {
		// Bad options fail before seq is read, even one that provides no rows, and every chunk gets the
		// options checked here, whatever happens to the caller's slice meanwhile.
		fmt.Fprintf(b, "\t\topts := append([]%s(nil), opts...)\n", cs.optionType())
		fmt.Fprintf(b, "\t\tif _, optErr := newParams%s(%s{}, opts); optErr != nil {\n\t\t\tyield(zero, optErr)\n\t\t\treturn\n\t\t}\n", cs.Name, cs.paramsType())
	}
	if cs.StructArgs {
		fmt.Fprintf(b, "\t\tif len(%s.%s) != 0 {\n\t\t\tyield(zero, %s)\n\t\t\treturn\n\t\t}\n", cs.structVar(), batchParam.FieldName, streamFieldSetErr(cs))
	}
	if !cs.batchIsValues() {
		b.WriteString("\t\ttotalRows := 0\n")
	}
	fmt.Fprintf(b, "\t\tchunkCap := min(256, q.cache.MaxRowsPerBatch(sqlDialect, %d, %d))\n", cs.ScalarParamCnt, cs.BatchArity)
	b.WriteString("\t\tchunkBytes := 0 // the payload of the buffered rows, as genrt.ArgsBytes counts it\n")
	fmt.Fprintf(b, "\t\tbufPtr := %s.Get().(*[]%s)\n", poolName, batchParam.ElemGoType)
	b.WriteString("\t\tchunk := (*bufPtr)[:0]\n")
	b.WriteString("\t\tdefer func() {\n\t\t\tclear(chunk[:cap(chunk)])\n\t\t\t*bufPtr = chunk[:0]\n")
	fmt.Fprintf(b, "\t\t\t%s.Put(bufPtr)\n\t\t}()\n", poolName)
	b.WriteString("\t\tdefer genrt.BeginParts(q.txCache, true).End()\n")
	b.WriteString("\t\tflushChunk := func() bool {\n")
	b.WriteString("\t\t\tif len(chunk) == 0 {\n\t\t\t\treturn true\n\t\t\t}\n")
	if cs.StructArgs {
		fmt.Fprintf(b, "\t\t\tchunkP := %s\n", cs.structVar())
		fmt.Fprintf(b, "\t\t\tchunkP.%s = chunk\n", batchParam.FieldName)
	}
	fmt.Fprintf(b, "\t\t\tfor r, err := range q.%sSeq(ctx%s) {\n", cs.Name, callBatchArgs)
	b.WriteString("\t\t\t\tif err != nil {\n\t\t\t\t\tyield(zero, err)\n\t\t\t\t\treturn false\n\t\t\t\t}\n")
	b.WriteString("\t\t\t\tif !yield(r, nil) {\n\t\t\t\t\treturn false\n\t\t\t\t}\n")
	b.WriteString("\t\t\t}\n")
	b.WriteString("\t\t\tchunk, chunkBytes = chunk[:0], 0\n\t\t\treturn true\n\t\t}\n")
	b.WriteString("\t\tfor item, err := range seq {\n")
	b.WriteString("\t\t\tif err != nil {\n\t\t\t\tyield(zero, err)\n\t\t\t\treturn\n\t\t\t}\n")
	if !cs.batchIsValues() {
		b.WriteString("\t\t\ttotalRows++\n")
	}
	b.WriteString("\t\t\tchunk = append(chunk, item)\n")
	emitStreamRowBytes(b, cs, "\t\t\t")
	b.WriteString("\t\t\tif len(chunk) >= chunkCap || chunkBytes >= genrt.MaxBatchBytes {\n")
	b.WriteString("\t\t\t\tif !flushChunk() {\n\t\t\t\t\treturn\n\t\t\t\t}\n")
	b.WriteString("\t\t\t}\n\t\t}\n")
	if !cs.batchIsValues() {
		fmt.Fprintf(b, "\t\tif totalRows == 0 {\n\t\t\tyield(zero, %s)\n\t\t\treturn\n\t\t}\n", emptySliceErr(cs, batchParam))
	}
	b.WriteString("\t\t_ = flushChunk()\n")
	b.WriteString("\t}\n")
	b.WriteString("}\n\n")

	emitStreamDoc(b, cs, cs.Name+"Stream", "and returns their rows in order")
	b.WriteString(cs.docParagraph())
	fmt.Fprintf(b, "func (q *Queries) %sStream(ctx context.Context%s) ([]%s, error) {\n", cs.Name, sigStream, cs.RowTypeName)
	forwardArgs := streamCall(cs, "seq")
	if cs.StructArgs {
		forwardArgs = streamCall(cs, cs.structVar()+", seq")
	}
	fmt.Fprintf(b, "\treturn sqlgen.AppendTo(nil, q.%sStreamSeq(ctx%s))\n", cs.Name, forwardArgs)
	b.WriteString("}\n\n")
}

// emitPipelineNoop emits, in a Pipeline method of a statement with a multi-row VALUES list, the early return
// of the no-op noop when the list is empty. Bad options must still fail the pipeline, and so must an unset or
// unusable Arg, though nothing is bound.
func emitPipelineNoop(b *bytes.Buffer, cs *compiledStmt, noop string) {
	acc := cs.valuesAccess()
	if acc == "" {
		return
	}
	cond := "len(" + acc + ") == 0"
	if cs.hasBlocks() {
		cond += " && optErr == nil"
	}
	fmt.Fprintf(b, "\tif %s {\n", cond)
	for _, prm := range cs.Params {
		if !prm.IsArg {
			continue
		}
		bind := bindArgExpr(cs, "pl.p", prm, cs.argSource(prm))
		if prm.Block >= 0 {
			bind = fmt.Sprintf("if %s {\n\t\t\t%s\n\t\t}", blockCond("p", uint8(prm.Block)), bind)
		}
		fmt.Fprintf(b, "\t\t%s\n", bind)
	}
	fmt.Fprintf(b, "\t\treturn %s\n\t}\n", noop)
}

// argSource is the expression of the sqlgen.Arg a Pipeline method was given for the Arg[T] parameter p.
func (cs *compiledStmt) argSource(p paramDef) string {
	switch {
	case p.Block >= 0:
		return "bfwd." + p.FieldName
	case cs.StructArgs:
		return "pa." + p.FieldName
	}
	return p.ParamName
}

// bindArgExpr is the call that binds src, the sqlgen.Arg of the Arg[T] parameter p, for an operation about to
// be queued on pipeline (an *genrt.Pipeline).
func bindArgExpr(cs *compiledStmt, pipeline string, p paramDef, src string) string {
	return fmt.Sprintf("genrt.BindArg(%s, %q, %q, %s)", pipeline, cs.qualName(), p.FieldName, src)
}

// emitSeqOptionsInit applies the options inside an iterator's function, ending it with their error. The
// method that makes the iterator then only builds a closure, which the compiler inlines into the caller, so
// that neither the closure nor the options are allocated.
func emitSeqOptionsInit(b *bytes.Buffer, cs *compiledStmt, indent string) {
	emitOptionsInit(b, cs, indent, false, "yield(zero, optErr)\n"+indent+"\treturn")
}

// emitScanFunc writes the row scanner closure of a Pipeline method; blocks is the block mask argument of the
// scanner, empty when no block adds a column.
func emitScanFunc(b *bytes.Buffer, cs *compiledStmt, blocks string) {
	fmt.Fprintf(b, "\t\tfunc(rs genrt.RowScanner, dst *%s) error { return scan%sRow(rs, dst, colMask%s) },\n", cs.RowTypeName, cs.Name, blocks)
}

// blockBit is the bit of the optional block name.
func (cs *compiledStmt) blockBit(name string) uint8 {
	for _, bl := range cs.Blocks {
		if bl.Name == name {
			return bl.Bit
		}
	}
	return 0
}

// emitParamsStructs writes the params value of a statement: every parameter, the block mask when it has
// optional blocks, and the SelectCols mask. A struct statement without blocks exports it as <Stmt>Params; one
// with blocks exports only the required fields there and embeds it in the unexported value.
func emitParamsStructs(b *bytes.Buffer, cs *compiledStmt) {
	selectCols := func() {
		if cs.SelectCols {
			fmt.Fprintf(b, "\tSelectCols %sCols\n", cs.Name)
		}
	}
	params := cs.Params
	if cs.StructArgs && cs.hasBlocks() {
		fmt.Fprintf(b, "// %sParams holds the required parameters of %s; those of its optional blocks travel in their options.\n", cs.Name, cs.Name)
		fmt.Fprintf(b, "type %sParams struct {\n", cs.Name)
		for _, p := range cs.requiredParams() {
			fmt.Fprintf(b, "\t%s %s\n", p.FieldName, p.GoType)
		}
		selectCols()
		b.WriteString("}\n\n")
		fmt.Fprintf(b, "type %s struct {\n\t%sParams\n", cs.paramsType(), cs.Name)
		for _, p := range params {
			if p.Block >= 0 {
				fmt.Fprintf(b, "\t%s %s\n", p.FieldName, p.GoType)
			}
		}
		b.WriteString("\tblocks uint64\n}\n\n")
		return
	}
	fmt.Fprintf(b, "type %s struct {\n", cs.paramsType())
	for _, p := range params {
		fmt.Fprintf(b, "\t%s %s\n", p.FieldName, p.GoType)
	}
	if cs.hasBlocks() {
		b.WriteString("\tblocks uint64\n")
	}
	selectCols()
	b.WriteString("}\n\n")
}

// emitStringSlice writes the descriptor field name with the value v, unless v is empty.
func emitStringSlice(b *bytes.Buffer, name string, v []string) {
	if len(v) == 0 {
		return
	}
	b.WriteString("\t" + name + ": []string{")
	for i, c := range v {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(strconv.Quote(c))
	}
	b.WriteString("},\n")
}
