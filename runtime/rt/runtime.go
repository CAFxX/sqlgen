package rt

import (
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
)

// Dialect specifies the SQL parameter placeholder format.
type Dialect uint8

const (
	// DialectQuestion emits question-mark placeholders (?, ?, ...).
	DialectQuestion Dialect = iota
	// DialectDollar emits positional placeholders ($1, $2, ...).
	DialectDollar
)

// GeneratedCodeV4 is referenced by every generated package (const _ = rt.GeneratedCodeV4), so code
// generated for a different runtime contract fails to compile instead of misbehaving. It is renamed when
// the contract between generated code and this package changes.
const GeneratedCodeV4 = true

// Engine is the database engine a generated package targets (the dialect: key of sqlgen.yaml). It fixes
// the placeholder Dialect. The engine of a pipeline is fixed when the pipeline is created or, for a pipeline
// of a runtime.DB, by the first operation queued on it. Operations and composed queries of a package generated
// for another engine fail with ErrInvalidArgument.
type Engine uint8

// The engines of the dialect: key of sqlgen.yaml. The zero Engine is not an engine.
const (
	EnginePostgres Engine = iota + 1
	EngineCockroachDB
	EngineMySQL
	EngineMariaDB
	EngineSQLite
)

// Dialect returns the placeholder style of e.
func (e Engine) Dialect() Dialect {
	if e == EnginePostgres || e == EngineCockroachDB {
		return DialectDollar
	}
	return DialectQuestion
}

// String returns the sqlgen.yaml dialect name of e.
func (e Engine) String() string {
	switch e {
	case EnginePostgres:
		return "postgres"
	case EngineCockroachDB:
		return "cockroachdb"
	case EngineMySQL:
		return "mysql"
	case EngineMariaDB:
		return "mariadb"
	case EngineSQLite:
		return "sqlite"
	}
	return "engine(" + strconv.Itoa(int(e)) + ")"
}

// StmtVerb identifies the top-level SQL DML/DQL verb of a statement.
type StmtVerb uint8

const (
	VerbOther StmtVerb = iota
	VerbSelect
	VerbInsert
	VerbUpdate
	VerbDelete
)

// SlotKind identifies a dynamic placeholder or structural directive in a QueryDescriptor.
type SlotKind uint8

const (
	SlotScalar                 SlotKind = iota // ? or $N
	SlotSlice                                  // ?, ? or $N, $N+1
	SlotTupleSlice                             // (?, ?), (?, ?)
	SlotQuery                                  // Composed runtime.Query
	SlotSelectCols                             // Dynamic SELECT column projection (ColMask)
	SlotOptBlock                               // Optional block {?Name: ...} (FlagMask)
	SlotSeek                                   // Keyset pagination WHERE predicate
	SlotOrder                                  // Custom multi-column ORDER BY
	SlotBranchGuardOpen                        // "(" + gates + ") AND (" after WHERE in UPDATE/DELETE
	SlotBranchGuardClose                       // ")" at end of WHERE in UPDATE/DELETE
	SlotBranchGuardWhere                       // " WHERE " + gates in UPDATE/DELETE without WHERE
	SlotInsertValuesOpen                       // "VALUES (" or "SELECT "
	SlotInsertValuesClose                      // ")" or " FROM (SELECT 1) AS _sqlgen_dual WHERE " + gates
	SlotInsertTupleValuesOpen                  // "VALUES " or "WITH _sqlgen_v AS (VALUES "
	SlotInsertTupleValuesClose                 // "" or ") SELECT * FROM _sqlgen_v WHERE " + gates
	// SlotColPreds marks the end of the top-level output column list (SELECT or RETURNING) of a statement
	// whose rows a condition predicate can be added to: one more column per RenderInput.ColPreds entry.
	SlotColPreds
	// SlotSelectGuardOpen / Close / Having carry the branch gates of a gated top-level SELECT in its own
	// HAVING clause on the MySQL flavor, so that no derived table (whose ORDER BY MariaDB and TiDB do not
	// keep) is needed: Open follows the statement's own top-level HAVING ("(" + gates + ") AND ("), Close
	// ends that HAVING (")"), Having adds the clause (" HAVING " + gates + " ") where the statement has
	// none, before WINDOW / ORDER BY / LIMIT / FOR / ... . MySQL applies a HAVING without GROUP BY to every
	// row (and to the single row of an aggregate). They write nothing on every other path.
	SlotSelectGuardOpen
	SlotSelectGuardClose
	SlotSelectGuardHaving
)

const (
	defaultMaxPreparedStmts = 256
	defaultMaxSQLVariants   = 4096
	defaultMaxPartialBytes  = 16 << 20 // 16 MB
	defaultPromoteThreshold = 2
	defaultMaxBatchParams   = 16384
	maxRowsPerChunk         = 65535 // the largest wire limit of any placeholder style ($N): one row per parameter
	inexactKeyBit           = uint64(1) << 63
)

var (
	// ErrEmptySliceParam is matched by the error of an active 1D slice or tuple-slice parameter of length 0.
	// It matches ErrInvalidArgument.
	ErrEmptySliceParam error = &invalidArgumentError{"slice parameter cannot be empty", ErrInvalidArgument}
	// ErrUninitializedQuery is matched by the error of an active composed Query parameter that is
	// uninitialized (the zero Query). It matches ErrInvalidArgument.
	ErrUninitializedQuery error = &invalidArgumentError{"curried Query argument is uninitialized", ErrInvalidArgument}
	// ErrAssertionFailed is matched (errors.Is) by every pipeline row-count assertion failure. The returned
	// error is an *AssertionError naming the statement and the expected count.
	ErrAssertionFailed = errors.New("sqlgen: pipeline row-count assertion failed")
	// ErrNilArgument is returned by the entry points that take an iterator or a callback (the generated
	// <Name>Stream / <Name>StreamSeq sequence, InTx and PipelineTx, and runtime.AppendTo) when it is nil.
	ErrNilArgument = errors.New("sqlgen: nil iterator or callback argument")
	// ErrFutureNotReady is returned when a future (ExecFuture, RowFuture, SliceFuture) is read before the
	// pipeline that queued it has been flushed (Flush, or the end of PipelineTx). It is distinct from
	// sql.ErrNoRows, which a flushed RowFuture returns for a statement that matched no row.
	ErrFutureNotReady = errors.New("sqlgen: pipeline future read before the pipeline was flushed")
	// ErrPipelineRan is matched (errors.Is) by the error of an operation queued on a pipeline that already
	// ran: after its Flush, or after the PipelineTx callback that received it returned. The operation is
	// not executed; its future and every later Flush of the pipeline report a *PipelineRanError.
	ErrPipelineRan = errors.New("sqlgen: operation queued on a pipeline that already ran")
	// ErrBranchNotTaken is returned when reading a future from an untaken If/Else branch.
	ErrBranchNotTaken = errors.New("sqlgen: pipeline if/else branch was not taken")
	// ErrInvalidArgument is matched (errors.Is) by the errors of generated methods called with arguments that
	// are unset, invalid or contradict each other: an unset Arg, an empty collection (ErrEmptySliceParam), a
	// zero Query (ErrUninitializedQuery), a bad option, mask, order or cursor, a <Name>Stream whose params
	// struct also carries the collection. The message names the statement and the argument
	// (see ArgumentError); nothing is sent to the database.
	ErrInvalidArgument = errors.New("sqlgen: invalid argument")
	// ErrCollectionTooLarge is matched (errors.Is) by the error a statement whose result cannot be split
	// into chunks (an aggregate, GROUP BY, DISTINCT, ORDER BY, LIMIT, ... over its collection, see DOCS
	// section 3.2) returns when its collection does not fit one statement. Nothing is sent. The returned
	// error is a *CollectionTooLargeError naming the statement and the limit.
	ErrCollectionTooLarge = errors.New("sqlgen: collection too large for one statement")
)

var argPool = sync.Pool{
	New: func() any {
		s := make([]any, 0, 16)
		return &s
	},
}

// acquireArgs obtains a pooled *[]any buffer reset to length 0.
func acquireArgs() *[]any {
	buf := argPool.Get().(*[]any)
	*buf = (*buf)[:0]
	return buf
}

// AcquireArgsCap obtains a pooled *[]any buffer with at least minCap capacity.
func AcquireArgsCap(minCap int) *[]any {
	buf := argPool.Get().(*[]any)
	s := (*buf)[:0]
	if cap(s) < minCap {
		newCap := minCap
		if newCap < 16 {
			newCap = 16
		}
		s = make([]any, 0, newCap)
	}
	*buf = s
	return buf
}

// ReleaseArgs clears all elements in buf and returns it to the pool.
func ReleaseArgs(buf *[]any) {
	if buf == nil {
		return
	}
	s := *buf
	clear(s)
	if cap(s) > 4096 {
		return
	}
	*buf = s[:0]
	argPool.Put(buf)
}

var indexPool = sync.Pool{
	New: func() any {
		s := make([]int, 0, 64)
		return &s
	},
}

// AcquireIndices obtains a pooled *[]int slice of length n initialized to the identity permutation 0..n-1.
func AcquireIndices(n int) *[]int {
	buf := indexPool.Get().(*[]int)
	s := *buf
	if cap(s) < n {
		newCap := n
		if newCap < 64 {
			newCap = 64
		}
		s = make([]int, n, newCap)
	} else {
		s = s[:n]
	}
	for i := 0; i < n; i++ {
		s[i] = i
	}
	*buf = s
	return buf
}

// ReleaseIndices returns a pooled *[]int index slice to the pool.
func ReleaseIndices(buf *[]int) {
	if buf == nil {
		return
	}
	s := *buf
	if cap(s) > 65536 {
		return
	}
	*buf = s[:0]
	indexPool.Put(buf)
}

// VariantKey is a comparable value type that uniquely identifies a query variation across StmtID, ColMask,
// FlagMask, OrderKey, up to 4 slice/tuple/subquery dimensions (the first four words, MakeVariantKey) and the
// share groups it is rendered with (the last word, RenderInput.Share; set by the runtime).
type VariantKey [5]uint64

// withShare returns k for the rendering of its shape with the share groups share.
func (k VariantKey) withShare(share uint64) VariantKey {
	k[4] = share
	return k
}

// MakeVariantKey packs statement shape coordinates into a 256-bit VariantKey.
func MakeVariantKey(stmtID uint32, colMask, flagMask, orderKey uint64, dims ...uint64) VariantKey {
	inexact := stmtID == 0 || stmtID > 0x7FFF || len(dims) > 4
	for _, d := range dims {
		if (d & inexactKeyBit) != 0 {
			inexact = true
			break
		}
	}
	if !inexact {
		canPackDims := true
		var w2, w3 uint64
		switch len(dims) {
		case 0:
		case 1:
			w2 = dims[0]
		case 2:
			w2 = dims[0]
			w3 = dims[1]
		case 3:
			if dims[0] <= 0xFFFFFFFF && dims[1] <= 0xFFFFFFFF && dims[2] <= 0xFFFFFFFF {
				w2 = (dims[0] << 32) | dims[1]
				w3 = dims[2]
			} else {
				canPackDims = false
			}
		case 4:
			if dims[0] <= 0xFFFFFFFF && dims[1] <= 0xFFFFFFFF && dims[2] <= 0xFFFFFFFF && dims[3] <= 0xFFFFFFFF {
				w2 = (dims[0] << 32) | dims[1]
				w3 = (dims[2] << 32) | dims[3]
			} else {
				canPackDims = false
			}
		}
		if canPackDims {
			// Encode len(dims) in bits 47..45 so (dims=[0]) and (dims=[]) or (dims=[1,0]) are bijective:
			// Word 0: [Bit 63: 0][Bits 62..48: stmtID (15b)][Bits 47..45: len(dims) (3b)][Bits 44..22: colMask (23b)][Bits 21..0: flagMask (22b)]
			if colMask <= 0x7FFFFF && flagMask <= 0x3FFFFF {
				w0 := (uint64(stmtID) << 48) | (uint64(len(dims)) << 45) | ((colMask & 0x7FFFFF) << 22) | (flagMask & 0x3FFFFF)
				return VariantKey{w0, orderKey, w2, w3}
			}
		}
	}
	return VariantKey{inexactKeyBit | uint64(stmtID), colMask ^ flagMask, orderKey, uint64(len(dims))}
}

// IsExact reports whether k bijectively encodes the query shape without collisions.
func (k VariantKey) IsExact() bool { return (k[0] & inexactKeyBit) == 0 }

func (k VariantKey) hash() uint64 {
	h := k[0]*0x9e3779b97f4a7c15 + k[1]*0xbf58476d1ce4e5b9 + k[2]*0x94d049bb133111eb + k[3] + mix64(k[4])
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	return h ^ (h >> 31)
}

// Hash returns a 64-bit hash of the VariantKey.
func (k VariantKey) Hash() uint64 {
	return k.hash()
}

func mix64(z uint64) uint64 {
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// hashString computes a fast, allocation-free 64-bit hash of s.
func hashString(s string) uint64 {
	h := uint64(0xcbf29ce484222325)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 0x100000001b3
	}
	return mix64(h)
}

// queryShape is the shape tag of a composable query: its descriptor's process-unique identity and its
// dynamic shape (colMask, flagMask, order, the lengths of its collections), packed bijectively into 63 bits
// (inexactKeyBit == 0) when every field fits. Otherwise, and always for a query that composes other queries,
// inexactKeyBit is set and a parent is keyed by its rendered SQL.
func queryShape(desc *QueryDescriptor, in *RenderInput) uint64 {
	var lens [3]int
	n := 0
	for _, l := range in.SliceLens {
		if n < len(lens) {
			lens[n] = l
		}
		n++
	}
	for _, l := range in.TupleLens {
		if n < len(lens) {
			lens[n] = l
		}
		n++
	}
	n = min(n, len(lens)) // three or more lengths do not fit: inexact
	return computeSubqueryShape(desc.StmtID, in.ColMask, in.FlagMask, EncodeOrderKey(in.OrderSpec, in.HasSeek), len(in.Subs) > 0, lens[:n]...)
}

// computeSubqueryShape packs a shape tag from a process-unique descriptor identity (see queryShape).
func computeSubqueryShape(stmtID uint32, colMask, flagMask, orderKey uint64, hasNestedSubs bool, sliceOrTupleLens ...int) uint64 {
	if !hasNestedSubs && orderKey == 0 && stmtID > 0 && stmtID <= 0x3FFF &&
		colMask <= 0x7F && flagMask <= 0xFF && len(sliceOrTupleLens) <= 2 {
		var s0, s1 uint64
		fits := true
		if len(sliceOrTupleLens) >= 1 {
			if sliceOrTupleLens[0] < 0 || sliceOrTupleLens[0] > 0xFFFF {
				fits = false
			}
			s0 = uint64(sliceOrTupleLens[0])
		}
		if len(sliceOrTupleLens) == 2 {
			if sliceOrTupleLens[1] < 0 || sliceOrTupleLens[1] > 0xFFFF {
				fits = false
			}
			s1 = uint64(sliceOrTupleLens[1])
		}
		if fits {
			return (uint64(stmtID) << 49) | (uint64(len(sliceOrTupleLens)) << 47) |
				((colMask & 0x7F) << 40) | ((flagMask & 0xFF) << 32) | (s0 << 16) | s1
		}
	}
	vk := MakeVariantKey(stmtID, colMask, flagMask, orderKey)
	return inexactKeyBit | (vk.hash() & ^inexactKeyBit)
}

// MaxOrderCols is the largest number of columns a sqlgen.Order(...) directive may list, and so the
// largest number of terms a packed Order can carry: every term is 5 bits wide (a 1-based column index
// of 1..12 in the upper four bits, the DESC flag in the lowest), so twelve terms fill bits 0..59 and
// leave bit 63 for the Seek flag of EncodeOrderKey.
const MaxOrderCols = 12

const (
	orderTermBits = 5
	orderTermMask = 1<<orderTermBits - 1
)

// Order is the packed sort selection of a statement (up to MaxOrderCols terms). Generated code wraps it in a
// per-statement type (<Stmt>Order) that users hold; the zero Order sorts by every sort column, in the order the
// statement lists them, ascending (the order the statement declares).
type Order uint64

// Asc encodes a 0-based sortable column index as an ascending sort term. An index of MaxOrderCols or more
// has no term: it encodes as the zero term, which PackOrder marks invalid (the encoding must not wrap
// around into the term of another column).
func Asc(colIdx uint8) uint8 {
	if colIdx >= MaxOrderCols {
		return 0
	}
	return (colIdx + 1) << 1
}

// Desc encodes a 0-based sortable column index as a descending sort term (the zero term, as Asc, for an
// index of MaxOrderCols or more).
func Desc(colIdx uint8) uint8 {
	if colIdx >= MaxOrderCols {
		return 0
	}
	return (colIdx+1)<<1 | 1
}

// orderInvalidBit marks a packed Order built from an invalid term list (see PackOrder). It sits above the
// 60 term bits and below the Seek flag, and is ignored by expandOrder.
const orderInvalidBit = Order(1) << 62

// PackOrder packs up to MaxOrderCols sort column terms (each encoded as ((colIdx1Based) << 1) | descBit)
// of a statement with numCols sort columns into a single collision-free Order with zero heap allocations.
// It accepts any type whose underlying type is uint8, so the generated per-statement term types (which make
// mixing the tokens of two statements a compile error) pack without conversion. A term that is zero, names
// a column the statement does not have, or repeats a column already named marks the result invalid:
// OrderValid reports false and the generated statement methods return ErrInvalidArgument instead of
// running a sort the caller did not ask for.
func PackOrder[T ~uint8](numCols int, terms ...T) Order {
	var (
		packed Order
		seen   uint64
		shift  uint
	)
	for _, term := range terms {
		t := uint8(term)
		col1 := int(t >> 1)
		if col1 == 0 || col1 > min(numCols, MaxOrderCols) {
			packed |= orderInvalidBit
			continue
		}
		bit := uint64(1) << col1
		if (seen & bit) != 0 {
			packed |= orderInvalidBit
			continue
		}
		seen |= bit
		packed |= Order(t) << shift
		shift += orderTermBits
	}
	return packed
}

// OrderValid reports whether orderSpec was packed from a valid term list (see PackOrder). The zero Order
// (no terms) is valid.
func OrderValid(orderSpec Order) bool { return orderSpec&orderInvalidBit == 0 }

// EncodeOrderKey combines a packed Order specification (60 term bits plus the invalid flag) and a boolean hasSeek flag into a 64-bit key.
func EncodeOrderKey(orderSpec Order, hasSeek bool) uint64 {
	if hasSeek {
		return uint64(orderSpec) | (1 << 63)
	}
	return uint64(orderSpec) &^ (1 << 63)
}

// expandOrder unpacks a packed order specification into column indices (0..numCols-1)
// and direction flags (true == DESC), automatically appending the tie-breaker column (numCols-1)
// if not already present (inheriting the preceding sort column's direction so single-direction
// DESC sorts use uniform tuple comparison). A specification without a term is the statement's declared
// order: every sort column, in the order they are listed, ascending. numCols must not exceed MaxOrderCols (the generator
// rejects larger Order directives, and RegisterDescriptor such descriptors); count is at most numCols.
func expandOrder(orderSpec Order, numCols int) (cols [MaxOrderCols]int, desc [MaxOrderCols]bool, count int, allSameDir bool) {
	if numCols <= 0 {
		return cols, desc, 0, true
	}
	var seen uint64
	for shift := uint(0); shift < MaxOrderCols*orderTermBits; shift += orderTermBits {
		t := uint8((orderSpec >> shift) & orderTermMask)
		if t == 0 {
			break
		}
		colIdx := int(t>>1) - 1
		if colIdx < 0 || colIdx >= numCols {
			continue
		}
		bit := uint64(1) << uint(colIdx)
		if (seen & bit) != 0 {
			continue
		}
		seen |= bit
		cols[count] = colIdx
		desc[count] = (t & 1) != 0
		count++
	}
	if count == 0 {
		// no term: the order the statement declares, every sort column in its listed order, ascending
		for i := range numCols {
			cols[i] = i
		}
		return cols, desc, numCols, true
	}
	tieIdx := numCols - 1
	tieBit := uint64(1) << uint(tieIdx)
	if (seen & tieBit) == 0 {
		cols[count] = tieIdx
		if count > 0 {
			desc[count] = desc[count-1]
		} else {
			desc[count] = false
		}
		count++
	}
	allSameDir = true
	for i := 1; i < count; i++ {
		if desc[i] != desc[0] {
			allSameDir = false
			break
		}
	}
	return cols, desc, count, allSameDir
}

// canonOrder is the order expandOrder expands orderSpec to, packed again: two orders sort identically
// exactly when their canonical forms are equal (a partial order and the same order with its tie-breaker
// spelled out are equal). numCols is the number of sort columns of the statement.
func canonOrder(orderSpec Order, numCols int) Order {
	cols, desc, count, _ := expandOrder(orderSpec, numCols)
	return packExpanded(&cols, &desc, count)
}

// packExpanded packs the first count terms of an expanded order (see expandOrder) into an Order.
func packExpanded(cols *[MaxOrderCols]int, desc *[MaxOrderCols]bool, count int) Order {
	var packed Order
	for i := range count {
		t := Order(cols[i]+1) << 1
		if desc[i] {
			t |= 1
		}
		packed |= t << (uint(i) * orderTermBits)
	}
	return packed
}

// formatOrder spells the order orderSpec of a statement with sort columns orderCols as "a ASC, b DESC"
// (the tie-breaker included). It is used by error messages only.
func formatOrder(orderCols []string, orderSpec Order) string {
	cols, desc, count, _ := expandOrder(orderSpec, len(orderCols))
	terms := make([]string, count)
	for i := range count {
		terms[i] = orderCols[cols[i]] + " ASC"
		if desc[i] {
			terms[i] = orderCols[cols[i]] + " DESC"
		}
	}
	return strings.Join(terms, ", ")
}

// Seek is the keyset cursor of a generated statement: the values of the statement's sort columns for the
// row a page follows, and the order the cursor was built under. The zero Seek is the first page. Generated
// code wraps it in a per-statement type (<Stmt>Seek) that users hold and builds it with NewSeek; it has no
// exported fields, so a cursor can only come from the generated constructors.
type Seek struct {
	order Order // as given; compared in canonical form (see canonOrder)
	vals  []any // one value per sort column, in their declared order
}

// NewSeek returns the cursor positioned after the row whose sort columns hold vals (in their declared
// order), built under the order orderSpec. It is used by generated code, and is small enough to be inlined
// there with the vals literal (which then needs no allocation of its own while the cursor does not escape).
func NewSeek(orderSpec Order, vals []any) Seek {
	return Seek{order: orderSpec, vals: vals}
}

// IsActive reports whether the cursor is populated (false for the zero Seek, the first page).
func (s Seek) IsActive() bool {
	return len(s.vals) > 0
}

// OrCols combines the column constants a positional statement receives in its variadic selectCols argument
// into the projection mask (no argument: 0, which renders every column). The mask type is the statement's.
func OrCols[T ~uint64](cols []T) T {
	var m T
	for _, c := range cols {
		m |= c
	}
	return m
}

// CheckCols returns an error matching ErrInvalidArgument when mask has a bit outside all, the mask of every
// column of the statement stmt (package.Statement). It is used by generated code.
func CheckCols(stmt string, mask, all uint64) error {
	if mask&^all == 0 {
		return nil
	}
	return ArgumentError(stmt, "SelectCols", fmt.Sprintf("column mask %#x has bits the statement does not have (all columns: %#x)", mask, all))
}

// seekArgCount returns the number of positional parameters consumed by SlotSeek.
func seekArgCount(dialect Dialect, orderSpec Order, numCols int, hasSeek bool) int {
	if !hasSeek || numCols <= 0 {
		return 0
	}
	_, _, count, allSameDir := expandOrder(orderSpec, numCols)
	if dialect == DialectDollar || count == 1 || allSameDir {
		return count
	}
	// DialectQuestion (?) with mixed ASC/DESC directions expands to:
	// 1 bounding-box param + count*(count+1)/2 lexicographical branch params.
	return 1 + (count*(count+1))/2
}

// CheckOrder returns an error matching ErrInvalidArgument when orderSpec, the order parameter field of the
// statement stmt (package.Statement), whose sort columns are orderCols, was packed from an invalid term list
// (see PackOrder). It is used by generated code.
func CheckOrder(stmt, field string, orderCols []string, orderSpec Order) error {
	if OrderValid(orderSpec) {
		return nil
	}
	return ArgumentError(stmt, field, "the order repeats a column, has a zero term or names a column the statement does not have (sort columns: "+
		strings.Join(orderCols, ", ")+")")
}

// AppendSeekArgs appends the cursor values s into dst in the exact order expected by formatSeekSQL, for the
// statement stmt (package.Statement) running with the order orderSpec, its parameter orderField, over the
// sort columns orderCols; s is its parameter seekField. It returns an error matching ErrInvalidArgument, and
// appends nothing, when there are more than MaxOrderCols sort columns, orderSpec is invalid or the cursor was
// built under another order (the cursor of one page is only the position of the next page in the order of
// that page). It is used by generated code.
func AppendSeekArgs(dst *[]any, dialect Dialect, stmt, seekField, orderField string, orderCols []string, orderSpec Order, s Seek) error {
	numCols := len(orderCols)
	if numCols > MaxOrderCols {
		return ArgumentError(stmt, orderField, fmt.Sprintf("the statement has %d sort columns, an Order lists at most %d", numCols, MaxOrderCols))
	}
	if err := CheckOrder(stmt, orderField, orderCols, orderSpec); err != nil {
		return err
	}
	if len(s.vals) != numCols {
		return ArgumentError(stmt, seekField, fmt.Sprintf("the cursor has %d values, the statement has %d sort columns (%s)",
			len(s.vals), numCols, strings.Join(orderCols, ", ")))
	}
	cols, desc, count, allSameDir := expandOrder(orderSpec, numCols)
	if !OrderValid(s.order) || packExpanded(&cols, &desc, count) != canonOrder(s.order, numCols) {
		return ArgumentError(stmt, seekField, fmt.Sprintf("the cursor was built under the order (%s) and cannot be used with the order (%s)",
			formatOrder(orderCols, s.order), formatOrder(orderCols, orderSpec)))
	}
	valAt := func(i int) any { return s.vals[cols[i]] }
	if dialect == DialectDollar || count == 1 || allSameDir {
		for i := 0; i < count; i++ {
			*dst = append(*dst, valAt(i))
		}
		return nil
	}
	*dst = append(*dst, valAt(0))
	for i := 0; i < count; i++ {
		for j := 0; j <= i; j++ {
			*dst = append(*dst, valAt(j))
		}
	}
	return nil
}

// TupleDescriptor describes the SQL template of a single tuple in a SlotTupleSlice.
type TupleDescriptor struct {
	Segments  []string // len(Segments) == NumFields + 1
	NumFields int
}

// Slot represents a single dynamic expansion site in a QueryDescriptor.
type Slot struct {
	Kind    SlotKind
	FlagBit uint8
	// Param (a SlotScalar of the $N dialect) numbers, from 1, a parameter the statement mentions more than
	// once as a scalar, its optional blocks included and its composed queries (which have their own) not:
	// every mention of it carries the same number. 0 for a parameter mentioned once and every other slot.
	// The mentions of a numbered parameter can share one $N (RenderInput.Share).
	Param uint8
	Tuple *TupleDescriptor
	Inner *QueryDescriptor
}

// QueryDescriptor holds the pre-parsed static SQL segments and dynamic slots for a statement. Generated
// code creates each one with RegisterDescriptor.
type QueryDescriptor struct {
	Name string // statement name, used in diagnostics
	// Package is the name of the generated package the statement belongs to (its package: key); with Name it
	// identifies the statement in an error, so that a failure in a pipeline that queues the statements of several
	// packages names the package that owns it. Set by the generator.
	Package string
	// StmtID identifies the statement in the statement caches. RegisterDescriptor assigns it from a
	// process-wide counter, so statements of independently generated packages never share an id: every
	// cache key and every composed-query shape tag is built from it.
	StmtID    uint32
	engine    Engine // set by RegisterDescriptor; zero only for descriptors built by hand in tests
	StmtVerb  StmtVerb
	StaticSQL string
	// UngatableValues: the INSERT has a value that its gated form (INSERT ... SELECT ... WHERE <gates>, or
	// the rows in a CTE) cannot carry with the plain statement's meaning: DEFAULT, or (DialectDollar) a
	// string literal or NULL among the rows of a multi-row INSERT, which the plain statement types by the
	// target column. Queued inside an If arm, such an operation sends its pipeline down the sequential
	// path. Set by the generator.
	UngatableValues bool
	Segments        []string // len(Segments) == len(Slots) + 1
	Slots           []Slot
	SelectColExprs  []string
	OrderCols       []string
	// OrderSQL: what ORDER BY writes for each OrderCols entry when that is not the name itself: the qualified
	// name of an unaliased column ("a.grp" for the output column grp), which SQLite cannot tell from the
	// "grp" of another joined table. Empty when OrderCols already is that.
	OrderSQL []string
	// SeekExprs: the SQL each OrderCols entry stands for in the WHERE clause of a keyset predicate (the
	// select-list expression of the column, where OrderCols names the column as ORDER BY reads it: a WHERE
	// clause cannot read an output alias). Empty when OrderCols already is that.
	SeekExprs []string
	// ResultCols are the names of the output columns of a kind-one statement, and ResultExpr the
	// expression of the column when there is exactly one (what RowFuture.Arg forwards).
	ResultCols   []string
	ResultExpr   string
	HasReturning bool
	// DataModCTE: a CTE of the statement's top-level WITH is an INSERT, UPDATE, DELETE, MERGE or UPSERT.
	// PostgreSQL, CockroachDB and YugabyteDB accept such a WITH only at the top level of a statement, and run
	// it whether or not the statement reads it: the wrapper of the PostgreSQL flavor (an assertion, a recorded
	// condition or value) hoists the CTE list into its own WITH (HoistWith), and the statement cannot be gated
	// at all (an If arm that is not taken must not run the CTE): it runs sequentially. Set by the generator
	// for the $N dialect.
	DataModCTE bool
	// HoistWith: the CTE list of the top-level WITH can be cut out of the statement. It ends in segment
	// WithSeg right after offset WithEnd (just past the closing parenthesis of the last CTE), and the
	// statement proper starts at offset WithMain of that segment. False when a CTE is named like one of the
	// wrapper's (_sqlgen_...) or an optional block sits among the CTEs.
	HoistWith                  bool
	WithSeg, WithEnd, WithMain int
	// TopOrderBy: the statement has a top-level ORDER BY, which a derived table around it would not keep.
	TopOrderBy bool
	// SortKeys / SortKeyMods: the sort keys of the statement's top-level ORDER BY, as select-list
	// expressions, so that the PostgreSQL flavor can restore that order outside a wrapper (a derived table
	// for its branch gates, the guard CTE for an assertion or a recorded condition / value), whose row
	// order SQL leaves unspecified (CockroachDB does not keep it). ", <key j> AS _sqlgen_k<j>" is written at
	// its SlotColPreds and the wrapper ends with "ORDER BY <alias>._sqlgen_k<j> <modifiers>, ...": the
	// statement still sorts and limits as written (a top-N sort stays one), the wrapper only re-sorts the
	// rows it returns. For a static ORDER BY SortKeyMods holds each item's modifiers (ASC / DESC / NULLS
	// / USING, "" for none), one per key; for an ORDER BY that is one sqlgen.Order directive it is empty,
	// the keys are the expressions of the OrderCols entries and the operation's OrderSpec gives the
	// directions. The generator sets them only when the keys provably sort like the statement's ORDER BY
	// (output aliases replaced by their expressions; no ordinal position, parameter, DISTINCT or compound
	// statement); a wrapped ordered SELECT without them runs on the sequential path.
	SortKeys    []string
	SortKeyMods []string
	NumSlices   int
	NumTuples   int
	NumSubs     int
	// SharedParams is the number of parameters Slot.Param numbers in the statement (at most
	// maxShareGroups); set on the root descriptor of a statement only.
	SharedParams uint8
	// readsLastID caches readsLastInsertID (0: not computed, 1: no, 2: yes).
	readsLastID uint32
}

var descriptorIDs struct {
	sync.Mutex
	next uint32
}

// dbEngine is the engine of d's statement; 0 (unknown) for a descriptor built by hand without one.
func (d *QueryDescriptor) dbEngine() Engine {
	if d == nil {
		return 0
	}
	return d.engine
}

// RegisterDescriptor gives d its process-unique StmtID and its engine, and returns d. Generated code calls
// it once per statement when the package is initialised (var descX = rt.RegisterDescriptor(...)).
// Ids beyond what a cache key can hold exactly still work: those statements are keyed by their rendered
// SQL (CacheStats.SQLKeyed counts such lookups). Registering a descriptor twice panics.
func RegisterDescriptor(engine Engine, d *QueryDescriptor) *QueryDescriptor {
	if d.engine != 0 {
		panic("sqlgen: query descriptor " + strconv.Quote(d.QualifiedName()) + " registered twice")
	}
	if engine == 0 {
		panic("sqlgen: query descriptor " + strconv.Quote(d.QualifiedName()) + " registered without an engine")
	}
	if len(d.OrderCols) > MaxOrderCols {
		panic("sqlgen: query descriptor " + strconv.Quote(d.QualifiedName()) + " has " + strconv.Itoa(len(d.OrderCols)) +
			" sort columns, an Order lists at most " + strconv.Itoa(MaxOrderCols))
	}
	descriptorIDs.Lock()
	if descriptorIDs.next < ^uint32(0) {
		descriptorIDs.next++
	}
	d.StmtID = descriptorIDs.next
	descriptorIDs.Unlock()
	d.engine = engine
	return d
}

// QualifiedName is the statement as errors name it: "pkg.Name", or just Name for a descriptor without a package.
func (d *QueryDescriptor) QualifiedName() string { return qualify(d.Package, d.Name) }

// qualify joins a generated package's name and one of its statements' names.
func qualify(pkg, name string) string {
	if pkg == "" {
		return name
	}
	return pkg + "." + name
}

// AssertionError is the error returned when AssertRows/AssertFound fails. errors.Is(err,
// ErrAssertionFailed) is true for it. Op tells which queued operation failed when one pipeline queues
// the same statement several times. GotKnown is false only when the actual row count could not be
// determined.
type AssertionError struct {
	Statement string // statement name, without its package (the machine-readable key with Package); empty when unknown
	Package   string // name of the generated package that owns the statement; empty when unknown
	// Op is the failing operation's 0-based position among the operations queued on the pipeline, in
	// queue order: every p.<Stmt>(...) call and every p.Abort counts, inside If branches too (taken or
	// not). It is the same on the single-round-trip and the sequential path.
	Op        int
	Label     string // the operation's Label; empty when none was set
	Want, Got int64
	GotKnown  bool
}

func (e *AssertionError) Error() string {
	msg := "sqlgen: pipeline assertion failed on "
	if e.Statement != "" {
		msg += "statement " + strconv.Quote(qualify(e.Package, e.Statement)) + ", "
	}
	msg += "operation " + strconv.Itoa(e.Op)
	if e.Label != "" {
		msg += " (" + strconv.Quote(e.Label) + ")"
	}
	msg += ": expected " + strconv.FormatInt(e.Want, 10) + " rows affected"
	if e.GotKnown {
		msg += ", got " + strconv.FormatInt(e.Got, 10)
	}
	return msg
}

// Unwrap makes errors.Is(err, ErrAssertionFailed) true.
func (e *AssertionError) Unwrap() error { return ErrAssertionFailed }

// PipelineRanError is the error of an operation queued on a pipeline that already ran (ErrPipelineRan).
type PipelineRanError struct {
	Statement string // the statement's name ("" for Abort)
	Package   string // the name of the generated package that owns the statement ("" for Abort)
	Op        int    // the operation's position in the pipeline's queue
}

func (e *PipelineRanError) Error() string {
	return ErrPipelineRan.Error() + ": statement " + strconv.Quote(qualify(e.Package, e.Statement)) + " (operation " + strconv.Itoa(e.Op) +
		") was queued after Flush or after the PipelineTx callback returned, and was not executed; queue every operation before the pipeline runs"
}

// Unwrap makes errors.Is(err, ErrPipelineRan) true.
func (e *PipelineRanError) Unwrap() error { return ErrPipelineRan }

// InvalidArgument returns an error matching ErrInvalidArgument with the given explanation.
func InvalidArgument(msg string) error {
	return &invalidArgumentError{msg, ErrInvalidArgument}
}

// ArgumentError returns the error of one argument of the statement stmt (package.Statement): field is the
// parameter's field (or the option) and problem what is wrong with it. It matches ErrInvalidArgument. Used by
// generated code.
func ArgumentError(stmt, field, problem string) error {
	return InvalidArgument(stmt + ": " + field + ": " + problem)
}

// EmptySliceError returns the ArgumentError of an empty collection, which also matches ErrEmptySliceParam. Used
// by generated code.
func EmptySliceError(stmt, field string) error {
	return argumentOfKind(stmt, field, ErrEmptySliceParam)
}

// argumentOfKind is ArgumentError for the problem a more specific sentinel of the family names, which the
// error matches too.
func argumentOfKind(stmt, field string, kind error) error {
	return &invalidArgumentError{stmt + ": " + field + ": " + kind.(*invalidArgumentError).msg, kind}
}

// invalidArgumentError is an error of the ErrInvalidArgument family; kind is what it unwraps to:
// ErrInvalidArgument or a more specific sentinel of the family.
type invalidArgumentError struct {
	msg  string
	kind error
}

func (e *invalidArgumentError) Error() string { return ErrInvalidArgument.Error() + ": " + e.msg }
func (e *invalidArgumentError) Unwrap() error { return e.kind }

// CollectionTooLargeError is the error a non-decomposable statement (one whose result is not the
// concatenation of the results of its chunks), or any one-collection statement queued on a pipeline,
// returns when its collection holds more items than one statement can carry (Limit, see
// WithMaxBatchParams). errors.Is(err, ErrCollectionTooLarge) is true for it.
type CollectionTooLargeError struct {
	Statement    string
	Package      string // the name of the generated package that owns the statement
	Items, Limit int
	// Pipeline is set when the collection was queued as a pipeline operation, which is never chunked
	// (whether or not the statement's own method would chunk it).
	Pipeline bool
}

func (e *CollectionTooLargeError) Error() string {
	msg := "sqlgen: statement " + strconv.Quote(qualify(e.Package, e.Statement)) + ": collection of " + strconv.Itoa(e.Items) +
		" items exceeds the single-statement limit of " + strconv.Itoa(e.Limit) + " items"
	if e.Pipeline {
		return msg + ", and a pipeline operation is never chunked (split the collection over several operations, or call the statement's own method)"
	}
	return msg + ", and the statement cannot be chunked (its result is not the concatenation of per-chunk results)"
}

// Unwrap makes errors.Is(err, ErrCollectionTooLarge) true.
func (e *CollectionTooLargeError) Unwrap() error { return ErrCollectionTooLarge }

// BranchGate represents an enclosing Pipeline.If condition gate on a PipelineOp.
type BranchGate struct {
	CondID   int
	WantTrue bool
	Cond     *PipelineCond
}

// RenderInput carries the runtime shape coordinates needed to render a QueryDescriptor.
type RenderInput struct {
	ColMask     uint64
	FlagMask    uint64
	OrderSpec   Order
	HasSeek     bool
	SliceLens   []int
	TupleLens   []int
	Subs        []Query
	BranchGates []BranchGate
	// ColPreds are the condition predicates of a pipeline operation, rendered at SlotColPreds as extra
	// output columns "CASE WHEN (<SQL>) THEN 1 ELSE 0 END AS _sqlgen_wc<k>" (k from 1), after the
	// statement's own columns.
	ColPreds []ColPred
	// Share (the $N dialect) is the set of repeated parameters (see Slot.Param) whose mentions all write the
	// $N of the first one, so that the statement takes each of them once: bit g for share group g. The groups
	// number the repeated parameters of the statement, then those of each composed query in the order they
	// are rendered (each keeps its own parameters; only the statement's is read). The runtime sets it for
	// the shape once the server typed every mention of a group alike (share.go); 0, the generated code's
	// value, writes one placeholder per mention.
	Share uint64
}

// ColPred is a condition predicate: a boolean SQL expression evaluated in the scope of the statement's
// output column list, with a PredMarker byte where each of the values of Args goes.
type ColPred struct {
	SQL  string
	Args []any
}

// OpDecorators describes pipeline assertions, condition producers, or aborts attached to an operation.
type OpDecorators struct {
	AssertRows  int64 // -1 when inactive
	IsAbort     bool
	ProduceCond *PipelineCond
	CondID      int
	// ExtraConds are further conditions over the same operation (a second If on the same future).
	// Rendered like ProduceCond, each recorded server-side under its own CondID. Pipeline.If keeps it in
	// step with PipelineOp.ExtraConds.
	ExtraConds []ProducedCond
	// LeafRecs record, server-side, the value of a leaf of a compound condition that is rooted in a LATER
	// operation (see PipelineCond.Recorded): this operation's statement evaluates the leaf over its own
	// rows and stores it under sqlgen.l<CondID>; the later statement combines the recorded values.
	// Val and Set of the entries are unused (nobody reads them back).
	LeafRecs []ProducedCond
	// ValRecs record, server-side, the values of this operation that later operations use as forwarded
	// arguments (RowFuture.Arg, ExecFuture.LastInsertIDArg).
	ValRecs []ValRec
	// tryRecord, set while renderPipelineBatch renders a pipeline with Try blocks, is 1 + the number of the
	// block that catches a failed assertion of the operation: the statement records the failure (try_wire.go)
	// instead of raising it. 0: the assertion raises its guard error.
	tryRecord int
}

// guarded reports whether the statement of an operation needs the WITH _sqlgen_op guard shape: an
// assertion, a condition that is recorded server-side, or the record of a leaf of someone else's
// compound condition. (ExtraConds only ever accompany a ProduceCond.)
func (d *OpDecorators) guarded() bool {
	return d.AssertRows >= 0 || d.ProduceCond != nil || len(d.LeafRecs) > 0 || len(d.ValRecs) > 0
}

// Query is a composable SQL query with bound typed parameters, made by a generated <Name>Query
// constructor and passed to a :name:sqlgen.Query parameter of a statement of any generated package of
// the same engine. It is immutable: its cache identity (ShapeTag) is derived from its statement and
// shape when it is made, so it always names the SQL it renders. The zero Query is invalid
// (ErrUninitializedQuery).
type Query struct {
	desc   *QueryDescriptor
	in     RenderInput
	params any
	expand func(dst *[]any, dialect Dialect, params any) error
	shape  uint64
	err    error // why the constructor could not make the query (a bad option)
}

// NewQuery makes the Query of statement desc with shape in and parameters params, whose arguments expand
// appends. Used by generated code.
func NewQuery(desc *QueryDescriptor, in RenderInput, params any, expand func(dst *[]any, dialect Dialect, params any) error) Query {
	return Query{desc: desc, in: in, params: params, expand: expand, shape: queryShape(desc, &in)}
}

// NewInvalidQuery makes the Query a constructor returns when its options are bad: it is not valid, and a
// statement that composes it fails with err. Used by generated code.
func NewInvalidQuery(err error) Query { return Query{err: err} }

// IsValid reports whether q was made by a statement Query constructor.
func (q Query) IsValid() bool {
	return q.desc != nil && q.expand != nil
}

// shapeTag identifies the SQL q renders, for the cache key of a statement that composes it: equal tags
// with inexactKeyBit clear mean equal SQL. Used by generated code.
func (q Query) shapeTag() uint64 { return q.shape }

// QueryShapeTag returns the shape tag of q (used by generated code).
func QueryShapeTag(q Query) uint64 { return q.shapeTag() }

// appendArgs appends to dst the bind arguments of q, the argument of the parameter field of the statement
// stmt (package.Statement), generated for engine. A zero Query (ErrUninitializedQuery) and a query generated
// for another engine fail with ErrInvalidArgument naming stmt and field. A query its constructor could not
// make, or one with a bad argument, fails with that error, which names the query's own statement.
func (q *Query) appendArgs(dst *[]any, engine Engine, stmt, field string) error {
	if q.err != nil {
		return q.err
	}
	if !q.IsValid() {
		return argumentOfKind(stmt, field, ErrUninitializedQuery)
	}
	if q.desc.engine != 0 && q.desc.engine != engine {
		return ArgumentError(stmt, field, "query "+strconv.Quote(q.desc.QualifiedName())+" was generated for "+q.desc.engine.String()+
			" and cannot be composed into a statement generated for "+engine.String())
	}
	return q.expand(dst, engine.Dialect(), q.params)
}

// AppendQueryArgs appends the arguments of q, the argument of the parameter field of the statement stmt
// (package.Statement), rendered for engine, to dst (used by generated code).
func AppendQueryArgs(q *Query, dst *[]any, engine Engine, stmt, field string) error {
	return q.appendArgs(dst, engine, stmt, field)
}

// buildSQL renders the SQL of q in the given dialect.
func (q Query) buildSQL(dialect Dialect) string {
	if q.desc == nil {
		return ""
	}
	return BuildComposedSQL(q.desc, &q.in, dialect)
}

// QuerySQL renders the SQL of q in the given dialect (used by generated code and tests).
func QuerySQL(q Query, dialect Dialect) string { return q.buildSQL(dialect) }

// BatchExecResult aggregates sql.Result across multiple batch chunks.
type BatchExecResult struct {
	rowsAffected int64
	// rowsAffectedErr is the first error a chunk's RowsAffected reported; the sum is then incomplete.
	rowsAffectedErr error
	lastInsertID    int64
	lastInsertIDErr error
}

// LastInsertId returns the last insert ID from the final batch chunk.
func (r BatchExecResult) LastInsertId() (int64, error) {
	return r.lastInsertID, r.lastInsertIDErr
}

// RowsAffected returns the sum of rows affected across all executed batch chunks, or the first error a
// chunk reported (the sum would otherwise silently undercount).
func (r BatchExecResult) RowsAffected() (int64, error) {
	return r.rowsAffected, r.rowsAffectedErr
}

// add accumulates a chunk sql.Result into r.
func (r *BatchExecResult) add(res sql.Result) {
	if res == nil {
		return
	}
	if n, err := res.RowsAffected(); err == nil {
		r.rowsAffected += n
	} else if r.rowsAffectedErr == nil {
		r.rowsAffectedErr = err
	}
	id, err := res.LastInsertId()
	r.lastInsertID = id
	r.lastInsertIDErr = err
}

// AddResult adds the result of one executed chunk to r (used by generated code).
func AddResult(r *BatchExecResult, res sql.Result) { r.add(res) }
