package genrt

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

// Every column count the generator accepts (up to MaxOrderCols) must be honoured end to end: a sort
// naming all of the columns in a scrambled order with scrambled directions keeps every term, in the
// order given, in both the ORDER BY and the keyset predicate.
func TestOrderHonoursEveryTermUpToMaxOrderCols(t *testing.T) {
	t.Parallel()
	for n := 1; n <= MaxOrderCols; n++ {
		names := make([]string, n)
		for i := range names {
			names[i] = fmt.Sprintf("c%d", i+1)
		}
		// Reverse order, alternating directions, so the last (tie-break) column comes first and the
		// mixed-direction seek expansion is exercised.
		var terms []uint8
		var wantOrder []string
		for i := n - 1; i >= 0; i-- {
			if i%2 == 0 {
				terms = append(terms, Asc(uint8(i)))
				wantOrder = append(wantOrder, names[i]+" ASC")
			} else {
				terms = append(terms, Desc(uint8(i)))
				wantOrder = append(wantOrder, names[i]+" DESC")
			}
		}
		spec := PackOrder(n, terms...)

		cols, desc, count, _ := expandOrder(spec, n)
		if count != n {
			t.Fatalf("n=%d: expandOrder kept %d terms, want %d", n, count, n)
		}
		for i := 0; i < n; i++ {
			if want := n - 1 - i; cols[i] != want || desc[i] != (want%2 == 1) {
				t.Fatalf("n=%d term %d: got col %d desc %v, want col %d desc %v", n, i, cols[i], desc[i], want, want%2 == 1)
			}
		}

		d := &QueryDescriptor{
			StmtID:    1,
			Segments:  []string{"SELECT 1 FROM t WHERE ", " ORDER BY ", ""},
			Slots:     []Slot{{Kind: SlotSeek}, {Kind: SlotOrder}},
			OrderCols: names,
		}
		for _, dialect := range []Dialect{DialectDollar, DialectQuestion} {
			in := RenderInput{OrderSpec: spec, HasSeek: true}
			sql := BuildComposedSQL(d, &in, dialect)
			if got := sql[strings.Index(sql, "ORDER BY ")+len("ORDER BY "):]; got != strings.Join(wantOrder, ", ") {
				t.Fatalf("n=%d dialect=%v: ORDER BY %q, want %q", n, dialect, got, strings.Join(wantOrder, ", "))
			}
			var vals []any
			for i := range names {
				vals = append(vals, i+1)
			}
			var args []any
			if err := AppendSeekArgs(&args, dialect, "S", "Seek", "Order", names, spec, NewSeek(spec, vals)); err != nil {
				t.Fatal(err)
			}
			if want := seekArgCount(dialect, spec, n, true); len(args) != want {
				t.Fatalf("n=%d dialect=%v: %d seek args, seekArgCount says %d", n, dialect, len(args), want)
			}
			// The placeholders in the rendered predicate match the arguments appended.
			var ph int
			if dialect == DialectQuestion {
				ph = strings.Count(sql, "?")
			} else {
				ph = strings.Count(sql, "$")
			}
			if n > 1 && dialect == DialectQuestion && ph != len(args) {
				t.Fatalf("n=%d: %d placeholders for %d args in %s", n, ph, len(args), sql)
			}
			if n > 1 && dialect == DialectDollar {
				if !strings.Contains(sql, fmt.Sprintf("$%d", n)) || strings.Contains(sql, fmt.Sprintf("$%d", n+1)) {
					t.Fatalf("n=%d: dollar placeholders do not span exactly $1..$%d in %s", n, n, sql)
				}
			}
			// Ties on the lead column must be ordered by the second term: its column appears in an
			// equality branch of the predicate (mixed directions) or in the row tuple.
			if n > 1 && !strings.Contains(sql, names[n-2]) {
				t.Fatalf("n=%d: second sort column %s missing from %s", n, names[n-2], sql)
			}
		}
	}
}

// Documented defaults (DOCS.md 2.6): no Order is every listed column ascending, a partial
// Order appends that column with the direction of the last term given, and a first page renders TRUE.
func TestOrderDefaultsAndFirstPageSeek(t *testing.T) {
	t.Parallel()
	d := &QueryDescriptor{
		StmtID:    1,
		Segments:  []string{"SELECT 1 FROM t WHERE ", " ORDER BY ", ""},
		Slots:     []Slot{{Kind: SlotSeek}, {Kind: SlotOrder}},
		OrderCols: []string{"a", "b", "id"},
	}
	for _, tc := range []struct {
		name string
		spec Order
		want string
	}{
		{"zero Order: the declared list", 0, "a ASC, b ASC, id ASC"},
		{"the tie-breaker alone", PackOrder(3, Asc(2)), "id ASC"},
		{"partial ascending", PackOrder(3, Asc(1)), "b ASC, id ASC"},
		{"partial descending", PackOrder(3, Desc(0)), "a DESC, id DESC"},
		{"partial mixed: last given term decides", PackOrder(3, Desc(0), Asc(1)), "a DESC, b ASC, id ASC"},
		{"partial mixed, descending last", PackOrder(3, Asc(0), Desc(1)), "a ASC, b DESC, id DESC"},
		{"tie-break named explicitly", PackOrder(3, Desc(0), Asc(2)), "a DESC, id ASC"},
	} {
		for _, dialect := range []Dialect{DialectDollar, DialectQuestion} {
			sql := BuildComposedSQL(d, &RenderInput{OrderSpec: tc.spec}, dialect)
			if want := "SELECT 1 FROM t WHERE TRUE ORDER BY " + tc.want; sql != want {
				t.Errorf("%s dialect=%v: got %q, want %q", tc.name, dialect, sql, want)
			}
		}
	}
}

func TestMaxRowsPerBatchDefaultsAndWireLimits(t *testing.T) {
	t.Parallel()
	c := NewStmtCache()
	defer func() { _ = c.Close() }()
	// Default budget (defaultMaxBatchParams) binds on both placeholder styles.
	if got := c.MaxRowsPerBatch(DialectDollar, 0, 2); got != defaultMaxBatchParams/2 {
		t.Errorf("dollar default = %d", got)
	}
	if got := c.MaxRowsPerBatch(DialectQuestion, 0, 2); got != defaultMaxBatchParams/2 {
		t.Errorf("question default = %d", got)
	}
	// A larger budget is clamped to the wire limit of the placeholder style.
	big := NewStmtCache(WithMaxBatchParams(1 << 20))
	defer func() { _ = big.Close() }()
	if got := big.MaxRowsPerBatch(DialectDollar, 0, 2); got != 65535/2 {
		t.Errorf("dollar clamped = %d, want %d", got, 65535/2)
	}
	if got := big.MaxRowsPerBatch(DialectQuestion, 0, 2); got != 32766/2 {
		t.Errorf("question clamped = %d, want %d", got, 32766/2)
	}
}

type testTerm uint8 // stands in for a generated per-statement <Stmt>OrderTerm

func TestPackOrderMarksInvalidTermLists(t *testing.T) {
	t.Parallel()
	valid := [][]testTerm{
		nil,
		{testTerm(Asc(0))},
		{testTerm(Desc(3)), testTerm(Asc(0))},
	}
	for _, terms := range valid {
		if !orderValid(PackOrder(MaxOrderCols, terms...)) {
			t.Errorf("%v must be valid", terms)
		}
	}
	all := make([]testTerm, MaxOrderCols)
	for i := range all {
		all[i] = testTerm(Asc(uint8(i)))
	}
	if !orderValid(PackOrder(MaxOrderCols, all...)) {
		t.Error("every column named once must be valid")
	}
	for name, terms := range map[string][]testTerm{
		"duplicate column":        {testTerm(Asc(0)), testTerm(Desc(0))},
		"zero term":               {0},
		"beyond MaxOrderCols":     {testTerm(Asc(MaxOrderCols))},
		"valid then out of range": {testTerm(Asc(0)), testTerm(Desc(60))},
	} {
		if orderValid(PackOrder(MaxOrderCols, terms...)) {
			t.Errorf("%s: must be invalid", name)
		}
	}
	if !orderValid(0) {
		t.Error("the zero Order must be valid")
	}
	// A column the statement does not have (here 3 sort columns) is invalid even below MaxOrderCols.
	if orderValid(PackOrder(3, testTerm(Asc(3)))) || !orderValid(PackOrder(3, testTerm(Asc(2)))) {
		t.Error("terms must be checked against the statement's own number of sort columns")
	}
	// The invalid flag must not disturb the terms that were kept.
	cols, _, count, _ := expandOrder(PackOrder(3, testTerm(Asc(1)), testTerm(Desc(1)), testTerm(Desc(0))), 3)
	if count != 3 || cols[0] != 1 || cols[1] != 0 || cols[2] != 2 {
		t.Errorf("expandOrder over an invalid spec: cols=%v count=%d", cols[:count], count)
	}
}

//sqlgen:serial testing.AllocsPerRun counts the allocations of the whole process (and panics in a parallel test)
func TestPackOrderOfTypedTermsAllocatesNothing(t *testing.T) {
	a, b := testTerm(Asc(0)), testTerm(Desc(1))
	if n := testing.AllocsPerRun(100, func() { _ = PackOrder(3, a, b) }); n != 0 {
		t.Fatalf("PackOrder allocated %.1f objects", n)
	}
}

type testCols uint64 // stands in for a generated per-statement <Stmt>Cols

func TestOrColsAndCheckCols(t *testing.T) {
	t.Parallel()
	if got := OrCols([]testCols{1, 4, 4}); got != 5 {
		t.Errorf("OrCols = %d, want 5", got)
	}
	if got := OrCols[testCols](nil); got != 0 {
		t.Errorf("OrCols(nil) = %d, want 0 (every column)", got)
	}
	if err := CheckCols("S", 0b101, 0b111); err != nil {
		t.Errorf("a mask inside the columns: %v", err)
	}
	err := CheckCols("S", 0b1000, 0b111)
	if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "S") || !strings.Contains(err.Error(), "0x8") {
		t.Errorf("a bit outside the columns: err = %v, want ErrInvalidArgument naming the statement and the mask", err)
	}
}

// A cursor is only valid with the order it was built under (canonical forms compare equal, so a partial order
// and the same order with its tie-breaker spelled out are interchangeable); every other use is an error that
// names the statement and both orders, and appends nothing.
func TestAppendSeekArgsChecksTheOrderAndTheCursor(t *testing.T) {
	t.Parallel()
	cols := []string{"a", "b", "id"}
	asc, desc := PackOrder(3, Asc(1)), PackOrder(3, Desc(1))
	cursor := NewSeek(asc, []any{1, 2, 3})
	var dst []any
	if err := AppendSeekArgs(&dst, DialectDollar, "S", "Seek", "Order", cols, PackOrder(3, Asc(1), Asc(2)), cursor); err != nil || len(dst) != 2 {
		t.Fatalf("the same order spelled out: err = %v, args = %v", err, dst)
	}
	for name, order := range map[string]Order{"opposite direction": desc, "default order": 0, "other column": PackOrder(3, Asc(0))} {
		dst = dst[:0]
		err := AppendSeekArgs(&dst, DialectDollar, "S", "Seek", "Order", cols, order, cursor)
		if !errors.Is(err, ErrInvalidArgument) || len(dst) != 0 {
			t.Errorf("%s: err = %v, args = %v", name, err, dst)
			continue
		}
		if msg := err.Error(); !strings.Contains(msg, "S:") || !strings.Contains(msg, "b ASC, id ASC") {
			t.Errorf("%s: %q must name the statement and the order of the cursor", name, msg)
		}
	}
	if err := AppendSeekArgs(&dst, DialectDollar, "S", "Seek", "Order", cols, desc, cursor); !strings.Contains(err.Error(), "b DESC, id DESC") {
		t.Errorf("the message must name the order of the call too: %v", err)
	}
	// An invalid order is reported as such, before the cursor is compared.
	bad := PackOrder(3, Asc(1), Desc(1))
	if err := AppendSeekArgs(&dst, DialectDollar, "S", "Seek", "Order", cols, bad, NewSeek(bad, []any{1, 2, 3})); !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "repeats a column") {
		t.Errorf("invalid order: err = %v", err)
	}
	if err := CheckOrder("S", "Order", cols, bad); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("CheckOrder(invalid) = %v", err)
	}
	if err := CheckOrder("S", "Order", cols, asc); err != nil {
		t.Errorf("CheckOrder(valid) = %v", err)
	}
	// A cursor built from an invalid order never matches a valid one.
	if err := AppendSeekArgs(&dst, DialectDollar, "S", "Seek", "Order", cols, asc, NewSeek(bad, []any{1, 2, 3})); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("a cursor of an invalid order: err = %v", err)
	}
}

// A column index that does not fit a term must not wrap around into the term of another column.
func TestAscDescDoNotWrapAround(t *testing.T) {
	t.Parallel()
	for _, idx := range []uint8{MaxOrderCols, 60, 127, 128, 129, 200, 254, 255} {
		if Asc(idx) != 0 || Desc(idx) != 0 {
			t.Errorf("Asc/Desc(%d) = %d/%d, want the zero term", idx, Asc(idx), Desc(idx))
		}
		if orderValid(PackOrder(MaxOrderCols, Asc(idx))) {
			t.Errorf("an order with column %d must be invalid", idx)
		}
	}
	if Asc(0) != 2 || Desc(MaxOrderCols-1) != (MaxOrderCols<<1|1) {
		t.Errorf("valid terms changed: Asc(0)=%d Desc(%d)=%d", Asc(0), MaxOrderCols-1, Desc(MaxOrderCols-1))
	}
}

// A keyset predicate is a WHERE condition: it names each sort column by its SQL expression (SeekExprs), never by
// the output alias ORDER BY reads, and ORDER BY writes OrderSQL where the name would be ambiguous.
func TestSeekAndOrderByUseTheColumnSQL(t *testing.T) {
	t.Parallel()
	d := &QueryDescriptor{
		StmtID:    1,
		Segments:  []string{"SELECT 1 FROM t WHERE ", " ORDER BY ", ""},
		Slots:     []Slot{{Kind: SlotSeek}, {Kind: SlotOrder}},
		OrderCols: []string{"price", "listing_id"},
		SeekExprs: []string{"(l.price_minor * 2)", "l.id"},
		OrderSQL:  []string{"(l.price_minor * 2)", "listing_id"},
	}
	for _, tc := range []struct {
		name     string
		spec     Order
		dollar   string // WHERE ... ORDER BY ...
		question string
	}{
		{"zero order: the declared list", 0,
			"((l.price_minor * 2), l.id) > ($1, $2) ORDER BY (l.price_minor * 2) ASC, listing_id ASC",
			"((l.price_minor * 2), l.id) > (?, ?) ORDER BY (l.price_minor * 2) ASC, listing_id ASC"},
		{"the tie-breaker alone", PackOrder(2, Asc(1)),
			"l.id > $1 ORDER BY listing_id ASC",
			"l.id > ? ORDER BY listing_id ASC"},
		{"ascending", PackOrder(2, Asc(0), Asc(1)),
			"((l.price_minor * 2), l.id) > ($1, $2) ORDER BY (l.price_minor * 2) ASC, listing_id ASC",
			"((l.price_minor * 2), l.id) > (?, ?) ORDER BY (l.price_minor * 2) ASC, listing_id ASC"},
		{"descending", PackOrder(2, Desc(0), Desc(1)),
			"((l.price_minor * 2), l.id) < ($1, $2) ORDER BY (l.price_minor * 2) DESC, listing_id DESC",
			"((l.price_minor * 2), l.id) < (?, ?) ORDER BY (l.price_minor * 2) DESC, listing_id DESC"},
		{"mixed", PackOrder(2, Desc(0), Asc(1)),
			"((l.price_minor * 2) <= $1 AND ((l.price_minor * 2) < $1 OR ((l.price_minor * 2) = $1 AND l.id > $2))) ORDER BY (l.price_minor * 2) DESC, listing_id ASC",
			"((l.price_minor * 2) <= ? AND ((l.price_minor * 2) < ? OR ((l.price_minor * 2) = ? AND l.id > ?))) ORDER BY (l.price_minor * 2) DESC, listing_id ASC"},
	} {
		for _, dialect := range []Dialect{DialectDollar, DialectQuestion} {
			want := tc.dollar
			if dialect == DialectQuestion {
				want = tc.question
			}
			got := BuildComposedSQL(d, &RenderInput{OrderSpec: tc.spec, HasSeek: true}, dialect)
			if want = "SELECT 1 FROM t WHERE " + want; got != want {
				t.Errorf("%s dialect=%v:\n got  %s\n want %s", tc.name, dialect, got, want)
			}
		}
	}
	// without expressions the names stand for themselves (a statement whose columns are what they are called)
	plain := &QueryDescriptor{StmtID: 2, Segments: d.Segments, Slots: d.Slots, OrderCols: []string{"a", "id"}}
	if got, want := BuildComposedSQL(plain, &RenderInput{OrderSpec: PackOrder(2, Asc(0), Asc(1)), HasSeek: true}, DialectDollar),
		"SELECT 1 FROM t WHERE (a, id) > ($1, $2) ORDER BY a ASC, id ASC"; got != want {
		t.Errorf("got %s want %s", got, want)
	}
}
