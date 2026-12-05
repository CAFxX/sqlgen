package clearing

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/runtime"
	"github.com/CAFxX/sqlgen/runtime/rt"
	_ "modernc.org/sqlite"
)

// openRiskDB is a database with two firms, four accounts (account 3 frozen), three instruments and n
// positions spread over them, with many ties in every sort column but the unique one. It returns the rows
// QueryRiskPositionsPage would return for them with every block on.
func openRiskDB(t testing.TB, n int64) (*Queries, []RiskPositionView) {
	t.Helper()
	db := openSQLite(t, ":memory:", SchemaDDL)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO firms VALUES (1, 'Apex', 'US', 100), (2, 'Boreal', 'UK', 100)`)
	exec(`INSERT INTO instruments VALUES ('BTC', 'crypto', 1, 500, 1), ('NVDA', 'equity', 1, 900, 1),
		('UST', 'rates', 1, 100, 1)`)
	exec(`INSERT INTO margin_accounts VALUES (1, 1, 'active', 0, 0, 0, 1, 0), (1, 2, 'active', 0, 0, 0, 1, 0),
		(2, 3, 'frozen', 0, 0, 0, 1, 0), (2, 4, 'active', 0, 0, 0, 1, 0)`)
	firms := map[int64][2]string{1: {"Apex", "US"}, 2: {"Boreal", "UK"}}
	rows := make([]RiskPositionView, 0, n)
	for i := range n {
		firm := 1 + i%2
		r := RiskPositionView{
			PositionID: i + 1, FirmID: firm, AccountID: 1 + i%4, Symbol: []string{"BTC", "NVDA", "UST"}[i%3],
			NetQuantity: i%9 - 4, NotionalCents: 100 * (i % 5), UnrealizedPnlCents: i % 3, UpdatedSeq: 7 + i%2,
			DeltaBps: 1 + i, GammaBps: 2 + i, FirmName: firms[firm][0], RegulatorCode: firms[firm][1],
		}
		exec(`INSERT INTO positions VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?)`, r.PositionID, r.FirmID, r.AccountID,
			r.Symbol, r.NetQuantity, r.NotionalCents, r.UnrealizedPnlCents, r.DeltaBps, r.GammaBps, r.UpdatedSeq)
		rows = append(rows, r)
	}
	q := New(db)
	t.Cleanup(func() { _ = q.Close() })
	return q, rows
}

// matchingPositions composes the three levels of subqueries: the positions of the active accounts of the
// firms, in instruments of the asset classes.
func matchingPositions(firms []int64, classes []string, opts ...FilteredPositionsSubqueryOption) runtime.Query {
	return FilteredPositionsSubqueryQuery(
		EligibleAccountsSubqueryQuery(firms, "active"), ActiveInstrumentsSubqueryQuery(classes), opts...)
}

// Every combination of the optional blocks, with and without a column mask, in two mixed orders, walked
// page by page (the page size rotates: one row, a few, everything), returns what filtering and sorting the
// same rows in Go returns.
func TestRiskPagesMatchTheModel(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	q, rows := openRiskDB(t, 45)
	// Account 3 is frozen, UST is of another asset class, and flat positions are left out.
	sub := matchingPositions([]int64{2, 1}, []string{"equity", "crypto"}, WithMinAbsQuantity(1))
	var matching []RiskPositionView
	for _, r := range rows {
		if r.AccountID != 3 && r.Symbol != "UST" && r.NetQuantity != 0 {
			matching = append(matching, r)
		}
	}

	orders := []struct {
		order   QueryRiskPositionsPageOrder
		compare func(a, b RiskPositionView) int
	}{
		{
			QueryRiskPositionsPageOrderOf(
				QueryRiskPositionsPageOrderByNotionalCents.Asc(), QueryRiskPositionsPageOrderByUnrealizedPnlCents.Desc(),
				QueryRiskPositionsPageOrderByUpdatedSeq.Desc(), QueryRiskPositionsPageOrderByPositionID.Asc()),
			func(a, b RiskPositionView) int {
				return cmp.Or(cmp.Compare(a.NotionalCents, b.NotionalCents),
					cmp.Compare(b.UnrealizedPnlCents, a.UnrealizedPnlCents),
					cmp.Compare(b.UpdatedSeq, a.UpdatedSeq), cmp.Compare(a.PositionID, b.PositionID))
			},
		},
		{
			QueryRiskPositionsPageOrderOf(
				QueryRiskPositionsPageOrderByNotionalCents.Desc(), QueryRiskPositionsPageOrderByUnrealizedPnlCents.Asc(),
				QueryRiskPositionsPageOrderByUpdatedSeq.Asc(), QueryRiskPositionsPageOrderByPositionID.Desc()),
			func(a, b RiskPositionView) int {
				return cmp.Or(cmp.Compare(b.NotionalCents, a.NotionalCents),
					cmp.Compare(a.UnrealizedPnlCents, b.UnrealizedPnlCents),
					cmp.Compare(a.UpdatedSeq, b.UpdatedSeq), cmp.Compare(b.PositionID, a.PositionID))
			},
		},
	}
	for blocks := range 16 {
		greeks, firmInfo, byAccount, minNotional := blocks&1 != 0, blocks&2 != 0, blocks&4 != 0, blocks&8 != 0
		var opts []QueryRiskPositionsPageOption
		if greeks {
			opts = append(opts, WithGreeks())
		}
		if firmInfo {
			opts = append(opts, WithFirmInfo())
		}
		if byAccount {
			opts = append(opts, ForAccounts([]int64{4, 1}))
		}
		if minNotional {
			opts = append(opts, WithMinNotional(200))
		}
		for _, masked := range []bool{false, true} {
			callOpts := opts
			if masked { // two masks add up; the sort columns are selected whatever the masks name
				callOpts = append(slices.Clone(opts), QueryRiskPositionsPageColSymbol, QueryRiskPositionsPageColFirmID)
			}
			for i, o := range orders {
				var want []RiskPositionView
				for _, r := range matching {
					if byAccount && r.AccountID != 1 && r.AccountID != 4 || minNotional && r.NotionalCents < 200 {
						continue
					}
					if !greeks {
						r.DeltaBps, r.GammaBps = 0, 0
					}
					if !firmInfo {
						r.FirmName, r.RegulatorCode = "", ""
					}
					if masked {
						r.AccountID, r.NetQuantity = 0, 0
					}
					want = append(want, r)
				}
				slices.SortFunc(want, o.compare)
				size := []int64{1, 5, 100}[(blocks+i+len(callOpts))%3]
				var got []RiskPositionView
				var cursor QueryRiskPositionsPageSeek
				for range len(rows) + 1 {
					page, err := q.QueryRiskPositionsPage(ctx, sub, cursor, o.order, size, callOpts...)
					if err != nil {
						t.Fatalf("blocks %04b, masked %v, size %d: %v", blocks, masked, size, err)
					}
					got = append(got, page...)
					if int64(len(page)) < size {
						break
					}
					cursor = QueryRiskPositionsPageSeekAfter(page[len(page)-1], o.order)
				}
				if len(want) == 0 || !slices.Equal(got, want) {
					t.Fatalf("blocks %04b, masked %v, size %d:\ngot  %+v\nwant %+v", blocks, masked, size, got, want)
				}
				// Queued on a pipeline, the first page is the same.
				p := q.Pipeline(ctx)
				first := p.QueryRiskPositionsPage(sub, QueryRiskPositionsPageSeek{}, o.order, size, callOpts...)
				flushErr := p.Flush()
				page, err := first.Get()
				if err := errors.Join(flushErr, err); err != nil || !slices.Equal(page, want[:min(len(want), int(size))]) {
					t.Fatalf("blocks %04b, masked %v, size %d, queued: %+v, %v", blocks, masked, size, page, err)
				}
			}
		}
	}

	// An empty slice is an error wherever it sits: in the statement's own block, or two subqueries down.
	for name, bad := range map[string]struct {
		sub  runtime.Query
		opts []QueryRiskPositionsPageOption
	}{
		"own block":       {sub, []QueryRiskPositionsPageOption{ForAccounts(nil)}},
		"nested subquery": {matchingPositions(nil, []string{"crypto"}), nil},
	} {
		seq := q.QueryRiskPositionsPageSeq(ctx, bad.sub, QueryRiskPositionsPageSeek{}, QueryRiskPositionsPageOrder{}, 5, bad.opts...)
		if _, err := runtime.AppendTo(nil, seq); !errors.Is(err, runtime.ErrEmptySliceParam) {
			t.Errorf("%s: err = %v, want runtime.ErrEmptySliceParam", name, err)
		}
	}
}

// A statement of kind one without optional blocks projects through its trailing variadic; naming every
// column is the default projection.
func TestPositionalOneStatementProjectsColumns(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	q, _ := openRiskDB(t, 0)
	full := MarginAccount{FirmID: 2, AccountID: 3, Status: "frozen", KycVerified: 1}
	if got, err := q.GetMarginAccount(ctx, 2, 3, GetMarginAccountColsAll); err != nil || got != full {
		t.Fatalf("all columns = %+v, %v", got, err)
	}
	want := MarginAccount{AccountID: 3, Status: "frozen"}
	if got, err := q.GetMarginAccount(ctx, 2, 3, GetMarginAccountColAccountID, GetMarginAccountColStatus); err != nil || got != want {
		t.Fatalf("projected = %+v, %v", got, err)
	}
}

// Misuse of a column mask, an order or a cursor is an error, never a silently different query. (Passing the
// value of another statement, or a number, does not compile at all: see TestPerStatementValuesDoNotMix in
// the root package.)
func TestInvalidOrderIsAnError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	q, _ := openRiskDB(t, 6)
	sub := matchingPositions([]int64{1, 2}, []string{"crypto"})
	page := func(order QueryRiskPositionsPageOrder) error {
		_, err := q.QueryRiskPositionsPage(ctx, sub, QueryRiskPositionsPageSeek{}, order, 5)
		return err
	}
	byNotional := QueryRiskPositionsPageOrderByNotionalCents
	byID := QueryRiskPositionsPageOrderByPositionID
	if err := page(QueryRiskPositionsPageOrderOf(byNotional.Desc())); err != nil {
		t.Fatalf("valid order: %v", err)
	}
	if err := page(QueryRiskPositionsPageOrder{}); err != nil {
		t.Fatalf("zero order: %v", err)
	}
	for name, order := range map[string]QueryRiskPositionsPageOrder{
		"duplicate column":    QueryRiskPositionsPageOrderOf(byNotional.Desc(), byNotional.Asc()),
		"unknown column":      QueryRiskPositionsPageOrderOf(QueryRiskPositionsPageOrderCol(4).Asc()), // it has columns 0..3
		"far unknown column":  QueryRiskPositionsPageOrderOf(QueryRiskPositionsPageOrderCol(40).Asc()),
		"zero term":           QueryRiskPositionsPageOrderOf(0),
		"valid then unknown":  QueryRiskPositionsPageOrderOf(byID.Asc(), QueryRiskPositionsPageOrderCol(7).Desc()),
		"valid after invalid": QueryRiskPositionsPageOrderOf(0, byID.Asc()),
	} {
		if err := page(order); !errors.Is(err, runtime.ErrInvalidArgument) {
			t.Errorf("%s: err = %v, want runtime.ErrInvalidArgument", name, err)
		}
	}
}

// A mask with a bit the statement has no column for is an error, not a silently ignored bit (and not a
// different projection). The zero mask and every valid combination are fine.
func TestUnknownMaskBitsAreAnError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	q, _ := openRiskDB(t, 6)
	sub := matchingPositions([]int64{1, 2}, []string{"crypto"})
	search := func(cols QueryRiskPositionsPageCols) error {
		_, err := q.QueryRiskPositionsPage(ctx, sub, QueryRiskPositionsPageSeek{}, QueryRiskPositionsPageOrder{}, 5, cols)
		return err
	}
	for _, ok := range []QueryRiskPositionsPageCols{
		0, QueryRiskPositionsPageColsAll, QueryRiskPositionsPageColPositionID,
		QueryRiskPositionsPageColPositionID | QueryRiskPositionsPageColSymbol,
	} {
		if err := search(ok); err != nil {
			t.Errorf("mask %#x: %v", uint64(ok), err)
		}
	}
	for _, bad := range []QueryRiskPositionsPageCols{
		QueryRiskPositionsPageColsAll + 1, QueryRiskPositionsPageColSymbol | 1<<40, 1 << 63,
	} {
		err := search(bad)
		if !errors.Is(err, runtime.ErrInvalidArgument) || !strings.Contains(err.Error(), "QueryRiskPositionsPage") {
			t.Errorf("mask %#x: err = %v, want runtime.ErrInvalidArgument naming the statement", uint64(bad), err)
		}
	}
	// So it is for the other statements with a mask, whichever the call shape.
	_, getErr := q.GetMarginAccount(ctx, 1, 1, 1<<63)
	for name, err := range map[string]error{
		"GetMarginAccount":           getErr,
		"IngestOrdersSeq":            drain(q.IngestOrdersSeq(ctx, []OrderSubmission{{}}, 1, 1<<63)),
		"CancelOrdersByIDsSeq":       drain(q.CancelOrdersByIDsSeq(ctx, 1, 1, []int64{1}, 1<<63)),
		"ListOpenOrdersForSymbolSeq": drain(q.ListOpenOrdersForSymbolSeq(ctx, "X", "buy", 1, 1<<63)),
	} {
		if !errors.Is(err, runtime.ErrInvalidArgument) {
			t.Errorf("%s: err = %v, want runtime.ErrInvalidArgument", name, err)
		}
	}
	// The same error reaches the composable query and the pipeline.
	bad := QueryRiskPositionsPageCols(1 << 40)
	var args []any
	composed := QueryRiskPositionsPageQuery(sub, QueryRiskPositionsPageSeek{}, QueryRiskPositionsPageOrder{}, 5, bad)
	if err := rt.AppendQueryArgs(&composed, &args, rt.EngineSQLite, "test.S", "q"); !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Errorf("QueryRiskPositionsPageQuery: err = %v, want runtime.ErrInvalidArgument", err)
	}
	pl := q.Pipeline(ctx)
	f := pl.QueryRiskPositionsPage(sub, QueryRiskPositionsPageSeek{}, QueryRiskPositionsPageOrder{}, 5, bad)
	if err := pl.Flush(); !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Errorf("pipeline Flush: err = %v, want runtime.ErrInvalidArgument", err)
	}
	if _, err := f.Get(); !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Errorf("pipeline future: err = %v, want runtime.ErrInvalidArgument", err)
	}
}

// The cursor of a page is the position after its last row in the order of that page. Used with another
// order it would silently return rows again or skip them (an ascending cursor with a descending order
// returned the first row again), so it is an error that names both orders.
func TestCursorIsBoundToItsOrder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	q, _ := openRiskDB(t, 18)
	sub := matchingPositions([]int64{1, 2}, []string{"crypto"}) // positions 1, 4, 10, 13 and 16
	asc := QueryRiskPositionsPageOrderOf(QueryRiskPositionsPageOrderByPositionID.Asc())
	desc := QueryRiskPositionsPageOrderOf(QueryRiskPositionsPageOrderByPositionID.Desc())
	page := func(cursor QueryRiskPositionsPageSeek, order QueryRiskPositionsPageOrder) ([]RiskPositionView, error) {
		return q.QueryRiskPositionsPage(ctx, sub, cursor, order, 2)
	}
	ids := func(rows []RiskPositionView) (out []int64) {
		for _, r := range rows {
			out = append(out, r.PositionID)
		}
		return out
	}

	first, err := page(QueryRiskPositionsPageSeek{}, asc)
	if err != nil || !slices.Equal(ids(first), []int64{1, 4}) {
		t.Fatalf("first page: %v, %v", ids(first), err)
	}
	cursor := QueryRiskPositionsPageSeekAfter(first[len(first)-1], asc)
	// Same order: the next rows, none repeated. A cursor built from the key of a decoded page token behaves
	// like the one built from the row.
	token := QueryRiskPositionsPageSeekAt(asc, QueryRiskPositionsPageSeekKey{PositionID: 4})
	for name, c := range map[string]QueryRiskPositionsPageSeek{"after a row": cursor, "at a key": token} {
		if next, err := page(c, asc); err != nil || !slices.Equal(ids(next), []int64{10, 13}) {
			t.Errorf("second page, cursor %s: %v, %v", name, ids(next), err)
		}
	}
	// The zero cursor is the first page.
	if rows, err := page(QueryRiskPositionsPageSeek{}, desc); err != nil || !slices.Equal(ids(rows), []int64{16, 13}) {
		t.Errorf("zero cursor: %v, %v", ids(rows), err)
	}
	// The default order is another one: it sorts by notional first.
	if _, err := page(cursor, QueryRiskPositionsPageOrder{}); !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Errorf("zero order with a cursor of the id order: err = %v, want runtime.ErrInvalidArgument", err)
	}
	// The opposite direction: the error names the statement and both orders.
	_, err = page(cursor, desc)
	if !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Fatalf("cursor of an ascending order with a descending one: err = %v, want runtime.ErrInvalidArgument", err)
	}
	for _, want := range []string{"QueryRiskPositionsPage", "position_id ASC", "position_id DESC"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
	// The composable query and the stream report it too.
	var args []any
	composed := QueryRiskPositionsPageQuery(sub, cursor, desc, 2)
	if err := rt.AppendQueryArgs(&composed, &args, rt.EngineSQLite, "test.S", "q"); !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Errorf("QueryRiskPositionsPageQuery: err = %v, want runtime.ErrInvalidArgument", err)
	}
	if _, err := runtime.AppendTo(nil, q.QueryRiskPositionsPageSeq(ctx, sub, cursor, desc, 2)); !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Errorf("QueryRiskPositionsPageSeq: err = %v, want runtime.ErrInvalidArgument", err)
	}
}
