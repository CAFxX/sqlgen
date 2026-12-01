package saas_multitenant

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/runtime"
	"github.com/CAFxX/sqlgen/runtime/rt"
	_ "modernc.org/sqlite"
)

// Misuse of a column mask, an order or a cursor is an error, never a silently different query. (Passing the
// value of another statement, or a number, does not compile at all: see TestPerStatementValuesDoNotMix in
// the root package.)

func newMisuseQueries(t *testing.T) (context.Context, *Queries) {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(SchemaDDL); err != nil {
		t.Fatal(err)
	}
	for id := 1; id <= 6; id++ {
		if _, err := db.Exec(`INSERT INTO members (id, org_id, email, role, status, score, created_at) VALUES (?, 1, 'e', 'r', 's', ?, 1)`, id, id*10); err != nil {
			t.Fatal(err)
		}
	}
	q := New(db)
	t.Cleanup(func() { _ = q.Close() })
	return context.Background(), q
}

func TestInvalidOrderIsAnError(t *testing.T) {
	ctx, q := newMisuseQueries(t)
	page := func(sort ListMembersPaginatedOrder) error {
		_, err := q.ListMembersPaginated(ctx, ListMembersPaginatedParams{OrgID: 1, Sort: sort, Limit: 5})
		return err
	}
	if err := page(ListMembersPaginatedOrderOf(ListMembersPaginatedOrderByScore.Desc())); err != nil {
		t.Fatalf("valid order: %v", err)
	}
	if err := page(ListMembersPaginatedOrder{}); err != nil {
		t.Fatalf("zero order: %v", err)
	}
	for name, sort := range map[string]ListMembersPaginatedOrder{
		"duplicate column":    ListMembersPaginatedOrderOf(ListMembersPaginatedOrderByScore.Desc(), ListMembersPaginatedOrderByScore.Asc()),
		"unknown column":      ListMembersPaginatedOrderOf(ListMembersPaginatedOrderCol(4).Asc()), // the statement has columns 0..3
		"far unknown column":  ListMembersPaginatedOrderOf(ListMembersPaginatedOrderCol(40).Asc()),
		"zero term":           ListMembersPaginatedOrderOf(0),
		"valid then unknown":  ListMembersPaginatedOrderOf(ListMembersPaginatedOrderByID.Asc(), ListMembersPaginatedOrderCol(7).Desc()),
		"valid after invalid": ListMembersPaginatedOrderOf(0, ListMembersPaginatedOrderByID.Asc()),
	} {
		if err := page(sort); !errors.Is(err, runtime.ErrInvalidArgument) {
			t.Errorf("%s: err = %v, want runtime.ErrInvalidArgument", name, err)
		}
	}
}

// A mask with a bit the statement has no column for is an error, not a silently ignored bit (and not a
// different projection). The zero mask and every valid combination are fine.
func TestUnknownMaskBitsAreAnError(t *testing.T) {
	ctx, q := newMisuseQueries(t)
	search := func(cols SearchMembersCols) ([]MemberRow, error) {
		return q.SearchMembers(ctx, SearchMembersParams{OrgID: 1, SelectCols: cols})
	}
	for _, ok := range []SearchMembersCols{0, SearchMembersColsAll, SearchMembersColID, SearchMembersColID | SearchMembersColScore} {
		if _, err := search(ok); err != nil {
			t.Errorf("mask %#x: %v", uint64(ok), err)
		}
	}
	for _, bad := range []SearchMembersCols{SearchMembersColsAll + 1, SearchMembersColID | 1<<40, 1 << 63} {
		_, err := search(bad)
		if !errors.Is(err, runtime.ErrInvalidArgument) || !strings.Contains(err.Error(), "SearchMembers") {
			t.Errorf("mask %#x: err = %v, want runtime.ErrInvalidArgument naming the statement", uint64(bad), err)
		}
	}
	// The same error reaches the composable query and the pipeline.
	var args []any
	smq := SearchMembersQuery(SearchMembersParams{OrgID: 1, SelectCols: 1 << 40})
	if err := rt.AppendQueryArgs(&smq, &args, rt.EngineSQLite); !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Errorf("SearchMembersQuery: err = %v, want runtime.ErrInvalidArgument", err)
	}
	pl := q.Pipeline(ctx)
	f := pl.SearchMembers(SearchMembersParams{OrgID: 1, SelectCols: 1 << 40})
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
	ctx, q := newMisuseQueries(t)
	asc := ListMembersPaginatedOrderOf(ListMembersPaginatedOrderByScore.Asc())
	desc := ListMembersPaginatedOrderOf(ListMembersPaginatedOrderByScore.Desc())

	first, err := q.ListMembersPaginated(ctx, ListMembersPaginatedParams{OrgID: 1, Sort: asc, Limit: 3})
	if err != nil || len(first) != 3 {
		t.Fatalf("first page: %v, %v", first, err)
	}
	cursor := ListMembersPaginatedSeekAfter(first[len(first)-1], asc)

	// Same order: the next rows, none repeated.
	next, err := q.ListMembersPaginated(ctx, ListMembersPaginatedParams{OrgID: 1, After: cursor, Sort: asc, Limit: 3})
	if err != nil || len(next) != 3 || next[0].ID != 4 {
		t.Fatalf("second page: %v, %v", next, err)
	}
	// The order spelled out in full is the same order (the tie-breaker is appended to a partial one).
	full := ListMembersPaginatedOrderOf(ListMembersPaginatedOrderByScore.Asc(), ListMembersPaginatedOrderByID.Asc())
	if _, err := q.ListMembersPaginated(ctx, ListMembersPaginatedParams{OrgID: 1, After: cursor, Sort: full, Limit: 3}); err != nil {
		t.Fatalf("an order spelled out in full is the same order: %v", err)
	}
	// The default order is another one: it sorts by id alone.
	_, err = q.ListMembersPaginated(ctx, ListMembersPaginatedParams{OrgID: 1, After: cursor, Limit: 3})
	if !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Fatalf("zero order with a cursor of the score order: err = %v, want runtime.ErrInvalidArgument", err)
	}
	// The opposite direction: the error names the statement and both orders.
	_, err = q.ListMembersPaginated(ctx, ListMembersPaginatedParams{OrgID: 1, After: cursor, Sort: desc, Limit: 3})
	if !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Fatalf("cursor of an ascending order with a descending one: err = %v, want runtime.ErrInvalidArgument", err)
	}
	for _, want := range []string{"ListMembersPaginated", "m.score ASC, m.id ASC", "m.score DESC, m.id DESC"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
	// The composable query and the stream report it too.
	var args []any
	params := ListMembersPaginatedParams{OrgID: 1, After: cursor, Sort: desc, Limit: 3}
	lmq := ListMembersPaginatedQuery(params)
	if err := rt.AppendQueryArgs(&lmq, &args, rt.EngineSQLite); !errors.Is(err, runtime.ErrInvalidArgument) {
		t.Errorf("ListMembersPaginatedQuery: err = %v, want runtime.ErrInvalidArgument", err)
	}
	for _, err := range q.ListMembersPaginatedSeq(ctx, params) {
		if !errors.Is(err, runtime.ErrInvalidArgument) {
			t.Errorf("ListMembersPaginatedSeq: err = %v, want runtime.ErrInvalidArgument", err)
		}
		break
	}
	// A cursor from the key of a decoded page token behaves like the one built from the row.
	tok := ListMembersPaginatedSeekAt(asc, ListMembersPaginatedSeekKey{Role: "r", Score: 30, CreatedAt: 1, ID: 3})
	again, err := q.ListMembersPaginated(ctx, ListMembersPaginatedParams{OrgID: 1, After: tok, Sort: asc, Limit: 3})
	if err != nil || len(again) != 3 || again[0].ID != 4 {
		t.Fatalf("page after a decoded token: %v, %v", again, err)
	}
	// The zero cursor is the first page.
	if rows, err := q.ListMembersPaginated(ctx, ListMembersPaginatedParams{OrgID: 1, After: ListMembersPaginatedSeek{}, Sort: desc, Limit: 2}); err != nil || len(rows) != 2 || rows[0].ID != 6 {
		t.Fatalf("zero cursor: %v, %v", rows, err)
	}
}
