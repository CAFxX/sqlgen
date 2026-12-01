package saas_multitenant

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	_ "modernc.org/sqlite"
)

func benchDB(b *testing.B) *Queries {
	b.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		b.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	b.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(SchemaDDL); err != nil {
		b.Fatal(err)
	}
	for i := 1; i <= 200; i++ {
		if _, err := db.Exec(`INSERT INTO members (id, org_id, email, role, status, score, created_at) VALUES (?, 1, ?, ?, 'active', ?, ?)`,
			i, fmt.Sprintf("u%d@x", i), []string{"admin", "editor", "viewer"}[i%3], i%7, 1700000000+i%5); err != nil {
			b.Fatal(err)
		}
	}
	q := New(db)
	b.Cleanup(func() { _ = q.Close() })
	return q
}

// BenchmarkKeysetPage is the second page of a keyset-paginated query, cursor construction included.
func BenchmarkKeysetPage(b *testing.B) {
	q := benchDB(b)
	ctx := context.Background()
	first, err := q.ListMembersPaginated(ctx, ListMembersPaginatedParams{OrgID: 1, Limit: 10})
	if err != nil || len(first) == 0 {
		b.Fatal(err, len(first))
	}
	last := first[len(first)-1]
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		rows, err := q.ListMembersPaginated(ctx, ListMembersPaginatedParams{OrgID: 1, After: ListMembersPaginatedSeekAfter(last, ListMembersPaginatedOrder{}), Limit: 10})
		if err != nil || len(rows) != 10 {
			b.Fatal(err, len(rows))
		}
	}
}

// BenchmarkSelectCols is a projected query.
func BenchmarkSelectCols(b *testing.B) {
	q := benchDB(b)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		rows, err := q.SearchMembers(ctx, SearchMembersParams{OrgID: 1, SelectCols: SearchMembersColID | SearchMembersColEmail})
		if err != nil || len(rows) != 200 {
			b.Fatal(err, len(rows))
		}
	}
}

var sinkSeek ListMembersPaginatedSeek

func BenchmarkCursorOnly(b *testing.B) {
	last := MemberItem{ID: 10, Role: "admin", Score: 3, CreatedAt: 1700000001}
	b.ReportAllocs()
	for b.Loop() {
		sinkSeek = ListMembersPaginatedSeekAfter(last, ListMembersPaginatedOrder{})
	}
}

func BenchmarkPageWithCursor(b *testing.B) {
	q := benchDB(b)
	ctx := context.Background()
	cur := ListMembersPaginatedSeekAfter(MemberItem{ID: 10, Role: "admin", Score: 3, CreatedAt: 1700000001}, ListMembersPaginatedOrder{})
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		rows, err := q.ListMembersPaginated(ctx, ListMembersPaginatedParams{OrgID: 1, After: cur, Limit: 10})
		if err != nil || len(rows) != 10 {
			b.Fatal(err, len(rows))
		}
	}
}
