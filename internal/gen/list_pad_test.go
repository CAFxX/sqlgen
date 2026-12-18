package gen_test

// IN lists are sent padded to a power of two with copies of their last element (genrt.PadLen): every statement
// shape that pads returns what the exact list returns (NULL elements, NOT IN, duplicates, sorted lists, chunks,
// GROUP BY, ORDER BY ... LIMIT, RowsAffected), the lengths of a statement share few statements, a chunk stays
// within WithMaxBatchParams, and a list whose context the generator cannot judge is sent as it is.

import (
	"context"
	"database/sql"
	"fmt"
	"math/bits"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/CAFxX/sqlgen"
)

// sentStatements records, per statement, the SQL texts the observed cache sent, the most arguments any had, and
// whether any was sent with int64 arguments out of ascending order.
type sentStatements struct {
	mu       sync.Mutex
	texts    map[string]map[string]bool
	maxArgs  map[string]int
	unsorted map[string]bool
}

func (s *sentStatements) observe(tr *sqlgen.Trace) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var add func(tr *sqlgen.Trace)
	add = func(tr *sqlgen.Trace) {
		for _, st := range tr.Statements {
			if s.texts[st.Name] == nil {
				s.texts[st.Name] = map[string]bool{}
			}
			s.texts[st.Name][st.SQL] = true
			s.maxArgs[st.Name] = max(s.maxArgs[st.Name], len(st.Args))
			for i := 1; i < len(st.Args); i++ {
				prev, ok1 := st.Args[i-1].(int64)
				next, ok2 := st.Args[i].(int64)
				s.unsorted[st.Name] = s.unsorted[st.Name] || ok1 && ok2 && prev > next
			}
		}
		for _, u := range tr.Units {
			add(u)
		}
	}
	add(tr)
}

func newSentStatements() *sentStatements {
	return &sentStatements{texts: map[string]map[string]bool{}, maxArgs: map[string]int{}, unsorted: map[string]bool{}}
}

// exactIDs runs query with the arguments before and the list, whose %s is the exact list (a placeholder per
// element), and returns its int64 column.
func exactIDs(t *testing.T, db *sql.DB, query string, before, list []any) []int64 {
	t.Helper()
	placeholders := strings.TrimSuffix(strings.Repeat("?, ", len(list)), ", ")
	rows, err := db.Query(fmt.Sprintf(query, placeholders), slices.Concat(before, list)...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// tablePoints returns batch_users.points in id order.
func tablePoints(t *testing.T, db *sql.DB) []int64 {
	t.Helper()
	rows, err := db.Query("SELECT points FROM batch_users ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var n int64
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		out = append(out, n)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestPaddedListsMatchExactLists(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const maxLen = 70
	iterations := 300
	if raceReduced {
		iterations = 60
	}
	// The default chunk size, and chunks of at most 5 and 7 parameters: BumpUsersByIDs takes 4 and 6 ids per chunk,
	// so a chunk of 5 ids pads to 6, not 8.
	for _, budget := range []int{0, 5, 7} {
		t.Run(fmt.Sprintf("budget=%d", budget), func(t *testing.T) {
			t.Parallel()
			db, _ := setupE2EDB(t)
			for i := 1; i <= 40; i++ {
				mustExecE2E(t, db, `INSERT INTO users (id, org_id, email, role, score, bio) VALUES (?, 1, ?, ?, ?, '')`,
					i, fmt.Sprint(i), []string{"a", "b", "c"}[i%3], i)
				mustExecE2E(t, db, `INSERT INTO batch_users (id, name, points) VALUES (?, 'x', 0)`, i)
			}
			sent := newSentStatements()
			opts := []sqlgen.CacheOption{sqlgen.WithObserver(sent.observe), sqlgen.WithObservedArgs()}
			if budget > 0 {
				opts = append(opts, sqlgen.WithMaxBatchParams(budget))
			}
			q := New(db, opts...)
			t.Cleanup(func() { _ = q.Close() })
			rng := rand.New(rand.NewPCG(uint64(budget), 17))
			var points [40]int64 // batch_users.points of ids 1..40
			for range iterations {
				n := 1 + rng.IntN(maxLen)
				ids := make([]int64, n)
				nullable := make([]*int64, n)
				args := make([]any, n)
				nullArgs := make([]any, n)
				for i := range ids {
					// Duplicates, and ids with no row. A chunked call drops the repeats first, so that a chunk
					// does not update, or return, a row an earlier chunk did (H10).
					ids[i] = int64(rng.IntN(48) - 3)
					args[i] = ids[i]
					if rng.IntN(5) > 0 {
						nullable[i] = &ids[i]
						nullArgs[i] = ids[i]
					}
				}
				check := func(name string, got []int64, err error, query string, before, args []any) {
					t.Helper()
					if err != nil {
						t.Fatalf("%s(%v): %v", name, ids, err)
					}
					if want := exactIDs(t, db, query, before, args); !slices.Equal(got, want) {
						t.Fatalf("%s(%v) = %v, the exact list returns %v", name, ids, got, want)
					}
				}
				res, err := q.BumpUsersByIDs(ctx, 1, ids)
				if err != nil {
					t.Fatal(err)
				}
				affected, _ := res.RowsAffected()
				check("BumpUsersByIDs", []int64{affected}, nil,
					"SELECT COUNT(*) FROM batch_users WHERE id IN (%s)", nil, args)
				for id := range points { // each row the list names gains 1, once
					if slices.Contains(ids, int64(id+1)) {
						points[id]++
					}
				}
				if got := tablePoints(t, db); !slices.Equal(got, points[:]) {
					t.Fatalf("BumpUsersByIDs(%v): points %v, want %v", ids, got, points)
				}
				score := int64(rng.IntN(42))
				got, err := q.UserIDsNearScore(ctx, score, ids)
				slices.Sort(got)
				check("UserIDsNearScore", got, err,
					"SELECT id FROM users WHERE (score = ? OR score + 1 = ? OR score + 2 = ?) AND id IN (%s)"+
						" ORDER BY id",
					[]any{score, score, score}, args)
				if budget > 0 {
					continue // the statements below are not chunked: their lists fit one statement, or fail
				}
				users, err := q.ListUsersByIDs(ctx, ids)
				got = nil
				for _, u := range users {
					got = append(got, u.ID)
				}
				check("ListUsersByIDs", got, err, "SELECT id FROM users WHERE id IN (%s) ORDER BY id", nil, args)
				pl := q.Pipeline(ctx) // a pipeline method pads to its own limit
				queued := pl.ListUsersByIDs(ids)
				err = pl.Flush()
				if err == nil {
					users, err = queued.Get()
				}
				got = got[:0]
				for _, u := range users {
					got = append(got, u.ID)
				}
				check("Pipeline.ListUsersByIDs", got, err,
					"SELECT id FROM users WHERE id IN (%s) ORDER BY id", nil, args)
				got, err = q.TopUsersIn(ctx, ids)
				check("TopUsersIn", got, err,
					"SELECT id FROM users WHERE id IN (%s) ORDER BY id DESC LIMIT 3", nil, args)
				got, err = q.UserIDsInNullable(ctx, nullable)
				check("UserIDsInNullable", got, err, "SELECT id FROM users WHERE id IN (%s) ORDER BY id", nil, nullArgs)
				got, err = q.UserIDsNotIn(ctx, nullable)
				check("UserIDsNotIn", got, err, "SELECT id FROM users WHERE id NOT IN (%s) ORDER BY id", nil, nullArgs)
				counts, err := q.UserRoleCountsIn(ctx, ids)
				got = nil
				for _, c := range counts {
					got = append(got, c.N)
				}
				slices.Sort(got)
				check("UserRoleCountsIn", got, err,
					"SELECT COUNT(*) AS n FROM users WHERE id IN (%s) GROUP BY role ORDER BY n", nil, args)
				count, err := q.CountUsersIn(ctx, ids)
				check("CountUsersIn", []int64{count}, err, "SELECT COUNT(*) FROM users WHERE id IN (%s)", nil, args)
			}
			for name, texts := range sent.texts {
				if want := bits.Len(maxLen-1) + 1; len(texts) > want && name != "gen_test.UsersIfIDsSpell" {
					t.Errorf("%s: lengths 1..%d sent %d statements, want at most %d", name, maxLen, len(texts), want)
				}
			}
			if sent.unsorted["gen_test.ListUsersByIDs"] {
				t.Error("ListUsersByIDs (ids ASC): a list was sent out of order")
			}
			if budget > 0 {
				for _, name := range []string{"gen_test.BumpUsersByIDs", "gen_test.UserIDsNearScore"} {
					if sent.maxArgs[name] > budget {
						t.Errorf("%s: a chunk of %d parameters, past WithMaxBatchParams(%d)",
							name, sent.maxArgs[name], budget)
					}
				}
			}
		})
	}
}

// Padding never takes a statement past the engine's parameter limit (SQLite's 32766): a statement that cannot
// bound its parameters (two lists) sends its lists as they are when padded ones would not fit, through the method
// and the pipeline alike. Padded, 32000 + 600 ids would be 32000 + 1024.
func TestPaddingStaysWithinTheParameterLimit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db, q := setupE2EDB(t)
	for i := 1; i <= 3; i++ {
		mustExecE2E(t, db, `INSERT INTO users (id, org_id, email, role, score, bio) VALUES (?, 1, 'e', 'r', 0, '')`, i)
	}
	a, b := make([]int64, 32000), make([]int64, 600)
	for i := range a {
		a[i] = int64(i + 3) // 3 is the one row a matches
	}
	for i := range b {
		b[i] = int64(-i) // none matches
	}
	b[599] = 1
	got, err := q.UsersInEither(ctx, a, b)
	if err != nil || !slices.Equal(got, []int64{1, 3}) {
		t.Fatalf("UsersInEither(32000 ids, 600 ids) = %v, %v; want [1 3]", got, err)
	}
	pl := q.Pipeline(ctx)
	queued := pl.UsersInEither(a, b)
	if err := pl.Flush(); err != nil {
		t.Fatalf("Pipeline.UsersInEither(32000 ids, 600 ids): %v", err)
	}
	if got, err := queued.Get(); err != nil || !slices.Equal(got, []int64{1, 3}) {
		t.Fatalf("Pipeline.UsersInEither(32000 ids, 600 ids) = %v, %v; want [1 3]", got, err)
	}
	// Small lists are still padded: 3 and 5 ids are one statement with 4 and 8 placeholders.
	sent := newSentStatements()
	q2 := New(db, sqlgen.WithObserver(sent.observe), sqlgen.WithObservedArgs())
	defer q2.Close()
	if _, err := q2.UsersInEither(ctx, []int64{1, 2, 3}, []int64{4, 5, 6, 7, 8}); err != nil {
		t.Fatal(err)
	}
	if n := sent.maxArgs["gen_test.UsersInEither"]; n != 12 {
		t.Errorf("UsersInEither(3 ids, 5 ids) sent %d arguments, want 4 + 8", n)
	}
}

// A list the generator cannot prove to be the whole list of an IN (...) (here the arguments of json_array) is sent
// as it is: padded, it would change the value.
func TestUnjudgedListIsNotPadded(t *testing.T) {
	t.Parallel()
	db, q := setupE2EDB(t)
	mustExecE2E(t, db, `INSERT INTO users (id, org_id, email, role, score, bio) VALUES (1, 1, 'e', 'r', 0, '')`)
	for _, ids := range [][]int64{{1}, {1, 2, 3}, {5, 6, 7, 8, 9}} {
		want := strings.ReplaceAll(fmt.Sprint(ids), " ", ",")
		got, err := q.UsersIfIDsSpell(context.Background(), want, WithIDs(ids))
		if err != nil || !slices.Equal(got, []int64{1}) {
			t.Errorf("json_array(%v) = %s: %v, %v; want [1]", ids, want, got, err)
		}
	}
}

func mustExecE2E(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.Exec(query, args...); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}
