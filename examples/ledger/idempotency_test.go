package ledger_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/ledger"
)

// open is a new ledger on a database file that several connections can use at once. SQLite has one
// writer: _txlock=immediate makes a transaction wait for its turn at BEGIN.
func open(t *testing.T) (*sql.DB, *ledger.Service) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(t.TempDir(), "ledger.db")+
		"?_txlock=immediate&_pragma=busy_timeout(10000)&_pragma=synchronous(off)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ledger.SchemaDDL); err != nil {
		t.Fatal(err)
	}
	s := ledger.NewService(db)
	t.Cleanup(func() { s.Close(); db.Close() })
	return db, s
}

// snapshot is every row of every table: what "writes nothing" compares.
func snapshot(t *testing.T, db *sql.DB) string {
	t.Helper()
	var out strings.Builder
	tables := query(t, db, "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
	for _, row := range tables {
		name := row[0].(string)
		fmt.Fprintln(&out, name, query(t, db, "SELECT * FROM "+name+" ORDER BY 1, 2, 3"))
	}
	return out.String()
}

func query(t *testing.T, db *sql.DB, q string) (out [][]any) {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		row, into := make([]any, len(columns)), make([]any, len(columns))
		for i := range row {
			into[i] = &row[i]
		}
		if err := rows.Scan(into...); err != nil {
			t.Fatal(err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

type accountID struct{ org, id int64 }

type keyID struct {
	org int64
	key string
}

// model is what the ledger must do, without a database.
type model struct {
	balance map[accountID]int64
	frozen  map[accountID]bool
	spent   map[keyID]bool // keys of the submissions that were decided
}

func (m *model) transfer(t ledger.Transfer) (bool, error) {
	from, to := accountID{t.OrgID, t.From}, accountID{t.OrgID, t.To}
	_, fromOK := m.balance[from]
	_, toOK := m.balance[to]
	switch {
	case t.Key == "" || t.AmountCents <= 0 || t.From == t.To:
		return false, ledger.ErrInvalidTransfer
	case !fromOK || !toOK:
		return false, sqlgen.ErrAssertionFailed
	case m.spent[keyID{t.OrgID, t.Key}]:
		return false, ledger.ErrKeyUsed
	case m.frozen[from] || m.frozen[to]:
		return false, ledger.ErrFrozen
	}
	m.spent[keyID{t.OrgID, t.Key}] = true
	if m.balance[from] < t.AmountCents {
		return false, nil
	}
	m.balance[from] -= t.AmountCents
	m.balance[to] += t.AmountCents
	return true, nil
}

func (m *model) sweep(org, fromID, toID int64, key string) (int64, error) {
	from, to := accountID{org, fromID}, accountID{org, toID}
	cents, fromOK := m.balance[from]
	_, toOK := m.balance[to]
	switch {
	case key == "" || fromID == toID:
		return 0, ledger.ErrInvalidTransfer
	case !fromOK:
		return 0, sql.ErrNoRows
	case m.spent[keyID{org, key}]:
		return 0, ledger.ErrKeyUsed
	case cents > 0 && (!toOK || m.frozen[from] || m.frozen[to]):
		return 0, sqlgen.ErrAssertionFailed
	}
	m.spent[keyID{org, key}] = true
	if cents > 0 {
		m.balance[from] = 0
		m.balance[to] += cents
	}
	return cents, nil
}

// TestRandomSubmissions runs random transfers, sweeps and freezes, over few keys so that most
// are repeats, against the ledger and the model. Whatever fails writes nothing.
func TestRandomSubmissions(t *testing.T) {
	t.Parallel()
	const accounts = 3 // per organization; the id above them is unknown
	seeds := uint64(16)
	if raceReduced {
		seeds = 4 // each seed is one goroutine on a database of its own: the race detector has nothing to find in more
	}
	for seed := range seeds {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			db, s := open(t)
			r := rand.New(rand.NewPCG(seed, 0))
			m := &model{map[accountID]int64{}, map[accountID]bool{}, map[keyID]bool{}}
			for org := range int64(2) {
				for id := range int64(accounts) {
					cents := r.Int64N(3) * 500
					if err := s.OpenAccount(ctx, org, id, cents); err != nil {
						t.Fatal(err)
					}
					m.balance[accountID{org, id}] = cents
				}
			}
			keys := []string{"", "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k"}
			for step := range 80 {
				org, from, to := r.Int64N(2), r.Int64N(accounts+1), r.Int64N(accounts+1)
				key := keys[r.IntN(len(keys))]
				before := snapshot(t, db)
				var call string
				var got, want any
				var err, wantErr error
				switch n := r.IntN(40); {
				case n == 0:
					call = fmt.Sprintf("Freeze(%d, %d)", org, from)
					err = s.Freeze(ctx, org, from)
					if _, ok := m.balance[accountID{org, from}]; ok {
						m.frozen[accountID{org, from}] = true
					} else {
						wantErr = sqlgen.ErrAssertionFailed
					}
				case n < 12:
					call = fmt.Sprintf("Sweep(%d, %d, %d, %q)", org, from, to, key)
					got, err = s.Sweep(ctx, org, from, to, key)
					want, wantErr = m.sweep(org, from, to, key)
				default:
					tr := ledger.Transfer{
						Key: key, OrgID: org, From: from, To: to, AmountCents: r.Int64N(700),
					}
					call = fmt.Sprintf("Transfer(%+v)", tr)
					got, err = s.Transfer(ctx, tr)
					want, wantErr = m.transfer(tr)
				}
				if got != want || !errors.Is(err, wantErr) {
					t.Fatalf("step %d: %s = %v, %v; want %v, %v",
						step, call, got, err, want, wantErr)
				}
				if wantErr != nil {
					if after := snapshot(t, db); after != before {
						t.Fatalf("step %d: %s failed and wrote:\n%s\nbefore:\n%s",
							step, call, after, before)
					}
				}
				for a, cents := range m.balance {
					account, err := s.Account(ctx, a.org, a.id)
					if err != nil || account.BalanceCents != cents {
						t.Fatalf("step %d: after %s, account %v = %+v, %v; want %d",
							step, call, a, account, err, cents)
					}
				}
			}
		})
	}
}

// TestConcurrentSubmissions submits one key many times at once: exactly one submission is
// decided, the others are told the key is used, and the money moves at most once.
func TestConcurrentSubmissions(t *testing.T) {
	t.Parallel()
	type submit func(context.Context, *ledger.Service) (any, error)
	transfer := func(cents int64) submit {
		return func(ctx context.Context, s *ledger.Service) (any, error) {
			return s.Transfer(ctx, ledger.Transfer{Key: "k", From: 1, To: 2, AmountCents: cents})
		}
	}
	sweep := func(from, to int64) submit {
		return func(ctx context.Context, s *ledger.Service) (any, error) {
			return s.Sweep(ctx, 0, from, to, "k")
		}
	}
	for name, c := range map[string]struct {
		submissions []submit // dealt out in turn to the concurrent callers
		decisions   []string // the acceptable "result, balance of account 1, of account 2"
	}{
		"transfer":         {[]submit{transfer(60)}, []string{"true 40 60"}},
		"refused transfer": {[]submit{transfer(101)}, []string{"false 100 0"}},
		"sweep":            {[]submit{sweep(1, 2)}, []string{"100 0 100"}},
		"empty sweep":      {[]submit{sweep(2, 1)}, []string{"0 100 0"}},
		"transfer and sweep": {
			[]submit{transfer(60), sweep(1, 2)}, []string{"true 40 60", "100 0 100"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			_, s := open(t)
			err := errors.Join(s.OpenAccount(ctx, 0, 1, 100), s.OpenAccount(ctx, 0, 2, 0))
			if err != nil {
				t.Fatal(err)
			}
			const callers = 16
			var wg sync.WaitGroup
			start := make(chan struct{})
			results, errs := make([]any, callers), make([]error, callers)
			for i := range callers {
				wg.Go(func() {
					<-start
					results[i], errs[i] = c.submissions[i%len(c.submissions)](ctx, s)
				})
			}
			close(start)
			wg.Wait()
			var decided []any
			for i, err := range errs {
				switch {
				case err == nil:
					decided = append(decided, results[i])
				case !errors.Is(err, ledger.ErrKeyUsed):
					t.Errorf("caller %d: %v, want ErrKeyUsed", i, err)
				}
			}
			if len(decided) != 1 {
				t.Fatalf("%d submissions were decided (%v), want 1", len(decided), decided)
			}
			from, errFrom := s.Account(ctx, 0, 1)
			to, errTo := s.Account(ctx, 0, 2)
			if err := errors.Join(errFrom, errTo); err != nil {
				t.Fatal(err)
			}
			got := fmt.Sprint(decided[0], " ", from.BalanceCents, " ", to.BalanceCents)
			if !slices.Contains(c.decisions, got) {
				t.Errorf("decided %s, want one of %q", got, c.decisions)
			}
		})
	}
}
