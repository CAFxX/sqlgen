package ledger_test

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"math/big"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger/internal/ledgerdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

var ctx = context.Background()

// market is a marketplace with a few sellers, whose orders and payments are written row by row:
// any split of any amount, which no cart of the other modules would be sized to give.
type market struct {
	*testpg.Shop
	d       *testpg.DB
	db      *platform.DB
	super   *sql.DB
	sellers []int64
	orders  int
}

func newMarket(t *testing.T, bps int32) *market {
	t.Helper()
	d := testpg.Get(t)
	m := &market{Shop: d.NewShop(t), d: d, db: d.Platform(t, platform.RoleApp),
		super: d.OpenSuperuser(t)}
	m.sellers = []int64{m.Seller}
	for i := range 3 {
		party := m.Party(t, fmt.Sprint("seller ", i))
		m.sellers = append(m.sellers, m.ID(t, `INSERT INTO sellers.sellers (tenant_id, party_id,
				slug, status)
			VALUES ($1, $2, $3, 'active') RETURNING id`, m.Tenant, party, fmt.Sprint("s", i)))
	}
	m.exec(t, `UPDATE ledger.terms SET commission_bps = $2 WHERE tenant_id = $1`, m.Tenant, bps)
	return m
}

func (m *market) exec(t testing.TB, query string, args ...any) {
	t.Helper()
	if _, err := m.super.Exec(query, args...); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}

// sale writes an order with one suborder per total (of the sellers in turn) and its payment, in the
// status.
func (m *market) sale(t testing.TB, status payments.Status, totals ...int64) platform.PublicID {
	t.Helper()
	buyer := m.Party(t, "buyer")
	m.orders++
	var sum int64
	for _, total := range totals {
		sum += total
	}
	var payment platform.PublicID
	if err := m.super.QueryRow(`WITH cart AS (
			INSERT INTO orders.carts (tenant_id, buyer_party_id, status)
			VALUES ($1, $2, 'checked_out') RETURNING id
		), placed AS (
			INSERT INTO orders.orders (tenant_id, buyer_party_id, cart_id, idempotency_key,
				fingerprint, line_count, subtotal_minor, discount_minor, total_minor, placed_at)
			SELECT $1, $2, id, 'k', sha256(''), cardinality($4::bigint[]), $5, 0, $5, now()
			FROM cart RETURNING id
		), split AS (
			INSERT INTO orders.suborders (tenant_id, order_id, seller_id, line_count,
				subtotal_minor, discount_minor, total_minor)
			SELECT $1, placed.id, s.seller, 1, s.total, 0, s.total
			FROM placed, unnest($3::bigint[], $4::bigint[]) AS s(seller, total)
		)
		INSERT INTO payments.intents (tenant_id, order_id, checkout_reference, amount_minor,
			currency, status, expires_at)
		SELECT $1, placed.id, 'checkout:' || placed.id, $5, 'EUR', $6, now() FROM placed
		RETURNING public_id`, m.Tenant, buyer, m.sellers[:len(totals)], totals, sum,
		string(status)).Scan(&payment); err != nil {
		t.Fatal(err)
	}
	return payment
}

// post queues the capture journals of the payments in one transaction.
func (m *market) post(payments ...platform.PublicID) error {
	return m.db.Write(ctx, m.Tenant, func(p *sqlgen.Pipeline) error {
		for _, id := range payments {
			ledger.In(p, m.Tenant).PostCapture(id)
		}
		return nil
	})
}

// posting is a posting as the table has it, with the payment its journal is of.
type posting struct {
	reference, debit, credit string
	seller, suborderSeller   int64 // 0: the posting names no seller
	amount                   int64
}

// journals is the number of journals of the marketplace and their postings, in a fixed order.
func (m *market) journals(t testing.TB) (n int, postings []posting) {
	t.Helper()
	if err := m.super.QueryRow(`SELECT count(*) FROM ledger.journals WHERE tenant_id = $1`,
		m.Tenant).Scan(&n); err != nil {
		t.Fatal(err)
	}
	rows, err := m.super.Query(`SELECT j.reference, p.debit, p.credit, COALESCE(p.seller_id, 0),
			s.seller_id, p.amount_minor
		FROM ledger.journals j
		JOIN ledger.postings p ON p.tenant_id = j.tenant_id AND p.journal_id = j.id
		JOIN orders.suborders s ON s.tenant_id = p.tenant_id AND s.id = p.suborder_id
		WHERE j.tenant_id = $1 AND j.kind = 'capture'`, m.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var p posting
		if err := rows.Scan(&p.reference, &p.debit, &p.credit, &p.seller, &p.suborderSeller,
			&p.amount); err != nil {
			t.Fatal(err)
		}
		postings = append(postings, p)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(postings, func(a, b posting) int {
		return strings.Compare(fmt.Sprint(a), fmt.Sprint(b))
	})
	return n, postings
}

// balances reads the balance of each account, in one round trip.
func (m *market) balances(t testing.TB, accounts ...ledger.Account) []int64 {
	t.Helper()
	read := make([]*sqlgen.RowFuture[int64], len(accounts))
	if err := m.db.Read(ctx, m.Tenant, func(p *sqlgen.Pipeline) error {
		for i, a := range accounts {
			read[i] = ledger.In(p, m.Tenant).Balance(a)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	out := make([]int64, len(accounts))
	for i, f := range read {
		v, err := f.Get()
		if err != nil {
			t.Fatal(err)
		}
		out[i] = v
	}
	return out
}

// commission is the oracle of the rounding: the whole minor units of total*bps/10000, downwards.
func commission(total int64, bps int32) int64 {
	exact := new(big.Int).Mul(big.NewInt(total), big.NewInt(int64(bps)))
	return exact.Div(exact, big.NewInt(10000)).Int64()
}

// For any split of any amount among sellers, at any rate: what each suborder's postings take to
// the seller and to the commission is its total, the commission is the oracle's, a part that is
// nothing is not posted, and the balances are the sums (so the accounts add up to nothing).
func TestACaptureAddsUpForAnySplit(t *testing.T) {
	t.Parallel()
	rates := []int32{0, 1, 3333, 9999, 10000}
	for _, r := range []uint64{5, 6} {
		rates = append(rates, rand.New(rand.NewPCG(r, 1)).Int32N(10001))
	}
	for _, bps := range rates {
		t.Run(fmt.Sprint(bps, " bps"), func(t *testing.T) {
			t.Parallel()
			random := rand.New(rand.NewPCG(5, uint64(bps)))
			amount := func() int64 {
				switch random.IntN(4) {
				case 0:
					edges := []int64{0, 1, 3, 9999, 10000, 10001, 19999}
					return edges[random.IntN(len(edges))]
				case 1:
					return random.Int64N(100_000_000_000_000)
				}
				return random.Int64N(100_000)
			}
			m := newMarket(t, bps)
			var captured []platform.PublicID
			var want []posting
			journals := 0 // one per capture of a sale that moved money
			var clearing, earned int64
			pending := make([]int64, len(m.sellers))
			for range 25 {
				totals := make([]int64, 1+random.IntN(len(m.sellers)))
				for i := range totals {
					totals[i] = amount()
				}
				id := m.sale(t, payments.Captured, totals...)
				captured = append(captured, id)
				reference := "capture:" + id.String()
				if slices.Max(totals) > 0 {
					journals++
				}
				for i, total := range totals {
					c := commission(total, bps)
					if total > c {
						want = append(want, posting{reference, "clearing", "seller_pending",
							m.sellers[i], m.sellers[i], total - c})
					}
					if c > 0 {
						want = append(want, posting{reference, "clearing", "commission", 0,
							m.sellers[i], c})
					}
					clearing, earned = clearing+total, earned+c
					pending[i] += total - c
				}
			}
			if err := m.post(captured...); err != nil {
				t.Fatal(err)
			}
			slices.SortFunc(want, func(a, b posting) int {
				return strings.Compare(fmt.Sprint(a), fmt.Sprint(b))
			})
			if n, got := m.journals(t); n != journals || !slices.Equal(got, want) {
				t.Fatalf("%d journals, want %d, postings\n%v\nwant\n%v", n, journals, got, want)
			}
			accounts := []ledger.Account{ledger.Clearing, ledger.Commission}
			sums := []int64{clearing, earned}
			var owed int64
			for i, seller := range m.sellers {
				accounts = append(accounts, ledger.SellerPending(seller),
					ledger.SellerAvailable(seller))
				sums = append(sums, pending[i], 0)
				owed += pending[i]
			}
			if got := m.balances(t, accounts...); !slices.Equal(got, sums) {
				t.Fatalf("balances %v, want %v", got, sums)
			}
			if clearing != earned+owed {
				t.Fatalf("held %d, owed %d and earned %d", clearing, owed, earned)
			}
		})
	}
}

// The largest amount the columns hold is split exactly.
func TestTheCommissionOfTheLargestAmountIsExact(t *testing.T) {
	t.Parallel()
	m := newMarket(t, 9999)
	if err := m.post(m.sale(t, payments.Captured, math.MaxInt64)); err != nil {
		t.Fatal(err)
	}
	c := commission(math.MaxInt64, 9999)
	want := []int64{math.MaxInt64, c, math.MaxInt64 - c}
	got := m.balances(t, ledger.Clearing, ledger.Commission, ledger.SellerPending(m.Seller))
	if !slices.Equal(got, want) {
		t.Fatalf("balances %v, want %v", got, want)
	}
}

// A fully discounted order is captured like any other and, no money having moved, has no journal.
func TestACaptureOfNothingHasNoJournal(t *testing.T) {
	t.Parallel()
	m := newMarket(t, 1000)
	if err := m.post(m.sale(t, payments.Captured, 0, 0)); err != nil {
		t.Fatal(err)
	}
	if n, _ := m.journals(t); n != 0 {
		t.Fatalf("%d journals of a sale of nothing", n)
	}
}

// The journal of a capture is posted once: queued again, in the same transaction or later, and by
// two transactions at once, the second of which waits for the first, it posts nothing more.
func TestACaptureIsPostedOnce(t *testing.T) {
	t.Parallel()
	m := newMarket(t, 1000)
	once := func(journals int) {
		t.Helper()
		if n, got := m.journals(t); n != journals || len(got) != 4*journals {
			t.Fatalf("%d journals with %d postings, want %d with two sellers each", n, len(got),
				journals)
		}
	}
	first := m.sale(t, payments.Captured, 700, 1300)
	if err := m.post(first, first); err != nil {
		t.Fatal(err)
	}
	if err := m.post(first); err != nil {
		t.Fatal(err)
	}
	once(1)

	raced := m.sale(t, payments.Captured, 700, 1300)
	open := func(tx *sql.Tx) (*sqlgen.Pipeline, func() error) {
		pl := ledgerdb.New(m.db.SQL()).WithTx(tx).Pipeline(ctx)
		return pl.Runtime(), pl.Flush
	}
	post := func(p *sqlgen.Pipeline) { ledger.In(p, m.Tenant).PostCapture(raced) }
	if err := testpg.Race(t, m.db.SQL(), m.db, m.Tenant, open, post, post); err != nil {
		t.Fatal(err)
	}
	once(2)
}

// No journal without a capture: of a payment in any other state, of one that does not exist or is
// another marketplace's, and in a marketplace without terms, the pipeline fails and nothing is
// posted.
func TestNoJournalWithoutACapture(t *testing.T) {
	t.Parallel()
	m, other := newMarket(t, 1000), newMarket(t, 1000)
	cases := map[string]platform.PublicID{
		"unknown":               {1},
		"another marketplace's": other.sale(t, payments.Captured, 700),
	}
	for _, status := range []payments.Status{payments.RequiresAuthorization,
		payments.AuthorizationPending, payments.Authorized, payments.Capturing, payments.Declined,
		payments.Expired, payments.Voided, payments.Failed} {
		cases[string(status)] = m.sale(t, status, 700)
	}
	unprovisioned := newMarket(t, 1000)
	id := unprovisioned.sale(t, payments.Captured, 700)
	unprovisioned.exec(t, `DELETE FROM ledger.terms WHERE tenant_id = $1`, unprovisioned.Tenant)

	refused := func(name string, in *market, id platform.PublicID) {
		t.Helper()
		if err := in.post(id); !strings.HasPrefix(platform.AssertionLabel(err), "ledger:") {
			t.Errorf("%s: %v, want the assertion of the posting to fail", name, err)
		}
		if n, _ := in.journals(t); n != 0 {
			t.Errorf("%s: %d journals", name, n)
		}
	}
	for name, id := range cases {
		refused(name, m, id)
	}
	refused("without terms", unprovisioned, id)
	if n, _ := other.journals(t); n != 0 {
		t.Errorf("%d journals posted in the other marketplace", n)
	}
}

// What the table itself refuses of any writer, and who may write the terms.
func TestWhatTheLedgerRefuses(t *testing.T) {
	t.Parallel()
	m, other := newMarket(t, 1000), newMarket(t, 1000)
	if err := m.post(m.sale(t, payments.Captured, 700)); err != nil {
		t.Fatal(err)
	}
	journal := m.ID(t, `SELECT id FROM ledger.journals WHERE tenant_id = $1`, m.Tenant)
	const insert = `INSERT INTO ledger.postings (tenant_id, journal_id, debit, credit, seller_id,
		amount_minor) VALUES ($1, $2, $3, $4, $5, $6)`
	for name, tc := range map[string]struct {
		constraint, debit, credit string
		seller                    any
		amount                    int64
	}{
		"equal accounts": {"postings_accounts_differ", "clearing", "clearing", nil, 1},
		"nothing":        {"postings_amount_minor_check", "clearing", "commission", nil, 0},
		"less than that": {"postings_amount_minor_check", "clearing", "commission", nil, -1},
		"no such debit":  {"postings_debit_check", "cash", "commission", nil, 1},
		"no such credit": {"postings_credit_check", "clearing", "cash", nil, 1},
		"a seller's account without a seller": {"postings_name_a_seller_for_a_sellers_account",
			"clearing", "seller_pending", nil, 1},
		"a seller on the marketplace's accounts": {
			"postings_name_a_seller_for_a_sellers_account", "clearing", "commission",
			m.Seller, 1},
		"another marketplace's seller": {"postings_tenant_id_seller_id_fkey", "clearing",
			"seller_pending", other.Seller, 1},
	} {
		_, err := m.super.Exec(insert, m.Tenant, journal, tc.debit, tc.credit, tc.seller,
			tc.amount)
		if err == nil || !strings.Contains(err.Error(), tc.constraint) {
			t.Errorf("%s: %v, want %s", name, err, tc.constraint)
		}
	}
	for name, tc := range map[string]struct{ constraint, query string }{
		"a second journal of a fact": {"journals_tenant_id_reference_key",
			`INSERT INTO ledger.journals (tenant_id, reference, kind)
			SELECT tenant_id, reference, kind FROM ledger.journals WHERE tenant_id = $1`},
		"a reference of another kind": {"journals_reference_names_its_kind",
			`INSERT INTO ledger.journals (tenant_id, reference, kind)
			VALUES ($1, 'refund:1', 'capture')`},
		"another seller than the suborder's": {"postings_tenant_id_suborder_id_seller_id_fkey",
			`INSERT INTO ledger.postings (tenant_id, journal_id, debit, credit, seller_id,
				suborder_id, amount_minor)
			SELECT p.tenant_id, p.journal_id, p.debit, p.credit, s.id, p.suborder_id, 1
			FROM ledger.postings p
			JOIN sellers.sellers s ON s.tenant_id = p.tenant_id AND s.id <> p.seller_id
			WHERE p.tenant_id = $1 LIMIT 1`},
		"a rate below nothing": {"terms_commission_bps_check",
			`UPDATE ledger.terms SET commission_bps = -1 WHERE tenant_id = $1`},
		"a rate above the whole": {"terms_commission_bps_check",
			`UPDATE ledger.terms SET commission_bps = 10001 WHERE tenant_id = $1`},
	} {
		if _, err := m.super.Exec(tc.query, m.Tenant); err == nil ||
			!strings.Contains(err.Error(), tc.constraint) {
			t.Errorf("%s: %v, want %s", name, err, tc.constraint)
		}
	}
	// A payout, about no suborder, has a place (a capture's commission, about a suborder and no
	// seller, is the other row of the shape).
	m.exec(t, insert, m.Tenant, journal, "seller_available", "clearing", m.Seller, 1)
	// The application has no say in a marketplace's terms (its privileges, pinned by bootstrap's
	// tenancy test).
	m.exec(t, `DELETE FROM ledger.terms WHERE tenant_id = $1`, m.Tenant)
	err := m.db.Write(ctx, m.Tenant, func(p *sqlgen.Pipeline) error {
		ledger.Provision(p).Terms(sqlgen.Val(int64(m.Tenant)), 0)
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "permission denied") {
		t.Errorf("the application provisioning terms: %v", err)
	}
}

// A seller's account is somebody's, and the zero Account is none of the chart: either fails at once
// rather than read as empty.
func TestWhatIsNoAccount(t *testing.T) {
	t.Parallel()
	for name, use := range map[string]func(){
		"seller 0":  func() { ledger.SellerPending(0) },
		"seller -1": func() { ledger.SellerAvailable(-1) },
		"the zero Account": func() {
			pl := ledgerdb.New(nil).Pipeline(ctx)
			ledger.In(pl.Runtime(), 1).Balance(ledger.Account{})
		},
	} {
		func() {
			defer func() {
				if got := fmt.Sprint(recover()); !strings.HasPrefix(got, "ledger: ") {
					t.Errorf("%s: %s, want the ledger to refuse it", name, got)
				}
			}()
			use()
		}()
	}
}

// A balance reads the postings of its account only, through an index of each side.
func TestABalanceIsReadThroughTheIndexes(t *testing.T) {
	t.Parallel()
	m := newMarket(t, 1000)
	if err := m.post(m.sale(t, payments.Captured, 700)); err != nil {
		t.Fatal(err)
	}
	db, sent := m.d.PlatformRecording(t, platform.RoleApp)
	if err := db.Read(ctx, m.Tenant, func(p *sqlgen.Pipeline) error {
		ledger.In(p, m.Tenant).Balance(ledger.Clearing)
		ledger.In(p, m.Tenant).Balance(ledger.SellerPending(m.Seller))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	tx, err := m.super.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	// Postings of every pair of accounts, so that the planner has something to tell the indexes
	// apart by; rolled back with the rest.
	for _, q := range []struct {
		query string
		args  []any
	}{
		{`WITH chart(account) AS (VALUES ('clearing'), ('commission'), ('seller_pending'),
				('seller_available'))
			INSERT INTO ledger.postings (tenant_id, journal_id, debit, credit, seller_id,
				amount_minor)
			SELECT j.tenant_id, j.id, d.account, c.account,
				CASE WHEN starts_with(d.account, 'seller') OR starts_with(c.account, 'seller')
				THEN ($2::bigint[])[1 + n % 4] END, 1
			FROM ledger.journals j, chart d, chart c, generate_series(1, 200) n
			WHERE j.tenant_id = $1 AND d.account <> c.account`, []any{m.Tenant, m.sellers}},
		{`ANALYZE ledger.postings`, nil},
		{`SET LOCAL enable_seqscan = off`, nil},
	} {
		if _, err := tx.Exec(q.query, q.args...); err != nil {
			t.Fatalf("%s: %v", q.query, err)
		}
	}
	explained := 0
	for _, s := range sent.Take() {
		if !strings.Contains(s.SQL, "ledger.postings") {
			continue
		}
		explained++
		rows, err := tx.Query("EXPLAIN "+s.SQL, s.Args...)
		if err != nil {
			t.Fatal(err)
		}
		var plan strings.Builder
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				t.Fatal(err)
			}
			plan.WriteString(line + "\n")
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		for _, index := range []string{"postings_by_debit", "postings_by_credit"} {
			if !strings.Contains(plan.String(), index) {
				t.Errorf("not read through %s:\n%s", index, plan.String())
			}
		}
	}
	if explained != 2 {
		t.Fatalf("explained %d balances", explained)
	}
}
