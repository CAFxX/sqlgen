package app_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/fulfillment"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/fakepay"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// units are how many of each item (by index) to return.
type units map[int]int32

func (w *till) returnLines(t testing.TB, u units) fulfillment.ReturnLines {
	t.Helper()
	var lines []fulfillment.ReturnLine
	for i, n := range u {
		lines = append(lines, fulfillment.ReturnLine{Listing: w.items[i].listing, Quantity: n})
	}
	return get(fulfillment.NewReturnLines(lines...))(t)
}

// requests numbers the keys of the return requests, each its own.
var requests atomic.Int64

func newKey(t testing.TB) orders.IdempotencyKey {
	t.Helper()
	return get(orders.ParseIdempotencyKey(fmt.Sprint("return-", requests.Add(1))))(t)
}

// sendBack is the buyer of s returning units of its suborder p, in a request of its own.
func (w *till) sendBack(t testing.TB, s sale, p part, u units) (fulfillment.Return, error) {
	t.Helper()
	return w.sendUnder(t, newKey(t), s, p, u)
}

// sendUnder is sendBack as the request named by key.
func (w *till) sendUnder(t testing.TB, key orders.IdempotencyKey, s sale, p part,
	u units) (fulfillment.Return, error) {
	t.Helper()
	return w.ful.RequestReturn(ctx, w.Tenant, s.buyer, p.name, key, w.returnLines(t, u))
}

// takeBack is the seller of p receiving the return, putting the items of restock on the shelf.
func (w *till) takeBack(t testing.TB, p part, id platform.PublicID,
	restock ...int) (fulfillment.Return, error) {
	t.Helper()
	listings := make([]int64, len(restock))
	for i, item := range restock {
		listings[i] = w.items[item].listing
	}
	return w.ful.ReceiveReturn(ctx, w.Tenant, p.seller, id,
		get(fulfillment.NewRestock(listings...))(t))
}

// returned is sendBack and takeBack of the same units, none restocked.
func (w *till) returned(t testing.TB, s sale, p part, u units) fulfillment.Return {
	t.Helper()
	r := get(w.sendBack(t, s, p, u))(t)
	return get(w.takeBack(t, p, r.ID))(t)
}

// expire is what a sweep of the till's marketplace does with the return, and with nothing else:
// errLeftAlone when it does not expire it.
func (w *till) expire(id platform.PublicID) error {
	var internal int64
	if err := w.super.QueryRow(`SELECT id FROM fulfillment.returns
		WHERE tenant_id = $1 AND public_id = $2`, w.Tenant, id).Scan(&internal); err != nil &&
		!errors.Is(err, sql.ErrNoRows) {
		return err
	}
	return leftAlone(app.SweepOf(w.ful, ctx, w.Tenant,
		pastDue(&fulfillment.Late{Returns: []int64{internal}})))
}

// late lets the time a return has to arrive pass.
func (w *till) late(t testing.TB, id platform.PublicID) {
	t.Helper()
	w.superExec(t, `UPDATE fulfillment.returns SET receive_by = statement_timestamp()
		WHERE tenant_id = $1 AND public_id = $2`, w.Tenant, id)
}

// closes ends the return window of a shipped suborder.
func (w *till) closes(t testing.TB, ps ...part) {
	t.Helper()
	for _, p := range ps {
		w.superExec(t, `UPDATE fulfillment.shipments h SET return_by = statement_timestamp()
			FROM orders.suborders s WHERE s.tenant_id = h.tenant_id AND s.id = h.suborder_id
				AND h.tenant_id = $1 AND s.public_id = $2 AND h.return_by IS NOT NULL`,
			w.Tenant, p.name)
	}
}

// released says whether the money of the suborder was released to its seller.
func (w *till) released(t testing.TB, p part) (yes bool) {
	t.Helper()
	if err := w.super.QueryRow(`SELECT h.released_at IS NOT NULL FROM fulfillment.shipments h
		JOIN orders.suborders s ON s.tenant_id = h.tenant_id AND s.id = h.suborder_id
		WHERE h.tenant_id = $1 AND s.public_id = $2`, w.Tenant, p.name).Scan(&yes); err != nil {
		t.Fatal(err)
	}
	return yes
}

// unexpected fails the test at any finding.
func unexpected(t testing.TB) func(app.Finding) {
	return func(f app.Finding) {
		t.Helper()
		t.Errorf("found %+v", f)
	}
}

func (w *till) payOut(t testing.TB, page int) app.Run {
	t.Helper()
	return get(w.pay.PayOut(ctx, w.Tenant, page, time.Minute, unexpected(t)))(t)
}

// payoutRow is a payout as the database has it.
type payoutRow struct {
	id             platform.PublicID
	seller, amount int64
	status         ledger.PayoutStatus
}

// payoutRows are the till's payouts, oldest first.
func (w *till) payoutRows(t testing.TB) (all []payoutRow) {
	t.Helper()
	rows := get(w.super.Query(`SELECT public_id, seller_id, amount_minor, status
		FROM ledger.payouts WHERE tenant_id = $1 ORDER BY id`, w.Tenant))(t)
	defer rows.Close()
	for rows.Next() {
		var p payoutRow
		if err := rows.Scan(&p.id, &p.seller, &p.amount, &p.status); err != nil {
			t.Fatal(err)
		}
		all = append(all, p)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return all
}

// send asks the provider about every payout under way.
func (w *till) send(t testing.TB) {
	t.Helper()
	for _, p := range w.payoutRows(t) {
		if p.status == ledger.PayoutRequested {
			get(w.pay.AdvancePayout(ctx, w.Tenant, p.id))(t)
		}
	}
}

// settle asks the provider about every refund under way.
func (w *till) settle(t testing.TB) {
	t.Helper()
	for _, id := range w.refunds(t) {
		w.refund(t, id)
	}
}

// refusing has the provider refuse every call of the operation.
func (w *till) refusing(op fakepay.Op) {
	w.fake.Script(func(asked fakepay.Op, _ platform.PublicID) fakepay.Fault {
		if asked == op {
			return fakepay.Decline
		}
		return fakepay.OK
	})
}

// balance is what the ledger holds of the account for the seller of p.
func (w *till) balance(t testing.TB, account string, seller int64) (minor int64) {
	t.Helper()
	if err := w.super.QueryRow(`SELECT COALESCE(sum(CASE WHEN credit = $2 THEN amount_minor
			ELSE -amount_minor END), 0)
		FROM ledger.postings WHERE tenant_id = $1 AND $2 IN (debit, credit) AND seller_id = $3`,
		w.Tenant, account, seller).Scan(&minor); err != nil {
		t.Fatal(err)
	}
	return minor
}

// ---- What is refunded ----

// Over any mix of cancellations and partial returns of orders, at any commission and any split of
// the units, no more is refunded than was captured, a suborder all of whose units came back is
// refunded exactly what it cost, its commission and its seller's share reversed exactly (check),
// and what is released afterwards is exactly what was not refunded.
func TestRefundsOfAnySplitReturnNoMoreThanWasCaptured(t *testing.T) {
	t.Parallel()
	var got reached
	got.what = map[string]int{}
	t.Cleanup(func() {
		for _, want := range []string{"canceled", "returned", "returned whole", "expired",
			"refund declined", "released"} {
			if got.what[want] == 0 && !t.Failed() {
				t.Errorf("no split reached %q: %v", want, got.what)
			}
		}
	})
	for seed := range uint64(6) {
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) {
			t.Parallel()
			splitReturns(t, newTill(t), seed, &got)
		})
	}
}

func splitReturns(t *testing.T, w *till, seed uint64, got *reached) {
	r := rand.New(rand.NewPCG(seed, 31))
	w.fake.Script(func(op fakepay.Op, _ platform.PublicID) fakepay.Fault {
		if op == fakepay.Refund && r.IntN(8) == 0 {
			got.add("refund declined")
			return fakepay.Decline
		}
		return fakepay.OK
	})
	var all []part
	for i, rate := range []int64{r.Int64N(10001), 9999, []int64{0, 1, 10000}[seed%3]} {
		buys := map[int]int64{r.IntN(5): 1 + r.Int64N(7)}
		for item := range 5 {
			if r.IntN(2) == 0 {
				buys[item] = 1 + r.Int64N(7)
			}
		}
		w.superExec(t, `UPDATE ledger.terms SET commission_bps = $2 WHERE tenant_id = $1`,
			w.Tenant, rate)
		s, parts := w.paid(t, []string{"TENOFF", ""}[i%2], buys)
		w.rates[s.Payment] = rate
		all = append(all, parts...)
		for _, p := range parts {
			if r.IntN(5) == 0 {
				w.canceled(t, p)
				got.add("canceled")
				continue
			}
			if err := w.ship(t, p); err != nil {
				t.Fatal(err)
			}
			left := units{} // units of p the buyer still has
			for item, n := range buys {
				if w.items[item].seller == p.seller {
					left[item] = int32(n)
				}
			}
			for k := 0; k < orders.MaxReturns && len(left) > 0; k++ {
				asked, restock := units{}, []int{}
				all := k == orders.MaxReturns-1 && r.IntN(2) == 0
				for _, item := range slices.Sorted(maps.Keys(left)) { // as the seed's draws
					n := left[item]
					switch {
					case all:
						asked[item] = n
					case r.IntN(3) > 0:
						asked[item] = 1 + r.Int32N(n)
					default:
						continue
					}
					if r.IntN(2) == 0 {
						restock = append(restock, item)
					}
				}
				if len(asked) == 0 {
					continue
				}
				back := get(w.sendBack(t, s, p, asked))(t)
				if r.IntN(6) == 0 {
					w.late(t, back.ID)
					if err := w.expire(back.ID); err != nil {
						t.Fatal(err)
					}
					got.add("expired")
					continue
				}
				get(w.takeBack(t, p, back.ID, restock...))(t)
				got.add("returned")
				for item, n := range asked {
					if left[item] -= n; left[item] == 0 {
						delete(left, item)
					}
				}
				if len(left) == 0 {
					got.add("returned whole")
				}
				if r.IntN(2) == 0 {
					w.settle(t)
				}
				w.check(t)
			}
		}
	}
	w.settle(t)
	w.check(t)
	w.closes(t, all...)
	if w.payOut(t, 2).Released > 0 {
		got.add("released")
	}
	w.send(t)
	w.check(t) // what was released is what was not refunded, and it is what was paid
}

// ---- What a seller is paid ----

// A seller is paid only the money of suborders that can no longer be refunded, once: not of one
// that has not shipped, may still be returned, has a return under way, or has a refund that is
// asked for or was refused, resolved by the operator or not. Whatever the number of runs at once.
func TestASellerIsPaidOnlyWhatCanNoLongerBeRefunded(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	type sold struct {
		s sale
		p part
	}
	var of [7]sold
	for i := range of {
		s, parts := w.paid(t, "", map[int]int64{0: 2})
		of[i] = sold{s, parts[0]}
	}
	unshipped, open, returning, asked, refused, clean, canceled :=
		of[0], of[1], of[2], of[3], of[4], of[5], of[6]
	for _, x := range []sold{open, returning, asked, refused, clean} {
		if err := w.ship(t, x.p); err != nil {
			t.Fatal(err)
		}
	}
	w.canceled(t, canceled.p)
	w.settle(t)
	pending := get(w.sendBack(t, returning.s, returning.p, units{0: 1}))(t)
	w.refusing(fakepay.Refund)
	w.returned(t, refused.s, refused.p, units{0: 1})
	w.settle(t)
	w.fake.Script(nil)
	w.returned(t, asked.s, asked.p, units{0: 1})
	w.closes(t, returning.p, asked.p, refused.p, clean.p)

	// runs at once, a suborder and a seller at a time
	runs := func() (total app.Run) {
		t.Helper()
		var (
			mu  sync.Mutex
			all sync.WaitGroup
		)
		for range 6 {
			all.Go(func() {
				run, err := w.pay.PayOut(ctx, w.Tenant, 1, time.Minute, unexpected(t))
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					t.Error(err)
				}
				total.Released += run.Released
				total.Opened += run.Opened
			})
		}
		all.Wait()
		return total
	}
	paid := func(want, got app.Run, released ...sold) {
		t.Helper()
		if got != want {
			t.Fatalf("the runs did %+v, want %+v", got, want)
		}
		for i, x := range of {
			if x.p == canceled.p || x.p == unshipped.p {
				continue
			}
			want := slices.ContainsFunc(released, func(r sold) bool { return r.p == x.p })
			if yes := w.released(t, x.p); yes != want {
				t.Fatalf("sale %d: released %v", i, yes)
			}
		}
		w.check(t)
	}
	paid(app.Run{Released: 1, Opened: 1}, runs(), clean)
	// nothing more while the payout is under way, nor once it is paid
	paid(app.Run{}, runs(), clean)
	w.send(t)
	paid(app.Run{}, runs(), clean)

	// each hold lifted lets go of exactly its suborder
	w.settle(t) // the refund asked for
	paid(app.Run{Released: 1, Opened: 1}, runs(), clean, asked)
	get(w.takeBack(t, returning.p, pending.ID))(t)
	paid(app.Run{}, runs(), clean, asked) // its refund is asked for
	w.settle(t)
	// the seller has a payout under way: released, and paid by a run after it
	paid(app.Run{Released: 1}, runs(), clean, asked, returning)
	w.send(t)
	// resolved: the buyer may have been paid by hand, so the seller is still not paid for it
	w.superExec(t, `UPDATE payments.refunds SET resolution = 'paid by hand'
		WHERE tenant_id = $1 AND status = 'declined'`, w.Tenant)
	paid(app.Run{Opened: 1}, runs(), clean, asked, returning)
	w.send(t)
	w.closes(t, open.p)
	paid(app.Run{Released: 1, Opened: 1}, runs(), clean, asked, returning, open)
	w.send(t)
	w.check(t)
	if got := w.balance(t, "seller_available", clean.p.seller); got != 0 {
		t.Errorf("%d is still owed", got)
	}
}

// A run that read the balance before another run opened its payout, and had it paid, opens none:
// the payout it would open is numbered like that one.
func TestARunThatDidNotSeeAPayoutOpensNone(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	_, parts := w.paid(t, "", map[int]int64{0: 2})
	p := parts[0]
	if err := w.ship(t, p); err != nil {
		t.Fatal(err)
	}
	w.closes(t, p)
	w.refusing(fakepay.Payout)
	w.payOut(t, 10)
	w.send(t) // refused: the money stays available, and the next run pays it as payout 2
	w.fake.Script(nil)
	owed := w.balance(t, "seller_available", p.seller)

	// another run, in the test's own hands: its payout, sent and recorded, not yet committed
	tx, pid := testpg.BeginScoped(t, w.DB(), w.Tenant, nil)
	if _, err := tx.Exec(`WITH paid AS (
			INSERT INTO ledger.payouts (tenant_id, seller_id, number, amount_minor, status)
			VALUES ($1, $2, 2, $3, 'paid') RETURNING public_id
		), j AS (
			INSERT INTO ledger.journals (tenant_id, reference, kind)
			SELECT $1, 'payout:' || public_id, 'payout' FROM paid RETURNING id
		)
		INSERT INTO ledger.postings (tenant_id, journal_id, debit, credit, seller_id,
			amount_minor)
		SELECT $1, id, 'seller_available', 'clearing', $2, $3 FROM j`, w.Tenant, p.seller,
		owed); err != nil {
		t.Fatal(err)
	}
	var run app.Run
	done := make(chan error, 1)
	go func() {
		var err error
		run, err = w.pay.PayOut(ctx, w.Tenant, 10, time.Minute, unexpected(t))
		done <- err
	}()
	testpg.WaitBlockedBy(t, w.DB(), pid, 1, done)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := w.payoutRows(t); run.Opened != 0 || len(got) != 2 ||
		w.balance(t, "seller_available", p.seller) != 0 {
		t.Fatalf("the run opened %d, the payouts are %+v", run.Opened, got)
	}
}

// A payout is sent once and posted once, however many workers ask at once, whatever is lost.
func TestAPayoutIsSentAndPostedOnce(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	_, parts := w.paid(t, "", map[int]int64{0: 2, 4: 1})
	for _, p := range parts {
		if err := w.ship(t, p); err != nil {
			t.Fatal(err)
		}
	}
	w.closes(t, parts...)
	w.payOut(t, 10)
	rows := w.payoutRows(t)
	if len(rows) != 2 {
		t.Fatalf("payouts %+v", rows)
	}
	first, second := rows[0].id, rows[1].id

	// the provider's answer is lost: it sent the money, and asking again sends no more
	for _, fault := range []fakepay.Fault{fakepay.Unreachable, fakepay.Lost} {
		w.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault { return fault })
		out, err := w.pay.AdvancePayout(ctx, w.Tenant, first)
		if !errors.Is(err, fakepay.ErrNoAnswer) || out != ledger.PayoutRequested {
			t.Fatalf("unanswered: %+v, %v", out, err)
		}
		w.check(t)
	}
	w.fake.Script(nil)
	stale, _, err := w.pay.BeginPayout(ctx, w.Tenant, first) // a worker that wakes after the end
	if err != nil {
		t.Fatal(err)
	}
	var racing []func() error
	for range 4 {
		racing = append(racing, func() error {
			out, err := w.pay.AdvancePayout(ctx, w.Tenant, first)
			if err == nil && out != ledger.PayoutPaid {
				err = fmt.Errorf("a racing worker left it %s", out)
			}
			return err
		})
	}
	w.held(t, `SELECT 1 FROM ledger.payouts WHERE tenant_id = $1 AND public_id = $2 FOR UPDATE`,
		[]any{w.Tenant, first}, racing...)
	w.check(t)
	if out := get(w.pay.AdvancePayout(ctx, w.Tenant, first))(t); out != ledger.PayoutPaid {
		t.Errorf("asked of an ended payout: %+v", out)
	}
	if out := get(w.pay.AttemptPayout(ctx, stale))(t); out != ledger.PayoutPaid {
		t.Errorf("the item of an ended payout: %+v", out)
	}
	refused := w.through(misreporting{w.fake, func(r *payments.Report) {
		r.State = payments.StateDeclined
	}})
	if out, err := refused.AttemptPayout(ctx, stale); !errors.Is(err, app.ErrUnconfirmed) ||
		out != ledger.PayoutPaid {
		t.Errorf("refused, of a paid payout: %+v, %v", out, err)
	}
	w.check(t) // posted once

	// an answer about other money, and one that is no word on a payout, record nothing
	for name, alter := range map[string]func(*payments.Report){
		"another amount": func(r *payments.Report) {
			r.Amount = get(orders.NewMoney(1, "EUR"))(t)
		},
		"another currency": func(r *payments.Report) {
			r.Amount = get(orders.NewMoney(r.Amount.Minor(), "USD"))(t)
		},
		"another state": func(r *payments.Report) { r.State = payments.StateCaptured },
	} {
		odd := w.through(misreporting{w.fake, alter})
		out, err := odd.AdvancePayout(ctx, w.Tenant, second)
		if !errors.Is(err, app.ErrUnconfirmed) || out != ledger.PayoutRequested {
			t.Errorf("%s: %+v, %v", name, out, err)
		}
	}
	// an answer about other money that cannot be recorded is not money sent and not recorded
	other, stop := context.WithCancel(ctx)
	defer stop()
	misread := w.through(misreporting{w.fake, func(r *payments.Report) {
		r.Amount = get(orders.NewMoney(1, "EUR"))(t)
		stop()
	}})
	if _, err := misread.AdvancePayout(other, w.Tenant, second); err == nil ||
		errors.Is(err, app.ErrUnrecorded) {
		t.Errorf("other money, not recorded: %v", err)
	}
	// the money is sent and recording it fails: the next attempt records it
	cut, cancel := context.WithCancel(ctx)
	defer cancel()
	odd := w.through(misreporting{w.fake, func(*payments.Report) { cancel() }})
	if _, err := odd.AdvancePayout(cut, w.Tenant, second); !errors.Is(err, app.ErrUnrecorded) {
		t.Errorf("sent and not recorded: %v", err)
	}
	if out := get(w.pay.AdvancePayout(ctx, w.Tenant, second))(t); out != ledger.PayoutPaid {
		t.Errorf("recorded at last: %+v", out)
	}
	w.check(t)
	if _, err := w.pay.AdvancePayout(ctx, w.Tenant,
		platform.PublicID{1}); !errors.Is(err, app.ErrNotFound) {
		t.Errorf("no such payout: %v", err)
	}
}

// A refund's or a payout's work item that the application did not seal asks the provider
// nothing: not one changed in any field, nor one sealed with another key, nor one of the other kind
// that carries the seal of one. Only the database says what is asked.
func TestAForgedRefundOrPayoutItemAsksNothing(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	_, parts := w.paid(t, "", map[int]int64{0: 1, 4: 1})
	if err := w.ship(t, parts[0]); err != nil {
		t.Fatal(err)
	}
	w.closes(t, parts[0])
	w.payOut(t, 10)
	payout, _, err := w.pay.BeginPayout(ctx, w.Tenant, w.payoutRows(t)[0].id)
	payout = get(payout, err)(t)
	refund, _, err := w.pay.BeginRefund(ctx, w.Tenant, w.canceled(t, parts[1]))
	refund = get(refund, err)(t)
	calls := 0
	w.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault {
		calls++ // under the fake's lock
		return fakepay.OK
	})
	key := func(version int) payments.ItemKey {
		return get(payments.NewItemKey(version, []byte(strings.Repeat("another secret ", 3))))(t)
	}
	refunds := map[string]func(*payments.RefundItem){
		"more money":       func(r *payments.RefundItem) { r.AmountMinor++ },
		"another currency": func(r *payments.RefundItem) { r.Currency = "USD" },
		"another tenant":   func(r *payments.RefundItem) { r.Tenant++ },
		"another refund":   func(r *payments.RefundItem) { r.Refund[0]++ },
		"another payment":  func(r *payments.RefundItem) { r.Payment[0]++ },
		"another version":  func(r *payments.RefundItem) { r.Version++ },
		"no seal":          func(r *payments.RefundItem) { r.Seal = nil },
		"another key":      func(r *payments.RefundItem) { *r = get(key(1).SealRefund(*r))(t) },
		"a key of another version": func(r *payments.RefundItem) {
			*r = get(key(2).SealRefund(*r))(t)
		},
		"an item of another version, sealed": func(r *payments.RefundItem) {
			r.Version++
			*r = get(items.SealRefund(*r))(t)
		},
	}
	for name, forge := range refunds {
		forged := refund
		forge(&forged)
		if _, err := w.pay.AttemptRefund(ctx, forged); !errors.Is(err, payments.ErrForged) {
			t.Errorf("refund, %s: %v, want ErrForged", name, err)
		}
	}
	payouts := map[string]func(*payments.PayoutItem){
		"more money":       func(p *payments.PayoutItem) { p.AmountMinor++ },
		"another currency": func(p *payments.PayoutItem) { p.Currency = "USD" },
		"another tenant":   func(p *payments.PayoutItem) { p.Tenant++ },
		"another payout":   func(p *payments.PayoutItem) { p.Payout[0]++ },
		"another seller":   func(p *payments.PayoutItem) { p.Seller++ },
		"no seal":          func(p *payments.PayoutItem) { p.Seal = nil },
		"another key":      func(p *payments.PayoutItem) { *p = get(key(1).SealPayout(*p))(t) },
		"the seal of a refund of the same money": func(p *payments.PayoutItem) {
			*p = payments.PayoutItem{Version: refund.Version, Tenant: refund.Tenant,
				Payout: refund.Refund, AmountMinor: refund.AmountMinor,
				Currency: refund.Currency, Key: refund.Key, Seal: refund.Seal}
		},
	}
	for name, forge := range payouts {
		forged := payout
		forge(&forged)
		if _, err := w.pay.AttemptPayout(ctx, forged); !errors.Is(err, payments.ErrForged) {
			t.Errorf("payout, %s: %v, want ErrForged", name, err)
		}
	}
	if calls != 0 {
		t.Fatalf("%d calls", calls)
	}
	w.check(t)
	if got, err := w.pay.AttemptRefund(ctx, refund); err != nil || got != payments.RefundDone {
		t.Errorf("the refund's item as sealed: %s, %v", got, err)
	}
	if got, err := w.pay.AttemptPayout(ctx, payout); err != nil || got != ledger.PayoutPaid {
		t.Errorf("the payout's item as sealed: %s, %v", got, err)
	}
	if calls != 2 {
		t.Fatalf("%d calls", calls)
	}
	w.check(t)
}

// misreporting is a provider whose word on payouts is altered.
type misreporting struct {
	*fakepay.Provider
	alter func(*payments.Report)
}

func (m misreporting) Payout(ctx context.Context, key string, to payments.Payee,
	amount orders.Money) (payments.Report, error) {
	r, err := m.Provider.Payout(ctx, key, to, amount)
	m.alter(&r)
	return r, err
}

// ---- Races ----

// A return, the end of its window and the release of the money take turns on the shipment: units
// are never taken back of money that was released, nor money released with units under way.
func TestAReturnAndTheReleaseTakeTurns(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	shipped := func() (sale, part) {
		t.Helper()
		s, parts := w.paid(t, "", map[int]int64{0: 2})
		if err := w.ship(t, parts[0]); err != nil {
			t.Fatal(err)
		}
		return s, parts[0]
	}
	// behind holds the shipment's row, starts the request, has the holder do meanwhile, commits
	// and returns what the request came to.
	behind := func(s sale, p part, meanwhile func(tx *sql.Tx)) error {
		t.Helper()
		tx, pid := testpg.BeginScoped(t, w.DB(), w.Tenant, nil)
		if _, err := tx.Exec(shipmentLock, w.Tenant, p.name); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		key, lines := newKey(t), w.returnLines(t, units{0: 1})
		go func() {
			_, err := w.ful.RequestReturn(ctx, w.Tenant, s.buyer, p.name, key, lines)
			done <- err
		}()
		testpg.WaitBlockedBy(t, w.DB(), pid, 1, done)
		meanwhile(tx)
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		return <-done
	}
	set := func(tx *sql.Tx, p part, what string) {
		t.Helper()
		if _, err := tx.Exec(`UPDATE fulfillment.shipments h SET `+what+`
			FROM orders.suborders s WHERE s.tenant_id = h.tenant_id AND s.id = h.suborder_id
				AND h.tenant_id = $1 AND s.public_id = $2`, w.Tenant, p.name); err != nil {
			t.Fatal(err)
		}
	}

	// Asked before the window ended, it waited while the money was released: refused, although
	// the time it saw was within the window.
	s, p := shipped()
	err := behind(s, p, func(tx *sql.Tx) {
		set(tx, p, "return_by = statement_timestamp(), released_at = statement_timestamp()")
	})
	if got := refusal(t, err); got != "not allowed" {
		t.Errorf("a return of released money was refused %q", got)
	}
	w.superExec(t, `UPDATE fulfillment.shipments SET released_at = NULL WHERE tenant_id = $1`,
		w.Tenant)

	// The same, the window having ended and nothing released: accepted, as asked within it, and
	// the money then waits for the return.
	s, p = shipped()
	err = behind(s, p, func(tx *sql.Tx) { set(tx, p, "return_by = statement_timestamp()") })
	if err != nil {
		t.Errorf("a return asked within the window: %v", err)
	}
	if w.payOut(t, 10); w.released(t, p) {
		t.Error("released with a return under way")
	}

	// A release does not wait for a shipment that is being changed: the next run has it.
	_, p = shipped()
	w.closes(t, p)
	tx, _ := testpg.BeginScoped(t, w.DB(), w.Tenant, nil)
	if _, err := tx.Exec(shipmentLock, w.Tenant, p.name); err != nil {
		t.Fatal(err)
	}
	if w.payOut(t, 10); w.released(t, p) {
		t.Error("released a shipment held elsewhere")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if w.payOut(t, 10); !w.released(t, p) {
		t.Error("not released once let go")
	}
	w.check(t)

	// A run beside a return that is being received releases nothing of it.
	s, p = shipped()
	back := get(w.sendBack(t, s, p, units{0: 1}))(t)
	w.closes(t, p)
	tx, pid := testpg.BeginScoped(t, w.DB(), w.Tenant, nil)
	if _, err := tx.Exec(`SELECT 1 FROM fulfillment.returns WHERE tenant_id = $1
		AND public_id = $2 FOR UPDATE`, w.Tenant, back.ID); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	none := get(fulfillment.NewRestock())(t)
	go func() {
		_, err := w.ful.ReceiveReturn(ctx, w.Tenant, p.seller, back.ID, none)
		done <- err
	}()
	testpg.WaitBlockedBy(t, w.DB(), pid, 1, done)
	if w.payOut(t, 10); w.released(t, p) {
		t.Error("released while the return was being received")
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	w.check(t)

	// A delivery reported late does not open a window that has ended, and one reported in time
	// ends it ReturnWindow later.
	s, p = shipped()
	w.closes(t, p)
	if err := w.deliver(p); err != nil {
		t.Fatal(err)
	}
	_, err = w.sendBack(t, s, p, units{0: 1})
	if got := refusal(t, err); got != "not allowed" {
		t.Errorf("a return after a late delivery report was refused %q", got)
	}
	_, p = shipped()
	if err := w.deliver(p); err != nil {
		t.Fatal(err)
	}
	var left float64
	if err := w.super.QueryRow(`SELECT extract(epoch FROM h.return_by - h.delivered_at)
		FROM fulfillment.shipments h
		JOIN orders.suborders s ON s.tenant_id = h.tenant_id AND s.id = h.suborder_id
		WHERE h.tenant_id = $1 AND s.public_id = $2`, w.Tenant, p.name).Scan(&left); err != nil {
		t.Fatal(err)
	}
	if got := time.Duration(left * float64(time.Second)); got != fulfillment.ReturnWindow {
		t.Errorf("the window ends %v after the delivery", got)
	}
	w.check(t)
}

// The release looks again before it marks. Its first statement may lock a shipment of which a
// return committed after the statement's snapshot and before the lock (READ COMMITTED checks the
// locked row again, not what NOT EXISTS read), and the seller may receive that return before the
// second statement. The statements are the module's, run here in a transaction of the test's own.
func TestTheReleaseMarksOnlyWhatStillHoldsNothing(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	db, sent := w.d.PlatformRecording(t, platform.RoleApp)
	payOut := app.NewPayments(db, w.fake, nil, items)
	get(payOut.PayOut(ctx, w.Tenant, 10, time.Minute, unexpected(t)))(t)
	var lock, mark testpg.Statement
	for _, s := range sent.Take() {
		switch {
		case strings.Contains(s.SQL, "SKIP LOCKED"):
			lock = s
		case strings.Contains(s.SQL, "SET released_at"):
			mark = s
		}
	}
	var parts [3]part
	for i := range parts {
		_, of := w.paid(t, "", map[int]int64{0: 1})
		parts[i] = of[0]
		if err := w.ship(t, parts[i]); err != nil {
			t.Fatal(err)
		}
		w.closes(t, parts[i])
	}
	returning, refunding, clean := parts[0], parts[1], parts[2]

	tx, _ := testpg.BeginScoped(t, w.DB(), w.Tenant, nil)
	var locked, marked string
	if err := tx.QueryRow(lock.SQL, lock.Args...).Scan(&locked); err != nil {
		t.Fatal(err)
	}
	if got := len(strings.Split(locked, ",")); got != len(parts) {
		t.Fatalf("locked %s", locked)
	}
	w.askedBehindTheLock(t, returning)
	// and received too: no return is open, and its refund is under way
	get(w.takeBack(t, refunding, w.askedBehindTheLock(t, refunding)))(t)
	args := slices.Clone(mark.Args)
	args[slices.Index(args, any("{}"))] = locked
	if err := tx.QueryRow(mark.SQL, args...).Scan(&marked); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	for name, p := range map[string]part{"a return open": returning,
		"a refund under way": refunding, "nothing": clean} {
		if got := w.released(t, p); got != (p == clean) {
			t.Errorf("%s: released %v (%s of %s)", name, got, marked, locked)
		}
	}
}

// askedBehindTheLock writes a return of one unit of item 0 of p around the module, which would
// wait for the shipment's row that the caller's transaction holds.
func (w *till) askedBehindTheLock(t testing.TB, p part) (id platform.PublicID) {
	t.Helper()
	if err := w.super.QueryRow(`WITH r AS (
			INSERT INTO fulfillment.returns (tenant_id, suborder_id, key, receive_by)
			SELECT tenant_id, id, 'behind', now() + interval '1 day' FROM orders.suborders
			WHERE tenant_id = $1 AND public_id = $2
			RETURNING tenant_id, id, public_id
		), l AS (
			INSERT INTO fulfillment.return_lines (tenant_id, return_id, listing_id, quantity)
			SELECT tenant_id, id, $3, 1 FROM r
		)
		SELECT public_id FROM r`, w.Tenant, p.name, w.items[0].listing).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

// A payout ends once: a worker whose answer comes after another recorded the payout as paid
// records nothing, whatever it was told. An answer from before the end (pending) is no news; one
// that it ended otherwise (refused) is for a person to look at.
func TestAPaidPayoutIsNotRecordedAsFailed(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	told := map[int64]payments.State{}
	for _, state := range []payments.State{payments.StatePending, payments.StateDeclined} {
		seller := w.seller(t, "owed-"+string(state))
		w.owes(t, seller, 100)
		told[seller] = state
	}
	w.payOut(t, 10)
	for _, row := range w.payoutRows(t) {
		id, seller, told := row.id, row.seller, told[row.seller]
		var want error // pending: no news
		if told == payments.StateDeclined {
			want = app.ErrUnconfirmed
		}
		late := w.through(misreporting{w.fake, func(r *payments.Report) {
			get(w.pay.AdvancePayout(ctx, w.Tenant, id))(t)
			r.State = told
		}})
		out, err := late.AdvancePayout(ctx, w.Tenant, id)
		if !errors.Is(err, want) || out != ledger.PayoutPaid ||
			w.balance(t, "seller_available", seller) != 0 {
			t.Errorf("told %s: the payout is %s, %v", told, out, err)
		}
	}
}

// A payout ends once whichever way: the item of one that failed, asked about again (a workflow's
// step made again after it recorded the end), is told what it was told first, and the payout
// stays failed with nothing to look at.
func TestAFailedPayoutAskedAgainStaysFailed(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	seller := w.seller(t, "refused")
	w.owes(t, seller, 100)
	w.refusing(fakepay.Payout)
	w.payOut(t, 10)
	item, _, err := w.pay.BeginPayout(ctx, w.Tenant, w.payoutRows(t)[0].id)
	item = get(item, err)(t)
	for range 2 {
		if out, err := w.pay.AttemptPayout(ctx, item); err != nil || out != ledger.PayoutFailed {
			t.Fatalf("the payout is %s, %v", out, err)
		}
	}
	if got := w.balance(t, "seller_available", seller); got != 100 { // nothing posted
		t.Errorf("available %d", got)
	}
}

// Of any number of requests of a suborder at once one opens its return: the twins of a request are
// all answered with it, and other requests are refused. Of receipts and expiries of that return one
// ends it.
func TestAReturnIsOpenedAndEndedOnce(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s, parts := w.paid(t, "TENOFF", map[int]int64{0: 4})
	p := parts[0]
	if err := w.ship(t, p); err != nil {
		t.Fatal(err)
	}
	for round := range 2 {
		var (
			mu      sync.Mutex
			opened  []platform.PublicID
			refused int
		)
		twins := newKey(t)
		var racing []func() error
		for range 4 {
			key := twins
			if round == 1 {
				key = newKey(t) // rivals
			}
			racing = append(racing, func() error {
				back, err := w.sendUnder(t, key, s, p, units{0: 1})
				mu.Lock()
				defer mu.Unlock()
				if r, ok := fulfillment.AsRefusal(err); ok && r == fulfillment.ReturnOpen &&
					back == (fulfillment.Return{}) {
					refused++
					return nil
				}
				opened = append(opened, back.ID)
				return err
			})
		}
		w.held(t, shipmentLock, []any{w.Tenant, p.name}, racing...)
		if len(slices.Compact(slices.Clone(opened))) != 1 || refused != round*3 {
			t.Fatalf("round %d: returns %v, %d refused", round, opened, refused)
		}
		id := opened[0]
		w.late(t, id)
		receive := func() error { _, err := w.takeBack(t, p, id, 0); return err }
		expire := func() error { return w.expire(id) }
		// the receipts take turns; the sweep does not wait for them: it leaves alone a return
		// that one holds, and takes one that nobody does
		if round == 0 {
			tx, _ := testpg.BeginScoped(t, w.DB(), w.Tenant, nil)
			if _, err := tx.Exec(returnLock, w.Tenant, id); err != nil {
				t.Fatal(err)
			}
			w.refused(t, "not allowed", expire())
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			w.once(t, returnLock, []any{w.Tenant, id}, receive, receive)
		} else if err := expire(); err != nil {
			t.Fatal(err)
		}
		w.refused(t, "not allowed", receive(), expire())
		w.check(t)
	}
	var returns int
	if err := w.super.QueryRow(`SELECT return_count FROM fulfillment.shipments
		WHERE tenant_id = $1`, w.Tenant).Scan(&returns); err != nil || returns != 2 {
		t.Errorf("%d returns counted of two (%v): refused requests count", returns, err)
	}
}

// ---- Repeats ----

// A repeat of a request is answered with the return it opened, whatever has become of that and of
// the suborder since, and opens and counts none. Another request under its key is refused; the key
// names a request of one suborder.
func TestARepeatedReturnRequestIsAnsweredWithItsReturn(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s, parts := w.both(t)
	p, other := parts[0], parts[1]
	if err := errors.Join(w.ship(t, p), w.ship(t, other)); err != nil {
		t.Fatal(err)
	}
	received, expired := newKey(t), newKey(t)
	asked := units{0: 1, 3: 1}
	repeated := func(key orders.IdempotencyKey, u units, id platform.PublicID,
		status fulfillment.ReturnStatus) {
		t.Helper()
		got, err := w.sendUnder(t, key, s, p, u)
		if err != nil || got.ID != id || got.Status != status {
			t.Errorf("repeated: %+v, %v; want %v %s", got, err, id, status)
		}
	}
	first := get(w.sendUnder(t, received, s, p, asked))(t)
	repeated(received, asked, first.ID, fulfillment.ReturnRequested)
	get(w.takeBack(t, p, first.ID))(t)
	repeated(received, asked, first.ID, fulfillment.ReturnReceived)
	second := get(w.sendUnder(t, expired, s, p, units{0: 1}))(t)
	repeated(received, asked, first.ID, fulfillment.ReturnReceived) // beside another that is open
	w.late(t, second.ID)
	if err := w.expire(second.ID); err != nil {
		t.Fatal(err)
	}
	repeated(expired, units{0: 1}, second.ID, fulfillment.ReturnExpired)
	// other units, fewer lines, more lines
	for _, u := range []units{{0: 2, 3: 1}, {0: 1}, {0: 1, 3: 1, 4: 1}} {
		if _, err := w.sendUnder(t, received, s, p, u); !errors.Is(err, fulfillment.ErrKeyReused) {
			t.Errorf("%v under a used key: %v", u, err)
		}
	}
	get(w.sendUnder(t, received, s, other, units{4: 1}))(t)
	w.settle(t)
	w.closes(t, p)
	repeated(received, asked, first.ID, fulfillment.ReturnReceived) // past the window
	w.payOut(t, 10)
	repeated(expired, units{0: 1}, second.ID, fulfillment.ReturnExpired) // released
	w.check(t)
	var returns, counted int
	if err := w.super.QueryRow(`SELECT count(*), max(h.return_count)
		FROM fulfillment.returns r JOIN fulfillment.shipments h
			ON h.tenant_id = r.tenant_id AND h.suborder_id = r.suborder_id
		WHERE r.tenant_id = $1`, w.Tenant).Scan(&returns, &counted); err != nil {
		t.Fatal(err)
	}
	if returns != 3 || counted != 2 {
		t.Errorf("%d returns, %d counted on a shipment; want 3 and 2", returns, counted)
	}
}

// ---- Whose, and what ----

// Only the buyer of an order returns its units, only units it bought and has not returned, of a
// shipment within its window; only its seller receives them. A refused step changes nothing.
func TestReturnsAreRefusedUnlessTheUnitsAreTheirs(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s, parts := w.both(t) // 2 of item 0 and 1 of item 3 from one seller, 3 of item 4 from another
	mine, other := parts[0], parts[1]
	stranger := w.Party(t, "stranger")
	elsewhere := newShop(t)
	unpaid := w.sell(t, "", map[int]int64{0: 1})
	request := func(tenant platform.TenantID, buyer int64, p part, u units) string {
		t.Helper()
		_, err := w.ful.RequestReturn(ctx, tenant, buyer, p.name, newKey(t), w.returnLines(t, u))
		return refusal(t, err)
	}
	expect := func(want string, got ...string) {
		t.Helper()
		for i, g := range got {
			if g != want {
				t.Errorf("request %d was refused %q, want %q", i, g, want)
			}
		}
		w.check(t)
	}
	expect("not allowed", request(w.Tenant, s.buyer, mine, units{0: 1})) // not shipped
	if err := errors.Join(w.ship(t, mine), w.cancel(other)); err != nil {
		t.Fatal(err)
	}
	expect("not allowed", request(w.Tenant, s.buyer, other, units{4: 1})) // canceled
	expect("not found",
		request(w.Tenant, stranger, mine, units{0: 1}),
		request(w.Tenant, 0, mine, units{0: 1}),
		request(elsewhere.Tenant, s.buyer, mine, units{0: 1}),
		request(w.Tenant, unpaid.buyer, w.parts(t, unpaid)[0], units{0: 1}),
		request(w.Tenant, s.buyer, part{name: platform.PublicID{1}}, units{0: 1}))
	expect("not returnable",
		request(w.Tenant, s.buyer, mine, units{1: 1}), // not bought
		request(w.Tenant, s.buyer, mine, units{4: 1}), // of the other suborder
		request(w.Tenant, s.buyer, mine, units{0: 3}), // more than bought
		request(w.Tenant, s.buyer, mine, units{0: 1, 3: 2}))
	for _, bad := range [][]fulfillment.ReturnLine{
		nil,
		{{Listing: 0, Quantity: 1}},
		{{Listing: 1, Quantity: 0}},
		{{Listing: 1, Quantity: orders.MaxLineQuantity + 1}},
		{{Listing: 1, Quantity: 1}, {Listing: 1, Quantity: 1}},
		manyLines(orders.MaxCartLines + 1),
	} {
		if _, err := fulfillment.NewReturnLines(bad...); !errors.Is(err, fulfillment.ErrBad) {
			t.Errorf("%d lines %+.80v: %v", len(bad), bad, err)
		}
	}
	get(fulfillment.NewReturnLines(manyLines(orders.MaxCartLines)...))(t)
	many := make([]int64, orders.MaxCartLines+1)
	for i := range many {
		many[i] = int64(i + 1)
	}
	for _, bad := range [][]int64{{0}, {-1, 2}, {2, 2}, many} {
		if _, err := fulfillment.NewRestock(bad...); !errors.Is(err, fulfillment.ErrBad) {
			t.Errorf("restock %.20v: %v", bad, err)
		}
	}
	get(fulfillment.NewRestock(many[:orders.MaxCartLines]...))(t)

	back := get(w.sendBack(t, s, mine, units{0: 1}))(t)
	if back.Status != fulfillment.ReturnRequested {
		t.Errorf("asked: %+v", back)
	}
	expect("return open", request(w.Tenant, s.buyer, mine, units{0: 1}))
	if _, err := w.ful.RequestReturn(ctx, w.Tenant, s.buyer, mine.name, orders.IdempotencyKey{},
		w.returnLines(t, units{0: 1})); !errors.Is(err, fulfillment.ErrBad) {
		t.Errorf("a request without a key: %v", err)
	}
	receive := func(tenant platform.TenantID, seller int64, id platform.PublicID,
		restock ...int64) string {
		t.Helper()
		_, err := w.ful.ReceiveReturn(ctx, tenant, seller, id,
			get(fulfillment.NewRestock(restock...))(t))
		return refusal(t, err)
	}
	expect("not found",
		receive(w.Tenant, other.seller, back.ID),
		receive(w.Tenant, 0, back.ID),
		receive(elsewhere.Tenant, mine.seller, back.ID),
		receive(w.Tenant, mine.seller, platform.PublicID{1}))
	expect("bad restock",
		receive(w.Tenant, mine.seller, back.ID, w.items[3].listing), // not of this return
		receive(w.Tenant, mine.seller, back.ID, w.items[0].listing, w.items[3].listing))
	if err := w.expire(back.ID); refusal(t, err) != "not allowed" {
		t.Errorf("expired before its time: %v", err)
	}
	if got := get(w.takeBack(t, mine, back.ID, 0))(t); got.Status != fulfillment.ReturnReceived {
		t.Errorf("received: %+v", got)
	}
	expect("not allowed", receive(w.Tenant, mine.seller, back.ID))
	// what came back cannot come back again; the rest can
	expect("not returnable", request(w.Tenant, s.buyer, mine, units{0: 2}))
	w.closes(t, mine)
	expect("not allowed", request(w.Tenant, s.buyer, mine, units{0: 1}))
}

func manyLines(n int) []fulfillment.ReturnLine {
	lines := make([]fulfillment.ReturnLine, n)
	for i := range lines {
		lines[i] = fulfillment.ReturnLine{Listing: int64(i + 1), Quantity: 1}
	}
	return lines
}

// ---- Every limit, when it is full ----

// A suborder has at most orders.MaxReturns returns, expired ones included; with all of them its
// history is the longest that the order's page and the payment's allow for.
func TestASuborderHasSoManyReturnsAndNoMore(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s, parts := w.paid(t, "", map[int]int64{0: orders.MaxReturns + 1})
	p := parts[0]
	spent, expired := w.paid(t, "", map[int]int64{1: 2})
	if err := errors.Join(w.ship(t, p), w.deliver(p), w.ship(t, expired[0])); err != nil {
		t.Fatal(err)
	}
	_, before := w.intent(t, s.Payment)
	for i := range orders.MaxReturns {
		key := newKey(t)
		asked := get(w.sendUnder(t, key, s, p, units{0: 1}))(t)
		// a repeat is answered, also when no other return may follow
		if again := get(w.sendUnder(t, key, s, p, units{0: 1}))(t); again != asked {
			t.Errorf("return %d repeated: %+v, want %+v", i, again, asked)
		}
		get(w.takeBack(t, p, asked.ID))(t)
		back := get(w.sendBack(t, spent, expired[0], units{1: 1}))(t)
		w.late(t, back.ID)
		if err := w.expire(back.ID); err != nil {
			t.Fatal(err)
		}
	}
	_, err := w.sendBack(t, s, p, units{0: 1})
	if got := refusal(t, err); got != "too many returns" {
		t.Errorf("one more was refused %q", got)
	}
	_, err = w.sendBack(t, spent, expired[0], units{1: 1})
	if got := refusal(t, err); got != "too many returns" {
		t.Errorf("one more after expiries was refused %q", got)
	}
	w.settle(t)
	w.check(t)
	// what one suborder adds to the histories at most
	perSuborder := (orders.MaxOrderEvents - 2) / orders.MaxCartLines
	sold := w.books(t).Sales[s.Payment.String()]
	if got := len(strings.Fields(sold.Split[0].Events)); got != perSuborder {
		t.Errorf("%d events of the suborder, MaxOrderEvents allows for %d", got, perSuborder)
	}
	_, after := w.intent(t, s.Payment)
	refundEvents := payments.MaxEvents - 5 // of every suborder an order may have
	if got := len(after) - len(before); got != refundEvents/orders.MaxCartLines {
		t.Errorf("%d events of its refunds, MaxEvents allows for %d", got,
			refundEvents/orders.MaxCartLines)
	}
}

// A run and a sweep with more to do than a page does it all, a page at a time, and ends.
func TestRunsAndSweepsDoMoreThanAPage(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	var due []part
	var sales []sale
	for range 5 {
		s, parts := a.paid(t, "", map[int]int64{0: 1})
		if err := a.ship(t, parts[0]); err != nil {
			t.Fatal(err)
		}
		due, sales = append(due, parts[0]), append(sales, s)
	}
	// three returns past their time
	for i := range 3 {
		back := get(a.sendBack(t, sales[i], due[i], units{0: 1}))(t)
		a.late(t, back.ID)
	}
	swept, err := a.ful.Sweep(ctx, a.control, 1, time.Minute, ignore)
	if err != nil || swept != (app.Swept{Expired: 3}) {
		t.Fatalf("swept %+v, %v", swept, err)
	}
	// one of them is returned whole: released too, though there is nothing of it to release
	a.returned(t, sales[0], due[0], units{0: 1})
	a.settle(t)
	a.closes(t, due...)
	if got := a.payOut(t, 1); got != (app.Run{Released: 5, Opened: 1}) {
		t.Fatalf("a run of pages of one: %+v", got)
	}
	a.send(t)
	a.check(t)

	// more sellers owed than a page, in two marketplaces
	other := tillIn(t, shopIn(t, a.d, nil))
	var poisoned []int64
	for _, w := range []*till{a.till, other} {
		for i := range 3 {
			seller := w.seller(t, fmt.Sprint("owed-", i))
			w.owes(t, seller, 100)
			if w == other {
				poisoned = append(poisoned, seller)
			}
		}
	}
	run, err := a.pay.PayOutAll(ctx, a.control, 1, time.Minute, unexpected(t))
	if err != nil || run != (app.Run{Opened: 6}) {
		t.Fatalf("every run: %+v, %v", run, err)
	}
	// a seller whose payout the database refuses (a hand edit: its next would be numbered past
	// the largest number) is told, as something for a person, and stops neither the sellers
	// before and after it in its marketplace, on its page or the next, nor the other
	// marketplaces; nor does it at the next run, which has nothing else to do
	failAll := func(w *till) {
		t.Helper()
		w.superExec(t, `UPDATE ledger.payouts SET status = 'failed' WHERE tenant_id = $1
			AND status = 'requested'`, w.Tenant)
	}
	failAll(other)
	other.superExec(t, `UPDATE ledger.payouts SET number = $2 WHERE tenant_id = $1
		AND seller_id = $3`, other.Tenant, int64(1<<63-1), poisoned[1])
	other.owes(t, other.seller(t, "clean"), 100)
	for _, c := range []struct {
		page int
		want app.Run
	}{{100, app.Run{Opened: 6}}, {1, app.Run{Opened: 6}}, {10, app.Run{}}} {
		if c.want != (app.Run{}) {
			failAll(a.till)
			failAll(other)
		}
		var found []app.Finding
		run, err = a.pay.PayOutAll(ctx, a.control, c.page, time.Minute,
			func(f app.Finding) { found = append(found, f) })
		if err != nil || run != c.want || len(found) != 1 || found[0].Tenant != other.Tenant ||
			found[0].Seller != poisoned[1] || found[0].Suborder != (platform.PublicID{}) ||
			platform.SQLState(found[0].Err) != "22003" || !found[0].NeedsPerson() {
			t.Fatalf("with a seller refused: %+v, %v, %+v", run, err, found)
		}
	}
	// a run of a marketplace that fails is told, and does not stop the others
	failAll(a.till)
	gone := a.d.Platform(t, platform.RoleApp)
	if err := gone.SQL().Close(); err != nil {
		t.Fatal(err)
	}
	var found []app.Finding
	run, err = app.NewPayments(gone, a.fake, nil, items).PayOutAll(ctx, a.control, 100,
		time.Minute, func(f app.Finding) { found = append(found, f) })
	if err != nil || run != (app.Run{}) || len(found) != 2 || found[0].Tenant != a.Tenant ||
		found[1].Tenant != other.Tenant {
		t.Fatalf("with every run failing: %+v, %v, %+v", run, err, found)
	}
	for _, f := range found {
		if !errors.Is(f.Err, app.ErrNotPaidOut) || !f.NeedsPerson() {
			t.Fatalf("with every run failing: found %+v", f)
		}
	}
	cut, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := a.pay.PayOutAll(cut, a.control, 1, time.Minute,
		ignore); !errors.Is(err, context.Canceled) {
		t.Errorf("cut short: %v", err)
	}
	for _, bad := range []struct {
		page    int
		attempt time.Duration
	}{{0, time.Minute}, {app.MaxPayoutPage + 1, time.Minute}, {1, 0}} {
		if _, err := a.pay.PayOut(ctx, a.Tenant, bad.page, bad.attempt, ignore); err == nil {
			t.Errorf("a run with %+v", bad)
		}
		if _, err := a.pay.PayOutAll(ctx, a.control, bad.page, bad.attempt, ignore); err == nil {
			t.Errorf("runs with %+v", bad)
		}
	}
	a.payOut(t, app.MaxPayoutPage)
}

// A run opens one payout to a seller at most, also of one whose payout ends, with money still
// owed, while the run goes on: here each fails as it is opened.
func TestARunPaysASellerOnce(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	for i := range 3 {
		a.owes(t, a.seller(t, fmt.Sprint("again-", i)), 100)
	}
	a.superExec(t, `ALTER TABLE ledger.payouts ALTER COLUMN status SET DEFAULT 'failed'`)
	for _, page := range []int{1, 2, 3} {
		before := len(a.payoutRows(t))
		if got := a.payOut(t, page); got != (app.Run{Opened: 3}) ||
			len(a.payoutRows(t)) != before+3 {
			t.Fatalf("a run of pages of %d: %+v", page, got)
		}
	}
}

// A page of a payout run reads the postings of its own sellers, not those of the marketplace.
func TestAPageOfAPayoutRunReadsItsSellersOnly(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	a.d.Freeze(t)
	db, sent := a.d.PlatformRecording(t, platform.RoleApp)
	payOut := app.NewPayments(db, a.fake, nil, items)
	get(payOut.PayOut(ctx, a.Tenant, 2, time.Minute, unexpected(t)))(t)
	const sellers = 2000
	a.superExec(t, `WITH p AS (
			INSERT INTO tenants.parties (tenant_id, kind, display_name)
			SELECT $1, 'organization', 'bulk-' || n FROM generate_series(1, $2::int) n
			RETURNING id
		), s AS (
			INSERT INTO sellers.sellers (tenant_id, party_id, slug, status)
			SELECT $1, id, 'bulk-' || id, 'active' FROM p RETURNING id
		), j AS (
			INSERT INTO ledger.journals (tenant_id, reference, kind)
			SELECT $1, 'release:bulk-' || id, 'release' FROM s RETURNING id, reference
		)
		INSERT INTO ledger.postings (tenant_id, journal_id, debit, credit, seller_id,
			amount_minor)
		SELECT $1, j.id, 'seller_pending', 'seller_available', s.id, 100
		FROM s JOIN j ON j.reference = 'release:bulk-' || s.id`, a.Tenant, sellers)
	a.d.Analyze(t)
	explain := a.d.Explainer(t, a.Tenant, testpg.PlanLimit)
	explained := 0
	for _, s := range sent.Take() {
		// the page's sellers (Payees) and their payouts (OpenPayouts)
		if !strings.Contains(s.SQL, "WITH RECURSIVE") &&
			!strings.Contains(s.SQL, "INSERT INTO ledger.payouts") {
			continue
		}
		explained++
		if work := explain(s).Work; work > sellers/10 {
			t.Errorf("%.0f units of work for a page of 2 of %d sellers: %s", work, sellers, s.SQL)
		}
	}
	if explained != 2 {
		t.Fatalf("explained %d statements of one page", explained)
	}
}

// A run makes at most MaxRunPages pages and says so, as something for a person. What it did is
// done: the next run goes on with the releases, but takes the sellers from the first again, so
// that those past its last page are reached only with a larger page.
func TestAPayoutRunStopsAtItsLimit(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	for range 3 {
		_, parts := a.paid(t, "", map[int]int64{0: 1})
		if err := a.ship(t, parts[0]); err != nil {
			t.Fatal(err)
		}
		a.closes(t, parts[0])
	}
	pay := a.through(a.fake)
	run := func(pages, page int, want app.Run, capped bool) {
		t.Helper()
		app.CapRuns(pay, pages)
		got, err := pay.PayOut(ctx, a.Tenant, page, time.Minute, unexpected(t))
		if got != want || errors.Is(err, app.ErrRunCapped) != capped || (err != nil) != capped {
			t.Fatalf("a run of %d pages of %d: %+v, %v; want %+v, capped %v", pages, page, got,
				err, want, capped)
		}
	}
	run(2, 1, app.Run{Released: 2}, true)
	run(3, 1, app.Run{Released: 1, Opened: 1}, false)
	for i := range 3 {
		a.owes(t, a.seller(t, fmt.Sprint("capped-", i)), 100)
	}
	// four sellers ever owed, the first with its payout under way
	run(2, 1, app.Run{Opened: 1}, true)
	run(2, 1, app.Run{}, true) // the last two are not reached again
	run(2, 3, app.Run{Opened: 2}, false)

	// a marketplace with no more work is not listed; one with work, whose run stops, is told of
	var found []app.Finding
	app.CapRuns(pay, 1)
	if run, err := pay.PayOutAll(ctx, a.control, 1, time.Minute,
		unexpected(t)); err != nil || run != (app.Run{}) {
		t.Fatalf("nothing to do: %+v, %v", run, err)
	}
	a.owes(t, a.seller(t, "capped-more"), 100)
	if _, err := pay.PayOutAll(ctx, a.control, 1, time.Minute,
		func(f app.Finding) { found = append(found, f) }); err != nil {
		t.Fatal(err)
	}
	if len(found) != 1 || found[0].Tenant != a.Tenant ||
		!errors.Is(found[0].Err, app.ErrRunCapped) || !errors.Is(found[0].Err, app.ErrNotPaidOut) ||
		!found[0].NeedsPerson() {
		t.Errorf("found %+v", found)
	}
}

// owes posts that the seller has the amount available, as a release would.
func (w *till) owes(t testing.TB, seller, amount int64) {
	t.Helper()
	w.superExec(t, `WITH j AS (
			INSERT INTO ledger.journals (tenant_id, reference, kind)
			VALUES ($1, 'release:fixture-' || $2::bigint, 'release') RETURNING id
		)
		INSERT INTO ledger.postings (tenant_id, journal_id, debit, credit, seller_id,
			amount_minor)
		SELECT $1, j.id, 'seller_pending', 'seller_available', $2, $3 FROM j`, w.Tenant, seller,
		amount)
}

// A balance larger than one payment may be is paid a payout at a time.
func TestAPayoutIsAtMostTheLargestPayment(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	seller := w.seller(t, "rich")
	w.owes(t, seller, orders.MaxDueMinor+5)
	for _, want := range []int64{orders.MaxDueMinor, 5} {
		if got := w.payOut(t, 10); got.Opened != 1 {
			t.Fatalf("opened %+v", got)
		}
		rows := w.payoutRows(t)
		last := rows[len(rows)-1]
		if last.amount != want {
			t.Fatalf("a payout of %d, want %d", last.amount, want)
		}
		get(w.pay.AdvancePayout(ctx, w.Tenant, last.id))(t)
	}
	if got := w.payOut(t, 10); got.Opened != 0 {
		t.Errorf("with nothing owed: %+v", got)
	}
}

// ---- What is left over ----

// A payout no attempt has answered about for Idle is handed back to a new workflow, as a payment
// is, however many pages there are of them, and the worker pays it.
func TestReconciliationHandsBackPayoutsLeftBehind(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	for i := range 3 {
		a.owes(t, a.seller(t, fmt.Sprint("left-", i)), 100)
	}
	a.payOut(t, 10)
	rows := a.payoutRows(t)
	if tally, found := a.pass(t, 0); tally != (app.Tally{}) || found != nil {
		t.Fatalf("attempted lately: %+v %+v", tally, found)
	}
	a.stall(t)
	tally, found := a.drain(t, 0)
	if tally != (app.Tally{HandedBack: 3}) || len(found) != 3 {
		t.Fatalf("a pass: %+v %+v", tally, found)
	}
	for i, f := range found {
		if f.Tenant != a.Tenant || f.Payout != rows[i].id || f.NeedsPerson() ||
			f.PayoutStatus != ledger.PayoutRequested || !strings.HasPrefix(handedBackTo(t, f),
			ledger.PayoutWorkflowID(a.Tenant, f.Payout)+":r") {
			t.Errorf("found %+v", f)
		}
	}
	if n := a.work(t); n != 3 {
		t.Fatalf("%d workflows ran", n)
	}
	for _, r := range a.payoutRows(t) {
		if r.status != ledger.PayoutPaid {
			t.Errorf("payout %+v", r)
		}
	}
	a.stall(t)
	if tally, found := a.pass(t, 0); tally != (app.Tally{}) || found != nil {
		t.Errorf("once paid: %+v %+v", tally, found)
	}
}
