package app_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/fakepay"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// The invariants of payments, which every test of this file and of payments_property_test.go holds
// the system to (till.check):
//
//   - money is never taken for another amount or currency than the buyer was shown;
//   - at most one capture per order, whatever is retried, repeated or reordered;
//   - an unanswered call is neither success nor failure: a payment is captured only when the
//     provider took the money, and given up only when the provider confirms nothing can be taken;
//   - every change is an event, and the payment (and the order) is the replay of its events;
//   - the stock and the coupon of a canceled order are given back exactly once;
//   - money is taken only for units confirmed to the order while their hold lasted, and payment
//     moves no stock: the units of a paid order, backordered ones included, stay promised to it;
//   - the ledger has one journal of each captured payment, whoever learned of the capture and
//     however often, with each seller's part of the order split into what it is owed and the
//     commission; and no journal of any other.

const secret = "a marketplace's notification secret"

// items is the key the work items of the tests are sealed with.
var items = func() payments.ItemKey {
	k, err := payments.NewItemKey(1, []byte("the key of the tests' work items, 32+ bytes"))
	if err != nil {
		panic(err)
	}
	return k
}()

// stocked is the units the shop of a till has of each of its items.
const stocked = 100

// rateOfTill is the commission of a till's marketplace, in basis points: one that rounds.
const rateOfTill = 777

// till is a shop that takes payments through a fake provider.
type till struct {
	*shop
	fake   *fakepay.Provider
	pay    *app.Payments
	items  []item
	coupon int64 // the coupon TENOFF's id
	sales  []sale
	lapsed map[platform.PublicID]bool // payments whose hold ran out before it was confirmed
	// the commission rate of the payments captured at another than rateOfTill
	rates map[platform.PublicID]int64
	last  books // as check last read them
	super *sql.DB
	ful   *app.Fulfillment
	// the units delivered to the shop after it was stocked, by variant
	received map[int64]int64
}

// sale is an order placed in a till, with what the buyer was shown.
type sale struct {
	app.Placed
	buyer     int64
	request   orders.Request
	shown     orders.Money
	coupon    string
	buys      map[int]int64 // units by item index
	zero      bool
	reference string
}

func newTill(t *testing.T) *till { return tillIn(t, newShop(t)) }

func tillIn(t *testing.T, s *shop) *till {
	t.Helper()
	w := &till{shop: s, fake: fakepay.New([]byte(secret)), super: s.d.OpenSuperuser(t),
		lapsed: map[platform.PublicID]bool{}, rates: map[platform.PublicID]int64{},
		received: map[int64]int64{}}
	w.pay, w.ful = w.through(w.fake), app.NewFulfillment(w.db)
	w.items = w.shop.items(t, "tea", stocked, 700, 1300, 1)
	// the first variant listed a second time, used: another line of an order, the same stock
	w.items = append(w.items, w.listed(t, w.items[0].seller, w.items[0], "used", 400))
	// and an item of another seller, so that an order is split between two
	coffee := w.Offers(t, w.Product(t, "coffee", 900))[0]
	w.items = append(w.items, w.offer(t, w.seller(t, "roaster"),
		item{variant: coffee.Variant}, 850, stocked))
	w.superExec(t, `UPDATE ledger.terms SET commission_bps = $2 WHERE tenant_id = $1`, w.Tenant,
		rateOfTill)
	w.promotion(t, get(pricing.Fixed(500))(t), nil, "TENOFF", nil, 100)
	w.coupon = w.ID(t, `SELECT id FROM pricing.coupons WHERE tenant_id = $1 AND code = 'TENOFF'`,
		w.Tenant)
	return w
}

// through is the payments of the till's shop with another provider.
func (w *till) through(p payments.Provider) *app.Payments {
	return app.NewPayments(w.db, p, func(platform.TenantID) []byte { return []byte(secret) },
		items)
}

// sell checks out units of the items (by index) for a new buyer.
func (w *till) sell(t testing.TB, code string, buys map[int]int64) sale {
	t.Helper()
	sold := w.shopper(t, code, buys)
	sold.Placed = get(w.a.Checkout(ctx, w.Tenant, sold.buyer, sold.request))(t)
	w.sales = append(w.sales, sold)
	return sold
}

// shopper is a new buyer about to check out units of the items: the sale, short of its order.
func (w *till) shopper(t testing.TB, code string, buys map[int]int64) sale {
	t.Helper()
	buyer := w.Party(t, fmt.Sprint("buyer ", len(w.sales)))
	var lines []cartLine
	for i, n := range buys {
		lines = append(lines, cartLine{w.items[i], int(n)})
	}
	w.fill(t, buyer, lines...)
	r := w.ask(t, buyer, fmt.Sprint("sale-", len(w.sales)), code)
	return sale{buyer: buyer, request: r, shown: r.Due(), coupon: code, buys: buys,
		zero:      r.Due().Minor() == 0,
		reference: fmt.Sprintf("checkout:%d:sale-%d", buyer, len(w.sales))}
}

func (w *till) intent(t testing.TB, id platform.PublicID) (payments.Intent, []payments.Event) {
	t.Helper()
	var (
		intent  payments.Reading
		history *sqlgen.SliceFuture[payments.Event]
	)
	if err := w.db.Read(ctx, w.Tenant, func(p *sqlgen.Pipeline) error {
		intent = payments.In(p, w.Tenant).Payment(id)
		history = payments.In(p, w.Tenant).History(id)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return get(intent.Get())(t), get(history.Get())(t)
}

// advance takes the payment one step further, which must not fail.
func (w *till) advance(t testing.TB, s sale) payments.Status {
	t.Helper()
	return get(w.pay.Advance(ctx, w.Tenant, s.Payment))(t).Status
}

// maxSteps bounds the attempts that take a payment to its end: one for each state it passes.
const maxSteps = 5

// drive advances the payment until it is final, and returns the states it passed.
func (w *till) drive(t testing.TB, s sale) []payments.Status {
	t.Helper()
	var seen []payments.Status
	for range maxSteps {
		status := w.advance(t, s)
		seen = append(seen, status)
		if status.Final() {
			return seen
		}
	}
	t.Fatalf("payment not final after %v", seen)
	return nil
}

// overdue ends the payment window of the sale (the intent's, not the stock's).
func (w *till) overdue(t testing.TB, s sale) {
	t.Helper()
	w.superExec(t, `UPDATE payments.intents SET expires_at = statement_timestamp()
		WHERE tenant_id = $1 AND public_id = $2`, w.Tenant, s.Payment)
}

// lapse lets the time of the sale's hold pass, whatever has become of it: a hold that is still
// only a hold runs out, one that was confirmed does not.
func (w *till) lapse(t testing.TB, s sale) {
	t.Helper()
	var held bool
	if err := w.super.QueryRow(`WITH aged AS (
			UPDATE inventory.reservations SET created_at = created_at - interval '1 hour',
				expires_at = expires_at - interval '1 hour'
			WHERE tenant_id = $1 AND holder = $2 RETURNING status)
		SELECT EXISTS (SELECT 1 FROM aged WHERE status = 'active')`, w.Tenant,
		s.reference).Scan(&held); err != nil {
		t.Fatal(err)
	}
	if held {
		w.lapsed[s.Payment] = true
	}
}

// sweep gives back the holds that have run out.
func (w *till) sweep(t testing.TB) {
	t.Helper()
	w.write(t, func(p *sqlgen.Pipeline) error {
		inventory.In(p, w.Tenant).ExpireDue(inventory.MaxPage)
		return nil
	})
}

// backorders lets the items be promised ahead of their delivery.
func (w *till) backorders(t testing.TB, limit int64) {
	t.Helper()
	for _, it := range w.items {
		w.write(t, func(p *sqlgen.Pipeline) error {
			_, err := inventory.In(p, w.Tenant).SetBackorderLimit(it.variant, it.seller, limit)
			return err
		})
	}
}

func (w *till) superExec(t testing.TB, query string, args ...any) {
	t.Helper()
	if _, err := w.super.Exec(query, args...); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}

// notify delivers a message, whose delivery must say the payment and the event it names.
func (w *till) notify(t testing.TB, m fakepay.Message) payments.Delivery {
	t.Helper()
	d := get(w.pay.Notify(ctx, w.Tenant, m.Body, m.Signature))(t)
	var sent struct {
		ID      string
		Payment platform.PublicID
	}
	if err := json.Unmarshal(m.Body, &sent); err != nil || d.Event != sent.ID ||
		d.Payment != sent.Payment {
		t.Fatalf("a delivery of %s says event %q of %v (%v)", m.Body, d.Event, d.Payment, err)
	}
	return d
}

// told is what came of a delivery, without what it was about.
func told(d payments.Delivery) payments.Delivery {
	d.Payment, d.Event = platform.PublicID{}, ""
	return d
}

// books is everything the invariants are about, as the database has it: read in one query on the
// control plane, past the modules.
type books struct {
	Sales map[string]struct {
		Status, Currency, Order string
		OrderEvents             string // those of the order as a whole
		Version                 int
		Amount, Total, Refunded int64
		Events                  []payments.Event
		Split                   []suborder // the order's suborders, by id
	}
	Journals map[string]string // by reference: the postings of each
	// on hand, reserved and the sums of their ledger, by variant
	Stock map[int64][4]int64
	// the coupon's count, the sum of its parties' and its redemptions in force
	Coupon    [3]int64
	Workflows map[string]json.RawMessage // by id: what each was told
	Payouts   []payout                   // by id
}

// payout is money being sent, or sent, to a seller.
type payout struct {
	ID                     platform.PublicID
	Seller, Number, Amount int64
	Status                 string
}

// suborder is the part of an order that one seller ships, with all that became of it.
type suborder struct {
	Suborder, Seller, Total int64
	Name                    platform.PublicID
	Shipment                string   // its status; "" when none was opened
	Events                  string   // the order's events about it
	Holds                   []string // statuses of its reservations
	Refunds                 []struct {
		ID                platform.PublicID
		Status, Reference string
		Amount            int64
	}
	Lines    []soldLine
	Returns  []returned // by id: the order they were asked for in
	Released bool
	Closed   bool // its return window has ended
}

// soldLine is a line of an order.
type soldLine struct{ Listing, Variant, Quantity, Total int64 }

// returned is a return as the database has it.
type returned struct {
	ID     platform.PublicID
	Status string
	Lines  []returnedLine
}

type returnedLine struct {
	Listing, Quantity int64
	Restock           *bool
}

func (w *till) books(t testing.TB) (b books) {
	t.Helper()
	var doc []byte
	if err := w.super.QueryRow(`SELECT json_build_object(
		'workflows', (SELECT json_object_agg(w.workflow_uuid, n.inputs::json)
			FROM dbos.workflow_status w JOIN dbos.workflow_input n USING (workflow_uuid)
			WHERE w.queue_name = 'payments' AND (
				starts_with(w.workflow_uuid, 'pay:' || $1::bigint || ':')
					AND w.name = $3
				OR starts_with(w.workflow_uuid, 'refund:' || $1::bigint || ':')
					AND w.name = $4
				OR starts_with(w.workflow_uuid, 'payout:' || $1::bigint || ':')
					AND w.name = $5)),
		'payouts', (SELECT json_agg(json_build_object('id', p.public_id, 'seller', p.seller_id,
				'number', p.number, 'amount', p.amount_minor, 'status', p.status) ORDER BY p.id)
			FROM ledger.payouts p WHERE p.tenant_id = $1),
		'journals', (SELECT json_object_agg(j.reference, (
				SELECT string_agg(concat_ws(' ', p.suborder_id, p.debit, p.credit, p.seller_id,
					p.amount_minor), ', ' ORDER BY p.suborder_id, p.debit, p.credit)
				FROM ledger.postings p
				WHERE p.tenant_id = j.tenant_id AND p.journal_id = j.id))
			FROM ledger.journals j WHERE j.tenant_id = $1),
		'sales', (SELECT json_object_agg(i.public_id, json_build_object(
				'split', (SELECT json_agg(json_build_object('suborder', s.id,
						'name', s.public_id, 'seller', s.seller_id, 'total', s.total_minor,
						'shipment', (SELECT h.status FROM fulfillment.shipments h
							WHERE h.tenant_id = s.tenant_id AND h.suborder_id = s.id),
						'events', (SELECT string_agg(e.kind, ' ' ORDER BY e.sequence)
							FROM orders.order_events e
							WHERE e.tenant_id = s.tenant_id AND e.suborder_id = s.id),
						'holds', (SELECT json_agg(r.status) FROM inventory.reservations r
							JOIN inventory.stock_items k
								ON k.tenant_id = r.tenant_id AND k.id = r.stock_item_id
							WHERE r.tenant_id = i.tenant_id AND r.holder = i.checkout_reference
								AND k.seller_id = s.seller_id),
						'refunds', (SELECT json_agg(json_build_object('id', r.public_id,
								'status', r.status, 'reference', r.reference,
								'amount', r.amount_minor)
								ORDER BY r.id)
							FROM payments.refunds r WHERE r.tenant_id = s.tenant_id
								AND r.suborder_id = s.id),
						'released', (SELECT h.released_at IS NOT NULL FROM fulfillment.shipments h
							WHERE h.tenant_id = s.tenant_id AND h.suborder_id = s.id),
						'closed', (SELECT h.return_by <= statement_timestamp()
							FROM fulfillment.shipments h
							WHERE h.tenant_id = s.tenant_id AND h.suborder_id = s.id),
						'lines', (SELECT json_agg(json_build_object('listing', l.listing_id,
								'variant', l.variant_id, 'quantity', l.quantity,
								'total', l.total_minor) ORDER BY l.listing_id)
							FROM orders.order_lines l
							WHERE l.tenant_id = s.tenant_id AND l.order_id = s.order_id
								AND l.suborder_id = s.id),
						'returns', (SELECT json_agg(json_build_object('id', r.public_id,
								'status', r.status, 'lines', (SELECT json_agg(json_build_object(
										'listing', e.listing_id, 'quantity', e.quantity,
										'restock', e.restock) ORDER BY e.listing_id)
									FROM fulfillment.return_lines e
									WHERE e.tenant_id = r.tenant_id AND e.return_id = r.id))
								ORDER BY r.id)
							FROM fulfillment.returns r WHERE r.tenant_id = s.tenant_id
								AND r.suborder_id = s.id)) ORDER BY s.id)
					FROM orders.suborders s
					WHERE s.tenant_id = o.tenant_id AND s.order_id = o.id),
				'status', i.status, 'version', i.version, 'amount', i.amount_minor,
				'refunded', i.refunded_minor,
				'currency', i.currency, 'total', o.total_minor, 'order', o.status,
				'orderEvents', (SELECT string_agg(e.kind, ' ' ORDER BY e.sequence)
					FROM orders.order_events e
					WHERE e.tenant_id = o.tenant_id AND e.order_id = o.id
						AND e.suborder_id IS NULL),
				'events', (SELECT json_agg(json_build_object('sequence', e.sequence,
						'kind', e.kind, 'amountMinor', e.amount_minor) ORDER BY e.sequence)
					FROM payments.events e
					WHERE e.tenant_id = i.tenant_id AND e.intent_id = i.id)))
			FROM payments.intents i JOIN orders.orders o
				ON o.tenant_id = i.tenant_id AND o.id = i.order_id
			WHERE i.tenant_id = $1),
		'stock', (SELECT json_object_agg(s.variant_id, (
				SELECT json_build_array(s.on_hand, s.reserved, sum(m.on_hand_delta),
					sum(m.reserved_delta))
				FROM inventory.stock_movements m
				WHERE m.tenant_id = s.tenant_id AND m.stock_item_id = s.id))
			FROM inventory.stock_items s WHERE s.tenant_id = $1),
		'coupon', (SELECT json_build_array(c.redeemed_count,
				(SELECT COALESCE(sum(p.redeemed_count), 0) FROM pricing.coupon_parties p
					WHERE p.tenant_id = c.tenant_id AND p.coupon_id = c.id),
				(SELECT count(*) FROM pricing.redemptions r WHERE r.tenant_id = c.tenant_id
					AND r.coupon_id = c.id AND r.returned_at IS NULL))
			FROM pricing.coupons c WHERE c.tenant_id = $1 AND c.id = $2))`,
		w.Tenant, w.coupon, payments.WorkflowName, payments.RefundWorkflowName,
		ledger.PayoutWorkflowName).Scan(&doc); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(doc, &b); err != nil {
		t.Fatalf("%s: %v", doc, err)
	}
	return b
}

// canonical is the JSON text of doc with the members of every object in order.
func canonical(t testing.TB, doc []byte) string {
	t.Helper()
	var v any
	if err := json.Unmarshal(doc, &v); err != nil {
		t.Fatalf("%s: %v", doc, err)
	}
	return string(get(json.Marshal(v))(t))
}

// told checks that the workflow named was enqueued with these arguments, and nothing else.
func (b books) told(t testing.TB, workflow, args string) {
	t.Helper()
	want := `{"namedArgs":{},"positionalArgs":[` + args + `]}`
	got, ok := b.Workflows[workflow]
	if !ok || canonical(t, got) != want {
		t.Fatalf("workflow %s was told %s, want %s", workflow, got, want)
	}
}

// fulfilled is what the state of a suborder's shipment means for it: the status of its
// reservations, whether its units have left the shelf, and the order's events about it that are not
// of its returns and refunds.
var fulfilled = map[string]struct {
	hold, events string
	shipped      bool
}{
	"awaiting":  {hold: "confirmed"},
	"shipped":   {hold: "committed", events: "shipped", shipped: true},
	"delivered": {hold: "committed", events: "shipped delivered", shipped: true},
	"canceled":  {hold: "released", events: "suborder_canceled"},
}

// money is what the books of a till should hold, gathered suborder by suborder.
type money struct {
	journals  map[string]string // what the ledger should hold, refunds of returns aside
	workflows int
	available map[int64]int64 // released to a seller, less what was paid out
	clearing  int64           // captured, less what was returned and paid out
}

// refundsOf checks the returns, refunds, release and order events of a suborder of a captured (or
// not) sale against an independent model of them, and adds what they put in the books. rate is the
// commission the sale was captured at. It returns what is refunded or to be, what was returned and
// the units put back on the shelf, by variant.
func (w *till) refundsOf(t testing.TB, b books, i int, s sale, part suborder, rate int64,
	m *money) (owed, back int64, restocked map[int64]int64) {
	t.Helper()
	of := fulfilled[part.Shipment]
	restocked = map[int64]int64{}
	// What each refund must be, by its cause: all of a canceled suborder, and of each received
	// return the money of its units, a line's units being worth floor(total*n/quantity) for the
	// first n returned.
	want := map[string]int64{}
	if part.Shipment == "canceled" && part.Total > 0 {
		want["cancel:"+part.Name.String()] = part.Total
	}
	var sum int64
	sold := map[int64]soldLine{}
	for _, l := range part.Lines {
		sold[l.Listing] = l
		sum += l.Total
	}
	if sum != part.Total {
		t.Fatalf("sale %d: lines of %d in a suborder of %d", i, sum, part.Total)
	}
	// units received and asked for, by listing
	taken, claimed := map[int64]int64{}, map[int64]int64{}
	open := 0
	for _, r := range part.Returns {
		if !of.shipped {
			t.Fatalf("sale %d: a return of a shipment %q", i, part.Shipment)
		}
		var value int64
		for _, e := range r.Lines {
			l := sold[e.Listing]
			if r.Status != "expired" {
				claimed[e.Listing] += e.Quantity
				if claimed[e.Listing] > l.Quantity {
					t.Fatalf("sale %d: %d of %d units of listing %d are returned", i,
						claimed[e.Listing], l.Quantity, e.Listing)
				}
			}
			if (e.Restock != nil) != (r.Status == "received") {
				t.Fatalf("sale %d: a %s return says %v of restocking", i, r.Status, e.Restock)
			}
			if r.Status != "received" {
				continue
			}
			before := taken[e.Listing]
			taken[e.Listing] += e.Quantity
			value += l.Total*taken[e.Listing]/l.Quantity - l.Total*before/l.Quantity
			if *e.Restock {
				restocked[l.Variant] += e.Quantity
			}
		}
		if r.Status == "requested" {
			open++
		}
		if r.Status == "received" && value > 0 {
			want["return:"+r.ID.String()] = value
		}
	}
	if open > 1 || len(part.Returns) > orders.MaxReturns {
		t.Fatalf("sale %d: %d returns, %d of them open", i, len(part.Returns), open)
	}
	// every unit of a line back is the line's total, exactly
	var worth, returnable int64
	for listing, l := range sold {
		if taken[listing] == l.Quantity {
			worth += l.Total
		}
		returnable += l.Total * taken[listing] / l.Quantity
	}
	var asked int64
	for _, amount := range want {
		asked += amount
	}
	if part.Shipment != "canceled" && (asked != returnable || asked < worth || asked > part.Total) {
		t.Fatalf("sale %d: returns of %d, their units are worth %d of %d", i, asked, returnable,
			part.Total)
	}
	if len(part.Refunds) != len(want) {
		t.Fatalf("sale %d: a shipment %q with returns %+v has refunds %+v, want %v", i,
			part.Shipment, part.Returns, part.Refunds, want)
	}
	commission := part.Total * rate / 10000
	returned := w.fake.Refunds(s.Payment)
	var held bool // some refund keeps the money from the seller
	var commissionBack, sellerBack int64
	for _, r := range part.Refunds {
		m.workflows++
		b.told(t, payments.RefundWorkflowID(w.Tenant, r.ID),
			fmt.Sprintf(`{"refund":"%v","tenant":%d,"v":1}`, r.ID, w.Tenant))
		if amount, ok := want[r.Reference]; !ok || r.Amount != amount {
			t.Fatalf("sale %d: a refund %+v, want %v", i, r, want)
		}
		// The provider returns money once, and only for a refund asked of it.
		got, done := returned["refund:"+r.ID.String()]
		if done && (got.Minor() != r.Amount || r.Status == "declined") ||
			!done && r.Status == "refunded" {
			t.Fatalf("sale %d: a refund %+v, the provider returned %v (%v)", i, r, got, done)
		}
		if r.Status != "declined" {
			owed += r.Amount
		}
		held = held || r.Status != "refunded"
		if r.Status != "refunded" {
			continue
		}
		back += r.Amount
		// Its journal reverses so much of the capture's postings; how a commission's minor units
		// fall on the refunds of a suborder depends on their order, their sums do not.
		ref := "refund:" + r.ID.String()
		var posted int64
		for _, line := range strings.Split(b.Journals[ref], ", ") {
			f := strings.Fields(line)
			amount := get(strconv.ParseInt(f[len(f)-1], 10, 64))(t)
			posted += amount
			switch {
			case amount <= 0:
				t.Fatalf("sale %d: %s posts %q", i, ref, line)
			case line == fmt.Sprintf("%d commission clearing %d", part.Suborder, amount):
				commissionBack += amount
			case line == fmt.Sprintf("%d seller_pending clearing %d %d", part.Suborder,
				part.Seller, amount):
				sellerBack += amount
			default:
				t.Fatalf("sale %d: %s posts %q", i, ref, line)
			}
		}
		if posted != r.Amount {
			t.Fatalf("sale %d: %s posts %d of a refund of %d", i, ref, posted, r.Amount)
		}
		delete(b.Journals, ref)
	}
	var bears int64 // the commission of what was returned: exactly the commission once all of it is
	if part.Total > 0 {
		bears = commission * back / part.Total
	}
	if commissionBack != bears || sellerBack != back-bears {
		t.Fatalf("sale %d: %d returned of %d at %d bps reversed commission %d and seller %d, "+
			"want %d and %d", i, back, part.Total, rate, commissionBack, sellerBack, bears,
			back-bears)
	}
	m.clearing -= back

	// The seller's money is released once, of a shipped suborder past its window with nothing of
	// it left to decide, and is what is left pending then, so that nothing of it is refunded after.
	pending := part.Total - commission - sellerBack
	if part.Released {
		if !of.shipped || !part.Closed || open != 0 || held {
			t.Fatalf("sale %d: released a shipment %q (window ended %v, %d returns open, "+
				"refunds %+v)", i, part.Shipment, part.Closed, open, part.Refunds)
		}
		if pending > 0 {
			m.journals["release:"+part.Name.String()] = fmt.Sprintf(
				"%d seller_pending seller_available %d %d", part.Suborder, part.Seller, pending)
			m.available[part.Seller] += pending
		}
	}

	events, requests, refunds := strings.Fields(part.Events), 0, 0
	events = slices.DeleteFunc(events, func(e string) bool {
		switch e {
		case "return_requested":
			requests++
		case "refunded":
			refunds++
		default:
			return false
		}
		return true
	})
	done := 0
	for _, r := range part.Refunds {
		if r.Status == "refunded" {
			done++
		}
	}
	if strings.Join(events, " ") != of.events || requests != len(part.Returns) || refunds != done {
		t.Fatalf("sale %d: a shipment %q with %d returns and %d refunds done has events %q", i,
			part.Shipment, len(part.Returns), done, part.Events)
	}
	return owed, back, restocked
}

// check holds every sale of the till to the invariants of payments, fulfillment, returns and the
// money owed to sellers.
func (w *till) check(t testing.TB) {
	t.Helper()
	b := w.books(t)
	w.last = b
	b.Journals = maps.Clone(b.Journals) // consumed below
	if len(b.Sales) != len(w.sales) {
		t.Fatalf("%d payments for %d orders", len(b.Sales), len(w.sales))
	}
	promised, gone := map[int64]int64{}, map[int64]int64{} // units by variant
	var redeemed int64
	m := &money{journals: map[string]string{}, available: map[int64]int64{},
		workflows: len(w.sales)} // one per order, and one for every refund and payout
	for i, s := range w.sales {
		// Every order has one workflow, which was told whose payment and which.
		b.told(t, payments.WorkflowID(w.Tenant, s.Payment),
			fmt.Sprintf(`{"payment":"%v","tenant":%d,"v":1}`, s.Payment, w.Tenant))
		in, ok := b.Sales[s.Payment.String()]
		status := payments.Status(in.Status)
		state, refunded, err := payments.Replay(in.Events)
		if !ok || err != nil || state != status || len(in.Events) != in.Version ||
			refunded != in.Refunded {
			t.Fatalf("sale %d: the intent is %s at version %d with %d refunded, its history %+v "+
				"replays to %s and %d (%v)", i, status, in.Version, in.Refunded, in.Events, state,
				refunded, err)
		}
		for _, e := range in.Events {
			if !strings.HasPrefix(e.Kind, "refund") && e.AmountMinor != s.shown.Minor() {
				t.Fatalf("sale %d: an event of %d, the buyer saw %v", i, e.AmountMinor, s.shown)
			}
		}
		if in.Amount != s.shown.Minor() || in.Currency != s.shown.Currency() ||
			in.Total != s.shown.Minor() {
			t.Fatalf("sale %d: a payment of %d %s and an order of %d, the buyer saw %v", i,
				in.Amount, in.Currency, in.Total, s.shown)
		}

		took, at := w.fake.Captures(s.Payment), w.fake.State(s.Payment)
		switch {
		case len(took) > 1 || len(took) == 1 && took[0] != s.shown:
			t.Fatalf("sale %d: the provider took %v, the buyer saw %v", i, took, s.shown)
		case len(took) == 1 && status != payments.Capturing && status != payments.Captured:
			t.Fatalf("sale %d: money taken and the payment is %s", i, status)
		case status == payments.Captured && len(took) != 1 && !s.zero:
			t.Fatalf("sale %d: captured, and the provider took nothing (%s)", i, at)
		case status.Unpaid() && !s.zero && at != payments.StateVoided &&
			at != payments.StateDeclined:
			t.Fatalf("sale %d: given up as %s while the provider has it %s", i, status, at)
		case s.zero && at != payments.StateNone:
			t.Fatalf("sale %d: the provider was asked about nothing to pay", i)
		}

		order := "placed"
		switch {
		case status == payments.Captured:
			order = "paid"
		case status.Unpaid():
			order = "canceled"
		}
		events := "placed"
		if order != "placed" {
			events += " " + order
		}
		if in.Order != order || in.OrderEvents != events {
			t.Fatalf("sale %d: the payment is %s, the order %s with events %q", i, status,
				in.Order, in.OrderEvents)
		}

		rate, other := w.rates[s.Payment]
		if !other {
			rate = rateOfTill
		}
		var split, back, owed int64 // what the suborders cost, what was returned and is to be
		var postings []string
		returned := w.fake.Refunds(s.Payment)
		for _, part := range in.Split {
			split += part.Total
			// One reservation per variant bought of the seller, all in the same state.
			bought := map[int64]int64{}
			for item, n := range s.buys {
				if w.items[item].seller == part.Seller {
					bought[w.items[item].variant] += n
				}
			}
			var may []string
			of := fulfilled[part.Shipment]
			switch {
			case status == payments.Captured:
				if of.hold == "" {
					t.Fatalf("sale %d: captured, a suborder's shipment is %q", i, part.Shipment)
				}
				may = []string{of.hold}
			case part.Shipment != "":
				t.Fatalf("sale %d: a shipment %s of a payment %s", i, part.Shipment, status)
			case status == payments.Capturing:
				may = []string{"confirmed"}
			case status.Unpaid():
				may = []string{"released", "expired"}
			case w.lapsed[s.Payment]:
				may = []string{"active", "expired"}
			default:
				may = []string{"active"}
			}
			if (status == payments.Capturing || status == payments.Captured) &&
				w.lapsed[s.Payment] {
				t.Fatalf("sale %d: %s on a hold that had run out", i, status)
			}
			if len(part.Holds) != len(bought) ||
				len(slices.Compact(slices.Clone(part.Holds))) != 1 ||
				!slices.Contains(may, part.Holds[0]) {
				t.Fatalf("sale %d: the payment is %s, a shipment %q and its reservations %v, "+
					"want %v", i, status, part.Shipment, part.Holds, may)
			}
			for variant, n := range bought {
				switch {
				case of.shipped:
					gone[variant] += n
				case part.Holds[0] == "active" || part.Holds[0] == "confirmed":
					promised[variant] += n
				}
			}

			toBe, done, restocked := w.refundsOf(t, b, i, s, part, rate, m)
			owed, back = owed+toBe, back+done
			for variant, n := range restocked {
				gone[variant] -= n
			}
			for _, r := range part.Refunds {
				delete(returned, "refund:"+r.ID.String())
			}
			commission := part.Total * rate / 10000
			if commission > 0 {
				postings = append(postings, fmt.Sprintf("%d clearing commission %d",
					part.Suborder, commission))
			}
			if part.Total > commission {
				postings = append(postings, fmt.Sprintf("%d clearing seller_pending %d %d",
					part.Suborder, part.Seller, part.Total-commission))
			}
		}
		if len(returned) != 0 {
			t.Fatalf("sale %d: the provider returned money nothing asked for: %v", i, returned)
		}
		if split != s.shown.Minor() {
			t.Fatalf("sale %d: suborders of %d in all, the buyer saw %v", i, split, s.shown)
		}
		if owed != in.Refunded || back > in.Amount || owed > in.Amount {
			t.Fatalf("sale %d: %d of %d refunded or to be, %d returned, the intent holds %d", i,
				owed, in.Amount, back, in.Refunded)
		}
		if s.coupon != "" && !status.Unpaid() {
			redeemed++
		}
		if status == payments.Captured && split > 0 { // a free order moves no money
			m.journals["capture:"+s.Payment.String()] = strings.Join(postings, ", ")
			m.clearing += split
		}
	}
	w.checkPayouts(t, b, m)
	// A workflow reconciliation handed something back to was told what the first one was.
	for id, told := range b.Workflows {
		if first := handedBackID.FindStringSubmatch(id); first != nil {
			if was, ok := b.Workflows[first[1]]; !ok || canonical(t, was) != canonical(t, told) {
				t.Fatalf("workflow %s was told %s, the first one %s", id, told, was)
			}
			m.workflows++
		}
	}
	if len(b.Workflows) != m.workflows {
		t.Fatalf("%d workflows, want %d", len(b.Workflows), m.workflows)
	}
	if !maps.Equal(b.Journals, m.journals) {
		t.Fatalf("the ledger holds\n%v\nwant\n%v", b.Journals, m.journals)
	}
	if got := w.clearing(t); got != m.clearing {
		t.Fatalf("%d held at the provider, want %d", got, m.clearing)
	}
	// Exact sums: a unit or a redemption given back twice, or not at all, shows.
	for i, it := range w.items {
		onHand := stocked + w.received[it.variant] - gone[it.variant]
		want := [4]int64{onHand, promised[it.variant], onHand, promised[it.variant]}
		if got := b.Stock[it.variant]; got != want {
			t.Fatalf("item %d: on hand, reserved and their ledger sums %v, want %v", i, got, want)
		}
	}
	if want := [3]int64{redeemed, redeemed, redeemed}; b.Coupon != want {
		t.Fatalf("the coupon counts %v redemptions, %d sales hold one", b.Coupon, redeemed)
	}
}

// checkPayouts holds the payouts to what was released: a seller is paid, or being paid, no more
// than that, one payout at a time, each at most once by the provider.
func (w *till) checkPayouts(t testing.TB, b books, m *money) {
	t.Helper()
	sent := map[int64]map[string]orders.Money{} // what the provider sent each seller, by key
	for _, it := range w.items {
		sent[it.seller] = w.fake.Payouts(payments.Payee{Tenant: w.Tenant, Seller: it.seller})
	}
	number, flying := map[int64]int64{}, map[int64]int64{}
	for _, p := range b.Payouts {
		m.workflows++
		b.told(t, ledger.PayoutWorkflowID(w.Tenant, p.ID),
			fmt.Sprintf(`{"payout":"%v","tenant":%d,"v":1}`, p.ID, w.Tenant))
		if number[p.Seller]++; p.Number != number[p.Seller] {
			t.Fatalf("payout %+v: want number %d", p, number[p.Seller])
		}
		if flying[p.Seller] != 0 {
			t.Fatalf("payout %+v: opened with one under way", p)
		}
		got, done := sent[p.Seller]["payout:"+p.ID.String()]
		delete(sent[p.Seller], "payout:"+p.ID.String())
		if done && (got.Minor() != p.Amount || p.Status == "failed") ||
			!done && p.Status == "paid" {
			t.Fatalf("payout %+v: the provider sent %v (%v)", p, got, done)
		}
		switch p.Status {
		case "paid":
			m.journals["payout:"+p.ID.String()] = fmt.Sprintf("seller_available clearing %d %d",
				p.Seller, p.Amount)
			m.available[p.Seller] -= p.Amount
			m.clearing -= p.Amount
		case "requested":
			flying[p.Seller] = p.Amount
		}
	}
	for seller, rest := range sent {
		if len(rest) != 0 {
			t.Fatalf("seller %d was sent money nothing asked for: %v", seller, rest)
		}
	}
	for _, it := range w.items {
		available := m.available[it.seller]
		if available < flying[it.seller] || available < 0 {
			t.Fatalf("seller %d: %d available and %d being paid", it.seller, available,
				flying[it.seller])
		}
	}
}

// ---- The ways a payment ends ----

func TestPaymentIsCapturedForWhatTheBuyerSaw(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s := w.sell(t, "TENOFF", map[int]int64{0: 2, 1: 1}) // 2*700 + 1300 - 500
	if s.shown != eur(t, 2200) {
		t.Fatalf("shown %v", s.shown)
	}
	w.check(t)
	for _, want := range []payments.Status{payments.Authorized, payments.Capturing,
		payments.Captured} {
		if got := w.advance(t, s); got != want {
			t.Fatalf("advanced to %s, want %s", got, want)
		}
		w.check(t)
	}
	if got := w.fake.Captures(s.Payment); !slices.Equal(got, []orders.Money{eur(t, 2200)}) {
		t.Errorf("taken %v", got)
	}
	if w.advance(t, s) != payments.Captured {
		t.Error("a final payment moved")
	}
	// The provider's notifications of what the worker already recorded, and their redeliveries,
	// change nothing.
	for _, m := range w.fake.Mail() {
		if d := w.notify(t, m); told(d) != (payments.Delivery{Outcome: payments.Ignored}) {
			t.Errorf("late notification: %+v", d)
		}
		if d := w.notify(t, m); told(d) != (payments.Delivery{Outcome: payments.Ignored,
			Duplicate: true}) {
			t.Errorf("redelivery: %+v", d)
		}
	}
	w.check(t)
	// A capture learned from the provider's notification is recorded, its journal included: of an
	// order split between two sellers.
	heard := w.sell(t, "TENOFF", map[int]int64{0: 1, 4: 2})
	w.advance(t, heard)
	w.advance(t, heard)
	w.met(fakepay.Capture, fakepay.Lost)
	if _, err := w.pay.Advance(ctx, w.Tenant, heard.Payment); !errors.Is(err, fakepay.ErrNoAnswer) {
		t.Fatal(err)
	}
	w.check(t)
	mail := w.fake.Mail()
	if d := w.notify(t, mail[len(mail)-1]); told(d) != (payments.Delivery{
		Outcome: payments.Applied}) {
		t.Fatalf("delivery %+v", d)
	}
	w.check(t)
	w.fake.Script(nil)
	// The checkout's retry answers the same order and payment, and opens no second one.
	again := get(w.a.Checkout(ctx, w.Tenant, s.buyer, s.request))(t)
	if !again.Replayed || again.Payment != s.Payment || again.Order.Status != "paid" {
		t.Errorf("retried: %+v", again)
	}
	w.check(t)
}

// Every way of ending without money cancels the order and gives back the coupon and the stock.
func TestPaymentsThatEndWithoutMoney(t *testing.T) {
	t.Parallel()
	fault := func(op fakepay.Op, f fakepay.Fault) func(*till, testing.TB, sale) {
		return func(w *till, _ testing.TB, _ sale) {
			w.fake.Script(func(o fakepay.Op, _ platform.PublicID) fakepay.Fault {
				if o == op {
					return f
				}
				return fakepay.OK
			})
		}
	}
	for name, tc := range map[string]struct {
		prepare func(w *till, t testing.TB, s sale)
		want    []payments.Status
	}{
		"declined": {fault(fakepay.Authorize, fakepay.Decline),
			[]payments.Status{payments.Declined}},
		"never asked for in time": {func(w *till, t testing.TB, s sale) { w.overdue(t, s) },
			[]payments.Status{payments.Expired}},
		"pending past the window": {func(w *till, t testing.TB, s sale) {
			fault(fakepay.Authorize, fakepay.Pend)(w, t, s)
			if got := w.advance(t, s); got != payments.AuthorizationPending {
				t.Fatalf("pending: %s", got)
			}
			if got := w.advance(t, s); got != payments.AuthorizationPending {
				t.Fatalf("still pending: %s", got)
			}
			w.check(t)
			w.overdue(t, s)
		}, []payments.Status{payments.Expired}},
		"the stock's hold ran out": {func(w *till, t testing.TB, s sale) {
			w.advance(t, s)
			w.lapse(t, s)
		}, []payments.Status{payments.Voided}},
		"the stock's hold ran out and was swept": {func(w *till, t testing.TB, s sale) {
			w.advance(t, s)
			w.lapse(t, s)
			w.sweep(t)
		}, []payments.Status{payments.Voided}},
		"capture refused": {fault(fakepay.Capture, fakepay.Decline),
			[]payments.Status{payments.Authorized, payments.Capturing, payments.Failed}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := newTill(t)
			kept := w.sell(t, "TENOFF", map[int]int64{0: 1})
			s := w.sell(t, "TENOFF", map[int]int64{0: 3, 1: 2})
			tc.prepare(w, t, s)
			if got := w.drive(t, s); !slices.Equal(got, tc.want) {
				t.Errorf("passed %v, want %v", got, tc.want)
			}
			w.check(t)
			// the other order is not touched
			if in, _ := w.intent(t, kept.Payment); in.Status != payments.RequiresAuthorization {
				t.Errorf("the other payment is %s", in.Status)
			}
			// nothing the provider said late changes it
			w.fake.Script(nil)
			for _, m := range w.fake.Mail() {
				w.notify(t, m)
			}
			w.drive(t, s)
			w.check(t)
		})
	}
}

// An order accepted as a backorder is paid like any other: its units, those not delivered yet
// included, are confirmed to it before the capture and stay promised to it.
func TestABackorderIsPaidForAndStaysPromised(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	w.backorders(t, 5)
	s := w.sell(t, "TENOFF", map[int]int64{0: stocked + 5})
	if got := w.drive(t, s); !slices.Equal(got, []payments.Status{payments.Authorized,
		payments.Capturing, payments.Captured}) {
		t.Errorf("passed %v", got)
	}
	w.check(t)
}

// A marketplace without terms takes no capture: neither a worker's record nor a notification's
// changes anything, and nothing of the notification is kept, so that once the terms are there its
// redelivery records and posts the capture.
func TestACaptureWaitsForTheMarketplacesTerms(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s := w.sell(t, "TENOFF", map[int]int64{0: 1, 4: 1})
	w.advance(t, s)
	w.advance(t, s)
	w.superExec(t, `DELETE FROM ledger.terms WHERE tenant_id = $1`, w.Tenant)
	refused := func(err error) {
		t.Helper()
		if !strings.HasPrefix(platform.AssertionLabel(err), "ledger:") {
			t.Fatalf("%v, want the ledger to refuse", err)
		}
		if in, _ := w.intent(t, s.Payment); in.Status != payments.Capturing {
			t.Fatalf("the payment is %s", in.Status)
		}
		w.check(t)
	}
	_, err := w.pay.Advance(ctx, w.Tenant, s.Payment)
	refused(err)
	mail := w.fake.Mail()
	m := mail[len(mail)-1]
	for range 2 {
		_, err = w.pay.Notify(ctx, w.Tenant, m.Body, m.Signature)
		refused(err)
		if n := w.count(t, `SELECT count(*) FROM payments.inbox WHERE tenant_id = $1`,
			w.Tenant); n != 0 {
			t.Fatalf("%d notifications kept", n)
		}
	}
	w.superExec(t, `INSERT INTO ledger.terms (tenant_id, commission_bps) VALUES ($1, $2)`,
		w.Tenant, rateOfTill)
	if d := w.notify(t, m); told(d) != (payments.Delivery{Outcome: payments.Applied}) {
		t.Errorf("redelivery: %+v", d)
	}
	if in, _ := w.intent(t, s.Payment); in.Status != payments.Captured {
		t.Fatalf("the payment is %s", in.Status)
	}
	if n := w.messages(t, s.Payment); n != 1 {
		t.Errorf("%d messages to the workflow", n)
	}
	w.check(t)
}

// Once confirmed, the units of an order do not run out with the hold's time: the payment goes on,
// or gives them back itself.
func TestConfirmedUnitsDoNotExpire(t *testing.T) {
	t.Parallel()
	for _, refused := range []bool{false, true} {
		t.Run(fmt.Sprint("capture refused=", refused), func(t *testing.T) {
			t.Parallel()
			w := newTill(t)
			w.backorders(t, 5)
			s := w.sell(t, "", map[int]int64{0: stocked + 1, 1: 2, 3: 1})
			w.advance(t, s)
			if got := w.advance(t, s); got != payments.Capturing {
				t.Fatalf("advanced to %s", got)
			}
			w.lapse(t, s)
			w.sweep(t)
			w.check(t)
			want := payments.Captured
			if refused {
				want = payments.Failed
				w.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault {
					return fakepay.Decline
				})
			}
			if got := w.advance(t, s); got != want {
				t.Errorf("ended %s, want %s", got, want)
			}
			w.check(t)
		})
	}
}

// A pending authorization the buyer completes is learned from the notification or, if that is lost,
// by asking.
func TestPendingAuthorizationIsResolved(t *testing.T) {
	t.Parallel()
	for _, notified := range []bool{true, false} {
		for _, approved := range []bool{true, false} {
			t.Run(fmt.Sprintf("notified=%v/approved=%v", notified, approved), func(t *testing.T) {
				t.Parallel()
				w := newTill(t)
				s := w.sell(t, "TENOFF", map[int]int64{1: 2})
				w.fake.Script(func(op fakepay.Op, _ platform.PublicID) fakepay.Fault {
					return fakepay.Pend
				})
				w.advance(t, s)
				w.fake.Script(nil)
				w.fake.Resolve(s.Payment, approved)
				want := payments.Declined
				if approved {
					want = payments.Authorized
				}
				if notified {
					mail := w.fake.Mail()
					d := w.notify(t, mail[len(mail)-1])
					if told(d) != (payments.Delivery{Outcome: payments.Applied}) {
						t.Fatalf("delivery %+v", d)
					}
					w.check(t)
				} else if got := w.advance(t, s); got != want {
					t.Fatalf("asked: %s, want %s", got, want)
				}
				if in, _ := w.intent(t, s.Payment); in.Status != want {
					t.Fatalf("payment %s, want %s", in.Status, want)
				}
				w.check(t)
				w.drive(t, s)
				w.check(t)
			})
		}
	}
}

// A call without an answer concludes nothing, whether or not the provider acted, and the retry
// under the same key ends where an answered call would have.
func TestUnansweredCallsConcludeNothing(t *testing.T) {
	t.Parallel()
	for _, op := range []fakepay.Op{fakepay.Authorize, fakepay.Capture, fakepay.Void,
		fakepay.Retrieve} {
		for _, fault := range []fakepay.Fault{fakepay.Unreachable, fakepay.Lost} {
			t.Run(fmt.Sprintf("%s/%d", op, fault), func(t *testing.T) {
				t.Parallel()
				w := newTill(t)
				s := w.sell(t, "TENOFF", map[int]int64{0: 2})
				want := payments.Captured
				switch op { // arrange for the call to be made
				case fakepay.Retrieve:
					w.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault {
						return fakepay.Pend
					})
					w.advance(t, s)
					w.fake.Resolve(s.Payment, true)
				case fakepay.Void:
					w.overdue(t, s)
					want = payments.Expired
				}
				lost := 0
				w.fake.Script(func(o fakepay.Op, _ platform.PublicID) fakepay.Fault {
					if o != op || lost == 2 {
						return fakepay.OK
					}
					lost++
					return fault
				})
				var final payments.Status
				for failures := 0; !final.Final(); {
					before, _ := w.intent(t, s.Payment)
					after, err := w.pay.Advance(ctx, w.Tenant, s.Payment)
					if errors.Is(err, fakepay.ErrNoAnswer) {
						if failures++; failures > 2 || after.Status != before.Status {
							t.Fatalf("unanswered: %s then %s", before.Status, after.Status)
						}
						if now, _ := w.intent(t, s.Payment); now.Version != before.Version {
							t.Fatalf("unanswered, and the payment moved to %s", now.Status)
						}
					} else if err != nil {
						t.Fatal(err)
					}
					w.check(t)
					final = after.Status
				}
				// (A void whose answer was lost is not asked again: asking where the payment
				// stands says it is voided.)
				if final != want || lost == 0 {
					t.Errorf("ended %s after %d lost calls, want %s", final, lost, want)
				}
			})
		}
	}
}

// answering is a provider whose answers are altered.
type answering struct {
	payments.Provider
	alter func(op fakepay.Op, r payments.Report) payments.Report
}

func (a answering) Authorize(ctx context.Context, key string, id platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	r, err := a.Provider.Authorize(ctx, key, id, amount)
	return a.alter(fakepay.Authorize, r), err
}

func (a answering) Capture(ctx context.Context, key string, id platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	r, err := a.Provider.Capture(ctx, key, id, amount)
	return a.alter(fakepay.Capture, r), err
}

func (a answering) Void(ctx context.Context, key string,
	id platform.PublicID) (payments.Report, error) {
	r, err := a.Provider.Void(ctx, key, id)
	return a.alter(fakepay.Void, r), err
}

func (a answering) Refund(ctx context.Context, key string, id platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	r, err := a.Provider.Refund(ctx, key, id, amount)
	return a.alter(fakepay.Refund, r), err
}

func (a answering) Retrieve(ctx context.Context,
	id platform.PublicID) (payments.Report, error) {
	r, err := a.Provider.Retrieve(ctx, id)
	return a.alter(fakepay.Retrieve, r), err
}

// Past the window an answer that does not fit the payment is given up like no answer: the provider
// voids, the order is canceled, its coupon and stock are given back, and nothing of the answer is
// recorded or captured. Within the window it only stops the payment (ErrUnconfirmed).
func TestAnOverduePaymentIsVoidedWhateverTheProviderSays(t *testing.T) {
	t.Parallel()
	usd := get(orders.NewMoney(900, "USD"))(t)
	for name, tc := range map[string]struct {
		// pending: the provider's id of the payment is known when it speaks of another.
		pending bool
		alter   func(*payments.Report)
	}{
		"authorized less": {alter: func(r *payments.Report) {
			r.Amount = get(orders.NewMoney(899, "EUR"))(t)
		}},
		"authorized another currency": {alter: func(r *payments.Report) { r.Amount = usd }},
		"declined another amount": {alter: func(r *payments.Report) {
			r.State, r.Amount = payments.StateDeclined, usd
		}},
		"another provider payment": {pending: true,
			alter: func(r *payments.Report) { r.ID = "somebody else's" }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := newTill(t)
			s := w.sell(t, "TENOFF", map[int]int64{0: 2}) // 900
			if tc.pending {
				w.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault {
					return fakepay.Pend
				})
				w.advance(t, s)
				w.fake.Script(nil)
				w.fake.Resolve(s.Payment, true)
			}
			pay := w.through(answering{w.fake, func(_ fakepay.Op,
				r payments.Report) payments.Report {
				switch r.State {
				case payments.StateAuthorized:
					tc.alter(&r)
				case payments.StateVoided: // it names the provider payment the provider speaks of
					if tc.pending {
						tc.alter(&r)
					}
				}
				return r
			}})
			if !tc.pending {
				_, err := pay.Advance(ctx, w.Tenant, s.Payment)
				if !errors.Is(err, app.ErrUnconfirmed) {
					t.Fatalf("within the window: %v", err)
				}
			}
			w.overdue(t, s)
			got, err := pay.Advance(ctx, w.Tenant, s.Payment)
			if err != nil || got.Status != payments.Expired ||
				w.fake.State(s.Payment) != payments.StateVoided {
				t.Fatalf("%s (%v), and the provider has it %s", got.Status, err,
					w.fake.State(s.Payment))
			}
			w.check(t)
		})
	}
}

// A work item whose clock did not see the window end still asks to authorize: the database, whose
// clock judges, gives up what that brings, as it gives up the payment once its window is over.
func TestAnAuthorizationAskedForPastTheWindowIsGivenUp(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s := w.sell(t, "TENOFF", map[int]int64{0: 1})
	item := get(w.pay.Begin(ctx, w.Tenant, s.Payment))(t)
	w.overdue(t, s)
	if item.CallAt(time.Now()) != payments.CallAuthorize {
		t.Fatalf("the item asks to %s", item.CallAt(time.Now()))
	}
	got, err := w.pay.Attempt(ctx, item)
	if err != nil || got.Status != payments.Expired || got.Call != payments.CallNone ||
		w.fake.State(s.Payment) != payments.StateVoided {
		t.Fatalf("%+v (%v), and the provider has it %s", got, err, w.fake.State(s.Payment))
	}
	w.check(t)
}

// The key of the work items is required where Payments are made, not found missing in a workflow's
// step, and printing it, or what holds it, shows none of it.
func TestTheKeyOfTheWorkItemsIsRequiredAndNotShown(t *testing.T) {
	t.Parallel()
	func() {
		defer func() {
			if recover() == nil {
				t.Error("Payments were made without the key of their work items")
			}
		}()
		app.NewPayments(nil, nil, nil, payments.ItemKey{})
	}()
	if _, err := (payments.ItemKey{}).Seal(payments.WorkItem{}); !errors.Is(err,
		payments.ErrNoItemKey) {
		t.Errorf("sealed with the zero key: %v", err)
	}
	if err := (payments.ItemKey{}).Verify(payments.WorkItem{}); !errors.Is(err,
		payments.ErrForged) {
		t.Errorf("verified with the zero key: %v", err)
	}
	if _, err := (payments.ItemKey{}).SealRefund(payments.RefundItem{}); !errors.Is(err,
		payments.ErrNoItemKey) {
		t.Errorf("sealed a refund with the zero key: %v", err)
	}
	if _, err := (payments.ItemKey{}).SealPayout(payments.PayoutItem{}); !errors.Is(err,
		payments.ErrNoItemKey) {
		t.Errorf("sealed a payout with the zero key: %v", err)
	}
	if err := (payments.ItemKey{}).VerifyRefund(payments.RefundItem{}); !errors.Is(err,
		payments.ErrForged) {
		t.Errorf("verified a refund with the zero key: %v", err)
	}
	if err := (payments.ItemKey{}).VerifyPayout(payments.PayoutItem{}); !errors.Is(err,
		payments.ErrForged) {
		t.Errorf("verified a payout with the zero key: %v", err)
	}
	for _, bad := range []struct {
		version int
		secret  string
	}{{0, strings.Repeat("s", 32)}, {1, strings.Repeat("s", 31)}} {
		if _, err := payments.NewItemKey(bad.version, []byte(bad.secret)); err == nil {
			t.Errorf("a key of version %d and %d bytes", bad.version, len(bad.secret))
		}
	}
	const secret = "a secret nobody prints, of 32 bytes or more"
	k := get(payments.NewItemKey(1, []byte(secret)))(t)
	var logged strings.Builder
	slog.New(slog.NewTextHandler(&logged, nil)).Info("key", "key", k)
	pay := app.NewPayments(nil, nil, nil, k)
	for _, shown := range []string{fmt.Sprintf("%v %+v %#v %s", k, k, k, k),
		fmt.Sprintf("%v %+v %#v", pay, pay, *pay), logged.String()} {
		asBytes := fmt.Sprint([]byte(secret)[:4])[1:12]
		if strings.Contains(shown, secret) || strings.Contains(shown, asBytes) {
			t.Errorf("the secret is shown: %s", shown)
		}
	}
	if got := fmt.Sprintf("%+v", k); got != "ItemKey(redacted)" {
		t.Errorf("a key prints as %s", got)
	}
}

// A work item the application did not seal asks the provider nothing: not one of a payment of
// another marketplace, nor one whose amount, call or payment was changed, nor one sealed with
// another key. Only the database says what is asked.
func TestAForgedWorkItemAsksNothing(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s, other := w.sell(t, "", map[int]int64{0: 1}), w.sell(t, "", map[int]int64{0: 1})
	calls := 0
	w.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault {
		calls++ // under the fake's lock
		return fakepay.OK
	})
	sealed := get(w.pay.Begin(ctx, w.Tenant, s.Payment))(t)
	sealedWith := func(version int, secret string) func(payments.WorkItem) payments.WorkItem {
		k := get(payments.NewItemKey(version, []byte(secret+strings.Repeat(".", 32))))(t)
		return func(i payments.WorkItem) payments.WorkItem { return get(k.Seal(i))(t) }
	}
	for name, forge := range map[string]func(payments.WorkItem) payments.WorkItem{
		"another amount": func(i payments.WorkItem) payments.WorkItem {
			i.AmountMinor = 0
			return i
		},
		"another call": func(i payments.WorkItem) payments.WorkItem {
			i.Call = payments.CallCapture
			return i
		},
		"another tenant": func(i payments.WorkItem) payments.WorkItem {
			i.Tenant++
			return i
		},
		"another payment": func(i payments.WorkItem) payments.WorkItem {
			i.Payment = other.Payment
			return i
		},
		"more time": func(i payments.WorkItem) payments.WorkItem {
			i.LeftUs++
			return i
		},
		"read later": func(i payments.WorkItem) payments.WorkItem {
			i.At = i.At.Add(time.Nanosecond)
			return i
		},
		"another version of the payment": func(i payments.WorkItem) payments.WorkItem {
			i.Seq++
			return i
		},
		"another state": func(i payments.WorkItem) payments.WorkItem {
			i.Status = payments.Capturing
			return i
		},
		"another currency": func(i payments.WorkItem) payments.WorkItem {
			i.Currency = "USD"
			return i
		},
		"no seal": func(i payments.WorkItem) payments.WorkItem {
			i.Seal = nil
			return i
		},
		"another key":              sealedWith(1, "another secret"),
		"a key of another version": sealedWith(2, "another secret"),
		"an item of another version": func(i payments.WorkItem) payments.WorkItem {
			i.Version++
			return get(items.Seal(i))(t)
		},
	} {
		if _, err := w.pay.Attempt(ctx, forge(sealed)); !errors.Is(err, payments.ErrForged) {
			t.Errorf("%s: %v, want ErrForged", name, err)
		}
	}
	for _, id := range []platform.PublicID{s.Payment, other.Payment} {
		if in, _ := w.intent(t, id); in.Status != payments.RequiresAuthorization {
			t.Errorf("%v is %s", id, in.Status)
		}
	}
	if calls != 0 {
		t.Fatalf("%d calls", calls)
	}
	if _, err := w.pay.Attempt(ctx, sealed); err != nil || calls != 1 { // the item as sealed
		t.Fatalf("%v, %d calls", err, calls)
	}
	w.check(t)
}

// A worker that wakes with the item of an authorization after its payment was given up (by
// reconciliation, or another worker) asks for it again under the same key: the provider's void is
// final, so nothing is held, and the answer is no news to a payment that has ended.
func TestAStaleAuthorizationOfAnEndedPaymentHoldsNothing(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s := w.sell(t, "TENOFF", map[int]int64{0: 1})
	old := get(w.pay.Begin(ctx, w.Tenant, s.Payment))(t)
	w.overdue(t, s)
	if got := w.advance(t, s); got != payments.Expired {
		t.Fatalf("given up as %s", got)
	}
	got, err := w.pay.Attempt(ctx, old)
	if err != nil || got.Status != payments.Expired || got.Call != payments.CallNone ||
		w.fake.State(s.Payment) != payments.StateVoided || len(w.fake.Captures(s.Payment)) != 0 {
		t.Fatalf("%+v (%v), and the provider has it %s", got, err, w.fake.State(s.Payment))
	}
	w.check(t)
}

// What is left of the window is what the database said less the time since, by the clock of the
// worker: one ahead of the reader's retrieves before the window ends, which finds nothing and
// moves nothing (the next item, read now, authorizes); one behind it authorizes after the window
// ends, which the database gives up (TestAnAuthorizationAskedForPastTheWindowIsGivenUp).
func TestAWorkItemReadByAClockBehindTheWorkersMovesNothing(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s := w.sell(t, "", map[int]int64{0: 1})
	item := get(w.pay.Begin(ctx, w.Tenant, s.Payment))(t)
	item.At = item.At.Add(-time.Duration(item.LeftUs)*time.Microsecond - time.Second)
	item = get(items.Seal(item))(t)
	if item.CallAt(time.Now()) != payments.CallRetrieve {
		t.Fatalf("the item asks to %s", item.CallAt(time.Now()))
	}
	got, err := w.pay.Attempt(ctx, item)
	if !errors.Is(err, app.ErrUnconfirmed) || got.Status != payments.RequiresAuthorization ||
		w.fake.State(s.Payment) != payments.StateNone {
		t.Fatalf("%+v (%v), and the provider has it %s", got, err, w.fake.State(s.Payment))
	}
	if got := w.advance(t, s); got != payments.Authorized {
		t.Fatalf("then %s", got)
	}
	w.check(t)
}

// An answer overtaken by another worker is judged against a state that is gone: it is no error, and
// the payment says where it stands.
func TestAnAnswerThatWasOvertakenIsNoError(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s := w.sell(t, "", map[int]int64{0: 1})
	pay := w.through(answering{w.fake, func(_ fakepay.Op, r payments.Report) payments.Report {
		w.drive(t, s)
		r.State = payments.StateCaptured // makes no sense of an authorization
		return r
	}})
	got, err := pay.Advance(ctx, w.Tenant, s.Payment)
	if err != nil || got.Status != payments.Captured {
		t.Errorf("%s, %v", got.Status, err)
	}
	w.check(t)
}

// An order that costs nothing is paid without a provider.
func TestAnOrderThatCostsNothingNeedsNoProvider(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	paid := w.sell(t, "TENOFF", map[int]int64{2: 3}) // 3 minor units, 500 off
	expired := w.sell(t, "TENOFF", map[int]int64{2: 1})
	if !paid.zero || !expired.zero {
		t.Fatalf("shown %v and %v", paid.shown, expired.shown)
	}
	w.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault {
		t.Error("the provider was called")
		return fakepay.Unreachable
	})
	if got := w.drive(t, paid); !slices.Equal(got, []payments.Status{payments.Authorized,
		payments.Capturing, payments.Captured}) {
		t.Errorf("passed %v", got)
	}
	w.overdue(t, expired)
	if got := w.drive(t, expired); !slices.Equal(got, []payments.Status{payments.Expired}) {
		t.Errorf("passed %v", got)
	}
	w.check(t)
}

func TestPaymentOfAnotherMarketplaceIsNotFound(t *testing.T) {
	t.Parallel()
	w, other := newTill(t), newTill(t)
	s := w.sell(t, "", map[int]int64{0: 1})
	for _, id := range []platform.PublicID{s.Payment, {}} {
		if _, err := other.pay.Advance(ctx, other.Tenant, id); !errors.Is(err, app.ErrNotFound) {
			t.Errorf("%v: %v", id, err)
		}
	}
	// nor can the other marketplace's signed notification move it
	w.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault { return fakepay.Lost })
	if _, err := w.pay.Advance(ctx, w.Tenant, s.Payment); !errors.Is(err, fakepay.ErrNoAnswer) {
		t.Fatal(err)
	}
	m := w.fake.Mail()[0]
	if d := other.notify(t, m); told(d) != (payments.Delivery{Outcome: payments.Rejected,
		Reason: "unknown payment"}) {
		t.Errorf("the other marketplace's delivery: %+v", d)
	}
	w.check(t)
	if d := w.notify(t, m); d.Outcome != payments.Applied {
		t.Errorf("its own: %+v", d)
	}
}

// ---- Notifications ----

// notification signs a notification of the test's own making.
func notification(t testing.TB, key string, fields map[string]any) fakepay.Message {
	t.Helper()
	body, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	return fakepay.Message{Body: body, Signature: payments.Sign([]byte(key), body)}
}

func TestNotificationsThatDoNotFit(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s := w.sell(t, "TENOFF", map[int]int64{0: 2}) // 900
	w.advance(t, s)                               // authorized, and the provider's id is known
	in, _ := w.intent(t, s.Payment)
	events := 0
	send := func(kind string, change map[string]any) payments.Delivery {
		t.Helper()
		events++
		fields := map[string]any{"id": fmt.Sprint("n", events), "type": kind,
			"payment": s.Payment, "provider_payment": in.ProviderPayment, "amount_minor": 900,
			"currency": "EUR"}
		for k, v := range change {
			fields[k] = v
		}
		d := w.notify(t, notification(t, secret, fields))
		w.check(t)
		return d
	}
	rejected := func(reason string) payments.Delivery {
		return payments.Delivery{Outcome: payments.Rejected, Reason: reason}
	}
	money, provider := "another amount or currency", "another provider payment"
	for _, tc := range []struct {
		kind   string
		change map[string]any
		want   payments.Delivery
	}{
		{"captured", nil, rejected("captured while authorized")},
		{"captured", map[string]any{"amount_minor": 901}, rejected(money)},
		{"declined", map[string]any{"currency": "USD"}, rejected(money)},
		{"captured", map[string]any{"provider_payment": "other"}, rejected(provider)},
		{"declined", map[string]any{"payment": platform.PublicID{1}},
			rejected("unknown payment")},
		{"declined", nil, payments.Delivery{Outcome: payments.Ignored}},
		{"authorized", nil, payments.Delivery{Outcome: payments.Ignored}},
	} {
		if got := send(tc.kind, tc.change); told(got) != tc.want {
			t.Errorf("%s %v: %+v, want %+v", tc.kind, tc.change, got, tc.want)
		}
	}
	// A capture the provider reports for the capturing payment is its confirmation.
	w.advance(t, s)
	if got := send("captured", map[string]any{"amount_minor": 1}); told(got) != rejected(money) {
		t.Errorf("%+v", got)
	}
	w.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault { return fakepay.Lost })
	if _, err := w.pay.Advance(ctx, w.Tenant, s.Payment); !errors.Is(err, fakepay.ErrNoAnswer) {
		t.Fatal(err)
	}
	mail := w.fake.Mail()
	if got := w.notify(t, mail[len(mail)-1]); got.Outcome != payments.Applied {
		t.Errorf("the capture's notification: %+v", got)
	}
	w.check(t)

	// Money reported for an order that was canceled is rejected, for reconciliation to find.
	s = w.sell(t, "", map[int]int64{0: 1})
	w.overdue(t, s)
	w.fake.Script(nil)
	w.drive(t, s)
	got := w.notify(t, notification(t, secret, map[string]any{"id": "late", "type": "captured",
		"payment": s.Payment, "provider_payment": "x", "amount_minor": 700, "currency": "EUR"}))
	if told(got) != rejected("captured while expired") {
		t.Errorf("%+v", got)
	}
	w.check(t)
}

// A notification that is not signed with the secret of the marketplace it is delivered to, is not
// one, or is too large, is not stored.
func TestNotificationsAreVerifiedBeforeAnythingIsStored(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s := w.sell(t, "", map[int]int64{0: 1})
	// Every marketplace has its own secret, and one has none.
	other, silent := w.d.NewTenant(t), w.d.NewTenant(t)
	pay := app.NewPayments(w.db, w.fake, func(tenant platform.TenantID) []byte {
		return map[platform.TenantID][]byte{w.Tenant: []byte(secret),
			other: []byte("the other's")}[tenant]
	}, items)
	good := map[string]any{"id": "1", "type": "declined", "payment": s.Payment,
		"provider_payment": "p", "amount_minor": 700, "currency": "EUR"}
	m := notification(t, secret, good)
	// sized is a signed notification of exactly n bytes, about no payment of anyone.
	sized := func(n int) fakepay.Message {
		fields := maps.Clone(good)
		fields["payment"], fields["pad"] = platform.PublicID{1}, ""
		fields["pad"] = strings.Repeat("x", n-len(notification(t, secret, fields).Body))
		return notification(t, secret, fields)
	}
	stored := func() (n int) {
		t.Helper()
		if err := w.super.QueryRow(`SELECT count(*) FROM payments.inbox
			WHERE tenant_id IN ($1, $2, $3)`, w.Tenant, other, silent).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	for name, tc := range map[string]struct {
		to      platform.TenantID
		message fakepay.Message
		want    error
	}{
		"another secret": {w.Tenant, notification(t, "guess", good), payments.ErrSignature},
		"no signature":   {w.Tenant, fakepay.Message{Body: m.Body}, payments.ErrSignature},
		"an altered body": {w.Tenant, fakepay.Message{Body: append(slices.Clone(m.Body), ' '),
			Signature: m.Signature}, payments.ErrSignature},
		"another marketplace":       {other, m, payments.ErrSignature},
		"a marketplace without one": {silent, m, payments.ErrSignature},
		"not one": {w.Tenant, notification(t, secret, map[string]any{"id": "1"}),
			payments.ErrNotification},
		"too large": {w.Tenant, sized(payments.MaxNotificationBytes + 1),
			payments.ErrNotification},
	} {
		_, err := pay.Notify(ctx, tc.to, tc.message.Body, tc.message.Signature)
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: %v, want %v", name, err, tc.want)
		}
	}
	if n := stored(); n != 0 {
		t.Errorf("%d notifications stored", n)
	}
	largest := w.notify(t, sized(payments.MaxNotificationBytes))
	if largest.Outcome != payments.Rejected || stored() != 1 {
		t.Errorf("the largest notification: %+v, %d stored", largest, stored())
	}
	w.check(t)
}

// count is the one count the query reads, as the superuser.
func (w *till) count(t testing.TB, query string, args ...any) (n int) {
	t.Helper()
	if err := w.super.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

// messages counts the messages the workflow of the payment was sent.
func (w *till) messages(t testing.TB, payment platform.PublicID) int {
	t.Helper()
	return w.count(t, `SELECT count(*) FROM dbos.notifications WHERE destination_uuid = $1`,
		payments.WorkflowID(w.Tenant, payment))
}

// pending is a sale whose payment waits for the buyer, and the provider's notification that the
// buyer approved it.
func (w *till) pending(t testing.TB) (sale, fakepay.Message) {
	t.Helper()
	s := w.sell(t, "", map[int]int64{0: 1})
	w.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault { return fakepay.Pend })
	defer w.fake.Script(nil)
	if got := w.advance(t, s); got != payments.AuthorizationPending {
		t.Fatalf("advanced to %s", got)
	}
	w.fake.Resolve(s.Payment, true)
	mail := w.fake.Mail()
	return s, mail[len(mail)-1]
}

// A notification that moves its payment wakes the payment's workflow, in its transaction, with one
// message on payments.Topic, the event's id, however often it is delivered; one that moves nothing
// wakes nothing.
func TestANotificationThatMovesThePaymentWakesItsWorkflowOnce(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s, approved := w.pending(t)
	var event struct{ ID string }
	if err := json.Unmarshal(approved.Body, &event); err != nil {
		t.Fatal(err)
	}
	in, _ := w.intent(t, s.Payment)
	moving := func(id string, amount int64) fakepay.Message {
		return notification(t, secret, map[string]any{"id": id, "type": "authorized",
			"payment": s.Payment, "provider_payment": in.ProviderPayment,
			"amount_minor": amount, "currency": "EUR"})
	}
	for _, tc := range []struct {
		m        fakepay.Message
		want     payments.Delivery
		messages int
	}{
		{moving("other-money", 1), payments.Delivery{Outcome: payments.Rejected,
			Reason: "another amount or currency"}, 0},
		{approved, payments.Delivery{Outcome: payments.Applied}, 1},
		{approved, payments.Delivery{Outcome: payments.Applied, Duplicate: true}, 1},
		{moving("again", in.Amount.Minor()), payments.Delivery{Outcome: payments.Ignored}, 1},
	} {
		if got := w.notify(t, tc.m); told(got) != tc.want {
			t.Errorf("%s: %+v, want %+v", tc.m.Body, got, tc.want)
		}
		if n := w.messages(t, s.Payment); n != tc.messages {
			t.Errorf("%s: %d messages, want %d", tc.m.Body, n, tc.messages)
		}
	}
	var topic, message, serialization string
	if err := w.super.QueryRow(`SELECT topic, message::text, serialization
		FROM dbos.notifications WHERE destination_uuid = $1`,
		payments.WorkflowID(w.Tenant, s.Payment)).Scan(&topic, &message,
		&serialization); err != nil {
		t.Fatal(err)
	}
	if want := fmt.Sprintf("%q", event.ID); topic != payments.Topic || message != want ||
		serialization != "portable_json" {
		t.Errorf("sent %q on %q as %s, want %s on %q", message, topic, serialization, want,
			payments.Topic)
	}
	w.check(t)
}

// A notification moves its payment whatever became of the payment's workflow: one that does not
// exist, ended, is suspended in its wait (which the message ends), or is deleted while the
// notification is recorded fails nothing, and is sent a message only if it is still there to read
// it.
func TestANotificationIsHandledWhateverBecameOfItsWorkflow(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	for _, tc := range []struct {
		name     string
		before   string // run on the workflow's row before the notification
		meantime string // run on it in a transaction the notification waits for
		messages int
	}{
		{"none", `DELETE FROM dbos.workflow_status WHERE workflow_uuid = $1`, "", 0},
		{"ended", `UPDATE dbos.workflow_status SET status = 'SUCCESS' WHERE workflow_uuid = $1`,
			"", 1},
		{"deleted meanwhile", "", `DELETE FROM dbos.workflow_status WHERE workflow_uuid = $1`,
			0},
		{"suspended", `UPDATE dbos.workflow_status SET status = 'SUSPENDED',
			suspend_key = 'payment', delay_until_epoch_ms = 9e12 WHERE workflow_uuid = $1`, "", 1},
	} {
		s, approved := w.pending(t)
		workflow := payments.WorkflowID(w.Tenant, s.Payment)
		if tc.before != "" {
			w.superExec(t, tc.before, workflow)
		}
		var got payments.Delivery
		if tc.meantime == "" {
			got = w.notify(t, approved)
		} else {
			tx, pid := testpg.BeginScoped(t, w.super, w.Tenant, nil)
			if _, err := tx.Exec(tc.meantime, workflow); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				var err error
				got, err = w.pay.Notify(ctx, w.Tenant, approved.Body, approved.Signature)
				done <- err
			}()
			testpg.WaitBlockedBy(t, w.DB(), pid, 1, done)
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
		}
		if told(got) != (payments.Delivery{Outcome: payments.Applied}) {
			t.Errorf("%s: %+v", tc.name, got)
		}
		if in, _ := w.intent(t, s.Payment); in.Status != payments.Authorized {
			t.Errorf("%s: the payment is %s", tc.name, in.Status)
		}
		if n := w.messages(t, s.Payment); n != tc.messages {
			t.Errorf("%s: %d messages, want %d", tc.name, n, tc.messages)
		}
		if n := w.count(t, `SELECT count(*) FROM dbos.workflow_status
			WHERE workflow_uuid = $1 AND delay_until_epoch_ms > 0`, workflow); n != 0 {
			t.Errorf("%s: the workflow's wait was not ended", tc.name)
		}
	}
	// No w.check: it holds every payment to the workflow its checkout handed it to.
}

// ---- Concurrency ----

// held runs the participants while a transaction of the test holds the row that lock selects, each
// started once those before it wait for that row (directly or behind one another), and lets them go
// only when all wait: they are then in the middle of their writes together, whatever the machine.
// One that ends without waiting fails the test, as does any that fails.
func (w *till) held(t *testing.T, lock string, args []any, participants ...func() error) {
	t.Helper()
	tx, pid := testpg.BeginScoped(t, w.DB(), w.Tenant, nil)
	if err := tx.QueryRow(lock, args...).Scan(new(int)); err != nil {
		t.Fatalf("%s: %v", lock, err)
	}
	done := make(chan error, len(participants))
	for i, participant := range participants {
		go func() { done <- participant() }()
		testpg.WaitBlockedBy(t, w.DB(), pid, i+1, done)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	for range participants {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
}

// intentLock selects the payment's row, which every change of it writes first.
const intentLock = `SELECT 1 FROM payments.intents
	WHERE tenant_id = $1 AND public_id = $2 FOR UPDATE`

// Any number of workers and deliveries at once: one capture, one event per change. At every step
// all of them are held in the middle of the change, each having read the payment as it was.
func TestRacingWorkersAndNotificationsTakeTheMoneyOnce(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	for _, refused := range []bool{false, true} { // the capture
		s := w.sell(t, "TENOFF", map[int]int64{0: 1, 1: 1})
		// lost has a worker's call answered and the answer lost: the provider has acted and
		// notifies, and the payment does not know yet.
		lost := func() fakepay.Message {
			t.Helper()
			w.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault { return fakepay.Lost })
			if _, err := w.pay.Advance(ctx, w.Tenant, s.Payment); !errors.Is(err,
				fakepay.ErrNoAnswer) {
				t.Fatal(err)
			}
			w.fake.Script(nil)
			mail := w.fake.Mail()
			return mail[len(mail)-1]
		}
		// race has four workers, and four deliveries of the news if there is any, make the change
		// to want at once.
		race := func(want payments.Status, news ...fakepay.Message) {
			t.Helper()
			before, _ := w.intent(t, s.Payment)
			var all []func() error
			for range 4 {
				all = append(all, func() error {
					got, err := w.pay.Advance(ctx, w.Tenant, s.Payment)
					if err == nil && got.Status != want {
						err = fmt.Errorf("a worker ends at %s, want %s", got.Status, want)
					}
					return err
				})
				for _, m := range news {
					all = append(all, func() error {
						d, err := w.pay.Notify(ctx, w.Tenant, m.Body, m.Signature)
						if err == nil && d.Outcome == payments.Rejected {
							err = fmt.Errorf("rejected: %+v", d)
						}
						return err
					})
				}
			}
			w.held(t, intentLock, []any{w.Tenant, s.Payment}, all...)
			after, _ := w.intent(t, s.Payment)
			if after.Status != want || after.Version != before.Version+1 {
				t.Fatalf("from %s at %d to %s at %d, want one change to %s", before.Status,
					before.Version, after.Status, after.Version, want)
			}
			w.check(t)
		}
		race(payments.Authorized, lost())
		race(payments.Capturing)
		if !refused {
			race(payments.Captured, lost())
			continue
		}
		w.fake.Script(func(op fakepay.Op, _ platform.PublicID) fakepay.Fault {
			if op == fakepay.Capture {
				return fakepay.Decline
			}
			return fakepay.OK
		})
		race(payments.Failed)
		w.fake.Script(nil)
	}
}

// Of concurrent deliveries of one notification one applies it, and all say so.
func TestConcurrentRedeliveriesApplyOnce(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	for _, approve := range []bool{true, false} {
		s := w.sell(t, "TENOFF", map[int]int64{0: 1})
		w.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault { return fakepay.Pend })
		w.advance(t, s)
		w.fake.Resolve(s.Payment, approve)
		mail := w.fake.Mail()
		m := mail[len(mail)-1]
		got := make([]payments.Delivery, 8)
		all := make([]func() error, len(got))
		for i := range all {
			all[i] = func() (err error) {
				got[i], err = w.pay.Notify(ctx, w.Tenant, m.Body, m.Signature)
				return err
			}
		}
		w.held(t, intentLock, []any{w.Tenant, s.Payment}, all...)
		first := 0
		for _, d := range got {
			if d.Outcome != payments.Applied {
				t.Errorf("approve %v: %+v", approve, d)
			}
			if !d.Duplicate {
				first++
			}
		}
		if first != 1 {
			t.Errorf("approve %v: %d deliveries were first", approve, first)
		}
		if n := w.messages(t, s.Payment); n != 1 {
			t.Errorf("approve %v: %d messages to the workflow", approve, n)
		}
		w.check(t)
	}
}

// The sweep of expired holds and a checkout of the same item and coupon, racing the step that
// secures a payment's units or cancels its order: all three wait for the item's stock, in each of
// three orders (which put every two of them both ways round), and every one of them is done, the
// books are exact, and the server detects no deadlock (the retrying Write would hide one).
func TestTheSweepAndACheckoutRaceTheStepsOfAPayment(t *testing.T) {
	t.Parallel()
	d := testpg.Fresh(t) // a database of its own: it counts its deadlocks alone
	t.Run("races", func(t *testing.T) {
		for _, tc := range []struct {
			name              string
			authorized, lapse bool
			want              payments.Status
		}{
			// The sweep ends another order's hold of the item.
			{"secure", true, false, payments.Capturing},
			// The sweep ends the very hold that the step is about.
			{"secure a lapsed hold", true, true, payments.Voided},
			{"cancel", false, true, payments.Expired},
		} {
			for first := range 3 {
				t.Run(fmt.Sprintf("%s/order %d", tc.name, first), func(t *testing.T) {
					t.Parallel()
					w := tillIn(t, shopIn(t, d, nil))
					s := w.sell(t, "TENOFF", map[int]int64{0: 2})
					if tc.authorized {
						w.advance(t, s)
					} else {
						w.overdue(t, s)
					}
					due := s
					if tc.lapse {
						w.lapse(t, s)
					} else {
						due = w.sell(t, "", map[int]int64{0: 1})
						w.lapse(t, due)
					}
					next := w.shopper(t, "TENOFF", map[int]int64{0: 1})
					sweep := func() error {
						return w.db.Write(ctx, w.Tenant, func(p *sqlgen.Pipeline) error {
							inventory.In(p, w.Tenant).ExpireDue(inventory.MaxPage)
							return nil
						})
					}
					step := func() error {
						got, err := w.pay.Advance(ctx, w.Tenant, s.Payment)
						if err == nil && got.Status != tc.want {
							err = fmt.Errorf("the step ends at %s, want %s", got.Status, tc.want)
						}
						return err
					}
					checkout := func() (err error) {
						next.Placed, err = w.a.Checkout(ctx, w.Tenant, next.buyer, next.request)
						return err
					}
					all := []func() error{sweep, step, checkout}
					w.held(t, `SELECT 1 FROM inventory.stock_items s JOIN sellers.listings l
							ON l.tenant_id = s.tenant_id AND l.variant_id = s.variant_id
							AND l.seller_id = s.seller_id
						WHERE l.id = $1 FOR UPDATE OF s`, []any{w.items[0].listing},
						slices.Concat(all[first:], all[:first])...)
					w.sales = append(w.sales, next)
					w.check(t)
					var held int
					if err := w.super.QueryRow(`SELECT count(*) FROM inventory.reservations
						WHERE tenant_id = $1 AND holder = $2 AND status = 'active'`, w.Tenant,
						due.reference).Scan(&held); err != nil || held != 0 {
						t.Errorf("%d holds that had run out remain (%v)", held, err)
					}
				})
			}
		}
	})
	if n := d.Deadlocks(t, platform.RoleApp); n > 0 {
		t.Errorf("%d deadlocks detected by the server", n)
	}
}

// The statement that moves a payment allows exactly what the table of transitions allows.
func TestMoveAllowsWhatTheTableAllows(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s := w.sell(t, "", map[int]int64{0: 1})
	states := []payments.Status{payments.RequiresAuthorization, payments.AuthorizationPending,
		payments.Authorized, payments.Capturing, payments.Captured, payments.Declined,
		payments.Expired, payments.Voided, payments.Failed}
	version := 100
	for _, from := range states {
		for _, to := range states[1:] {
			version++
			w.superExec(t, `UPDATE payments.intents SET status = $3, version = $4
				WHERE tenant_id = $1 AND public_id = $2`, w.Tenant, s.Payment, from, version)
			err := w.db.Write(ctx, w.Tenant, func(p *sqlgen.Pipeline) error {
				ops := payments.In(p, w.Tenant)
				ops.Move(ops.Observe(s.Payment, payments.Answer{Call: payments.CallNotify}), to)
				return nil
			})
			refusal, _ := payments.AsRefusal(err)
			if allowed := from.CanBecome(to); allowed != (err == nil) ||
				!allowed && refusal != payments.Stale {
				t.Errorf("%s to %s: %v, want allowed %v", from, to, err, allowed)
			}
		}
	}
}

// The path without pipelining ends payments as the wire path does.
func TestTheSequentialPathPaysAsTheWirePathDoes(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	w := tillIn(t, shopIn(t, d, d.PlatformSequential(t, platform.RoleApp)))
	paid := w.sell(t, "TENOFF", map[int]int64{0: 1})
	failed := w.sell(t, "TENOFF", map[int]int64{1: 2})
	declined := w.sell(t, "TENOFF", map[int]int64{1: 1})
	w.drive(t, paid)
	w.fake.Script(func(op fakepay.Op, id platform.PublicID) fakepay.Fault {
		if op == fakepay.Capture || id == declined.Payment {
			return fakepay.Decline
		}
		return fakepay.OK
	})
	if got := w.drive(t, failed); got[len(got)-1] != payments.Failed {
		t.Errorf("passed %v", got)
	}
	w.drive(t, declined)
	for _, m := range w.fake.Mail() {
		first, again := w.notify(t, m), w.notify(t, m)
		if first.Duplicate || !again.Duplicate || again.Outcome != first.Outcome {
			t.Errorf("%+v then %+v", first, again)
		}
	}
	w.check(t)
}
