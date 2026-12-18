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
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/fulfillment"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/fakepay"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// part is a suborder of a sale, as its seller names it.
type part struct {
	name          platform.PublicID
	seller, total int64
}

// parts are the suborders of a sale.
func (w *till) parts(t testing.TB, s sale) (all []part) {
	t.Helper()
	rows := get(w.super.Query(`SELECT s.public_id, s.seller_id, s.total_minor
		FROM payments.intents i
		JOIN orders.suborders s ON s.tenant_id = i.tenant_id AND s.order_id = i.order_id
		WHERE i.tenant_id = $1 AND i.public_id = $2 ORDER BY s.seller_id`, w.Tenant,
		s.Payment))(t)
	defer rows.Close()
	for rows.Next() {
		var p part
		if err := rows.Scan(&p.name, &p.seller, &p.total); err != nil {
			t.Fatal(err)
		}
		all = append(all, p)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return all
}

// paid sells and takes the money.
func (w *till) paid(t testing.TB, code string, buys map[int]int64) (sale, []part) {
	t.Helper()
	s := w.sell(t, code, buys)
	if got := w.drive(t, s); got[len(got)-1] != payments.Captured {
		t.Fatalf("passed %v", got)
	}
	return s, w.parts(t, s)
}

// both is a paid sale of two sellers' units: two suborders.
func (w *till) both(t testing.TB) (sale, []part) {
	t.Helper()
	s, parts := w.paid(t, "TENOFF", map[int]int64{0: 2, 3: 1, 4: 3})
	if len(parts) != 2 {
		t.Fatalf("%d suborders", len(parts))
	}
	return s, parts
}

func parcel(t testing.TB) fulfillment.Tracking {
	t.Helper()
	return get(fulfillment.NewTracking("postnl", "3SABC123"))(t)
}

func (w *till) ship(t testing.TB, p part) error {
	t.Helper()
	_, err := w.ful.Ship(ctx, w.Tenant, p.seller, p.name, parcel(t))
	return err
}

func (w *till) deliver(p part) error {
	_, err := w.ful.Deliver(ctx, w.Tenant, p.seller, p.name)
	return err
}

func (w *till) cancel(p part) error {
	_, err := w.ful.Cancel(ctx, w.Tenant, p.seller, p.name)
	return err
}

// cancelDue is what a sweep of the till's marketplace does with the shipment, and with nothing
// else: errLeftAlone when it does not cancel it.
func (w *till) cancelDue(p part) error {
	var id int64
	if err := w.super.QueryRow(`SELECT id FROM orders.suborders
		WHERE tenant_id = $1 AND public_id = $2`, w.Tenant, p.name).Scan(&id); err != nil &&
		!errors.Is(err, sql.ErrNoRows) {
		return err
	}
	return leftAlone(app.SweepOf(w.ful, ctx, w.Tenant,
		pastDue(&fulfillment.Late{Suborders: []int64{id}})))
}

// pastDue picks what a sweep of a page takes at later, of only.
func pastDue(only *fulfillment.Late) fulfillment.Pick {
	return fulfillment.Pick{Before: later, Limit: app.MaxSweepPage, Only: only}
}

// later is an instant past every time to ship and to receive a return that a test lets pass: what
// is overdue by the database's clock is then what a sweep of one pipeline takes.
var later = time.Now().Add(24 * time.Hour)

// errLeftAlone is the error of a sweep of one shipment or return that did not end it, which
// refusal calls not allowed, as the seller's or the buyer's step would be.
var errLeftAlone = errors.New("the sweep left it alone")

func leftAlone(swept app.Swept, err error) error {
	if err == nil && swept == (app.Swept{}) {
		return errLeftAlone
	}
	return err
}

// due lets the time a seller has to ship pass.
func (w *till) due(t testing.TB, p part) {
	t.Helper()
	w.superExec(t, `UPDATE fulfillment.shipments h SET ship_by = statement_timestamp()
		FROM orders.suborders s WHERE s.tenant_id = h.tenant_id AND s.id = h.suborder_id
			AND h.tenant_id = $1 AND s.public_id = $2`, w.Tenant, p.name)
}

// refunds are the ids of the till's refunds that are not at an end.
func (w *till) refunds(t testing.TB) (open []platform.PublicID) {
	t.Helper()
	rows := get(w.super.Query(`SELECT public_id FROM payments.refunds
		WHERE tenant_id = $1 AND status = 'requested' ORDER BY id`, w.Tenant))(t)
	defer rows.Close()
	for rows.Next() {
		var id platform.PublicID
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		open = append(open, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return open
}

// canceled cancels the suborder and returns its refund.
func (w *till) canceled(t testing.TB, p part) platform.PublicID {
	t.Helper()
	if err := w.cancel(p); err != nil {
		t.Fatal(err)
	}
	var id platform.PublicID
	if err := w.super.QueryRow(`SELECT public_id FROM payments.refunds
		WHERE tenant_id = $1 AND reference = 'cancel:' || $2`, w.Tenant,
		p.name.String()).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func (w *till) refund(t testing.TB, id platform.PublicID) payments.RefundStatus {
	t.Helper()
	return get(w.pay.AdvanceRefund(ctx, w.Tenant, id))(t)
}

// refusal names why a step of a shipment or return was refused; "" for one that was not.
func refusal(t testing.TB, err error) string {
	t.Helper()
	if err == nil {
		return ""
	}
	if errors.Is(err, errLeftAlone) {
		return "not allowed"
	}
	if r, ok := fulfillment.AsRefusal(err); ok {
		return map[fulfillment.Refusal]string{fulfillment.NotAllowed: "not allowed",
			fulfillment.TooManyReturns: "too many returns", fulfillment.ReturnOpen: "return open",
			fulfillment.NotReturnable: "not returnable",
			fulfillment.BadRestock:    "bad restock"}[r]
	}
	if r, ok := inventory.AsRefusal(err); ok && r == inventory.NothingToCommit {
		return "nothing to commit"
	}
	if errors.Is(err, app.ErrNotFound) {
		return "not found"
	}
	t.Fatalf("not a refusal: %v", err)
	return ""
}

func (w *till) refused(t testing.TB, want string, steps ...error) {
	t.Helper()
	for i, err := range steps {
		if got := refusal(t, err); got != want {
			t.Errorf("step %d was refused %q, want %q", i, got, want)
		}
	}
	w.check(t)
}

// clearing is the money the ledger says the provider holds for the marketplace.
func (w *till) clearing(t testing.TB) int64 {
	t.Helper()
	var f *sqlgen.RowFuture[int64]
	if err := w.db.Read(ctx, w.Tenant, func(p *sqlgen.Pipeline) error {
		f = ledger.In(p, w.Tenant).Balance(ledger.Clearing)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return get(f.Get())(t)
}

// ---- Shipping ----

// A shipment's units leave the shelf when it ships and never again; each suborder goes its own way.
func TestShippedUnitsLeaveTheShelfOnce(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s, parts := w.both(t)
	w.check(t)
	got := get(w.ful.Ship(ctx, w.Tenant, parts[0].seller, parts[0].name, parcel(t)))(t)
	if got.Status != fulfillment.Shipped || got.Carrier != "postnl" || got.Tracking != "3SABC123" {
		t.Errorf("shipped: %+v", got)
	}
	w.check(t)
	w.due(t, parts[0])
	w.refused(t, "not allowed", w.ship(t, parts[0]), w.cancel(parts[0]), w.cancelDue(parts[0]))
	w.refused(t, "not allowed", w.deliver(parts[1])) // not shipped yet
	if got := get(w.ful.Deliver(ctx, w.Tenant, parts[0].seller, parts[0].name))(t); got.Status !=
		fulfillment.Delivered || got.Tracking != "3SABC123" {
		t.Errorf("delivered: %+v", got)
	}
	w.refused(t, "not allowed", w.ship(t, parts[0]), w.deliver(parts[0]), w.cancel(parts[0]))
	if err := w.ship(t, parts[1]); err != nil {
		t.Fatal(err)
	}
	w.check(t)
	// the order's page tells each suborder's story
	var events *sqlgen.SliceFuture[orders.OrderEvent]
	if err := w.db.Read(ctx, w.Tenant, func(p *sqlgen.Pipeline) error {
		events = orders.In(p, w.Tenant).Events(s.buyer, s.Order.PublicID)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var told []string
	for _, e := range get(events.Get())(t) {
		if e.Suborder != nil {
			told = append(told, fmt.Sprint(e.Kind, " ", *e.Suborder))
		} else {
			told = append(told, e.Kind)
		}
	}
	want := []string{"placed", "paid", "shipped " + parts[0].name.String(),
		"delivered " + parts[0].name.String(), "shipped " + parts[1].name.String()}
	if !slices.Equal(told, want) {
		t.Errorf("the order's history: %q, want %q", told, want)
	}
}

// Only the seller of a suborder of the marketplace asking, once it is paid, finds its shipment.
func TestAShipmentIsItsSellers(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	unpaid := w.sell(t, "", map[int]int64{0: 1})
	w.refused(t, "not found", w.ship(t, w.parts(t, unpaid)[0]), w.cancel(w.parts(t, unpaid)[0]),
		w.deliver(w.parts(t, unpaid)[0]))
	_, parts := w.both(t)
	stranger := part{name: parts[0].name, seller: parts[1].seller}
	w.refused(t, "not found", w.ship(t, stranger), w.cancel(stranger), w.deliver(stranger),
		w.ship(t, part{name: platform.PublicID{1}, seller: parts[0].seller}),
		w.cancel(part{name: parts[0].name}))
	other := newTill(t)
	_, err := w.ful.Cancel(ctx, other.Tenant, parts[0].seller, parts[0].name)
	if got := refusal(t, err); got != "not found" {
		t.Errorf("another marketplace cancels it: %q", got)
	}
	w.check(t)
}

// A backordered unit is not on the shelf yet: nothing of the suborder ships until all of it can.
func TestABackorderShipsWhenItsUnitsArrive(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	w.backorders(t, stocked)
	// of one seller: units that are there (item 1) beside units that are not (item 0)
	_, parts := w.paid(t, "", map[int]int64{0: stocked + 2, 1: 1})
	w.refused(t, "nothing to commit", w.ship(t, parts[0]))
	w.receive(t, w.items[0], 2)
	w.received[w.items[0].variant] += 2
	if err := w.ship(t, parts[0]); err != nil {
		t.Fatal(err)
	}
	w.check(t)
	_, more := w.paid(t, "", map[int]int64{0: 5}) // of nothing on the shelf: canceled, not shipped
	w.refused(t, "nothing to commit", w.ship(t, more[0]))
	w.canceled(t, more[0])
	w.check(t)
}

// ---- Canceling and refunding ----

// A canceled suborder gives its units back and its money, once: the refund is asked of the
// provider, recorded, and posted to the ledger as the capture of the suborder reversed.
func TestACancellationReturnsTheUnitsAndTheMoneyOnce(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s, parts := w.both(t)
	id := w.canceled(t, parts[0])
	w.check(t)
	w.refused(t, "not allowed", w.cancel(parts[0]), w.ship(t, parts[0]), w.deliver(parts[0]))
	if got := w.clearing(t); got != s.shown.Minor() {
		t.Errorf("clearing holds %d before any money moved back, want %d", got, s.shown.Minor())
	}
	item, status, err := w.pay.BeginRefund(ctx, w.Tenant, id)
	want := get(orders.NewMoney(parts[0].total, s.shown.Currency()))(t)
	if err != nil || status != payments.RefundRequested || item.Tenant != w.Tenant ||
		item.Refund != id || item.Payment != s.Payment || get(item.Amount())(t) != want {
		t.Fatalf("%+v (%s, %v)", item, status, err)
	}
	for range 2 { // the second finds it at its end
		if got := w.refund(t, id); got != payments.RefundDone {
			t.Fatalf("%s", got)
		}
		w.check(t)
	}
	if n := len(w.fake.Refunds(s.Payment)); n != 1 {
		t.Errorf("%d refunds at the provider", n)
	}
	if got, want := w.clearing(t), s.shown.Minor()-parts[0].total; got != want {
		t.Errorf("clearing holds %d, want %d", got, want)
	}
	// the whole order refunded leaves nothing: neither money held nor commission
	w.refund(t, w.canceled(t, parts[1]))
	w.check(t)
	if got := w.clearing(t); got != 0 {
		t.Errorf("clearing holds %d of a sale wholly refunded", got)
	}
	in, history := w.intent(t, s.Payment)
	if in.Refunded != in.Amount || len(history) != in.Version {
		t.Errorf("%+v with %d events", in, len(history))
	}
}

// A refund returns what the capture posted, whatever the marketplace's rate is by then.
func TestARefundReversesWhatTheCapturePosted(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	_, parts := w.both(t)
	w.superExec(t, `UPDATE ledger.terms SET commission_bps = 5000 WHERE tenant_id = $1`, w.Tenant)
	w.refund(t, w.canceled(t, parts[0]))
	w.check(t) // against the rate of the capture
}

// A suborder that cost nothing is canceled with no money to return.
func TestAFreeSuborderIsCanceledWithoutARefund(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s, parts := w.paid(t, "TENOFF", map[int]int64{2: 3})
	if !s.zero || parts[0].total != 0 {
		t.Fatalf("%+v of %+v", parts, s.shown)
	}
	if err := w.cancel(parts[0]); err != nil {
		t.Fatal(err)
	}
	w.check(t)
}

// An unanswered call, a pending refund and an answer that does not fit conclude nothing.
func TestARefundEndsOnlyWithTheProvidersWord(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s, parts := w.both(t)
	id := w.canceled(t, parts[0])
	for _, fault := range []fakepay.Fault{fakepay.Unreachable, fakepay.Lost} {
		w.met(fakepay.Refund, fault)
		if got, err := w.pay.AdvanceRefund(ctx, w.Tenant, id); !errors.Is(err,
			fakepay.ErrNoAnswer) || got != payments.RefundRequested {
			t.Fatalf("%+v, %v", got, err)
		}
		w.check(t)
	}
	w.fake.Script(nil)
	usd := get(orders.NewMoney(parts[0].total, "USD"))(t)
	less := get(orders.NewMoney(parts[0].total-1, s.shown.Currency()))(t)
	for name, alter := range map[string]func(payments.Report) payments.Report{
		"another amount":   func(r payments.Report) payments.Report { r.Amount = less; return r },
		"another currency": func(r payments.Report) payments.Report { r.Amount = usd; return r },
		"declined of others": func(r payments.Report) payments.Report {
			r.State, r.Amount = payments.StateDeclined, less
			return r
		},
		"captured": func(r payments.Report) payments.Report {
			r.State = payments.StateCaptured
			return r
		},
		"never heard of it": func(payments.Report) payments.Report {
			return payments.Report{State: payments.StateNone}
		},
	} {
		pay := w.through(answering{w.fake, func(_ fakepay.Op, r payments.Report) payments.Report {
			return alter(r)
		}})
		if got, err := pay.AdvanceRefund(ctx, w.Tenant, id); !errors.Is(err, app.ErrUnconfirmed) ||
			got != payments.RefundRequested {
			t.Errorf("%s: %+v, %v", name, got, err)
		}
		w.check(t) // the fake did return the money, once: the record lags
	}
	// an answer about other money that cannot be recorded is not money returned and not recorded
	cut, stop := context.WithCancel(ctx)
	defer stop()
	misread := w.through(answering{w.fake, func(_ fakepay.Op, r payments.Report) payments.Report {
		r.Amount = less
		stop()
		return r
	}})
	if got, err := misread.AdvanceRefund(cut, w.Tenant, id); err == nil ||
		errors.Is(err, app.ErrUnrecorded) || got != payments.RefundRequested {
		t.Errorf("other money, not recorded: %+v, %v", got, err)
	}
	if got := w.refund(t, id); got != payments.RefundDone {
		t.Errorf("%+v", got)
	}
	w.check(t)

	pending := w.canceled(t, parts[1])
	w.met(fakepay.Refund, fakepay.Pend)
	if got := w.refund(t, pending); got != payments.RefundRequested {
		t.Fatalf("%+v", got)
	}
	w.check(t)
	w.fake.Script(nil)
	w.fake.ResolveRefunds(s.Payment, true)
	if got := w.refund(t, pending); got != payments.RefundDone {
		t.Errorf("%+v", got)
	}
	w.check(t)
	if _, err := w.pay.AdvanceRefund(ctx, w.Tenant, platform.PublicID{1}); !errors.Is(err,
		app.ErrNotFound) {
		t.Errorf("a refund there is none of: %v", err)
	}
	other := newTill(t)
	if _, err := w.pay.AdvanceRefund(ctx, other.Tenant, pending); !errors.Is(err,
		app.ErrNotFound) {
		t.Errorf("another marketplace's refund: %v", err)
	}
}

// A declined refund returns no money and posts nothing; what the intent reserved for it is free.
func TestADeclinedRefundGivesItsReservationBack(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s, parts := w.both(t)
	id := w.canceled(t, parts[0])
	w.met(fakepay.Refund, fakepay.Decline)
	for range 2 {
		if got := w.refund(t, id); got != payments.RefundDeclined {
			t.Fatalf("%+v", got)
		}
		w.check(t)
	}
	if in, _ := w.intent(t, s.Payment); in.Refunded.Minor() != 0 {
		t.Errorf("%v still reserved", in.Refunded)
	}
}

// The database itself refuses what would return more than was taken, whoever writes it.
func TestTheDatabaseRefusesARefundBeyondTheCapture(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s, parts := w.both(t)
	w.canceled(t, parts[0])
	unpaid := w.sell(t, "", map[int]int64{0: 1})
	for name, q := range map[string]struct {
		sql, want string
		payment   platform.PublicID
	}{
		"beyond the capture": {`UPDATE payments.intents SET refunded_minor = amount_minor + 1
			WHERE public_id = $1`, "intents_refunds_within_capture", s.Payment},
		"below nothing": {`UPDATE payments.intents SET refunded_minor = -1
			WHERE public_id = $1`, "intents_refunds_within_capture", s.Payment},
		"of money never taken": {`UPDATE payments.intents SET refunded_minor = 1
			WHERE public_id = $1`, "intents_refunds_within_capture", unpaid.Payment},
		"a second refund of a cause": {`INSERT INTO payments.refunds (tenant_id, intent_id,
				suborder_id, reference, amount_minor)
			SELECT r.tenant_id, r.intent_id, r.suborder_id, r.reference, r.amount_minor
			FROM payments.refunds r JOIN payments.intents i
				ON i.tenant_id = r.tenant_id AND i.id = r.intent_id WHERE i.public_id = $1`,
			"refunds_tenant_id_reference_key", s.Payment},
		"another amount": {`UPDATE payments.refunds SET amount_minor = 1
			WHERE intent_id IN (SELECT id FROM payments.intents WHERE public_id = $1)`,
			"permission denied", s.Payment},
		"closed by the application": {`UPDATE payments.refunds SET resolution = 'fine'
			WHERE intent_id IN (SELECT id FROM payments.intents WHERE public_id = $1)`,
			"permission denied", s.Payment},
	} {
		role := w.DB() // the control plane
		if name == "closed by the application" {
			role = w.db.SQL()
		}
		tx, _ := testpg.BeginScoped(t, role, w.Tenant, nil)
		_, err := tx.Exec(q.sql, q.payment)
		if err == nil || !strings.Contains(err.Error(), q.want) {
			t.Errorf("%s: %v, want %s", name, err, q.want)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
	}
}

// ---- The deadline ----

func ignore(app.Finding) {}

// A seller has ShipWithin from the capture; only past it is the shipment canceled for them, and a
// seller late but not yet swept still ships.
func TestOnlyAnOverdueShipmentIsCanceledByItsDeadline(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	s, parts := w.both(t)
	var given float64
	if err := w.super.QueryRow(`SELECT extract(epoch FROM h.ship_by - i.updated_at)
		FROM payments.intents i JOIN orders.suborders s
			ON s.tenant_id = i.tenant_id AND s.order_id = i.order_id
		JOIN fulfillment.shipments h ON h.tenant_id = s.tenant_id AND h.suborder_id = s.id
		WHERE i.tenant_id = $1 AND i.public_id = $2 LIMIT 1`, w.Tenant,
		s.Payment).Scan(&given); err != nil {
		t.Fatal(err)
	}
	// both are read from the clock of the capture's transaction, one statement apart
	if d := time.Duration(given * float64(time.Second)); d < fulfillment.ShipWithin ||
		d > fulfillment.ShipWithin+time.Hour {
		t.Errorf("a seller has %v to ship, want %v", d, fulfillment.ShipWithin)
	}
	w.refused(t, "not allowed", w.cancelDue(parts[0]), w.cancelDue(parts[1]))
	w.due(t, parts[0])
	w.due(t, parts[1])
	if err := errors.Join(w.cancelDue(parts[0]), w.ship(t, parts[1])); err != nil {
		t.Fatal(err)
	}
	w.refused(t, "not allowed", w.cancelDue(parts[1]), w.cancelDue(parts[0]))
}

// Any number of shipments past their time, of any marketplace, are canceled by one sweep, a page
// at a time; one that is not due, or has shipped, is left alone, and a second sweep finds nothing.
func TestTheSweepCancelsWhatIsOverdue(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	other := tillIn(t, shopIn(t, a.d, nil))
	var due []part
	_, parts := a.both(t)
	_, more := a.both(t)
	_, theirs := other.both(t)
	due = append(due, parts[0], parts[1], more[0])
	for _, p := range due {
		a.due(t, p)
	}
	other.due(t, theirs[0])
	a.due(t, more[1])
	if err := a.ship(t, more[1]); err != nil { // late, but before the sweep
		t.Fatal(err)
	}
	for _, page := range []int{0, app.MaxSweepPage + 1} {
		if _, err := a.ful.Sweep(ctx, a.control, page, time.Minute, ignore); err == nil {
			t.Errorf("a page of %d accepted", page)
		}
	}
	for _, want := range []int{4, 0} {
		n, err := a.ful.Sweep(ctx, a.control, 1, time.Minute, func(f app.Finding) { t.Error(f) })
		if err != nil || n != (app.Swept{Canceled: want}) {
			t.Fatalf("swept %+v (%v), want %d canceled", n, err, want)
		}
		a.check(t)
		other.check(t)
	}
	if open := len(a.refunds(t)) + len(other.refunds(t)); open != 4 {
		t.Errorf("%d refunds asked for", open)
	}
	if err := other.ship(t, theirs[1]); err != nil {
		t.Errorf("one that was not due: %v", err)
	}
	// a role that row-level security binds would find nothing: it fails instead
	if _, err := a.ful.Sweep(ctx, a.db, 1, time.Minute, ignore); err == nil {
		t.Error("the application's role swept")
	}
}

// overdueReturn leaves the till a return past its time, of a suborder shipped and delivered.
func (w *till) overdueReturn(t testing.TB) platform.PublicID {
	t.Helper()
	s, parts := w.paid(t, "", map[int]int64{0: 1})
	if err := errors.Join(w.ship(t, parts[0]), w.deliver(parts[0])); err != nil {
		t.Fatal(err)
	}
	back := get(w.sendBack(t, s, parts[0], units{0: 1}))(t).ID
	w.late(t, back)
	return back
}

// A sweep goes on past a marketplace it cannot sweep and tells of it, and ends with its context,
// also while it waits for what holds a payment it refunds.
func TestTheSweepGoesOnPastWhatItCannotSweep(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	other := tillIn(t, shopIn(t, a.d, nil))
	s, parts := a.both(t)
	_, theirs := other.both(t)
	a.due(t, parts[0])
	other.due(t, theirs[0])
	gone := a.d.Platform(t, platform.RoleApp)
	if err := gone.SQL().Close(); err != nil {
		t.Fatal(err)
	}
	var found []app.Finding
	n, err := app.NewFulfillment(gone).Sweep(ctx, a.control, 1, time.Minute,
		func(f app.Finding) { found = append(found, f) })
	if err != nil || n != (app.Swept{}) || len(found) != 2 || found[0].Tenant != a.Tenant ||
		found[1].Tenant != other.Tenant || !errors.Is(found[0].Err, app.ErrNotSwept) ||
		!found[0].NeedsPerson() || found[0].Suborder != (platform.PublicID{}) {
		t.Fatalf("swept %+v (%v), found %+v", n, err, found)
	}

	// A payment another transaction holds, for longer than the sweep waits for a lock, costs the
	// marketplace its attempt. (Alone: an attempt short enough to end soon is one that load could
	// end for another too.)
	app.SetSweepLockWait(a.ful, time.Hour)
	if err := other.cancelDue(theirs[0]); err != nil {
		t.Fatal(err)
	}
	tx, pid := testpg.BeginScoped(t, a.DB(), a.Tenant, nil)
	if _, err := tx.Exec(intentLock, a.Tenant, s.Payment); err != nil {
		t.Fatal(err)
	}
	found = nil
	n, err = a.ful.Sweep(ctx, a.control, 1, 100*time.Millisecond,
		func(f app.Finding) { found = append(found, f) })
	if err != nil || n != (app.Swept{}) || len(found) != 1 ||
		found[0].Tenant != a.Tenant || !errors.Is(found[0].Err, context.DeadlineExceeded) {
		t.Fatalf("swept %+v (%v), found %+v", n, err, found)
	}
	// The server ends the transaction of an attempt its client gave up on after the client has
	// moved on; until then the shipment is held, and a sweep leaves it alone: wait on its lock.
	// Its COMMIT was sent with its statements, so that it may commit after all (sqlgen's
	// ErrCommitOutcomeUnknown), if the payment's lock goes before the server hears it was cut.
	ended := func() { a.superExec(t, shipmentLock, a.Tenant, parts[0].name) }
	ended()
	cut, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := a.ful.Sweep(cut, a.control, 1, time.Minute, func(f app.Finding) { t.Error(f) })
		done <- err
	}()
	testpg.WaitBlockedBy(t, a.DB(), pid, 1, done)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("a sweep cut short: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	ended()
	if n, err := a.ful.Sweep(ctx, a.control, 1, time.Minute,
		func(f app.Finding) { t.Error(f) }); err != nil || n.Canceled > 1 || n.Expired != 0 {
		t.Fatalf("swept %+v (%v), want the one that waited, or none: the one cut short", n, err)
	}
	if open := len(a.refunds(t)); open != 1 {
		t.Errorf("%d refunds open, want the one of the shipment that waited", open)
	}
	a.check(t)
}

// A shipment or return that another transaction holds is left to the next sweep, which does not
// wait for it: the rest of the page is done.
func TestTheSweepSkipsWhatAnotherHolds(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	var parts []part
	for range 3 {
		_, ps := a.paid(t, "", map[int]int64{0: 1})
		a.due(t, ps[0])
		parts = append(parts, ps[0])
	}
	held, free := a.overdueReturn(t), a.overdueReturn(t)
	tx, _ := testpg.BeginScoped(t, a.DB(), a.Tenant, nil)
	for _, lock := range []struct {
		sql string
		id  platform.PublicID
	}{{shipmentLock, parts[1].name}, {returnLock, held}} {
		if _, err := tx.Exec(lock.sql, a.Tenant, lock.id); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []app.Swept{{Canceled: 2, Expired: 1}, {}} {
		n, err := a.ful.Sweep(ctx, a.control, 10, time.Minute, func(f app.Finding) { t.Error(f) })
		if err != nil || n != want {
			t.Fatalf("swept %+v (%v), want %+v", n, err, want)
		}
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	a.refused(t, "not allowed", a.cancelDue(parts[0]), a.cancelDue(parts[2]), a.expire(free))
	n, err := a.ful.Sweep(ctx, a.control, 10, time.Minute, func(f app.Finding) { t.Error(f) })
	if err != nil || n != (app.Swept{Canceled: 1, Expired: 1}) {
		t.Fatalf("swept %+v (%v), want what was held", n, err)
	}
	if open := len(a.refunds(t)); open != 3 {
		t.Errorf("%d refunds open, want one of each canceled shipment", open)
	}
	a.check(t)
}

// A row that breaks an invariant fails the page it is in: the sweep takes the page apart, does
// the rest of it and of the pages after it, and tells of that row alone, once; so does every sweep,
// until the row is mended. Two such rows are two pages taken apart.
func TestTheSweepIsolatesARowTheDatabaseRefuses(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	var (
		sales []sale
		parts []part
	)
	for range 5 {
		s, ps := a.paid(t, "", map[int]int64{0: 1})
		a.due(t, ps[0])
		sales, parts = append(sales, s), append(parts, ps[0])
	}
	backs := []platform.PublicID{a.overdueReturn(t), a.overdueReturn(t)}
	// a hand edit: the payments of two shipments overdue are no longer captured, so that their
	// refunds cannot be opened
	poisoned := []int{1, 3}
	poison := func(status string) {
		t.Helper()
		for _, i := range poisoned {
			a.superExec(t, `UPDATE payments.intents SET status = $3
				WHERE tenant_id = $1 AND public_id = $2`, a.Tenant, sales[i].Payment, status)
		}
	}
	poison("authorized")
	for _, c := range []struct {
		page int
		want app.Swept
	}{{2, app.Swept{Canceled: 3, Expired: 2}}, {1, app.Swept{}}, {10, app.Swept{}}} {
		var found []app.Finding
		n, err := a.ful.Sweep(ctx, a.control, c.page, time.Minute,
			func(f app.Finding) { found = append(found, f) })
		if err != nil || n != c.want || len(found) != len(poisoned) {
			t.Fatalf("page %d: swept %+v (%v), found %+v", c.page, n, err, found)
		}
		for i, f := range found {
			if f.Suborder != parts[poisoned[i]].name || f.Tenant != a.Tenant ||
				platform.AssertionLabel(f.Err) == "" || !f.NeedsPerson() {
				t.Fatalf("page %d: found %+v", c.page, found)
			}
		}
	}
	poison("captured")
	a.refused(t, "not allowed", a.cancelDue(parts[0]), a.cancelDue(parts[4]), a.expire(backs[1]))
	if n, err := a.ful.Sweep(ctx, a.control, 2, time.Minute,
		func(f app.Finding) { t.Error(f) }); err != nil || n != (app.Swept{Canceled: 2}) {
		t.Fatalf("swept %+v (%v), want the ones mended", n, err)
	}
	if open := len(a.refunds(t)); open != 5 {
		t.Errorf("%d refunds open, want one of each canceled shipment", open)
	}
	a.check(t)
}

// A shipment whose payment another transaction holds for longer than the sweep waits for a lock is
// left to the next sweep, which takes it, and told of, as nothing a person has to look at; the rest
// of its page is done, and so is one that a held shipment comes before, in the read that takes
// apart a page that failed.
func TestTheSweepLeavesWhatWaitsTooLongToTheNext(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	var (
		sales []sale
		parts []part
	)
	for range 4 {
		s, ps := a.paid(t, "", map[int]int64{0: 1})
		a.due(t, ps[0])
		sales, parts = append(sales, s), append(parts, ps[0])
	}
	app.SetSweepLockWait(a.ful, 20*time.Millisecond) // which the lock held must outlast
	tx, _ := testpg.BeginScoped(t, a.DB(), a.Tenant, nil)
	if _, err := tx.Exec(shipmentLock, a.Tenant, parts[0].name); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(intentLock, a.Tenant, sales[2].Payment); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		page int
		want app.Swept
	}{{1, app.Swept{Canceled: 2}}, {10, app.Swept{}}} {
		var found []app.Finding
		n, err := a.ful.Sweep(ctx, a.control, c.page, time.Minute,
			func(f app.Finding) { found = append(found, f) })
		if err != nil || n != c.want || len(found) != 1 || found[0].Suborder != parts[2].name ||
			!errors.Is(found[0].Err, app.ErrHeld) || found[0].NeedsPerson() {
			t.Fatalf("page %d: swept %+v (%v), want %+v; found %+v", c.page, n, err, c.want, found)
		}
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	n, err := a.ful.Sweep(ctx, a.control, 10, time.Minute, func(f app.Finding) { t.Error(f) })
	if err != nil || n != (app.Swept{Canceled: 2}) {
		t.Fatalf("swept %+v (%v), want what was held", n, err)
	}
	if open := len(a.refunds(t)); open != 4 {
		t.Errorf("%d refunds open, want one of each canceled shipment", open)
	}
	a.check(t)
}

// What a sweep takes apart is a pipeline that failed for a row, wrapped or not: one the database
// refused for what it holds, or one that met another transaction (held); nothing else.
func TestASweepTakesApartWhatFailedForARow(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		err            error
		isolable, held bool
	}{
		{&pgconn.PgError{Code: "23514"}, true, false},
		{&pgconn.PgError{Code: "22003"}, true, false},
		{&pgconn.PgError{Code: "55P03"}, true, true},
		{fmt.Errorf("a page: %w", &pgconn.PgError{Code: "40P01"}), true, true},
		{&pgconn.PgError{Code: "40001"}, false, false},
		{&pgconn.PgError{Code: "42P01"}, false, false},
		{&pgconn.PgError{Code: "57014"}, false, false},
		{context.DeadlineExceeded, false, false},
		{sqlgen.ErrArgUnresolved, false, false},
	} {
		if app.Isolable(c.err) != c.isolable || app.Held(c.err) != c.held {
			t.Errorf("%v: isolable %v, held %v", c.err, app.Isolable(c.err), app.Held(c.err))
		}
	}
}

// One pipeline cancels every part of an order at once: a refund of each, reserved on the one
// payment, the events of both numbered one after the other, and each seller's stock given back.
func TestASweepCancelsEveryPartOfAnOrderAtOnce(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	for range 2 {
		_, parts := a.both(t)
		for _, p := range parts {
			a.due(t, p)
		}
	}
	// one pipeline, which no isolation of a refused row could stand in for
	if n, err := app.SweepOf(a.ful, ctx, a.Tenant, pastDue(nil)); err != nil ||
		n != (app.Swept{Canceled: 4}) {
		t.Fatalf("swept %+v (%v)", n, err)
	}
	if open := len(a.refunds(t)); open != 4 {
		t.Errorf("%d refunds open, want one of each canceled shipment", open)
	}
	a.check(t)
}

// A sweep of a marketplace takes what is overdue, the longest overdue first, a page at a time, up
// to MaxRunPages pages, and tells of a marketplace it did not finish.
func TestTheSweepOfAMarketplaceStopsAtItsLimit(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	var parts []part
	for range 3 {
		_, ps := a.paid(t, "", map[int]int64{0: 1})
		parts = append(parts, ps[0])
	}
	for _, i := range []int{2, 0, 1} { // the order they are due in
		a.due(t, parts[i])
	}
	capped := app.NewFulfillment(a.db)
	app.CapSweeps(capped, 2)
	var found []app.Finding
	n, err := capped.Sweep(ctx, a.control, 1, time.Minute,
		func(f app.Finding) { found = append(found, f) })
	if err != nil || n != (app.Swept{Canceled: 2}) || len(found) != 1 ||
		!errors.Is(found[0].Err, app.ErrRunCapped) || !found[0].NeedsPerson() {
		t.Fatalf("swept %+v (%v), found %+v", n, err, found)
	}
	a.refused(t, "not allowed", a.cancelDue(parts[2]), a.cancelDue(parts[0]))
	if err := a.cancelDue(parts[1]); err != nil {
		t.Fatalf("the one due last: %v", err)
	}
}

// pastTime names the till's shipment awaiting and its return requested past their time, one of
// each.
func (w *till) pastTime(t testing.TB) (l fulfillment.Late) {
	t.Helper()
	var shipment, sentBack int64
	if err := w.super.QueryRow(`SELECT (SELECT suborder_id FROM fulfillment.shipments
			WHERE tenant_id = $1 AND status = 'awaiting' AND ship_by <= statement_timestamp()),
		(SELECT id FROM fulfillment.returns
			WHERE tenant_id = $1 AND status = 'requested' AND receive_by <= statement_timestamp())`,
		w.Tenant).Scan(&shipment, &sentBack); err != nil {
		t.Fatal(err)
	}
	return fulfillment.Late{Suborders: []int64{shipment}, Returns: []int64{sentBack}}
}

// A pipeline of a sweep takes what was overdue at its instant, not after, and not what is not
// overdue now, whatever its instant, nor what it is told to leave; and it keeps to its marketplace
// by its own predicates, not only by row-level security: as a role that security does not bind, it
// takes nothing of another, also when told to, and what is another's takes no place in its page.
func TestASweepTakesWhatWasOverdueInItsMarketplace(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	other := tillIn(t, shopIn(t, a.d, nil))
	_, theirs := other.paid(t, "", map[int]int64{0: 1})
	other.due(t, theirs[0]) // overdue longer than what is the marketplace's
	back := other.overdueReturn(t)
	_, parts := a.paid(t, "", map[int]int64{0: 1})
	a.due(t, parts[0])
	a.overdueReturn(t)
	a.paid(t, "", map[int]int64{0: 1}) // to ship, and a return to receive, in their time
	s, sent := a.paid(t, "", map[int]int64{0: 1})
	if err := errors.Join(a.ship(t, sent[0]), a.deliver(sent[0])); err != nil {
		t.Fatal(err)
	}
	get(a.sendBack(t, s, sent[0], units{0: 1}))(t)
	ago := fulfillment.Pick{Before: time.Now().Add(-time.Hour), Limit: app.MaxSweepPage}
	if n, err := app.SweepOf(a.ful, ctx, a.Tenant, ago); err != nil || n != (app.Swept{}) {
		t.Fatalf("swept %+v (%v) of what was not due an hour ago", n, err)
	}
	mine, their := a.pastTime(t), other.pastTime(t)
	above := app.NewFulfillment(a.d.PlatformAboveSecurity(t))
	far := time.Now().AddDate(10, 0, 0)
	for _, c := range []struct {
		pick fulfillment.Pick
		want app.Swept
	}{
		{fulfillment.Pick{Before: far, Limit: app.MaxSweepPage, Only: &their}, app.Swept{}},
		{fulfillment.Pick{Before: far, Limit: app.MaxSweepPage, Except: mine}, app.Swept{}},
		{fulfillment.Pick{Before: far, Limit: 1}, app.Swept{Canceled: 1, Expired: 1}},
		{fulfillment.Pick{Before: far, Limit: app.MaxSweepPage}, app.Swept{}},
	} {
		if n, err := app.SweepOf(above, ctx, a.Tenant, c.pick); err != nil || n != c.want {
			t.Fatalf("swept %+v (%v) of %+v, want %+v of its own", n, err, c.pick, c.want)
		}
	}
	if err := errors.Join(other.cancelDue(theirs[0]), other.expire(back)); err != nil {
		t.Fatalf("another's: %v", err)
	}
	a.check(t)
	other.check(t)
}

// ---- Races ----

// shipmentLock selects the shipment's row, which every step of it writes first.
const shipmentLock = `SELECT 1 FROM fulfillment.shipments h JOIN orders.suborders s
	ON s.tenant_id = h.tenant_id AND s.id = h.suborder_id
	WHERE h.tenant_id = $1 AND s.public_id = $2 FOR UPDATE OF h`

// returnLock selects the return's row, which every step of it writes first.
const returnLock = `SELECT 1 FROM fulfillment.returns WHERE tenant_id = $1 AND public_id = $2
	FOR UPDATE`

// once runs the steps, all held at the lock, and requires that exactly one is accepted and every
// other refused as not allowed.
func (w *till) once(t *testing.T, lock string, args []any, steps ...func() error) (won int) {
	t.Helper()
	var (
		mu       sync.Mutex
		accepted []int
		all      []func() error
	)
	for i, step := range steps {
		all = append(all, func() error {
			err := step()
			if refusal(t, err) == "not allowed" {
				return nil
			}
			if err == nil {
				mu.Lock()
				defer mu.Unlock()
				accepted = append(accepted, i)
			}
			return err
		})
	}
	w.held(t, lock, args, all...)
	if len(accepted) != 1 {
		t.Fatalf("steps %v of %d were accepted, want one", accepted, len(steps))
	}
	return accepted[0]
}

// Of a seller shipping, a seller canceling and the deadline's cancel, in any order, one happens:
// the units either leave the shelf or are given back, and money is returned only in the latter.
func TestShipAndCancelEndInExactlyOne(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	for _, order := range [][]string{
		{"ship", "cancel"}, {"cancel", "ship"}, {"ship", "ship"}, {"cancel", "cancel"},
	} {
		_, parts := w.paid(t, "", map[int]int64{0: 1, 1: 2})
		p := parts[0]
		w.due(t, p)
		tracking := parcel(t)
		steps := map[string]func() error{
			"ship": func() error {
				_, err := w.ful.Ship(ctx, w.Tenant, p.seller, p.name, tracking)
				return err
			},
			"cancel": func() error { return w.cancel(p) },
		}
		var racing []func() error
		for _, name := range order {
			racing = append(racing, steps[name])
		}
		w.once(t, shipmentLock, []any{w.Tenant, p.name}, racing...)
		w.check(t)
	}
	_, parts := w.paid(t, "", map[int]int64{0: 1})
	if err := w.ship(t, parts[0]); err != nil {
		t.Fatal(err)
	}
	deliver := func() error { return w.deliver(parts[0]) }
	w.once(t, shipmentLock, []any{w.Tenant, parts[0].name}, deliver, deliver)
	w.check(t)

	// the sweep does not wait for a step: it leaves alone the shipment one holds, whatever becomes
	// of it, and takes it once nobody does, after which no step is taken
	for _, step := range []string{"ship", "cancel", "due"} {
		_, parts := w.paid(t, "", map[int]int64{0: 1, 1: 2})
		p := parts[0]
		w.due(t, p)
		tx, _ := testpg.BeginScoped(t, w.DB(), w.Tenant, nil)
		if _, err := tx.Exec(shipmentLock, w.Tenant, p.name); err != nil {
			t.Fatal(err)
		}
		w.refused(t, "not allowed", w.cancelDue(p))
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		if step == "ship" {
			if err := w.ship(t, p); err != nil {
				t.Fatal(err)
			}
		} else if err := map[string]func(part) error{"cancel": w.cancel,
			"due": w.cancelDue}[step](p); err != nil {
			t.Fatal(err)
		}
		w.refused(t, "not allowed", w.ship(t, p), w.cancel(p), w.cancelDue(p))
	}
}

// An answer about a refund that ended is no news only when it says what the refund ended as: one
// that says the money was returned of a refund recorded declined (a provider that forgot the key
// and returned it on a late repeat) is for a person to look at, and changes nothing.
func TestAnAnswerThatContradictsAnEndedRefundIsUnconfirmed(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	_, parts := w.both(t)
	id := w.canceled(t, parts[0])
	item, _, err := w.pay.BeginRefund(ctx, w.Tenant, id)
	item = get(item, err)(t)
	w.met(fakepay.Refund, fakepay.Decline)
	if got := w.refund(t, id); got != payments.RefundDeclined {
		t.Fatalf("the refund is %s", got)
	}
	w.fake.Script(nil)
	returned := w.through(answering{w.fake,
		func(_ fakepay.Op, r payments.Report) payments.Report {
			r.State = payments.StateRefunded
			return r
		}})
	if got, err := returned.AttemptRefund(ctx, item); !errors.Is(err, app.ErrUnconfirmed) ||
		got != payments.RefundDeclined {
		t.Errorf("returned of a declined refund: %s, %v", got, err)
	}
	if got, err := w.pay.AttemptRefund(ctx, item); err != nil || got != payments.RefundDeclined {
		t.Errorf("declined again: %s, %v", got, err)
	}
	w.check(t)
}

// Steps of the two suborders of one order take turns on what they share, the payment and the
// order's history, and both happen.
func TestStepsOfOneOrdersSubordersTakeTurns(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	const orderLock = `SELECT 1 FROM orders.orders o JOIN payments.intents i
		ON i.tenant_id = o.tenant_id AND i.order_id = o.id
		WHERE i.tenant_id = $1 AND i.public_id = $2 FOR UPDATE OF o`
	s, parts := w.both(t)
	cancel := func(p part) func() error { return func() error { return w.cancel(p) } }
	w.held(t, intentLock, []any{w.Tenant, s.Payment}, cancel(parts[0]), cancel(parts[1]))
	w.check(t)
	var refunding []func() error
	for _, id := range w.refunds(t) {
		refunding = append(refunding, func() error {
			_, err := w.pay.AdvanceRefund(ctx, w.Tenant, id)
			return err
		})
	}
	w.held(t, intentLock, []any{w.Tenant, s.Payment}, refunding...)
	w.check(t)

	s, parts = w.both(t)
	tracking := parcel(t)
	w.held(t, orderLock, []any{w.Tenant, s.Payment}, func() error {
		_, err := w.ful.Ship(ctx, w.Tenant, parts[0].seller, parts[0].name, tracking)
		return err
	}, cancel(parts[1]))
	w.check(t)
}

// Any number of workers refunding at once: the provider returns the money once, one event, one
// journal.
func TestRacingWorkersRefundOnce(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	for _, fault := range []fakepay.Fault{fakepay.OK, fakepay.Decline} {
		s, parts := w.both(t)
		id := w.canceled(t, parts[0])
		w.met(fakepay.Refund, fault)
		before, _ := w.intent(t, s.Payment)
		var workers []func() error
		for range 4 {
			workers = append(workers, func() error {
				got, err := w.pay.AdvanceRefund(ctx, w.Tenant, id)
				if err == nil && got == payments.RefundRequested {
					err = errors.New("a worker left the refund open")
				}
				return err
			})
		}
		w.held(t, `SELECT 1 FROM payments.refunds WHERE tenant_id = $1 AND public_id = $2
			FOR UPDATE`, []any{w.Tenant, id}, workers...)
		w.fake.Script(nil)
		if after, _ := w.intent(t, s.Payment); after.Version != before.Version+1 {
			t.Errorf("version %d to %d, want one change", before.Version, after.Version)
		}
		w.check(t)
	}
}

// ---- Round trips ----

// The path without pipelining ships, cancels, returns, refunds and pays out as the wire path does.
func TestTheSequentialPathFulfillsAsTheWirePathDoes(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	w := tillIn(t, shopIn(t, d, d.PlatformSequential(t, platform.RoleApp)))
	w.backorders(t, stocked)
	_, parts := w.both(t)
	if err := errors.Join(w.ship(t, parts[0]), w.deliver(parts[0])); err != nil {
		t.Fatal(err)
	}
	w.refused(t, "not allowed", w.ship(t, parts[0]), w.cancel(parts[0]))
	w.refund(t, w.canceled(t, parts[1]))
	w.check(t)
	s, more := w.both(t)
	if err := w.ship(t, more[0]); err != nil {
		t.Fatal(err)
	}
	back := get(w.sendBack(t, s, more[0], units{0: 1, 3: 1}))(t)
	_, bad := w.takeBack(t, more[0], back.ID, 4)
	w.refused(t, "bad restock", bad)
	get(w.takeBack(t, more[0], back.ID, 3))(t)
	w.settle(t)
	w.closes(t, parts[0], more[0])
	if got := w.payOut(t, 1); got != (app.Run{Released: 2, Opened: 1}) {
		t.Fatalf("a run: %+v", got)
	}
	w.send(t)
	w.check(t)
	_, short := w.paid(t, "", map[int]int64{0: stocked})
	w.refused(t, "nothing to commit", w.ship(t, short[0]))
}

// ---- Any interleaving ----

// fulfill ships, delivers, cancels (by the seller and by the deadline), returns, receives and
// expires, ends return windows, runs payouts and refunds and pays, the sales of w in the order of
// seed, with a provider that declines, delays and loses answers, and with workers overtaking one
// another around its calls. Every step is accepted or refused as the state of the shipment, its
// returns and the shelf say, the invariants hold after every action, and once the provider answers
// again every refund and payout ends and every seller has been paid what was released.
func fulfill(t *testing.T, w *till, seed uint64, got *reached) {
	t.Helper()
	r := rand.New(rand.NewPCG(seed, 5))
	control := w.d.Platform(t, platform.RoleOperator)
	var (
		of  [][]part // by sale
		all []part
	)
	for _, s := range w.sales {
		of = append(of, w.parts(t, s))
		all = append(all, of[len(of)-1]...)
	}
	faults := []fakepay.Fault{fakepay.OK, fakepay.OK, fakepay.OK, fakepay.Decline, fakepay.Pend,
		fakepay.Unreachable, fakepay.Lost}
	w.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault {
		return faults[r.IntN(len(faults))]
	})
	depth := 0
	var refund, payOut func()
	pay := w.through(meddling{w.fake, func() {
		if depth < 2 && r.IntN(5) == 0 {
			depth++
			defer func() { depth-- }()
			[]func(){refund, payOut}[r.IntN(2)]()
		}
	}})
	refund = func() {
		open := w.refunds(t)
		if len(open) == 0 {
			return
		}
		after, err := pay.AdvanceRefund(ctx, w.Tenant, open[r.IntN(len(open))])
		switch {
		case errors.Is(err, fakepay.ErrNoAnswer):
			got.add("refund unanswered")
		case err != nil:
			t.Fatalf("advance a refund: %v", err)
		case after == payments.RefundRequested:
			got.add("refund pending")
		case after == payments.RefundDone:
			got.add("refunded")
		default:
			got.add("refund declined")
		}
	}
	w.check(t)
	// state is the shipment's, and whether the shelf has every unit the suborder bought. Only
	// what the test did since the last check could change what it read, and every action of the
	// loops below ends in one.
	state := func(p part) (status string, short bool) {
		for _, sold := range w.last.Sales {
			for _, s := range sold.Split {
				if s.Name == p.name {
					status = s.Shipment
				}
			}
		}
		if err := w.super.QueryRow(`SELECT COALESCE(bool_or(k.on_hand < r.quantity), false)
			FROM orders.suborders s
			JOIN payments.intents i ON i.tenant_id = s.tenant_id AND i.order_id = s.order_id
			JOIN inventory.reservations r
				ON r.tenant_id = i.tenant_id AND r.holder = i.checkout_reference
			JOIN inventory.stock_items k ON k.tenant_id = r.tenant_id AND k.id = r.stock_item_id
				AND k.seller_id = s.seller_id
			WHERE s.tenant_id = $1 AND s.public_id = $2`, w.Tenant,
			p.name).Scan(&short); err != nil {
			t.Fatal(err)
		}
		return status, short
	}
	step := func(name string, p part, from string, run func(part) error, done string) {
		before, short := state(p)
		want := ""
		switch {
		case before == "" && name != "due": // a sweep is no one's step: it leaves it alone
			want = "not found"
		case before != from:
			want = "not allowed"
		case name == "ship" && short:
			want = "nothing to commit"
		}
		is := refusal(t, run(p))
		if is != want {
			t.Fatalf("seed %d: %s of a shipment %q (short %v) was refused %q, want %q", seed, name,
				before, short, is, want)
		}
		switch want {
		case "":
			got.add(done)
		case "nothing to commit":
			got.add("short shelf")
		default:
			got.add("refused")
		}
	}
	returns := returning{w: w, t: t, r: r, got: got, late: map[platform.PublicID]bool{}}
	payOut = func() {
		var open []payoutRow
		for _, p := range w.payoutRows(t) {
			if p.status == ledger.PayoutRequested {
				open = append(open, p)
			}
		}
		if len(open) == 0 || r.IntN(3) == 0 {
			// the control plane lists the marketplace for the runs when, and only when, its run
			// does something
			listed := slices.Contains(get(app.PayableMarketplaces(ctx, control))(t), w.Tenant)
			run := get(pay.PayOut(ctx, w.Tenant, 1+r.IntN(3), time.Minute, unexpected(t)))(t)
			if listed != (run != app.Run{}) {
				t.Fatalf("seed %d: listed %v for a run that did %+v", seed, listed, run)
			}
			if run.Released > 0 {
				got.add("released")
			}
			return
		}
		x := open[r.IntN(len(open))]
		after, err := pay.AdvancePayout(ctx, w.Tenant, x.id)
		switch {
		case errors.Is(err, fakepay.ErrNoAnswer):
			got.add("payout unanswered")
		case err != nil:
			t.Fatalf("advance a payout: %v", err)
		case after == ledger.PayoutRequested:
			got.add("payout pending")
			w.fake.ResolvePayouts(payments.Payee{Tenant: w.Tenant, Seller: x.seller},
				r.IntN(3) > 0)
		case after == ledger.PayoutPaid:
			got.add("paid out")
		default:
			got.add("payout failed")
		}
	}
	for range 40 {
		p := all[r.IntN(len(all))]
		switch n := r.IntN(20); {
		case n < 5:
			step("ship", p, "awaiting", func(p part) error { return w.ship(t, p) }, "shipped")
		case n < 7:
			step("deliver", p, "shipped", w.deliver, "delivered")
		case n < 9:
			step("cancel", p, "awaiting", w.cancel, "canceled by the seller")
		case n < 11:
			w.due(t, p)
			step("due", p, "awaiting", w.cancelDue, "canceled when due")
		case n < 17:
			refund()
		case n < 18:
			s := w.sales[r.IntN(len(w.sales))]
			w.fake.ResolveRefunds(s.Payment, r.IntN(3) > 0)
		default:
			// a delivery to the shop: what was backordered can ship
			it := w.items[r.IntN(2)]
			w.receive(t, it, stocked/2)
			w.received[it.variant] += stocked / 2
		}
		w.check(t)
	}
	// then, mostly, what becomes of what was shipped
	var sent []int // sales with a suborder that was
	for i, s := range w.sales {
		for _, p := range w.parts(t, s) {
			status, short := state(p)
			if status == "awaiting" && !short && r.IntN(4) > 0 {
				step("ship", p, "awaiting", func(p part) error { return w.ship(t, p) }, "shipped")
				w.check(t)
				status = "shipped"
			}
			if status == "shipped" || status == "delivered" {
				sent = append(sent, i)
			}
		}
	}
	for range 40 {
		i := r.IntN(len(w.sales))
		if len(sent) > 0 && r.IntN(6) > 0 {
			i = sent[r.IntN(len(sent))]
		}
		ps := of[i]
		p := ps[r.IntN(len(ps))]
		switch n := r.IntN(20); {
		case n < 6:
			returns.ask(w.sales[i], p)
		case n < 8:
			returns.receive(p)
		case n < 10:
			returns.expire(p)
		case n < 11:
			w.closes(t, p)
		case n < 17:
			payOut()
		case n < 18:
			refund()
		case n < 19:
			w.fake.ResolveRefunds(w.sales[i].Payment, r.IntN(3) > 0)
		default:
			w.superExec(t, `UPDATE payments.refunds SET resolution = 'paid by hand'
				WHERE tenant_id = $1 AND status = 'declined'`, w.Tenant)
		}
		w.check(t)
	}
	w.fake.Script(nil)
	pay = w.pay
	for _, s := range w.sales {
		w.fake.ResolveRefunds(s.Payment, r.IntN(3) > 0)
	}
	for _, id := range w.refunds(t) {
		if after := w.refund(t, id); after == payments.RefundRequested {
			t.Fatalf("seed %d: refund %v is still open", seed, id)
		}
	}
	// only a refused refund holds anything any longer, and every window ends
	for _, s := range w.books(t).Sales {
		for _, x := range s.Split {
			for _, back := range x.Returns {
				if back.Status == "requested" {
					w.late(t, back.ID)
					if err := w.expire(back.ID); err != nil {
						t.Fatal(err)
					}
				}
			}
		}
	}
	w.superExec(t, `UPDATE payments.refunds SET resolution = 'paid by hand'
		WHERE tenant_id = $1 AND status = 'declined'`, w.Tenant)
	w.closes(t, all...)
	for _, item := range []int{0, 4} { // both sellers
		w.fake.ResolvePayouts(payments.Payee{Tenant: w.Tenant, Seller: w.items[item].seller}, true)
	}
	for range 2 { // what was under way is ended first, then what is left is paid
		w.send(t)
		w.payOut(t, 2)
		w.send(t)
	}
	w.check(t)
	var owed, unreleased int
	if err := w.super.QueryRow(`SELECT
			(SELECT COALESCE(sum(CASE WHEN credit = 'seller_available' THEN amount_minor
					WHEN debit = 'seller_available' THEN -amount_minor END), 0)
				FROM ledger.postings WHERE tenant_id = $1),
			(SELECT count(*) FROM fulfillment.shipments h
				WHERE tenant_id = $1 AND return_by IS NOT NULL AND released_at IS NULL
					AND NOT EXISTS (SELECT 1 FROM payments.refunds f WHERE f.tenant_id = $1
						AND f.suborder_id = h.suborder_id AND f.status = 'declined'))`,
		w.Tenant).Scan(&owed, &unreleased); err != nil || owed != 0 || unreleased != 0 {
		t.Fatalf("seed %d: %d still owed, %d shipments not released (%v)", seed, owed,
			unreleased, err)
	}
}

// returning drives the returns of a till against a model of what they may do.
type returning struct {
	w    *till
	t    *testing.T
	r    *rand.Rand
	got  *reached
	late map[platform.PublicID]bool
}

// of is the suborder as the database has it; nil before it was paid for.
func (x returning) of(p part) *suborder {
	for _, s := range x.w.last.Sales {
		for _, part := range s.Split {
			if part.Name == p.name && part.Shipment != "" {
				return &part
			}
		}
	}
	return nil
}

// ask requests a return of some units, sometimes more than there are left.
func (x returning) ask(s sale, p part) {
	x.t.Helper()
	asked := units{}
	for _, item := range slices.Sorted(maps.Keys(s.buys)) { // in one order, as the seed's draws
		n := s.buys[item]
		if x.w.items[item].seller == p.seller && x.r.IntN(2) == 0 {
			asked[item] = 1 + x.r.Int32N(int32(min(n+1, 4)))
		}
	}
	if len(asked) == 0 {
		return
	}
	want := "not found"
	if now := x.of(p); now != nil {
		left := map[int64]int64{}
		for _, l := range now.Lines {
			left[l.Listing] = l.Quantity
		}
		open := false
		for _, back := range now.Returns {
			open = open || back.Status == "requested"
			for _, e := range back.Lines {
				if back.Status == "received" {
					left[e.Listing] -= e.Quantity
				}
			}
		}
		short := false
		for item, n := range asked {
			short = short || int64(n) > left[x.w.items[item].listing]
		}
		switch {
		case !fulfilled[now.Shipment].shipped || now.Closed || now.Released:
			want = "not allowed"
		case len(now.Returns) == orders.MaxReturns:
			want = "too many returns"
		case open:
			want = "return open"
		case short:
			want = "not returnable"
		default:
			want = ""
		}
	}
	_, err := x.w.sendBack(x.t, s, p, asked)
	if is := refusal(x.t, err); is != want {
		x.t.Fatalf("a return of %v was refused %q, want %q", asked, is, want)
	}
	if want == "" {
		x.got.add("return asked")
	} else {
		x.got.add("return refused")
	}
}

// one is a return of the suborder, the open one if there is one more often than not.
func (x returning) one(p part) *returned {
	now := x.of(p)
	if now == nil || len(now.Returns) == 0 {
		return nil
	}
	if last := &now.Returns[len(now.Returns)-1]; x.r.IntN(4) > 0 {
		return last
	}
	return &now.Returns[x.r.IntN(len(now.Returns))]
}

func (x returning) receive(p part) {
	x.t.Helper()
	back := x.one(p)
	if back == nil {
		return
	}
	var restock []int
	for item, it := range x.w.items {
		if x.r.IntN(2) == 0 && slices.ContainsFunc(back.Lines, func(e returnedLine) bool {
			return e.Listing == it.listing
		}) {
			restock = append(restock, item)
		}
	}
	want := "not allowed"
	if back.Status == "requested" {
		want = ""
		x.got.add("return received")
	}
	_, err := x.w.takeBack(x.t, p, back.ID, restock...)
	if is := refusal(x.t, err); is != want {
		x.t.Fatalf("the receipt of a %s return was refused %q", back.Status, is)
	}
}

func (x returning) expire(p part) {
	x.t.Helper()
	back := x.one(p)
	if back == nil {
		return
	}
	if x.r.IntN(2) == 0 {
		x.w.late(x.t, back.ID)
		x.late[back.ID] = true
	}
	want := "not allowed"
	if back.Status == "requested" && x.late[back.ID] {
		want = ""
		x.got.add("return expired")
	}
	if is := refusal(x.t, x.w.expire(back.ID)); is != want {
		x.t.Fatalf("the expiry of a %s return was refused %q", back.Status, is)
	}
}
