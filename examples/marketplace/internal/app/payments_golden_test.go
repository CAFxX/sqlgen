package app_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/fakepay"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// The golden file of the payment state machine: what one Advance (or one notification) does
// today, from each state a payment can be in, for every answer the provider can give. It pins the
// decisions of app.Payments (which call, under which key, what an answer means, when the payment
// is given up) and what each move does to the order, its stock and its coupon, so that moving
// those decisions into the database can be checked against it case by case.
// SQLGEN_UPDATE_STATEMACHINE=1 rewrites it.
const stateMachineGolden = "testdata/statemachine.golden"

const stateMachineHeader = `# What one Advance of a payment, or one notification, does today.
# Written by TestPaymentStateMachineGolden (payments_golden_test.go). Each case:
#   the state the payment was brought to: overdue: its window has run out; lapsed: the hold of
#   its stock has, and was swept (one: of the second seller only; unswept: not swept); free: the
#   order costs nothing; coupon: it has one; split: two sellers; same stock: two lines of one
#   | the provider's answer to the first call (state, money: same/less/more/usd/zero, provider
#   payment: recorded/other/none; lost: no answer), to a later void unless the honest one, and
#   the provider's name unless "fake"; or the notification delivered (twice: delivered again)
#   calls:   what the provider was asked (# is the payment), in order
#   got:     the state Advance returned, and its error; or what the delivery says
#   stored:  what the database then has (v+: events added) of the payment and its order
#   next:    what the next Advance asks when no call is answered, and the state it returns
#   after:   what the database has after it, when it moved the payment
`

// errLost is a call of the provider that went unanswered.
var errLost = errors.New("no answer")

// answer is what the provider says about a payment: a state, about what money (same: the
// payment's, less or more of its currency, usd: its minor units in another currency, zero: none)
// and which provider payment (recorded: the one the payment has, or a new one when it has none;
// other: another one; none). lost is no answer at all.
type answer struct {
	state      payments.State
	amount, id string
	lost       bool
}

func (a answer) String() string {
	if a.lost {
		return "lost"
	}
	return fmt.Sprintf("%s %s %s", a.state, a.amount, a.id)
}

func (a answer) money(t testing.TB, of orders.Money) orders.Money {
	t.Helper()
	switch a.amount {
	case "same":
		return of
	case "less":
		return get(orders.NewMoney(of.Minor()-1, of.Currency()))(t)
	case "more":
		return get(orders.NewMoney(of.Minor()*10, of.Currency()))(t)
	case "usd":
		return get(orders.NewMoney(of.Minor(), "USD"))(t)
	}
	return orders.Money{}
}

// providerPayment is the id the answer names, unique to the payment in the marketplace.
func (a answer) providerPayment(in payments.Intent) string {
	switch a.id {
	case "recorded":
		if in.ProviderPayment != "" {
			return in.ProviderPayment
		}
		return "fresh:" + in.ID.String()
	case "other":
		return "other:" + in.ID.String()
	}
	return ""
}

// scripted is a provider that answers the first call it gets with first, a later void with void,
// and nothing else; it keeps the calls it got.
type scripted struct {
	t           testing.TB
	name        string
	in          payments.Intent // the payment, as it was before the calls
	first, void answer

	mu    sync.Mutex
	calls []string
}

func (s *scripted) Name() string { return s.name }

func (s *scripted) answer(op fakepay.Op, key string, amount *orders.Money) (payments.Report,
	error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	call := string(op)
	if key != "" {
		call += " " + strings.ReplaceAll(key, s.in.ID.String(), "#")
	}
	if amount != nil {
		call += " " + amount.String()
	}
	s.calls = append(s.calls, call)
	a := answer{lost: true}
	switch {
	case len(s.calls) == 1:
		a = s.first
	case op == fakepay.Void:
		a = s.void
	}
	if a.lost {
		return payments.Report{}, errLost
	}
	return payments.Report{State: a.state, ID: a.providerPayment(s.in),
		Amount: a.money(s.t, s.in.Amount)}, nil
}

func (s *scripted) Authorize(_ context.Context, key string, _ platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	return s.answer(fakepay.Authorize, key, &amount)
}

func (s *scripted) Capture(_ context.Context, key string, _ platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	return s.answer(fakepay.Capture, key, &amount)
}

func (s *scripted) Void(_ context.Context, key string, _ platform.PublicID) (payments.Report,
	error) {
	return s.answer(fakepay.Void, key, nil)
}

func (s *scripted) Retrieve(_ context.Context, _ platform.PublicID) (payments.Report, error) {
	return s.answer(fakepay.Retrieve, "", nil)
}

func (s *scripted) Refund(context.Context, string, platform.PublicID,
	orders.Money) (payments.Report, error) {
	s.t.Error("a payment's step asked for a refund")
	return payments.Report{}, errLost
}

func (s *scripted) Payout(context.Context, string, payments.Payee,
	orders.Money) (payments.Report, error) {
	s.t.Error("a payment's step asked for a payout")
	return payments.Report{}, errLost
}

// start is a state a payment is brought to through the real flow, and what its order is.
type start struct {
	status  payments.Status
	overdue bool
	lapsed  string // "", "all", "one" (the second seller's), "unswept"
	order   string // "", "free", "coupon", "split", "same stock"
}

func (s start) String() string {
	out := string(s.status)
	if s.order != "" {
		out += " " + s.order
	}
	if s.overdue {
		out += " overdue"
	}
	switch s.lapsed {
	case "all":
		out += " lapsed"
	case "":
	default:
		out += " lapsed " + s.lapsed
	}
	return out
}

// notice is a notification about the payment: of a kind, about what money and which provider
// payment (as an answer says them), delivered once or twice.
type notice struct {
	kind  payments.Status
	about answer
	twice bool
}

type stateCase struct {
	from        start
	provider    string // "" is "fake", the payment's own
	first, void answer
	notify      *notice
}

func (c stateCase) String() string {
	out := c.from.String() + " | "
	if n := c.notify; n != nil {
		out += fmt.Sprintf("notified %s %s %s", n.kind, n.about.amount, n.about.id)
		if n.twice {
			out += " twice"
		}
		return out
	}
	out += "first: " + c.first.String()
	if c.void != honestVoid {
		out += ", void: " + c.void.String()
	}
	if c.provider != "" {
		out += ", by " + c.provider
	}
	return out
}

// honestVoid is what the provider answers to a void of a payment it holds no money of.
var honestVoid = answer{state: payments.StateVoided, amount: "zero", id: "recorded"}

var lost = answer{lost: true}

// stateCases is every case of the golden file.
func stateCases() []stateCase {
	// Every answer about the payment's money and about other money, and every answer that makes
	// no sense where the payment is. The provider payment matters only once the money fits.
	var firsts []answer
	for _, s := range []payments.State{payments.StatePending, payments.StateAuthorized,
		payments.StateDeclined, payments.StateCaptured} {
		for _, amount := range []string{"same", "less", "more", "usd"} {
			firsts = append(firsts, answer{state: s, amount: amount, id: "recorded"})
		}
		firsts = append(firsts, answer{state: s, amount: "same", id: "other"},
			answer{state: s, amount: "same", id: "none"})
	}
	firsts = append(firsts,
		answer{state: payments.StateRefunded, amount: "same", id: "recorded"},
		answer{state: payments.StateRefunded, amount: "same", id: "other"},
		answer{state: payments.StateVoided, amount: "zero", id: "recorded"},
		answer{state: payments.StateVoided, amount: "same", id: "recorded"},
		answer{state: payments.StateVoided, amount: "less", id: "recorded"},
		answer{state: payments.StateVoided, amount: "usd", id: "recorded"},
		answer{state: payments.StateVoided, amount: "zero", id: "other"},
		answer{state: payments.StateVoided, amount: "zero", id: "none"},
		answer{state: payments.StateNone, amount: "zero", id: "none"},
		lost)
	voids := []answer{honestVoid, {state: payments.StateVoided, amount: "zero", id: "other"},
		{state: payments.StateVoided, amount: "zero", id: "none"},
		{state: payments.StateCaptured, amount: "same", id: "recorded"},
		{state: payments.StatePending, amount: "same", id: "recorded"},
		{state: payments.StateNone, amount: "zero", id: "none"}, lost}
	same := func(s payments.State) answer {
		return answer{state: s, amount: "same", id: "recorded"}
	}

	var cases []stateCase
	add := func(from start, first answer) {
		cases = append(cases, stateCase{from: from, first: first, void: honestVoid})
	}
	for _, overdue := range []bool{false, true} {
		for _, status := range []payments.Status{payments.RequiresAuthorization,
			payments.AuthorizationPending, payments.Capturing} {
			for _, a := range firsts {
				// nothing is recorded before the first answer: any id is a new one
				if a.id != "other" || status != payments.RequiresAuthorization {
					add(start{status: status, overdue: overdue}, a)
				}
			}
		}
		// authorized: no call while the stock is held; a void, the first call, once it lapsed
		for _, order := range []string{"", "split", "same stock"} {
			add(start{status: payments.Authorized, overdue: overdue, order: order}, lost)
		}
		for _, v := range voids {
			add(start{status: payments.Authorized, overdue: overdue, lapsed: "all"}, v)
		}
		for _, lapsed := range []string{"one", "all"} {
			add(start{status: payments.Authorized, overdue: overdue, order: "split",
				lapsed: lapsed}, honestVoid)
		}
		add(start{status: payments.Authorized, overdue: overdue, order: "same stock",
			lapsed: "all"}, honestVoid)
		add(start{status: payments.Capturing, overdue: overdue, order: "split"},
			same(payments.StateCaptured))
		add(start{status: payments.Authorized, overdue: overdue, lapsed: "unswept"}, honestVoid)
		for _, status := range []payments.Status{payments.RequiresAuthorization,
			payments.Authorized, payments.Capturing, payments.Captured} {
			add(start{status: status, overdue: overdue, order: "free"}, lost)
		}
		add(start{status: payments.Authorized, overdue: overdue, order: "free", lapsed: "all"},
			lost)
	}
	// the answers that lead to a void, with every answer to it
	for _, c := range []stateCase{
		{from: start{status: payments.RequiresAuthorization, overdue: true},
			first: same(payments.StatePending)},
		{from: start{status: payments.RequiresAuthorization, overdue: true},
			first: answer{state: payments.StateNone, amount: "zero", id: "none"}},
		{from: start{status: payments.RequiresAuthorization, overdue: true},
			first: answer{state: payments.StateAuthorized, amount: "less", id: "recorded"}},
		{from: start{status: payments.AuthorizationPending, overdue: true},
			first: same(payments.StatePending)},
		{from: start{status: payments.Capturing}, first: same(payments.StateDeclined)},
		{from: start{status: payments.Capturing},
			first: answer{state: payments.StateVoided, amount: "zero", id: "recorded"}},
	} {
		for _, v := range voids[1:] {
			c.void = v
			cases = append(cases, c)
		}
	}
	// answers of a provider other than the payment's
	for _, c := range []stateCase{
		{from: start{status: payments.RequiresAuthorization},
			first: same(payments.StateAuthorized)},
		{from: start{status: payments.AuthorizationPending},
			first: same(payments.StateAuthorized)},
		{from: start{status: payments.Capturing}, first: same(payments.StateCaptured)},
		{from: start{status: payments.Capturing}, first: same(payments.StateDeclined)},
	} {
		c.void, c.provider = honestVoid, "acme"
		cases = append(cases, c)
	}
	// what a payment that ends without money gives back: the coupon too
	for _, c := range []stateCase{
		{from: start{status: payments.RequiresAuthorization}, first: same(payments.StateDeclined)},
		{from: start{status: payments.RequiresAuthorization, overdue: true},
			first: same(payments.StatePending)},
		{from: start{status: payments.Authorized, lapsed: "all"}, first: honestVoid},
		{from: start{status: payments.Capturing}, first: same(payments.StateDeclined)},
		{from: start{status: payments.Capturing}, first: same(payments.StateCaptured)},
	} {
		c.from.order, c.void = "coupon", honestVoid
		cases = append(cases, c)
	}
	for _, status := range []payments.Status{payments.Captured, payments.Expired,
		payments.Declined, payments.Failed} {
		add(start{status: status}, lost)
	}
	// notifications, from each state
	for _, status := range []payments.Status{payments.RequiresAuthorization,
		payments.AuthorizationPending, payments.Authorized, payments.Capturing,
		payments.Expired, payments.Captured} {
		for _, kind := range []payments.Status{payments.Authorized, payments.Declined,
			payments.Captured} {
			for _, about := range []answer{{amount: "same", id: "recorded"},
				{amount: "less", id: "recorded"}, {amount: "more", id: "recorded"},
				{amount: "usd", id: "recorded"},
				{amount: "same", id: "other"}} {
				cases = append(cases, stateCase{from: start{status: status},
					notify: &notice{kind: kind, about: about}})
			}
		}
	}
	for _, c := range []struct {
		status payments.Status
		kind   payments.Status
		amount string
	}{
		{payments.RequiresAuthorization, payments.Authorized, "same"},
		{payments.Capturing, payments.Captured, "same"},
		{payments.Capturing, payments.Captured, "less"},
	} {
		cases = append(cases, stateCase{from: start{status: c.status}, notify: &notice{
			kind: c.kind, about: answer{amount: c.amount, id: "recorded"}, twice: true}})
	}
	return cases
}

// goldenShop is the stock the cases buy.
type goldenShop struct {
	*till
	plain     []item // each with stock enough for every case: spread so that checkouts do not
	split     item   // queue on one stock item; split is another seller's stock of plain[0]
	sameStock item   // another listing of plain[1]'s stock
	unswept   item   // bought by the unswept cases only
	faults    sync.Map
}

// TestPaymentStateMachineGolden runs each case on a payment of its own and compares what came of
// it with the golden file.
func TestPaymentStateMachineGolden(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	g := &goldenShop{till: w, plain: w.shop.items(t, "golden", 1000, 700, 700, 700, 700)}
	g.split = w.offer(t, w.seller(t, "golden-roaster"), g.plain[0], 700, 1000)
	g.sameStock = w.listed(t, w.Seller, g.plain[1], "used", 400)
	g.unswept = w.shop.items(t, "golden unswept", 10, 700)[0]
	// the faults the fake meets, by payment: how a payment is brought to its start
	w.fake.Script(func(op fakepay.Op, id platform.PublicID) fakepay.Fault {
		if f, ok := g.faults.Load(id); ok && (op == fakepay.Authorize || op == fakepay.Capture) {
			return f.(map[fakepay.Op]fakepay.Fault)[op]
		}
		return fakepay.OK
	})
	cases := stateCases()
	got := make([]string, len(cases))
	run := func(name string, unswept bool) {
		t.Run(name, func(t *testing.T) {
			for i, c := range cases {
				if (c.from.lapsed == "unswept") != unswept {
					continue
				}
				t.Run(fmt.Sprint(i), func(t *testing.T) {
					if !unswept { // whose checkouts would give back each other's holds
						t.Parallel()
					}
					got[i] = c.String() + "\n\t" + g.run(t, i, c) + "\n"
				})
			}
		})
	}
	run("cases", false)
	// Apart, and one at a time, so that no other case's sweep or checkout gives the lapsed hold
	// back first.
	run("unswept", true)
	text := stateMachineHeader + strings.Join(got, "")
	if os.Getenv("SQLGEN_UPDATE_STATEMACHINE") != "" {
		if err := os.WriteFile(stateMachineGolden, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(stateMachineGolden)
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != text {
		t.Errorf("%s differs (SQLGEN_UPDATE_STATEMACHINE=1 rewrites it):\n%s", stateMachineGolden,
			differences(string(want), got))
	}
}

// differences lists the cases whose block is not the golden file's, up to 10.
func differences(want string, got []string) string {
	blocks := map[string]string{}
	header := ""
	for line := range strings.Lines(want) {
		switch {
		case strings.HasPrefix(line, "#"):
		case strings.HasPrefix(line, "\t"):
			blocks[header] += line
		default:
			header = line
			blocks[header] = line
		}
	}
	var out []string
	for _, block := range got {
		header, _, _ := strings.Cut(block, "\n")
		if old := blocks[header+"\n"]; old != block && len(out) < 10 {
			out = append(out, fmt.Sprintf("want:\n%sgot:\n%s", old, block))
		}
	}
	if len(out) == 0 {
		return "the cases are the same; the header, or their order, is not"
	}
	return strings.Join(out, "")
}

// advancesTo is how many Advances with the fake provider bring a new payment to a state.
var advancesTo = map[payments.Status]int{payments.AuthorizationPending: 1,
	payments.Authorized: 1, payments.Capturing: 2, payments.Captured: 3, payments.Expired: 1,
	payments.Declined: 1, payments.Failed: 3}

// faultsTo are the faults the fake meets on the way to a state.
var faultsTo = map[payments.Status]map[fakepay.Op]fakepay.Fault{
	payments.AuthorizationPending: {fakepay.Authorize: fakepay.Pend},
	payments.Declined:             {fakepay.Authorize: fakepay.Decline},
	payments.Failed:               {fakepay.Capture: fakepay.Decline},
}

// run brings a new payment to the case's start, applies the case (one Advance with its answers,
// or the notification), and says what the provider was asked, what came of it, what the database
// then has, and what the next Advance asks.
func (g *goldenShop) run(t *testing.T, i int, c stateCase) string {
	w := g.till
	lines, code := []cartLine{{g.plain[i%len(g.plain)], 1}}, ""
	switch c.from.order {
	case "free":
		lines, code = []cartLine{{w.items[2], 1}}, "TENOFF" // 1, 500 off
	case "coupon":
		lines, code = []cartLine{{w.items[1], 1}}, "TENOFF" // 1300, 500 off
	case "split":
		lines = []cartLine{{g.plain[0], 1}, {g.split, 1}}
	case "same stock":
		lines = []cartLine{{g.plain[1], 1}, {g.sameStock, 1}}
	}
	if c.from.lapsed == "unswept" {
		lines = []cartLine{{g.unswept, 1}}
	}
	buyer := w.Party(t, fmt.Sprint("golden buyer ", i))
	w.fill(t, buyer, lines...)
	req := w.ask(t, buyer, fmt.Sprint("golden-", i), code)
	id := get(w.a.Checkout(ctx, w.Tenant, buyer, req))(t).Payment
	if (req.Due().Minor() == 0) != (c.from.order == "free") {
		t.Fatalf("due %v", req.Due())
	}
	if f, ok := faultsTo[c.from.status]; ok {
		g.faults.Store(id, f)
	}
	overdue := func() {
		w.superExec(t, `UPDATE payments.intents SET expires_at = statement_timestamp()
			WHERE tenant_id = $1 AND public_id = $2`, w.Tenant, id)
	}
	if c.from.status == payments.Expired {
		overdue() // nothing answered: the authorization is given up
	}
	for range advancesTo[c.from.status] {
		get(w.pay.Advance(ctx, w.Tenant, id))(t)
	}
	if c.from.overdue {
		overdue()
	}
	if c.from.lapsed != "" {
		var seller *int64 // every seller's hold
		if c.from.lapsed == "one" {
			seller = &g.split.seller
		}
		w.superExec(t, `UPDATE inventory.reservations r
			SET created_at = created_at - interval '1 hour',
				expires_at = expires_at - interval '1 hour'
			FROM inventory.stock_items s
			WHERE r.tenant_id = $1 AND r.holder = $2 AND s.tenant_id = r.tenant_id
				AND s.id = r.stock_item_id AND s.seller_id = COALESCE($3::bigint, s.seller_id)`,
			w.Tenant, fmt.Sprintf("checkout:%d:golden-%d", buyer, i), seller)
		if c.from.lapsed != "unswept" {
			w.sweep(t) // given back now, not by whichever later checkout sweeps first
		}
	}
	before, _ := w.intent(t, id)
	if before.Status != c.from.status {
		t.Fatalf("brought to %s, not %s", before.Status, c.from.status)
	}

	var out string
	if c.notify != nil {
		out = "got: " + g.deliver(t, before, *c.notify)
	} else {
		name := c.provider
		if name == "" {
			name = w.fake.Name()
		}
		provider := &scripted{t: t, name: name, in: before, first: c.first, void: c.void}
		after, err := w.through(provider).Advance(ctx, w.Tenant, id)
		out = fmt.Sprintf("calls: %s\n\tgot: %s %s", list(provider.calls), after.Status,
			errClass(t, err))
	}
	stored, version := w.stored(t, before)
	out += "\n\t" + stored

	probe := &scripted{t: t, name: w.fake.Name(), in: before, first: lost, void: lost}
	next, err := w.through(probe).Advance(ctx, w.Tenant, id)
	out += fmt.Sprintf("\n\tnext: %s -> %s %s", list(probe.calls), next.Status,
		errClass(t, err))
	if next.Version != version {
		after, _ := w.stored(t, before)
		out += "\n\tafter: " + strings.TrimPrefix(after, "stored: ")
	}
	return out
}

// deliver delivers the notice about the payment, once or twice, and says what came of it.
func (g *goldenShop) deliver(t *testing.T, in payments.Intent, n notice) string {
	about := n.about.providerPayment(in)
	amount := n.about.money(t, in.Amount)
	m := notification(t, secret, map[string]any{"id": "evt:" + in.ID.String(),
		"type": n.kind, "payment": in.ID, "provider_payment": about,
		"amount_minor": amount.Minor(), "currency": amount.Currency()})
	deliver := func() string {
		d, err := g.pay.Notify(ctx, g.Tenant, m.Body, m.Signature)
		return fmt.Sprintf("%s %q duplicate=%t %s", d.Outcome, d.Reason, d.Duplicate,
			errClass(t, err))
	}
	out := deliver()
	if n.twice {
		out += ", then " + deliver()
	}
	return out
}

func list(calls []string) string {
	if len(calls) == 0 {
		return "none"
	}
	return strings.Join(calls, "; ")
}

func errClass(t testing.TB, err error) string {
	t.Helper()
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, app.ErrUnconfirmed):
		return "unconfirmed"
	case errors.Is(err, errLost):
		return "unanswered"
	}
	t.Errorf("unexpected error: %v", err)
	return "error"
}

// stored is what the database has of the payment and its order, and what changed since before;
// and the payment's version.
func (w *till) stored(t testing.TB, before payments.Intent) (string, int) {
	t.Helper()
	var (
		status, provider, pp, order, events, holds, coupon string
		version, journals, shipments                       int
	)
	if err := w.super.QueryRow(`SELECT i.status, i.version, COALESCE(i.provider, ''),
			COALESCE(i.provider_payment_id, ''), o.status,
			COALESCE((SELECT string_agg(e.kind, ' ' ORDER BY e.sequence) FROM payments.events e
				WHERE e.tenant_id = i.tenant_id AND e.intent_id = i.id AND e.sequence > $3), ''),
			COALESCE((SELECT string_agg(r.status, ' ' ORDER BY r.id)
				FROM inventory.reservations r
				WHERE r.tenant_id = i.tenant_id AND r.holder = i.checkout_reference), ''),
			COALESCE((SELECT string_agg(CASE WHEN r.returned_at IS NULL THEN 'redeemed'
					ELSE 'returned' END, ' ' ORDER BY r.id) FROM pricing.redemptions r
				WHERE r.tenant_id = i.tenant_id AND r.reference = i.checkout_reference), ''),
			(SELECT count(*) FROM ledger.journals j
				WHERE j.tenant_id = i.tenant_id AND j.reference = 'capture:' || i.public_id),
			(SELECT count(*) FROM fulfillment.shipments h JOIN orders.suborders s
				ON s.tenant_id = h.tenant_id AND s.id = h.suborder_id
				WHERE s.tenant_id = o.tenant_id AND s.order_id = o.id)
		FROM payments.intents i
		JOIN orders.orders o ON o.tenant_id = i.tenant_id AND o.id = i.order_id
		WHERE i.tenant_id = $1 AND i.public_id = $2`, w.Tenant, before.ID,
		before.Version).Scan(&status, &version, &provider, &pp, &order, &events, &holds, &coupon,
		&journals, &shipments); err != nil {
		t.Fatal(err)
	}
	switch pp {
	case "":
	case before.ProviderPayment:
		pp = "recorded"
	case before.ID.String(): // free's
		pp = "payment"
	case "fresh:" + before.ID.String(), "other:" + before.ID.String():
		pp, _, _ = strings.Cut(pp, ":")
	default:
		t.Errorf("provider payment %q", pp)
	}
	for _, s := range []*string{&events, &provider, &pp, &coupon} {
		if *s == "" {
			*s = "none"
		}
	}
	return fmt.Sprintf("stored: %s v+%d events: %s provider: %s/%s order: %s holds: %s "+
		"coupon: %s journals: %d shipments: %d", status, version-before.Version, events,
		provider, pp, order, holds, coupon, journals, shipments), version
}
