package fakepay_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/fakepay"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// The fake keeps what payments.Provider asks of a provider: the tests of payments rest on it.
func TestTheFakeKeepsTheContractOfAProvider(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	money, err := orders.NewMoney(500, "EUR")
	if err != nil {
		t.Fatal(err)
	}
	p := fakepay.New([]byte("s"))
	fault := fakepay.OK
	p.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault { return fault })
	state := func(r payments.Report, err error) payments.State {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return r.State
	}
	a, b, c := platform.PublicID{1}, platform.PublicID{2}, platform.PublicID{3}

	fault = fakepay.Unreachable
	if _, err := p.Authorize(ctx, "k", a, money); !errors.Is(err, fakepay.ErrNoAnswer) ||
		p.State(a) != payments.StateNone {
		t.Fatalf("unreachable: %v, %s", err, p.State(a))
	}
	fault = fakepay.Lost
	if _, err := p.Authorize(ctx, "k", a, money); !errors.Is(err, fakepay.ErrNoAnswer) ||
		p.State(a) != payments.StateAuthorized {
		t.Fatalf("lost: %v, %s", err, p.State(a))
	}
	// The key's answer again, whatever the script says now: a decline comes too late.
	fault = fakepay.Decline
	if s := state(p.Authorize(ctx, "k", a, money)); s != payments.StateAuthorized {
		t.Fatalf("repeated: %s", s)
	}
	if _, err := p.Authorize(ctx, "k", b, money); !errors.Is(err, fakepay.ErrKeyReused) {
		t.Fatalf("a key for another payment: %v", err)
	}
	fault = fakepay.OK
	if s := state(p.Capture(ctx, "c", a, money)); s != payments.StateCaptured {
		t.Fatalf("capture: %s", s)
	}
	state(p.Capture(ctx, "c", a, money))
	if got := p.Captures(a); !slices.Equal(got, []orders.Money{money}) {
		t.Fatalf("one key took %v", got)
	}
	if s := state(p.Void(ctx, "v", a)); s != payments.StateCaptured {
		t.Fatalf("a captured payment was voided: %s", s)
	}

	// A refund is made once per key, and asking again says where it is by then.
	for _, fault = range []fakepay.Fault{fakepay.Pend, fakepay.OK} {
		if s := state(p.Refund(ctx, "r", a, money)); s != payments.StatePending {
			t.Fatalf("refund: %s", s)
		}
	}
	p.ResolveRefunds(a, true)
	if s := state(p.Refund(ctx, "r", a, money)); s != payments.StateRefunded {
		t.Fatalf("the resolved refund: %s", s)
	}
	if got := p.Refunds(a); len(got) != 1 || got["r"] != money {
		t.Fatalf("one key returned %v", got)
	}
	if s := state(p.Refund(ctx, "r2", a, money)); s != payments.StateRefunded ||
		len(p.Refunds(a)) != 2 { // only the key keeps the money from being returned twice
		t.Fatalf("another key: %s, %v", s, p.Refunds(a))
	}
	if _, err := p.Refund(ctx, "r", b, money); !errors.Is(err, fakepay.ErrKeyReused) {
		t.Fatalf("a refund's key for another payment: %v", err)
	}
	if s := state(p.Refund(ctx, "rc", c, money)); s != payments.StateDeclined {
		t.Fatalf("a refund of money never taken: %s", s)
	}
	cut, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := p.Refund(cut, "r3", a, money); !errors.Is(err, context.Canceled) ||
		len(p.Refunds(a)) != 2 {
		t.Fatalf("a call cut short: %v", err)
	}

	// A payout is sent once per key, as a refund is; its payee and amount alone are asked under it.
	to, other := payments.Payee{Tenant: 1, Seller: 2}, payments.Payee{Tenant: 1, Seller: 3}
	for _, fault = range []fakepay.Fault{fakepay.Pend, fakepay.OK} {
		if s := state(p.Payout(ctx, "p", to, money)); s != payments.StatePending {
			t.Fatalf("payout: %s", s)
		}
	}
	p.ResolvePayouts(other, false) // not this one
	p.ResolvePayouts(to, true)
	if s := state(p.Payout(ctx, "p", to, money)); s != payments.StatePaid {
		t.Fatalf("the resolved payout: %s", s)
	}
	if got := p.Payouts(to); len(got) != 1 || got["p"] != money || len(p.Payouts(other)) != 0 {
		t.Fatalf("one key sent %v", got)
	}
	if _, err := p.Payout(ctx, "p", other, money); !errors.Is(err, fakepay.ErrKeyReused) {
		t.Fatalf("a payout's key for another seller: %v", err)
	}
	if _, err := p.Payout(ctx, "r", to, money); !errors.Is(err, fakepay.ErrKeyReused) {
		t.Fatalf("a refund's key for a payout: %v", err)
	}
	fault = fakepay.Decline
	if s := state(p.Payout(ctx, "p2", other, money)); s != payments.StateDeclined ||
		len(p.Payouts(other)) != 0 {
		t.Fatalf("a refused payout: %s", s)
	}
	fault = fakepay.OK

	// A void is final, also of a payment it has not heard of yet.
	if s := state(p.Void(ctx, "vb", b)); s != payments.StateVoided {
		t.Fatalf("void: %s", s)
	}
	if s := state(p.Authorize(ctx, "ab", b, money)); s != payments.StateVoided {
		t.Fatalf("authorized after its void: %s", s)
	}
	if s := state(p.Capture(ctx, "cb", b, money)); s != payments.StateDeclined ||
		len(p.Captures(b)) != 0 {
		t.Fatalf("captured after its void: %s", s)
	}

	fault = fakepay.Pend
	if s := state(p.Authorize(ctx, "ac", c, money)); s != payments.StatePending {
		t.Fatalf("pending: %s", s)
	}
	before := len(p.Mail())
	p.Resolve(c, true)
	p.Resolve(c, false) // decided already
	if s := state(p.Retrieve(ctx, c)); s != payments.StateAuthorized ||
		len(p.Mail()) != before+1 {
		t.Fatalf("resolved: %s, %d notifications", s, len(p.Mail())-before)
	}
	if _, err := payments.ParseNotification([]byte("s"), p.Mail()[before].Body,
		p.Mail()[before].Signature); err != nil {
		t.Fatal(err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := p.Void(canceled, "x", c); !errors.Is(err, context.Canceled) ||
		p.State(c) != payments.StateAuthorized {
		t.Fatalf("a canceled call: %v, %s", err, p.State(c))
	}
}
