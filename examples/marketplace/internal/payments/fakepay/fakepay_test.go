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
