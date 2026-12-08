package app_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/fakepay"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// meddling is the fake provider with other things happening while it is called: before it acts, and
// after it acted and before the caller hears of it. That is where another worker or a notification
// can overtake a worker, which holds no transaction then. Nothing runs in parallel, so a seed
// replays one interleaving exactly.
type meddling struct {
	*fakepay.Provider
	meanwhile func()
}

func (m meddling) Authorize(ctx context.Context, key string, id platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	m.meanwhile()
	defer m.meanwhile()
	return m.Provider.Authorize(ctx, key, id, amount)
}

func (m meddling) Capture(ctx context.Context, key string, id platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	m.meanwhile()
	defer m.meanwhile()
	return m.Provider.Capture(ctx, key, id, amount)
}

func (m meddling) Void(ctx context.Context, key string,
	id platform.PublicID) (payments.Report, error) {
	m.meanwhile()
	defer m.meanwhile()
	return m.Provider.Void(ctx, key, id)
}

func (m meddling) Refund(ctx context.Context, key string, id platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	m.meanwhile()
	defer m.meanwhile()
	return m.Provider.Refund(ctx, key, id, amount)
}

func (m meddling) Payout(ctx context.Context, key string, to payments.Payee,
	amount orders.Money) (payments.Report, error) {
	m.meanwhile()
	defer m.meanwhile()
	return m.Provider.Payout(ctx, key, to, amount)
}

func (m meddling) Retrieve(ctx context.Context,
	id platform.PublicID) (payments.Report, error) {
	m.meanwhile()
	defer m.meanwhile()
	return m.Provider.Retrieve(ctx, id)
}

// reached counts what the interleavings got to, so that the property cannot pass by never getting
// anywhere.
type reached struct {
	mu   sync.Mutex
	what map[string]int
}

func (r *reached) add(what string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.what[what]++
}

// Whatever order the workers, the provider's answers (declines, delays, calls that fail before or
// after acting), its notifications (repeated, reordered, withheld) and the passing of the payment
// window and of the holds (and their sweep) come in, the invariants hold after every action, and
// once the provider answers again every payment ends.
func TestPaymentsHoldUnderAnyInterleaving(t *testing.T) {
	t.Parallel()
	got := &reached{what: map[string]int{}}
	t.Cleanup(func() {
		for _, want := range []string{"captured", "declined", "expired", "voided", "failed",
			"applied", "stale", "duplicate", "unanswered", "overtaken", "backorder captured",
			"lapsed", "shipped", "delivered", "canceled by the seller", "canceled when due",
			"refused", "short shelf", "refunded", "refund declined", "refund pending",
			"refund unanswered", "return asked", "return refused", "return received",
			"return expired", "released", "paid out", "payout failed", "payout pending",
			"payout unanswered"} {
			if got.what[want] == 0 && !t.Failed() {
				t.Errorf("no interleaving reached %q: %v", want, got.what)
			}
		}
	})
	for seed := range uint64(16) {
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) {
			t.Parallel()
			w := newTill(t)
			interleave(t, w, seed, got, func(advance func(int)) {
				for i := range w.sales {
					for range maxSteps {
						advance(i)
					}
				}
			})
			fulfill(t, w, seed, got)
		})
	}
}

// interleave sells in w, plays the interleaving of seed, and has finish end every payment once the
// provider answers again (advance is one attempt at a sale's).
func interleave(t *testing.T, w *till, seed uint64, got *reached,
	finish func(advance func(int))) {
	r := rand.New(rand.NewPCG(seed, 22))
	w.backorders(t, stocked)
	backorder := r.IntN(4) // one of the sales is of more units than are on the shelf
	for i, code := range []string{"TENOFF", "", "TENOFF", ""} {
		units := 1 + r.Int64N(3)
		if i == backorder {
			units += stocked
		}
		buys := map[int]int64{r.IntN(2): units}
		if i == 1 {
			buys[3] = 1 // the same variant as item 0, listed again: one reservation for both
		}
		if i > 1 {
			buys[4] = units // of another seller: a suborder each
		}
		w.sell(t, code, buys)
	}
	var log []string
	note := func(format string, args ...any) { log = append(log, fmt.Sprintf(format, args...)) }
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(strings.Join(log, "\n"))
		}
	})

	faults := []fakepay.Fault{fakepay.OK, fakepay.OK, fakepay.OK, fakepay.OK, fakepay.OK,
		fakepay.Decline, fakepay.Pend, fakepay.Unreachable, fakepay.Lost, fakepay.Lost}
	w.fake.Script(func(op fakepay.Op, _ platform.PublicID) fakepay.Fault {
		f := faults[r.IntN(len(faults))]
		note("  %s meets %d", op, f)
		return f
	})

	var act func(depth int)
	depth := 0
	pay := w.through(meddling{w.fake, func() {
		if depth < 2 && r.IntN(5) == 0 {
			got.add("overtaken")
			act(depth + 1)
		}
	}})
	advance := func(i int) {
		note("%*sadvance %d", 2*depth, "", i)
		in, err := pay.Advance(ctx, w.Tenant, w.sales[i].Payment)
		switch {
		case errors.Is(err, fakepay.ErrNoAnswer):
			got.add("unanswered")
		case err != nil:
			t.Fatalf("advance %d: %v", i, err)
		}
		note("%*s-> %s", 2*depth, "", in.Status)
	}
	deliver := func() {
		mail := w.fake.Mail()
		if len(mail) == 0 {
			return
		}
		// any notification sent so far: old ones again, new ones early or never
		m := mail[r.IntN(len(mail))]
		d := w.notify(t, m)
		note("%*sdeliver %s -> %+v", 2*depth, "", m.Body, d)
		if d.Outcome == payments.Rejected {
			t.Fatalf("the provider's own notification was rejected: %s: %+v", m.Body, d)
		}
		got.add(string(d.Outcome))
		if d.Duplicate {
			got.add("duplicate")
		}
	}
	act = func(d int) {
		outer := depth
		depth = d
		defer func() { depth = outer }()
		i := r.IntN(len(w.sales))
		switch n := r.IntN(20); {
		case n < 11:
			advance(i)
		case n < 15:
			deliver()
		case n < 16:
			note("%*ssweep", 2*depth, "")
			w.sweep(t)
		case n < 18:
			approve := r.IntN(3) > 0
			note("%*sresolve %d %v", 2*depth, "", i, approve)
			w.fake.Resolve(w.sales[i].Payment, approve)
		default:
			// the window runs out, and with it, or a little later, the stock's hold
			note("%*soverdue %d", 2*depth, "", i)
			w.overdue(t, w.sales[i])
			if r.IntN(2) == 0 {
				w.lapse(t, w.sales[i])
			}
		}
	}
	for range 40 {
		act(0)
		w.check(t)
	}

	// The provider answers again, and nothing else happens: every payment ends within the steps
	// its states allow.
	w.fake.Script(nil)
	pay = w.pay
	for _, s := range w.sales {
		w.fake.Resolve(s.Payment, r.IntN(3) > 0)
	}
	finish(advance)
	for i, s := range w.sales {
		in, history := w.intent(t, s.Payment)
		if !in.Status.Final() {
			t.Fatalf("sale %d is still %s", i, in.Status)
		}
		got.add(string(in.Status))
		if i == backorder && in.Status == payments.Captured {
			got.add("backorder captured")
		}
		if w.lapsed[s.Payment] {
			got.add("lapsed")
		}
		if n := slices.IndexFunc(history, func(e payments.Event) bool {
			return e.ProviderEventID != nil
		}); n >= 0 {
			got.add("applied")
		}
	}
	for _, m := range w.fake.Mail() {
		if d := w.notify(t, m); d.Outcome == payments.Rejected {
			t.Errorf("a late notification was rejected: %s: %+v", m.Body, d)
		}
	}
	w.check(t)
}
