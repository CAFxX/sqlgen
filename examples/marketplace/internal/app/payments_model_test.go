package app_test

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
)

// model is the payment state machine as Go decided it before the decisions moved into the database
// (the step, record and abandon of app.Payments up to the commit that moved them, written over a
// payment of the model's), kept here as the oracle of the database's: what one Advance asks the
// provider, and where it leaves the payment, given its answers.
type model struct {
	status          payments.Status
	provider, pp    string // "" until a provider answered
	overdue, lapsed bool   // the window ran out; the stock's hold did (and was given back)
}

// advance is one Advance with the provider's answers: first to the first call, void to a later
// void. It
// returns the calls made and the class of the error (errClass).
func (m *model) advance(name string, first, void answer) (calls []string, class string) {
	// call is answered as scripted answers: first to the first call, void to a later void.
	call := func(op string) (answer, bool) {
		calls = append(calls, op)
		a := lost
		switch {
		case len(calls) == 1:
			a = first
		case op == "void":
			a = void
		}
		return a, !a.lost
	}
	unconfirmed := "unconfirmed"
	// record moves the payment to to on the answer, as the database's guards did.
	record := func(to payments.Status, a answer) string {
		if a.state != payments.StateVoided && a.amount != "same" {
			return unconfirmed
		}
		pp := m.providerPayment(a)
		if to == payments.Expired && m.pp != "" {
			pp = ""
		}
		if m.provider != "" && m.provider != name || m.pp != "" && pp != "" && m.pp != pp {
			return unconfirmed
		}
		m.status = to
		m.provider = name
		if m.pp == "" {
			m.pp = pp
		}
		return "ok"
	}
	abandon := func(to payments.Status) string {
		a, ok := call("void")
		switch {
		case !ok:
			return "unanswered"
		case a.state != payments.StateVoided:
			return unconfirmed
		}
		return record(to, a)
	}
	switch m.status {
	case payments.RequiresAuthorization, payments.AuthorizationPending:
		op := "retrieve"
		if m.status == payments.RequiresAuthorization && !m.overdue {
			op = "authorize"
		}
		a, ok := call(op)
		if !ok {
			return calls, "unanswered"
		}
		var to payments.Status
		switch {
		case a.state == payments.StateAuthorized:
			to = payments.Authorized
		case a.state == payments.StateDeclined:
			to = payments.Declined
		case a.state == payments.StateVoided:
			to = payments.Expired
		case m.overdue:
			return calls, abandon(payments.Expired)
		case a.state == payments.StatePending && m.status == payments.RequiresAuthorization:
			to = payments.AuthorizationPending
		case a.state == payments.StatePending:
			return calls, "ok"
		default:
			return calls, unconfirmed
		}
		if got := record(to, a); got != unconfirmed || !m.overdue {
			return calls, got
		}
		return calls, abandon(payments.Expired)
	case payments.Authorized:
		if m.lapsed {
			return calls, abandon(payments.Voided)
		}
		m.status = payments.Capturing
		return calls, "ok"
	case payments.Capturing:
		a, ok := call("capture")
		switch {
		case !ok:
			return calls, "unanswered"
		case a.state == payments.StateCaptured:
			return calls, record(payments.Captured, a)
		case a.state == payments.StateDeclined || a.state == payments.StateVoided:
			return calls, abandon(payments.Failed)
		}
		return calls, unconfirmed
	}
	return calls, "ok"
}

// providerPayment is the id the answer names, as answer.providerPayment names it to the payment.
func (m *model) providerPayment(a answer) string {
	switch a.id {
	case "recorded":
		if m.pp != "" {
			return m.pp
		}
		return "fresh"
	case "other":
		return "other"
	}
	return ""
}

// randomAnswer is any answer a provider can give, the nonsensical ones included, and a third of
// the time honest: the payment's own money and provider payment, in the state given.
func randomAnswer(r *rand.Rand, honest payments.State) answer {
	switch r.IntN(9) {
	case 0:
		return lost
	case 1, 2, 3:
		if honest == payments.StateVoided {
			return honestVoid
		}
		return answer{state: honest, amount: "same", id: "recorded"}
	}
	states := []payments.State{payments.StatePending, payments.StateAuthorized,
		payments.StateDeclined, payments.StateCaptured, payments.StateVoided, payments.StateNone,
		payments.StateRefunded}
	a := answer{state: states[r.IntN(len(states))],
		amount: []string{"same", "same", "same", "less", "usd"}[r.IntN(5)],
		id:     []string{"recorded", "recorded", "other", "none"}[r.IntN(4)]}
	if a.state == payments.StateVoided || a.state == payments.StateNone {
		a.amount = []string{"zero", "zero", "same"}[r.IntN(3)]
	}
	return a
}

// Whatever the provider answers, step after step, from any history of answers (the provider and
// provider payment a payment took, the window and the hold running out on the way), each Advance
// asks what the model asks and leaves the payment where the model does: the decisions the database
// makes are the ones Go made.
func TestPaymentStateMachineAgainstModel(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	stock := w.shop.items(t, "model", 1000, 700, 700, 700, 700)
	const sequences, steps = 64, 8
	// what the sequences got to: every move of the table of transitions, and every class of error,
	// so that the property cannot pass by never getting anywhere
	var reached sync.Map
	t.Cleanup(func() {
		want := []string{"ok", "unconfirmed", "unanswered"}
		for _, from := range []payments.Status{payments.RequiresAuthorization,
			payments.AuthorizationPending, payments.Authorized, payments.Capturing} {
			for _, to := range []payments.Status{payments.AuthorizationPending,
				payments.Authorized, payments.Capturing, payments.Captured, payments.Declined,
				payments.Expired, payments.Voided, payments.Failed} {
				if from.CanBecome(to) {
					want = append(want, fmt.Sprint(from, " -> ", to))
				}
			}
		}
		for _, w := range want {
			if _, ok := reached.Load(w); !ok {
				t.Errorf("no sequence reached %s", w)
			}
		}
	})
	for seq := range sequences {
		t.Run(fmt.Sprint(seq), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(uint64(seq), 0x5eed))
			buyer := w.Party(t, fmt.Sprint("model buyer ", seq))
			w.fill(t, buyer, cartLine{stock[seq%len(stock)], 1})
			req := w.ask(t, buyer, fmt.Sprint("model-", seq), "")
			id := get(w.a.Checkout(ctx, w.Tenant, buyer, req))(t).Payment
			holder := fmt.Sprintf("checkout:%d:model-%d", buyer, seq)
			m := model{status: payments.RequiresAuthorization}
			var history []string
			for step := range steps {
				switch r.IntN(6) {
				case 0:
					if !m.overdue {
						w.superExec(t, `UPDATE payments.intents
							SET expires_at = statement_timestamp()
							WHERE tenant_id = $1 AND public_id = $2`, w.Tenant, id)
						m.overdue = true
						history = append(history, "overdue")
					}
				case 1:
					held := []payments.Status{payments.RequiresAuthorization,
						payments.AuthorizationPending, payments.Authorized}
					if !m.lapsed && slices.Contains(held, m.status) {
						// the hold runs out, and is given back
						w.superExec(t, `UPDATE inventory.reservations
							SET created_at = created_at - interval '1 hour',
								expires_at = expires_at - interval '1 hour'
							WHERE tenant_id = $1 AND holder = $2 AND status = 'active'`,
							w.Tenant, holder)
						w.sweep(t)
						m.lapsed = true
						history = append(history, "lapsed")
					}
				}
				before, _ := w.intent(t, id)
				from := m.status
				name := []string{"fake", "fake", "acme"}[r.IntN(3)]
				honest := []payments.State{payments.StateAuthorized, payments.StatePending,
					payments.StateDeclined}[r.IntN(3)]
				if m.status == payments.Capturing {
					honest = payments.StateCaptured
				}
				first, void := randomAnswer(r, honest), randomAnswer(r, payments.StateVoided)
				provider := &scripted{t: t, name: name, in: before, first: first, void: void}
				after, err := w.through(provider).Advance(ctx, w.Tenant, id)
				calls, class := m.advance(name, first, void)
				reached.Store(class, true)
				if m.status != from {
					reached.Store(fmt.Sprint(from, " -> ", m.status), true)
				}
				history = append(history, fmt.Sprintf("%s: first %v, void %v", name, first, void))
				var got []string
				for _, c := range provider.calls {
					op, _, _ := strings.Cut(c, " ")
					got = append(got, op)
				}
				now, _ := w.intent(t, id)
				if !slices.Equal(got, calls) || errClass(t, err) != class ||
					after.Status != m.status || now.Status != m.status ||
					now.Provider != m.provider || ppOf(now) != m.pp {
					t.Fatalf("step %d after %s:\n\tdatabase: calls %v, %s %s, provider %q/%q"+
						"\n\tmodel:    calls %v, %s %s, provider %q/%q", step,
						strings.Join(history, "; "), got, now.Status, errClass(t, err),
						now.Provider, ppOf(now), calls, m.status, class, m.provider, m.pp)
				}
			}
		})
	}
}

// ppOf is the provider payment of the payment as the model names it.
func ppOf(now payments.Intent) string {
	switch now.ProviderPayment {
	case "":
		return ""
	case "fresh:" + now.ID.String():
		return "fresh"
	case "other:" + now.ID.String():
		return "other"
	}
	return now.ProviderPayment
}
