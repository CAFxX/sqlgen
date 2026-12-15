package payments_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

var states = []payments.Status{payments.RequiresAuthorization, payments.AuthorizationPending,
	payments.Authorized, payments.Capturing, payments.Captured, payments.Declined,
	payments.Expired, payments.Voided, payments.Failed}

// The table of transitions has no way back (what makes the check of the current state enough), and
// its longest history is what History reads.
func TestTransitions(t *testing.T) {
	t.Parallel()
	longest := map[payments.Status]int{}
	var walk func(s payments.Status, path []payments.Status)
	walk = func(s payments.Status, path []payments.Status) {
		if slices.Contains(path, s) {
			t.Fatalf("%v leads back to %s", path, s)
		}
		path = append(path, s)
		longest[s] = max(longest[s], len(path))
		for _, next := range states {
			if s.CanBecome(next) {
				walk(next, path)
			}
		}
	}
	walk(payments.RequiresAuthorization, nil)
	most := 0
	for _, s := range states {
		if longest[s] == 0 {
			t.Errorf("%s cannot be reached", s)
		}
		most = max(most, longest[s])
		final := !slices.ContainsFunc(states, s.CanBecome)
		if s.Final() != final || s.Unpaid() != (final && s != payments.Captured) {
			t.Errorf("%s: final %v unpaid %v", s, s.Final(), s.Unpaid())
		}
	}
	// and two more for each refund: of every return of every suborder, of which there is one per
	// line at most (a canceled suborder has no returns)
	if want := most + 2*orders.MaxReturns*orders.MaxCartLines; want != payments.MaxEvents {
		t.Errorf("the longest history has %d events, MaxEvents is %d", want, payments.MaxEvents)
	}
	for _, s := range []payments.Status{"", "refunded"} {
		if s.Final() || s.Unpaid() {
			t.Errorf("%q is no state of a payment", s)
		}
	}
}

// Nothing moves a payment back to where it begins: asking for it is a mistake in the program.
func TestMoveToTheFirstStateIsAMistake(t *testing.T) {
	t.Parallel()
	defer func() {
		if r := recover(); r != `payments: nothing moves to "requires_authorization"` {
			t.Errorf("%v", r)
		}
	}()
	payments.Ops{}.Move(payments.Observation{}, payments.RequiresAuthorization)
}

func event(sequence int, status payments.Status) payments.Event {
	kind := string(status)
	switch status {
	case payments.RequiresAuthorization:
		kind = "created"
	case payments.Capturing:
		kind = "capture_started"
	}
	return payments.Event{Sequence: int32(sequence), Kind: kind}
}

// Every walk of the table replays to where it ended; a history with an event lost, repeated,
// renumbered or out of place does not replay.
func TestReplay(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(1, 22))
	for range 2000 {
		at := payments.RequiresAuthorization
		history := []payments.Event{event(1, at)}
		for !at.Final() && r.IntN(8) > 0 {
			var next []payments.Status
			for _, s := range states {
				if at.CanBecome(s) {
					next = append(next, s)
				}
			}
			at = next[r.IntN(len(next))]
			history = append(history, event(len(history)+1, at))
		}
		if got, refunded, err := payments.Replay(history); err != nil || got != at ||
			refunded != 0 {
			t.Fatalf("%+v replays to %s and %d, %v; want %s", history, got, refunded, err, at)
		}
		i := r.IntN(len(history))
		for name, broken := range map[string][]payments.Event{
			"renumbered": replaced(history, i, func(e *payments.Event) { e.Sequence++ }),
			"repeated": append(slices.Clone(history), payments.Event{
				Sequence: int32(len(history) + 1), Kind: history[i].Kind}),
			"headless": history[1:],
			"unknown":  replaced(history, i, func(e *payments.Event) { e.Kind = "refunded" }),
			"a state's name for its event": replaced(history, 0,
				func(e *payments.Event) { e.Kind = "requires_authorization" }),
		} {
			if got, _, err := payments.Replay(broken); err == nil {
				t.Fatalf("%s %+v replays to %s", name, broken, got)
			}
		}
	}
}

// Refunds of a captured payment replay to what is returned or still to be: whatever order they are
// asked for and ended in. A refund of money that was not captured, of more than was, or ended
// without having been asked for does not replay.
func TestReplayOfRefunds(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(5, 22))
	const amount = 1000
	captured := []payments.Event{}
	for i, s := range []payments.Status{payments.RequiresAuthorization, payments.Authorized,
		payments.Capturing, payments.Captured} {
		e := event(i+1, s)
		e.AmountMinor = amount
		captured = append(captured, e)
	}
	add := func(h []payments.Event, kind string, minor int64) []payments.Event {
		return append(slices.Clone(h), payments.Event{Sequence: int32(len(h) + 1), Kind: kind,
			AmountMinor: minor})
	}
	for range 2000 {
		history, refunded, pending := captured, int64(0), []int64{}
		for range r.IntN(12) {
			if free := amount - refunded; free > 0 && (len(pending) == 0 || r.IntN(2) == 0) {
				n := 1 + r.Int64N(free)
				history, refunded = add(history, "refund_requested", n), refunded+n
				pending = append(pending, n)
				continue
			}
			if len(pending) == 0 {
				continue
			}
			i := r.IntN(len(pending))
			n := pending[i]
			pending = slices.Delete(pending, i, i+1)
			if r.IntN(2) == 0 {
				history = add(history, "refunded", n)
			} else {
				history, refunded = add(history, "refund_declined", n), refunded-n
			}
		}
		got, back, err := payments.Replay(history)
		if err != nil || got != payments.Captured || back != refunded {
			t.Fatalf("%+v replays to %s and %d (%v), want %d", history, got, back, err, refunded)
		}
		var open int64
		for _, n := range pending {
			open += n
		}
		for name, broken := range map[string][]payments.Event{
			"beyond the capture": add(history, "refund_requested", amount-refunded+1),
			"ended unasked":      add(history, "refunded", open+1),
			"declined unasked":   add(history, "refund_declined", open+1),
			"of nothing":         add(history, "refund_requested", 0),
			"before the capture": add(captured[:3], "refund_requested", 1),
		} {
			if got, back, err := payments.Replay(broken); err == nil {
				t.Fatalf("%s %+v replays to %s and %d", name, broken, got, back)
			}
		}
	}
}

func replaced(h []payments.Event, i int, change func(*payments.Event)) []payments.Event {
	h = slices.Clone(h)
	change(&h[i])
	return h
}

// The signature is HMAC-SHA256 in hexadecimal (the second test vector of RFC 4231).
func TestSign(t *testing.T) {
	t.Parallel()
	const want = "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b9" + "64ec3843"
	if got := payments.Sign([]byte("Jefe"), []byte("what do ya want for nothing?")); got != want {
		t.Errorf("%s", got)
	}
}

const id = "0190b3a0-0000-7000-8000-000000000001"

func body(changes ...string) []byte {
	fields := map[string]string{"id": `"evt_1"`, "type": `"captured"`, "payment": `"` + id + `"`,
		"provider_payment": `"p_1"`, "amount_minor": `1250`, "currency": `"EUR"`}
	for i := 0; i < len(changes); i += 2 {
		fields[changes[i]] = changes[i+1]
		if changes[i+1] == "" {
			delete(fields, changes[i])
		}
	}
	var parts []string
	for k, v := range fields {
		parts = append(parts, fmt.Sprintf("%q: %s", k, v))
	}
	slices.Sort(parts)
	return []byte("{" + strings.Join(parts, ", ") + "}")
}

func TestParseNotification(t *testing.T) {
	t.Parallel()
	secret := []byte("s")
	parse := func(b []byte) (payments.Notification, error) {
		return payments.ParseNotification(secret, b, payments.Sign(secret, b))
	}
	n, err := parse(body("livemode", "true"))
	if err != nil {
		t.Fatal(err)
	}
	want := platform.PublicID{0x01, 0x90, 0xb3, 0xa0, 0, 0, 0x70, 0, 0x80, 0, 0, 0, 0, 0, 0, 1}
	if n.ID() != "evt_1" || n.Status() != payments.Captured || n.Payment() != want ||
		n.Amount().Minor() != 1250 || n.Amount().Currency() != "EUR" ||
		n.ProviderPayment() != "p_1" {
		t.Errorf("read %+v", n)
	}
	long := `"` + strings.Repeat("x", 256) + `"`
	for name, b := range map[string][]byte{
		"not JSON":             []byte("captured"),
		"two documents":        append(body(), body()...),
		"no id":                body("id", ""),
		"an id with a space":   body("id", `"a b"`),
		"an id with a NUL":     body("id", `"a\u0000"`),
		"a long id":            body("id", long),
		"no provider payment":  body("provider_payment", ""),
		"another type":         body("type", `"refunded"`),
		"a state not notified": body("type", `"expired"`),
		"no payment":           body("payment", ""),
		"not a payment id":     body("payment", `"7"`),
		"no amount":            body("amount_minor", ""),
		"a negative amount":    body("amount_minor", "-1"),
		"a fraction":           body("amount_minor", "12.5"),
		"not a currency":       body("currency", `"euro"`),
		"too long altogether":  body("note", `"`+strings.Repeat("x", 1<<14)+`"`),
	} {
		if _, err := parse(b); !errors.Is(err, payments.ErrNotification) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, tc := range map[string]struct {
		secret    []byte
		signature string
	}{
		"no secret":       {nil, payments.Sign(nil, body())},
		"another secret":  {secret, payments.Sign([]byte("t"), body())},
		"upper case":      {secret, strings.ToUpper(payments.Sign(secret, body()))},
		"a cut signature": {secret, payments.Sign(secret, body())[:62]},
		"another body's":  {secret, payments.Sign(secret, body("amount_minor", "1"))},
		"none":            {secret, ""},
	} {
		_, err := payments.ParseNotification(tc.secret, body(), tc.signature)
		if !errors.Is(err, payments.ErrSignature) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// A refund ends refunded or declined: asking for another end is a programming error.
func TestARefundEndsRefundedOrDeclined(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Error("no panic")
		}
	}()
	payments.Ops{}.EndRefund(platform.PublicID{}, payments.RefundRequested)
}

// A refund's and a payout's seals are the HMAC-SHA256 of a JSON array that begins with the kind
// of item. Today the two kinds' fields would differ anyway (a payment's id is a string, a seller's
// a number), so no swap of items can show the kind at work: its seal is pinned here instead, so
// that it stays the protection when the fields change, and a seal under the other kind's name
// verifies as neither.
func TestARefundsOrPayoutsSealNamesItsKind(t *testing.T) {
	t.Parallel()
	secret := []byte("a secret of the test, of 32 bytes or more")
	key, err := payments.NewItemKey(3, secret)
	if err != nil {
		t.Fatal(err)
	}
	mac := func(fields ...any) []byte {
		text, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		h := hmac.New(sha256.New, secret)
		h.Write(text)
		return h.Sum(nil)
	}
	refund, err := key.SealRefund(payments.RefundItem{Version: payments.WorkItemVersion,
		Tenant: 7, Refund: platform.PublicID{1}, Payment: platform.PublicID{2},
		AmountMinor: 500, Currency: "EUR"})
	if err != nil {
		t.Fatal(err)
	}
	payout, err := key.SealPayout(payments.PayoutItem{Version: payments.WorkItemVersion,
		Tenant: 7, Payout: platform.PublicID{1}, Seller: 2, AmountMinor: 500, Currency: "EUR"})
	if err != nil {
		t.Fatal(err)
	}
	r, p := refund, payout
	refundFields := []any{r.Version, r.Key, r.Tenant, r.Refund, r.Payment, r.AmountMinor,
		r.Currency}
	payoutFields := []any{p.Version, p.Key, p.Tenant, p.Payout, p.Seller, p.AmountMinor,
		p.Currency}
	if want := mac(append([]any{"refund"}, refundFields...)...); !hmac.Equal(r.Seal, want) {
		t.Errorf("a refund's seal is not of its kind and fields")
	}
	if want := mac(append([]any{"payout"}, payoutFields...)...); !hmac.Equal(p.Seal, want) {
		t.Errorf("a payout's seal is not of its kind and fields")
	}
	r.Seal = mac(append([]any{"payout"}, refundFields...)...)
	p.Seal = mac(append([]any{"refund"}, payoutFields...)...)
	if err := key.VerifyRefund(r); !errors.Is(err, payments.ErrForged) {
		t.Errorf("a refund sealed as a payout: %v", err)
	}
	if err := key.VerifyPayout(p); !errors.Is(err, payments.ErrForged) {
		t.Errorf("a payout sealed as a refund: %v", err)
	}
}
