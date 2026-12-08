// Package fakepay is a payment provider in memory that behaves as payments.Provider requires, for
// tests and demonstrations: it honours idempotency keys, a script makes it decline, delay, fail or
// lose its answers, and the notifications it would send wait in a mailbox that the caller delivers
// from, in any order, any number of times, or never. Nothing happens on its own: no timers.
package fakepay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// Op is a method of the provider.
type Op string

// The methods.
const (
	Authorize Op = "authorize"
	Capture   Op = "capture"
	Void      Op = "void"
	Retrieve  Op = "retrieve"
	Refund    Op = "refund"
)

// Fault is what the script makes of a call.
type Fault int

const (
	// OK: the call does what it is asked.
	OK Fault = iota
	// Decline: an authorization, a capture or a refund is refused (other calls: OK).
	Decline
	// Pend: an authorization stays undecided until Resolve, a refund until ResolveRefunds (other
	// calls: OK).
	Pend
	// Unreachable: the call fails before the provider does anything.
	Unreachable
	// Lost: the provider does what it is asked, and the answer is lost.
	Lost
)

var (
	// ErrNoAnswer is the error of a call the script made fail (Unreachable, Lost): the caller
	// cannot tell which.
	ErrNoAnswer = errors.New("fakepay: no answer")
	// ErrKeyReused is the error of a key used before for another request.
	ErrKeyReused = errors.New("fakepay: the idempotency key was used for another request")
)

type request struct {
	op      Op
	payment platform.PublicID
	amount  orders.Money
}

type answered struct {
	request request
	report  payments.Report
}

// refund is what the provider has of a refund asked of it.
type refund struct {
	request request
	state   payments.State
}

// Message is a notification waiting in the mailbox: what the provider would post, signed.
type Message struct {
	Body      []byte
	Signature string
}

// Provider is the fake. It is safe for concurrent use.
type Provider struct {
	secret []byte

	mu     sync.Mutex
	script func(Op, platform.PublicID) Fault
	// what it knows of each payment, and what it answered under each key
	payments map[platform.PublicID]payments.Report
	keys     map[string]answered
	captures map[platform.PublicID][]orders.Money
	refunds  map[string]*refund // by key
	mail     []Message
	ids      int
}

var _ payments.Provider = (*Provider)(nil)

// New returns a provider that signs its notifications with secret.
func New(secret []byte) *Provider {
	return &Provider{secret: slices.Clone(secret),
		payments: map[platform.PublicID]payments.Report{}, keys: map[string]answered{},
		captures: map[platform.PublicID][]orders.Money{}, refunds: map[string]*refund{}}
}

// Script sets what each call from now on meets: nil is OK always. It is called with the provider
// locked, so it must not call the provider.
func (p *Provider) Script(script func(Op, platform.PublicID) Fault) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.script = script
}

// Name is "fake".
func (p *Provider) Name() string { return "fake" }

// Authorize holds amount.
func (p *Provider) Authorize(ctx context.Context, key string, payment platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	return p.call(ctx, key, request{Authorize, payment, amount},
		func(fault Fault, now payments.Report) payments.Report {
			if now.State != payments.StateNone {
				return now // asked under another key: the payment is what it is
			}
			p.ids++
			now = payments.Report{State: payments.StateAuthorized,
				ID: fmt.Sprintf("fake_%d", p.ids), Amount: amount}
			switch fault {
			case Decline:
				now.State = payments.StateDeclined
			case Pend:
				now.State = payments.StatePending
			}
			p.payments[payment] = now
			p.notify(payment, now)
			return now
		})
}

// Capture takes the money authorized for the payment, again for every new key: as a provider that
// allows several captures of one authorization would, so that only the idempotency key keeps a
// retried capture from taking the money twice.
func (p *Provider) Capture(ctx context.Context, key string, payment platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	return p.call(ctx, key, request{Capture, payment, amount},
		func(fault Fault, now payments.Report) payments.Report {
			held := now.State == payments.StateAuthorized || now.State == payments.StateCaptured
			if fault == Decline || !held || now.Amount != amount {
				return payments.Report{State: payments.StateDeclined, ID: now.ID, Amount: amount}
			}
			now.State = payments.StateCaptured
			p.payments[payment] = now
			p.captures[payment] = append(p.captures[payment], amount)
			p.notify(payment, now)
			return now
		})
}

// Void gives the payment up, one it has not heard of included.
func (p *Provider) Void(ctx context.Context, key string,
	payment platform.PublicID) (payments.Report, error) {
	return p.call(ctx, key, request{op: Void, payment: payment},
		func(_ Fault, now payments.Report) payments.Report {
			if now.State == payments.StateCaptured {
				return now
			}
			now = payments.Report{State: payments.StateVoided, ID: now.ID}
			p.payments[payment] = now
			return now
		})
}

// Refund returns amount of a captured payment, again for every new key and whatever was returned
// before: only the idempotency key keeps a retried refund from returning the money twice, and only
// the caller keeps the refunds of a payment within what it took. A repeat under a key reports the
// refund as it is now. It sends no notification.
func (p *Provider) Refund(ctx context.Context, key string, payment platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	if err := ctx.Err(); err != nil {
		return payments.Report{}, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	fault := p.meets(Refund, payment)
	if fault == Unreachable {
		return payments.Report{}, ErrNoAnswer
	}
	asked := request{Refund, payment, amount}
	r, known := p.refunds[key]
	switch {
	case known && r.request != asked:
		return payments.Report{}, ErrKeyReused
	case !known:
		r = &refund{asked, payments.StateRefunded}
		switch {
		case fault == Decline || p.payments[payment].State != payments.StateCaptured:
			r.state = payments.StateDeclined
		case fault == Pend:
			r.state = payments.StatePending
		}
		p.refunds[key] = r
	}
	if fault == Lost {
		return payments.Report{}, ErrNoAnswer
	}
	return payments.Report{State: r.state, ID: "fake_refund_" + key, Amount: amount}, nil
}

// ResolveRefunds decides the pending refunds of the payment.
func (p *Provider) ResolveRefunds(payment platform.PublicID, approve bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, r := range p.refunds {
		if r.request.payment != payment || r.state != payments.StatePending {
			continue
		}
		r.state = payments.StateDeclined
		if approve {
			r.state = payments.StateRefunded
		}
	}
}

// Refunds is the money the provider returned of the payment, by the key it was asked under.
func (p *Provider) Refunds(payment platform.PublicID) map[string]orders.Money {
	p.mu.Lock()
	defer p.mu.Unlock()
	returned := map[string]orders.Money{}
	for key, r := range p.refunds {
		if r.request.payment == payment && r.state == payments.StateRefunded {
			returned[key] = r.request.amount
		}
	}
	return returned
}

// Retrieve reports the payment.
func (p *Provider) Retrieve(ctx context.Context,
	payment platform.PublicID) (payments.Report, error) {
	return p.call(ctx, "", request{op: Retrieve, payment: payment},
		func(_ Fault, now payments.Report) payments.Report { return now })
}

// call runs one request: the script's fault, the key's earlier answer, or act on the payment as it
// is.
func (p *Provider) call(ctx context.Context, key string, r request,
	act func(Fault, payments.Report) payments.Report) (payments.Report, error) {
	if err := ctx.Err(); err != nil {
		return payments.Report{}, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	fault := p.meets(r.op, r.payment)
	if fault == Unreachable {
		return payments.Report{}, ErrNoAnswer
	}
	report, repeated := payments.Report{}, false
	if a, ok := p.keys[key]; ok {
		if a.request != r {
			return payments.Report{}, ErrKeyReused
		}
		report, repeated = a.report, true
	}
	if !repeated {
		now, known := p.payments[r.payment]
		if !known {
			now = payments.Report{State: payments.StateNone}
		}
		report = act(fault, now)
		if key != "" {
			p.keys[key] = answered{r, report}
		}
	}
	if fault == Lost {
		return payments.Report{}, ErrNoAnswer
	}
	return report, nil
}

// meets is what the script makes of a call.
func (p *Provider) meets(op Op, payment platform.PublicID) Fault {
	if p.script == nil {
		return OK
	}
	return p.script(op, payment)
}

// Resolve decides a pending authorization, as the buyer's step (3-D Secure) would: nothing happens
// to a payment that is not pending.
func (p *Provider) Resolve(payment platform.PublicID, approve bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.payments[payment]
	if now.State != payments.StatePending {
		return
	}
	now.State = payments.StateDeclined
	if approve {
		now.State = payments.StateAuthorized
	}
	p.payments[payment] = now
	p.notify(payment, now)
}

// notify puts the notification of a state the provider tells about in the mailbox.
func (p *Provider) notify(payment platform.PublicID, now payments.Report) {
	if now.State == payments.StatePending {
		return
	}
	p.mail = append(p.mail, p.message(fmt.Sprintf("evt_%d", len(p.mail)+1), string(now.State),
		payment, now.ID, now.Amount))
}

func (p *Provider) message(id, kind string, payment platform.PublicID, providerPayment string,
	amount orders.Money) Message {
	body, err := json.Marshal(map[string]any{"id": id, "type": kind, "payment": payment,
		"provider_payment": providerPayment, "amount_minor": amount.Minor(),
		"currency": amount.Currency()})
	if err != nil {
		panic(err) // a map of strings, a number and a text marshaler
	}
	return Message{body, payments.Sign(p.secret, body)}
}

// Mail is every notification sent so far, in the order the provider made them.
func (p *Provider) Mail() []Message {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.mail)
}

// State is what the provider has of the payment.
func (p *Provider) State(payment platform.PublicID) payments.State {
	p.mu.Lock()
	defer p.mu.Unlock()
	if now, ok := p.payments[payment]; ok {
		return now.State
	}
	return payments.StateNone
}

// Captures are the amounts the provider took for the payment.
func (p *Provider) Captures(payment platform.PublicID) []orders.Money {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.captures[payment])
}
