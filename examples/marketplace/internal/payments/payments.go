// Package payments owns how the money of an order is taken: the payment of an order (an intent,
// opened by the checkout for exactly what the buyer agreed to pay), its history, and what the
// payment provider notifies about it.
//
// Payments are event sourced: the events are the authoritative history and the intent is their
// projection (Replay), written together by the module's one statement that changes a payment
// (Ops.Move). The states and what may follow each are the table below; a state is left once and
// never returned to, so that the check of the current state is all the concurrency control a change
// needs: of two workers, or a worker and a notification, that make the same change, one does and
// the other is refused (Stale).
//
//	requires_authorization -> authorization_pending -> authorized -> capturing -> captured
//	           |                        |                   |            `-----> failed
//	           |--> declined <----------|                   `--> voided
//	           `--> expired  <----------'
//
// (requires_authorization also goes to authorized.) A captured payment keeps its state while money
// of it is refunded: each refund (Ops.OpenRefund) is requested once and ends refunded or declined,
// with an event of the payment's history for each. The module takes no money and gives no stock
// back: the application calls the provider (Provider) between transactions, and what a change of a
// payment means for the order, its stock and its coupon is the application's, in the transaction of
// the change.
package payments

import (
	"embed"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/migrate"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/internal/paymentsdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrations is the module's migration set.
func Migrations() migrate.Module {
	return migrate.Module{Name: "payments", FS: migrations, Dir: "migrations"}
}

// Event is one entry of the history of a payment.
type Event = paymentsdb.Event

// MaxEvents bounds the history of a payment: one event for each state it can pass through, and two
// for each of its refunds, of which a suborder (one per line of the order at most) has one for its
// cancellation or at most orders.MaxReturns for its returns. A history never has more.
const MaxEvents = 5 + 2*orders.MaxReturns*orders.MaxCartLines

// Status is the state of a payment.
type Status string

// The states of a payment.
const (
	// RequiresAuthorization: the checkout opened it and the provider has not answered.
	RequiresAuthorization Status = "requires_authorization"
	// AuthorizationPending: the provider is still deciding (the buyer has a step to take).
	AuthorizationPending Status = "authorization_pending"
	// Authorized: the provider holds the money for the marketplace.
	Authorized Status = "authorized"
	// Capturing: the order's units have left the shelf and the money is being taken. It ends with
	// the provider's word only: no time limit applies.
	Capturing Status = "capturing"
	// Captured: the money was taken.
	Captured Status = "captured"
	// Declined: the provider refused to authorize.
	Declined Status = "declined"
	// Expired: the payment window ran out and the provider confirmed nothing can be taken.
	Expired Status = "expired"
	// Voided: the authorization was given up before the capture (the stock could not ship).
	Voided Status = "voided"
	// Failed: the provider refused the capture.
	Failed Status = "failed"
)

// successors is the table of transitions: what may follow each state. A state without successors
// is final.
var successors = map[Status][]Status{
	RequiresAuthorization: {AuthorizationPending, Authorized, Declined, Expired},
	AuthorizationPending:  {Authorized, Declined, Expired},
	Authorized:            {Capturing, Voided},
	Capturing:             {Captured, Failed},
	Captured:              nil,
	Declined:              nil,
	Expired:               nil,
	Voided:                nil,
	Failed:                nil,
}

// Final reports whether the state is one of a payment's and nothing follows it.
func (s Status) Final() bool {
	next, ok := successors[s]
	return ok && len(next) == 0
}

// Unpaid reports whether the state is final and no money was taken.
func (s Status) Unpaid() bool { return s.Final() && s != Captured }

// CanBecome reports whether a payment in the state may move to next.
func (s Status) CanBecome(next Status) bool { return slices.Contains(successors[s], next) }

// predecessors are the states that may be followed by next, sorted.
func predecessors(next Status) []string {
	var from []string
	for s := range successors {
		if s.CanBecome(next) {
			from = append(from, string(s))
		}
	}
	slices.Sort(from)
	return from
}

// kind is the name of the event that records the move to a state.
func (s Status) kind() string {
	switch s {
	case RequiresAuthorization:
		return "created"
	case Capturing:
		return "capture_started"
	}
	return string(s)
}

// Replay folds the history of a payment into the state it is in and what of it has been refunded
// or is being, and refuses a history that cannot have happened: events numbered from 1 without a
// gap, the first 'created', each state following the one before by the table of transitions, and
// refunds only of a captured payment, within what was captured, each ended after it was asked for.
// The state, the refunded amount and the number of events are what the intent of the payment says
// (its status, refunded_minor and version).
func Replay(history []Event) (state Status, refunded int64, err error) {
	var captured, open int64 // what was captured, and what is asked back and not yet answered
	for i, e := range history {
		if e.Sequence != int32(i+1) {
			return "", 0, fmt.Errorf("payments: event %d is numbered %d", i+1, e.Sequence)
		}
		n := e.AmountMinor
		switch e.Kind {
		case "refund_requested":
			if state != Captured || n <= 0 || n > captured-refunded {
				return "", 0, fmt.Errorf("payments: event %d asks %d back of %d captured and %d "+
					"refunded, while %q", i+1, n, captured, refunded, state)
			}
			refunded, open = refunded+n, open+n
			continue
		case "refunded", "refund_declined":
			if state != Captured || n <= 0 || n > open {
				return "", 0, fmt.Errorf("payments: event %d ends a refund of %d with %d asked "+
					"for, while %q", i+1, n, open, state)
			}
			if open -= n; e.Kind == "refund_declined" {
				refunded -= n
			}
			continue
		}
		next := Status(e.Kind)
		switch e.Kind {
		case "created":
			next = RequiresAuthorization
		case "capture_started":
			next = Capturing
		}
		switch {
		case next.kind() != e.Kind:
			return "", 0, fmt.Errorf("payments: event %d is %q, which records no change", i+1,
				e.Kind)
		case i == 0 && next != RequiresAuthorization || i > 0 && !state.CanBecome(next):
			return "", 0, fmt.Errorf("payments: event %d is %q after %q", i+1, e.Kind, state)
		}
		if state = next; state == Captured {
			captured = n
		}
	}
	if state == "" {
		return "", 0, errors.New("payments: a payment without a history")
	}
	return state, refunded, nil
}

// Intent is the payment of an order as it stands.
type Intent struct {
	ID      platform.PublicID // also the provider's reference of the payment
	Status  Status
	Version int          // the number of events of its history
	Amount  orders.Money // what the buyer agreed to pay; never changes
	// Refunded is what of it has been returned, or is being.
	Refunded orders.Money
	// Reference is the checkout's name in the other modules.
	Reference string
	// Provider and ProviderPayment are "" until a provider answered.
	Provider, ProviderPayment string
	// Left is what remained of the payment window when it was read, by the database's clock, which
	// alone decides when the window ends: not positive once it has.
	Left time.Duration
}

// Overdue reports that the window had run out when the payment was read.
func (i Intent) Overdue() bool { return i.Left <= 0 }

// Reading is the future of an Intent.
type Reading struct {
	row *sqlgen.RowFuture[paymentsdb.Row]
}

// Get returns the payment: sql.ErrNoRows when there is none.
func (r Reading) Get() (Intent, error) {
	row, err := r.row.Get()
	if err != nil {
		return Intent{}, err
	}
	amount, err := orders.NewMoney(row.AmountMinor, row.Currency)
	if err != nil {
		return Intent{}, fmt.Errorf("payments: payment %v: %w", row.PublicID, err)
	}
	refunded, err := orders.NewMoney(row.RefundedMinor, row.Currency)
	if err != nil {
		return Intent{}, fmt.Errorf("payments: payment %v: %w", row.PublicID, err)
	}
	return Intent{ID: row.PublicID, Status: Status(row.Status), Version: int(row.Version),
		Amount: amount, Refunded: refunded, Reference: row.CheckoutReference,
		Provider:        deref(row.Provider),
		ProviderPayment: deref(row.ProviderPaymentID),
		Left:            time.Duration(row.LeftUs) * time.Microsecond}, nil
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func optional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// Ops is the view of a pipeline for one tenant: every statement it queues carries that tenant's id.
type Ops struct {
	pl     *paymentsdb.Pipeline
	tenant int64
}

// In returns the payments operations on p for the tenant.
func In(p *sqlgen.Pipeline, tenant platform.TenantID) Ops {
	return Ops{paymentsdb.WrapPipeline(p), int64(tenant)}
}

const (
	labelOpen       = "payments: the order gets its payment"
	labelHandOver   = "payments: the payment gets its workflow"
	labelStale      = "payments: the payment may become that"
	labelReceived   = "payments: the notification is new"
	labelRefundable = "payments: the suborder's money was captured"
)

// Refusal is a reason the module refused a step, as the use case reads it from the error of its
// pipeline (or of its Try block).
type Refusal int

const (
	// Stale: the payment is not in a state that may be followed by the one asked for (another
	// worker or a notification moved it first), the change is about other money or another
	// provider payment, or the refund to be ended is not requested.
	Stale Refusal = iota + 1
	// Duplicate: the notification was received before.
	Duplicate
)

// AsRefusal reports which refusal err is, when it is one.
func AsRefusal(err error) (Refusal, bool) {
	switch platform.AssertionLabel(err) {
	case labelStale:
		return Stale, true
	case labelReceived:
		return Duplicate, true
	}
	return 0, false
}

// Open queues the payment of the order that order names (a query with the columns order_id and
// total_minor, of one row: orders.PlacedOrder), in the currency the buyer agreed to, with its
// history's first event. life is the payment window, from the start of the transaction. reference
// is the checkout's name in the other modules.
func (o Ops) Open(order sqlgen.Query, currency, reference string, life time.Duration) {
	o.pl.Open(o.tenant, reference, currency, int64(life/time.Second), order).AssertRows(1).Label(
		labelOpen)
}

// HandOver queues the durable workflow of the payment of the order that order names (a query with
// a column order_id) on its queue, as part of the transaction (see WorkflowInput).
func (o Ops) HandOver(order sqlgen.Query) {
	o.pl.HandOver(WorkflowName, QueueName, WorkflowInputVersion, o.tenant,
		order).AssertFound().Label(labelHandOver)
}

// Of reads the id of the payment of the order that order names (a query with a column order_id).
func (o Ops) Of(order sqlgen.Query) *sqlgen.RowFuture[platform.PublicID] {
	return o.pl.PaymentOf(o.tenant, order)
}

// Payment reads a payment.
func (o Ops) Payment(id platform.PublicID) Reading {
	return Reading{o.pl.IntentOf(o.tenant, id)}
}

// PaymentAmong reads a payment if its order is one of orders (a query with a column order_id:
// orders.OfBuyer): sql.ErrNoRows otherwise, as for one that does not exist.
func (o Ops) PaymentAmong(id platform.PublicID, orders sqlgen.Query) Reading {
	return Reading{o.pl.PaymentAmong(o.tenant, id, orders)}
}

// History reads the events of a payment, oldest first.
func (o Ops) History(id platform.PublicID) *sqlgen.SliceFuture[Event] {
	return o.pl.EventsOf(o.tenant, id, MaxEvents)
}

// Change is a move of a payment to another state, with what justifies it.
type Change struct {
	Payment platform.PublicID
	To      Status
	Amount  orders.Money // the money it is about: the payment's, or the change is refused
	// Provider and ProviderPayment, when known, must be the payment's, which takes them the first
	// time. "" says nothing.
	Provider, ProviderPayment string
	Notification              string // the id of the provider's event that made the change, if one
}

// Move queues the change and its event, or fails the pipeline (Stale): the payment must be in a
// state that may be followed by c.To. It panics for a state that follows none (a programming
// error).
func (o Ops) Move(c Change) {
	from := predecessors(c.To)
	if from == nil {
		panic(fmt.Sprintf("payments: nothing moves to %q", c.To))
	}
	o.pl.Move(paymentsdb.MoveParams{Status: string(c.To), Provider: optional(c.Provider),
		ProviderPayment: optional(c.ProviderPayment), TenantID: o.tenant, Payment: c.Payment,
		From: from, AmountMinor: c.Amount.Minor(), Currency: c.Amount.Currency(),
		Kind: c.To.kind(), Event: optional(c.Notification)}).AssertRows(1).Label(labelStale)
}

// Receive queues the record of a notification of the provider, once per event (Duplicate).
func (o Ops) Receive(provider string, n Notification) {
	o.pl.Receive(paymentsdb.ReceiveParams{TenantID: o.tenant, Provider: provider, Event: n.id,
		Payment: n.payment, Kind: string(n.status), AmountMinor: n.amount.Minor(),
		Currency: n.amount.Currency(), ProviderPayment: n.providerPayment,
		Payload: n.body}).AssertFound().Label(labelReceived)
}

// Classify queues what came of a notification, after the change it asked for was tried.
func (o Ops) Classify(provider string, n Notification) {
	o.pl.Classify(o.tenant, provider, n.id).AssertRows(1)
}

// Outcome is what came of a notification.
type Outcome string

const (
	// Applied: it moved the payment.
	Applied Outcome = "applied"
	// Ignored: the payment was past what it says.
	Ignored Outcome = "stale"
	// Rejected: it does not fit the payment it names (Delivery.Reason says how).
	Rejected Outcome = "rejected"
)

// Delivery is what came of a notification, and whether this delivery of it was a repeat.
type Delivery struct {
	Outcome   Outcome
	Reason    string
	Duplicate bool
	Payment   platform.PublicID // the payment it names
	Event     string            // the provider's id of the event
}

// DeliveryReading is the future of a Delivery.
type DeliveryReading struct {
	row *sqlgen.RowFuture[paymentsdb.DeliveryRow]
	of  Notification
}

// Get returns what came of the notification.
func (r DeliveryReading) Get() (Delivery, error) {
	row, err := r.row.Get()
	if err != nil {
		return Delivery{}, err
	}
	return Delivery{Outcome: Outcome(deref(row.Outcome)), Reason: deref(row.Reason),
		Payment: r.of.payment, Event: r.of.id}, nil
}

// Delivery reads what came of a notification of the provider.
func (o Ops) Delivery(provider string, n Notification) DeliveryReading {
	return DeliveryReading{o.pl.DeliveryOf(o.tenant, provider, n.id), n}
}
