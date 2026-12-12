package payments

import (
	"fmt"
	"slices"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// The hand-over of a payment to the durable workflow that takes it (internal/payflow): the contract
// between the checkout, which enqueues it (Ops.HandOver), and the worker, which runs it. Workflows
// outlive deployments: a change of any of this, or of the workflow's steps, must still serve the
// ones already enqueued (a new WorkflowName for an incompatible one).
const (
	WorkflowName = "marketplace.payment"
	QueueName    = "payments"
	// Topic is where a workflow is told that its payment moved.
	Topic = "payment"
)

// WorkItem is the input of a payment's workflow and the result of each of its attempts: what the
// next attempt asks, and all it needs to ask it without reading the payment first. Ops.HandOver
// writes the first one in SQL; ItemOf makes the others from the payment as an attempt left it.
//
// DBOS's tables have no row-level security: the payment's amount goes there (the price of asking
// the provider without a read), nothing about the buyer or the order does. A work item may be old
// by the time it is used (a wait, a recovery, a notification meanwhile): the database judges every
// answer against the payment as it is then (Seen.Stale), and only the choice between authorizing
// and retrieving depends on the time that passed (CallAt).
type WorkItem struct {
	Version     int               `json:"v"` // WorkItemVersion
	Tenant      platform.TenantID `json:"tenant"`
	Payment     platform.PublicID `json:"payment"`
	Seq         int               `json:"seq"` // the payment's version (Intent.Version)
	Status      Status            `json:"status"`
	Call        Call              `json:"call"`
	AmountMinor int64             `json:"amount_minor"`
	Currency    string            `json:"currency"`
	// LeftUs is what remained of the payment window at At, by the database's clock, in
	// microseconds.
	LeftUs int64     `json:"left_us"`
	At     time.Time `json:"at"`
}

// ItemOf is the work item of the payment as read at now.
func ItemOf(tenant platform.TenantID, in Intent, now time.Time) WorkItem {
	return WorkItem{Version: WorkItemVersion, Tenant: tenant, Payment: in.ID,
		Seq: in.Version, Status: in.Status, Call: in.Next, AmountMinor: in.Amount.Minor(),
		Currency: in.Amount.Currency(), LeftUs: in.Left.Microseconds(), At: now}
}

// Check refuses an item no attempt could have left: one of another version, or whose state, call,
// version or money no payment has. An item that passes may still be of a payment that is not there.
func (w WorkItem) Check() error {
	_, known := successors[w.Status]
	switch {
	case w.Version != WorkItemVersion:
		return fmt.Errorf("payments: work item of version %d, not %d", w.Version,
			WorkItemVersion)
	case !known || w.Seq < 1 || !slices.Contains(itemCalls, w.Call):
		return fmt.Errorf("payments: work item of payment %v at %d, %q, asking %q", w.Payment,
			w.Seq, w.Status, w.Call)
	}
	_, err := w.Amount()
	return err
}

// itemCalls are the calls a work item may ask for (IntentOf's next_call).
var itemCalls = []Call{CallNone, CallAuthorize, CallRetrieve, CallSecure, CallCapture}

// Amount is the payment's money, or an error for an item that carries none a payment can have.
func (w WorkItem) Amount() (orders.Money, error) {
	m, err := orders.NewMoney(w.AmountMinor, w.Currency)
	if err != nil {
		return orders.Money{}, fmt.Errorf("payments: the work item of payment %v: %w", w.Payment,
			err)
	}
	return m, nil
}

// Left is what remains of the payment window at now, as the item measured it.
func (w WorkItem) Left(now time.Time) time.Duration {
	return time.Duration(w.LeftUs)*time.Microsecond - now.Sub(w.At)
}

// CallAt is the call to make at now: the item's, except that past the window nothing new is asked
// for, only what the provider already has counts (retrieve, not authorize). The window is measured
// from what the database said remained of it, so that a difference between its clock and this
// process's shifts nothing; a process that recovers another's item compares their clocks, which
// can only change which question is asked near the end of the window (the database judges the
// answer by its own clock: Seen).
func (w WorkItem) CallAt(now time.Time) Call {
	if w.Call == CallAuthorize && w.Left(now) <= 0 {
		return CallRetrieve
	}
	return w.Call
}

// RefundWorkflowName is the workflow of a refund, on the same queue: Ops.OpenRefund enqueues it.
const RefundWorkflowName = "marketplace.refund"

// RefundWorkflowInput is all the workflow of a refund is told: whose refund, and which.
type RefundWorkflowInput struct {
	Version int               `json:"v"`
	Tenant  platform.TenantID `json:"tenant"`
	Refund  platform.PublicID `json:"refund"`
}

// RefundWorkflowID is the id of the workflow of a refund: one per refund.
func RefundWorkflowID(tenant platform.TenantID, refund platform.PublicID) string {
	return fmt.Sprintf("refund:%d:%v", tenant, refund)
}

// WorkflowInputVersion is the Version of the inputs of the workflows of refunds and payouts.
const WorkflowInputVersion = 1

// WorkItemVersion is the Version of a work item (2: the first was the payment's id alone).
const WorkItemVersion = 2

// WorkflowID is the id of the workflow of a payment: one per payment, so that enqueuing it again
// enqueues nothing.
func WorkflowID(tenant platform.TenantID, payment platform.PublicID) string {
	return fmt.Sprintf("pay:%d:%v", tenant, payment)
}
