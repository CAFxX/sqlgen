package payments

import (
	"fmt"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/internal/paymentsdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// RefundStatus is the state of a refund: requested until the provider's word ends it, once.
type RefundStatus string

// The states of a refund.
const (
	RefundRequested RefundStatus = "requested"
	// RefundDone: the money was returned.
	RefundDone RefundStatus = "refunded"
	// RefundDeclined: the provider refused. Nothing was returned and nothing will be by itself.
	RefundDeclined RefundStatus = "declined"
)

// Final reports whether the state is one of a refund's and nothing follows it.
func (s RefundStatus) Final() bool { return s == RefundDone || s == RefundDeclined }

// Refund is money of a captured payment given back, as it stands.
type Refund struct {
	ID      platform.PublicID
	Status  RefundStatus
	Amount  orders.Money
	Payment platform.PublicID // whose money it is
}

// RefundReading is the future of a Refund.
type RefundReading struct {
	row *sqlgen.RowFuture[paymentsdb.RefundRow]
}

// Get returns the refund: sql.ErrNoRows when there is none.
func (r RefundReading) Get() (Refund, error) {
	row, err := r.row.Get()
	if err != nil {
		return Refund{}, err
	}
	amount, err := orders.NewMoney(row.AmountMinor, row.Currency)
	if err != nil {
		return Refund{}, fmt.Errorf("payments: refund %v: %w", row.PublicID, err)
	}
	return Refund{ID: row.PublicID, Status: RefundStatus(row.Status), Amount: amount,
		Payment: row.Payment}, nil
}

// Refund reads a refund.
func (o Ops) Refund(id platform.PublicID) RefundReading {
	return RefundReading{o.pl.ReadRefund(o.tenant, id)}
}

// OpenRefund queues a refund of money of a suborder for each row of what (a query with the columns
// tenant_id, order_id, suborder_id, total_minor, the money to give back, and public_id, of what
// caused it: fulfillment.ReturnedValue for a return's units), named by the cause and that public
// id (once per marketplace: a repeat opens nothing), with the event that says so and the durable
// workflow that returns the money (see RefundWorkflowInput). The payment of each suborder's order
// must be captured, or the pipeline fails; of no money there is no refund.
func (o Ops) OpenRefund(what sqlgen.Query, cause string) {
	o.pl.OpenRefund(what, o.tenant, cause, RefundWorkflowName, QueueName,
		WorkflowInputVersion).AssertFound().Label(labelRefundable)
}

// OpenRefunds is OpenRefund of the rows of what whose suborder_id is among suborders (the text of
// a bigint[], a value the pipeline may compute): of orders.Suborders, the refunds of all that the
// suborders cost.
func (o Ops) OpenRefunds(what sqlgen.Query, suborders sqlgen.Arg[string], cause string) {
	o.pl.OpenRefund(what, o.tenant, cause, RefundWorkflowName, QueueName, WorkflowInputVersion,
		paymentsdb.AmongArg(suborders)).AssertFound().Label(labelRefundable)
}

// RefundSeen are the conditions on what the provider's answer about a refund means, which
// ObserveRefund locked: see ObserveRefund in sqlgen.yaml for each. No two of them hold.
type RefundSeen = paymentsdb.ObserveRefundConds

// RefundObservation is an answer locked beside the refund it is about (ObserveRefund): the
// conditions that decide what it means, and the refund's state under the lock.
type RefundObservation struct {
	RefundSeen
	row *sqlgen.RowFuture[string]
}

// Status is the refund's state before what the answer made of it: sql.ErrNoRows when there is no
// such refund.
func (o RefundObservation) Status() (RefundStatus, error) {
	s, err := o.row.Get()
	return RefundStatus(s), err
}

// ObserveRefund queues the lock of the refund with the provider's answer to the call that returns
// its money set beside it, for the conditions that decide what the answer means (RefundSeen), and
// marks the refund attempted, as Observe does a payment.
func (o Ops) ObserveRefund(id platform.PublicID, answer Report) RefundObservation {
	row := o.pl.ObserveRefund(string(answer.State), answer.Amount.Minor(),
		answer.Amount.Currency(), o.tenant, id)
	o.pl.RefundAttempted(o.tenant, id)
	return RefundObservation{paymentsdb.ObserveRefundWhere(row), row}
}

// EndRefund queues the end of a requested refund, as to says (RefundDone or RefundDeclined), with
// its event, where ObserveRefund found it requested under the lock: the pipeline fails when it is
// not. It panics for another state (a programming error).
func (o Ops) EndRefund(id platform.PublicID, to RefundStatus) {
	if !to.Final() {
		panic(fmt.Sprintf("payments: a refund does not end %q", to))
	}
	o.pl.EndRefund(string(to), o.tenant, id).AssertRows(1)
}
