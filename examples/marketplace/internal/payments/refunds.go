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
	ID       platform.PublicID
	Status   RefundStatus
	Amount   orders.Money
	Payment  platform.PublicID // whose money it is
	Suborder platform.PublicID // what is not being sold after all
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
		Payment: row.Payment, Suborder: row.Suborder}, nil
}

// Refund reads a refund.
func (o Ops) Refund(id platform.PublicID) RefundReading {
	return RefundReading{o.pl.ReadRefund(orders.Suborders(), o.tenant, id)}
}

// OpenRefund queues the refund of money of a suborder, which what names (a query with the columns
// tenant_id, order_id, suborder_id and total_minor, the money to give back: orders.SuborderNamed
// for all the suborder cost, fulfillment.ReturnedValue for a return's units), named by what caused
// it (reference, once per marketplace: a repeat opens nothing), with the event that says so and the
// durable workflow that returns the money (see RefundWorkflowInput). The payment of the suborder's
// order must be captured and what must name a row, or the pipeline fails; of no money there is no
// refund.
func (o Ops) OpenRefund(what sqlgen.Query, reference string) {
	o.pl.OpenRefund(what, o.tenant, reference, RefundWorkflowName, QueueName,
		WorkflowInputVersion).AssertFound().Label(labelRefundable)
}

// EndRefund queues the end of a requested refund, as to says (RefundDone or RefundDeclined), with
// its event, or fails the pipeline (Stale) when it is not requested. It panics for another state
// (a programming error).
func (o Ops) EndRefund(id platform.PublicID, to RefundStatus) {
	if !to.Final() {
		panic(fmt.Sprintf("payments: a refund does not end %q", to))
	}
	o.pl.EndRefund(string(to), o.tenant, id).AssertRows(1).Label(labelStale)
}
