package payments

import (
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/internal/paymentsdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// Control is the view of a control-plane pipeline (platform.DB.Control): the payments of every
// marketplace, for reconciliation. It changes nothing: a payment is changed in its tenant's scope.
type Control struct{ pl *paymentsdb.Pipeline }

// Across returns that view on p. The pipeline fails unless its role sees every tenant's rows.
func Across(p *sqlgen.Pipeline) Control {
	platform.RequireEveryTenant(p)
	return Control{paymentsdb.WrapPipeline(p)}
}

// Stall is a marketplace with work that stopped, and the cutoffs it was found by: payments whose
// window ended by Ended, and payments, refunds or payouts that no attempt has answered about since
// Quiet.
type Stall = paymentsdb.Stall

// StalledPayments reads at most limit marketplaces, after the one given (nil: from the first), with
// a payment whose work stopped: not final grace after its window, and no answer recorded about it
// for idle (Ops.HandBack, which hands them back, says why).
func (c Control) StalledPayments(grace, idle time.Duration, after *Stall,
	limit int) *sqlgen.SliceFuture[Stall] {
	var last int64 // tenant ids start at 1
	if after != nil {
		last = after.TenantID
	}
	return c.pl.StalledPayments(grace.Microseconds(), idle.Microseconds(), last, int64(limit))
}

// RefundStall is Stall of the refunds, which have no window.
type RefundStall = paymentsdb.RefundStall

// StalledRefunds is StalledPayments of the refunds still requested.
func (c Control) StalledRefunds(idle time.Duration, after *RefundStall,
	limit int) *sqlgen.SliceFuture[RefundStall] {
	var last int64
	if after != nil {
		last = after.TenantID
	}
	return c.pl.StalledRefunds(idle.Microseconds(), last, int64(limit))
}

// Dispute is a notification that could not be applied: money may have moved in a way the
// marketplace's record does not show.
type Dispute = paymentsdb.Dispute

// Disputed reads at most limit disputed notifications, after the one given (nil: the first page).
func (c Control) Disputed(after *Dispute, limit int) *sqlgen.SliceFuture[Dispute] {
	p := paymentsdb.DisputedParams{Limit: int64(limit)}
	if after != nil {
		p.AfterTenant, p.AfterProvider = after.TenantID, after.Provider
		p.AfterEvent = after.ProviderEventID
	}
	return c.pl.Disputed(p)
}

// DeclinedRefund is a refund the provider refused, which leaves its buyer unpaid until someone
// does something about it.
type DeclinedRefund = paymentsdb.DeclinedRefund

// DeclinedRefunds reads at most limit declined refunds that nobody has resolved, after the one
// given (nil: the first page).
func (c Control) DeclinedRefunds(after *DeclinedRefund,
	limit int) *sqlgen.SliceFuture[DeclinedRefund] {
	p := paymentsdb.DeclinedRefundsParams{Limit: int64(limit)}
	if after != nil {
		p.AfterTenant, p.AfterID = after.TenantID, after.ID
	}
	return c.pl.DeclinedRefunds(p)
}

// HandedBack is a payment Ops.HandBack handed back: which, where it stands, and the id of the
// workflow it was handed back to (nil: it was given up), and how many times it was handed back
// since it last moved.
type HandedBack = paymentsdb.HandedBack

// HandBack queues the hand-back of at most limit of the tenant's payments that had stopped by the
// cutoffs of the stall (StalledPayments) to a new workflow each, which begins as the checkout's
// does (WorkflowInput). A payment is marked attempted as it is handed back, so that it is handed
// back once however many passes meet it; the workflow's id adds to WorkflowID's the attempt the
// payment was idle since. Each hand-back since the payment last moved doubles the wait before the
// next (idle, the stall's, times 2^n): after the eighth it is given up instead (no workflow), and
// so again every 2^8 idle, until it moves. Rows another transaction holds are skipped: someone is
// on them.
func (o Ops) HandBack(s Stall, idle time.Duration, limit int) *sqlgen.SliceFuture[HandedBack] {
	return o.pl.HandBack(paymentsdb.HandBackParams{TenantID: o.tenant, Ended: s.Ended,
		Quiet: s.Quiet, IdleUs: idle.Microseconds(), Limit: int64(limit),
		Workflow: WorkflowName, Queue: QueueName, Version: WorkflowInputVersion})
}

// HandedBackRefund is a refund Ops.HandBackRefunds handed back, or gave up, and the payment it is
// of.
type HandedBackRefund = paymentsdb.HandedBackRefund

// HandBackRefunds is HandBack of the tenant's refunds still requested (StalledRefunds), to a new
// workflow each, which begins as Ops.OpenRefund's does.
func (o Ops) HandBackRefunds(s RefundStall, idle time.Duration,
	limit int) *sqlgen.SliceFuture[HandedBackRefund] {
	return o.pl.HandBackRefunds(paymentsdb.HandBackRefundsParams{TenantID: o.tenant,
		Quiet: s.Quiet, IdleUs: idle.Microseconds(), Limit: int64(limit),
		Workflow: RefundWorkflowName, Queue: QueueName, Version: WorkflowInputVersion})
}
