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

// Unfinished is a payment that is not final although its window is past: whose it is, where it
// stands, and what its next attempt asks (UnfinishedItem).
type Unfinished = paymentsdb.Unfinished

// UnfinishedItem is the work item of the unfinished payment as read at now (ItemOf).
func UnfinishedItem(u Unfinished, now time.Time) WorkItem {
	return WorkItem{Version: WorkflowInputVersion, Tenant: platform.TenantID(u.TenantID),
		Payment: u.PublicID, Seq: int(u.Version), Status: Status(u.Status), Call: Call(u.NextCall),
		AmountMinor: u.AmountMinor, Currency: u.Currency, Free: u.Free, LeftUs: u.LeftUs, At: now}
}

// Unfinished reads at most limit payments that are not final and whose window ended grace ago,
// oldest first, after the one given (nil: the first page, which fixes what the walk is of).
func (c Control) Unfinished(grace time.Duration, after *Unfinished,
	limit int) *sqlgen.SliceFuture[Unfinished] {
	p := paymentsdb.UnfinishedParams{GraceUs: grace.Microseconds(), Limit: int64(limit)}
	if after != nil {
		p.Before, p.AfterExpiry = &after.Before, after.ExpiresAt
		p.AfterTenant, p.AfterID = after.TenantID, after.ID
	}
	return c.pl.Unfinished(p)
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

// UnfinishedRefund is a refund that is not ended: whose it is, and of which payment.
type UnfinishedRefund = paymentsdb.UnfinishedRefund

// UnfinishedRefunds reads at most limit refunds not ended that were asked for grace ago, oldest
// first, after the one given (nil: the first page, which fixes what the walk is of).
func (c Control) UnfinishedRefunds(grace time.Duration, after *UnfinishedRefund,
	limit int) *sqlgen.SliceFuture[UnfinishedRefund] {
	p := paymentsdb.UnfinishedRefundsParams{GraceUs: grace.Microseconds(), Limit: int64(limit)}
	if after != nil {
		p.Before, p.AfterCreated = &after.Before, after.CreatedAt
		p.AfterTenant, p.AfterID = after.TenantID, after.ID
	}
	return c.pl.UnfinishedRefunds(p)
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
