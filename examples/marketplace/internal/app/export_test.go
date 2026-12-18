package app

import (
	"context"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/fulfillment"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// SweepOf is one pipeline of a sweep of the tenant, of what pick picks, with no isolation of a
// row the database refuses.
func SweepOf(f *Fulfillment, ctx context.Context, tenant platform.TenantID,
	pick fulfillment.Pick) (Swept, error) {
	return f.sweepPage(ctx, tenant, pick, time.Minute)
}

// CapRuns lowers the pages of s's payout runs (MaxRunPages).
func CapRuns(s *Payments, pages int) { s.runPages = pages }

// CapSweeps lowers the pages of f's sweep of a marketplace (MaxRunPages).
func CapSweeps(f *Fulfillment, pages int) { f.sweepPages = pages }

// PayableMarketplaces lists the marketplaces where a payout run has work, as PayOutAll does.
func PayableMarketplaces(ctx context.Context, control *platform.DB) (all []platform.TenantID,
	err error) {
	listed := pages(payable(MaxPayoutPage), func(m ledger.Payable) error {
		all = append(all, platform.TenantID(m.TenantID))
		return nil
	})
	return all, walk(ctx, control, MaxPayoutPage, listed)
}

// Isolable and Held are what a sweep takes apart, and what of it it leaves to the next.
var Isolable, Held = isolable, held

// SetSweepLockWait sets how long f's sweep waits for a lock (RunLockWait).
func SetSweepLockWait(f *Fulfillment, wait time.Duration) { f.lockWait = wait }

// SetPayoutLockWait sets how long s's payout runs wait for a lock (RunLockWait).
func SetPayoutLockWait(s *Payments, wait time.Duration) { s.lockWait = wait }

// QueueCheckout queues the script of Checkout on p, for a test that measures its statements, and
// returns the read of the order placed under the request's key.
func QueueCheckout(p *sqlgen.Pipeline, tenant platform.TenantID, buyer int64,
	r orders.Request) (*sqlgen.RowFuture[orders.Order], error) {
	c, err := queueCheckout(p, tenant, buyer, r)
	return c.order, err
}

// Advance is one step of the payment, read first: Attempt from the work item of the payment as it
// is now, returning the payment as the step left it (as it was read when nothing was recorded).
// The tests drive payments by their id; the worker and reconciliation carry their work items.
func (s *Payments) Advance(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (payments.Intent, error) {
	in, err := s.read(ctx, tenant, id)
	if err != nil || in.Next == payments.CallNone {
		return in, err
	}
	after, _, err := s.attempt(ctx, payments.ItemOf(tenant, in, time.Now()))
	if after.Version == 0 {
		return in, err
	}
	return after, err
}

// AdvanceRefund is one step of the refund, read first, as its workflow's first step takes it:
// AttemptRefund from the work item of the refund as it is now (BeginRefund), unless it has ended.
// The tests drive refunds by their id; the worker carries their work items.
func (s *Payments) AdvanceRefund(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (payments.RefundStatus, error) {
	item, status, err := s.BeginRefund(ctx, tenant, id)
	if err != nil || status.Final() {
		return status, err
	}
	return s.AttemptRefund(ctx, item)
}

// AdvancePayout is AdvanceRefund of a payout.
func (s *Payments) AdvancePayout(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (ledger.PayoutStatus, error) {
	item, status, err := s.BeginPayout(ctx, tenant, id)
	if err != nil || status.Final() {
		return status, err
	}
	return s.AttemptPayout(ctx, item)
}
