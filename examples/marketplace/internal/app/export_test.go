package app

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// CancelOverdue is what Sweep does with one shipment it found past its time.
var CancelOverdue = (*Fulfillment).cancelOverdue

// ExpireOverdue is what Sweep does with one return it found past its time.
var ExpireOverdue = (*Fulfillment).expire

// CapRuns lowers the pages of s's payout runs (MaxRunPages).
func CapRuns(s *Payments, pages int) { s.runPages = pages }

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

// ItemOf is the work item of the payment as it is now.
func (s *Payments) ItemOf(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (payments.WorkItem, error) {
	in, err := s.read(ctx, tenant, id)
	return payments.ItemOf(tenant, in, time.Now()), err
}

func (s *Payments) read(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (payments.Intent, error) {
	var reading payments.Reading
	if err := s.db.Read(ctx, tenant, func(p *sqlgen.Pipeline) error {
		reading = payments.In(p, tenant).Payment(id)
		return nil
	}); err != nil {
		return payments.Intent{}, err
	}
	in, err := reading.Get()
	if errors.Is(err, sql.ErrNoRows) {
		return payments.Intent{}, ErrNotFound
	}
	return in, err
}
