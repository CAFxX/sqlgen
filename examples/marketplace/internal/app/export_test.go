package app

import (
	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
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
