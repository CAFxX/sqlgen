package app

import (
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/runtime"
)

// QueueCheckout queues the script of Checkout on p, for a test that measures its statements, and
// returns the read of the order placed under the request's key.
func QueueCheckout(p *runtime.Pipeline, tenant platform.TenantID, buyer int64,
	r orders.Request) (*runtime.RowFuture[orders.Order], error) {
	c, err := queueCheckout(p, tenant, buyer, r)
	return c.order, err
}
