package payments

import (
	"fmt"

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

// WorkflowInput is all a workflow is told: whose payment and which. DBOS's tables have no row-level
// security, so no amount and nothing about anyone goes there; the workflow reads the rest in the
// tenant's scope.
type WorkflowInput struct {
	Version int               `json:"v"`
	Tenant  platform.TenantID `json:"tenant"`
	Payment platform.PublicID `json:"payment"`
}

// RefundWorkflowName is the workflow of a refund, on the same queue: Ops.OpenRefund enqueues it.
const RefundWorkflowName = "marketplace.refund"

// RefundWorkflowInput is all the workflow of a refund is told, as WorkflowInput.
type RefundWorkflowInput struct {
	Version int               `json:"v"`
	Tenant  platform.TenantID `json:"tenant"`
	Refund  platform.PublicID `json:"refund"`
}

// RefundWorkflowID is the id of the workflow of a refund: one per refund.
func RefundWorkflowID(tenant platform.TenantID, refund platform.PublicID) string {
	return fmt.Sprintf("refund:%d:%v", tenant, refund)
}

// WorkflowInputVersion is the Version of the inputs Ops.HandOver and Ops.OpenRefund write.
const WorkflowInputVersion = 1

// WorkflowID is the id of the workflow of a payment: one per payment, so that enqueuing it again
// enqueues nothing.
func WorkflowID(tenant platform.TenantID, payment platform.PublicID) string {
	return fmt.Sprintf("pay:%d:%v", tenant, payment)
}
