// Package ledger owns the record of the money that moved: a double-entry ledger, the terms by which
// a sale is split between a marketplace and its sellers, and the payouts that send the sellers
// theirs.
//
// A money fact is one journal, named by it, posted by the statement of the fact's kind in the
// transaction that records the fact: its postings each carry an amount from one account to another,
// so every journal balances, and a repeat of the fact posts nothing. Journals are never changed.
//
// The money of a capture is split per suborder: the seller is owed the total less the commission
// (pending: not yet to be paid out), and the marketplace keeps the commission. The commission is
// the marketplace's rate (basis points of the suborder's total, after discounts, so that a coupon
// is borne by the sellers as the order splits it), rounded down to whole minor units
// (sqlgen.yaml, PostCapture). A refund of a suborder's money reverses the same part of what its
// capture posted for it (PostRefund). Once nothing of a suborder can be returned any more, what is
// pending for the seller becomes available (PostReleases), and what is available is paid out
// (OpenPayouts, EndPayout).
package ledger

import (
	"embed"
	"fmt"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger/internal/ledgerdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/migrate"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrations is the module's migration set.
func Migrations() migrate.Module {
	return migrate.Module{Name: "ledger", FS: migrations, Dir: "migrations"}
}

// DefaultCommissionBPS is ten percent, in basis points: the commission the seed and the tests
// provision their marketplaces with.
const DefaultCommissionBPS int32 = 1000

// Account is one account of the chart: what it is of and, for a seller's, whose.
type Account struct {
	name   string
	seller int64 // 0: the marketplace's own
}

// The marketplace's own accounts.
var (
	// Clearing is the money held at the payment provider.
	Clearing = Account{name: "clearing"}
	// Commission is what the marketplace earned.
	Commission = Account{name: "commission"}
)

// SellerPending is what the marketplace owes a seller and may not pay out yet.
func SellerPending(seller int64) Account { return sellers("seller_pending", seller) }

// SellerAvailable is what the marketplace owes a seller and may pay out.
func SellerAvailable(seller int64) Account { return sellers("seller_available", seller) }

func sellers(name string, seller int64) Account {
	if seller <= 0 {
		panic(fmt.Sprintf("ledger: %s of no seller (%d)", name, seller))
	}
	return Account{name, seller}
}

// Control is a control-plane view of a pipeline: provisioning (Provision) and reconciliation
// (Across).
type Control struct{ pl *ledgerdb.Pipeline }

// Provision returns the control-plane view of p.
func Provision(p *sqlgen.Pipeline) Control { return Control{ledgerdb.WrapPipeline(p)} }

// Terms queues a new marketplace's terms: the commission it takes of a sale, in basis points
// (0 to 10000). A marketplace needs them before it can capture a payment, so they are written in
// the transaction that creates it (app.ProvisionMarketplace).
func (c Control) Terms(tenant sqlgen.Arg[int64], commissionBPS int32) {
	c.pl.ProvisionTerms(tenant, commissionBPS)
}

// Ops is the view of a pipeline for one tenant: every statement it queues carries that tenant's id.
type Ops struct {
	pl     *ledgerdb.Pipeline
	tenant platform.TenantID
}

// In returns the ledger operations on p for the tenant.
func In(p *sqlgen.Pipeline, tenant platform.TenantID) Ops {
	return Ops{ledgerdb.WrapPipeline(p), tenant}
}

const (
	labelCapture = "ledger: a captured payment, in a marketplace with terms"
	labelRefund  = "ledger: money returned that is within what a suborder's capture posted"
	labelPaid    = "ledger: a payout whose money was sent"
	labelStale   = "ledger: the payout is requested"
)

// PostCapture queues the journal of the capture of a payment, after the step that captures it. It
// fails the pipeline when the payment is not captured, and when the marketplace has no terms (a
// provisioning fault: nothing of the capture is recorded until it has them). A payment whose
// journal is posted gets no second one; a capture of nothing (a fully discounted order) has none.
func (o Ops) PostCapture(payment platform.PublicID) {
	o.pl.PostCapture(payments.CaptureOf(o.tenant, payment),
		orders.Suborders()).AssertFound().Label(labelCapture)
}

// PostRefund queues the journal of a refund, after the step that ends it as refunded (which holds
// the payment's row until the transaction ends): the money's part of the postings of the capture of
// the suborder, reversed. It fails the pipeline when the money was not returned, and when it is
// more than is left of what the capture posted for the suborder. A refund whose journal is posted
// gets no second one.
func (o Ops) PostRefund(refund platform.PublicID) {
	o.pl.PostRefund(payments.RefundedOf(o.tenant, refund)).AssertFound().Label(labelRefund)
}

// Balance reads the balance of an account: for clearing, the money held; for the others, what has
// been earned or is owed there. It panics on the zero Account, which would read as empty.
func (o Ops) Balance(a Account) *sqlgen.RowFuture[int64] {
	if a == (Account{}) {
		panic("ledger: the balance of the zero Account")
	}
	if a.seller == 0 {
		return o.pl.Balance(int64(o.tenant), a.name)
	}
	return o.pl.SellerBalance(int64(o.tenant), a.name, a.seller)
}
