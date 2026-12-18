package payflow

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/fakepay"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// reconciling has a worker reconcile, at once and again and again.
func (m *market) reconciling(t *testing.T) func(*Config) {
	control := m.d.Platform(t, platform.RoleOperator)
	return func(c *Config) {
		c.Control, c.ReconcileEvery, c.Grace = control, 5*time.Millisecond, time.Nanosecond
		c.Fulfillment = app.NewFulfillment(m.db)
	}
}

func (m *market) becomes(t *testing.T, id platform.PublicID, want string) {
	t.Helper()
	eventually(t, "the payment is "+want, func() bool { return m.state(t, id).payment == want })
}

// What no workflow will finish any worker's reconciliation hands back to a new workflow, which
// ends it: the payment of a workflow that DBOS marked failed, of one that gave up, and of one left
// to an executor that never came back. If that executor does come back, its workflow finds the
// payment ended and ends.
func TestReconciliationEndsThePaymentsOfStrandedWorkflows(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	failed := m.order(t)
	m.exec(t, `UPDATE dbos.workflow_status SET status = 'MAX_RECOVERY_ATTEMPTS_EXCEEDED'`)

	retired := func(c *Config) {
		c.ExecutorID, c.RetryFirst, c.RetryMax = "retired", time.Hour, time.Hour
	}
	left := m.order(t)
	m.calls(fakepay.Authorize, fakepay.Pend)
	w := m.start(t, nil, retired)
	m.waits(t, payments.WorkflowID(m.Tenant, left))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	m.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault { return fakepay.Unreachable })
	gaveUp := m.order(t)
	w = m.start(t, nil, func(c *Config) { c.Attempts = 2 })
	if _, err := ended(w, payments.WorkflowID(m.Tenant, gaveUp)); err == nil {
		t.Fatal("the workflow did not give up")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	m.fake.Script(nil)
	m.fake.Resolve(left, true)
	for _, id := range []platform.PublicID{failed, left, gaveUp} {
		m.overdue(t, id)
	}
	m.stall(t)
	m.start(t, nil, m.reconciling(t))
	m.becomes(t, failed, "expired")
	m.becomes(t, left, "captured")
	m.becomes(t, gaveUp, "expired")
	workflow := payments.WorkflowID(m.Tenant, left)
	if got := m.workflowStatus(t, workflow); got != "PENDING" {
		t.Fatalf("the retired executor's workflow is %s", got)
	}

	back := m.start(t, nil, retired)
	// it ends at the end of the wait it was left in, which a message cuts short
	if err := dbos.Send(back.dbos, workflow, "", payments.Topic); err != nil {
		t.Fatal(err)
	}
	if got, err := ended(back, workflow); err != nil || got != payments.Captured {
		t.Fatalf("ended %q, %v", got, err)
	}
	if n := len(m.fake.Captures(left)); n != 1 {
		t.Fatalf("%d captures", n)
	}
}

// stuck answers about one payment as if its money were taken, and about another not until the call
// is given up.
type stuck struct {
	*fakepay.Provider
	taken, silent platform.PublicID
	asked         chan struct{}
	once          sync.Once
	gaveUp        chan struct{}
}

func (s *stuck) Retrieve(ctx context.Context, id platform.PublicID) (payments.Report, error) {
	switch id {
	case s.silent:
		s.once.Do(func() { close(s.asked) })
		<-ctx.Done()
		select {
		case s.gaveUp <- struct{}{}:
		default:
		}
		return payments.Report{}, ctx.Err()
	case s.taken:
		return payments.Report{State: payments.StateCaptured, ID: "taken"}, nil
	}
	return s.Provider.Retrieve(ctx, id)
}

func (s *stuck) Void(ctx context.Context, key string,
	id platform.PublicID) (payments.Report, error) {
	if id == s.taken {
		return payments.Report{State: payments.StateCaptured, ID: "taken"}, nil
	}
	return s.Provider.Void(ctx, key, id)
}

// What a pass hands back its worker runs: it logs what it cannot end, loudly where only a person
// can, and Close ends a call to the provider under way that does not return.
func TestReconciliationReportsAndStopsWithItsWorker(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	taken, silent := m.order(t), m.order(t)
	m.exec(t, `DELETE FROM dbos.workflow_status`) // nothing but reconciliation looks at them
	m.overdue(t, taken)
	m.overdue(t, silent)
	m.stall(t)
	provider := &stuck{Provider: m.fake, taken: taken, silent: silent, asked: make(chan struct{}),
		gaveUp: make(chan struct{}, 1)}
	w := m.start(t, m.through(provider), m.reconciling(t), func(c *Config) {
		c.AttemptTimeout = time.Hour
	})
	select {
	case <-provider.asked:
	case <-time.After(patience):
		t.Fatal("no pass")
	}
	eventually(t, "the payment whose money was taken is logged", func() bool {
		return len(m.logs.matching("ERROR payflow: a payment needs a person")) == 1
	})
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-provider.gaveUp:
	default:
		t.Fatal("closed with a pass under way")
	}
	if got := m.state(t, taken); got.payment != "requires_authorization" || got.order != "placed" {
		t.Fatalf("%+v", got)
	}
}

// The first pass does not wait for the timer, so that a worker restarted more often than
// ReconcileEvery still reconciles, and Close does not wait for the next one. A disputed
// notification is logged with all that names it to whoever handles it.
func TestAWorkerReconcilesAsItStarts(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	id := m.order(t)
	m.exec(t, `DELETE FROM dbos.workflow_status`)
	m.overdue(t, id)
	m.stall(t)
	m.exec(t, `INSERT INTO payments.inbox (tenant_id, provider, provider_event_id, payment, kind,
		amount_minor, currency, provider_payment_id, payload, outcome)
		VALUES ($1, 'acme', 'odd', $2, 'captured', 1, 'EUR', 'p1', '', 'rejected')`, m.Tenant, id)
	w := m.start(t, nil, m.reconciling(t), func(c *Config) { c.ReconcileEvery = time.Hour })
	m.becomes(t, id, "expired")
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got := m.logs.matching("ERROR payflow: a payment needs a person")
	if len(got) != 1 || !strings.Contains(got[0], " provider=acme event=odd ") {
		t.Fatalf("logged %q", m.logs.matching(""))
	}
}

// A payment handed back is logged, once, and its new workflow keeps at it until the provider
// answers; a pass that fails is logged, and the next pass is made.
func TestAFailedPassIsLoggedAndMadeAgain(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	id := m.order(t)
	m.exec(t, `DELETE FROM dbos.workflow_status`)
	m.overdue(t, id)
	m.stall(t)
	asked := m.calls(fakepay.Retrieve, fakepay.Unreachable)
	// an Idle of over an hour: the new workflow's unanswered attempts do not stop it again
	m.start(t, nil, m.reconciling(t), func(c *Config) { c.AttemptTimeout = time.Hour })
	eventually(t, "the new workflow asks again", func() bool { return asked() >= 2 })
	if got := m.logs.matching("handed back"); len(got) != 1 ||
		!strings.HasPrefix(got[0], "WARN payflow: a payment is not ended") {
		t.Fatalf("logged %q", got)
	}
	m.fake.Script(nil)
	m.becomes(t, id, "expired")

	bound := m.d.Platform(t, platform.RoleApp)
	m.start(t, nil, m.reconciling(t), func(c *Config) {
		c.Control, c.ExecutorID, c.PayoutEvery = bound, "misconfigured", 5*time.Millisecond
	})
	eventually(t, "two passes fail", func() bool {
		return len(m.logs.matching("ERROR payflow: reconciliation failed")) >= 2 &&
			len(m.logs.matching("ERROR payflow: the sweep failed")) >= 2 &&
			len(m.logs.matching("ERROR payflow: the payout runs failed")) >= 2
	})
}

// A worker with a control plane makes the payout runs as it starts and every PayoutEvery, and
// sends what they open. A payout the provider refuses is logged to a person, and paid by a later
// run.
func TestAWorkerPaysSellers(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	seller := m.owed(t, 1, 700)[0]
	var refused atomic.Bool
	m.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault {
		if refused.CompareAndSwap(false, true) {
			return fakepay.Decline
		}
		return fakepay.OK
	})
	m.start(t, nil, m.reconciling(t), func(c *Config) { c.PayoutEvery = 5 * time.Millisecond })
	to := payments.Payee{Tenant: m.Tenant, Seller: seller}
	eventually(t, "the refused payout is logged", func() bool {
		return len(m.logs.matching("ERROR payflow: a payout needs a person")) > 0
	})
	eventually(t, "a later run pays", func() bool { return len(m.fake.Payouts(to)) == 1 })
	eventually(t, "it is recorded", func() bool {
		var paid, requested int
		if err := m.super.QueryRow(`SELECT count(*) FILTER (WHERE status = 'paid'),
				count(*) FILTER (WHERE status = 'requested')
			FROM ledger.payouts WHERE tenant_id = $1`, m.Tenant).Scan(&paid,
			&requested); err != nil {
			t.Fatal(err)
		}
		return paid == 1 && requested == 0
	})
	if got := m.fake.Payouts(to); len(got) != 1 {
		t.Fatalf("sent %v", got)
	}
}

// A payout refused before its workflow's first step (reconciliation, or another worker, recorded
// the answer) is logged by the workflow all the same, which finds it so.
func TestAPayoutRefusedBeforeItsWorkflowIsLogged(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	seller := m.owed(t, 1, 700)[0]
	// its workflow waits for a worker
	get(m.pay.PayOut(ctx, m.Tenant, 10, time.Minute, unexpected(t)))(t)
	id := m.payoutOf(t, seller)
	m.calls(fakepay.Payout, fakepay.Decline)
	item, _, err := m.pay.BeginPayout(ctx, m.Tenant, id)
	if got := get(m.pay.AttemptPayout(ctx, get(item, err)(t)))(t); got != ledger.PayoutFailed {
		t.Fatalf("the payout is %s", got)
	}
	w := m.start(t, nil) // no control plane: the workflow alone can say it
	if got, err := endedAs[ledger.PayoutStatus](w, ledger.PayoutWorkflowID(m.Tenant,
		id)); err != nil || got != ledger.PayoutFailed {
		t.Fatalf("the workflow ended %s, %v", got, err)
	}
	if got := m.logs.matching("ERROR payflow: a payout needs a person"); len(got) != 1 {
		t.Errorf("logged %q", got)
	}
}

// A worker with a control plane cancels what a seller did not ship in time and returns the money,
// and takes on the refund of a workflow that gave up.
func TestAWorkerSweepsAndRefunds(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	stranded := m.canceled(t, 1)[0]
	m.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault { return fakepay.Unreachable })
	w := m.start(t, nil, func(c *Config) { c.Attempts = 2 })
	if _, err := endedAs[payments.RefundStatus](w,
		payments.RefundWorkflowID(m.Tenant, stranded.refund)); err == nil {
		t.Fatal("the workflow did not give up")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	m.fake.Script(nil)

	late := m.order(t)
	m.stall(t)
	m.start(t, nil, m.reconciling(t))
	m.becomes(t, late, "captured")
	m.exec(t, `UPDATE fulfillment.shipments h SET ship_by = statement_timestamp()
		WHERE h.tenant_id = $1 AND h.status = 'awaiting'`, m.Tenant)
	eventually(t, "both are refunded", func() bool {
		return m.refundStatus(t, stranded.refund) == "refunded" &&
			m.state(t, late).booked == 0 && m.state(t, late).journals == 2
	})
	if a, b := len(m.fake.Refunds(late)), len(m.fake.Refunds(stranded.payment)); a != 1 || b != 1 {
		t.Fatalf("%d and %d refunds", a, b)
	}
}

// earlierPaymentWorkflow is the name of the payment workflow whose steps were one attempt each: the
// steps of payments.WorkflowName record what it could not replay, nor it theirs.
const earlierPaymentWorkflow = "marketplace.payment"

// A worker runs the workflows of the names it registers only, none of an earlier version of the
// payment's: one left in flight by an earlier deployment stays where it was, and reconciliation
// ends its payment.
func TestAWorkflowOfAnEarlierNameIsLeftToReconciliation(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	id := m.order(t)
	workflow := payments.WorkflowID(m.Tenant, id)
	m.exec(t, `UPDATE dbos.workflow_status SET name = $1 WHERE workflow_uuid = $2`,
		earlierPaymentWorkflow, workflow)
	m.overdue(t, id)
	m.stall(t)
	asked := m.calls(fakepay.Authorize, fakepay.OK)
	w := m.start(t, nil, m.reconciling(t))
	var names []string
	for _, e := range dbos.ListRegisteredWorkflows(w.dbos) {
		names = append(names, e.Name)
	}
	slices.Sort(names)
	want := []string{ledger.PayoutWorkflowName, payments.WorkflowName,
		payments.RefundWorkflowName}
	if slices.Sort(want); !slices.Equal(names, want) || slices.Contains(names,
		earlierPaymentWorkflow) {
		t.Fatalf("registered %v, want %v", names, want)
	}
	m.becomes(t, id, "expired")
	if n, status := asked(), m.workflowStatus(t, workflow); n != 0 || status == "SUCCESS" {
		t.Fatalf("%d authorizations, the workflow %s", n, status)
	}
}
