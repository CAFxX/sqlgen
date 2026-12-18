package payflow

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/fakepay"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// A scenario is one way a payment goes, with the points an uninterrupted workflow passes, in order:
//
//	entering S   an attempt is about to begin, the payment being in state S
//	calling O    the provider is about to be called (method O)
//	answered O   the provider has done what it does, nothing of it recorded
//	recorded S   the attempt committed state S, DBOS has not recorded the step
//
// A worker can be stopped at any of them, which is every step boundary and every point inside a
// step: what is before a step and after the previous one's record is "entering", and a step that
// makes several attempts passes "recorded S" and "entering S" between two of them, with nothing
// of the first recorded by DBOS.
type scenario struct {
	name    string
	path    []string
	faults  map[fakepay.Op][]fakepay.Fault // what the calls of a method meet, in turn; then OK
	before  func(*market, testing.TB, platform.PublicID)
	pending func(*market, testing.TB, platform.PublicID) // when a pending payment is looked at
	history string                                       // the events of the payment, in the end
}

// last is the state the payment ends in: the kind of its last event.
func (s *scenario) last() payments.Status {
	events := strings.Fields(s.history)
	return payments.Status(events[len(events)-1])
}

func points(path ...string) []string { return path }

var authorize = points("entering requires_authorization", "calling authorize",
	"answered authorize")

var capture = points("entering authorized", "recorded capturing", "entering capturing",
	"calling capture", "answered capture")

func join(parts ...[]string) []string { return slices.Concat(parts...) }

func approve(m *market, _ testing.TB, id platform.PublicID) { m.fake.Resolve(id, true) }

var scenarios = []scenario{
	{name: "captured",
		path: join(authorize, points("recorded authorized"), capture,
			points("recorded captured")),
		history: "created authorized capture_started captured"},
	{name: "captured through unanswered calls",
		path: join(authorize, points("recorded authorized"), capture,
			points("recorded captured")),
		faults: map[fakepay.Op][]fakepay.Fault{
			fakepay.Authorize: {fakepay.Unreachable, fakepay.Lost},
			fakepay.Capture:   {fakepay.Lost, fakepay.Unreachable}},
		history: "created authorized capture_started captured"},
	{name: "declined",
		path:    join(authorize, points("recorded declined")),
		faults:  map[fakepay.Op][]fakepay.Fault{fakepay.Authorize: {fakepay.Decline}},
		history: "created declined"},
	{name: "never paid, with the provider away for a while",
		path: points("entering requires_authorization", "calling retrieve", "answered retrieve",
			"calling void", "answered void", "recorded expired"),
		faults: map[fakepay.Op][]fakepay.Fault{
			fakepay.Void: {fakepay.Unreachable, fakepay.Unreachable}},
		before:  (*market).overdue,
		history: "created expired"},
	{name: "voided as the hold ran out",
		path: join(authorize, points("recorded authorized", "entering authorized",
			"calling void", "answered void", "recorded voided")),
		before:  (*market).lapse,
		history: "created authorized voided"},
	{name: "capture refused",
		path: join(authorize, points("recorded authorized"), capture,
			points("calling void", "answered void", "recorded failed")),
		faults:  map[fakepay.Op][]fakepay.Fault{fakepay.Capture: {fakepay.Decline}},
		history: "created authorized capture_started failed"},
	{name: "pending, then approved",
		path: join(authorize, points("recorded authorization_pending",
			"entering authorization_pending", "calling retrieve", "answered retrieve",
			"recorded authorized"), capture, points("recorded captured")),
		faults:  map[fakepay.Op][]fakepay.Fault{fakepay.Authorize: {fakepay.Pend}},
		pending: approve,
		history: "created authorization_pending authorized capture_started captured"},
	{name: "pending until the window ends",
		path: join(authorize, points("recorded authorization_pending",
			"entering authorization_pending", "calling retrieve", "answered retrieve",
			"calling void", "answered void", "recorded expired")),
		faults:  map[fakepay.Op][]fakepay.Fault{fakepay.Authorize: {fakepay.Pend}},
		pending: (*market).overdue,
		history: "created authorization_pending expired"},
}

// run is one order: its scenario, and where its workers are stopped.
type run struct {
	*scenario
	id      platform.PublicID
	stops   []string // not yet reached
	stopped []string // all of them
	reached chan struct{}
	waiting bool // reached the first of stops, in this worker
	faults  map[fakepay.Op][]fakepay.Fault
}

// harness is the payments of a market with the points of the scenarios in it.
type harness struct {
	m    *market
	t    *testing.T
	mu   sync.Mutex
	runs map[platform.PublicID]*run
	// calls serialises the payouts' calls of the fake, calling being the one under way
	calls   sync.Mutex
	calling platform.PublicID
	// keyed counts the calls of each method under each key, by payment
	keyed map[platform.PublicID]map[fakepay.Op]map[string]int
}

// keying counts a call of the method under the key.
func (h *harness) keying(id platform.PublicID, op fakepay.Op, key string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.keyed == nil {
		h.keyed = map[platform.PublicID]map[fakepay.Op]map[string]int{}
	}
	if h.keyed[id] == nil {
		h.keyed[id] = map[fakepay.Op]map[string]int{}
	}
	if h.keyed[id][op] == nil {
		h.keyed[id][op] = map[string]int{}
	}
	h.keyed[id][op][key]++
}

// at stops the calling attempt, when the payment's worker is to be stopped there, until the worker
// is closed: the attempt then ends with the context's error, as if the process had died here.
func (h *harness) at(ctx context.Context, id platform.PublicID, point string) error {
	h.mu.Lock()
	r := h.runs[id]
	stop := !r.waiting && len(r.stops) > 0 && r.stops[0] == point
	if stop {
		r.waiting = true
		close(r.reached)
	}
	h.mu.Unlock()
	if !stop {
		return nil
	}
	<-ctx.Done()
	if errors.Is(ctx.Err(), context.DeadlineExceeded) { // AttemptTimeout, not the worker's Close
		h.t.Errorf("payment %v timed out at %q rather than being stopped", id, point)
	}
	return ctx.Err()
}

// advancing is the Payments a worker drives: app.Payments through the harness.
type advancing struct {
	*harness
	Payments // not reconciled: the workers here have no control plane
}

// Begin has no points: it reads, and asks nothing.
func (a advancing) Begin(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (payments.WorkItem, error) {
	return a.m.pay.Begin(ctx, tenant, id)
}

func (a advancing) Attempt(ctx context.Context,
	item payments.WorkItem) (payments.WorkItem, error) {
	return a.step(ctx, item.Payment, item, func(p *app.Payments) (payments.WorkItem, error) {
		return p.Attempt(ctx, item)
	})
}

// step is an attempt at the payment with its points, which returns the item given when it is
// stopped.
func (a advancing) step(ctx context.Context, id platform.PublicID, item payments.WorkItem,
	attempt func(*app.Payments) (payments.WorkItem, error)) (payments.WorkItem, error) {
	status := a.m.state(a.t, id).payment
	if r := a.runs[id]; r.pending != nil && status == string(payments.AuthorizationPending) {
		r.pending(a.m, a.t, id)
	}
	if err := a.at(ctx, id, "entering "+status); err != nil {
		return item, err
	}
	next, err := attempt(a.m.through(provider{a.harness}))
	if err == nil {
		if err := a.at(ctx, id, "recorded "+string(next.Status)); err != nil {
			return item, err
		}
	}
	return next, err
}

// BeginRefund and BeginPayout have no points either.
func (a advancing) BeginRefund(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (payments.RefundItem, payments.RefundStatus, error) {
	return a.m.pay.BeginRefund(ctx, tenant, id)
}

func (a advancing) BeginPayout(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (payments.PayoutItem, ledger.PayoutStatus, error) {
	return a.m.pay.BeginPayout(ctx, tenant, id)
}

func (a advancing) AttemptRefund(ctx context.Context,
	item payments.RefundItem) (payments.RefundStatus, error) {
	id := item.Refund
	status := a.m.refundStatus(a.t, id)
	if r := a.runs[id]; r.pending != nil && status == string(payments.RefundRequested) {
		r.pending(a.m, a.t, r.id)
	}
	return transferring(ctx, a, id, payments.RefundStatus(status), func(p *app.Payments) (
		payments.RefundStatus, error) {
		return p.AttemptRefund(ctx, item)
	})
}

func (a advancing) AttemptPayout(ctx context.Context,
	item payments.PayoutItem) (ledger.PayoutStatus, error) {
	id := item.Payout
	status := a.m.payoutStatus(a.t, id)
	if r := a.runs[id]; r.pending != nil && status == string(ledger.PayoutRequested) {
		r.pending(a.m, a.t, id)
	}
	return transferring(ctx, a, id, ledger.PayoutStatus(status), func(p *app.Payments) (
		ledger.PayoutStatus, error) {
		return p.AttemptPayout(ctx, item)
	})
}

// transferring is an attempt at a refund or payout with its points, which returns the state it was
// entered in when it is stopped.
func transferring[S ~string](ctx context.Context, a advancing, id platform.PublicID, entered S,
	attempt func(*app.Payments) (S, error)) (S, error) {
	if err := a.at(ctx, id, "entering "+string(entered)); err != nil {
		return entered, err
	}
	got, err := attempt(a.m.through(provider{a.harness}))
	if err == nil {
		if err := a.at(ctx, id, "recorded "+string(got)); err != nil {
			return entered, err
		}
	}
	return got, err
}

// provider is the market's fake with the points around its calls.
type provider struct{ *harness }

func (p provider) Name() string { return p.m.fake.Name() }

func (p provider) around(ctx context.Context, id platform.PublicID, op fakepay.Op,
	call func() (payments.Report, error)) (payments.Report, error) {
	if err := p.at(ctx, id, "calling "+string(op)); err != nil {
		return payments.Report{}, err
	}
	report, err := call()
	if stopped := p.at(ctx, id, "answered "+string(op)); stopped != nil {
		return payments.Report{}, stopped
	}
	return report, err
}

func (p provider) Authorize(ctx context.Context, key string, id platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	return p.around(ctx, id, fakepay.Authorize, func() (payments.Report, error) {
		p.keying(id, fakepay.Authorize, key)
		return p.m.fake.Authorize(ctx, key, id, amount)
	})
}

func (p provider) Capture(ctx context.Context, key string, id platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	return p.around(ctx, id, fakepay.Capture, func() (payments.Report, error) {
		p.keying(id, fakepay.Capture, key)
		return p.m.fake.Capture(ctx, key, id, amount)
	})
}

func (p provider) Void(ctx context.Context, key string,
	id platform.PublicID) (payments.Report, error) {
	return p.around(ctx, id, fakepay.Void, func() (payments.Report, error) {
		p.keying(id, fakepay.Void, key)
		return p.m.fake.Void(ctx, key, id)
	})
}

// Refund's points are the refund's, which the key names.
func (p provider) Refund(ctx context.Context, key string, id platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	refund, err := platform.ParsePublicID(strings.TrimPrefix(key, "refund:"))
	if err != nil {
		return payments.Report{}, err
	}
	return p.around(ctx, refund, fakepay.Refund, func() (payments.Report, error) {
		return p.m.fake.Refund(ctx, key, id, amount)
	})
}

// Payout's points are the payout's, which the key names; the fake's script is told no payment.
func (p provider) Payout(ctx context.Context, key string, to payments.Payee,
	amount orders.Money) (payments.Report, error) {
	payout, err := platform.ParsePublicID(strings.TrimPrefix(key, "payout:"))
	if err != nil {
		return payments.Report{}, err
	}
	return p.around(ctx, payout, fakepay.Payout, func() (payments.Report, error) {
		p.calls.Lock() // one at a time, so that the script knows whose call it meets
		defer p.calls.Unlock()
		p.calling = payout
		return p.m.fake.Payout(ctx, key, to, amount)
	})
}

func (p provider) Retrieve(ctx context.Context,
	id platform.PublicID) (payments.Report, error) {
	return p.around(ctx, id, fakepay.Retrieve, func() (payments.Report, error) {
		return p.m.fake.Retrieve(ctx, id)
	})
}

// fault is what the fake makes of the next call of a method for a payment.
func (h *harness) fault(op fakepay.Op, id platform.PublicID) fakepay.Fault {
	if op == fakepay.Payout {
		id = h.calling
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	r := h.runs[id]
	left := r.faults[op]
	if len(left) == 0 {
		return fakepay.OK
	}
	r.faults[op] = left[1:]
	return left[0]
}

// stopsOf picks where to stop the workers of the runs of a scenario: nowhere, at each point of its
// path alone, and at a few random series of them.
func stopsOf(s *scenario, random *rand.Rand) [][]string {
	all := [][]string{nil}
	for _, point := range s.path {
		all = append(all, []string{point})
	}
	for range 3 {
		chosen := random.Perm(len(s.path))[:2+random.IntN(2)]
		slices.Sort(chosen)
		var series []string
		for _, i := range chosen {
			series = append(series, s.path[i])
		}
		all = append(all, series)
	}
	return all
}

// restart starts one worker after another, stopping each at the next point of every run that has
// one left, and then has the last one end every workflow (id is its id, end waits for it and
// want is what it must end with).
func restart(t *testing.T, m *market, h *harness, runs []*run, id func(*run) string,
	end func(*Worker, *run) (string, error), want func(*run) string) (last *Worker) {
	t.Helper()
	m.fake.Script(h.fault)
	name := func(r *run) string { return fmt.Sprintf("%s, stopped at %q", r.name, r.stops) }

	for worker := 1; ; worker++ {
		var stopping []*run
		for _, r := range runs {
			r.reached, r.waiting = make(chan struct{}), false
			if len(r.stops) > 0 {
				stopping = append(stopping, r)
			}
		}
		// An attempt held at its stop outlasts patience: only Close ends it.
		w := m.start(t, advancing{harness: h}, func(c *Config) { c.AttemptTimeout = 2 * patience })
		if len(stopping) == 0 {
			for _, r := range runs {
				got, err := end(w, r)
				if err != nil || got != want(r) {
					t.Errorf("%s: the workflow ended %q, %v", r.name, got, err)
					t.FailNow() // the others would each be waited for in vain
				}
			}
			return w
		}
		timeout, cancel := context.WithTimeout(ctx, patience)
		for _, r := range stopping {
			select {
			case <-r.reached:
			case <-timeout.Done():
				t.Fatalf("worker %d never reached %s", worker, name(r))
			}
		}
		cancel()
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		for _, r := range stopping {
			// interrupted, not cancelled and not failed: the next worker's to take up
			if got := m.workflowStatus(t, id(r)); got != "PENDING" {
				t.Fatalf("%s: the workflow of a stopped worker is %s", name(r), got)
			}
			r.stops = r.stops[1:]
		}
	}
}

// Whatever step boundary or point inside a step a worker is stopped at, the next one takes the
// payment to the state an uninterrupted one would: the same events, the same effects on the order,
// its stock and coupon, and at most one capture; a worker stopped after the provider authorized or
// captured makes the call again, under the same key. All orders share the workers, so their
// workflows are also concurrent and interrupted at points no case names.
func TestAPaymentSurvivesAWorkerStoppedAnywhere(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	h := &harness{m: m, t: t, runs: map[platform.PublicID]*run{}}
	random := rand.New(rand.NewPCG(1, 2))
	var runs []*run
	for i := range scenarios {
		for _, stops := range stopsOf(&scenarios[i], random) {
			runs = append(runs, &run{scenario: &scenarios[i], stops: stops, stopped: stops,
				faults: map[fakepay.Op][]fakepay.Fault{}})
		}
	}
	for i, id := range m.orders(t, len(runs)) {
		r := runs[i]
		r.id = id
		for op, faults := range r.scenario.faults {
			r.faults[op] = slices.Clone(faults)
		}
		if r.before != nil {
			r.before(m, t, id)
		}
		h.runs[id] = r
	}
	restart(t, m, h, runs, func(r *run) string { return payments.WorkflowID(m.Tenant, r.id) },
		func(w *Worker, r *run) (string, error) {
			got, err := ended(w, payments.WorkflowID(m.Tenant, r.id))
			return string(got), err
		}, func(r *run) string { return string(r.last()) })

	for _, r := range runs {
		captured := strings.HasSuffix(r.history, " captured")
		want := state{history: r.history, order: "canceled", holds: "released",
			couponReturned: true, payment: string(r.last())}
		if captured {
			want.order, want.holds, want.couponReturned = "paid", "confirmed", false
			want.journals, want.booked = 1, due
		} else if r.name == "voided as the hold ran out" {
			want.holds = m.state(t, r.id).holds // released, or expired by the hold's own clock
		}
		if got := m.state(t, r.id); got != want {
			t.Errorf("%s: %+v, want %+v", r.name, got, want)
		}
		if n := len(m.fake.Captures(r.id)); n > 1 || captured != (n == 1) {
			t.Errorf("%s: %d captures", r.name, n)
		}
		// A worker stopped once the provider authorized or captured makes the call again, under
		// the same key: nothing else tells what came of it. (A void that was not recorded may be
		// learnt from a retrieve.)
		for _, stop := range r.stopped {
			op := fakepay.Op(strings.TrimPrefix(stop, "answered "))
			keys := h.keyed[r.id][op]
			if op != fakepay.Authorize && op != fakepay.Capture {
				continue
			}
			for key, n := range keys {
				if n < 2 {
					t.Errorf("%s: %s asked %d times under %q", r.name, op, n, key)
				}
			}
		}
	}
}

var asked = points("entering requested", "calling refund", "answered refund")

var refundScenarios = []scenario{
	{name: "refunded", path: join(asked, points("recorded refunded")),
		history: "refunded"},
	{name: "refunded through unanswered calls", path: join(asked, points("recorded refunded")),
		faults: map[fakepay.Op][]fakepay.Fault{
			fakepay.Refund: {fakepay.Unreachable, fakepay.Lost}},
		history: "refunded"},
	{name: "refund declined", path: join(asked, points("recorded declined")),
		faults:  map[fakepay.Op][]fakepay.Fault{fakepay.Refund: {fakepay.Decline}},
		history: "refund_declined"},
	{name: "pending, then returned", path: join(asked, points("recorded refunded")),
		faults: map[fakepay.Op][]fakepay.Fault{fakepay.Refund: {fakepay.Pend}},
		pending: func(m *market, _ testing.TB, id platform.PublicID) {
			m.fake.ResolveRefunds(id, true)
		},
		history: "refunded"},
}

// Whatever step boundary a worker is stopped at, the next one ends the refund as an uninterrupted
// one would: the money returned at most once, one event, one journal.
func TestARefundSurvivesAWorkerStoppedAnywhere(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	h := &harness{m: m, t: t, runs: map[platform.PublicID]*run{}}
	random := rand.New(rand.NewPCG(3, 4))
	var runs []*run
	for i := range refundScenarios {
		for _, stops := range stopsOf(&refundScenarios[i], random) {
			runs = append(runs, &run{scenario: &refundScenarios[i], stops: stops,
				faults: map[fakepay.Op][]fakepay.Fault{}})
		}
	}
	refunds := map[*run]platform.PublicID{}
	for i, canceled := range m.canceled(t, len(runs)) {
		r := runs[i]
		r.id, refunds[r] = canceled.payment, canceled.refund
		for op, faults := range r.scenario.faults {
			r.faults[op] = slices.Clone(faults)
		}
		// the provider names the payment, the points of a run the refund
		h.runs[canceled.payment], h.runs[canceled.refund] = r, r
	}
	status := func(r *run) string {
		if r.history == "refunded" {
			return string(payments.RefundDone)
		}
		return string(payments.RefundDeclined)
	}
	id := func(r *run) string { return payments.RefundWorkflowID(m.Tenant, refunds[r]) }
	restart(t, m, h, runs, id, func(w *Worker, r *run) (string, error) {
		got, err := endedAs[payments.RefundStatus](w, id(r))
		return string(got), err
	}, status)

	for _, r := range runs {
		want := state{payment: "captured", order: "paid", holds: "released",
			history:  "created authorized capture_started captured refund_requested " + r.history,
			journals: 1, booked: due}
		returned := 0
		if r.history == "refunded" {
			want.journals, want.booked, returned = 2, 0, 1
		}
		if got := m.state(t, r.id); got != want {
			t.Errorf("%s: %+v, want %+v", r.name, got, want)
		}
		if got := m.refundStatus(t, refunds[r]); got != status(r) {
			t.Errorf("%s: the refund is %s", r.name, got)
		}
		if n := len(m.fake.Refunds(r.id)); n != returned {
			t.Errorf("%s: the money was returned %d times", r.name, n)
		}
	}
}

var paying = points("entering requested", "calling payout", "answered payout")

var payoutScenarios = []scenario{
	{name: "paid", path: join(paying, points("recorded paid")), history: "paid"},
	{name: "paid through unanswered calls", path: join(paying, points("recorded paid")),
		faults: map[fakepay.Op][]fakepay.Fault{
			fakepay.Payout: {fakepay.Unreachable, fakepay.Lost}},
		history: "paid"},
	{name: "payout refused", path: join(paying, points("recorded failed")),
		faults:  map[fakepay.Op][]fakepay.Fault{fakepay.Payout: {fakepay.Decline}},
		history: "failed"},
	{name: "pending, then sent", path: join(paying, points("recorded paid")),
		faults: map[fakepay.Op][]fakepay.Fault{fakepay.Payout: {fakepay.Pend}},
		pending: func(m *market, t testing.TB, id platform.PublicID) {
			m.fake.ResolvePayouts(m.payee(t, id), true)
		},
		history: "paid"},
}

// Whatever step boundary a worker is stopped at, the next one ends the payout as an uninterrupted
// one would: the money sent at most once, one journal when it was and none when it was not, and the
// seller owed exactly what was not sent. A run repeated meanwhile opens nothing.
func TestAPayoutSurvivesAWorkerStoppedAnywhere(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	h := &harness{m: m, t: t, runs: map[platform.PublicID]*run{}}
	random := rand.New(rand.NewPCG(5, 6))
	var runs []*run
	for i := range payoutScenarios {
		for _, stops := range stopsOf(&payoutScenarios[i], random) {
			runs = append(runs, &run{scenario: &payoutScenarios[i], stops: stops,
				faults: map[fakepay.Op][]fakepay.Fault{}})
		}
	}
	const amount = 900
	sellers := m.owed(t, len(runs), amount)
	got := get(m.pay.PayOut(ctx, m.Tenant, 3, patience, unexpected(t)))(t)
	if got.Opened != len(runs) {
		t.Fatalf("the run opened %+v, want %d", got, len(runs))
	}
	seller := map[*run]int64{}
	for i, r := range runs {
		seller[r] = sellers[i]
		r.id = m.payoutOf(t, sellers[i])
		for op, faults := range r.scenario.faults {
			r.faults[op] = slices.Clone(faults)
		}
		h.runs[r.id] = r
	}
	id := func(r *run) string { return ledger.PayoutWorkflowID(m.Tenant, r.id) }
	last := restart(t, m, h, runs, id, func(w *Worker, r *run) (string, error) {
		got, err := endedAs[ledger.PayoutStatus](w, id(r))
		return string(got), err
	}, func(r *run) string { return r.history })
	// the harness knows these payouts only: no worker of it takes up what the next run opens
	if err := last.Close(); err != nil {
		t.Fatal(err)
	}

	again := get(m.pay.PayOut(ctx, m.Tenant, 100, patience, unexpected(t)))(t)
	failed := 0
	for _, r := range runs {
		sent := m.fake.Payouts(payments.Payee{Tenant: m.Tenant, Seller: seller[r]})
		var journals int
		var available int64
		if err := m.super.QueryRow(`SELECT
				(SELECT count(*) FROM ledger.journals
					WHERE tenant_id = $1 AND reference = 'payout:' || $3),
				(SELECT sum(CASE credit WHEN 'seller_available' THEN amount_minor
						ELSE -amount_minor END)
					FROM ledger.postings WHERE tenant_id = $1 AND seller_id = $2)`, m.Tenant,
			seller[r], r.id.String()).Scan(&journals, &available); err != nil {
			t.Fatal(err)
		}
		want, owed := 1, int64(0)
		if r.history == "failed" {
			want, owed = 0, amount
			failed++
		}
		if got := m.payoutStatus(t, r.id); got != r.history || len(sent) != want ||
			journals != want || available != owed {
			t.Errorf("%s: %s, sent %v, %d journals, %d owed", r.name, got, sent, journals,
				available)
		}
	}
	if again.Opened != failed {
		t.Errorf("the run after opened %d payouts, want one per failed one: %d", again.Opened,
			failed)
	}
}
