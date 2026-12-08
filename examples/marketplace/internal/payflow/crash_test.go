package payflow

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"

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
//	recorded S   the attempt committed state S, DBOS has not recorded the attempt
//
// A worker can be stopped at any of them, which is every step boundary: what is before an attempt
// and after the previous one's record is "entering".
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
	return ctx.Err()
}

// advancing is the Payments a worker drives: app.Payments through the harness.
type advancing struct {
	*harness
	Payments // not reconciled: the workers here have no control plane
}

func (a advancing) Notify(ctx context.Context, tenant platform.TenantID, body []byte,
	signature string) (payments.Delivery, error) {
	return a.m.pay.Notify(ctx, tenant, body, signature)
}

func (a advancing) Advance(ctx context.Context, tenant platform.TenantID,
	id platform.PublicID) (payments.Intent, error) {
	status := a.m.state(a.t, id).payment
	if r := a.runs[id]; r.pending != nil && status == string(payments.AuthorizationPending) {
		r.pending(a.m, a.t, id)
	}
	if err := a.at(ctx, id, "entering "+status); err != nil {
		return payments.Intent{}, err
	}
	in, err := a.m.through(provider{a.harness}).Advance(ctx, tenant, id)
	if err == nil {
		if err := a.at(ctx, id, "recorded "+string(in.Status)); err != nil {
			return payments.Intent{}, err
		}
	}
	return in, err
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
		return p.m.fake.Authorize(ctx, key, id, amount)
	})
}

func (p provider) Capture(ctx context.Context, key string, id platform.PublicID,
	amount orders.Money) (payments.Report, error) {
	return p.around(ctx, id, fakepay.Capture, func() (payments.Report, error) {
		return p.m.fake.Capture(ctx, key, id, amount)
	})
}

func (p provider) Void(ctx context.Context, key string,
	id platform.PublicID) (payments.Report, error) {
	return p.around(ctx, id, fakepay.Void, func() (payments.Report, error) {
		return p.m.fake.Void(ctx, key, id)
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

// Whatever step boundary a worker is stopped at, the next one takes the payment to the state an
// uninterrupted one would: the same events, the same effects on the order, its stock and coupon,
// and at most one capture. All orders share the workers, so their workflows are also concurrent
// and interrupted at points no case names.
func TestAPaymentSurvivesAWorkerStoppedAnywhere(t *testing.T) {
	t.Parallel()
	m := newMarket(t)
	h := &harness{m: m, t: t, runs: map[platform.PublicID]*run{}}
	random := rand.New(rand.NewPCG(1, 2))
	var runs []*run
	for i := range scenarios {
		for _, stops := range stopsOf(&scenarios[i], random) {
			runs = append(runs, &run{scenario: &scenarios[i], stops: stops,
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
		w := m.start(t, advancing{harness: h})
		if len(stopping) == 0 {
			for _, r := range runs {
				got, err := ended(w, payments.WorkflowID(m.Tenant, r.id))
				if err != nil || got != r.last() {
					t.Errorf("%s: the workflow ended %q, %v; %+v", r.name, got, err,
						m.state(t, r.id))
					t.FailNow() // the others would each be waited for in vain
				}
			}
			break
		}
		timeout, cancel := context.WithTimeout(ctx, patience)
		for _, r := range stopping {
			select {
			case <-r.reached:
			case <-timeout.Done():
				t.Fatalf("worker %d never reached %s; it is %+v", worker, name(r), m.state(t, r.id))
			}
		}
		cancel()
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		for _, r := range stopping {
			// interrupted, not cancelled and not failed: the next worker's to take up
			if got := m.workflowStatus(t, payments.WorkflowID(m.Tenant, r.id)); got != "PENDING" {
				t.Fatalf("%s: the workflow of a stopped worker is %s", name(r), got)
			}
			r.stops = r.stops[1:]
		}
	}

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
	}
}
