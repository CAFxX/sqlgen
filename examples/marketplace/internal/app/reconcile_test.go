package app_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/fakepay"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// A pass of reconciliation is of every marketplace of its database: each test here has its own.

// audited is the till with the control plane's database, which reconciliation reads.
type audited struct {
	*till
	control *platform.DB
}

func newAudited(t *testing.T) *audited {
	t.Helper()
	d := testpg.Fresh(t)
	return &audited{tillIn(t, shopIn(t, d, nil)), d.Platform(t, platform.RoleOperator)}
}

// pass runs one pass over what has been past its window for grace, a few rows at a time.
func (a *audited) pass(t testing.TB, pay *app.Payments, grace time.Duration) (app.Tally,
	[]app.Finding) {
	t.Helper()
	var found []app.Finding
	tally, err := pay.Reconcile(ctx, a.control,
		app.Reconciliation{Grace: grace, Attempt: time.Minute, Page: 2},
		func(f app.Finding) { found = append(found, f) })
	if err != nil {
		t.Fatal(err)
	}
	return tally, found
}

// met makes every call of a method meet the fault.
func (w *till) met(of fakepay.Op, fault fakepay.Fault) {
	w.fake.Script(func(op fakepay.Op, _ platform.PublicID) fakepay.Fault {
		if op == of {
			return fault
		}
		return fakepay.OK
	})
}

// Wherever the work on a payment stopped (nothing says by whom: a workflow that gave up, one DBOS
// marked failed, one of an executor that is gone), a pass takes it to its end once its window is
// past, in every marketplace, and leaves alone the payments that are still within theirs.
func TestReconciliationEndsWhatNothingElseWill(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	other := tillIn(t, shopIn(t, a.d, nil))
	other.fake, other.pay = a.fake, a.pay
	sell := func(w *till) sale { return w.sell(t, "", map[int]int64{0: 1}) }
	unanswered := func(w *till, s sale, of fakepay.Op, fault fakepay.Fault) {
		w.met(of, fault)
		if _, err := w.pay.Advance(ctx, w.Tenant, s.Payment); !errors.Is(err, fakepay.ErrNoAnswer) {
			t.Fatalf("%v", err)
		}
		w.fake.Script(nil)
	}
	type stranded struct {
		w    *till
		s    sale
		want payments.Status
	}
	var all []stranded
	for _, w := range []*till{a.till, other} {
		never := sell(w)
		all = append(all, stranded{w, never, payments.Expired})

		lost := sell(w)
		unanswered(w, lost, fakepay.Authorize, fakepay.Lost)
		all = append(all, stranded{w, lost, payments.Captured})

		pending := sell(w)
		w.met(fakepay.Authorize, fakepay.Pend)
		w.advance(t, pending)
		w.fake.Script(nil)
		all = append(all, stranded{w, pending, payments.Expired})

		gone := sell(w)
		w.advance(t, gone)
		w.lapse(t, gone)
		all = append(all, stranded{w, gone, payments.Voided})

		capturing := sell(w)
		w.advance(t, capturing)
		w.advance(t, capturing)
		unanswered(w, capturing, fakepay.Capture, fakepay.Lost)
		all = append(all, stranded{w, capturing, payments.Captured})
	}
	within := sell(a.till)
	for _, x := range all {
		x.w.overdue(t, x.s)
	}
	if tally, found := a.pass(t, a.pay, time.Hour); tally != (app.Tally{}) || len(found) > 0 {
		t.Fatalf("within the grace: %+v %v", tally, found)
	}

	tally, found := a.pass(t, a.pay, 0)
	if want := (app.Tally{Ended: len(all)}); tally != want || len(found) > 0 {
		t.Fatalf("%+v, want %+v; %v", tally, want, found)
	}
	for i, x := range all {
		if in, _ := x.w.intent(t, x.s.Payment); in.Status != x.want {
			t.Errorf("payment %d is %s, want %s", i, in.Status, x.want)
		}
		n := len(a.fake.Captures(x.s.Payment))
		if n > 1 || (x.want == payments.Captured) != (n == 1) {
			t.Errorf("payment %d: %d captures", i, n)
		}
	}
	if in, _ := a.intent(t, within.Payment); in.Status != payments.RequiresAuthorization {
		t.Errorf("the payment within its window is %s", in.Status)
	}
	a.check(t)
	other.check(t)
	if tally, found := a.pass(t, a.pay, 0); tally != (app.Tally{}) || len(found) > 0 {
		t.Fatalf("again: %+v %v", tally, found)
	}
}

// claiming is a provider that says the same of every payment, whatever it is asked.
type claiming struct {
	payments.Provider // its name
	report            payments.Report
}

func (c claiming) Retrieve(context.Context, platform.PublicID) (payments.Report, error) {
	return c.report, nil
}

func (c claiming) Void(context.Context, string, platform.PublicID) (payments.Report, error) {
	return c.report, nil
}

// Where the provider's word says that money may have been taken, or makes no sense, nothing is
// concluded, however often a pass comes by: the payment, its order, stock and coupon stay as they
// are, and the finding says that a person has to look. An unanswered call is no such thing, and the
// next pass tries again, unless it was to capture: then the money may have been taken.
func TestReconciliationLeavesToAPersonWhatMayHaveTakenMoney(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	never := a.sell(t, "TENOFF", map[int]int64{0: 2})
	held := a.sell(t, "TENOFF", map[int]int64{0: 2})
	a.advance(t, held)
	for _, s := range []sale{never, held} {
		a.overdue(t, s)
		a.lapse(t, s)
	}
	taken := a.through(claiming{a.fake, payments.Report{State: payments.StateCaptured,
		ID: "taken", Amount: never.shown}})
	before := a.books(t)
	for range 2 {
		tally, found := a.pass(t, taken, 0)
		if want := (app.Tally{Open: 2}); tally != want || len(found) != 2 {
			t.Fatalf("%+v %v", tally, found)
		}
		for i, s := range []sale{never, held} {
			f := found[i]
			if f.Tenant != a.Tenant || f.Payment != s.Payment || f.Event != "" ||
				!f.NeedsPerson() || !errors.Is(f.Err, app.ErrUnconfirmed) {
				t.Fatalf("found %+v", f)
			}
		}
		if found[0].Status != payments.RequiresAuthorization ||
			found[1].Status != payments.Authorized {
			t.Fatalf("found %v", found)
		}
		if after := a.books(t); fmt.Sprintf("%+v", after) != fmt.Sprintf("%+v", before) {
			t.Fatalf("a pass changed something:\n%+v\n%+v", before, after)
		}
	}

	a.met(fakepay.Void, fakepay.Unreachable)
	tally, found := a.pass(t, a.pay, 0)
	if tally != (app.Tally{Open: 2}) || len(found) != 2 {
		t.Fatalf("%+v %v", tally, found)
	}
	for _, f := range found {
		if f.NeedsPerson() || !errors.Is(f.Err, fakepay.ErrNoAnswer) {
			t.Fatalf("found %+v", f)
		}
	}
	a.fake.Script(nil)
	if tally, found := a.pass(t, a.pay, 0); tally != (app.Tally{Ended: 2}) || len(found) > 0 {
		t.Fatalf("%+v %v", tally, found)
	}

	taking := a.sell(t, "", map[int]int64{0: 1})
	a.advance(t, taking)
	a.advance(t, taking)
	a.overdue(t, taking)
	a.met(fakepay.Capture, fakepay.Lost)
	tally, found = a.pass(t, a.pay, 0)
	if tally != (app.Tally{Open: 1}) || len(found) != 1 || found[0].Status != payments.Capturing ||
		!found[0].NeedsPerson() || !errors.Is(found[0].Err, fakepay.ErrNoAnswer) {
		t.Fatalf("a capture that was not answered: %+v %+v", tally, found)
	}
	a.fake.Script(nil)
	if tally, found := a.pass(t, a.pay, 0); tally != (app.Tally{Ended: 1}) || len(found) > 0 {
		t.Fatalf("%+v %v", tally, found)
	}
	a.check(t)
}

// A notification the marketplace could not apply is surfaced on every pass, in whatever state its
// payment is, until a person marks it handled, except a capture told early that its payment then
// came to by itself.
func TestReconciliationSurfacesWhatNotificationsDoNotFit(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	expired, early, short := a.sell(t, "", map[int]int64{0: 1}),
		a.sell(t, "", map[int]int64{0: 1}), a.sell(t, "", map[int]int64{0: 1})
	a.overdue(t, expired)
	a.drive(t, expired)
	say := func(event, kind string, s sale, of platform.PublicID, minor int64) {
		a.notify(t, notification(t, secret, map[string]any{"id": event, "type": kind,
			"payment": of, "provider_payment": "fake_" + fmt.Sprint(len(a.fake.Mail())+1),
			"amount_minor": minor, "currency": s.shown.Currency()}))
	}
	// money taken for an order that was canceled
	say("late", "captured", expired, expired.Payment, expired.shown.Minor())
	// money for a payment nobody knows, and another amount than the buyer agreed to
	unknown := platform.PublicID{1}
	say("unknown", "captured", short, unknown, 700)
	say("less", "authorized", short, short.Payment, short.shown.Minor()-1)
	// told before its time, by the provider's own id of the payment
	a.advance(t, early)
	mail := a.fake.Mail()
	in, _ := a.intent(t, early.Payment)
	a.notify(t, notification(t, secret, map[string]any{"id": "early", "type": "captured",
		"payment": early.Payment, "provider_payment": in.ProviderPayment,
		"amount_minor": early.shown.Minor(), "currency": early.shown.Currency()}))
	for _, m := range mail { // applied and stale ones are nobody's business
		a.notify(t, m)
	}

	events := func(found []app.Finding) []string {
		var ids []string
		for _, f := range found {
			if f.Event == "" || !f.NeedsPerson() || f.Err == nil || f.Tenant != a.Tenant ||
				f.Provider != a.fake.Name() {
				t.Fatalf("found %+v", f)
			}
			ids = append(ids, f.Event)
		}
		slices.Sort(ids)
		return ids
	}
	tally, found := a.pass(t, a.pay, time.Hour)
	if got := events(found); tally != (app.Tally{Disputed: 4}) ||
		!slices.Equal(got, []string{"early", "late", "less", "unknown"}) {
		t.Fatalf("%+v %v", tally, got)
	}
	for _, f := range found {
		if f.Event == "late" && (f.Payment != expired.Payment ||
			!strings.Contains(f.Err.Error(), "captured while expired")) {
			t.Errorf("found %+v: %v", f, f.Err)
		}
	}

	a.drive(t, early)
	_, found = a.pass(t, a.pay, time.Hour)
	if got := events(found); !slices.Equal(got, []string{"late", "less", "unknown"}) {
		t.Fatalf("once captured: %v", got)
	}
	a.superExec(t, `UPDATE payments.inbox SET outcome = 'stale' WHERE provider_event_id = 'late'`)
	_, found = a.pass(t, a.pay, time.Hour)
	if got := events(found); !slices.Equal(got, []string{"less", "unknown"}) {
		t.Fatalf("once handled: %v", got)
	}
}

// Every state that something may follow is looked at, and no final one.
func TestReconciliationLooksAtEveryStateThatIsNotFinal(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	s := a.sell(t, "", map[int]int64{0: 1})
	a.overdue(t, s)
	for _, status := range []payments.Status{payments.RequiresAuthorization,
		payments.AuthorizationPending, payments.Authorized, payments.Capturing, payments.Captured,
		payments.Declined, payments.Expired, payments.Voided, payments.Failed} {
		a.superExec(t, `UPDATE payments.intents SET status = $1`, string(status))
		var listed *sqlgen.SliceFuture[payments.Unfinished]
		if err := a.control.Control(ctx, func(p *sqlgen.Pipeline) error {
			listed = payments.Across(p).Unfinished(0, nil, 10)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		rows := get(listed.Get())(t)
		if want := !status.Final(); want != (len(rows) == 1) {
			t.Errorf("%s: listed %d, want it listed: %v", status, len(rows), want)
		}
	}
}

// bounded is the fake provider whose calls must carry the pass's bound.
type bounded struct {
	payments.Provider
	t *testing.T
}

func (b bounded) Retrieve(c context.Context, id platform.PublicID) (payments.Report, error) {
	if deadline, ok := c.Deadline(); !ok || time.Until(deadline) > time.Minute {
		b.t.Errorf("a call without the attempt's deadline")
	}
	return b.Provider.Retrieve(c, id)
}

// A pass is of the control plane: on a database that row-level security hides the marketplaces
// from, it fails rather than find nothing. It ends with its context, and bounds each attempt.
func TestReconciliationFailsRatherThanFindNothing(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	s := a.sell(t, "", map[int]int64{0: 1})
	a.overdue(t, s)
	opts := app.Reconciliation{Attempt: time.Minute, Page: 2}
	none := func(app.Finding) { t.Error("a finding") }
	if _, err := a.pay.Reconcile(ctx, a.db, opts, none); err == nil ||
		!strings.Contains(err.Error(), "row-level security") {
		t.Fatalf("on the application's database: %v", err)
	}
	gone, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := a.pay.Reconcile(gone, a.control, opts, none); !errors.Is(err, context.Canceled) {
		t.Fatalf("with a context that is over: %v", err)
	}
	for _, bad := range []app.Reconciliation{{Page: 2}, {Attempt: 1}, {Attempt: 1, Page: 1001},
		{Attempt: 1, Page: 1, Grace: -1}} {
		if _, err := a.pay.Reconcile(ctx, a.control, bad, none); err == nil {
			t.Errorf("%+v was accepted", bad)
		}
	}
	// an attempt too short to even read the payment leaves it where the listing saw it
	var left []app.Finding
	hurried := app.Reconciliation{Attempt: time.Nanosecond, Page: 2}
	tally, err := a.pay.Reconcile(ctx, a.control, hurried,
		func(f app.Finding) { left = append(left, f) })
	if err != nil || tally != (app.Tally{Open: 1}) ||
		left[0].Status != payments.RequiresAuthorization || left[0].NeedsPerson() ||
		!errors.Is(left[0].Err, context.DeadlineExceeded) {
		t.Fatalf("%+v, %+v, %v", tally, left, err)
	}
	if tally, err := a.through(bounded{a.fake, t}).Reconcile(ctx, a.control, opts,
		none); err != nil || tally != (app.Tally{Ended: 1}) {
		t.Fatalf("%+v, %v", tally, err)
	}
}

// Whatever history a database's payments have had (the interleavings of
// TestPaymentsHoldUnderAnyInterleaving, with the workers then gone for good), one pass once the
// windows are over ends every payment, with the invariants intact.
func TestAnyHistoryIsEndedByAPass(t *testing.T) {
	t.Parallel()
	for seed := range uint64(4) {
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) {
			t.Parallel()
			a := newAudited(t)
			interleave(t, a.till, seed+100, &reached{what: map[string]int{}}, func(
				_ func(int)) {
				for _, s := range a.sales {
					a.overdue(t, s)
				}
				if _, found := a.pass(t, a.pay, 0); len(found) > 0 {
					t.Errorf("found %v", found)
				}
			})
		})
	}
}

// A pass reads what is left over, and a payout run what is to be released, through the indexes
// that hold only that, so that what they cost does not grow with what is done.
func TestReconciliationReadsOnlyWhatIsLeftOver(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	control, sent := a.d.PlatformRecording(t, platform.RoleOperator)
	if _, err := a.pay.Reconcile(ctx, control, app.Reconciliation{Attempt: time.Minute, Page: 2},
		func(app.Finding) {}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ful.Sweep(ctx, control, 2, time.Minute, ignore); err != nil {
		t.Fatal(err)
	}
	db, ran := a.d.PlatformRecording(t, platform.RoleApp)
	pay := app.NewPayments(db, a.fake, func(platform.TenantID) []byte { return []byte(secret) },
		items)
	get(pay.PayOut(ctx, a.Tenant, 2, time.Minute))(t)
	tx := get(a.super.Begin())(t)
	defer tx.Rollback()
	get(tx.Exec(`SET LOCAL enable_seqscan = off`))(t)
	explained := map[string]bool{}
	for _, s := range append(sent.Take(), ran.Take()...) {
		var index string
		switch {
		case strings.Contains(s.SQL, "SET released_at"):
			continue // by the keys of what the statement before it locked
		case strings.Contains(s.SQL, "ORDER BY h.return_by"): // before what its holds say
			index = "shipments_unreleased"
		case strings.Contains(s.SQL, "ORDER BY i.expires_at"):
			index = "intents_unfinished"
		case strings.Contains(s.SQL, "FROM payments.inbox n"):
			index = "inbox_disputed"
		case strings.Contains(s.SQL, "ORDER BY r.created_at"):
			index = "refunds_unfinished"
		case strings.Contains(s.SQL, "r.status = 'declined'"):
			index = "refunds_declined"
		case strings.Contains(s.SQL, "ORDER BY h.ship_by"):
			index = "shipments_overdue"
		case strings.Contains(s.SQL, "ORDER BY r.receive_by"):
			index = "returns_overdue"
		case strings.Contains(s.SQL, "ORDER BY p.created_at"):
			index = "payouts_unfinished"
		default:
			continue
		}
		rows := get(tx.Query("EXPLAIN "+s.SQL, s.Args...))(t)
		var plan []string
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				t.Fatal(err)
			}
			plan = append(plan, line)
		}
		if err := rows.Err(); err != nil || !strings.Contains(strings.Join(plan, "\n"), index) {
			t.Errorf("not read through %s (%v):\n%s", index, err, strings.Join(plan, "\n"))
		}
		explained[index] = true
	}
	if len(explained) != 8 {
		t.Fatalf("explained %v", explained)
	}
}

// A refund no workflow finishes is taken on once it is Grace old, however many pages there are of
// them; what the provider has not decided stays open, and a declined one is a person's until the
// operator closes it.
func TestReconciliationEndsRefundsAndSurfacesTheDeclined(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	var ids []platform.PublicID
	var sales []sale
	for range 3 {
		s, parts := a.both(t)
		ids = append(ids, a.canceled(t, parts[0]), a.canceled(t, parts[1]))
		sales = append(sales, s)
	}
	if tally, found := a.pass(t, a.pay, time.Hour); tally != (app.Tally{}) || found != nil {
		t.Fatalf("young refunds: %+v %+v", tally, found)
	}
	// the first is declined, and two more (more than a page), the second undecided, the rest
	// returned
	var calls int
	a.fake.Script(func(op fakepay.Op, _ platform.PublicID) fakepay.Fault {
		calls++
		switch calls {
		case 1, 3, 4:
			return fakepay.Decline
		case 2:
			return fakepay.Pend
		}
		return fakepay.OK
	})
	tally, found := a.pass(t, a.pay, 0)
	a.fake.Script(nil)
	if tally != (app.Tally{Ended: 5, Open: 1}) || len(found) != 1 || found[0].Refund != ids[1] ||
		found[0].RefundStatus != payments.RefundRequested || found[0].NeedsPerson() ||
		found[0].Payment != sales[0].Payment {
		t.Fatalf("%+v %+v", tally, found)
	}
	a.check(t)
	a.fake.ResolveRefunds(sales[0].Payment, true)
	for pass := range 2 { // declined until a person closes them
		tally, found = a.pass(t, a.pay, 0)
		want := app.Tally{Ended: 1 - pass, Declined: 3}
		if tally != want || len(found) != 3 || found[0].Refund != ids[0] ||
			found[1].Refund != ids[2] || found[2].Refund != ids[3] ||
			found[0].RefundStatus != payments.RefundDeclined || !found[0].NeedsPerson() ||
			found[0].Tenant != a.Tenant || found[0].Payment != sales[0].Payment {
			t.Fatalf("pass %d: %+v %+v", pass, tally, found)
		}
	}
	a.check(t)
	if _, err := a.d.Open(t, platform.RoleOperator, false).Exec(`UPDATE payments.refunds
		SET resolution = 'paid by hand' WHERE tenant_id = $1 AND status = 'declined'`,
		a.Tenant); err != nil {
		t.Fatal(err)
	}
	if tally, found = a.pass(t, a.pay, 0); tally != (app.Tally{}) || found != nil {
		t.Fatalf("closed: %+v %+v", tally, found)
	}
}

// Money the provider says it returned and that cannot be recorded is a person's to look at.
func TestARefundReturnedAndNotRecordedNeedsAPerson(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	_, parts := a.both(t)
	id := a.canceled(t, parts[0])
	// the application's database goes away while the provider is asked
	gone := a.d.Platform(t, platform.RoleApp)
	pay := app.NewPayments(gone, answering{a.fake,
		func(_ fakepay.Op, r payments.Report) payments.Report {
			if err := gone.SQL().Close(); err != nil {
				t.Error(err)
			}
			return r
		}}, func(platform.TenantID) []byte { return []byte(secret) }, items)
	tally, found := a.pass(t, pay, 0)
	if tally != (app.Tally{Open: 1}) || len(found) != 1 || found[0].Refund != id ||
		!errors.Is(found[0].Err, app.ErrUnrecorded) || !found[0].NeedsPerson() {
		t.Fatalf("%+v %+v", tally, found)
	}
	// asking again returns nothing twice: the next pass records it
	if tally, found := a.pass(t, a.pay, 0); tally != (app.Tally{Ended: 1}) || found != nil {
		t.Fatalf("%+v %+v", tally, found)
	}
	a.check(t)
}

// A provider that is away leaves refunds open, and a pass says so for each.
func TestReconciliationKeepsARefundTheProviderDoesNotAnswer(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	_, parts := a.both(t)
	id := a.canceled(t, parts[0])
	a.met(fakepay.Refund, fakepay.Unreachable)
	tally, found := a.pass(t, a.pay, 0)
	if tally != (app.Tally{Open: 1}) || len(found) != 1 || found[0].Refund != id ||
		!errors.Is(found[0].Err, fakepay.ErrNoAnswer) {
		t.Fatalf("%+v %+v", tally, found)
	}
	a.check(t)
}

// A refund that ends while a pass asks about it, and of which the provider then says otherwise
// (returned, of one recorded declined), is a person's to look at, not counted as ended and dropped.
func TestReconciliationSurfacesAnAnswerThatContradictsTheEnd(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	_, parts := a.both(t)
	id := a.canceled(t, parts[0])
	a.met(fakepay.Refund, fakepay.Decline)
	pay := a.through(answering{a.fake, func(_ fakepay.Op, r payments.Report) payments.Report {
		if got := get(a.pay.AdvanceRefund(ctx, a.Tenant, id))(t); got != payments.RefundDeclined {
			t.Errorf("the refund is %s", got)
		}
		r.State = payments.StateRefunded
		return r
	}})
	tally, found := a.pass(t, pay, 0)
	contradicted := slices.IndexFunc(found, func(f app.Finding) bool {
		return f.Refund == id && errors.Is(f.Err, app.ErrUnconfirmed) && f.NeedsPerson() &&
			f.RefundStatus == payments.RefundDeclined
	})
	if tally.Ended != 1 || contradicted < 0 {
		t.Fatalf("%+v %+v", tally, found)
	}
	a.check(t)
}
