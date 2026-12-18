package app_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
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

// patient is how a pass of these tests goes about it: an hour is long past any of their
// attempts, so that only what a test stalls (testpg.Stall) is handed back; two rows at a time.
func patient(grace time.Duration) app.Reconciliation {
	return app.Reconciliation{Grace: grace, Idle: time.Hour, Page: 2}
}

// pass runs one pass over what has been past its window for grace, and returns what it found. A
// pass waits for nothing (nor for a row another transaction holds): it fails in seconds if it does.
func (a *audited) pass(t testing.TB, grace time.Duration) (app.Tally, []app.Finding) {
	t.Helper()
	var found []app.Finding
	short, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	tally, err := a.pay.Reconcile(short, a.control, patient(grace),
		func(f app.Finding) { found = append(found, f) })
	if err != nil {
		t.Fatal(err)
	}
	return tally, found
}

// drain makes passes until one hands nothing back, as many as a marketplace with more than a page
// of a kind needs, and returns what they handed back, and found.
func (a *audited) drain(t testing.TB, grace time.Duration) (app.Tally, []app.Finding) {
	t.Helper()
	var (
		total app.Tally
		all   []app.Finding
	)
	for range 20 {
		tally, found := a.pass(t, grace)
		all = append(all, found...)
		if tally.HandedBack == 0 {
			total.Disputed, total.Declined = tally.Disputed, tally.Declined
			return total, all
		}
		total.HandedBack += tally.HandedBack
	}
	t.Fatal("20 passes did not hand everything back")
	return total, all
}

// stall makes the work on what of the till is not final look stopped a day ago: longer than a
// pass of these tests waits after the fourth hand-back since an item last moved.
func (w *till) stall(t testing.TB) {
	t.Helper()
	w.age(t, 24*time.Hour)
}

// age makes the work on what of the till is not final look stopped by longer ago.
func (w *till) age(t testing.TB, by time.Duration) {
	t.Helper()
	testpg.Stall(t, w.super, w.Tenant, by)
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

// handedBackID is the id of a workflow a pass handed something back to: the first one's, and
// the attempt it was idle since.
var handedBackID = regexp.MustCompile(`^((?:pay|refund|payout):[0-9]+:[0-9a-f-]+):r[0-9]+$`)

// workflowInput is the input of a workflow of a payment, refund or payout.
type workflowInput struct {
	Version int               `json:"v"`
	Tenant  platform.TenantID `json:"tenant"`
	Payment platform.PublicID `json:"payment"`
	Refund  platform.PublicID `json:"refund"`
	Payout  platform.PublicID `json:"payout"`
}

// handedBack is a workflow a pass handed some of the till's work back to, not yet run.
type handedBack struct {
	ID, Name string
	Told     workflowInput
}

// handedBack reads the workflows passes handed the till's work back to that no worker ran, by id.
func (w *till) handedBack(t testing.TB) []handedBack {
	t.Helper()
	rows := get(w.super.Query(`SELECT w.workflow_uuid, w.name, n.inputs
		FROM dbos.workflow_status w JOIN dbos.workflow_input n USING (workflow_uuid)
		WHERE w.queue_name = $2 AND w.status = 'ENQUEUED'
			AND w.workflow_uuid ~ ('^[a-z]+:' || $1::bigint || ':[^:]+:r')
		ORDER BY w.workflow_uuid`, w.Tenant, payments.QueueName))(t)
	defer rows.Close()
	var all []handedBack
	for rows.Next() {
		var (
			h     handedBack
			input []byte
			args  struct{ PositionalArgs []workflowInput }
		)
		if err := rows.Scan(&h.ID, &h.Name, &input); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(input, &args); err != nil || len(args.PositionalArgs) != 1 {
			t.Fatalf("workflow %s was told %s: %v", h.ID, input, err)
		}
		h.Told = args.PositionalArgs[0]
		all = append(all, h)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return all
}

// work is a worker that runs the workflows passes handed the till's work back to: from the ids
// each was told, as its first step does, it takes the payment, refund or payout to its end, and
// the workflow is done. It returns how many it ran.
func (w *till) work(t testing.TB) int {
	t.Helper()
	all := w.handedBack(t)
	for _, h := range all {
		final := false
		for range maxSteps {
			switch h.Name {
			case payments.WorkflowName:
				final = get(w.pay.Advance(ctx, w.Tenant, h.Told.Payment))(t).Status.Final()
			case payments.RefundWorkflowName:
				final = get(w.pay.AdvanceRefund(ctx, w.Tenant, h.Told.Refund))(t).Final()
			case ledger.PayoutWorkflowName:
				final = get(w.pay.AdvancePayout(ctx, w.Tenant, h.Told.Payout))(t).Final()
			default:
				t.Fatalf("workflow %s is named %s", h.ID, h.Name)
			}
			if final {
				break
			}
		}
		if !final {
			t.Fatalf("the work of %s did not end", h.ID)
		}
		w.superExec(t, `UPDATE dbos.workflow_status SET status = 'SUCCESS'
			WHERE workflow_uuid = $1`, h.ID)
	}
	return len(all)
}

// handedBackTo checks that a finding is of work handed back, and returns the workflow's id.
func handedBackTo(t testing.TB, f app.Finding) string {
	t.Helper()
	if !errors.Is(f.Err, app.ErrHandedBack) {
		t.Fatalf("found %+v", f)
	}
	_, id, _ := strings.Cut(f.Err.Error(), " to workflow ")
	return id
}

// Wherever the work on a payment stopped (nothing says by whom: a workflow that gave up, one DBOS
// marked failed, one of an executor that is gone, or none), a pass hands it back to a new
// workflow once its window is past and no attempt has answered about it for Idle, in every
// marketplace, and leaves alone the payments that are still within theirs, or worked on. The new
// workflow, told what the checkout's was, takes each to its end.
func TestReconciliationHandsBackWhatNothingElseWill(t *testing.T) {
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
	if tally, found := a.pass(t, 0); tally != (app.Tally{}) || len(found) > 0 {
		t.Fatalf("attempted lately: %+v %v", tally, found)
	}
	a.stall(t)
	other.stall(t)
	if tally, found := a.pass(t, time.Hour); tally != (app.Tally{}) || len(found) > 0 {
		t.Fatalf("within the grace: %+v %v", tally, found)
	}

	tally, found := a.drain(t, 0)
	if want := (app.Tally{HandedBack: len(all)}); tally != want || len(found) != len(all) {
		t.Fatalf("%+v, want %+v; %v", tally, want, found)
	}
	for _, x := range all {
		i := slices.IndexFunc(found, func(f app.Finding) bool { return f.Payment == x.s.Payment })
		if i < 0 {
			t.Fatalf("payment %v was not handed back: %v", x.s.Payment, found)
		}
		f, in := found[i], get(x.w.pay.Begin(ctx, x.w.Tenant, x.s.Payment))(t)
		id := handedBackTo(t, f)
		first := payments.WorkflowID(x.w.Tenant, x.s.Payment)
		if f.Tenant != x.w.Tenant || f.Status != in.Status || f.Event != "" ||
			f.NeedsPerson() != (in.Status == payments.Capturing) || !strings.HasPrefix(id, first) {
			t.Errorf("found %+v of a payment that is %s", f, in.Status)
		}
	}
	if tally, found := a.pass(t, 0); tally != (app.Tally{}) || len(found) > 0 {
		t.Fatalf("again: %+v %v", tally, found)
	}

	for _, w := range []*till{a.till, other} {
		for _, h := range w.handedBack(t) {
			want := workflowInput{Version: 1, Tenant: w.Tenant, Payment: h.Told.Payment}
			if h.Name != payments.WorkflowName || h.Told != want ||
				handedBackID.FindStringSubmatch(h.ID)[1] !=
					payments.WorkflowID(w.Tenant, h.Told.Payment) {
				t.Errorf("handed back %+v", h)
			}
		}
		if n := w.work(t); n != len(all)/2 {
			t.Fatalf("%d workflows ran, want %d", n, len(all)/2)
		}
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
	a.stall(t)
	if tally, found := a.pass(t, 0); tally != (app.Tally{}) || len(found) > 0 {
		t.Fatalf("once ended: %+v %v", tally, found)
	}
}

// What a pass hands back it hands back once, however many passes meet it at once and whatever
// became of the workflow before (none, failed, or left running by an executor that is gone):
// payments, refunds and payouts alike. One that stops again is handed back again, once, and a
// person is told.
func TestAHandBackIsOncePerStop(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	var firsts []string
	for i := range 3 {
		s := a.sell(t, "", map[int]int64{0: 1})
		a.overdue(t, s)
		firsts = append(firsts, payments.WorkflowID(a.Tenant, s.Payment))
		_, parts := a.both(t)
		firsts = append(firsts, payments.RefundWorkflowID(a.Tenant, a.canceled(t, parts[i%2])))
		a.owes(t, a.seller(t, fmt.Sprint("stopped-", i)), 100)
	}
	a.payOut(t, 100)
	for _, p := range a.books(t).Payouts {
		firsts = append(firsts, ledger.PayoutWorkflowID(a.Tenant, p.ID))
	}
	// the first ones: none, failed, and left to an executor that is gone
	for i, id := range firsts {
		switch i % 3 {
		case 0:
			a.superExec(t, `DELETE FROM dbos.workflow_status WHERE workflow_uuid = $1`, id)
		case 1:
			a.superExec(t, `UPDATE dbos.workflow_status SET status = 'ERROR'
				WHERE workflow_uuid = $1`, id)
		case 2:
			a.superExec(t, `UPDATE dbos.workflow_status SET status = 'PENDING',
				executor_id = 'gone' WHERE workflow_uuid = $1`, id)
		}
	}
	a.stall(t)
	const passes = 4
	tallies := make([]app.Tally, passes)
	for i, err := range testpg.Together(passes, func(i int) error {
		var err error
		tallies[i], err = a.pay.Reconcile(ctx, a.control,
			app.Reconciliation{Idle: time.Hour, Page: 3}, func(app.Finding) {})
		return err
	}) {
		if err != nil {
			t.Fatalf("pass %d: %v", i, err)
		}
	}
	handed := 0
	for _, tally := range tallies {
		handed += tally.HandedBack
	}
	once := func(round int) {
		t.Helper()
		got := a.handedBack(t)
		per := map[string]int{}
		for _, h := range got {
			per[handedBackID.FindStringSubmatch(h.ID)[1]]++
		}
		for _, id := range firsts {
			if per[id] != round {
				t.Errorf("%s was handed back %d times, want %d", id, per[id], round)
			}
		}
		if len(got) != round*len(firsts) {
			t.Fatalf("%d hand-backs, want %d", len(got), round*len(firsts))
		}
	}
	once(1)
	if handed != len(firsts) {
		t.Fatalf("the passes counted %d, want %d", handed, len(firsts))
	}
	if tally, found := a.pass(t, 0); tally != (app.Tally{}) || len(found) > 0 {
		t.Fatalf("again: %+v %v", tally, found)
	}
	a.stall(t) // the new workflows stopped too
	tally, found := a.drain(t, 0)
	if tally != (app.Tally{HandedBack: len(firsts)}) {
		t.Fatalf("after the next stop: %+v", tally)
	}
	for _, f := range found {
		if !errors.Is(f.Err, app.ErrHandedBack) || f.HandBacks != 2 || !f.NeedsPerson() {
			t.Errorf("found %+v", f)
		}
	}
	once(2)
	if tally, found := a.pass(t, 0); tally != (app.Tally{}) || len(found) > 0 {
		t.Fatalf("again: %+v %v", tally, found)
	}
	if n := a.work(t); n != 2*len(firsts) {
		t.Fatalf("%d workflows ran", n)
	}
}

// However long a provider is away (a pass every Idle, each attempt unanswered), each hand-back of
// what its workflows cannot get an answer about waits twice as long as the one before: an item has
// a hand-back for each doubling of the outage, and a person is told from the second. After the
// eighth it is given up, and a person told again every 2^8 Idle. An answer once it is back ends
// each.
func TestAHandBackWaitsLongerEachTime(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	s := a.sell(t, "", map[int]int64{0: 1})
	a.overdue(t, s)
	_, parts := a.both(t)
	refund := a.canceled(t, parts[0])
	a.owes(t, a.seller(t, "away"), 100)
	a.payOut(t, 100)
	a.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault { return fakepay.Unreachable })
	const kinds, hours = 3, 31
	tried := map[string]bool{}
	var rounds []int // hours at which a pass handed each back
	for hour := 1; hour <= hours; hour++ {
		a.age(t, time.Hour) // Idle
		tally, found := a.pass(t, 0)
		switch tally {
		case app.Tally{}:
			continue
		case app.Tally{HandedBack: kinds}:
		default:
			t.Fatalf("hour %d: %+v", hour, tally)
		}
		rounds = append(rounds, hour)
		for _, f := range found {
			if f.HandBacks != len(rounds) || f.NeedsPerson() != (len(rounds) > 1) {
				t.Errorf("hour %d: %+v", hour, f)
			}
		}
		for _, h := range a.handedBack(t) { // its new workflow tries, and gets no answer
			if tried[h.ID] {
				continue
			}
			tried[h.ID] = true
			var err error
			switch h.Name {
			case payments.WorkflowName:
				_, err = a.pay.Advance(ctx, a.Tenant, h.Told.Payment)
			case payments.RefundWorkflowName:
				_, err = a.pay.AdvanceRefund(ctx, a.Tenant, h.Told.Refund)
			case ledger.PayoutWorkflowName:
				_, err = a.pay.AdvancePayout(ctx, a.Tenant, h.Told.Payout)
			}
			if !errors.Is(err, fakepay.ErrNoAnswer) {
				t.Fatalf("%s: %v", h.ID, err)
			}
		}
	}
	if want := []int{1, 3, 7, 15, 31}; !slices.Equal(rounds, want) {
		t.Fatalf("handed back at hours %v, want %v", rounds, want)
	}
	// longer still: the n-th waits 2^(n-1) Idle, and none comes after the eighth
	for n := 6; n <= 10; n++ {
		wait := time.Duration(1<<min(n-1, 8)) * time.Hour
		a.age(t, wait-time.Hour)
		if tally, found := a.pass(t, 0); tally != (app.Tally{}) {
			t.Fatalf("an hour before hand-back %d: %+v %+v", n, tally, found)
		}
		a.age(t, time.Hour)
		tally, found := a.pass(t, 0)
		want, err := app.Tally{HandedBack: kinds}, app.ErrHandedBack
		if n > 8 {
			want, err = app.Tally{GivenUp: kinds}, app.ErrGivenUp
		} else {
			rounds = append(rounds, n)
		}
		if tally != want || found[0].HandBacks != min(n, 8) || !errors.Is(found[0].Err, err) ||
			!found[0].NeedsPerson() {
			t.Fatalf("hand-back %d: %+v %+v", n, tally, found)
		}
	}
	// the provider is back: what stops now in the marketplace is handed back, the rest not yet
	a.fake.Script(nil)
	late := a.sell(t, "", map[int]int64{0: 1})
	a.overdue(t, late)
	_, parts = a.both(t)
	lateRefund := a.canceled(t, parts[0])
	a.owes(t, a.seller(t, "back"), 100)
	a.payOut(t, 100)
	a.age(t, 17*time.Hour) // more than 2^4 Idle: the eighth waits 2^8, every one of it
	_, found := a.pass(t, 0)
	if len(found) != kinds || found[0].Payment != late.Payment || found[1].Refund != lateRefund ||
		found[2].Payout == (platform.PublicID{}) || found[0].HandBacks+found[1].HandBacks+
		found[2].HandBacks != kinds {
		t.Fatalf("with new ones: %+v", found)
	}
	if got := len(a.handedBack(t)); got != kinds*(len(rounds)+1) {
		t.Fatalf("%d hand-backs", got)
	}
	if n := a.work(t); n != kinds*(len(rounds)+1) {
		t.Fatalf("%d workflows ran", n)
	}
	if in, _ := a.intent(t, s.Payment); !in.Status.Final() {
		t.Errorf("the payment is %s", in.Status)
	}
	if got := a.refund(t, refund); got != payments.RefundDone {
		t.Errorf("the refund is %s", got)
	}
	for _, p := range a.payoutRows(t) {
		if p.status != ledger.PayoutPaid {
			t.Errorf("a payout is %s", p.status)
		}
	}
}

// A payment that moves starts its hand-backs over; an answer that moves nothing only puts the next
// one off by Idle times the doubling so far.
func TestAMoveResetsTheHandBacks(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	s := a.sell(t, "", map[int]int64{0: 1})
	a.overdue(t, s)
	a.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault { return fakepay.Pend })
	// the provider answers that it has not decided: the first time the payment moves
	answer := func(want payments.Status) {
		t.Helper()
		window := func(of string) {
			a.superExec(t, `UPDATE payments.intents SET expires_at = statement_timestamp() `+of+`
				WHERE tenant_id = $1 AND public_id = $2`, a.Tenant, s.Payment)
		}
		window("+ interval '1 hour'") // within its window, so that the payment is asked about
		if in := get(a.pay.Advance(ctx, a.Tenant, s.Payment))(t); in.Status != want {
			t.Fatalf("the payment is %s", in.Status)
		}
		window("")
	}
	// after aging by an hour (Idle) at a time, the hand-backs of each pass that made one
	after := func(hours int) []int {
		t.Helper()
		var got []int
		for range hours {
			a.age(t, time.Hour)
			_, found := a.pass(t, 0)
			for _, f := range found {
				got = append(got, f.HandBacks)
			}
		}
		return got
	}
	if got := after(3); !slices.Equal(got, []int{1, 2}) {
		t.Fatalf("before an answer: %v", got)
	}
	answer(payments.AuthorizationPending) // it moved
	if got := after(1); !slices.Equal(got, []int{1}) {
		t.Fatalf("once it moved: %v", got)
	}
	answer(payments.AuthorizationPending) // it did not move
	if got := after(2); !slices.Equal(got, []int{2}) {
		t.Fatalf("once answered: %v", got)
	}
}

// A refund or payout the provider answers about and has not decided on is not handed back
// sooner: the answer puts the next hand-back off, and the doubling goes on.
func TestAnAnswerKeepsTheHandBacks(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	_, parts := a.both(t)
	refund := a.canceled(t, parts[0])
	a.owes(t, a.seller(t, "undecided"), 100)
	a.payOut(t, 100)
	payout := a.payoutRows(t)[0].id
	a.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault { return fakepay.Pend })
	after := func(hours int) (got []int) {
		t.Helper()
		for range hours {
			a.age(t, time.Hour)
			_, found := a.pass(t, 0)
			for _, f := range found {
				got = append(got, f.HandBacks)
			}
		}
		return got
	}
	if got := after(3); !slices.Equal(got, []int{1, 1, 2, 2}) {
		t.Fatalf("before an answer: %v", got)
	}
	if got := a.refund(t, refund); got != payments.RefundRequested {
		t.Fatalf("the refund is %s", got)
	}
	if got := get(a.pay.AdvancePayout(ctx, a.Tenant, payout))(t); got != ledger.PayoutRequested {
		t.Fatalf("the payout is %s", got)
	}
	if got := after(4); !slices.Equal(got, []int{3, 3}) {
		t.Fatalf("once answered: %v", got)
	}
}

// A workflow that keeps recording the provider's answers (a payment, a refund and a payout the
// provider has not decided on, waiting for its notification) is left alone however long it takes.
func TestALiveWorkflowIsLeftAlone(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	s := a.sell(t, "", map[int]int64{0: 1})
	_, parts := a.both(t)
	refund := a.canceled(t, parts[0])
	a.owes(t, a.seller(t, "waiting"), 100)
	a.payOut(t, 100)
	payout := a.payoutRows(t)[0].id
	a.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault { return fakepay.Pend })
	if in := get(a.pay.Advance(ctx, a.Tenant, s.Payment))(t); in.Status !=
		payments.AuthorizationPending {
		t.Fatalf("the payment is %s", in.Status)
	}
	for round := range 3 {
		a.stall(t)
		a.superExec(t, `UPDATE payments.intents SET expires_at = statement_timestamp()
			+ interval '1 hour' WHERE tenant_id = $1 AND public_id = $2`, a.Tenant, s.Payment)
		if in := get(a.pay.Advance(ctx, a.Tenant, s.Payment))(t); in.Status !=
			payments.AuthorizationPending {
			t.Fatalf("the payment is %s", in.Status)
		}
		if got := a.refund(t, refund); got != payments.RefundRequested {
			t.Fatalf("the refund is %s", got)
		}
		got := get(a.pay.AdvancePayout(ctx, a.Tenant, payout))(t)
		if got != ledger.PayoutRequested {
			t.Fatalf("the payout is %s", got)
		}
		a.overdue(t, s) // its window is over, and it is still answered about
		if tally, found := a.pass(t, 0); tally != (app.Tally{}) || len(found) > 0 {
			t.Fatalf("round %d: %+v %v", round, tally, found)
		}
	}
}

// A row another transaction holds keeps no pass waiting: the pass hands back the rest, and the
// held one once it is let go.
func TestAHeldRowHoldsUpNoPass(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	var sales []sale
	for range 2 {
		_, parts := a.both(t)
		a.canceled(t, parts[0])
		sales = append(sales, a.sell(t, "", map[int]int64{0: 1}))
		a.overdue(t, sales[len(sales)-1])
	}
	a.stall(t)
	tx := get(a.super.Begin())(t)
	defer tx.Rollback()
	var refund platform.PublicID
	if err := tx.QueryRow(`SELECT public_id FROM payments.refunds WHERE tenant_id = $1
		ORDER BY id LIMIT 1 FOR UPDATE`, a.Tenant).Scan(&refund); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`SELECT 1 FROM payments.intents WHERE tenant_id = $1
		AND public_id = $2 FOR UPDATE`, a.Tenant, sales[0].Payment); err != nil {
		t.Fatal(err)
	}
	_, found := a.pass(t, 0)
	if len(found) != 2 || found[0].Payment != sales[1].Payment || found[1].Refund == refund ||
		found[1].Refund == (platform.PublicID{}) {
		t.Fatalf("with two rows held: %+v", found)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	_, found = a.pass(t, 0)
	if len(found) != 2 || found[0].Payment != sales[0].Payment || found[1].Refund != refund {
		t.Fatalf("once let go: %+v", found)
	}
}

// A hand-back reads and marks the rows of its own marketplace only, even where row-level security
// does not hold it to them (a superuser's connection): payments, refunds and payouts alike.
func TestAHandBackTouchesOnlyItsMarketplace(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	other := tillIn(t, shopIn(t, a.d, nil))
	other.fake, other.pay = a.fake, a.pay
	owner := map[platform.PublicID]platform.TenantID{}
	for _, w := range []*till{a.till, other} {
		s := w.sell(t, "", map[int]int64{0: 1})
		w.overdue(t, s)
		_, parts := w.both(t)
		owner[s.Payment], owner[w.canceled(t, parts[0])] = w.Tenant, w.Tenant
		w.owes(t, w.seller(t, "own"), 100)
		w.payOut(t, 100)
		owner[w.payoutRows(t)[0].id] = w.Tenant
		w.stall(t)
	}
	super := platform.New(a.d.OpenSuperuser(t))
	pay := app.NewPayments(super, a.fake, func(platform.TenantID) []byte { return []byte(secret) },
		items)
	for _, want := range []app.Tally{{HandedBack: 6}, {HandedBack: 6}} {
		var found []app.Finding
		tally, err := pay.Reconcile(ctx, a.control, app.Reconciliation{Idle: time.Hour, Page: 10},
			func(f app.Finding) { found = append(found, f) })
		if err != nil || tally != want {
			t.Fatalf("%+v, %v; want %+v", tally, err, want)
		}
		for _, f := range found {
			id := f.Payment
			if f.Refund != (platform.PublicID{}) {
				id = f.Refund
			} else if f.Payout != (platform.PublicID{}) {
				id = f.Payout
			}
			if owner[id] != f.Tenant {
				t.Errorf("tenant %d's pass found %+v", f.Tenant, f)
			}
		}
		a.stall(t)
		other.stall(t)
	}
}

// A pass that fails in a hand-back changes nothing of what it was to hand back: no workflow is
// enqueued without its row being marked, nor a row marked without its workflow, whatever fails
// first; the next pass hands it all back.
func TestAFailedHandBackChangesNothing(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	for range 3 {
		a.overdue(t, a.sell(t, "", map[int]int64{0: 1}))
	}
	a.stall(t)
	marked := func() (at string) {
		t.Helper()
		if err := a.super.QueryRow(`SELECT string_agg(attempted_at::text, ' ' ORDER BY id)
			FROM payments.intents WHERE tenant_id = $1`, a.Tenant).Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at
	}
	before := marked()
	// the enqueue fails after the rows were marked, in the statement (this database's grant)
	a.superExec(t, `REVOKE INSERT ON dbos.workflow_status FROM marketplace_app`)
	if _, err := a.pay.Reconcile(ctx, a.control, patient(0), func(f app.Finding) {
		t.Errorf("found %+v", f)
	}); err == nil || !strings.Contains(err.Error(), "permission denied") {
		t.Fatalf("the pass ended with %v", err)
	}
	a.superExec(t, `GRANT INSERT ON dbos.workflow_status TO marketplace_app`)
	if got := a.handedBack(t); marked() != before || len(got) > 0 {
		t.Fatalf("a failed pass marked %s (was %s) and enqueued %v", marked(), before, got)
	}
	if tally, _ := a.drain(t, 0); tally != (app.Tally{HandedBack: 3}) {
		t.Fatalf("the next pass: %+v", tally)
	}
	if got := a.handedBack(t); len(got) != 3 {
		t.Fatalf("handed back %v", got)
	}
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
	tally, found := a.pass(t, time.Hour)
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
	_, found = a.pass(t, time.Hour)
	if got := events(found); !slices.Equal(got, []string{"late", "less", "unknown"}) {
		t.Fatalf("once captured: %v", got)
	}
	a.superExec(t, `UPDATE payments.inbox SET outcome = 'stale' WHERE provider_event_id = 'late'`)
	_, found = a.pass(t, time.Hour)
	if got := events(found); !slices.Equal(got, []string{"less", "unknown"}) {
		t.Fatalf("once handled: %v", got)
	}
}

// Every state that something may follow is handed back, and no final one; the marketplaces are
// listed by the same predicate as the hand-back's.
func TestReconciliationLooksAtEveryStateThatIsNotFinal(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	s := a.sell(t, "", map[int]int64{0: 1})
	a.overdue(t, s)
	for _, status := range []payments.Status{payments.RequiresAuthorization,
		payments.AuthorizationPending, payments.Authorized, payments.Capturing, payments.Captured,
		payments.Declined, payments.Expired, payments.Voided, payments.Failed} {
		a.superExec(t, `UPDATE payments.intents SET status = $1, handbacks = 0`, string(status))
		a.stall(t)
		var listed *sqlgen.SliceFuture[payments.Stall]
		if err := a.control.Control(ctx, func(p *sqlgen.Pipeline) error {
			listed = payments.Across(p).StalledPayments(0, time.Hour, nil, 10)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		rows := get(listed.Get())(t)
		tally, _ := a.pass(t, 0)
		if want := !status.Final(); want != (len(rows) == 1) || want != (tally.HandedBack == 1) {
			t.Errorf("%s: listed %v and handed back %d, want it: %v", status, rows,
				tally.HandedBack, want)
		}
	}
}

// A pass is of the control plane: on a database that row-level security hides the marketplaces
// from, it fails rather than find nothing. It ends with its context.
func TestReconciliationFailsRatherThanFindNothing(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	s := a.sell(t, "", map[int]int64{0: 1})
	a.overdue(t, s)
	a.stall(t)
	none := func(app.Finding) { t.Error("a finding") }
	if _, err := a.pay.Reconcile(ctx, a.db, patient(0), none); err == nil ||
		!strings.Contains(err.Error(), "row-level security") {
		t.Fatalf("on the application's database: %v", err)
	}
	gone, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := a.pay.Reconcile(gone, a.control, patient(0), none); !errors.Is(err,
		context.Canceled) {
		t.Fatalf("with a context that is over: %v", err)
	}
	for _, bad := range []app.Reconciliation{{Page: 2}, {Idle: time.Microsecond - 1, Page: 2},
		{Idle: time.Hour}, {Idle: time.Hour, Page: 1001}, {Idle: time.Hour, Page: 1, Grace: -1}} {
		if _, err := a.pay.Reconcile(ctx, a.control, bad, none); err == nil {
			t.Errorf("%+v was accepted", bad)
		}
	}
	if got := a.handedBack(t); len(got) > 0 {
		t.Fatalf("handed back %v", got)
	}
}

// Whatever history a database's payments have had (the interleavings of
// TestPaymentsHoldUnderAnyInterleaving, with the workers then gone for good), one pass once the
// windows are over hands every payment that is not final back, and a worker ends them all, with
// the invariants intact.
func TestAnyHistoryIsEndedByAPassAndAWorker(t *testing.T) {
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
				a.stall(t)
				_, found := a.drain(t, 0)
				for _, f := range found {
					handedBackTo(t, f)
				}
				if n := a.work(t); n != len(found) {
					t.Errorf("%d workflows ran for %d hand-backs", n, len(found))
				}
				for _, s := range a.sales {
					if in, _ := a.intent(t, s.Payment); !in.Status.Final() {
						t.Errorf("payment %v is %s", s.Payment, in.Status)
					}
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
	_, parts := a.paid(t, "", map[int]int64{0: 1})
	a.due(t, parts[0])
	a.overdueReturn(t)
	control, sent := a.d.PlatformRecording(t, platform.RoleOperator)
	db, ran := a.d.PlatformRecording(t, platform.RoleApp)
	if _, err := a.pay.Reconcile(ctx, control, patient(0), func(app.Finding) {}); err != nil {
		t.Fatal(err)
	}
	if n, err := app.NewFulfillment(db).Sweep(ctx, control, 2, time.Minute, ignore); err != nil ||
		n != (app.Swept{Canceled: 1, Expired: 1}) {
		t.Fatalf("swept %+v (%v)", n, err)
	}
	pay := app.NewPayments(db, a.fake, func(platform.TenantID) []byte { return []byte(secret) },
		items)
	get(pay.PayOut(ctx, a.Tenant, 2, time.Minute, unexpected(t)))(t)
	tx := get(a.super.Begin())(t)
	defer tx.Rollback()
	get(tx.Exec(`SET LOCAL enable_seqscan = off`))(t)
	explained := map[string]bool{}
	for _, s := range append(sent.Take(), ran.Take()...) {
		var indexes []string
		switch {
		case strings.Contains(s.SQL, "SET released_at"):
			continue // by the keys of what the statement before it locked
		case strings.Contains(s.SQL, "ORDER BY h.return_by"): // before what its holds say
			indexes = []string{"shipments_unreleased"}
		case strings.Contains(s.SQL, "JOIN payments.intents i ON i.expires_at"):
			indexes = []string{"intents_unfinished"}
		case strings.Contains(s.SQL, "FROM payments.inbox n"):
			indexes = []string{"inbox_disputed"}
		case strings.Contains(s.SQL, "JOIN payments.refunds r ON r.attempted_at"):
			indexes = []string{"refunds_unfinished"}
		case strings.Contains(s.SQL, "r.status = 'declined'"):
			indexes = []string{"refunds_declined"}
		case strings.Contains(s.SQL, "SELECT h.tenant_id FROM fulfillment.shipments h"):
			// the marketplaces with anything overdue: of the returns, either index holds only
			// those requested
			indexes = []string{"shipments_overdue", "returns_overdue|returns_one_open"}
		case strings.Contains(s.SQL, "ORDER BY h.ship_by"):
			indexes = []string{"shipments_overdue"}
		case strings.Contains(s.SQL, "ORDER BY r.receive_by"):
			indexes = []string{"returns_overdue"}
		case strings.Contains(s.SQL, "JOIN ledger.payouts p ON p.attempted_at"):
			indexes = []string{"payouts_one_in_flight"}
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
		for _, index := range indexes {
			if err := rows.Err(); err != nil || !slices.ContainsFunc(strings.Split(index, "|"),
				func(i string) bool { return strings.Contains(strings.Join(plan, "\n"), i) }) {
				t.Errorf("not read through %s (%v):\n%s", index, err, strings.Join(plan, "\n"))
			}
			explained[strings.Split(index, "|")[0]] = true
		}
	}
	if len(explained) != 8 {
		t.Fatalf("explained %v", explained)
	}
}

// A refund no attempt has answered about for Idle is handed back, as a payment is, however many
// pages of marketplaces there are; a declined one is a person's until the operator closes it.
func TestReconciliationHandsBackRefundsAndSurfacesTheDeclined(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	var ids []platform.PublicID
	var sales []sale
	for range 2 {
		s, parts := a.both(t)
		ids = append(ids, a.canceled(t, parts[0]), a.canceled(t, parts[1]))
		sales = append(sales, s)
	}
	// more marketplaces than a page, each with a refund
	others := make([]*till, 2)
	for i := range others {
		others[i] = tillIn(t, shopIn(t, a.d, nil))
		_, parts := others[i].both(t)
		others[i].canceled(t, parts[0])
		others[i].stall(t)
	}
	if tally, found := a.pass(t, time.Hour); tally != (app.Tally{HandedBack: 2}) ||
		len(found) != 2 || found[0].Tenant == a.Tenant || found[1].Tenant == a.Tenant {
		t.Fatalf("young refunds: %+v %+v", tally, found)
	}
	a.met(fakepay.Refund, fakepay.Decline)
	for _, id := range ids[:2] {
		if got := a.refund(t, id); got != payments.RefundDeclined {
			t.Fatalf("the refund is %s", got)
		}
	}
	a.fake.Script(nil)
	a.stall(t)
	tally, found := a.pass(t, 0)
	if tally != (app.Tally{HandedBack: 2, Declined: 2}) || len(found) != 4 {
		t.Fatalf("%+v %+v", tally, found)
	}
	for i, f := range found {
		declined := i < 2
		if f.Tenant != a.Tenant || f.Payment != sales[i/2].Payment || f.Refund != ids[i] ||
			declined != (f.RefundStatus == payments.RefundDeclined) ||
			!declined && (f.RefundStatus != payments.RefundRequested || handedBackTo(t, f) == "") ||
			f.NeedsPerson() != declined {
			t.Errorf("found %d: %+v", i, f)
		}
	}
	if n := a.work(t); n != 2 {
		t.Fatalf("%d workflows ran", n)
	}
	a.check(t)
	if tally, _ = a.pass(t, 0); tally != (app.Tally{Declined: 2}) {
		t.Fatalf("declined until a person closes them: %+v", tally)
	}
	if _, err := a.d.Open(t, platform.RoleOperator, false).Exec(`UPDATE payments.refunds
		SET resolution = 'paid by hand' WHERE tenant_id = $1 AND status = 'declined'`,
		a.Tenant); err != nil {
		t.Fatal(err)
	}
	if tally, found = a.pass(t, 0); tally != (app.Tally{}) || found != nil {
		t.Fatalf("closed: %+v %+v", tally, found)
	}
}
