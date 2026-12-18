package app_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/fakepay"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// The control plane lists a marketplace for the payout runs exactly when its run has something to
// do: money to release past its return window and held by no return or refund, or a seller owed
// something with no payout under way. Once its run is done, it is not listed; a marketplace with
// nothing to pay never is.
func TestThePayoutRunsVisitOnlyTheMarketplacesWithWork(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	idle := tillIn(t, shopIn(t, a.d, nil))
	if _, ps := idle.paid(t, "", map[int]int64{0: 1}); idle.ship(t, ps[0]) != nil {
		t.Fatal("not shipped")
	}
	listed := func() bool {
		t.Helper()
		all := get(app.PayableMarketplaces(ctx, a.control))(t)
		if len(all) > 0 && !slices.Equal(all, []platform.TenantID{a.Tenant}) {
			t.Fatalf("listed %v", all)
		}
		return len(all) == 1
	}
	step := func(what string, want app.Run) {
		t.Helper()
		if got := listed(); got != (want != app.Run{}) {
			t.Fatalf("%s: listed %v, and the run does %+v", what, got, want)
		}
		if got := a.payOut(t, 10); got != want {
			t.Fatalf("%s: the run does %+v, want %+v", what, got, want)
		}
		if listed() {
			t.Fatalf("%s: listed after its run", what)
		}
	}
	step("nothing sold", app.Run{})
	var sales []sale
	var parts []part
	for range 3 {
		s, ps := a.paid(t, "", map[int]int64{0: 1})
		if err := a.ship(t, ps[0]); err != nil {
			t.Fatal(err)
		}
		sales, parts = append(sales, s), append(parts, ps[0])
	}
	step("within the return windows", app.Run{})
	back := get(a.sendBack(t, sales[0], parts[0], units{0: 1}))(t)
	a.closes(t, parts[0])
	step("past its window, with a return open", app.Run{})
	get(a.takeBack(t, parts[0], back.ID))(t)
	step("with a refund under way", app.Run{})
	a.refusing(fakepay.Refund)
	a.settle(t)
	step("with a refund declined", app.Run{})
	a.closes(t, parts[1])
	step("past its window", app.Run{Released: 1, Opened: 1})
	a.closes(t, parts[2])
	// owed, with a payout under way: not listed after its run
	step("past its window, with a payout under way", app.Run{Released: 1})
	a.fake.Script(nil)
	a.send(t)
	step("owed after the payout", app.Run{Opened: 1})
	a.refusing(fakepay.Payout)
	a.send(t)
	step("with the payout refused", app.Run{Opened: 1})
	a.fake.Script(nil)
	a.send(t)
	step("paid", app.Run{})
	if got := a.balance(t, "seller_available", parts[1].seller); got != 0 {
		t.Errorf("%d still owed", got)
	}
	a.check(t)
	idle.check(t)
}

// Two payout runs at once, which meet on the same marketplaces, release each suborder once and pay
// a seller what it was released, once: where both would pay a seller, the second waits for the
// first, and then opens nothing; what one released as the other paid the seller is paid by a later
// run. A payout sent and not recorded (the worker stopped between the provider's answer and its
// record) is under way: no run pays its seller again until it is recorded, and then only what was
// released after it.
func TestTwoPayoutRunsAtOncePayEachSellerOnce(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	other := tillIn(t, shopIn(t, a.d, nil))
	tills := []*till{a.till, other}
	due := func(w *till) {
		t.Helper()
		_, ps := w.paid(t, "", map[int]int64{0: 1})
		if err := w.ship(t, ps[0]); err != nil {
			t.Fatal(err)
		}
		w.closes(t, ps[0])
	}
	for _, w := range tills {
		for range 3 {
			due(w)
		}
	}
	// Both runs are held in the first marketplace, each with a page of one suborder of the same
	// seller, whose row the seller's posting checks its key on.
	app.SetPayoutLockWait(a.pay, time.Hour)
	runs := make(chan app.Run, 2)
	run := func() error {
		got, err := a.pay.PayOutAll(ctx, a.control, 1, time.Minute, unexpected(t))
		runs <- got
		return err
	}
	a.held(t, `SELECT count(*) FROM (SELECT 1 FROM sellers.sellers WHERE tenant_id = $1
		FOR UPDATE) AS s`, []any{a.Tenant}, run, run)
	if released := (<-runs).Released + (<-runs).Released; released != 6 {
		t.Fatalf("the two runs released %d", released)
	}
	for range 3 { // the pages of a run of one seller: pay, and pay what came after
		for _, w := range tills {
			w.send(t)
		}
		if get(a.pay.PayOutAll(ctx, a.control, 10, time.Minute, unexpected(t)))(t) == (app.Run{}) {
			break
		}
	}
	for _, w := range tills {
		if got := w.balance(t, "seller_available", w.items[0].seller); got != 0 {
			t.Errorf("tenant %d: %d still owed", w.Tenant, got)
		}
		w.check(t)
	}

	// sent, and the record lost
	due(a.till)
	if got := get(a.pay.PayOutAll(ctx, a.control, 10, time.Minute,
		unexpected(t)))(t); got != (app.Run{Released: 1, Opened: 1}) {
		t.Fatalf("one more: %+v", got)
	}
	rows := a.payoutRows(t)
	lostOne := rows[len(rows)-1]
	cut, cancel := context.WithCancel(ctx)
	defer cancel()
	lost := a.through(misreporting{a.fake, func(*payments.Report) { cancel() }})
	if _, err := lost.AdvancePayout(cut, a.Tenant, lostOne.id); !errors.Is(err, app.ErrUnrecorded) {
		t.Fatalf("sent and not recorded: %v", err)
	}
	due(a.till)
	if got := get(a.pay.PayOutAll(ctx, a.control, 10, time.Minute,
		unexpected(t)))(t); got != (app.Run{Released: 1}) {
		t.Fatalf("with a payout sent and not recorded: %+v", got)
	}
	if got := get(a.pay.AdvancePayout(ctx, a.Tenant, lostOne.id))(t); got != ledger.PayoutPaid {
		t.Fatalf("recorded at last: %s", got)
	}
	owed := a.balance(t, "seller_available", lostOne.seller)
	if got := get(a.pay.PayOutAll(ctx, a.control, 10, time.Minute,
		unexpected(t)))(t); got != (app.Run{Opened: 1}) {
		t.Fatalf("after the record: %+v", got)
	}
	rows = a.payoutRows(t)
	if next := rows[len(rows)-1]; next.seller != lostOne.seller || next.amount != owed ||
		owed != lostOne.amount {
		t.Fatalf("after %+v, the next payout: %+v, of %d owed", lostOne, next, owed)
	}
	a.send(t)
	a.check(t)
}

// A page of a payout run keeps to its marketplace by its own predicates, not only by row-level
// security: as a role that security does not bind, it pays the sellers of another nothing, and
// they take no place in its pages.
func TestAPayoutRunKeepsToItsMarketplace(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	other := tillIn(t, shopIn(t, a.d, nil))
	theirs := other.seller(t, "theirs") // before the marketplace's own, by id
	other.owes(t, theirs, 100)
	mine := a.seller(t, "mine")
	a.owes(t, mine, 100)
	above := app.NewPayments(a.d.PlatformAboveSecurity(t), a.fake, nil, items)
	app.CapRuns(above, 2) // a page of the seller, and one that finds no more
	if got, err := above.PayOut(ctx, a.Tenant, 1, time.Minute,
		unexpected(t)); err != nil || got != (app.Run{Opened: 1}) {
		t.Fatalf("paid out %+v (%v)", got, err)
	}
	if mine, theirs := a.payoutRows(t), other.payoutRows(t); len(mine) != 1 || len(theirs) != 0 {
		t.Fatalf("payouts %+v of its own, %+v of another", mine, theirs)
	}
}

// A pass of the payout runs is of what was due when it began: what comes due as it goes, in a
// marketplace it lists on a later page, waits for the next.
func TestAPayoutPassIsOfWhatWasDueWhenItBegan(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	other := tillIn(t, shopIn(t, a.d, nil))
	// the first marketplace's run tells of a seller the database refuses to pay (a hand edit: its
	// next payout would be numbered past the largest number)
	refused := a.seller(t, "refused")
	a.superExec(t, `INSERT INTO ledger.payouts (tenant_id, seller_id, number, amount_minor, status)
		VALUES ($1, $2, $3, 1, 'failed')`, a.Tenant, refused, int64(1<<63-1))
	a.owes(t, refused, 100)
	// the second's has a seller to pay, and a shipment whose window ends as the first's run tells
	other.owes(t, other.seller(t, "owed"), 100)
	_, parts := other.paid(t, "", map[int]int64{0: 1})
	if err := other.ship(t, parts[0]); err != nil {
		t.Fatal(err)
	}
	var found []app.Finding
	run, err := a.pay.PayOutAll(ctx, a.control, 1, time.Minute, func(f app.Finding) {
		if found = append(found, f); len(found) == 1 {
			other.closes(t, parts[0])
		}
	})
	if err != nil || run != (app.Run{Opened: 1}) || len(found) != 1 || found[0].Seller != refused {
		t.Fatalf("a pass did %+v (%v), found %+v", run, err, found)
	}
	run, err = a.pay.PayOutAll(ctx, a.control, 1, time.Minute, func(app.Finding) {})
	if err != nil || run != (app.Run{Released: 1, Opened: 1}) { // its seller's
		t.Fatalf("the next pass did %+v (%v)", run, err)
	}
}

// A run pays a seller once at most, also when a page of it is taken apart for a row: a payout it
// opened that ends (here, refused) as the rest of the page is taken apart is not opened again.
func TestARunTakenApartPaysASellerOnce(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	paid := a.seller(t, "paid") // before the refused one, by id
	a.owes(t, paid, 100)
	refused := a.seller(t, "refused")
	a.superExec(t, `INSERT INTO ledger.payouts (tenant_id, seller_id, number, amount_minor, status)
		VALUES ($1, $2, $3, 1, 'failed')`, a.Tenant, refused, int64(1<<63-1))
	a.owes(t, refused, 100)
	a.refusing(fakepay.Payout)
	var found []app.Finding
	run, err := a.pay.PayOut(ctx, a.Tenant, 10, time.Minute, func(f app.Finding) {
		found = append(found, f)
		a.send(t) // the payout of the first half is refused, and the seller owed again
	})
	if err != nil || run != (app.Run{Opened: 1}) || len(found) != 1 || found[0].Seller != refused {
		t.Fatalf("a run did %+v (%v), found %+v", run, err, found)
	}
	if rows := a.payoutRows(t); len(rows) != 2 { // the refused seller's, and one of the other
		t.Fatalf("payouts %+v", rows)
	}
}

// A page with money to release and a seller the database refuses to pay is taken apart for the
// releases alone: the seller they owe, whom the page could not have read before them, is paid by
// the same run, and only the refused one is told.
func TestARunPaysWhomItsReleasesOweAlsoBesideARefusedSeller(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	_, ps := a.paid(t, "", map[int]int64{0: 1})
	if err := a.ship(t, ps[0]); err != nil {
		t.Fatal(err)
	}
	a.closes(t, ps[0])
	refused := a.seller(t, "refused") // after the sale's, by id
	a.superExec(t, `INSERT INTO ledger.payouts (tenant_id, seller_id, number, amount_minor, status)
		VALUES ($1, $2, $3, 1, 'failed')`, a.Tenant, refused, int64(1<<63-1))
	a.owes(t, refused, 100)
	var found []app.Finding
	run, err := a.pay.PayOut(ctx, a.Tenant, 10, time.Minute,
		func(f app.Finding) { found = append(found, f) })
	if err != nil || run != (app.Run{Released: 1, Opened: 1}) || len(found) != 1 ||
		found[0].Seller != refused {
		t.Fatalf("a run did %+v (%v), found %+v", run, err, found)
	}
	if rows := a.payoutRows(t); len(rows) != 2 || rows[1].seller != ps[0].seller {
		t.Fatalf("payouts %+v", rows)
	}
}

// A suborder whose money the database refuses to release (a hand edit: what is pending for its
// seller is more than a bigint) fails the page it is in: the run takes the page apart, releases the
// rest and pays the seller, and tells of that suborder alone, as something for a person; so does
// every run, until it is mended.
func TestAPayoutRunIsolatesARowTheDatabaseRefuses(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	var parts []part
	for range 3 {
		_, ps := a.paid(t, "", map[int]int64{0: 1})
		if err := a.ship(t, ps[0]); err != nil {
			t.Fatal(err)
		}
		parts = append(parts, ps[0])
	}
	a.closes(t, parts...)
	poisoned := parts[1]
	a.superExec(t, `WITH j AS (
			INSERT INTO ledger.journals (tenant_id, reference, kind)
			VALUES ($1, 'capture:poison', 'capture') RETURNING id
		)
		INSERT INTO ledger.postings (tenant_id, journal_id, debit, credit, seller_id, suborder_id,
			amount_minor)
		SELECT $1, j.id, 'clearing', 'seller_pending', s.seller_id, s.id, 9223372036854775807
		FROM j, orders.suborders s WHERE s.tenant_id = $1 AND s.public_id = $2`, a.Tenant,
		poisoned.name)
	for _, c := range []struct {
		page int
		want app.Run
	}{{10, app.Run{Released: 2, Opened: 1}}, {1, app.Run{}}, {10, app.Run{}}} {
		var found []app.Finding
		got, err := a.pay.PayOut(ctx, a.Tenant, c.page, time.Minute,
			func(f app.Finding) { found = append(found, f) })
		if err != nil || got != c.want || len(found) != 1 || found[0].Tenant != a.Tenant ||
			found[0].Suborder != poisoned.name || found[0].Seller != poisoned.seller ||
			platform.SQLState(found[0].Err) != "22003" || !found[0].NeedsPerson() {
			t.Fatalf("page %d: %+v (%v), want %+v; found %+v", c.page, got, err, c.want, found)
		}
	}
	if !a.released(t, parts[0]) || a.released(t, poisoned) || !a.released(t, parts[2]) {
		t.Fatal("released the wrong suborders")
	}
	a.superExec(t, `DELETE FROM ledger.postings WHERE tenant_id = $1 AND journal_id = (
		SELECT id FROM ledger.journals WHERE tenant_id = $1 AND reference = 'capture:poison')`,
		a.Tenant)
	a.superExec(t, `DELETE FROM ledger.journals WHERE tenant_id = $1
		AND reference = 'capture:poison'`, a.Tenant)
	if got := a.payOut(t, 10); got != (app.Run{Released: 1}) {
		t.Fatalf("once mended: %+v", got)
	}
	a.send(t)
	if got := a.payOut(t, 10); got != (app.Run{Opened: 1}) {
		t.Fatalf("the money of the mended one: %+v", got)
	}
	a.send(t)
	a.check(t)
}

// A suborder whose money waits too long for a lock another transaction holds (here its seller's
// row) is left to the next run, and told of as nothing a person has to look at; the rest of the
// page is done.
func TestAPayoutRunLeavesWhatWaitsTooLongToTheNext(t *testing.T) {
	t.Parallel()
	a := newAudited(t)
	_, parts := a.both(t)
	for _, p := range parts {
		if err := a.ship(t, p); err != nil {
			t.Fatal(err)
		}
	}
	a.closes(t, parts...)
	free, held := parts[0], parts[1]
	pay := a.through(a.fake)
	app.SetPayoutLockWait(pay, 20*time.Millisecond) // which the lock held must outlast
	tx, _ := testpg.BeginScoped(t, a.DB(), a.Tenant, nil)
	if _, err := tx.Exec(`SELECT 1 FROM sellers.sellers WHERE tenant_id = $1 AND id = $2
		FOR UPDATE`, a.Tenant, held.seller); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		page int
		want app.Run
	}{{10, app.Run{Released: 1, Opened: 1}}, {1, app.Run{}}} {
		var found []app.Finding
		got, err := pay.PayOut(ctx, a.Tenant, c.page, time.Minute,
			func(f app.Finding) { found = append(found, f) })
		if err != nil || got != c.want || len(found) != 1 || found[0].Suborder != held.name ||
			found[0].Seller != held.seller || !errors.Is(found[0].Err, app.ErrHeld) ||
			found[0].NeedsPerson() {
			t.Fatalf("page %d: %+v (%v), want %+v; found %+v", c.page, got, err, c.want, found)
		}
	}
	if !a.released(t, free) || a.released(t, held) {
		t.Fatal("released the wrong suborders")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := a.payOut(t, 10); got != (app.Run{Released: 1, Opened: 1}) {
		t.Fatalf("once let go: %+v", got)
	}
	a.send(t)
	a.check(t)
}
