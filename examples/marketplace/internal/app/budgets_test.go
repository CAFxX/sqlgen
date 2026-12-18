package app_test

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/fulfillment"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/httpapi"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payflow"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/fakepay"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/search"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// The round-trip budgets: what each operation costs today, on the pools a deployment would open
// (testpg.PlatformCounting and testpg.PoolCounting). A count above its row is a regression; a
// count below it fails too, and the change that saves a round trip lowers the row.
//
// Deploying (bootstrap, migrate, seed) has no row: a test of bootstrap counts a deploy over a
// deployed database (TestDeployingAgainCostsAFewRoundTrips). No row holds what no operation
// determines:
//   - connecting, which depends on how many callers run at once;
//   - the first use of a statement (a describe or a prepare), once per process or per connection.
//     It never recurs, though: testpg fails a pool that sets a statement up again on a connection
//     that has set it up, so a cache that stopped hitting fails the test whatever the rows say;
//   - the driver's ping of a connection that was idle for over a minute
//     (pgxwire.DefaultPingAfterIdle), which depends on the time between two operations. A row
//     sleeps past the second after which pgx's own driver pings, to pin that pgxwire does not;
//   - DBOS's polling of its queues, which depends on how long it runs (a row holds one poll), and
//     what a worker's Start and Close cost: of DBOS's pool only the transactions that name a
//     workflow of the operation are counted.

// trips is what an operation costs in network round trips on the application's pool, on the
// control plane's and on DBOS's, and the pings of the application's pool that a row waits for.
type trips struct{ app, control, dbos, pings int64 }

// pgxPingAfter is how long a connection is idle before pgx's stdlib driver pings it on its next
// use; pgxwire checks it without a round trip instead.
const pgxPingAfter = time.Second

var budgets = map[string]trips{
	// the marketplace and its sellers
	"ProvisionMarketplace":                         {control: 1},
	"OnboardSeller":                                {app: 1},
	"OnboardSeller: slug taken":                    {app: 1},
	"PublishListing":                               {app: 1},
	"PublishListing: blocked":                      {app: 1},
	"PublishListings: 10":                          {app: 1},
	"PublishListings: refused":                     {app: 1},
	"ChangePrice":                                  {app: 1},
	"ChangePrice: unknown listing":                 {app: 1},
	"SuspendSeller":                                {app: 1},
	"SuspendSeller: unknown seller":                {app: 1},
	"Write: retried after a serialization failure": {app: 2},

	// pages, through the application and over HTTP
	"Search":                            {app: 1},
	"Search: a category, every filter":  {app: 1},
	"Search: the next page":             {app: 1},
	"Search: unknown category":          {app: 1},
	"ProductPage":                       {app: 1},
	"ProductPage: unknown":              {app: 1},
	"http: search":                      {app: 1},
	"http: product":                     {app: 1},
	"http: product not found":           {app: 1},
	"http: payment":                     {app: 1},
	"http: notification":                {app: 1},
	"http: refused before the database": {},

	// cart, checkout and the buyer's pages
	"PutInCart":                         {app: 1},
	"PutInCart: refused":                {app: 1},
	"RemoveFromCart":                    {app: 1},
	"Cart":                              {app: 1},
	"Cart: none":                        {app: 1},
	"Checkout":                          {app: 1},
	"Checkout: with a coupon":           {app: 1},
	"Checkout: repeated":                {app: 1},
	"Checkout: refused":                 {app: 1}, // inside its block, which is rolled back
	"Checkout: refused by a constraint": {app: 1}, // the failed transaction ends at its COMMIT
	"Order":                             {app: 1},
	"Order: unknown":                    {app: 1},
	"Payment":                           {app: 1},
	"Payment: unknown":                  {app: 1},

	// fulfillment and returns
	"Ship":                     {app: 1},
	"Ship: refused":            {app: 1},
	"Ship: unknown suborder":   {app: 1},
	"Deliver":                  {app: 1},
	"Deliver: refused":         {app: 1},
	"Cancel":                   {app: 1},
	"Cancel: refused":          {app: 1},
	"RequestReturn":            {app: 1},
	"RequestReturn: repeated":  {app: 1},
	"RequestReturn: refused":   {app: 1},
	"ReceiveReturn":            {app: 1},
	"ReceiveReturn: refused":   {app: 1},
	"PayOut: 10 more sellers":  {app: 1},
	"PayOut: 10 sellers, by 5": {app: 3},

	// a worker's steps: from the work item, the provider's call and one write that records the
	// answer; a second call and write when the database decides to void the payment
	"Attempt: authorize":               {app: 1},
	"Attempt: provider slower than 1s": {app: 1},
	"Attempt: confirm":                 {app: 1},
	"Attempt: capture":                 {app: 1},
	"Attempt: authorization declined":  {app: 1},
	"Attempt: capture declined":        {app: 2},
	"Attempt: expired":                 {app: 2},
	"Attempt: hold lapsed":             {app: 2},
	"Attempt: still pending":           {app: 1},
	"Attempt: no answer":               {},
	"Attempt: unconfirmed answer":      {app: 1},
	"Attempt: final":                   {},
	"Attempt: forged item":             {},
	"Begin: unknown payment":           {app: 1},
	"Begin":                            {app: 1},
	"Attempt: moved meanwhile":         {app: 2},
	"BeginRefund":                      {app: 1},
	"BeginRefund: ended":               {app: 1},
	"BeginRefund: unknown":             {app: 1},
	"AttemptRefund: refunded":          {app: 1},
	"AttemptRefund: declined":          {app: 1},
	"AttemptRefund: pending":           {app: 1},
	"AttemptRefund: no answer":         {},
	"AttemptRefund: ended meanwhile":   {app: 1},
	"AttemptRefund: forged item":       {},
	"BeginPayout":                      {app: 1},
	"BeginPayout: ended":               {app: 1},
	"BeginPayout: unknown":             {app: 1},
	"AttemptPayout: paid":              {app: 1},
	"AttemptPayout: declined":          {app: 1},
	"AttemptPayout: pending":           {app: 1},
	"AttemptPayout: no answer":         {},
	"AttemptPayout: ended meanwhile":   {app: 1},
	"AttemptPayout: forged item":       {},
	"Notify: applied":                  {app: 1},
	"Notify: captured":                 {app: 1},
	"Notify: declined":                 {app: 1},
	"Notify: duplicate":                {app: 1},
	"Notify: ignored":                  {app: 1},
	"Notify: rejected":                 {app: 1},
	"Notify: unknown payment":          {app: 1},

	// passes over every marketplace: a page of every list in one round trip of the control plane,
	// and a pass hands back what of a kind stopped in a marketplace in one of the marketplace's
	"Reconcile: nothing to do":                              {control: 1},
	"Reconcile: 10 payments attempted lately":               {control: 1},
	"Reconcile: 10 payments stopped again":                  {app: 1, control: 1},
	"Reconcile: 10 payments handed back lately":             {control: 1},
	"Reconcile: 10 payments never authorized":               {app: 1, control: 1},
	"Reconcile: 10 authorized payments":                     {app: 1, control: 1},
	"Reconcile: 10 refunds":                                 {app: 1, control: 1},
	"Reconcile: 10 payouts":                                 {app: 1, control: 1},
	"Reconcile: 10 authorized payments, handed back lately": {control: 1},
	"Reconcile: 10 refunds, handed back lately":             {control: 1},
	"Reconcile: 10 payouts, handed back lately":             {control: 1},
	"Reconcile: 10 declined refunds":                        {control: 1},
	"Sweep: nothing to do":                                  {control: 1},
	"Sweep: 10 shipments and 10 returns":                    {app: 1, control: 1},
	"Sweep: what was overdue has ended":                     {control: 1},
	"PayOutAll: 5 marketplaces":                             {control: 1},
	"PayOutAll: 5 marketplaces, 1 with work":                {app: 1, control: 1},

	// workflows, from what starts them. Of DBOS's: 5 to dequeue and 1 to load a batch, 8 a step
	// (of a payment, a run of attempts that ends final or waiting), and 4 to complete. A
	// notification's message to its workflow is sent in the notification's round trip, on the
	// application's pool
	"DBOS: one poll of an idle queue":         {dbos: 4},
	"workflow: checkout to captured":          {app: 5, dbos: 18},
	"workflow: nothing to pay, to captured":   {app: 5, dbos: 18},
	"workflow: checkout to waiting":           {app: 3, dbos: 27},
	"workflow: notified to captured":          {app: 4, dbos: 22},
	"workflow: notified again":                {app: 1},
	"workflow: notified without a workflow":   {app: 1},
	"workflow: canceled to refunded":          {app: 3, dbos: 18},
	"workflow: 10 payouts":                    {app: 21, dbos: 126},
	"workflow: no answer once, then captured": {app: 5, dbos: 48},
	"workflow: gives up after 2 attempts":     {app: 2, dbos: 70},
}

// measured are the rows of budgets a test held a count to.
var measured sync.Map

// hold fails the test unless the operation cost exactly its row.
func hold(t testing.TB, row string, got trips) {
	t.Helper()
	want, ok := budgets[row]
	if !ok {
		t.Errorf("no round-trip budget %q: it cost %+v", row, got)
		return
	}
	measured.Store(row, true)
	if got != want {
		t.Errorf("%s: %+v round trips, budget %+v (more is a regression; for less, lower the "+
			"budget)", row, got, want)
	}
}

// unmeasured fails a run of every test that held nothing to some row: such a row is a claim that
// nothing checks.
func unmeasured(code int) int {
	if code != 0 || os.Getenv(testpg.EnvDSN) == "" {
		return code
	}
	for _, filter := range []string{"test.run", "test.skip", "test.list"} {
		if flag.Lookup(filter).Value.String() != "" {
			return code
		}
	}
	for row := range budgets {
		if _, ok := measured.Load(row); !ok {
			fmt.Fprintf(os.Stderr, "round-trip budget %q was not measured\n", row)
			code = 1
		}
	}
	return code
}

// meter is a till on counted pools: the application's, and the control plane's beside it.
type meter struct {
	*till
	control    *platform.DB
	app, plane *testpg.Turns
}

func newMeter(t *testing.T, d *testpg.DB) meter {
	t.Helper()
	db, turns := d.PlatformCounting(t, platform.RoleApp)
	m := meter{app: turns}
	m.control, m.plane = d.PlatformCounting(t, platform.RoleOperator)
	m.till = tillIn(t, shopIn(t, d, db))
	return m
}

// cost holds what op costs to the row.
func (m meter) cost(t testing.TB, row string, op func()) {
	t.Helper()
	app, control := m.app.Count(), m.plane.Count()
	op()
	hold(t, row, trips{app: m.app.Count() - app, control: m.plane.Count() - control})
}

// fails is cost of an operation that must fail with target.
func (m meter) fails(t testing.TB, row string, target error, op func() error) {
	t.Helper()
	m.cost(t, row, func() {
		t.Helper()
		if err := op(); !errors.Is(err, target) {
			t.Errorf("%s: %v, want %v", row, err, target)
		}
	})
}

// succeeds is cost of an operation that must not fail.
func (m meter) succeeds(t testing.TB, row string, op func() error) {
	t.Helper()
	m.fails(t, row, nil, op)
}

// refusedBy is cost of an operation of fulfillment that must be refused for want.
func (m meter) refusedBy(t testing.TB, row, want string, op func() error) {
	t.Helper()
	m.cost(t, row, func() {
		t.Helper()
		if got := refusal(t, op()); got != want {
			t.Errorf("%s: refused %q, want %q", row, got, want)
		}
	})
}

// refusesToWrite is cost of a write that a row count it asserts refuses.
func (m meter) refusesToWrite(t testing.TB, row string, op func() error) {
	t.Helper()
	m.cost(t, row, func() {
		t.Helper()
		var assertion *sqlgen.AssertionError
		if err := op(); !errors.As(err, &assertion) {
			t.Errorf("%s: %v, want a failed assertion", row, err)
		}
	})
}

// idled is cost of an operation that leaves the application's connection idle for over a second,
// which pgx's own driver would answer by pinging it as the next transaction takes it: the pings of
// that pool are counted, and the connection is used just before, so that it was not idle at the
// start.
func (m meter) idled(t testing.TB, row string, op func() error) {
	t.Helper()
	if err := m.db.SQL().PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	app, pings := m.app.Count(), m.app.Pings()
	if err := op(); err != nil {
		t.Errorf("%s: %v", row, err)
	}
	hold(t, row, trips{app: m.app.Count() - app, pings: m.app.Pings() - pings})
}

// serializationFailure is what a write is retried for: the error the server answers a conflict
// with.
type serializationFailure struct{}

func (serializationFailure) Error() string    { return "forced serialization failure" }
func (serializationFailure) SQLState() string { return "40001" }

// unknown names nothing.
var unknown = platform.PublicID{1}

// provisioned names the marketplaces these budgets provision (one a run of the test: -count).
var provisioned atomic.Int64

func TestBudgetsOfTheMarketplaceAndItsSellers(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	db, turns := d.PlatformCounting(t, platform.RoleApp)
	control, plane := d.PlatformCounting(t, platform.RoleOperator)
	m := meter{app: turns, plane: plane}
	a := app.New(db)
	tn := d.SeedOne(t)

	m.succeeds(t, "ProvisionMarketplace", func() error {
		_, err := app.New(control).ProvisionMarketplace(ctx, app.Marketplace{
			Slug: fmt.Sprint("budget-", provisioned.Add(1)), Name: "Budget", Currency: "EUR",
			CommissionBPS: 100})
		return err
	})

	var seller app.OnboardedSeller
	m.cost(t, "OnboardSeller", func() { seller = newSeller(t, a, tn.ID, "budget") })
	m.cost(t, "OnboardSeller: slug taken", func() {
		_, err := a.OnboardSeller(ctx, tn.ID, app.SellerApplication{Slug: "shop-budget",
			LegalName: "Again Ltd", ExternalRef: "ref-again", Location: app.Location{
				Country: "NL", City: "Utrecht", PostalCode: "1", AddressLine: "y"}})
		if platform.Constraint(err) == "" {
			t.Errorf("a slug taken: %v", err)
		}
	})

	var drafts []int64
	for i := range 11 {
		id, _ := listing(t, d, db, tn.ID, seller.SellerID, tn.SKUs[i], 500)
		drafts = append(drafts, id)
	}
	publish := func(row string, published bool) {
		t.Helper()
		m.succeeds(t, row, func() error {
			r, err := a.PublishListing(ctx, tn.ID, drafts[0], nil)
			if r.Published != published {
				t.Errorf("%s: %+v", row, r)
			}
			return err
		})
	}
	publish("PublishListing", true)
	publish("PublishListing: blocked", false)
	m.succeeds(t, "PublishListings: 10", func() error {
		return a.PublishListings(ctx, tn.ID, drafts[1:], nil)
	})
	m.refusesToWrite(t, "PublishListings: refused", func() error {
		return a.PublishListings(ctx, tn.ID, drafts[1:], nil)
	})

	m.succeeds(t, "ChangePrice", func() error {
		return a.ChangePrice(ctx, tn.ID, drafts[0], 600, nil)
	})
	m.refusesToWrite(t, "ChangePrice: unknown listing", func() error {
		return a.ChangePrice(ctx, tn.ID, 1<<40, 600, nil)
	})
	m.succeeds(t, "SuspendSeller", func() error {
		_, err := a.SuspendSeller(ctx, tn.ID, seller.SellerID, "chargebacks", nil)
		return err
	})
	m.refusesToWrite(t, "SuspendSeller: unknown seller", func() error {
		_, err := a.SuspendSeller(ctx, tn.ID, 1<<40, "chargebacks", nil)
		return err
	})

	// The first attempt of a write fails as a conflict does (a deadlock, 40P01, is retried the same
	// way), and the write runs again as a whole.
	attempts := 0
	m.succeeds(t, "Write: retried after a serialization failure", func() error {
		return db.Write(ctx, tn.ID, func(p *sqlgen.Pipeline) error {
			attempts++
			sellers.In(p, tn.ID).Activate(sqlgen.Val(int64(1 << 40))) // no such seller
			if attempts == 1 {
				p.Abort(serializationFailure{})
			}
			return nil
		})
	})
	if attempts != 2 {
		t.Errorf("a retried write ran %d times, want 2", attempts)
	}
}

func TestBudgetsOfPages(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	db, turns := d.PlatformCounting(t, platform.RoleApp)
	m := meter{app: turns, plane: new(testpg.Turns)}
	a := app.New(db)
	tn := d.Seeded(t)[0]
	electronics := d.PublicID(t, "catalog.categories", tn.Categories["electronics"])
	product := onSale(t, d, tn)[0]

	found := func(row string, p search.Params) (page app.SearchPage) {
		t.Helper()
		r := get(search.NewRequest(p))(t)
		m.succeeds(t, row, func() (err error) {
			page, err = a.Search(ctx, tn.ID, r)
			return err
		})
		if len(page.Results.Hits) == 0 {
			t.Errorf("%s: no hits", row)
		}
		return page
	}
	first := found("Search", search.Params{Limit: 1})
	system := get(catalog.HasOption("os", "ios", "android"))(t)
	every := search.Params{Category: &electronics, Limit: 7, Sort: search.PriceLowToHigh,
		MinPrice: ptr[int64](1_000), MaxPrice: ptr[int64](100_000_000),
		Attributes: []catalog.AttributeFilter{system}}
	found("Search: a category, every filter", every)
	found("Search: the next page", search.Params{Limit: 1, Cursor: first.Results.Next})
	nowhere := get(search.NewRequest(search.Params{Category: &unknown, Limit: 1}))(t)
	m.fails(t, "Search: unknown category", app.ErrNotFound, func() error {
		_, err := a.Search(ctx, tn.ID, nowhere)
		return err
	})
	m.succeeds(t, "ProductPage", func() error {
		_, err := a.ProductPage(ctx, tn.ID, product)
		return err
	})
	m.fails(t, "ProductPage: unknown", app.ErrNotFound, func() error {
		_, err := a.ProductPage(ctx, tn.ID, unknown)
		return err
	})

	handler := httpapi.New(httpapi.Config{App: a, Timeout: time.Minute,
		Tenant: httpapi.Hosts(map[string]platform.TenantID{"shop.test": tn.ID})})
	for _, r := range []struct {
		row, url string
		status   int
	}{
		{"http: search", "http://shop.test/v1/search?limit=1", 200},
		{"http: product", "http://shop.test/v1/products/" + product.String(), 200},
		{"http: product not found", "http://shop.test/v1/products/" + unknown.String(), 404},
		{"http: refused before the database", "http://shop.test/v1/search?limit=-1", 400},
		{"http: refused before the database", "http://nowhere.test/v1/search", 404},
	} {
		m.cost(t, r.row, func() { serves(t, handler, http.MethodGet, r.url, "", nil, r.status) })
	}
}

// serves has the handler answer one request, as a buyer (0: signed out).
func serves(t testing.TB, h http.Handler, method, url, body string, header map[string]string,
	status int) {
	t.Helper()
	r := httptest.NewRequest(method, url, strings.NewReader(body))
	for k, v := range header {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != status {
		t.Errorf("%s %s: %d %s, want %d", method, url, w.Code, w.Body, status)
	}
}

func TestBudgetsOfCartsAndCheckout(t *testing.T) {
	t.Parallel()
	m := newMeter(t, testpg.Get(t))
	buyer, other := m.Party(t, "budget"), m.Party(t, "another")
	tea := m.items[0]
	m.succeeds(t, "PutInCart", func() error {
		_, err := m.a.PutInCart(ctx, m.Tenant, buyer, tea.listing, 2)
		return err
	})
	m.put(t, buyer, m.items[1], 1)
	m.succeeds(t, "RemoveFromCart", func() error {
		_, err := m.a.RemoveFromCart(ctx, m.Tenant, buyer, m.items[1].listing)
		return err
	})
	m.succeeds(t, "Cart", func() error {
		_, err := m.a.Cart(ctx, m.Tenant, buyer, nil)
		return err
	})
	m.fails(t, "Cart: none", app.ErrNotFound, func() error {
		_, err := m.a.Cart(ctx, m.Tenant, other, nil)
		return err
	})

	var placed app.Placed
	checkout := func(row string, s sale) {
		t.Helper()
		m.succeeds(t, row, func() (err error) {
			placed, err = m.a.Checkout(ctx, m.Tenant, s.buyer, s.request)
			return err
		})
	}
	couponed := m.shopper(t, "TENOFF", map[int]int64{0: 2})
	checkout("Checkout: with a coupon", couponed)
	checkout("Checkout: repeated", couponed)
	if !placed.Replayed {
		t.Errorf("a repeated checkout answered %+v", placed)
	}
	plain := m.shopper(t, "", map[int]int64{0: 1})
	checkout("Checkout", plain)
	// the refusals of a checkout and of the cart are TestEveryRefusalIsTypedAndLeavesNothing's

	var order platform.PublicID
	if err := m.super.QueryRow(`SELECT o.public_id FROM orders.orders o
		JOIN payments.intents i ON i.tenant_id = o.tenant_id AND i.order_id = o.id
		WHERE i.public_id = $1`, placed.Payment).Scan(&order); err != nil {
		t.Fatal(err)
	}
	m.succeeds(t, "Order", func() error {
		_, err := m.a.Order(ctx, m.Tenant, plain.buyer, order)
		return err
	})
	m.fails(t, "Order: unknown", app.ErrNotFound, func() error {
		_, err := m.a.Order(ctx, m.Tenant, other, order)
		return err
	})
	m.succeeds(t, "Payment", func() error {
		_, err := m.a.Payment(ctx, m.Tenant, plain.buyer, placed.Payment)
		return err
	})
	m.fails(t, "Payment: unknown", app.ErrNotFound, func() error {
		_, err := m.a.Payment(ctx, m.Tenant, other, placed.Payment)
		return err
	})

	handler := httpapi.New(httpapi.Config{App: m.a, Timeout: time.Minute, Notifications: m.pay,
		Tenant: httpapi.Hosts(map[string]platform.TenantID{"shop.test": m.Tenant}),
		Buyer: func(r *http.Request) (int64, bool) {
			id, err := strconv.ParseInt(r.Header.Get("Test-Buyer"), 10, 64)
			return id, err == nil
		}})
	status := "http://shop.test/v1/payments/" + placed.Payment.String()
	signedIn := map[string]string{"Test-Buyer": strconv.FormatInt(plain.buyer, 10)}
	m.cost(t, "http: payment", func() {
		serves(t, handler, http.MethodGet, status, "", signedIn, 200)
	})
	m.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault { return fakepay.Pend })
	get(m.pay.Advance(ctx, m.Tenant, placed.Payment))(t)
	m.fake.Resolve(placed.Payment, true)
	mail := m.fake.Mail()
	approved := mail[len(mail)-1]
	notifications := "http://shop.test/v1/payment-notifications"
	signed := map[string]string{httpapi.SignatureHeader: approved.Signature}
	m.cost(t, "http: notification", func() {
		serves(t, handler, http.MethodPost, notifications, string(approved.Body), signed, 200)
	})
	for _, r := range []struct {
		url, method, body string
		status            int
	}{
		{status, http.MethodGet, "", 401}, // signed out
		{"http://shop.test/v1/payments/17", http.MethodGet, "", 400},
		{notifications, http.MethodPost, string(approved.Body), 401},
	} {
		header := signedIn
		if r.status == 401 {
			header = nil
		}
		m.cost(t, "http: refused before the database", func() {
			serves(t, handler, r.method, r.url, r.body, header, r.status)
		})
	}
}

func TestBudgetsOfFulfillment(t *testing.T) {
	t.Parallel()
	m := newMeter(t, testpg.Get(t))
	s, parts := m.both(t)
	tracking := parcel(t)
	ship := func(p part) error {
		_, err := m.ful.Ship(ctx, m.Tenant, p.seller, p.name, tracking)
		return err
	}
	m.succeeds(t, "Ship", func() error { return ship(parts[0]) })
	m.succeeds(t, "Deliver", func() error { return m.deliver(parts[0]) })
	m.refusedBy(t, "Ship: refused", "not allowed", func() error { return ship(parts[0]) })
	m.refusedBy(t, "Ship: unknown suborder", "not found", func() error {
		return ship(part{name: unknown, seller: parts[0].seller})
	})
	m.succeeds(t, "Cancel", func() error { return m.cancel(parts[1]) })
	m.refusedBy(t, "Deliver: refused", "not allowed",
		func() error { return m.deliver(parts[1]) })
	m.refusedBy(t, "Cancel: refused", "not allowed", func() error { return m.cancel(parts[0]) })

	lines, key := m.returnLines(t, units{0: 1}), newKey(t)
	var back platform.PublicID
	request := func() error {
		r, err := m.ful.RequestReturn(ctx, m.Tenant, s.buyer, parts[0].name, key, lines)
		back = r.ID
		return err
	}
	m.succeeds(t, "RequestReturn", request)
	m.succeeds(t, "RequestReturn: repeated", request)
	key = newKey(t)
	asked := back
	m.refusedBy(t, "RequestReturn: refused", "return open", request)
	receive := func() error {
		_, err := m.ful.ReceiveReturn(ctx, m.Tenant, parts[0].seller, asked,
			get(fulfillment.NewRestock())(t))
		return err
	}
	m.succeeds(t, "ReceiveReturn", receive)
	m.refusedBy(t, "ReceiveReturn: refused", "not allowed", receive)

	// a marketplace of its own, whose ledger knows the ten sellers only; then ten more
	run := tillIn(t, shopIn(t, m.d, m.db))
	for _, r := range []struct {
		row  string
		page int
	}{{"PayOut: 10 sellers, by 5", 5}, {"PayOut: 10 more sellers", 100}} {
		for i := range 10 {
			run.owes(t, run.seller(t, fmt.Sprint(r.page, "-owed-", i)), 100)
		}
		m.cost(t, r.row, func() {
			if got := run.payOut(t, r.page); got.Opened != 10 {
				t.Errorf("%s: %+v", r.row, got)
			}
		})
	}
}

func TestBudgetsOfAWorkersSteps(t *testing.T) {
	t.Parallel()
	m := newMeter(t, testpg.Get(t))
	sell := func() sale { return m.sell(t, "", map[int]int64{0: 1}) }
	// attempt is the step of the work item, which the worker would carry from the step before.
	attempt := func(row string, item payments.WorkItem, want payments.Status, fault error) {
		t.Helper()
		m.fails(t, row, fault, func() error {
			got, err := m.pay.Attempt(ctx, item)
			if got.Status != want {
				t.Errorf("%s: %s, want %s", row, got.Status, want)
			}
			return err
		})
	}
	advance := func(row string, s sale, want payments.Status, fault error) {
		t.Helper()
		attempt(row, get(m.pay.Begin(ctx, m.Tenant, s.Payment))(t), want, fault)
	}

	s := sell()
	advance("Attempt: authorize", s, payments.Authorized, nil)
	advance("Attempt: confirm", s, payments.Capturing, nil)
	advance("Attempt: capture", s, payments.Captured, nil)
	advance("Attempt: final", s, payments.Captured, nil)
	forged := get(m.pay.Begin(ctx, m.Tenant, sell().Payment))(t)
	forged.Payment = unknown
	m.fails(t, "Attempt: forged item", payments.ErrForged, func() error {
		_, err := m.pay.Attempt(ctx, forged)
		return err
	})
	m.fails(t, "Begin: unknown payment", app.ErrNotFound, func() error {
		_, err := m.pay.Begin(ctx, m.Tenant, unknown)
		return err
	})
	begun := sell()
	m.fails(t, "Begin", nil, func() error {
		got, err := m.pay.Begin(ctx, m.Tenant, begun.Payment)
		if got.Status != payments.RequiresAuthorization || got.Call != payments.CallAuthorize {
			t.Errorf("begun: %s, %s", got.Status, got.Call)
		}
		return err
	})
	// An item of a payment that moved since (a notification, another worker) is no news: the step
	// goes on from the payment's own.
	s = sell()
	old := get(m.pay.Begin(ctx, m.Tenant, s.Payment))(t)
	m.advance(t, s)
	attempt("Attempt: moved meanwhile", old, payments.Capturing, nil)

	// A provider that takes over a second to answer leaves the connection idle between the
	// transactions that surround its call.
	slow := get(m.pay.Begin(ctx, m.Tenant, sell().Payment))(t)
	m.fake.Script(func(fakepay.Op, platform.PublicID) fakepay.Fault {
		time.Sleep(pgxPingAfter + pgxPingAfter/10)
		return fakepay.OK
	})
	m.idled(t, "Attempt: provider slower than 1s", func() error {
		got, err := m.pay.Attempt(ctx, slow)
		if got.Status != payments.Authorized {
			t.Errorf("a slow provider: %s", got.Status)
		}
		return err
	})
	m.fake.Script(nil)

	s = sell()
	m.refusing(fakepay.Authorize)
	advance("Attempt: authorization declined", s, payments.Declined, nil)
	s = sell()
	m.met(fakepay.Authorize, fakepay.Unreachable)
	advance("Attempt: no answer", s, payments.RequiresAuthorization, fakepay.ErrNoAnswer)
	m.met(fakepay.Authorize, fakepay.Pend)
	m.advance(t, s)
	advance("Attempt: still pending", s, payments.AuthorizationPending, nil)

	m.fake.Script(nil)
	s = sell()
	m.overdue(t, s)
	advance("Attempt: expired", s, payments.Expired, nil)
	s = sell()
	m.advance(t, s)
	m.lapse(t, s)
	m.sweep(t)
	advance("Attempt: hold lapsed", s, payments.Voided, nil)
	s = sell()
	m.advance(t, s)
	m.advance(t, s)
	m.refusing(fakepay.Capture)
	advance("Attempt: capture declined", s, payments.Failed, nil)

	m.fake.Script(nil)
	s = sell()
	honest := m.pay
	m.pay = m.through(answering{m.fake, func(_ fakepay.Op,
		r payments.Report) payments.Report {
		r.Amount = eur(t, r.Amount.Minor()+1)
		return r
	}})
	advance("Attempt: unconfirmed answer", s, payments.RequiresAuthorization, app.ErrUnconfirmed)
	m.pay = honest

	_, parts := m.both(t)
	_, more := m.both(t)
	refunds := []platform.PublicID{m.canceled(t, parts[0]), m.canceled(t, parts[1]),
		m.canceled(t, more[0])}
	// a refund's and a payout's workflows begin with a read of them (Begin), and then attempt
	// from the item it read, which they carry from step to step
	beginRefund := func(id platform.PublicID) payments.RefundItem {
		item, _, err := m.pay.BeginRefund(ctx, m.Tenant, id)
		return get(item, err)(t)
	}
	refund := func(row string, item payments.RefundItem, want payments.RefundStatus,
		fault error) {
		t.Helper()
		m.fails(t, row, fault, func() error {
			got, err := m.pay.AttemptRefund(ctx, item)
			if got != want {
				t.Errorf("%s: %s, want %s", row, got, want)
			}
			return err
		})
	}
	var first payments.RefundItem
	m.succeeds(t, "BeginRefund", func() (err error) {
		first, _, err = m.pay.BeginRefund(ctx, m.Tenant, refunds[0])
		return err
	})
	m.met(fakepay.Refund, fakepay.Unreachable)
	refund("AttemptRefund: no answer", first, payments.RefundRequested, fakepay.ErrNoAnswer)
	m.fake.Script(nil)
	refund("AttemptRefund: refunded", first, payments.RefundDone, nil)
	refund("AttemptRefund: ended meanwhile", first, payments.RefundDone, nil)
	m.succeeds(t, "BeginRefund: ended", func() error {
		_, status, err := m.pay.BeginRefund(ctx, m.Tenant, refunds[0])
		if status != payments.RefundDone {
			t.Errorf("BeginRefund: ended: %s", status)
		}
		return err
	})
	m.met(fakepay.Refund, fakepay.Pend)
	refund("AttemptRefund: pending", beginRefund(refunds[1]), payments.RefundRequested, nil)
	m.refusing(fakepay.Refund)
	refund("AttemptRefund: declined", beginRefund(refunds[2]), payments.RefundDeclined, nil)
	forgedRefund := first
	forgedRefund.AmountMinor++
	refund("AttemptRefund: forged item", forgedRefund, "", payments.ErrForged)
	m.fails(t, "BeginRefund: unknown", app.ErrNotFound, func() error {
		_, _, err := m.pay.BeginRefund(ctx, m.Tenant, unknown)
		return err
	})

	for i := range 3 {
		m.owes(t, m.seller(t, fmt.Sprint("paid-", i)), 100)
	}
	m.payOut(t, 100)
	rows := m.payoutRows(t)
	beginPayout := func(i int) payments.PayoutItem {
		item, _, err := m.pay.BeginPayout(ctx, m.Tenant, rows[i].id)
		return get(item, err)(t)
	}
	payout := func(row string, item payments.PayoutItem, want ledger.PayoutStatus, fault error) {
		t.Helper()
		m.fails(t, row, fault, func() error {
			got, err := m.pay.AttemptPayout(ctx, item)
			if got != want {
				t.Errorf("%s: %s, want %s", row, got, want)
			}
			return err
		})
	}
	// (the cancellations above released nothing: the run paid what is owed here)
	var paid payments.PayoutItem
	m.succeeds(t, "BeginPayout", func() (err error) {
		paid, _, err = m.pay.BeginPayout(ctx, m.Tenant, rows[0].id)
		return err
	})
	m.met(fakepay.Payout, fakepay.Unreachable)
	payout("AttemptPayout: no answer", paid, ledger.PayoutRequested, fakepay.ErrNoAnswer)
	m.fake.Script(nil)
	payout("AttemptPayout: paid", paid, ledger.PayoutPaid, nil)
	payout("AttemptPayout: ended meanwhile", paid, ledger.PayoutPaid, nil)
	m.succeeds(t, "BeginPayout: ended", func() error {
		_, status, err := m.pay.BeginPayout(ctx, m.Tenant, rows[0].id)
		if status != ledger.PayoutPaid {
			t.Errorf("BeginPayout: ended: %s", status)
		}
		return err
	})
	m.met(fakepay.Payout, fakepay.Pend)
	payout("AttemptPayout: pending", beginPayout(1), ledger.PayoutRequested, nil)
	m.refusing(fakepay.Payout)
	payout("AttemptPayout: declined", beginPayout(2), ledger.PayoutFailed, nil)
	forgedPayout := paid
	forgedPayout.Seller++
	payout("AttemptPayout: forged item", forgedPayout, "", payments.ErrForged)
	m.fails(t, "BeginPayout: unknown", app.ErrNotFound, func() error {
		_, _, err := m.pay.BeginPayout(ctx, m.Tenant, unknown)
		return err
	})
}

func TestBudgetsOfNotifications(t *testing.T) {
	t.Parallel()
	m := newMeter(t, testpg.Get(t))
	// pending is a payment the provider has not decided, and its notification once it has.
	pending := func(approve bool) (sale, fakepay.Message) {
		t.Helper()
		s := m.sell(t, "", map[int]int64{0: 1})
		m.met(fakepay.Authorize, fakepay.Pend)
		m.advance(t, s)
		m.fake.Resolve(s.Payment, approve)
		mail := m.fake.Mail()
		return s, mail[len(mail)-1]
	}
	deliver := func(row string, message fakepay.Message, want payments.Outcome, again bool) {
		t.Helper()
		m.succeeds(t, row, func() error {
			d, err := m.pay.Notify(ctx, m.Tenant, message.Body, message.Signature)
			if d.Outcome != want || d.Duplicate != again {
				t.Errorf("%s: %+v", row, d)
			}
			return err
		})
	}
	s, approved := pending(true)
	deliver("Notify: applied", approved, payments.Applied, false)
	deliver("Notify: duplicate", approved, payments.Applied, true)
	m.fake.Script(nil)
	two := m.sell(t, "TENOFF", map[int]int64{0: 1, 4: 2}) // of two sellers
	m.advance(t, two)
	m.advance(t, two)
	m.met(fakepay.Capture, fakepay.Lost)
	if _, err := m.pay.Advance(ctx, m.Tenant, two.Payment); !errors.Is(err, fakepay.ErrNoAnswer) {
		t.Fatal(err)
	}
	mail := m.fake.Mail()
	deliver("Notify: captured", mail[len(mail)-1], payments.Applied, false)
	_, declined := pending(false)
	deliver("Notify: declined", declined, payments.Applied, false)

	in, _ := m.intent(t, s.Payment)
	made := func(id, kind string, payment platform.PublicID, amount int64) fakepay.Message {
		return notification(t, secret, map[string]any{"id": id, "type": kind, "payment": payment,
			"provider_payment": in.ProviderPayment, "amount_minor": amount, "currency": "EUR"})
	}
	due := in.Amount.Minor()
	deliver("Notify: ignored", made("late", "authorized", s.Payment, due), payments.Ignored,
		false)
	deliver("Notify: rejected", made("wrong", "captured", s.Payment, due+1), payments.Rejected,
		false)
	deliver("Notify: unknown payment", made("lost", "declined", unknown, due), payments.Rejected,
		false)
}

// A pass over every marketplace, with a database of its own: what it finds is all there is.
func TestBudgetsOfPasses(t *testing.T) {
	t.Parallel()
	m := newMeter(t, testpg.Fresh(t))
	ignore := func(app.Finding) {}
	pass := func(row string, want app.Tally) {
		t.Helper()
		m.succeeds(t, row, func() error {
			got, err := m.pay.Reconcile(ctx, m.control,
				app.Reconciliation{Idle: time.Hour, Page: 100}, ignore)
			if got != want {
				t.Errorf("%s: %+v, want %+v", row, got, want)
			}
			return err
		})
	}
	// what each row stalls is handed back, not again an Idle later, and a worker then ends it
	reconcile := func(row string, want app.Tally) {
		t.Helper()
		m.stall(t)
		pass(row, want)
		if want.HandedBack > 0 {
			m.age(t, time.Hour)
			pass(row+", handed back lately", app.Tally{})
		}
		if n := m.work(t); n != want.HandedBack {
			t.Errorf("%s: %d workflows ran", row, n)
		}
	}
	sweep := func(row string, want app.Swept) {
		t.Helper()
		m.succeeds(t, row, func() error {
			got, err := m.ful.Sweep(ctx, m.control, 100, time.Minute, ignore)
			if got != want {
				t.Errorf("%s: %+v, want %+v", row, got, want)
			}
			return err
		})
	}
	reconcile("Reconcile: nothing to do", app.Tally{})
	sweep("Sweep: nothing to do", app.Swept{})

	ten := func(prepare func(s sale)) {
		t.Helper()
		for range 10 {
			prepare(m.sell(t, "", map[int]int64{0: 1}))
		}
	}
	ten(func(s sale) { m.overdue(t, s) })
	pass("Reconcile: 10 payments attempted lately", app.Tally{}) // no marketplace to hand back in
	m.stall(t)
	pass("Reconcile: 10 payments never authorized", app.Tally{HandedBack: 10})
	m.age(t, time.Hour) // an Idle: the next hand-back waits two
	pass("Reconcile: 10 payments handed back lately", app.Tally{})
	m.stall(t) // their new workflows stopped too
	pass("Reconcile: 10 payments stopped again", app.Tally{HandedBack: 10})
	if n := m.work(t); n != 20 {
		t.Errorf("%d workflows ran", n)
	}
	ten(func(s sale) {
		m.advance(t, s)
		m.overdue(t, s)
	})
	reconcile("Reconcile: 10 authorized payments", app.Tally{HandedBack: 10})

	for range 10 { // each of two sellers: a shipment to leave overdue, and one to return
		s, parts := m.both(t)
		m.due(t, parts[1])
		if err := errors.Join(m.ship(t, parts[0]), m.deliver(parts[0])); err != nil {
			t.Fatal(err)
		}
		m.late(t, get(m.sendBack(t, s, parts[0], units{0: 1}))(t).ID)
	}
	sweep("Sweep: 10 shipments and 10 returns", app.Swept{Canceled: 10, Expired: 10})
	sweep("Sweep: what was overdue has ended", app.Swept{})
	reconcile("Reconcile: 10 refunds", app.Tally{HandedBack: 10})

	for i := range 10 {
		m.owes(t, m.seller(t, fmt.Sprint("owed-", i)), 100)
	}
	m.payOut(t, 100)
	reconcile("Reconcile: 10 payouts", app.Tally{HandedBack: 10})

	m.refusing(fakepay.Refund)
	for range 5 {
		_, parts := m.both(t)
		m.refund(t, m.canceled(t, parts[0]))
		m.refund(t, m.canceled(t, parts[1]))
	}
	reconcile("Reconcile: 10 declined refunds", app.Tally{Declined: 10})

	for range 4 {
		m.d.NewTenant(t)
	}
	payOutAll := func(row string, want app.Run) {
		t.Helper()
		m.succeeds(t, row, func() error {
			got, err := m.pay.PayOutAll(ctx, m.control, 100, time.Minute, ignore)
			if got != want {
				t.Errorf("%s: %+v, want %+v", row, got, want)
			}
			return err
		})
	}
	payOutAll("PayOutAll: 5 marketplaces", app.Run{}) // the run lists those with work only
	m.owes(t, m.seller(t, "owed-more"), 100)
	payOutAll("PayOutAll: 5 marketplaces, 1 with work", app.Run{Opened: 1})
}

// flows is a worker on counted pools, in a database of its own.
type flows struct {
	meter
	dbos   *testpg.Turns
	worker *payflow.Worker
}

// run costs op, which sets workflows going and returns their names, until each of them has said
// until: of DBOS's pool, the transactions that name one of them. An op that sets none going (until
// "": it only names them) costs what it did when it returns.
func (f flows) run(t *testing.T, row, until string, op func() []string) {
	t.Helper()
	mark, app := f.dbos.Mark(), f.app.Count()
	workflows := op()
	for _, w := range workflows {
		if until != "" {
			f.dbos.Await(t, mark, w, until)
		}
	}
	hold(t, row, trips{app: f.app.Count() - app, dbos: f.dbos.Naming(mark, workflows...)})
}

// What DBOS says of a workflow as it reaches a state: its status as it ends, and the name of the
// step that records how long it waits.
const (
	succeeded = "SUCCESS"
	failed    = "ERROR"
	waiting   = "DBOS.sleep"
)

func TestBudgetsOfWorkflows(t *testing.T) {
	t.Parallel()
	d := testpg.Fresh(t)
	f := flows{meter: newMeter(t, d)}
	pool, turns := d.PoolCounting(t, platform.RoleApp)
	f.dbos = turns
	start := func(retry time.Duration, attempts int) {
		t.Helper()
		w := get(payflow.Start(pool, f.pay, payflow.Config{ExecutorID: "budget",
			Poll: 10 * time.Millisecond, RetryFirst: retry, RetryMax: retry,
			Attempts: attempts, Logger: slog.New(slog.DiscardHandler)}))(t)
		f.worker = w
		t.Cleanup(func() {
			if err := w.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	// order checks the sale out and returns the name of its payment's workflow.
	order := func(s *sale) []string {
		t.Helper()
		s.Placed = get(f.a.Checkout(ctx, f.Tenant, s.buyer, s.request))(t)
		return []string{payments.WorkflowID(f.Tenant, s.Payment)}
	}
	buying := func() sale { return f.shopper(t, "", map[int]int64{0: 1}) }
	// What is made ready before the worker starts, so that none of it runs beside what is measured:
	// a paid sale whose suborders can be canceled (its workflow finds it paid), and a pending
	// payment that has no workflow.
	last := func() fakepay.Message {
		mail := f.fake.Mail()
		return mail[len(mail)-1]
	}
	paid, parts := f.both(t)
	orphan := f.sell(t, "", map[int]int64{0: 1})
	f.met(fakepay.Authorize, fakepay.Pend)
	f.advance(t, orphan)
	f.fake.Resolve(orphan.Payment, true)
	f.fake.Script(nil)
	unheard := last()
	if _, err := f.super.Exec(`DELETE FROM dbos.workflow_status WHERE workflow_uuid = $1`,
		payments.WorkflowID(f.Tenant, orphan.Payment)); err != nil {
		t.Fatal(err)
	}
	// A wait of an hour: only a notification ends it.
	start(time.Hour, 0)
	f.dbos.Await(t, 0, payments.WorkflowID(f.Tenant, paid.Payment), succeeded)
	// The queue is idle now: the next poll that reaches the queue finds nothing to run.
	hold(t, "DBOS: one poll of an idle queue",
		trips{dbos: f.dbos.Await(t, f.dbos.Mark(), "ENQUEUED")})

	captured := buying()
	f.run(t, "workflow: checkout to captured", succeeded,
		func() []string { return order(&captured) })
	free := f.shopper(t, "TENOFF", map[int]int64{2: 3}) // 3 minor units, 500 off
	f.run(t, "workflow: nothing to pay, to captured", succeeded,
		func() []string { return order(&free) })

	f.met(fakepay.Authorize, fakepay.Pend)
	pending := buying()
	f.run(t, "workflow: checkout to waiting", waiting,
		func() []string { return order(&pending) })
	f.fake.Resolve(pending.Payment, true)
	f.fake.Script(nil)
	approved := last()
	// notify delivers a notification as the webhook does, which wakes the payment's workflow.
	notify := func(told fakepay.Message, of sale) func() []string {
		return func() []string {
			t.Helper()
			d := get(f.pay.Notify(ctx, f.Tenant, told.Body, told.Signature))(t)
			if d.Outcome != payments.Applied {
				t.Errorf("delivery %+v", d)
			}
			return []string{payments.WorkflowID(f.Tenant, of.Payment)}
		}
	}
	f.run(t, "workflow: notified to captured", succeeded, notify(approved, pending))
	f.run(t, "workflow: notified again", "", notify(approved, pending))
	f.run(t, "workflow: notified without a workflow", "", notify(unheard, orphan))

	f.run(t, "workflow: canceled to refunded", succeeded, func() []string {
		return []string{payments.RefundWorkflowID(f.Tenant, f.canceled(t, parts[0]))}
	})

	for i := range 10 {
		f.owes(t, f.seller(t, fmt.Sprint("owed-", i)), 100)
	}
	f.run(t, "workflow: 10 payouts", succeeded, func() (names []string) {
		f.payOut(t, 100)
		for _, p := range f.payoutRows(t) {
			names = append(names, ledger.PayoutWorkflowID(f.Tenant, p.id))
		}
		return names
	})
	if err := f.worker.Close(); err != nil {
		t.Fatal(err)
	}

	// A wait that is over as it begins costs what any wait costs.
	start(time.Nanosecond, 0)
	answered := 0
	f.fake.Script(func(op fakepay.Op, _ platform.PublicID) fakepay.Fault {
		if op == fakepay.Authorize && answered == 0 {
			answered++
			return fakepay.Unreachable
		}
		return fakepay.OK
	})
	retried := buying()
	f.run(t, "workflow: no answer once, then captured", succeeded,
		func() []string { return order(&retried) })
	if err := f.worker.Close(); err != nil {
		t.Fatal(err)
	}
	start(time.Nanosecond, 2)
	f.met(fakepay.Authorize, fakepay.Unreachable)
	lost := buying()
	f.run(t, "workflow: gives up after 2 attempts", failed,
		func() []string { return order(&lost) })
}
