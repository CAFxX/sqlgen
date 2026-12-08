package payflow

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/fakepay"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

const (
	secret = "a marketplace's notification secret"
	coupon = "TENOFF"
	// patience bounds a wait for something that must happen: a failure, not a deadline a slow
	// machine could meet.
	patience = time.Minute
)

var ctx = context.Background()

// market is a marketplace in a database of the test's own (a worker takes whatever its database
// enqueues), whose provider outlives the workers, as a real one would.
type market struct {
	*testpg.Shop
	d       *testpg.DB
	a       *app.App
	db      *platform.DB
	pay     *app.Payments
	fake    *fakepay.Provider
	super   *sql.DB
	pool    *pgxpool.Pool
	listing int64
	logs    *logs
}

func newMarket(t *testing.T) *market {
	t.Helper()
	d := testpg.Fresh(t)
	m := &market{d: d, Shop: d.NewShop(t), db: d.Platform(t, platform.RoleApp),
		fake: fakepay.New([]byte(secret)), super: d.OpenSuperuser(t), logs: &logs{}}
	m.a = app.New(m.db)
	m.pay = m.through(m.fake)
	offer := m.Offers(t, m.Product(t, "tea", 700))[0]
	m.listing = offer.Listing
	lines := get(inventory.NewLines(inventory.Line{Variant: offer.Variant, Seller: m.Seller,
		Quantity: 1000}))(t)
	tenOff := get(pricing.Fixed(500))(t)
	window := get(pricing.NewWindow(time.Now().Add(-time.Hour), nil))(t)
	promotion := get(pricing.NewPromotion("ten off", tenOff, window, nil, true))(t)
	offered := get(pricing.NewCoupon(get(pricing.ParseCouponCode(coupon))(t), nil, 1))(t)
	m.write(t, func(p *sqlgen.Pipeline) error {
		id := pricing.In(p, m.Tenant).CreatePromotion(promotion)
		pricing.In(p, m.Tenant).CreateCoupon(id.Arg(), offered)
		_, err := inventory.In(p, m.Tenant).Receive(lines, "delivery")
		return err
	})
	config := get(pgxpool.ParseConfig(d.DSN(platform.RoleApp)))(t)
	config.MaxConns = 6
	m.pool = get(pgxpool.NewWithConfig(ctx, config))(t)
	t.Cleanup(m.pool.Close)
	return m
}

func get[T any](v T, err error) func(testing.TB) T {
	return func(tb testing.TB) T {
		tb.Helper()
		if err != nil {
			tb.Fatal(err)
		}
		return v
	}
}

func (m *market) through(p payments.Provider) *app.Payments {
	return app.NewPayments(m.db, p, func(platform.TenantID) []byte { return []byte(secret) })
}

func (m *market) write(t testing.TB, queue func(p *sqlgen.Pipeline) error) {
	t.Helper()
	if err := m.db.Write(ctx, m.Tenant, queue); err != nil {
		t.Fatal(err)
	}
}

// order checks out one unit, with the coupon, for a new buyer: its payment's workflow is enqueued.
func (m *market) order(t testing.TB) platform.PublicID {
	t.Helper()
	return m.orders(t, 1)[0]
}

// orders is order n times, a few at once.
func (m *market) orders(t testing.TB, n int) []platform.PublicID {
	t.Helper()
	buyers := make([]int64, n)
	for i := range buyers {
		buyers[i] = m.Party(t, fmt.Sprint("buyer ", i))
	}
	placed := make([]platform.PublicID, n)
	failed := make([]error, n)
	var all sync.WaitGroup
	slots := make(chan struct{}, 6)
	for i, buyer := range buyers {
		slots <- struct{}{}
		all.Go(func() {
			defer func() { <-slots }()
			placed[i], failed[i] = m.checkout(buyer)
		})
	}
	all.Wait()
	if err := errors.Join(failed...); err != nil {
		t.Fatal(err)
	}
	return placed
}

func (m *market) checkout(buyer int64) (platform.PublicID, error) {
	var none platform.PublicID
	if _, err := m.a.PutInCart(ctx, m.Tenant, buyer, m.listing, 1); err != nil {
		return none, err
	}
	code, err := pricing.ParseCouponCode(coupon)
	if err != nil {
		return none, err
	}
	page, err := m.a.Cart(ctx, m.Tenant, buyer, &code)
	if err != nil {
		return none, err
	}
	key, err1 := orders.ParseIdempotencyKey("order")
	due, err2 := orders.NewMoney(page.Total.TotalMinor, "EUR")
	request, err3 := orders.NewRequest(key, page.Cart.Revision, &code, due)
	if err := errors.Join(err1, err2, err3); err != nil {
		return none, err
	}
	placed, err := m.a.Checkout(ctx, m.Tenant, buyer, request)
	return placed.Payment, err
}

func (m *market) exec(t testing.TB, query string, args ...any) {
	t.Helper()
	if _, err := m.super.Exec(query, args...); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}

// overdue ends the payment window (the intent's, not the stock's hold).
func (m *market) overdue(t testing.TB, id platform.PublicID) {
	t.Helper()
	m.exec(t, `UPDATE payments.intents SET expires_at = statement_timestamp()
		WHERE tenant_id = $1 AND public_id = $2`, m.Tenant, id)
}

// lapse lets the time of the order's hold pass.
func (m *market) lapse(t testing.TB, id platform.PublicID) {
	t.Helper()
	m.exec(t, `UPDATE inventory.reservations SET created_at = created_at - interval '1 hour',
			expires_at = expires_at - interval '1 hour'
		WHERE tenant_id = $1 AND holder = (SELECT checkout_reference FROM payments.intents
			WHERE tenant_id = $1 AND public_id = $2)`, m.Tenant, id)
}

// state is how a payment stands, with what it means for the order.
type state struct {
	payment, order, history string
	holds                   string // the statuses of the order's reservations
	couponReturned          bool
}

func (m *market) state(t testing.TB, id platform.PublicID) (s state) {
	t.Helper()
	if err := m.super.QueryRow(`SELECT i.status, o.status,
			(SELECT string_agg(e.kind, ' ' ORDER BY e.sequence) FROM payments.events e
				WHERE e.tenant_id = i.tenant_id AND e.intent_id = i.id),
			(SELECT string_agg(r.status, ' ') FROM inventory.reservations r
				WHERE r.tenant_id = i.tenant_id AND r.holder = i.checkout_reference),
			(SELECT bool_and(r.returned_at IS NOT NULL) FROM pricing.redemptions r
				WHERE r.tenant_id = i.tenant_id AND r.reference = i.checkout_reference)
		FROM payments.intents i JOIN orders.orders o
			ON o.tenant_id = i.tenant_id AND o.id = i.order_id
		WHERE i.tenant_id = $1 AND i.public_id = $2`, m.Tenant, id).Scan(&s.payment, &s.order,
		&s.history, &s.holds, &s.couponReturned); err != nil {
		t.Fatal(err)
	}
	return s
}

// start launches a worker of the executor "worker" on p (the payments of the market when nil), with
// waits short enough to retry at once unless configured otherwise.
func (m *market) start(t testing.TB, p Payments, configure ...func(*Config)) *Worker {
	t.Helper()
	cfg := Config{ExecutorID: "worker", Poll: 10 * time.Millisecond, RetryFirst: time.Millisecond,
		RetryMax: 20 * time.Millisecond, Logger: slog.New(m.logs)}
	for _, c := range configure {
		c(&cfg)
	}
	if p == nil {
		p = m.pay
	}
	w := get(Start(m.pool, p, cfg))(t)
	t.Cleanup(func() {
		if err := w.Close(); err != nil {
			t.Error(err)
		}
		// Nothing DBOS or the worker did, in the background included, was refused.
		for _, line := range m.logs.matching("42501", "permission denied") {
			t.Error(line)
		}
	})
	return w
}

// ended waits for the workflow to end and returns what it ended with.
func ended(w *Worker, workflow string) (payments.Status, error) {
	h, err := dbos.RetrieveWorkflow[payments.Status](w.dbos, workflow)
	if err != nil {
		return "", err
	}
	return h.GetResult(dbos.WithHandlePollingInterval(10*time.Millisecond),
		dbos.WithHandleTimeout(patience))
}

// workflowStatus is DBOS's status of a workflow.
func (m *market) workflowStatus(t testing.TB, workflow string) (status string) {
	t.Helper()
	if err := m.super.QueryRow(`SELECT status FROM dbos.workflow_status
		WHERE workflow_uuid = $1`, workflow).Scan(&status); err != nil {
		t.Fatal(err)
	}
	return status
}

// waits waits until the workflow has begun its first durable wait.
func (m *market) waits(t testing.TB, workflow string) {
	t.Helper()
	eventually(t, "the workflow waits", func() bool {
		var n int
		if err := m.super.QueryRow(`SELECT count(*) FROM dbos.operation_outputs
				WHERE workflow_uuid = $1 AND function_name = 'DBOS.sleep'`,
			workflow).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 1
	})
}

// eventually waits for a condition that nothing signals.
func eventually(t testing.TB, what string, ok func() bool) {
	t.Helper()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for deadline := time.After(patience); !ok(); {
		select {
		case <-tick.C:
		case <-deadline:
			t.Fatalf("never: %s", what)
		}
	}
}

// logs keeps what is logged at Warn or above, as lines.
type logs struct {
	mu    sync.Mutex
	lines []string
}

func (l *logs) Enabled(_ context.Context, level slog.Level) bool { return level >= slog.LevelWarn }
func (l *logs) WithAttrs([]slog.Attr) slog.Handler               { return l }
func (l *logs) WithGroup(string) slog.Handler                    { return l }

func (l *logs) Handle(_ context.Context, r slog.Record) error {
	line := r.Message
	r.Attrs(func(a slog.Attr) bool {
		line += " " + a.String()
		return true
	})
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, line)
	return nil
}

// matching are the lines that contain any of the texts.
func (l *logs) matching(texts ...string) (found []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, line := range l.lines {
		for _, text := range texts {
			if strings.Contains(line, text) {
				found = append(found, line)
				break
			}
		}
	}
	return found
}
