package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/httpapi"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/payments/fakepay"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// till is two marketplaces, each with an order awaiting its payment, behind the API with their
// notification secrets; a third has none.
type till struct {
	handler http.Handler
	config  httpapi.Config
	turns   *testpg.Turns
	a, b, c sold
}

type sold struct {
	*testpg.Shop
	host           string
	buyer, another int64
	payment        platform.PublicID // 700 EUR, of buyer; zero for the third marketplace
}

func secretOf(tenant platform.TenantID) []byte {
	return []byte(fmt.Sprint("the secret of marketplace ", tenant))
}

// signedIn stands for the deployment's authentication of buyers: the example has none.
func signedIn(r *http.Request) (int64, bool) {
	buyer, err := strconv.ParseInt(r.Header.Get("Test-Buyer"), 10, 64)
	return buyer, err == nil
}

func newTill(t *testing.T) *till {
	t.Helper()
	d := testpg.Get(t)
	db, turns := d.PlatformCounting(t, platform.RoleApp)
	a := app.New(db)
	w := &till{turns: turns}
	hosts := map[string]platform.TenantID{}
	for i, s := range []*sold{&w.a, &w.b, &w.c} {
		s.Shop = d.NewShop(t)
		s.host = fmt.Sprintf("m%d.test", i)
		s.buyer, s.another = s.Party(t, "buyer"), s.Party(t, "another buyer")
		hosts[s.host] = s.Tenant
		if s == &w.c {
			continue
		}
		offer := s.Offers(t, s.Product(t, "tea", 700))[0]
		lines, err := inventory.NewLines(inventory.Line{Variant: offer.Variant, Seller: s.Seller,
			Quantity: 10})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Write(context.Background(), s.Tenant, func(p *sqlgen.Pipeline) error {
			_, err := inventory.In(p, s.Tenant).Receive(lines, "delivery")
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if s.payment, err = s.Checkout(a, s.buyer, offer.Listing, ""); err != nil {
			t.Fatal(err)
		}
	}
	secret := func(tenant platform.TenantID) []byte {
		if tenant == w.c.Tenant {
			return nil
		}
		return secretOf(tenant)
	}
	w.config = httpapi.Config{App: a, Tenant: httpapi.Hosts(hosts), Timeout: 30 * time.Second,
		Notifications: app.NewPayments(db, fakepay.New(nil), secret), Buyer: signedIn}
	w.handler = httpapi.New(w.config)
	return w
}

// post delivers a notification to a marketplace's host.
func post(t *testing.T, h http.Handler, host string, body []byte,
	signature string) (int, map[string]any) {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, "http://"+host+"/v1/payment-notifications",
		bytes.NewReader(body))
	if signature != "" {
		r.Header.Set(httpapi.SignatureHeader, signature)
	}
	return answer(t, h, r)
}

func answer(t *testing.T, h http.Handler, r *http.Request) (int, map[string]any) {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var body map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("%d %q: %v", w.Code, w.Body, err)
	}
	return w.Code, body
}

// approval is a notification that a payment of 700 EUR was authorized, signed for the marketplace
// of.
func approval(of sold, payment platform.PublicID, event string) ([]byte, string) {
	body := fmt.Appendf(nil, `{"id":%q,"type":"authorized","payment":%q,`+
		`"provider_payment":"p-%s","amount_minor":700,"currency":"EUR"}`, event, payment, event)
	return body, payments.Sign(secretOf(of.Tenant), body)
}

// recorded counts what the notifications of a marketplace left behind, and says where its
// payment stands.
func recorded(t *testing.T, s sold) (notifications, events int64, status string) {
	t.Helper()
	if err := s.DB().QueryRow(`SELECT
			(SELECT count(*) FROM payments.inbox WHERE tenant_id = $1),
			(SELECT count(*) FROM payments.events WHERE tenant_id = $1),
			COALESCE((SELECT status FROM payments.intents WHERE tenant_id = $1), '')`,
		s.Tenant).Scan(&notifications, &events, &status); err != nil {
		t.Fatal(err)
	}
	return notifications, events, status
}

// Whoever cannot sign for the marketplace of the host is refused with nothing of what they sent
// read as a notification, and without a round trip to the database.
func TestWebhookRefusesWithoutLookingAtTheDatabase(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	body, signature := approval(w.a, w.a.payment, "evt")
	junk := []byte(`{"id": nonsense`)
	big := append(bytes.Repeat([]byte(" "), payments.MaxNotificationBytes), body...)
	before := w.turns.Count()
	for name, tc := range map[string]struct {
		host, signature string
		body            []byte
		status          int
	}{
		"no signature":                 {w.a.host, "", body, 401},
		"a forged signature":           {w.a.host, strings.Repeat("0", 64), body, 401},
		"junk, unsigned":               {w.a.host, signature, junk, 401},
		"another marketplace's host":   {w.b.host, signature, body, 401},
		"a marketplace with no secret": {w.c.host, payments.Sign(nil, body), body, 401},
		"too large": {w.a.host, payments.Sign(secretOf(w.a.Tenant), big), big,
			413},
		"signed, not a notification": {w.a.host, payments.Sign(secretOf(w.a.Tenant), junk), junk,
			400},
		"unknown marketplace": {"nowhere.test", signature, body, 404},
	} {
		if code, got := post(t, w.handler, tc.host, tc.body, tc.signature); code != tc.status {
			t.Errorf("%s: %d %v, want %d", name, code, got, tc.status)
		}
	}
	random := rand.New(rand.NewPCG(5, 6))
	for range 200 {
		any := make([]byte, random.IntN(300))
		for i := range any {
			any[i] = byte(random.Uint32())
		}
		// the signature of the right secret over other bytes, or any text
		sig := payments.Sign(secretOf(w.a.Tenant), append(any, 'x'))
		if code, got := post(t, w.handler, w.a.host, any, sig); code != 401 {
			t.Fatalf("%q: %d %v", any, code, got)
		}
	}
	if got := w.turns.Count() - before; got != 0 {
		t.Errorf("%d round trips", got)
	}
	for _, s := range []sold{w.a, w.b} {
		if n, events, status := recorded(t, s); n != 0 || events != 1 ||
			status != "requires_authorization" {
			t.Errorf("left %d notifications, %d events, %s", n, events, status)
		}
	}
	r := httptest.NewRequest(http.MethodGet, "http://"+w.a.host+"/v1/payment-notifications", nil)
	got := httptest.NewRecorder()
	w.handler.ServeHTTP(got, r)
	if got.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET: %d", got.Code)
	}
}

// A notification is applied once however often it arrives, in one round trip, and reaches nothing
// outside the marketplace whose secret signed it, whatever payment it names.
func TestWebhookAppliesOnceAndOnlyWithinItsMarketplace(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	// b's own signature, naming a's payment: b's affair, and a's payment unknown there
	body, signature := approval(w.b, w.a.payment, "stolen")
	if code, got := post(t, w.handler, w.b.host, body, signature); code != 200 ||
		got["outcome"] != "rejected" {
		t.Fatalf("%d %v", code, got)
	}
	if n, events, status := recorded(t, w.a); n != 0 || events != 1 ||
		status != "requires_authorization" {
		t.Fatalf("a was touched: %d notifications, %d events, %s", n, events, status)
	}

	body, signature = approval(w.a, w.a.payment, "evt")
	for range 3 {
		before := w.turns.Count()
		code, got := post(t, w.handler, w.a.host, body, signature)
		if turns := w.turns.Count() - before; code != 200 || got["outcome"] != "applied" ||
			len(got) != 1 || turns != 1 {
			t.Fatalf("%d %v in %d round trips", code, got, turns)
		}
	}
	if n, events, status := recorded(t, w.a); n != 1 || events != 2 || status != "authorized" {
		t.Fatalf("%d notifications, %d events, %s", n, events, status)
	}
}

// failing is notifications that cannot be handled now.
type failing struct{ err error }

func (f failing) Notify(context.Context, platform.TenantID, []byte,
	string) (payments.Delivery, error) {
	return payments.Delivery{}, f.err
}

// A failure of the server's own is not an acknowledgement: the provider delivers again.
func TestWebhookFailureIsDeliveredAgain(t *testing.T) {
	t.Parallel()
	f := serve(t)
	config := f.config
	config.Notifications = failing{errors.New("the database is away")}
	config.Log = slog.New(slog.DiscardHandler)
	host := f.tenants[0].Slug + ".test"
	code, body := post(t, httpapi.New(config), host, []byte("{}"), "any")
	if code != 500 || body["error"] != "internal error" {
		t.Fatalf("%d %v", code, body)
	}
	// the endpoints are served only when configured
	for _, r := range []*http.Request{
		httptest.NewRequest(http.MethodPost, "http://"+host+"/v1/payment-notifications", nil),
		httptest.NewRequest(http.MethodGet, "http://"+host+"/v1/payments/x", nil),
	} {
		w := httptest.NewRecorder()
		f.handler.ServeHTTP(w, r)
		if w.Code != http.StatusNotFound {
			t.Errorf("%s %s: %d", r.Method, r.URL.Path, w.Code)
		}
	}
}

// A buyer reads where their own payment stands, in one round trip, and learns nothing of anyone
// else's: another buyer's, another marketplace's and one that does not exist answer alike.
func TestPaymentStatusIsTheBuyersOwn(t *testing.T) {
	t.Parallel()
	w := newTill(t)
	read := func(host string, buyer int64, id string) (int, map[string]any) {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "http://"+host+"/v1/payments/"+id, nil)
		if buyer != 0 {
			r.Header.Set("Test-Buyer", strconv.FormatInt(buyer, 10))
		}
		return answer(t, w.handler, r)
	}
	before := w.turns.Count()
	code, got := read(w.a.host, w.a.buyer, w.a.payment.String())
	want := map[string]any{"id": w.a.payment.String(), "status": "requires_authorization",
		"amount_minor": float64(700), "currency": "EUR"}
	if turns := w.turns.Count() - before; code != 200 || fmt.Sprint(got) != fmt.Sprint(want) ||
		turns != 1 {
		t.Fatalf("%d %v in %d round trips", code, got, turns)
	}
	_, none := read(w.a.host, w.a.buyer, platform.PublicID{1}.String())
	for name, tc := range map[string]struct {
		host  string
		buyer int64
		id    platform.PublicID
	}{
		"another buyer's":           {w.a.host, w.a.another, w.a.payment},
		"another marketplace's":     {w.a.host, w.a.buyer, w.b.payment},
		"through another host":      {w.b.host, w.a.buyer, w.a.payment},
		"another marketplace's own": {w.b.host, w.b.buyer, w.a.payment},
		"unknown":                   {w.a.host, w.a.buyer, platform.PublicID{2}},
	} {
		code, got := read(tc.host, tc.buyer, tc.id.String())
		if code != 404 || fmt.Sprint(got) != fmt.Sprint(none) {
			t.Errorf("%s: %d %v", name, code, got)
		}
	}
	before = w.turns.Count()
	if code, got := read(w.a.host, 0, w.a.payment.String()); code != 401 {
		t.Errorf("nobody: %d %v", code, got)
	}
	if code, got := read(w.a.host, w.a.buyer, "17"); code != 400 {
		t.Errorf("not an id: %d %v", code, got)
	}
	if turns := w.turns.Count() - before; turns != 0 {
		t.Errorf("%d round trips for what is refused", turns)
	}
}
