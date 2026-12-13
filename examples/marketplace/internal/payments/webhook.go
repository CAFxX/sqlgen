package payments

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// MaxNotificationBytes bounds the body of a notification.
const MaxNotificationBytes = 16 << 10

var (
	// ErrSignature is the error of a notification whose signature is not that of its body under
	// the marketplace's secret (or of a marketplace without one): nothing of it is read or stored.
	ErrSignature = errors.New("payments: the notification's signature does not match")
	// ErrNotification is the error of a signed body that is not a notification.
	ErrNotification = errors.New("payments: not a notification")
)

// Sign is the signature of a notification's body under a secret: HMAC-SHA256, in hexadecimal.
func Sign(secret, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// Notification is a verified notification of a provider: only ParseNotification makes one.
type Notification struct {
	id              string
	status          Status
	payment         platform.PublicID
	providerPayment string
	amount          orders.Money
	body            []byte
}

// ID is the provider's id of the event, which a redelivery repeats.
func (n Notification) ID() string { return n.id }

// Status is the state the provider says the payment reached: Authorized, Declined or Captured.
func (n Notification) Status() Status { return n.status }

// Amount is the money the provider says the payment's state is about.
func (n Notification) Amount() orders.Money { return n.amount }

// Payment is the payment the notification is about.
func (n Notification) Payment() platform.PublicID { return n.payment }

// ProviderPayment is the provider's id of the payment.
func (n Notification) ProviderPayment() string { return n.providerPayment }

// token is what a provider's ids may be: 1 to 255 printable ASCII characters.
var token = regexp.MustCompile(`^[!-~]{1,255}$`)

var notified = []Status{Authorized, Declined, Captured}

// ParseNotification verifies the signature of the body and reads it:
//
//	{"id": "evt_1", "type": "authorized", "payment": "<the payment's id>",
//	 "provider_payment": "pay_1", "amount_minor": 1250, "currency": "EUR"}
//
// type is authorized, declined or captured; other fields are ignored.
func ParseNotification(secret, body []byte, signature string) (Notification, error) {
	if len(body) > MaxNotificationBytes {
		return Notification{}, fmt.Errorf("%w: %d bytes", ErrNotification, len(body))
	}
	if len(secret) == 0 || !hmac.Equal([]byte(Sign(secret, body)), []byte(signature)) {
		return Notification{}, ErrSignature
	}
	var in struct {
		ID              string             `json:"id"`
		Type            Status             `json:"type"`
		Payment         *platform.PublicID `json:"payment"`
		ProviderPayment string             `json:"provider_payment"`
		AmountMinor     *int64             `json:"amount_minor"`
		Currency        string             `json:"currency"`
	}
	if err := json.Unmarshal(body, &in); err != nil {
		return Notification{}, fmt.Errorf("%w: %w", ErrNotification, err)
	}
	switch {
	case !token.MatchString(in.ID) || !token.MatchString(in.ProviderPayment):
		return Notification{}, fmt.Errorf("%w: an id that is not one", ErrNotification)
	case !slices.Contains(notified, in.Type):
		return Notification{}, fmt.Errorf("%w: type %q", ErrNotification, in.Type)
	case in.Payment == nil || in.AmountMinor == nil:
		return Notification{}, fmt.Errorf("%w: no payment or no amount", ErrNotification)
	}
	amount, err := orders.NewMoney(*in.AmountMinor, in.Currency)
	if err != nil {
		return Notification{}, fmt.Errorf("%w: %w", ErrNotification, err)
	}
	return Notification{id: in.ID, status: in.Type, payment: *in.Payment,
		providerPayment: in.ProviderPayment, amount: amount, body: slices.Clone(body)}, nil
}
