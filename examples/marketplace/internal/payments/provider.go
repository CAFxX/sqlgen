package payments

import (
	"context"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// State is a payment as the provider has it.
type State string

// The states a provider reports.
const (
	StateNone       State = "none"       // it has never heard of the payment
	StatePending    State = "pending"    // not decided
	StateAuthorized State = "authorized" // the money is held
	StateDeclined   State = "declined"   // refused: an authorization, or the capture asked for
	StateCaptured   State = "captured"   // the money was taken
	StateVoided     State = "voided"     // given up: nothing of it can be taken
	StateRefunded   State = "refunded"   // of a refund: the money was returned
)

// Report is the provider's answer about a payment, or about a refund of one (StatePending,
// StateRefunded or StateDeclined, and the refund's amount).
type Report struct {
	State State
	ID    string // the provider's id of the payment; "" when it has none
	// Amount is the money the state is about; the zero value for StateNone and StateVoided.
	Amount orders.Money
}

// Provider is a payment provider, one adapter per provider. The payment's id (Intent.ID) is the
// marketplace's reference of it at the provider, which notifications name.
//
// What the application relies on:
//
//   - A refusal is a Report, never an error. An error says nothing about what the provider did (a
//     timeout may hide a success): the application changes nothing and asks again.
//   - A call under a key it answered before gives that answer again and does nothing more, and a
//     key reused for another request is an error. So a retried capture takes the money once. Keys
//     are remembered for as long as a payment is not final (an adapter whose provider forgets
//     them sooner has to ask what happened, Retrieve, before it repeats a call).
//   - Refund is the exception to the first half: a repeat under its key does nothing more and
//     reports the refund as it is now, so that asking again is how its end is learned (no
//     notification tells it). Its keys are remembered for as long as the refund is requested.
//     (An adapter whose provider replays its first answer, or forgets keys, looks the refund up.)
//   - Void is final: once it reports StateVoided no authorization or capture of the payment can
//     succeed, one already on its way included. A captured payment is not voided: Void reports
//     StateCaptured and changes nothing.
//
// Every method honours the context, which bounds the call.
type Provider interface {
	// Name identifies the provider (1 to 50 characters).
	Name() string
	// Authorize asks the provider to hold amount for the payment.
	Authorize(ctx context.Context, key string, payment platform.PublicID,
		amount orders.Money) (Report, error)
	// Capture takes the authorized money: amount must be what was authorized.
	Capture(ctx context.Context, key string, payment platform.PublicID,
		amount orders.Money) (Report, error)
	// Void gives the payment up.
	Void(ctx context.Context, key string, payment platform.PublicID) (Report, error)
	// Refund returns amount of the captured payment's money to who paid it.
	Refund(ctx context.Context, key string, payment platform.PublicID,
		amount orders.Money) (Report, error)
	// Retrieve reports the payment as it is now.
	Retrieve(ctx context.Context, payment platform.PublicID) (Report, error)
}
