package pricing

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

// ErrBad is the error of a value that no promotion, coupon or window can be made of.
var ErrBad = errors.New("pricing: bad value")

func bad(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrBad, fmt.Sprintf(format, args...))
}

// Discount is what a promotion takes off a price: a share of it or a fixed amount, never more than
// the price. The zero value takes nothing.
type Discount struct {
	kind        string // KindPercent, KindFixed; empty for the zero value
	percentBps  int32
	amountMinor int64
}

// The kinds of discount, as the database stores them.
const (
	KindPercent = "percent"
	KindFixed   = "fixed"
)

// Percent is a share of the price in basis points (1 is 0.01%, 10000 is all of it).
func Percent(basisPoints int32) (Discount, error) {
	if basisPoints < 1 || basisPoints > 10000 {
		return Discount{}, bad("%d basis points is not between 1 and 10000", basisPoints)
	}
	return Discount{kind: KindPercent, percentBps: basisPoints}, nil
}

// Fixed is an amount in minor units, up to the price.
func Fixed(amountMinor int64) (Discount, error) {
	if amountMinor < 1 {
		return Discount{}, bad("a fixed discount of %d is not positive", amountMinor)
	}
	return Discount{kind: KindFixed, amountMinor: amountMinor}, nil
}

// DiscountFrom reads the discount of a promotion as the database holds it.
func DiscountFrom(kind string, percentBps *int32, amountMinor *int64) (Discount, error) {
	switch {
	case kind == KindPercent && percentBps != nil && amountMinor == nil:
		return Percent(*percentBps)
	case kind == KindFixed && amountMinor != nil && percentBps == nil:
		return Fixed(*amountMinor)
	}
	return Discount{}, bad("a %q discount with percent %v and amount %v", kind, percentBps,
		amountMinor)
}

// Window is when a promotion can be used: from an instant, up to but excluding another, or for
// ever.
type Window struct {
	start time.Time
	end   *time.Time
}

// NewWindow is the window from start to end (nil: no end).
func NewWindow(start time.Time, end *time.Time) (Window, error) {
	if start.IsZero() {
		return Window{}, bad("a window without a start")
	}
	w := Window{start: start.UTC()}
	if end != nil {
		if !end.After(start) {
			return Window{}, bad("the window ends at %v, not after its start %v", *end, start)
		}
		e := end.UTC()
		w.end = &e
	}
	return w, nil
}

// CouponCode is a code a buyer types: letters and digits (and _ -), 3 to 32 characters, upper
// case.
type CouponCode string

var couponCode = regexp.MustCompile(`^[A-Z0-9][A-Z0-9_-]{2,31}$`)

// ParseCouponCode reads what a buyer typed: spaces around it and the case do not matter.
func ParseCouponCode(s string) (CouponCode, error) {
	code := strings.ToUpper(strings.TrimSpace(s))
	if !couponCode.MatchString(code) {
		return "", bad("%q is not a coupon code", s)
	}
	return CouponCode(code), nil
}

// CheckoutReference is the checkout's idempotency key for a redemption: 1 to
// MaxReferenceLength characters, as the checkout made it. ParseCheckoutReference is the only way
// to make one; the zero value is none (Redeem panics on it).
type CheckoutReference struct{ s string }

// MaxReferenceLength bounds a CheckoutReference, in characters: it is the CHECK of
// pricing.redemptions.reference (TestTheReferenceBoundIsTheDatabases).
const MaxReferenceLength = 100

// ParseCheckoutReference checks a checkout's reference.
func ParseCheckoutReference(s string) (CheckoutReference, error) {
	if n := utf8.RuneCountInString(s); n < 1 || n > MaxReferenceLength {
		return CheckoutReference{}, bad("a reference of %d characters (1 to %d)", n,
			MaxReferenceLength)
	}
	return CheckoutReference{s}, nil
}

// String is the reference as the checkout made it.
func (r CheckoutReference) String() string { return r.s }

// MaxNameLength bounds the name of a promotion, in characters.
const MaxNameLength = 100

// MaxAutomaticPromotions is how many promotions that apply by themselves a marketplace may have at
// a time: every price of a page is tried against them. The database refuses one more.
const MaxAutomaticPromotions = 20

// PromotionSpec is a valid promotion to create.
type PromotionSpec struct {
	name        string
	discount    Discount
	window      Window
	seller      *int64
	needsCoupon bool
}

// NewPromotion is a promotion of a seller's listings (seller nil: of the whole marketplace). One
// that needsCoupon applies to the buyers that redeemed a coupon of it, one that does not applies by
// itself.
func NewPromotion(name string, d Discount, w Window, seller *int64,
	needsCoupon bool) (PromotionSpec, error) {
	switch n := utf8.RuneCountInString(name); {
	case n < 1 || n > MaxNameLength:
		return PromotionSpec{}, bad("a promotion name of %d characters", n)
	case d == Discount{}:
		return PromotionSpec{}, bad("a promotion without a discount")
	case w == Window{}:
		return PromotionSpec{}, bad("a promotion without a window")
	case seller != nil && *seller < 1:
		return PromotionSpec{}, bad("seller %d", *seller)
	}
	spec := PromotionSpec{name: name, discount: d, window: w, needsCoupon: needsCoupon}
	if seller != nil {
		s := *seller
		spec.seller = &s
	}
	return spec, nil
}

// CouponSpec is a valid coupon to create.
type CouponSpec struct {
	code           CouponCode
	maxRedemptions *int64
	maxPerParty    int32
}

// NewCoupon is a coupon with its limits: at most maxRedemptions redemptions in all (nil:
// unlimited), at most maxPerParty by one party.
func NewCoupon(code CouponCode, maxRedemptions *int64, maxPerParty int32) (CouponSpec, error) {
	switch {
	case !couponCode.MatchString(string(code)):
		return CouponSpec{}, bad("%q is not a coupon code", string(code))
	case maxRedemptions != nil && *maxRedemptions < 1:
		return CouponSpec{}, bad("%d redemptions in all", *maxRedemptions)
	case maxPerParty < 1:
		return CouponSpec{}, bad("%d redemptions per party", maxPerParty)
	}
	spec := CouponSpec{code: code, maxPerParty: maxPerParty}
	if maxRedemptions != nil {
		n := *maxRedemptions
		spec.maxRedemptions = &n
	}
	return spec, nil
}
