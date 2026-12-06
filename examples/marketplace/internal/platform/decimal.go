package platform

import (
	"cmp"
	"database/sql/driver"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"strings"
)

// Decimal is an exact number in decimal notation: what numeric attributes are filtered and faceted
// by, as float64 holds neither every numeric(18,4) nor every bigint.
//
// The zero value is 0, and equal numbers are equal values.
type Decimal struct{ text string } // canonical; empty for 0

// ErrBadDecimal is the error of text that is not a decimal number in plain notation.
var ErrBadDecimal = errors.New("not a decimal number (want [-]digits[.digits])")

// decimalSyntax admits every bigint and numeric(18,4), and what a client may make of a float64
// near them, in a bounded length.
var decimalSyntax = regexp.MustCompile(`^-?[0-9]{1,19}(\.[0-9]{1,20})?$`)

// ParseDecimal reads plain decimal notation: no exponent, no plus sign, digits on both sides of a
// point, at most 19 before it and 20 after.
func ParseDecimal(s string) (Decimal, error) {
	if !decimalSyntax.MatchString(s) {
		return Decimal{}, ErrBadDecimal
	}
	digits, negative := strings.CutPrefix(s, "-")
	whole, fraction, _ := strings.Cut(digits, ".")
	whole, fraction = strings.TrimLeft(whole, "0"), strings.TrimRight(fraction, "0")
	if whole == "" && fraction == "" {
		return Decimal{}, nil
	}
	text := cmp.Or(whole, "0")
	if fraction != "" {
		text += "." + fraction
	}
	if negative {
		text = "-" + text
	}
	return Decimal{text}, nil
}

// String is the canonical form: no superfluous zero, no negative zero.
func (d Decimal) String() string { return cmp.Or(d.text, "0") }

// Cmp is -1, 0 or +1 as d is less than, equal to or greater than e.
func (d Decimal) Cmp(e Decimal) int { return d.rat().Cmp(e.rat()) }

func (d Decimal) rat() *big.Rat {
	r, ok := new(big.Rat).SetString(d.String())
	if !ok {
		panic("platform: not a canonical decimal: " + d.text)
	}
	return r
}

// MarshalText makes the number a string in JSON, which a client reads without rounding it.
func (d Decimal) MarshalText() ([]byte, error) { return []byte(d.String()), nil }

// Value binds the number as a numeric parameter.
func (d Decimal) Value() (driver.Value, error) { return d.String(), nil }

// Scan reads a numeric column selected as text. NULL is refused: a nullable column is declared
// *platform.Decimal.
func (d *Decimal) Scan(src any) (err error) {
	switch v := src.(type) {
	case string:
		*d, err = ParseDecimal(v)
	case []byte:
		*d, err = ParseDecimal(string(v))
	default:
		err = fmt.Errorf("platform: cannot scan %T into a Decimal", src)
	}
	return err
}
