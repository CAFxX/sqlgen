package platform

import (
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
)

// PublicID is how an entity is named outside the application: a UUID the database generates
// (uuidv7(), so ids sort by creation), unique per marketplace. The bigint primary keys never leave
// the application, so they can be neither guessed nor counted from the outside.
//
// The zero value is the nil UUID, which names nothing.
type PublicID [16]byte

// ErrBadPublicID is the error of text that is not a UUID in its canonical 36-character form.
var ErrBadPublicID = errors.New("not a public id (want xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx)")

// ParsePublicID reads the canonical text form, in either letter case.
func ParsePublicID(s string) (PublicID, error) {
	var id PublicID
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return PublicID{}, ErrBadPublicID
	}
	digits := s[0:8] + s[9:13] + s[14:18] + s[19:23] + s[24:]
	if _, err := hex.Decode(id[:], []byte(digits)); err != nil {
		return PublicID{}, ErrBadPublicID
	}
	return id, nil
}

// String is the canonical lower-case form.
func (id PublicID) String() string {
	var b [36]byte
	hex.Encode(b[0:8], id[0:4])
	hex.Encode(b[9:13], id[4:6])
	hex.Encode(b[14:18], id[6:8])
	hex.Encode(b[19:23], id[8:10])
	hex.Encode(b[24:], id[10:])
	b[8], b[13], b[18], b[23] = '-', '-', '-', '-'
	return string(b[:])
}

// MarshalText and UnmarshalText make the id a string in JSON.
func (id PublicID) MarshalText() ([]byte, error) { return []byte(id.String()), nil }

func (id *PublicID) UnmarshalText(b []byte) (err error) {
	*id, err = ParsePublicID(string(b))
	return err
}

// Value binds the id as a uuid parameter.
func (id PublicID) Value() (driver.Value, error) { return id.String(), nil }

// Scan reads a uuid column. NULL is refused: a nullable column is declared *platform.PublicID.
func (id *PublicID) Scan(src any) (err error) {
	switch v := src.(type) {
	case string:
		*id, err = ParsePublicID(v)
	case []byte:
		*id, err = ParsePublicID(string(v))
	default:
		err = fmt.Errorf("platform: cannot scan %T into a PublicID", src)
	}
	return err
}
