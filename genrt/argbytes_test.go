package genrt

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"
	"time"
)

// Named and wrapper types of the kinds a generated statement takes as arguments: the fixtures' own (PublicID is a
// [16]byte with a Valuer), and the shapes a user type can have.
type (
	abString   string
	abBytes    []byte
	abStrings  []string
	abPublicID [16]byte
	abJSONDoc  struct{ Raw []byte } // a Valuer whose Value() the estimate does not call
	abPair     struct {
		A string
		B *string
	}
	abDeepNest struct{ Next *abDeepNest }
)

func (abPublicID) Value() (driver.Value, error) { return "x", nil }
func (abJSONDoc) Value() (driver.Value, error)  { return nil, nil }

// The estimate is never below the data an argument carries, for every kind of argument the generator can emit (the
// fixtures' field types, nullable and named variants, containers of text), and not wildly above it.
func TestArgsBytesCoversEveryArgumentType(t *testing.T) {
	t.Parallel()
	big := strings.Repeat("x", 100_000)
	bigBytes := []byte(big)
	bigPtr := &big
	var nilStr *string
	var nilBytes *[]byte
	var nilTime *time.Time
	now := time.Now()
	cases := []struct {
		name   string
		v      any
		actual int // the bytes of text or data it carries (a number counts as its size)
	}{
		{"nil", nil, 0},
		{"bool", true, 1},
		{"int", 7, 8}, {"int8", int8(7), 1}, {"int16", int16(7), 2}, {"int32", int32(7), 4}, {"int64", int64(7), 8},
		{"uint8", uint8(7), 1}, {"uint64", uint64(7), 8}, {"float32", float32(1), 4}, {"float64", 1.5, 8},
		{"*int64", new(int64), 8}, {"*int32", new(int32), 4}, {"*float64", new(float64), 8},
		{"time.Time", now, 24}, {"*time.Time", &now, 24}, {"nil *time.Time", nilTime, 0},
		{"string", big, len(big)},
		{"[]byte", bigBytes, len(big)},
		{"json.RawMessage", json.RawMessage(bigBytes), len(big)},
		{"*string", bigPtr, len(big)},
		{"nil *string", nilStr, 0},
		{"*[]byte", &bigBytes, len(big)},
		{"nil *[]byte", nilBytes, 0},
		{"sql.NullString", sql.NullString{String: big, Valid: true}, len(big)},
		{"sql.NullInt64", sql.NullInt64{Int64: 1, Valid: true}, 9},
		{"sql.NullTime", sql.NullTime{Time: now, Valid: true}, 25},
		{"[]string", []string{big, big, "", big}, 3 * len(big)},
		{"[]int64", make([]int64, 1000), 8000},
		{"[]int32", make([]int32, 1000), 4000},
		{"[]float64", make([]float64, 1000), 8000},
		{"named string", abString(big), len(big)},
		{"*named string", abPtrTo(abString(big)), len(big)},
		{"named []byte", abBytes(bigBytes), len(big)},
		{"named []string", abStrings{big, big}, 2 * len(big)},
		{"[]uint8 array", [16]byte{1}, 16},
		{"public id (array with a Valuer)", abPublicID{1}, 16},
		{"Valuer holding data", abJSONDoc{Raw: bigBytes}, len(big)},
		{"*Valuer holding data", &abJSONDoc{Raw: bigBytes}, len(big)},
		{"[][]byte", [][]byte{bigBytes, bigBytes}, 2 * len(big)},
		{"*[]string", &[]string{big, big}, 2 * len(big)},
		{"[]*string", []*string{bigPtr, nil, bigPtr}, 2 * len(big)},
		{"[]sql.NullString", []sql.NullString{{String: big, Valid: true}, {}}, len(big)},
		{"map", map[string]string{"k": big}, len(big) + 1},
		{"struct", abPair{A: big, B: bigPtr}, 2 * len(big)},
		{"any holding string", any(big), len(big)},
		{"*any holding string", abPtrTo(any(big)), len(big)},
		{"[]any", []any{big, int64(1), bigBytes}, 2*len(big) + 8},
		{"complex", complex(1, 2), 16},
		{"struct holding a time", struct{ At time.Time }{now}, 24},
		{"[]int16", []int16{1, 2, 3}, 6},
	}
	for _, c := range cases {
		args := []any{c.v}
		got := ArgsBytes(args)
		if got < c.actual {
			t.Errorf("%s: estimate %d is below the %d bytes it carries", c.name, got, c.actual)
		}
		// no more than twice the data (numbers count 8 bytes each), a fixed floor for a value that cannot be
		// measured, and a few headers
		if limit := 2*c.actual + 2*opaqueBytes + 8*ArgBytes; got > limit {
			t.Errorf("%s: estimate %d for %d bytes is far above what it carries (limit %d)",
				c.name, got, c.actual, limit)
		}
		if got <= 0 {
			t.Errorf("%s: estimate %d, every value counts", c.name, got)
		}
		if one := valueBytes(c.v); one != got {
			t.Errorf("%s: valueBytes %d, ArgsBytes %d", c.name, one, got)
		}
	}
}

func abPtrTo[T any](v T) *T { return &v }

// What cannot be measured counts conservatively, never 8 bytes: a value nested deeper than the limit, a function,
// a channel.
func TestArgsBytesCountsWhatItCannotMeasureConservatively(t *testing.T) {
	t.Parallel()
	var deep *abDeepNest
	for range 2 * maxMeasureDepth {
		deep = &abDeepNest{Next: deep}
	}
	for name, v := range map[string]any{"too deep": deep, "func": func() {}, "chan": make(chan int)} {
		if got := ArgsBytes([]any{v}); got < opaqueBytes {
			t.Errorf("%s: estimate %d, want at least %d", name, got, opaqueBytes)
		}
	}
}

// The estimate of a list is the sum of its values', and of a random list of strings it is exact.
func TestArgsBytesIsAdditiveAndExact(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(5, 6))
	for range 200 {
		var args []any
		var strs []string
		want, sum := 0, 0
		for range 1 + r.IntN(20) {
			s := strings.Repeat("y", r.IntN(500))
			strs = append(strs, s)
			switch r.IntN(4) {
			case 0:
				args = append(args, s)
			case 1:
				args = append(args, &s)
			case 2:
				args = append(args, abString(s))
			default:
				args = append(args, sql.NullString{String: s, Valid: true})
			}
			want += ArgBytes + len(s)
		}
		for _, a := range args {
			sum += ArgsBytes([]any{a})
		}
		if got := ArgsBytes(args); got != want || sum != want {
			t.Fatalf("estimate %d (sum of each %d), want %d", got, sum, want)
		}
		if got := ArgsBytes([]any{strs}); got != ArgBytes+want {
			t.Fatalf("a []string of the same: %d, want %d", got, ArgBytes+want)
		}
	}
}

// The types most arguments have are measured without allocating, in the argument list and, for the fields of the rows
// a Stream buffers, one at a time.
//
//sqlgen:serial testing.AllocsPerRun counts the allocations of the whole process (and panics in a parallel test)
func TestArgsBytesDoesNotAllocateForCommonTypes(t *testing.T) {
	s, b := "some text", []byte("some bytes")
	now := time.Now()
	note := &s
	args := []any{int64(1), 2.5, true, s, b, note, &now, now, []string{s, s}, []int64{1, 2}, sql.NullString{String: s}}
	if n := testing.AllocsPerRun(100, func() { _ = ArgsBytes(args) }); n != 0 {
		t.Errorf("ArgsBytes allocates %.0f times", n)
	}
	var sink int
	strs, nullInt := []string{s}, sql.NullInt64{}
	if n := testing.AllocsPerRun(100, func() {
		sink += ValueBytes(int64(3)) + ValueBytes(s) + ValueBytes(b) + ValueBytes(note) + ValueBytes(now) +
			ValueBytes(&now) + ValueBytes(strs) + ValueBytes(nullInt)
	}); n != 0 {
		t.Errorf("ValueBytes allocates %.0f times", n)
	}
	_ = sink
}

// The generic form, for the fields of the rows a Stream buffers, measures what the list form does, and a value that
// is not there counts like a missing one.
func TestValueBytesMatchesTheListForm(t *testing.T) {
	t.Parallel()
	big := strings.Repeat("z", 1000)
	if got := ValueBytes(abString(big)); got != ArgBytes+len(big) {
		t.Errorf("named string: %d", got)
	}
	if got := ValueBytes(abStrings{big, big}); got != ArgsBytes([]any{abStrings{big, big}}) {
		t.Errorf("named slice: %d", got)
	}
	if got := ValueBytes[any](nil); got != ArgBytes {
		t.Errorf("nil: %d", got)
	}
	if got := reflectBytes(reflect.Value{}, 0); got != ArgBytes {
		t.Errorf("invalid value: %d", got)
	}
}
