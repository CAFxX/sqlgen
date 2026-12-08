package fulfillment

import (
	"slices"
	"strings"
	"testing"
)

// A shipment ends once: awaiting ships or is canceled, shipped is delivered, and nothing else.
func TestTransitions(t *testing.T) {
	t.Parallel()
	all := []Status{Awaiting, Shipped, Delivered, Canceled}
	may := map[Status][]Status{Awaiting: {Shipped, Canceled}, Shipped: {Delivered}}
	for _, from := range all {
		for _, to := range all {
			if got := from.CanBecome(to); got != slices.Contains(may[from], to) {
				t.Errorf("%s may become %s: %v", from, to, got)
			}
		}
	}
	for _, to := range []Status{Shipped, Delivered, Canceled} {
		got := predecessors(to)
		if len(got) != 1 || !Status(got[0]).CanBecome(to) {
			t.Errorf("before %s: %v", to, got)
		}
	}
}

func TestTrackingIsParsedAtTheBoundary(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("é", MaxCarrierLength)
	number := strings.Repeat("9", MaxTrackingLength)
	for _, ok := range [][2]string{{"x", "1"}, {long, number}, {"Post NL", "3S ABC/1"}} {
		got, err := NewTracking(ok[0], ok[1])
		if err != nil || got.carrier != ok[0] || got.number != ok[1] {
			t.Errorf("%q: %+v, %v", ok, got, err)
		}
	}
	for _, bad := range [][2]string{{"", "1"}, {"x", ""}, {long + "é", "1"}, {"x", number + "9"},
		{"x\x00", "1"}, {"x", "\xff"}} {
		if got, err := NewTracking(bad[0], bad[1]); err == nil {
			t.Errorf("%q accepted: %+v", bad, got)
		}
	}
}
