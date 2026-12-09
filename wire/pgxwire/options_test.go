package pgxwire_test

import (
	"testing"
	"time"

	"github.com/CAFxX/sqlgen/wire/pgxwire"
)

func TestWithPingAfterIdleRejectsANegativeDuration(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
	}()
	pgxwire.WithPingAfterIdle(-time.Nanosecond)
}
