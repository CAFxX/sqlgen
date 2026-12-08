package genrt

import (
	"fmt"
	"testing"
	"time"
)

// A transaction remembers the latest maxOwnErrors errors of its own statements and no more: a callback that
// carries on past failures and returns one of them gets a retry when it is among those, and not for one that has
// been forgotten.
func TestRetryRemembersTheLatestOwnErrors(t *testing.T) {
	t.Parallel()
	const failures = maxOwnErrors + 5
	onEveryLane(t, func(t *testing.T, lane scopeLane) {
		for _, returned := range []int{0, failures - maxOwnErrors - 1, failures - maxOwnErrors, failures - maxOwnErrors + 1, failures - 1} {
			cfg := &mockDriverConfig{}
			db, cache := newWireTxDB(t, cfg)
			attempts := 0
			var want error
			err := lane.inTx(db, cache, []TxOption{WithTxRetry(TxRetryPolicy{MaxRetries: 1, BaseDelay: time.Nanosecond, MaxDelay: time.Nanosecond})},
				func(tc *TxStmtCache) error {
					if attempts++; attempts > 1 {
						return nil
					}
					for i := range failures {
						// transient by its text alone, so only its being the transaction's own can ask for a retry
						cfg.failExec = fmt.Errorf("database is locked (%d)", i)
						if err := scopeExec(cache, db, tc, EngineMySQL); err == nil {
							t.Fatal("the statement did not fail")
						} else if i == returned {
							want = err
						}
					}
					cfg.failExec = nil
					return want
				})
			remembered := returned >= failures-maxOwnErrors
			if retried := attempts == 2; retried != remembered || retried != (err == nil) {
				t.Errorf("returning failure %d of %d: %d attempts, err = %v; want a retry: %v", returned, failures, attempts, err, remembered)
			}
		}
	})
}
