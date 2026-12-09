//go:build race

package ledger_test

import "os"

// raceReduced runs the single-goroutine random loops over fewer seeds: the race detector instruments the pure-Go SQLite
// (20-50x slower) and has nothing to find in one goroutine's statements; every seed runs without it (`make test-cover`)
// in the same gate. SQLGEN_RACE_FULL=1 (nightly) runs them all under it too.
var raceReduced = os.Getenv("SQLGEN_RACE_FULL") == ""
