//go:build race

package sqlgen_test

import "os"

// raceReduced runs the heavy single-goroutine property loops of this package over fewer repetitions. The race
// detector instruments the pure-Go SQLite, which makes every statement 20-50x slower, and repeating one goroutine's
// statements gives it nothing more to find: every mode of the loops still runs under it, and the full sweeps run
// without it (`make test-cover`) in the same gate. SQLGEN_RACE_FULL=1 (nightly) runs them in full under it too.
var raceReduced = os.Getenv("SQLGEN_RACE_FULL") == ""

// raceBuild reports whether the test binary runs under the race detector.
const raceBuild = true
