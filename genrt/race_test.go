//go:build race

package genrt

import "os"

// raceReduced runs the single-goroutine property loops over fewer repetitions: the race detector instruments the
// pure-Go SQLite (20-50x slower) and has nothing to find in one goroutine's statements; the full loops run without
// it (`make test-cover`) in the same gate. SQLGEN_RACE_FULL=1 (nightly) runs them in full under it too.
var raceReduced = os.Getenv("SQLGEN_RACE_FULL") == ""
