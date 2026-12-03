//go:build race

package integration

import "os"

// raceReduced runs the single-goroutine differential suites on the in-process SQLite over fewer cases. The race
// detector instruments the pure-Go SQLite, which makes every statement 20-50x slower; every suite still runs under
// it, the concurrent and transaction ones in full, the full counts run without it (`make test-fuzz-sqlite`) in the same
// gate, and the server engines are not reduced. SQLGEN_RACE_FULL=1 (nightly) runs the full counts under it too.
var raceReduced = os.Getenv("SQLGEN_RACE_FULL") == ""
