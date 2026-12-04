//go:build race

package crosspkg_test

import "os"

// raceReduced: see race_test.go of the root package.
var raceReduced = os.Getenv("SQLGEN_RACE_FULL") == ""
