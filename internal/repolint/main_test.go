// Package repolint_test checks the repository itself: the documentation, the CI workflow and its scripts, and
// rules over the test files of every module.
package repolint_test

import (
	"fmt"
	"os"
	"testing"
)

// Every check reads the repository by paths relative to its root, so the tests run from there.
func TestMain(m *testing.M) {
	err := os.Chdir("../..")
	if err == nil {
		_, err = os.Stat("docker-compose.yml")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "repolint: not at the repository root:", err)
		os.Exit(1)
	}
	m.Run()
}
