package pgxwire

import "strings"

// A pipeline reads every result in the text format, where the plain pgx driver reads numbers, times and
// bytea in the binary one. The session settings that change what that text says are therefore pinned in a
// batch, from its first statement that returns rows on, with no extra round-trip:
//
//   - extra_float_digits: at 0 or below floats are rounded to 15 (6) digits; 3 is the shortest exact form.
//     The server does not report it, so it is always set.
//   - bytea_output: only hex is read (escape, and CockroachDB's base64, are not); not reported either.
//   - DateStyle: only ISO output is read. The server reports it, so it is set only when it differs; setting
//     the output style alone leaves the day / month order of input as it was.
//
// In a transaction the batch begins, SET LOCAL ends with it. In a transaction of the caller's the settings
// are saved first and restored by the same batch (and by the rollback to a savepoint after a failed guard).
type pins struct {
	set           []string
	save, restore string // used in a transaction of the caller's
}

const (
	pinFloats = "SET LOCAL extra_float_digits = 3"
	pinBytea  = "SET LOCAL bytea_output = 'hex'"
	pinDates  = "SET LOCAL DateStyle = 'ISO'"

	savePins = "SELECT pg_catalog.set_config('sqlgen.efd', pg_catalog.current_setting('extra_float_digits'), true), " +
		"pg_catalog.set_config('sqlgen.bytea', pg_catalog.current_setting('bytea_output'), true)"
	restorePins = "SELECT pg_catalog.set_config('extra_float_digits', pg_catalog.current_setting('sqlgen.efd'), true), " +
		"pg_catalog.set_config('bytea_output', pg_catalog.current_setting('sqlgen.bytea'), true)"
	saveDates    = ", pg_catalog.set_config('sqlgen.datestyle', pg_catalog.current_setting('DateStyle'), true)"
	restoreDates = ", pg_catalog.set_config('DateStyle', pg_catalog.current_setting('sqlgen.datestyle'), true)"
)

var (
	isoPins   = pins{set: []string{pinFloats, pinBytea}, save: savePins, restore: restorePins}
	otherPins = pins{set: []string{pinFloats, pinBytea, pinDates}, save: savePins + saveDates, restore: restorePins + restoreDates}
)

// pinsFor returns the settings to pin given the DateStyle the server reported ("" when it reports none).
func pinsFor(dateStyle string) pins {
	if dateStyle == "" || strings.HasPrefix(dateStyle, "ISO") {
		return isoPins
	}
	return otherPins
}
