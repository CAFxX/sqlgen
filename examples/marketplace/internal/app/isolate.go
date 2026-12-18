package app

import (
	"errors"
	"fmt"
	"strings"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// maxLeftOut bounds the rows a run of a marketplace (a sweep, a payout run) leaves out, refused or
// held: past it, what fails is not a row but the marketplace's run.
const maxLeftOut = 64

// ErrHeld is the error of a finding of a row a run left to the next for another transaction (a
// lock held past RunLockWait, or a deadlock its retries met again).
var ErrHeld = errors.New("app: held by another transaction")

// errGone is the error of an isolation when nothing of what failed is left: a run beside this one
// took it.
var errGone = errors.New("app: what failed is gone")

// errNoneAlone is the error of an isolation of a page in which no row is done or fails alone.
var errNoneAlone = errors.New("app: a page failed, and none of its rows alone")

// tally is what a page of a run did: pages add up, and a page that did nothing is the zero value.
type tally[D any] interface {
	comparable
	plus(D) D
}

// isolation takes apart a page of a run of a marketplace that failed for a row (isolable). The
// run's pick narrowed to some of its rows (R) is a page of its own, which does D; a row can be left
// out of the pick from then on.
type isolation[R any, D tally[D]] struct {
	page    func(only []R) (D, error) // one pipeline of the pick narrowed to only
	leave   func(R)                   // leaves the row out of the pick
	leftOut func() int                // how many rows the pick leaves out
	tell    func(R, error) Finding    // the finding of a row left out, for its error
	found   func(Finding)
}

// isolate is the error path of a page that failed (failed): rows is what it would take, as it
// stands, read since, which it runs in halves (split). Each row that fails alone is left out of
// the pick and told to found. A page with no row left is errGone; one in which no row is done or
// fails alone did not fail for a row (errNoneAlone), but when it met another transaction, which
// has let go since: then the run takes the page again, as often as its pages allow.
func (iso isolation[R, D]) isolate(rows []R, failed error) (D, error) {
	var none D
	if len(rows) == 0 {
		return none, errGone
	}
	left := iso.leftOut()
	done, err := iso.split(rows)
	if err == nil && done == none && iso.leftOut() == left && !held(failed) {
		err = fmt.Errorf("%w (%d): %w", errNoneAlone, len(rows), failed)
	}
	return done, err
}

// split runs each half of rows as a page of its own, and splits again a half that fails for a
// row, down to one row, which is left out.
func (iso isolation[R, D]) split(rows []R) (done D, err error) {
	for _, half := range [][]R{rows[:len(rows)/2], rows[len(rows)/2:]} {
		if len(half) == 0 {
			continue
		}
		d, err := iso.page(half)
		switch {
		case err == nil:
		case !isolable(err):
			return done, err
		case len(half) == 1 && iso.leftOut() == maxLeftOut:
			return done, fmt.Errorf("app: %d rows left out, and another: %w", maxLeftOut, err)
		case len(half) == 1:
			iso.leave(half[0])
			if held(err) {
				err = fmt.Errorf("%w: %w", ErrHeld, err)
			}
			iso.found(iso.tell(half[0], err))
			err = nil
		default:
			d, err = iso.split(half)
		}
		done = done.plus(d)
		if err != nil {
			return done, err
		}
	}
	return done, nil
}

// isolable reports that a pipeline of a run failed for a row of it: the database refused it for
// what it holds (a check of the application's, a constraint, a value out of range), or it met
// another transaction (held); not that it could not run.
func isolable(err error) bool {
	state := platform.SQLState(err)
	return platform.AssertionLabel(err) != "" || held(err) ||
		strings.HasPrefix(state, "22") || strings.HasPrefix(state, "23")
}

// held reports that a pipeline met another transaction: a lock waited for past lock_timeout
// (WaitForLocks), or a deadlock, at every attempt of Write.
func held(err error) bool {
	switch platform.SQLState(err) {
	case "55P03", "40P01":
		return true
	}
	return false
}
