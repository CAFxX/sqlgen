package app

import (
	"errors"
	"math/bits"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// rows counts the rows the pages of an isolation's test did.
type rows int

func (r rows) plus(s rows) rows { return r + s }

// isolating is an isolation of rows 0 to n-1 whose page of only does what does (nil: each row of
// only) or fails with fails' error; it counts its pages and keeps what it left out and told.
type isolating struct {
	fails func(only []int) error
	does  func(only []int) rows
	pages int
	left  []int
	told  []Finding
}

func (i *isolating) isolate(n int, failed error) (rows, error) {
	all := make([]int, n)
	for r := range all {
		all[r] = r
	}
	return isolation[int, rows]{
		page: func(only []int) (rows, error) {
			i.pages++
			if err := i.fails(only); err != nil {
				return 0, err
			}
			if i.does != nil {
				return i.does(only), nil
			}
			return rows(len(only)), nil
		},
		leave:   func(r int) { i.left = append(i.left, r) },
		leftOut: func() int { return len(i.left) },
		tell:    func(r int, err error) Finding { return Finding{Seller: int64(r), Err: err} },
		found:   func(f Finding) { i.told = append(i.told, f) },
	}.isolate(all, failed)
}

// failing fails a page that holds any of bad, with err.
func failing(bad []int, err error) func([]int) error {
	return func(only []int) error {
		for _, r := range only {
			if slices.Contains(bad, r) {
				return err
			}
		}
		return nil
	}
}

var (
	refusedRow = &pgconn.PgError{Code: "23505"}
	heldRow    = &pgconn.PgError{Code: "55P03"}
)

// Each row that fails alone, and only those, is left out and told; the others are done; it takes
// at most about 2 log2(2n) pages for each such row.
func TestAnIsolationLeavesOutExactlyTheRowsThatFailAlone(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(1, 2))
	for range 500 {
		n := 1 + r.IntN(200)
		bad := r.Perm(n)[:1+r.IntN(min(n, maxLeftOut))]
		slices.Sort(bad)
		cause := refusedRow
		if r.IntN(2) == 0 {
			cause = heldRow
		}
		i := &isolating{fails: failing(bad, cause)}
		done, err := i.isolate(n, cause)
		if err != nil || int(done) != n-len(bad) || !slices.Equal(i.left, bad) ||
			len(i.told) != len(bad) {
			t.Fatalf("%d rows, %v bad: did %d, left %v, told %d, %v", n, bad, done, i.left,
				len(i.told), err)
		}
		for k, f := range i.told {
			if f.Seller != int64(bad[k]) || !errors.Is(f.Err, cause) ||
				errors.Is(f.Err, ErrHeld) != (cause == heldRow) {
				t.Fatalf("told %+v of %d, for %v", f, bad[k], cause)
			}
		}
		if most := 2 * len(bad) * bits.Len(uint(2*n)); i.pages > most {
			t.Fatalf("%d rows, %d bad: %d pages, more than %d", n, len(bad), i.pages, most)
		}
	}
}

// What a page that failed cannot be taken apart into is the error of the isolation: no row left
// (errGone), rows that fail together and not alone (but when it met another transaction, which
// has let go), more than maxLeftOut rows, or a half that fails for no row.
func TestAnIsolationFailsWhatItCannotTakeApart(t *testing.T) {
	t.Parallel()
	nothing := func([]int) rows { return 0 }
	together := func(only []int) error {
		if len(only) > 1 {
			return refusedRow
		}
		return nil
	}
	every := func([]int) error { return refusedRow }
	down := errors.New("down")
	for _, c := range []struct {
		name   string
		n      int
		failed error
		i      isolating
		done   rows
		want   string // the error's text, or "" for none
		left   int
	}{
		{"no row left", 0, refusedRow, isolating{fails: every}, 0, "what failed is gone", 0},
		{"refused together", 4, refusedRow, isolating{fails: together, does: nothing}, 0,
			"none of its rows alone (4)", 0},
		{"refused together, did some", 4, refusedRow, isolating{fails: together}, 4, "", 0},
		{"held, let go", 4, heldRow, isolating{fails: failing(nil, nil), does: nothing}, 0, "",
			0},
		{"more than it leaves out", maxLeftOut + 1, refusedRow, isolating{fails: every}, 0,
			"64 rows left out, and another", maxLeftOut},
		{"a half fails for no row", 4, refusedRow,
			isolating{fails: func([]int) error { return down }}, 0, "down", 0},
	} {
		done, err := c.i.isolate(c.n, c.failed)
		if done != c.done || len(c.i.left) != c.left || (err == nil) != (c.want == "") ||
			err != nil && !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: did %d, left %d, %v; want %d, %d, %q", c.name, done, len(c.i.left), err,
				c.done, c.left, c.want)
		}
	}
}
