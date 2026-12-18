package app_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/inventory"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/orders"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// Checkouts that race each other, and the cart, settle as the rules say, each loser refused for a
// reason the rules know (never an error of the database: a unique violation, a deadlock, a
// serialization failure), and the server detects no deadlock (the retrying Write would hide one).
func TestRacingCheckoutsSettleByTheRules(t *testing.T) {
	t.Parallel()
	s := shopIn(t, testpg.Fresh(t), nil) // a database of its own: it counts its deadlocks alone
	const racers = 12
	t.Run("races", func(t *testing.T) {
		// Twins of one request (a double submission, a retry racing the first): one order, placed
		// once, which every twin answers.
		t.Run("twins", func(t *testing.T) {
			t.Parallel()
			mug := s.items(t, "Twin mug", 5, 1000)[0]
			buyer := s.Party(t, "twin")
			r := request(t, "twin", s.put(t, buyer, mug, 2), "", eur(t, 2000))
			placed := make([]app.Placed, racers)
			errs := testpg.Together(racers, func(i int) (err error) {
				placed[i], err = s.a.Checkout(ctx, s.Tenant, buyer, r)
				return err
			})
			first := 0
			for i, err := range errs {
				if err != nil {
					t.Fatalf("a twin failed: %v", err)
				}
				if !placed[i].Replayed {
					first++
				}
				if placed[i].Order.ID != placed[0].Order.ID {
					t.Fatalf("twins answered orders %d and %d", placed[0].Order.ID,
						placed[i].Order.ID)
				}
			}
			if f := s.footprint(t, buyer, "twin"); first != 1 || f != (footprint{1, 1, 1, 0, 1}) {
				t.Fatalf("%d twins placed the order, which left %+v", first, f)
			}
		})
		// Requests that differ under one key (a coupon added in another tab, sent twice each): one
		// order, of the request that came first, which each of its twins answers; each rival is
		// refused KeyReused.
		t.Run("rivals under one key", func(t *testing.T) {
			t.Parallel()
			mug := s.items(t, "Rival mug", 5, 1000)[0]
			s.promotion(t, get(pricing.Percent(1000))(t), nil, "RIVAL", nil, 1)
			buyer := s.Party(t, "rival")
			rev := s.put(t, buyer, mug, 2)
			rivals := []orders.Request{request(t, "rival", rev, "", eur(t, 2000)),
				request(t, "rival", rev, "RIVAL", eur(t, 1800))}
			placed := make([]app.Placed, racers)
			errs := testpg.Together(racers, func(i int) (err error) {
				placed[i], err = s.a.Checkout(ctx, s.Tenant, buyer, rivals[i%2])
				return err
			})
			first := -1
			for i, err := range errs {
				if err == nil && !placed[i].Replayed {
					if first >= 0 {
						t.Fatalf("checkouts %d and %d both placed an order", first, i)
					}
					first = i
				}
			}
			if first < 0 {
				t.Fatalf("no checkout placed the order: %v", errs)
			}
			for i, err := range errs {
				twin := i%2 == first%2
				if twin && (err != nil || placed[i].Order.ID != placed[first].Order.ID) ||
					!twin && !errors.Is(err, orders.ErrKeyReused) {
					t.Fatalf("checkout %d (a twin of the first: %v): %v, %+v", i, twin, err,
						placed[i].Order)
				}
			}
			won := rivals[first%2]
			if total := placed[first].Order.TotalMinor; total != won.Due().Minor() {
				t.Fatalf("the order costs %d, its request agreed to %v", total, won.Due())
			}
			want := footprint{1, 1, 1, 0, 1}
			if won.Coupon() != nil {
				want.redemptions = 1
			}
			if f := s.footprint(t, buyer, "rival"); f != want {
				t.Fatalf("the rivals left %+v, want %+v", f, want)
			}
		})
		// Buyers of the last unit: one gets it.
		t.Run("the last unit", func(t *testing.T) {
			t.Parallel()
			last := s.items(t, "Last mug", 1, 1000)[0]
			wins := race(t, s, "last", func(buyer int64) orders.Request {
				return request(t, "k", s.put(t, buyer, last, 1), "", eur(t, 1000))
			}, inventory.OutOfStock)
			if wins != 1 {
				t.Fatalf("%d buyers got the last unit", wins)
			}
		})
		// Buyers of a coupon's last redemption: one gets it.
		t.Run("a coupon's last redemption", func(t *testing.T) {
			t.Parallel()
			mug := s.items(t, "Coupon mug", racers, 1000)[0]
			s.promotion(t, get(pricing.Percent(1000))(t), nil, "LAST", new(int64(1)), 1)
			wins := race(t, s, "coupon", func(buyer int64) orders.Request {
				return request(t, "k", s.put(t, buyer, mug, 1), "LAST", eur(t, 900))
			}, pricing.CouponUnavailable)
			if wins != 1 {
				t.Fatalf("%d buyers redeemed the last redemption", wins)
			}
		})
		// A change of the cart racing its checkout: either the checkout places the cart as the
		// buyer saw it and the change opens the next cart, or the change lands and the checkout is
		// refused; never an order of a cart the buyer did not see. Each buyer races their own
		// cart, all at once.
		t.Run("a change of the cart", func(t *testing.T) {
			t.Parallel()
			mug := s.items(t, "Changed mug", 10*racers, 1000)[0]
			buyers, requests := make([]int64, racers), make([]orders.Request, racers)
			for i := range racers {
				buyers[i] = s.Party(t, fmt.Sprint("changer ", i))
				requests[i] = request(t, "k", s.put(t, buyers[i], mug, 1), "", eur(t, 1000))
			}
			placed := make([]app.Placed, racers)
			errs := testpg.Together(2*racers, func(j int) (err error) {
				i := j / 2
				if j%2 == 0 {
					placed[i], err = s.a.Checkout(ctx, s.Tenant, buyers[i], requests[i])
					return err
				}
				_, err = s.a.PutInCart(ctx, s.Tenant, buyers[i], mug.listing, 2)
				return err
			})
			for i, buyer := range buyers {
				checkout, change := errs[2*i], errs[2*i+1]
				if change != nil {
					t.Fatalf("the change failed: %v", change)
				}
				cart := get(s.a.Cart(ctx, s.Tenant, buyer, nil))(t)
				switch {
				case checkout == nil:
					lines := get(s.a.Order(ctx, s.Tenant, buyer, placed[i].Order.PublicID))(t).Lines
					if lines[0].Quantity != 1 || cart.Cart.LineCount != 1 {
						t.Fatalf("placed %+v, and the next cart is %+v", lines, cart.Cart)
					}
				case refused(checkout) == orders.CartChanged:
					if cart.Lines[0].Quantity != 2 {
						t.Fatalf("the cart after a refused checkout: %+v", cart)
					}
				default:
					t.Fatalf("the checkout failed: %v", checkout)
				}
			}
		})
		// A line taken off sale while the checkout runs: a seller's transaction pauses it and
		// holds its stock item, so that the checkout passes its guards, waits for the item when
		// it reserves, and reads what the seller committed from there on. The placement finds
		// the line unorderable (and not held: the reservation read the cart without it), and the
		// checkout is refused and leaves nothing.
		t.Run("a line taken off sale during the checkout", func(t *testing.T) {
			t.Parallel()
			its := s.items(t, "Pausing mug", 10, 1000, 1001)
			buyer := s.Party(t, "pausing")
			r := request(t, "k", s.fill(t, buyer, cartLine{its[0], 1}, cartLine{its[1], 1}), "",
				eur(t, 2001))
			tx, pid := testpg.BeginScoped(t, s.DB(), s.Tenant, nil)
			for _, q := range []string{
				`UPDATE sellers.listings SET state = 'paused' WHERE id = $1`,
				`SELECT 1 FROM inventory.stock_items s JOIN sellers.listings l
					ON l.tenant_id = s.tenant_id AND l.variant_id = s.variant_id
					AND l.seller_id = s.seller_id
				WHERE l.id = $1 FOR UPDATE OF s`,
			} {
				if _, err := tx.Exec(q, its[1].listing); err != nil {
					t.Fatal(err)
				}
			}
			done := make(chan error, 1)
			go func() {
				_, err := s.a.Checkout(ctx, s.Tenant, buyer, r)
				done <- err
			}()
			testpg.WaitBlockedBy(t, s.DB(), pid, 1, done)
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := <-done; refused(err) != orders.Unorderable {
				t.Fatalf("a checkout of a line taken off sale under it: %v", err)
			}
			if f := s.footprint(t, buyer, "k"); f != (footprint{}) {
				t.Fatalf("the refusal left %+v", f)
			}
		})
	})
	s.db.SQL().Close()
	if n := s.d.Deadlocks(t, platform.RoleApp); n > 0 {
		t.Errorf("%d deadlocks detected by the server", n)
	}
}

// race runs the checkouts of racers buyers, each of a cart cart fills, at once, and returns how
// many were placed: the others must have been refused with lose.
func race(t *testing.T, s *shop, name string, cart func(buyer int64) orders.Request,
	lose any) (wins int) {
	t.Helper()
	const racers = 12
	buyers, requests := make([]int64, racers), make([]orders.Request, racers)
	for i := range racers {
		buyers[i] = s.Party(t, fmt.Sprint(name, " ", i))
		requests[i] = cart(buyers[i])
	}
	errs := testpg.Together(racers, func(i int) error {
		_, err := s.a.Checkout(ctx, s.Tenant, buyers[i], requests[i])
		return err
	})
	for i, err := range errs {
		switch {
		case err == nil:
			wins++
		case refused(err) != lose:
			t.Errorf("buyer %d failed with %v (SQLSTATE %s), want %v", i, err,
				platform.SQLState(err), lose)
		}
	}
	return wins
}
