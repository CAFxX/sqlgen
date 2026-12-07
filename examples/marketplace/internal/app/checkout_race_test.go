package app_test

import (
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
			r := request(t, "twin", s.put(t, buyer, mug, 2), "")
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
			if f := s.footprint(t, buyer, "twin"); first != 1 || f != (footprint{1, 1, 0}) {
				t.Fatalf("%d twins placed the order, which left %+v", first, f)
			}
		})
		// Buyers of the last unit: one gets it.
		t.Run("the last unit", func(t *testing.T) {
			t.Parallel()
			last := s.items(t, "Last mug", 1, 1000)[0]
			wins := race(t, s, "last", func(buyer int64) orders.Request {
				return request(t, "k", s.put(t, buyer, last, 1), "")
			}, inventory.OutOfStock)
			if wins != 1 {
				t.Fatalf("%d buyers got the last unit", wins)
			}
		})
		// Buyers of a coupon's last redemption: one gets it.
		t.Run("a coupon's last redemption", func(t *testing.T) {
			t.Parallel()
			mug := s.items(t, "Coupon mug", racers, 1000)[0]
			s.promotion(t, get(pricing.Percent(1000))(t), nil, "LAST", ptr[int64](1), 1)
			wins := race(t, s, "coupon", func(buyer int64) orders.Request {
				return request(t, "k", s.put(t, buyer, mug, 1), "LAST")
			}, pricing.CouponUnavailable)
			if wins != 1 {
				t.Fatalf("%d buyers redeemed the last redemption", wins)
			}
		})
		// A change of the cart racing its checkout: either the checkout places the cart as the
		// buyer saw it and the change opens the next cart, or the change lands and the checkout is
		// refused; never an order of a cart the buyer did not see.
		t.Run("a change of the cart", func(t *testing.T) {
			t.Parallel()
			mug := s.items(t, "Changed mug", 10*racers, 1000)[0]
			for i := range racers {
				buyer := s.Party(t, fmt.Sprint("changer ", i))
				r := request(t, "k", s.put(t, buyer, mug, 1), "")
				var placed app.Placed
				errs := testpg.Together(2, func(j int) (err error) {
					if j == 0 {
						placed, err = s.a.Checkout(ctx, s.Tenant, buyer, r)
						return err
					}
					_, err = s.a.PutInCart(ctx, s.Tenant, buyer, mug.listing, 2)
					return err
				})
				if errs[1] != nil {
					t.Fatalf("the change failed: %v", errs[1])
				}
				cart := get(s.a.Cart(ctx, s.Tenant, buyer))(t)
				switch {
				case errs[0] == nil:
					lines := get(s.a.Order(ctx, s.Tenant, buyer, placed.Order.PublicID))(t).Lines
					if lines[0].Quantity != 1 || cart.Cart.LineCount != 1 {
						t.Fatalf("placed %+v, and the next cart is %+v", lines, cart.Cart)
					}
				case refused(errs[0]) == orders.CartChanged:
					if cart.Lines[0].Quantity != 2 {
						t.Fatalf("the cart after a refused checkout: %+v", cart)
					}
				default:
					t.Fatalf("the checkout failed: %v", errs[0])
				}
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
