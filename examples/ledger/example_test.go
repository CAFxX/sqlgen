package ledger_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/CAFxX/sqlgen/examples/ledger"
	"github.com/CAFxX/sqlgen/runtime"
	_ "modernc.org/sqlite"
)

// openLedger is a ledger on a new in-memory database, with two accounts of organization 1.
func openLedger() (*sql.DB, *ledger.Service) {
	db, err := sql.Open("sqlite", ":memory:")
	check(err)
	db.SetMaxOpenConns(1) // every connection to :memory: would be a database of its own
	_, err = db.Exec(ledger.SchemaDDL)
	check(err)
	s := ledger.NewService(db)
	check(s.OpenAccount(context.Background(), 1, 10, 1000))
	check(s.OpenAccount(context.Background(), 1, 20, 500))
	return db, s
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func printBalances(s *ledger.Service, ids ...int64) {
	var out []string
	for _, id := range ids {
		a, err := s.Account(context.Background(), 1, id)
		check(err)
		out = append(out, fmt.Sprintf("#%d %d %s", a.ID, a.BalanceCents, a.Status))
	}
	fmt.Println("  ", strings.Join(out, ", "))
}

func ExampleService_Transfer() {
	ctx := context.Background()
	db, s := openLedger()
	defer db.Close()
	defer s.Close()

	rent := ledger.Transfer{Key: "rent", OrgID: 1, From: 10, To: 20, AmountCents: 300}
	moved, err := s.Transfer(ctx, rent)
	fmt.Println("rent: moved", moved, err)
	printBalances(s, 10, 20)

	// The same key again is recognised as a replay, and nothing moves.
	_, err = s.Transfer(ctx, rent)
	fmt.Println("rent again:", errors.Is(err, ledger.ErrKeyUsed))

	// More than the sender has: no error and no movement, but the refusal is recorded.
	car := ledger.Transfer{Key: "car", OrgID: 1, From: 10, To: 20, AmountCents: 5000}
	moved, err = s.Transfer(ctx, car)
	var refusals int
	check(db.QueryRow("SELECT COUNT(*) FROM transfers WHERE refused = 1").Scan(&refusals))
	fmt.Println("car: moved", moved, err, "- refusals recorded:", refusals)

	// A refusal spends its key as well: to try again, submit under a new one.
	_, err = s.Transfer(ctx, car)
	fmt.Println("car again:", err)

	// An account that does not exist fails the assertion on the read.
	typo := ledger.Transfer{Key: "typo", OrgID: 1, From: 10, To: 99, AmountCents: 1}
	_, err = s.Transfer(ctx, typo)
	fmt.Println("unknown account:", errors.Is(err, runtime.ErrAssertionFailed))

	check(s.Freeze(ctx, 1, 20))
	gift := ledger.Transfer{Key: "gift", OrgID: 1, From: 10, To: 20, AmountCents: 1}
	_, err = s.Transfer(ctx, gift)
	fmt.Println("to a frozen account:", err)
	// A replay is told apart before the accounts' status and balances are looked at.
	_, err = s.Transfer(ctx, rent)
	fmt.Println("rent, once more:", errors.Is(err, ledger.ErrKeyUsed))
	printBalances(s, 10, 20)

	// Output:
	// rent: moved true <nil>
	//    #10 700 active, #20 800 active
	// rent again: true
	// car: moved false <nil> - refusals recorded: 1
	// car again: ledger: this idempotency key has already been used
	// unknown account: true
	// to a frozen account: ledger: account is frozen
	// rent, once more: true
	//    #10 700 active, #20 800 frozen
}

func ExampleService_Sweep() {
	ctx := context.Background()
	db, s := openLedger()
	defer db.Close()
	defer s.Close()

	cents, err := s.Sweep(ctx, 1, 10, 20, "close-10")
	fmt.Println("swept", cents, err)
	cents, err = s.Sweep(ctx, 1, 10, 20, "close-10-again")
	fmt.Println("nothing left to sweep:", cents, err)
	// Money arrives, and the first sweep is submitted again: a replay, which takes none of it.
	back := ledger.Transfer{Key: "back", OrgID: 1, From: 20, To: 10, AmountCents: 5}
	_, err = s.Transfer(ctx, back)
	check(err)
	_, err = s.Sweep(ctx, 1, 10, 20, "close-10")
	fmt.Println("replayed:", errors.Is(err, ledger.ErrKeyUsed))
	printBalances(s, 10, 20)

	// Sweep checks neither the receiver's room nor its status: the guard of Credit does. The
	// debit that ran before it in the same transaction is rolled back.
	check(s.OpenAccount(ctx, 1, 30, math.MaxInt64-100))
	_, err = s.Sweep(ctx, 1, 20, 30, "overflow")
	fmt.Println("receiver would overflow:", errors.Is(err, runtime.ErrAssertionFailed))
	check(s.Freeze(ctx, 1, 10))
	_, err = s.Sweep(ctx, 1, 20, 10, "frozen")
	fmt.Println("receiver is frozen:", errors.Is(err, runtime.ErrAssertionFailed))
	printBalances(s, 20)

	_, err = s.Sweep(ctx, 1, 20, 20, "self")
	fmt.Println(err)

	// Output:
	// swept 1000 <nil>
	// nothing left to sweep: 0 <nil>
	// replayed: true
	//    #10 5 active, #20 1495 active
	// receiver would overflow: true
	// receiver is frozen: true
	//    #20 1495 active
	// ledger: a transfer needs a key, two accounts, an amount > 0
}
