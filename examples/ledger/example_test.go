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
	check(s.OpenAccounts(context.Background(), []ledger.NewAccount{
		{OrgID: 1, ID: 10, BalanceCents: 1000},
		{OrgID: 1, ID: 20, BalanceCents: 500},
	}))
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

	// The same key again: the receipt's primary key refuses it, and the debit and credit roll back.
	_, err = s.Transfer(ctx, rent)
	fmt.Println("rent again: refused", strings.Contains(err.Error(), "transfers.idempotency_key"))

	// More than the sender has: no error and no movement, but the refusal is recorded.
	car := ledger.Transfer{Key: "car", OrgID: 1, From: 10, To: 20, AmountCents: 5000}
	moved, err = s.Transfer(ctx, car)
	var rejections int
	check(db.QueryRow("SELECT COUNT(*) FROM rejections").Scan(&rejections))
	fmt.Println("car: moved", moved, err, "- rejections recorded:", rejections)

	// An account that does not exist fails the assertion on the read.
	typo := ledger.Transfer{Key: "typo", OrgID: 1, From: 10, To: 99, AmountCents: 1}
	_, err = s.Transfer(ctx, typo)
	fmt.Println("unknown account:", errors.Is(err, runtime.ErrAssertionFailed))

	check(s.Freeze(ctx, 1, 20))
	gift := ledger.Transfer{Key: "gift", OrgID: 1, From: 10, To: 20, AmountCents: 1}
	_, err = s.Transfer(ctx, gift)
	fmt.Println("to a frozen account:", err)
	printBalances(s, 10, 20)

	// Output:
	// rent: moved true <nil>
	//    #10 700 active, #20 800 active
	// rent again: refused true
	// car: moved false <nil> - rejections recorded: 1
	// unknown account: true
	// to a frozen account: ledger: account is frozen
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
	printBalances(s, 10, 20)

	// Sweep checks neither the receiver's room nor its status: the guard of Credit does. The
	// debit that ran before it in the same transaction is rolled back.
	full := ledger.NewAccount{OrgID: 1, ID: 30, BalanceCents: math.MaxInt64 - 100}
	check(s.OpenAccounts(ctx, []ledger.NewAccount{full}))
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
	//    #10 0 active, #20 1500 active
	// receiver would overflow: true
	// receiver is frozen: true
	//    #20 1500 active
	// ledger: a transfer needs a positive amount and two accounts
}
