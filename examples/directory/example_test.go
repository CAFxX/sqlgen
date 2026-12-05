package directory_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/CAFxX/sqlgen/examples/directory"
	"github.com/CAFxX/sqlgen/runtime"
	_ "modernc.org/sqlite"
)

// openDirectory is a directory on a new in-memory database.
func openDirectory() (*sql.DB, *directory.Service) {
	db, err := sql.Open("sqlite", ":memory:")
	check(err)
	db.SetMaxOpenConns(1) // every connection to :memory: would be a database of its own
	_, err = db.Exec(directory.SchemaDDL)
	check(err)
	_, err = db.Exec(`INSERT INTO members (id, org_id, name, email, role, status, joined_at) VALUES
		(1, 7, 'Ada',    'ada@example.com',    'admin',  'active',   100),
		(2, 7, 'Barbara','barbara@example.com','editor', 'active',   200),
		(3, 7, 'Edsger', 'edsger@example.com', 'editor', 'invited',  300),
		(4, 7, 'Grace',  'grace@example.com',  'editor', 'active',   400),
		(5, 7, 'Ken',    'ken@example.com',    'viewer', 'disabled', 500),
		(6, 7, 'Tony',   'tony@example.com',   'editor', 'active',   600),
		(7, 8, 'Zed',    'zed@example.org',    'editor', 'active',   700)`)
	check(err)
	return db, directory.NewService(db)
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}

// Filters are optional and combine; pages follow each other by cursor.
func ExampleService_Search() {
	ctx := context.Background()
	db, s := openDirectory()
	defer db.Close()
	defer s.Close()

	search := directory.Search{
		OrgID: 7, Role: "editor", Statuses: []string{"active", "invited"}, Size: 2,
	}
	for number := 1; ; number++ {
		page, err := s.Search(ctx, search)
		check(err)
		fmt.Print("page ", number, ":")
		for _, m := range page.Members {
			fmt.Print(" ", m.Name)
		}
		fmt.Println()
		if !page.More {
			break
		}
		search.After = page.Next
		// A member who joins ahead of the cursor does not shift the next page, as OFFSET would.
		if number == 1 {
			_, err = db.Exec(`INSERT INTO members
				VALUES (8, 7, 'Alan', 'alan@example.com', 'editor', 'active', 800)`)
			check(err)
		}
	}

	// Output:
	// page 1: Barbara Edsger
	// page 2: Grace Tony
}

// The caller chooses the order and the columns to read.
func ExampleService_Search_orderAndColumns() {
	ctx := context.Background()
	db, s := openDirectory()
	defer db.Close()
	defer s.Close()

	newest := directory.SearchMembersOrderOf(directory.SearchMembersOrderByJoinedAt.Desc())
	page, err := s.Search(ctx, directory.Search{
		OrgID: 7, JoinedSince: 400, Order: newest, Size: 10,
		Columns: directory.SearchMembersColEmail,
	})
	check(err)
	for _, m := range page.Members {
		// Role was not selected, so it is zero; the sort columns are read whatever the mask says.
		fmt.Printf("%s %s joined=%d id=%d role=%q\n", m.Email, m.Name, m.JoinedAt, m.ID, m.Role)
	}

	// Output:
	// tony@example.com Tony joined=600 id=6 role=""
	// ken@example.com Ken joined=500 id=5 role=""
	// grace@example.com Grace joined=400 id=4 role=""
}

// What cannot be answered as asked is an error, not a different answer.
func ExampleService_Search_refused() {
	ctx := context.Background()
	db, s := openDirectory()
	defer db.Close()
	defer s.Close()

	first, err := s.Search(ctx, directory.Search{OrgID: 7, Size: 2})
	check(err)
	byAge := directory.SearchMembersOrderOf(directory.SearchMembersOrderByJoinedAt.Asc())
	_, err = s.Search(ctx, directory.Search{OrgID: 7, Size: 2, Order: byAge, After: first.Next})
	fmt.Println("cursor of another order:", errors.Is(err, runtime.ErrInvalidArgument))

	_, err = s.Search(ctx, directory.Search{OrgID: 7, Size: 2, Statuses: []string{}})
	fmt.Println("no status at all:", errors.Is(err, runtime.ErrEmptySliceParam))

	_, err = s.Search(ctx, directory.Search{OrgID: 7})
	fmt.Println(err)

	// Output:
	// cursor of another order: true
	// no status at all: true
	// directory: page size must be between 1 and 100
}
