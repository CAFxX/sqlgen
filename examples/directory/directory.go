//go:generate go run ../../cmd/sqlgen -config sqlgen.yaml

// Package directory is an example of sqlgen: the member directory of a multi-tenant application,
// searched with optional filters, sorted as the caller asks and read page by page. The SQL is in
// sqlgen.yaml, the table in schema.sql, and this file turns a Search into one call.
package directory

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
)

// SchemaDDL creates the directory's table.
//
//go:embed schema.sql
var SchemaDDL string

// MaxPageSize bounds the rows of one page.
const MaxPageSize = 100

var ErrPageSize = errors.New("directory: page size must be between 1 and 100")

// Service is the directory of one database. Make one per *sql.DB: it caches prepared statements.
type Service struct{ q *Queries }

func NewService(db *sql.DB) *Service { return &Service{q: New(db)} }

// Close releases the cached statements. The *sql.DB stays open.
func (s *Service) Close() error { return s.q.Close() }

// Search asks for one page of an organization's members. The zero value of an optional field
// means that the caller did not ask for it.
type Search struct {
	OrgID       int64
	Role        string             // "" is any role
	Statuses    []string           // nil is any status; empty but not nil is an error
	JoinedSince int64              // Unix seconds; 0 is any time
	Order       SearchMembersOrder // zero: by name, then joined_at, then id, ascending
	Columns     SearchMembersCols  // zero: every column; the sort columns are always read
	After       SearchMembersSeek  // zero: the first page; else Next of the page before
	Size        int                // 1 to MaxPageSize
}

// Page is one page of a Search.
type Page struct {
	Members []Member
	More    bool              // whether another page follows
	Next    SearchMembersSeek // if More, the After of the next page; valid with the same Order only
}

// Search returns the page of members the search asks for.
func (s *Service) Search(ctx context.Context, in Search) (Page, error) {
	if in.Size < 1 || in.Size > MaxPageSize {
		return Page{}, ErrPageSize
	}
	// A column mask is an option like the filters; the zero mask selects every column.
	opts := []SearchMembersOption{in.Columns}
	if in.Role != "" {
		opts = append(opts, WithRole(in.Role))
	}
	if in.Statuses != nil {
		opts = append(opts, WithStatuses(in.Statuses))
	}
	if in.JoinedSince != 0 {
		opts = append(opts, WithJoinedSince(in.JoinedSince))
	}
	// One row more than the page holds tells whether another page follows.
	rows, err := s.q.SearchMembers(ctx, in.OrgID, in.After, in.Order, int64(in.Size)+1, opts...)
	if err != nil {
		return Page{}, err
	}
	if len(rows) <= in.Size {
		return Page{Members: rows}, nil
	}
	rows = rows[:in.Size]
	next := SearchMembersSeekAfter(rows[len(rows)-1], in.Order)
	return Page{Members: rows, More: true, Next: next}, nil
}
