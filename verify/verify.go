// Package verify checks a sqlgen configuration against a database whose schema is applied: every statement
// is prepared in every variant its generated code can send, and what the database reports is compared with
// what the configuration declares (result columns, Go types, nullability, parameter types, and the
// requirements of keyset pagination, and that a statement split into chunks calls no aggregate of the
// database). The sqlgen-verify command (./cmd/sqlgen-verify) is its CLI; DOCS.md
// section 1 ("Verifying against a database") describes the checks.
//
// Nothing is changed in a transactional table: statements are prepared (PostgreSQL, CockroachDB, YugabyteDB, SQLite)
// or, on MySQL, MariaDB and TiDB, whose prepared statements describe no result columns, statements that
// return rows are executed inside a transaction that is always rolled back.
package verify

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	_ "github.com/CAFxX/sqlgen" // builds the plan (internal/plan)
	"github.com/CAFxX/sqlgen/internal/plan"
)

// Severity is how serious a Finding is.
type Severity uint8

const (
	// Warning: the statement works, but some values may fail or lose information, or a check could not be
	// made. A warning fails sqlgen-verify only with -strict.
	Warning Severity = iota + 1
	// Error: the statement fails, or returns something its declaration cannot hold.
	Error
)

func (s Severity) String() string {
	switch s {
	case Error:
		return "error"
	case Warning:
		return "warning"
	}
	return fmt.Sprintf("Severity(%d)", s)
}

// MarshalText makes a Severity a JSON string ("error", "warning").
func (s Severity) MarshalText() ([]byte, error) { return []byte(s.String()), nil }

// Finding is one problem of one statement.
type Finding struct {
	Severity Severity `json:"severity"`
	// File and Line locate the statement in the configuration (Line is the line of the enabled optional
	// block a variant problem first shows in, else the statement's).
	File      string `json:"file"`
	Line      int    `json:"line"`
	Statement string `json:"statement"`
	// Variant names the combination of optional blocks, projection, sort and cursor the problem shows in
	// ("base": every block off, all columns, the default sort, no cursor); "" when it concerns the
	// statement as a whole.
	Variant string `json:"variant,omitempty"`
	Message string `json:"message"`
}

// String formats f as "file:line: severity: statement [variant]: message".
func (f Finding) String() string {
	var b strings.Builder
	b.WriteString(f.File)
	if f.Line > 0 {
		fmt.Fprintf(&b, ":%d", f.Line)
	}
	fmt.Fprintf(&b, ": %s: %s", f.Severity, f.Statement)
	if f.Variant != "" {
		fmt.Fprintf(&b, " [%s]", f.Variant)
	}
	b.WriteString(": ")
	b.WriteString(f.Message)
	return b.String()
}

// Summary counts what Check examined and found.
type Summary struct {
	Statements, Variants, Prepared int
	Errors, Warnings               int
}

// Check verifies the configuration file at path against the database at dsn, which must be of the
// configuration's dialect (a pgx connection string for postgres and cockroachdb, a go-sql-driver/mysql DSN
// for mysql and mariadb, a modernc.org/sqlite file name for sqlite). It returns the findings in
// configuration order; err is set only when the check could not run (an invalid configuration, an
// unreachable database).
func Check(ctx context.Context, path, dsn string) ([]Finding, Summary, error) {
	return checkFile(ctx, path, dsn, false)
}

// Prove is Check, and then writes the share proof the configuration names (share_proof:): the repeated
// parameters of every statement that the database types alike at every mention, which the generated code
// then sends once when it is regenerated (DOCS.md, section 2.2). A configuration that names no share proof is
// an error.
func Prove(ctx context.Context, path, dsn string) ([]Finding, Summary, error) {
	return checkFile(ctx, path, dsn, true)
}

func checkFile(ctx context.Context, path, dsn string, prove bool) ([]Finding, Summary, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, Summary{}, err
	}
	p, err := plan.FromYAML(path, data)
	if err != nil {
		return nil, Summary{}, err
	}
	if prove && p.ShareProof == "" {
		return nil, Summary{}, fmt.Errorf("%s names no share proof file (share_proof:) to write", path)
	}
	eng, err := open(ctx, p.Dialect, dsn)
	if err != nil {
		return nil, Summary{}, err
	}
	defer eng.close()
	return check(ctx, eng, p, path, prove)
}

// open connects the engine of a dialect.
func open(ctx context.Context, dialect, dsn string) (engine, error) {
	switch dialect {
	case "postgres", "cockroachdb":
		return openPostgres(ctx, dsn)
	case "mysql", "mariadb":
		return openMySQL(ctx, dsn)
	case "sqlite":
		return openSQLite(ctx, dsn)
	}
	return nil, fmt.Errorf("sqlgen-verify: unsupported dialect %q", dialect) // unreachable: the plan validated it
}

// errSQL marks an error the database returned for a statement (as opposed to a broken connection).
type errSQL struct{ err error }

func (e *errSQL) Error() string { return e.err.Error() }
func (e *errSQL) Unwrap() error { return e.err }

func isSQLError(err error) bool {
	var e *errSQL
	return errors.As(err, &e)
}
