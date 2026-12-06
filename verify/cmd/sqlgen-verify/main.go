// Command sqlgen-verify checks a sqlgen configuration against a database whose schema is applied: every
// statement variant the generated code can send is prepared, and its result columns, Go types,
// nullability, parameter types and keyset requirements are compared with the declarations (DOCS.md
// section 1, "Verifying against a database").
//
//	go run github.com/CAFxX/sqlgen/verify/cmd/sqlgen-verify -config sqlgen.yaml -dsn "$DSN"
//
// It prints one line per finding ("file:line: severity: statement [variant]: message") and exits with 0 when
// there is no error (and, with -strict, no warning), 2 when there is (or on a usage error), and 1 when the
// check cannot run (an invalid configuration, an unreachable database). With -write-share-proof it also
// writes the share proof the configuration names (DOCS.md section 2.2), whatever the findings.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"

	"github.com/CAFxX/sqlgen/verify"
)

var exitFunc = os.Exit

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	exitFunc(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("sqlgen-verify", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		cfgPath  string
		dsn      string
		strict   bool
		jsonMode bool
		prove    bool
	)
	fs.StringVar(&cfgPath, "config", "sqlgen.yaml", "path to sqlgen YAML configuration file")
	fs.StringVar(&dsn, "dsn", "", "database to verify against (required): a pgx connection string for postgres and cockroachdb, a go-sql-driver/mysql DSN for mysql and mariadb, a file name for sqlite")
	fs.BoolVar(&strict, "strict", false, "fail on warnings too")
	fs.BoolVar(&jsonMode, "json", false, "print the findings as JSON, one object per line")
	fs.BoolVar(&prove, "write-share-proof", false, "write the share proof the configuration names (share_proof:): the repeated parameters the database types alike at every mention, which the regenerated code sends once")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "sqlgen-verify: unexpected argument %q (the configuration file is given with -config)\n", fs.Arg(0))
		return 2
	}
	if dsn == "" {
		_, _ = fmt.Fprintln(stderr, "sqlgen-verify: -dsn is required")
		return 2
	}
	check := verify.Check
	if prove {
		check = verify.Prove
	}
	findings, sum, err := check(ctx, cfgPath, dsn)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "sqlgen-verify: %v\n", err)
		return 1
	}
	enc := json.NewEncoder(stdout)
	for _, f := range findings {
		if jsonMode {
			_ = enc.Encode(f)
		} else {
			_, _ = fmt.Fprintln(stdout, f)
		}
	}
	_, _ = fmt.Fprintf(stderr, "sqlgen-verify: %s: %s, %s (%d prepared): %s, %s\n", cfgPath, count(sum.Statements, "statement"),
		count(sum.Variants, "variant"), sum.Prepared, count(sum.Errors, "error"), count(sum.Warnings, "warning"))
	if sum.Errors > 0 || (strict && sum.Warnings > 0) {
		return 2
	}
	return 0
}

// count spells n things: "1 error", "2 errors".
func count(n int, thing string) string {
	if n == 1 {
		return "1 " + thing
	}
	return fmt.Sprintf("%d %ss", n, thing)
}
