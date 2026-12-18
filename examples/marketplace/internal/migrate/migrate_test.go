package migrate_test

import (
	"context"
	"database/sql"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/migrate"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

// Migrations run once, in file order, each in its own transaction; a file edited after it ran is an
// error; a failing file leaves nothing behind; two deployers starting together apply each file
// once.
func TestApply(t *testing.T) {
	t.Parallel()
	d := testpg.Fresh(t) // the record of what was applied stays behind
	owner := d.Open(t, platform.RoleOwner, false)
	ctx := context.Background()

	mod := func(files map[string]string) migrate.Module {
		fsys := fstest.MapFS{}
		for name, body := range files {
			fsys["m/"+name] = &fstest.MapFile{Data: []byte(body)}
		}
		return migrate.Module{Name: "scratch", FS: fsys, Dir: "m"}
	}
	good := map[string]string{
		"002_b.sql": `CREATE TABLE public.mig_b (n int); INSERT INTO public.mig_b SELECT count(*)
			FROM public.mig_a;`,
		"001_a.sql": `CREATE TABLE public.mig_a (n int); INSERT INTO public.mig_a VALUES (1);`,
	}

	var wg sync.WaitGroup
	errs := make(chan error, 3)
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); errs <- migrate.Apply(ctx, owner, mod(good)) }()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent apply: %v", err)
		}
	}
	var n int
	if err := owner.QueryRow(`SELECT n FROM public.mig_b`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("mig_b = %d, %v: 002 must have run after 001, once", n, err)
	}

	edited := map[string]string{"001_a.sql": `CREATE TABLE public.mig_a (n int, extra int);`,
		"002_b.sql": good["002_b.sql"]}
	if err := migrate.Apply(ctx, owner, mod(edited)); err == nil || !strings.Contains(err.Error(),
		"edited") {
		t.Fatalf("an edited migration: %v", err)
	}

	// the ledger is read before anything runs: an edited file fails the run before a pending one
	// that comes first runs
	ahead := map[string]string{"001_a.sql": good["001_a.sql"],
		"001b_d.sql": `CREATE TABLE public.mig_d (n int);`, "002_b.sql": good["002_b.sql"] + "\n"}
	if err := migrate.Apply(ctx, owner, mod(ahead)); err == nil || !strings.Contains(err.Error(),
		"scratch/002_b was edited") {
		t.Fatalf("an edited migration before a pending one: %v", err)
	}
	if regclass(t, owner, "public.mig_d").Valid {
		t.Fatal("a pending migration ran though an edited one was found")
	}

	broken := map[string]string{"001_a.sql": good["001_a.sql"], "002_b.sql": good["002_b.sql"],
		"003_c.sql": `CREATE TABLE public.mig_c (n int); SELECT 1/0;`}
	if err := migrate.Apply(ctx, owner, mod(broken)); err == nil {
		t.Fatal("a failing migration was accepted")
	}
	if regclass(t, owner, "public.mig_c").Valid {
		t.Fatal("the failing migration left its table behind")
	}
	// on new connections, nothing prepared first: three round trips with nothing to do (the lock
	// with the ledger's DDL, the comparison with the ledger, the unlock), and four more a pending
	// file (BEGIN, the file, its record, COMMIT)
	counted, turns := testpg.DeployCounting(t, d.DSN(platform.RoleOwner))
	trips := func() int64 { return turns.Count() + turns.Setups() }
	if err := migrate.Apply(ctx, counted, mod(good)); err != nil || trips() != 3 {
		t.Fatalf("re-applying the applied files: %v, %d round trips, want 3", err, trips())
	}
	next := map[string]string{"001_a.sql": good["001_a.sql"], "002_b.sql": good["002_b.sql"],
		"004_e.sql": `CREATE TABLE public.mig_e (n int);`}
	if err := migrate.Apply(ctx, counted, mod(next)); err != nil || trips() != 3+3+4 {
		t.Fatalf("applying one more file: %v, %d round trips over both runs, want 3+3+4", err,
			trips())
	}
}

// regclass is the table's name when it exists.
func regclass(t *testing.T, db *sql.DB, table string) (name sql.NullString) {
	t.Helper()
	if err := db.QueryRow(`SELECT to_regclass($1)::text`, table).Scan(&name); err != nil {
		t.Fatal(err)
	}
	return name
}
