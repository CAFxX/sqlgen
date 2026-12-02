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

// Migrations run once, in file order, each in its own transaction; a file edited after it ran is an error; a failing
// file leaves nothing behind; two deployers starting together apply each file once.
func TestApply(t *testing.T) {
	d := testpg.Get(t)
	owner := d.Open(t, platform.RoleOwner, false)
	ctx := context.Background()
	t.Cleanup(func() { owner.Exec(`DROP TABLE IF EXISTS public.mig_a, public.mig_b, public.mig_c`) })

	mod := func(files map[string]string) migrate.Module {
		fsys := fstest.MapFS{}
		for name, body := range files {
			fsys["m/"+name] = &fstest.MapFile{Data: []byte(body)}
		}
		return migrate.Module{Name: "scratch", FS: fsys, Dir: "m"}
	}
	good := map[string]string{
		"002_b.sql": `CREATE TABLE public.mig_b (n int); INSERT INTO public.mig_b SELECT count(*) FROM public.mig_a;`,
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

	edited := map[string]string{"001_a.sql": `CREATE TABLE public.mig_a (n int, extra int);`, "002_b.sql": good["002_b.sql"]}
	if err := migrate.Apply(ctx, owner, mod(edited)); err == nil || !strings.Contains(err.Error(), "edited") {
		t.Fatalf("an edited migration: %v", err)
	}

	broken := map[string]string{"001_a.sql": good["001_a.sql"], "002_b.sql": good["002_b.sql"], "003_c.sql": `CREATE TABLE public.mig_c (n int); SELECT 1/0;`}
	if err := migrate.Apply(ctx, owner, mod(broken)); err == nil {
		t.Fatal("a failing migration was accepted")
	}
	var exists sql.NullString
	owner.QueryRow(`SELECT to_regclass('public.mig_c')::text`).Scan(&exists)
	if exists.Valid {
		t.Fatal("the failing migration left its table behind")
	}
	if err := migrate.Apply(ctx, owner, mod(good)); err != nil {
		t.Fatalf("re-applying the applied files: %v", err)
	}
}
