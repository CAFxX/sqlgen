package testpg

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/bootstrap"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// The migrated database that every test database is a copy of is shared by the packages of a run,
// and by concurrent runs of the same schema and migrating code: migrating takes seconds (DBOS alone
// has a hundred migrations), copying it a fraction of one. It is named by what is in it, built
// under another name so that a half-migrated one is never copied, and dropped by the last package
// that used it. Two advisory locks of the server's database order this: "build" is held only to
// create or drop it, "use" is shared by everyone copying it for as long as they run. A run that is
// killed leaves the database behind for the next one of the same name to use and drop.
type template struct {
	name string
	conn *sql.Conn // holds the shared lock of use
}

func acquireTemplate(ctx context.Context, admin *sql.DB, base *url.URL) (*template, error) {
	// internal/, found from where this file was compiled from (so not under -trimpath).
	_, file, _, _ := runtime.Caller(0)
	name, err := templateName(os.DirFS(filepath.Join(filepath.Dir(file), "..")))
	if err != nil {
		return nil, err
	}
	conn, err := admin.Conn(ctx)
	if err != nil {
		return nil, err
	}
	t := &template{name, conn}
	if err := t.locked(ctx, func() error {
		var exists bool
		if err := conn.QueryRowContext(ctx, "SELECT EXISTS (SELECT FROM pg_database "+
			"WHERE datname = $1)", name).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			if err := build(ctx, admin, base, name); err != nil {
				return err
			}
		}
		_, err := conn.ExecContext(ctx, "SELECT pg_advisory_lock_shared(hashtextextended($1, 1))",
			name)
		return err
	}); err != nil {
		return nil, errors.Join(err, conn.Close())
	}
	return t, nil
}

// locked runs fn holding the lock of build.
func (t *template) locked(ctx context.Context, fn func() error) (err error) {
	if _, err := t.conn.ExecContext(ctx, "SELECT pg_advisory_lock(hashtextextended($1, 0))",
		t.name); err != nil {
		return err
	}
	defer func() {
		_, unlock := t.conn.ExecContext(ctx,
			"SELECT pg_advisory_unlock(hashtextextended($1, 0))", t.name)
		err = errors.Join(err, unlock)
	}()
	return fn()
}

// release gives up the use of the template and drops it when nobody else has it.
func (t *template) release() error {
	ctx, cancel := context.WithTimeout(context.Background(), dropTimeout)
	defer cancel()
	err := t.locked(ctx, func() error {
		if _, err := t.conn.ExecContext(ctx,
			"SELECT pg_advisory_unlock_shared(hashtextextended($1, 1))", t.name); err != nil {
			return err
		}
		var last bool
		row := t.conn.QueryRowContext(ctx,
			"SELECT pg_try_advisory_lock(hashtextextended($1, 1))", t.name)
		if err := row.Scan(&last); err != nil || !last {
			return err
		}
		_, err := t.conn.ExecContext(ctx, "DROP DATABASE IF EXISTS "+t.name+" WITH (FORCE)")
		_, unlock := t.conn.ExecContext(ctx,
			"SELECT pg_advisory_unlock(hashtextextended($1, 1))", t.name)
		return errors.Join(err, unlock)
	})
	if err != nil {
		err = fmt.Errorf("database %s is left behind: %w", t.name, err)
	}
	return errors.Join(err, t.conn.Close())
}

// build migrates a database and names it name.
func build(ctx context.Context, admin *sql.DB, base *url.URL, name string) error {
	d, err := newDatabase(ctx, admin, base, "template1")
	if err != nil {
		return err
	}
	if err := bootstrap.Migrate(ctx, d.DSN(platform.RoleOwner)); err != nil {
		return errors.Join(err, d.drop())
	}
	if _, err := admin.ExecContext(ctx, "ALTER DATABASE "+d.Name+" RENAME TO "+name); err != nil {
		return errors.Join(err, d.drop())
	}
	return nil
}

// templateName is of a hash of everything bootstrap.Migrate applies and of what applies it: the
// modules' migrations, the Go sources of internal/bootstrap and internal/migrate (read from code,
// which is internal/), and DBOS's, which are those of its version.
func templateName(code fs.FS) (string, error) {
	h := sha256.New()
	add := func(owner string, fsys fs.FS, path string) error {
		body, err := fs.ReadFile(fsys, path)
		fmt.Fprintf(h, "%s %s %d\n%s", owner, path, len(body), body)
		return err
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "", errors.New("testpg: a binary without build information")
	}
	var dbos bool
	for _, m := range info.Deps {
		if m.Path == "github.com/dbos-inc/dbos-transact-golang" {
			fmt.Fprintf(h, "%s %s\n", m.Version, m.Sum)
			dbos = true
		}
	}
	if !dbos {
		return "", errors.New("testpg: the build information does not name DBOS")
	}
	for _, m := range bootstrap.Migrations() {
		if err := fs.WalkDir(m.FS, m.Dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			return add(m.Name, m.FS, path)
		}); err != nil {
			return "", err
		}
	}
	for _, dir := range []string{"bootstrap", "migrate"} {
		sources, err := fs.Glob(code, dir+"/*.go")
		if err != nil || len(sources) == 0 {
			return "", fmt.Errorf("testpg: no Go sources of internal/%s: %v", dir, err)
		}
		for _, path := range sources {
			if err := add("code", code, path); err != nil {
				return "", err
			}
		}
	}
	return "mkt_template_" + hex.EncodeToString(h.Sum(nil)[:8]), nil
}
