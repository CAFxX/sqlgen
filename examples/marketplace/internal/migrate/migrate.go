// Package migrate applies the modules' plain SQL migrations in order.
//
// A module ships numbered files (001_init.sql, 002_...) in an embedded directory. Files run in a
// transaction of their own, once, and their checksum is recorded: an edited migration that was
// already applied is an error, not a silent drift. Modules are applied in the order they are given,
// which is the dependency order of the application; the platform module comes first and its schema
// holds the ledger of applied files.
package migrate

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

// Module is one module's migrations: the *.sql files directly inside Dir of FS.
type Module struct {
	Name string
	FS   fs.FS
	Dir  string
}

// lockKey serialises concurrent migrators (two instances starting together).
const lockKey int64 = 0x6d6b74_6d6967

const bootstrap = `
CREATE SCHEMA IF NOT EXISTS platform;
CREATE TABLE IF NOT EXISTS platform.schema_migrations (
    module     text        NOT NULL,
    version    text        NOT NULL,
    checksum   text        NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (module, version)
)`

// Apply runs every pending migration of mods, in order, once the database has said that no
// migration it applied was edited since. db must connect as the role that owns the schema objects,
// through pgx's database/sql driver (the queries name pgx's QueryExecMode).
// With nothing pending it costs three round trips on a new connection, however many files there
// are: the lock with the ledger's DDL, the query that compares the files with the ledger, and the
// unlock. None of them is prepared first: a deploy is a process of its own, which would prepare
// each once.
func Apply(ctx context.Context, db *sql.DB, mods ...Module) error {
	var files []file
	for _, m := range mods {
		listed, err := list(m)
		if err != nil {
			return err
		}
		files = append(files, listed...)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	// Statements without arguments go as simple queries (one round trip, nothing prepared), which
	// may hold several. Unlocking a lock not taken only warns: the unlock is due whether the lock
	// or the DDL failed.
	defer conn.ExecContext(context.WithoutCancel(ctx),
		fmt.Sprintf("SELECT pg_advisory_unlock(%d)", lockKey))
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("SELECT pg_advisory_lock(%d);%s", lockKey,
		bootstrap)); err != nil {
		return fmt.Errorf("migrate: bootstrap: %w", err)
	}
	pending, err := unapplied(ctx, conn, files)
	if err != nil {
		return err
	}
	for _, f := range pending {
		if err := applyFile(ctx, conn, f); err != nil {
			return err
		}
	}
	return nil
}

type file struct{ module, version, body, checksum string }

func list(m Module) ([]file, error) {
	entries, err := fs.ReadDir(m.FS, m.Dir)
	if err != nil {
		return nil, fmt.Errorf("migrate: module %s: %w", m.Name, err)
	}
	var out []file
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		body, err := fs.ReadFile(m.FS, path.Join(m.Dir, e.Name()))
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(body)
		out = append(out, file{m.Name, strings.TrimSuffix(e.Name(), ".sql"), string(body),
			hex.EncodeToString(sum[:])})
	}
	slices.SortFunc(out, func(a, b file) int { return strings.Compare(a.version, b.version) })
	return out, nil
}

// compare is what the ledger says of each file that is not applied as it is: its position among
// the files (from 1), and whether it was applied with another checksum (edited) or not at all.
const compare = `
SELECT f.n, a.checksum IS NOT NULL
FROM unnest($1::text[], $2::text[], $3::text[]) WITH ORDINALITY AS f(module, version, checksum, n)
LEFT JOIN platform.schema_migrations a ON a.module = f.module AND a.version = f.version
WHERE a.checksum IS DISTINCT FROM f.checksum
ORDER BY f.n`

// unapplied returns the files the ledger has not recorded, in order, or an error naming the first
// file it recorded with another checksum: an edited migration is an error, not a silent drift.
func unapplied(ctx context.Context, conn *sql.Conn, files []file) ([]file, error) {
	modules, versions, sums := make([]string, len(files)), make([]string, len(files)),
		make([]string, len(files))
	for i, f := range files {
		modules[i], versions[i], sums[i] = f.module, f.version, f.checksum
	}
	rows, err := conn.QueryContext(ctx, compare, pgx.QueryExecModeExec, modules, versions, sums)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var pending []file
	for rows.Next() {
		var (
			n      int
			edited bool
		)
		if err := rows.Scan(&n, &edited); err != nil {
			return nil, err
		}
		if n < 1 || n > len(files) {
			return nil, fmt.Errorf("migrate: the ledger named file %d of %d", n, len(files))
		}
		f := files[n-1]
		if edited {
			return nil, fmt.Errorf("migrate: %s/%s was edited after it was applied", f.module,
				f.version)
		}
		pending = append(pending, f)
	}
	return pending, rows.Err()
}

func applyFile(ctx context.Context, conn *sql.Conn, f file) error {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, f.body); err != nil {
		return fmt.Errorf("migrate: %s/%s: %w", f.module, f.version, err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO platform.schema_migrations (module, version, "+
		"checksum) VALUES ($1, $2, $3)", pgx.QueryExecModeExec, f.module, f.version,
		f.checksum); err != nil {
		return err
	}
	return tx.Commit()
}
