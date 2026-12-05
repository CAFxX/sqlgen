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

// Apply runs every pending migration of mods. db must connect as the role that owns the schema
// objects.
func Apply(ctx context.Context, db *sql.DB, mods ...Module) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "SELECT pg_advisory_lock($1)", lockKey); err != nil {
		return err
	}
	defer conn.ExecContext(context.WithoutCancel(ctx), "SELECT pg_advisory_unlock($1)", lockKey)
	if _, err := conn.ExecContext(ctx, bootstrap); err != nil {
		return fmt.Errorf("migrate: bootstrap: %w", err)
	}
	for _, m := range mods {
		files, err := list(m)
		if err != nil {
			return err
		}
		for _, f := range files {
			if err := applyFile(ctx, conn, m, f); err != nil {
				return err
			}
		}
	}
	return nil
}

type file struct{ version, body, checksum string }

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
		out = append(out, file{strings.TrimSuffix(e.Name(), ".sql"), string(body),
			hex.EncodeToString(sum[:])})
	}
	slices.SortFunc(out, func(a, b file) int { return strings.Compare(a.version, b.version) })
	return out, nil
}

func applyFile(ctx context.Context, conn *sql.Conn, m Module, f file) error {
	var applied string
	err := conn.QueryRowContext(ctx, "SELECT checksum FROM platform.schema_migrations WHERE "+
		"module = $1 AND version = $2", m.Name, f.version).Scan(&applied)
	switch {
	case err == nil:
		if applied != f.checksum {
			return fmt.Errorf("migrate: %s/%s was edited after it was applied", m.Name, f.version)
		}
		return nil
	case err != sql.ErrNoRows:
		return err
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, f.body); err != nil {
		return fmt.Errorf("migrate: %s/%s: %w", m.Name, f.version, err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO platform.schema_migrations (module, version, "+
		"checksum) VALUES ($1, $2, $3)", m.Name, f.version, f.checksum); err != nil {
		return err
	}
	return tx.Commit()
}
