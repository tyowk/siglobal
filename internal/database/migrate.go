package database

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"strconv"
	"strings"

	"github.com/golang-migrate/migrate/v4"
	msqlite "github.com/golang-migrate/migrate/v4/database/sqlite"
	"github.com/golang-migrate/migrate/v4/source/iofs"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

const migrationsDir = "migrations"

// Migrate applies every pending migration. It is safe to call repeatedly and
// does nothing when the schema is current. A dirty schema (a migration that
// failed part-way) is reported as an error and must be repaired by an
// operator.
//
// It uses its own short-lived connection because golang-migrate closes the
// connection it is given.
func (d *DB) Migrate(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	conn, err := sql.Open(driverName, dsn(d.path, false, d.busyTimeout))
	if err != nil {
		return fmt.Errorf("open migration connection: %w", err)
	}
	conn.SetMaxOpenConns(1)

	drv, err := msqlite.WithInstance(conn, &msqlite.Config{})
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("init migration driver: %w", err)
	}
	src, err := iofs.New(migrationsFS, migrationsDir)
	if err != nil {
		_ = drv.Close()
		return fmt.Errorf("load migrations: %w", err)
	}
	m, err := migrate.NewWithInstance("iofs", src, "sqlite", drv)
	if err != nil {
		_ = src.Close()
		_ = drv.Close()
		return fmt.Errorf("init migrator: %w", err)
	}

	upErr := m.Up()
	srcErr, dbErr := m.Close()
	if upErr != nil && !errors.Is(upErr, migrate.ErrNoChange) {
		return fmt.Errorf("apply migrations: %w", upErr)
	}
	if err := errors.Join(srcErr, dbErr); err != nil {
		return fmt.Errorf("close migrator: %w", err)
	}
	return nil
}

// MigrationState returns the applied schema version and whether it is dirty.
// A database that has never been migrated reports version 0.
func (d *DB) MigrationState(ctx context.Context) (version uint, dirty bool, err error) {
	var v int64
	var dirtyInt int
	err = d.Reader.QueryRowContext(ctx, "SELECT version, dirty FROM schema_migrations LIMIT 1").Scan(&v, &dirtyInt)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return 0, false, nil
	case err != nil:
		if strings.Contains(err.Error(), "no such table") {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("read migration state: %w", err)
	}
	if v < 0 {
		v = 0
	}
	return uint(v), dirtyInt != 0, nil
}

// LatestVersion returns the highest migration version embedded in the binary.
func LatestVersion() (uint, error) {
	entries, err := fs.ReadDir(migrationsFS, migrationsDir)
	if err != nil {
		return 0, fmt.Errorf("read embedded migrations: %w", err)
	}
	var latest uint64
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".up.sql") {
			continue
		}
		prefix, _, ok := strings.Cut(name, "_")
		if !ok {
			return 0, fmt.Errorf("malformed migration name %q", name)
		}
		n, err := strconv.ParseUint(prefix, 10, 32)
		if err != nil {
			return 0, fmt.Errorf("malformed migration name %q: %w", name, err)
		}
		if n > latest {
			latest = n
		}
	}
	return uint(latest), nil
}

// CheckMigrations returns an error unless the schema is clean and at the
// latest version. It backs the readiness probe.
func (d *DB) CheckMigrations(ctx context.Context) error {
	want, err := LatestVersion()
	if err != nil {
		return err
	}
	got, dirty, err := d.MigrationState(ctx)
	if err != nil {
		return err
	}
	if dirty {
		return fmt.Errorf("schema is dirty at version %d", got)
	}
	if got != want {
		return fmt.Errorf("schema version is %d, want %d", got, want)
	}
	return nil
}
