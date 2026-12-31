// Package database owns SiGlobal's SQLite connection pools, transactions and
// schema migrations.
package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	defaultBusyTimeout = 5 * time.Second
	defaultReadConns   = 4
)

// Options configures Open.
type Options struct {
	// Path is the SQLite database file. It is created if it does not exist.
	Path string
	// BusyTimeout is how long a connection waits for a lock. Default 5s.
	BusyTimeout time.Duration
	// ReadConns bounds the read pool. Default 4.
	ReadConns int
}

// DB holds two bounded pools over one SQLite file in WAL mode.
//
// Writer has exactly one connection, so writes are serialized and never
// contend for SQLite's single write lock. Reader is read-only and can serve
// several queries concurrently alongside the writer.
//
// Never query Writer directly while inside WithTx: the pool has one
// connection, and the transaction already holds it.
type DB struct {
	Writer *sql.DB
	Reader *sql.DB

	path        string
	busyTimeout time.Duration
	observer    interface{ Observe(string, time.Duration) }
}

// SetObserver installs a low-cardinality metrics observer.
func (d *DB) SetObserver(observer interface{ Observe(string, time.Duration) }) {
	d.observer = observer
}

// Open opens the database, applies pragmas and verifies WAL mode and foreign
// key enforcement are actually active. It does not run migrations.
func Open(ctx context.Context, opts Options) (*DB, error) {
	if strings.TrimSpace(opts.Path) == "" {
		return nil, errors.New("database path must not be empty")
	}
	if opts.BusyTimeout <= 0 {
		opts.BusyTimeout = defaultBusyTimeout
	}
	if opts.ReadConns <= 0 {
		opts.ReadConns = defaultReadConns
	}

	if err := prepareFile(opts.Path); err != nil {
		return nil, err
	}

	writer, err := sql.Open(driverName, dsn(opts.Path, false, opts.BusyTimeout))
	if err != nil {
		return nil, fmt.Errorf("open writer: %w", err)
	}
	writer.SetMaxOpenConns(1)
	writer.SetMaxIdleConns(1)
	writer.SetConnMaxLifetime(0)

	reader, err := sql.Open(driverName, dsn(opts.Path, true, opts.BusyTimeout))
	if err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("open reader: %w", err)
	}
	reader.SetMaxOpenConns(opts.ReadConns)
	reader.SetMaxIdleConns(opts.ReadConns)
	reader.SetConnMaxLifetime(0)

	d := &DB{Writer: writer, Reader: reader, path: opts.Path, busyTimeout: opts.BusyTimeout}
	if err := d.verify(ctx); err != nil {
		_ = d.Close()
		return nil, err
	}
	return d, nil
}

// prepareFile creates the data directory (0700) and database file (0600) so
// SQLite never creates them with looser permissions.
func prepareFile(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create database directory: %w", err)
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return fmt.Errorf("create database file: %w", err)
	}
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return fmt.Errorf("secure database file: %w", err)
	}
	return f.Close()
}

// verify checks that the pragmas took effect on both pools.
func (d *DB) verify(ctx context.Context) error {
	var mode string
	if err := d.Writer.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		return fmt.Errorf("read journal_mode: %w", err)
	}
	if !strings.EqualFold(mode, "wal") {
		return fmt.Errorf("journal_mode is %q, want wal", mode)
	}
	for name, pool := range map[string]*sql.DB{"writer": d.Writer, "reader": d.Reader} {
		var fk int
		if err := pool.QueryRowContext(ctx, "PRAGMA foreign_keys").Scan(&fk); err != nil {
			return fmt.Errorf("read foreign_keys on %s: %w", name, err)
		}
		if fk != 1 {
			return fmt.Errorf("foreign key enforcement is off on %s", name)
		}
	}
	return nil
}

// Ping checks that both pools can reach the database.
func (d *DB) Ping(ctx context.Context) error {
	if err := d.Writer.PingContext(ctx); err != nil {
		return fmt.Errorf("writer: %w", err)
	}
	if err := d.Reader.PingContext(ctx); err != nil {
		return fmt.Errorf("reader: %w", err)
	}
	return nil
}

// VacuumIfNeeded rebuilds the SQLite file only when enough pages are free.
// It is deliberately executed outside transactions on the single writer pool.
// The caller should schedule it infrequently because VACUUM performs I/O
// proportional to the database size and may temporarily require extra disk space.
func (d *DB) VacuumIfNeeded(ctx context.Context, minFreePages, minFreePercent int) (bool, error) {
	if minFreePages < 1 || minFreePercent < 1 || minFreePercent > 100 {
		return false, errors.New("vacuum thresholds must be positive and percent must be at most 100")
	}
	var pageCount, freePages int64
	if err := d.Reader.QueryRowContext(ctx, "PRAGMA page_count").Scan(&pageCount); err != nil {
		return false, fmt.Errorf("read SQLite page count: %w", err)
	}
	if err := d.Reader.QueryRowContext(ctx, "PRAGMA freelist_count").Scan(&freePages); err != nil {
		return false, fmt.Errorf("read SQLite freelist count: %w", err)
	}
	if pageCount <= 0 || freePages < int64(minFreePages) || freePages*100 < pageCount*int64(minFreePercent) {
		return false, nil
	}
	if _, err := d.Writer.ExecContext(ctx, "VACUUM"); err != nil {
		return false, fmt.Errorf("vacuum SQLite database: %w", err)
	}
	return true, nil
}

// Close closes both pools. The last connection to close checkpoints the WAL.
func (d *DB) Close() error {
	return errors.Join(d.Reader.Close(), d.Writer.Close())
}
