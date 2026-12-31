package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	sqlite "modernc.org/sqlite"
)

type onlineBackuper interface {
	NewBackup(string) (*sqlite.Backup, error)
}

// BackupTo makes a consistent SQLite online backup and verifies its integrity.
// The destination must not already exist.
func (d *DB) BackupTo(ctx context.Context, destination string) (err error) {
	if destination == "" {
		return errors.New("backup destination must not be empty")
	}
	source, err := filepath.Abs(d.path)
	if err != nil {
		return fmt.Errorf("resolve database path: %w", err)
	}
	target, err := filepath.Abs(destination)
	if err != nil {
		return fmt.Errorf("resolve backup path: %w", err)
	}
	if source == target {
		return errors.New("backup destination must differ from the database path")
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
		return fmt.Errorf("create backup directory: %w", err)
	}
	file, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("create backup file: %w", err)
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(target)
		return fmt.Errorf("close backup file: %w", err)
	}
	defer func() {
		if err != nil {
			_ = os.Remove(target)
		}
	}()

	conn, err := d.Reader.Conn(ctx)
	if err != nil {
		return fmt.Errorf("get source database connection: %w", err)
	}
	defer conn.Close()
	err = conn.Raw(func(driverConn any) error {
		backuper, ok := driverConn.(onlineBackuper)
		if !ok {
			return errors.New("sqlite driver does not support online backup")
		}
		backup, err := backuper.NewBackup(target)
		if err != nil {
			return fmt.Errorf("initialize online backup: %w", err)
		}
		var stepErr error
		for {
			if err := ctx.Err(); err != nil {
				stepErr = err
				break
			}
			more, err := backup.Step(128)
			if err != nil {
				stepErr = fmt.Errorf("copy online backup pages: %w", err)
				break
			}
			if !more {
				break
			}
		}
		return errors.Join(stepErr, backup.Finish())
	})
	if err != nil {
		return fmt.Errorf("create online backup: %w", err)
	}
	if err := verifyBackup(ctx, target); err != nil {
		return err
	}
	if err := os.Chmod(target, 0o600); err != nil {
		return fmt.Errorf("secure backup file: %w", err)
	}
	return nil
}

func verifyBackup(ctx context.Context, path string) error {
	db, err := sql.Open(driverName, dsn(path, true, defaultBusyTimeout))
	if err != nil {
		return fmt.Errorf("open backup for verification: %w", err)
	}
	defer db.Close()
	var result string
	if err := db.QueryRowContext(ctx, `PRAGMA integrity_check`).Scan(&result); err != nil {
		return fmt.Errorf("verify backup integrity: %w", err)
	}
	if result != "ok" {
		return fmt.Errorf("backup integrity check failed: %s", result)
	}
	return nil
}
