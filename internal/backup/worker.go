// Package backup provides scheduled, verified SQLite online backups.
package backup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/database"
)

const backupPrefix = "siglobal-"

// Config controls automatic backup creation and retention.
type Config struct {
	Directory string
	Interval  time.Duration
	Retention time.Duration
}

// Worker creates and prunes verified backups.
type Worker struct {
	db  *database.DB
	cfg Config
	log zerolog.Logger
	now func() time.Time

	mu      sync.Mutex
	cancel  context.CancelFunc
	done    chan struct{}
	started bool
}

// NewWorker creates a backup worker with safe defaults.
func NewWorker(db *database.DB, cfg Config, log zerolog.Logger) (*Worker, error) {
	if strings.TrimSpace(cfg.Directory) == "" {
		return nil, errors.New("backup directory must not be empty")
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 24 * time.Hour
	}
	if cfg.Retention <= 0 {
		cfg.Retention = 30 * 24 * time.Hour
	}
	if err := os.MkdirAll(cfg.Directory, 0o700); err != nil {
		return nil, fmt.Errorf("create backup directory: %w", err)
	}
	if err := os.Chmod(cfg.Directory, 0o700); err != nil {
		return nil, fmt.Errorf("secure backup directory: %w", err)
	}
	return &Worker{db: db, cfg: cfg, log: log, now: time.Now}, nil
}

// SetClock is used by deterministic tests.
func (w *Worker) SetClock(now func() time.Time) { w.now = now }

// RunOnce creates one backup and prunes backups beyond the retention window.
func (w *Worker) RunOnce(ctx context.Context) (string, error) {
	now := w.now().UTC()
	name := backupPrefix + now.Format("20060102T150405.000000000Z") + ".db"
	path := filepath.Join(w.cfg.Directory, name)
	if err := w.db.BackupTo(ctx, path); err != nil {
		return "", err
	}
	if err := w.prune(now.Add(-w.cfg.Retention)); err != nil {
		return path, err
	}
	return path, nil
}

func (w *Worker) prune(cutoff time.Time) error {
	entries, err := os.ReadDir(w.cfg.Directory)
	if err != nil {
		return fmt.Errorf("list backup directory: %w", err)
	}
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), backupPrefix) || !strings.HasSuffix(entry.Name(), ".db") || !entry.Type().IsRegular() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return fmt.Errorf("stat backup %q: %w", entry.Name(), err)
		}
		if info.ModTime().Before(cutoff) {
			if err := os.Remove(filepath.Join(w.cfg.Directory, entry.Name())); err != nil {
				return fmt.Errorf("remove expired backup %q: %w", entry.Name(), err)
			}
		}
	}
	return nil
}

// Start runs a backup immediately and then on the configured interval.
func (w *Worker) Start(ctx context.Context) {
	w.mu.Lock()
	if w.started {
		w.mu.Unlock()
		return
	}
	ctx, w.cancel = context.WithCancel(ctx)
	w.done = make(chan struct{})
	w.started = true
	w.mu.Unlock()
	go func() {
		defer close(w.done)
		ticker := time.NewTicker(w.cfg.Interval)
		defer ticker.Stop()
		for {
			path, err := w.RunOnce(ctx)
			if err != nil && ctx.Err() == nil {
				w.log.Error().Str("component", "backup").Str("operation", "create").Err(err).Msg("database backup failed")
			} else if err == nil {
				w.log.Info().Str("component", "backup").Str("operation", "create").Str("path", path).Msg("verified database backup created")
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

// Stop cancels backup work and waits for it to finish.
func (w *Worker) Stop(ctx context.Context) error {
	w.mu.Lock()
	if !w.started {
		w.mu.Unlock()
		return nil
	}
	cancel, done := w.cancel, w.done
	w.mu.Unlock()
	cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Ready reports whether scheduled backup work is initialized and active.
func (w *Worker) Ready(context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.started {
		return errors.New("backup worker is not started")
	}
	select {
	case <-w.done:
		return errors.New("backup worker has stopped")
	default:
		return nil
	}
}
