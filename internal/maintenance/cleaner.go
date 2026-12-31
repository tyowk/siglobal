// Package maintenance implements bounded background retention and cleanup.
package maintenance

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/database"
)

// Retention configures independent retention windows.
type Retention struct {
	Delivery             time.Duration
	Audit                time.Duration
	Moderation           time.Duration
	Metrics              time.Duration
	Sessions             time.Duration
	Interval             time.Duration
	VacuumInterval       time.Duration
	VacuumMinFreePages   int
	VacuumMinFreePercent int
}

// Cleaner periodically removes expired operational data without deleting
// messages that still have active delivery or moderation jobs.
type Cleaner struct {
	db        *database.DB
	retention Retention
	log       zerolog.Logger
	now       func() time.Time
	runOnce   func(context.Context) error

	mu         sync.Mutex
	cancel     context.CancelFunc
	done       chan struct{}
	started    bool
	vacuumMu   sync.Mutex
	lastVacuum time.Time
}

// NewCleaner creates a retention worker.
func NewCleaner(db *database.DB, retention Retention, log zerolog.Logger) *Cleaner {
	if retention.Delivery <= 0 {
		retention.Delivery = 7 * 24 * time.Hour
	}
	if retention.Audit <= 0 {
		retention.Audit = 365 * 24 * time.Hour
	}
	if retention.Moderation <= 0 {
		retention.Moderation = 5 * 365 * 24 * time.Hour
	}
	if retention.Metrics <= 0 {
		retention.Metrics = 30 * 24 * time.Hour
	}
	if retention.Sessions <= 0 {
		retention.Sessions = 6 * time.Hour
	}
	if retention.Interval <= 0 {
		retention.Interval = time.Hour
	}
	if retention.VacuumMinFreePages <= 0 {
		retention.VacuumMinFreePages = 1000
	}
	if retention.VacuumMinFreePercent <= 0 {
		retention.VacuumMinFreePercent = 20
	}
	cleaner := &Cleaner{db: db, retention: retention, log: log, now: time.Now}
	cleaner.runOnce = cleaner.RunOnce
	return cleaner
}

// SetClock is used by deterministic tests.
func (c *Cleaner) SetClock(now func() time.Time) { c.now = now }

// RunOnce performs one cleanup transaction.
func (c *Cleaner) RunOnce(ctx context.Context) error {
	now := c.now().UTC().Unix()
	deliveryCutoff := now - int64(c.retention.Delivery.Seconds())
	auditCutoff := now - int64(c.retention.Audit.Seconds())
	moderationCutoff := now - int64(c.retention.Moderation.Seconds())
	metricsCutoff := now - int64(c.retention.Metrics.Seconds())
	sessionCutoff := now - int64(c.retention.Sessions.Seconds())
	err := c.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		steps := []struct {
			name  string
			query string
			args  []any
		}{
			{"expire bans", `UPDATE user_bans SET status = 'EXPIRED' WHERE status = 'ACTIVE' AND expires_at IS NOT NULL AND expires_at <= ?`, []any{now}},
			{"expire guild restrictions", `UPDATE guild_user_restrictions SET status = 'EXPIRED' WHERE status = 'ACTIVE' AND expires_at IS NOT NULL AND expires_at <= ?`, []any{now}},
			{"expire channel restrictions", `UPDATE channel_user_restrictions SET status = 'EXPIRED' WHERE status = 'ACTIVE' AND expires_at IS NOT NULL AND expires_at <= ?`, []any{now}},
			{"purge expired attachments", `DELETE FROM message_attachments WHERE message_id IN (SELECT m.id FROM messages m WHERE m.expires_at <= ? AND m.content_purged_at IS NULL AND NOT EXISTS (SELECT 1 FROM delivery_queue q JOIN message_deliveries d ON d.id = q.delivery_id WHERE d.global_message_id = m.id AND q.status NOT IN ('DELIVERED', 'FAILED', 'CANCELLED', 'DEAD_LETTER')))`, []any{now}},
			{"purge expired embeds", `DELETE FROM message_embeds WHERE message_id IN (SELECT m.id FROM messages m WHERE m.expires_at <= ? AND m.content_purged_at IS NULL AND NOT EXISTS (SELECT 1 FROM delivery_queue q JOIN message_deliveries d ON d.id = q.delivery_id WHERE d.global_message_id = m.id AND q.status NOT IN ('DELIVERED', 'FAILED', 'CANCELLED', 'DEAD_LETTER')))`, []any{now}},
			{"purge expired stickers", `DELETE FROM message_stickers WHERE message_id IN (SELECT m.id FROM messages m WHERE m.expires_at <= ? AND m.content_purged_at IS NULL AND NOT EXISTS (SELECT 1 FROM delivery_queue q JOIN message_deliveries d ON d.id = q.delivery_id WHERE d.global_message_id = m.id AND q.status NOT IN ('DELIVERED', 'FAILED', 'CANCELLED', 'DEAD_LETTER')))`, []any{now}},
			{"purge expired message content", `UPDATE messages SET content = '', reference_message_id = NULL, content_purged_at = ? WHERE expires_at <= ? AND content_purged_at IS NULL AND NOT EXISTS (SELECT 1 FROM delivery_queue q JOIN message_deliveries d ON d.id = q.delivery_id WHERE d.global_message_id = messages.id AND q.status NOT IN ('DELIVERED', 'FAILED', 'CANCELLED', 'DEAD_LETTER'))`, []any{now, now}},
			{"delete expired message metadata", `DELETE FROM messages WHERE expires_at <= ? AND deletion_status <> 'REQUESTED' AND NOT EXISTS (SELECT 1 FROM delivery_queue q JOIN message_deliveries d ON d.id = q.delivery_id WHERE d.global_message_id = messages.id AND q.status NOT IN ('DELIVERED', 'FAILED', 'CANCELLED', 'DEAD_LETTER'))`, []any{deliveryCutoff}},
			{"delete completed queue records", `DELETE FROM delivery_queue WHERE status IN ('DELIVERED', 'FAILED', 'CANCELLED', 'DEAD_LETTER') AND updated_at <= ?`, []any{deliveryCutoff}},
			{"delete disconnected sessions", `DELETE FROM gateway_sessions WHERE status = 'DISCONNECTED' AND disconnected_at <= ?`, []any{sessionCutoff}},
			{"delete old audit records", `DELETE FROM audit_logs WHERE created_at <= ?`, []any{auditCutoff}},
			{"delete old moderation records", `DELETE FROM moderation_logs WHERE created_at <= ?`, []any{moderationCutoff}},
			{"delete old metric snapshots", `DELETE FROM metrics_snapshots WHERE recorded_at <= ?`, []any{metricsCutoff}},
			{"delete processed system events", `DELETE FROM system_events WHERE processed_at IS NOT NULL AND processed_at <= ?`, []any{deliveryCutoff}},
			{"delete expired quarantined system events", `DELETE FROM system_events WHERE dead_lettered_at IS NOT NULL AND dead_lettered_at <= ?`, []any{deliveryCutoff}},
		}
		for _, step := range steps {
			if _, err := tx.ExecContext(ctx, step.query, step.args...); err != nil {
				return fmt.Errorf("%s: %w", step.name, err)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if c.retention.VacuumInterval <= 0 {
		return nil
	}
	c.vacuumMu.Lock()
	defer c.vacuumMu.Unlock()
	if !c.lastVacuum.IsZero() && c.now().Sub(c.lastVacuum) < c.retention.VacuumInterval {
		return nil
	}
	reclaimed, err := c.db.VacuumIfNeeded(ctx, c.retention.VacuumMinFreePages, c.retention.VacuumMinFreePercent)
	if err != nil {
		return fmt.Errorf("SQLite vacuum maintenance: %w", err)
	}
	c.lastVacuum = c.now()
	if reclaimed {
		c.log.Info().Str("component", "maintenance").Str("operation", "sqlite_vacuum").
			Int("min_free_pages", c.retention.VacuumMinFreePages).
			Int("min_free_percent", c.retention.VacuumMinFreePercent).
			Msg("SQLite database vacuum completed")
	}
	return nil
}

// Start runs cleanup immediately and then on the configured interval.
func (c *Cleaner) Start(ctx context.Context) {
	c.mu.Lock()
	if c.started {
		c.mu.Unlock()
		return
	}
	ctx, c.cancel = context.WithCancel(ctx)
	done := make(chan struct{})
	c.done = done
	c.started = true
	c.mu.Unlock()
	go func() {
		defer func() {
			close(done)
			c.mu.Lock()
			if c.done == done {
				c.started = false
				c.cancel = nil
				c.done = nil
			}
			c.mu.Unlock()
		}()
		ticker := time.NewTicker(c.retention.Interval)
		defer ticker.Stop()
		for {
			if err := c.runOnce(ctx); err != nil && ctx.Err() == nil {
				c.log.Error().Str("component", "maintenance").Str("operation", "maintenance").Err(err).Msg("maintenance cleanup failed")
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

// Stop cancels cleanup and waits for the current transaction to finish.
func (c *Cleaner) Stop(ctx context.Context) error {
	c.mu.Lock()
	if !c.started {
		c.mu.Unlock()
		return nil
	}
	cancel, done := c.cancel, c.done
	c.mu.Unlock()
	cancel()
	select {
	case <-done:
		c.mu.Lock()
		if c.done == done {
			c.started = false
			c.cancel = nil
			c.done = nil
		}
		c.mu.Unlock()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Ready reports whether the worker has been initialized and has not stopped.
func (c *Cleaner) Ready(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.started {
		return fmt.Errorf("retention worker is not started")
	}
	select {
	case <-c.done:
		return fmt.Errorf("retention worker has stopped")
	default:
		return nil
	}
}
