// Package systemevents dispatches durable SQLite-backed system events.
package systemevents

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/database"
)

const (
	batchSize          = 100
	maxHandlerAttempts = 5
)

var knownHandlerlessEventTypes = map[string]struct{}{
	"GatewayOwnershipChanged": {},
	"GuildRegistered":         {},
	"GuildUpdated":            {},
	"GuildRemoved":            {},
	"GuildSuspended":          {},
	"GuildReinstated":         {},
	"ChannelRegistered":       {},
	"ChannelUpdated":          {},
	"ChannelRemoved":          {},
	"ChannelSuspended":        {},
	"ChannelReinstated":       {},
	"WebhookRepaired":         {},
	"ChannelNeedsRepair":      {},
	"WebhookDeleted":          {},
	"UserBanned":              {},
	"UserUnbanned":            {},
}

// Event is one persisted internal event.
type Event struct {
	ID           int64
	Type         string
	ResourceID   *string
	Payload      json.RawMessage
	CreatedAt    int64
	AttemptCount int
}

// Handler consumes an event. Returning an error leaves it pending for retry.
type Handler func(context.Context, Event) error

// Worker dispatches pending events at least once and marks them processed only
// after every registered handler succeeds.
type Worker struct {
	db       *database.DB
	log      zerolog.Logger
	interval time.Duration
	now      func() time.Time

	mu       sync.RWMutex
	handlers map[string][]Handler
	cancel   context.CancelFunc
	done     chan struct{}
	started  bool
}

// New creates a system event worker.
func New(db *database.DB, interval time.Duration, log zerolog.Logger) *Worker {
	if interval <= 0 {
		interval = time.Second
	}
	return &Worker{db: db, interval: interval, log: log, now: time.Now, handlers: make(map[string][]Handler)}
}

// Register adds a handler for an event type. Register handlers before Start.
func (w *Worker) Register(eventType string, handler Handler) error {
	if strings.TrimSpace(eventType) == "" || handler == nil {
		return errors.New("system event type and handler are required")
	}
	w.mu.Lock()
	w.handlers[eventType] = append(w.handlers[eventType], handler)
	w.mu.Unlock()
	return nil
}

// ProcessOnce dispatches the oldest pending batch.
func (w *Worker) ProcessOnce(ctx context.Context) error {
	rows, err := w.db.Reader.QueryContext(ctx, `
		SELECT id, event_type, resource_id, payload_json, created_at, attempt_count
		FROM system_events
		WHERE processed_at IS NULL AND dead_lettered_at IS NULL
		ORDER BY id LIMIT ?`, batchSize)
	if err != nil {
		return fmt.Errorf("list pending system events: %w", err)
	}
	var events []Event
	for rows.Next() {
		var event Event
		var resource, payload sql.NullString
		if err := rows.Scan(&event.ID, &event.Type, &resource, &payload, &event.CreatedAt, &event.AttemptCount); err != nil {
			rows.Close()
			return fmt.Errorf("scan pending system event: %w", err)
		}
		if resource.Valid {
			event.ResourceID = &resource.String
		}
		event.Payload = json.RawMessage(payload.String)
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("read pending system events: %w", err)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close pending system events: %w", err)
	}

	for _, event := range events {
		if !json.Valid(event.Payload) {
			decodeErr := errors.New("invalid payload JSON")
			if recordErr := w.recordHandlerFailure(ctx, event, decodeErr.Error()); recordErr != nil {
				return errors.Join(
					fmt.Errorf("decode system event %d (%s): %w", event.ID, event.Type, decodeErr),
					fmt.Errorf("record system event failure: %w", recordErr),
				)
			}
			if event.AttemptCount+1 >= maxHandlerAttempts {
				w.log.Error().Int64("event_id", event.ID).Str("event_type", event.Type).
					Str("resource_id", value(event.ResourceID)).
					Int64("event_age_seconds", maxInt64(0, w.now().UTC().Unix()-event.CreatedAt)).
					Int("attempts", event.AttemptCount+1).Str("operation", "system_event").
					Str("result", "dead_letter").Msg("system event has malformed payload JSON")
			}
			return fmt.Errorf("decode system event %d (%s): %w", event.ID, event.Type, decodeErr)
		}
		w.mu.RLock()
		handlers := append([]Handler(nil), w.handlers[event.Type]...)
		w.mu.RUnlock()
		for _, handler := range handlers {
			if err := callHandler(ctx, event, handler); err != nil {
				if recordErr := w.recordHandlerFailure(ctx, event, "handler returned an error"); recordErr != nil {
					return errors.Join(
						fmt.Errorf("dispatch system event %d (%s): %w", event.ID, event.Type, err),
						fmt.Errorf("record system event failure: %w", recordErr),
					)
				}
				if event.AttemptCount+1 >= maxHandlerAttempts {
					w.log.Error().Int64("event_id", event.ID).Str("event_type", event.Type).
						Str("resource_id", value(event.ResourceID)).
						Int64("event_age_seconds", maxInt64(0, w.now().UTC().Unix()-event.CreatedAt)).
						Int("attempts", event.AttemptCount+1).Str("operation", "system_event").
						Str("result", "dead_letter").Err(err).Msg("system event exceeded its retry limit")
				}
				return fmt.Errorf("dispatch system event %d (%s): %w", event.ID, event.Type, err)
			}
		}
		if len(handlers) == 0 {
			if _, known := knownHandlerlessEventTypes[event.Type]; !known {
				if err := w.deadLetter(ctx, event, "unregistered event type"); err != nil {
					return fmt.Errorf("quarantine unknown system event %d: %w", event.ID, err)
				}
				w.log.Warn().Int64("event_id", event.ID).Str("event_type", event.Type).
					Str("resource_id", value(event.ResourceID)).
					Int64("event_age_seconds", maxInt64(0, w.now().UTC().Unix()-event.CreatedAt)).
					Str("operation", "system_event").Str("result", "dead_letter").
					Msg("unknown system event quarantined")
				continue
			}
			w.log.Info().Int64("event_id", event.ID).Str("event_type", event.Type).
				Str("resource_id", value(event.ResourceID)).Str("operation", "system_event").
				Str("result", "processed").Msg("known handlerless system event processed")
		}
		result, err := w.db.Writer.ExecContext(ctx,
			`UPDATE system_events SET processed_at = ? WHERE id = ? AND processed_at IS NULL`, w.now().UTC().Unix(), event.ID)
		if err != nil {
			return fmt.Errorf("mark system event %d processed: %w", event.ID, err)
		}
		if n, err := result.RowsAffected(); err != nil {
			return fmt.Errorf("read system event update result: %w", err)
		} else if n == 0 {
			continue
		}
	}
	return nil
}

func callHandler(ctx context.Context, event Event, handler Handler) (err error) {
	defer func() {
		if recover() != nil {
			err = errors.New("system event handler panicked")
		}
	}()
	return handler(ctx, event)
}

func (w *Worker) recordHandlerFailure(ctx context.Context, event Event, reason string) error {
	attempt := event.AttemptCount + 1
	var deadLetteredAt any
	if attempt >= maxHandlerAttempts {
		deadLetteredAt = w.now().UTC().Unix()
	}
	result, err := w.db.Writer.ExecContext(ctx, `
		UPDATE system_events
		SET attempt_count = attempt_count + 1, last_error = ?,
		    dead_lettered_at = COALESCE(?, dead_lettered_at)
		WHERE id = ? AND processed_at IS NULL AND dead_lettered_at IS NULL`,
		reason, deadLetteredAt, event.ID)
	if err != nil {
		return err
	}
	if _, err := result.RowsAffected(); err != nil {
		return fmt.Errorf("read failed event update result: %w", err)
	}
	return nil
}

func (w *Worker) deadLetter(ctx context.Context, event Event, reason string) error {
	result, err := w.db.Writer.ExecContext(ctx, `
		UPDATE system_events SET dead_lettered_at = ?, last_error = ?
		WHERE id = ? AND processed_at IS NULL AND dead_lettered_at IS NULL`,
		w.now().UTC().Unix(), reason, event.ID)
	if err != nil {
		return err
	}
	if _, err := result.RowsAffected(); err != nil {
		return fmt.Errorf("read quarantined event update result: %w", err)
	}
	return nil
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func value(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

// Start runs one serialized dispatcher until the context is cancelled.
func (w *Worker) Start(ctx context.Context) {
	w.mu.Lock()
	if w.started {
		w.mu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	w.cancel, w.done, w.started = cancel, make(chan struct{}), true
	done := w.done
	w.mu.Unlock()
	go func() {
		defer func() {
			close(done)
			w.mu.Lock()
			if w.done == done {
				w.started = false
			}
			w.mu.Unlock()
		}()
		ticker := time.NewTicker(w.interval)
		defer ticker.Stop()
		for {
			if runCtx.Err() != nil {
				return
			}
			if err := w.ProcessOnce(runCtx); err != nil && !errors.Is(err, context.Canceled) {
				w.log.Error().Str("component", "systemevents").Str("operation", "dispatch").Err(err).Msg("system event dispatch failed")
			}
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

// Stop cancels dispatch and waits for the current batch to finish.
func (w *Worker) Stop(ctx context.Context) error {
	w.mu.RLock()
	cancel, done, started := w.cancel, w.done, w.started
	w.mu.RUnlock()
	if !started {
		return nil
	}
	cancel()
	select {
	case <-done:
		w.mu.Lock()
		w.started = false
		w.mu.Unlock()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
