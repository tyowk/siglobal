package delivery

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/audit"
	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
	"github.com/tyowk/siglobal/internal/message"
	"github.com/tyowk/siglobal/internal/ratelimit"
	"github.com/tyowk/siglobal/internal/webhook"
)

const (
	StatusPending    = "PENDING"
	StatusProcessing = "PROCESSING"
	StatusDelivered  = "DELIVERED"
	StatusRetry      = "RETRY"
	StatusFailed     = "FAILED"
	StatusCancelled  = "CANCELLED"
	StatusDeadLetter = "DEAD_LETTER"
	StatusUnknown    = "UNKNOWN"

	defaultPollInterval = time.Second
	defaultJobLease     = 2 * time.Minute
	defaultSendTimeout  = 20 * time.Second
	maxRetryDelay       = time.Hour
	maxDiscordContent   = 2000
	maxComponentText    = 4000
)

// Config controls bounded worker concurrency and retry behavior.
type Config struct {
	Workers             int
	MaxAttempts         int
	Poll                time.Duration
	JobLease            time.Duration
	SendTimeout         time.Duration
	RateLimitBurst      int
	RateLimitWindow     time.Duration
	RateLimitMaxEntries int
}

// Metrics is the bounded counter interface used for delivery operations.
type Metrics interface{ Inc(string) }

func (c *Config) defaults() {
	if c.Workers < 1 {
		c.Workers = 8
	}
	if c.MaxAttempts < 1 {
		c.MaxAttempts = 10
	}
	if c.Poll <= 0 {
		c.Poll = defaultPollInterval
	}
	if c.JobLease <= 0 {
		c.JobLease = defaultJobLease
	}
	if c.SendTimeout <= 0 {
		c.SendTimeout = defaultSendTimeout
	}
	if c.RateLimitBurst <= 0 {
		c.RateLimitBurst = 5
	}
	if c.RateLimitWindow <= 0 {
		c.RateLimitWindow = time.Second
	}
	if c.RateLimitMaxEntries <= 0 {
		c.RateLimitMaxEntries = 50000
	}
}

// Engine durably processes queued Discord deliveries.
type Engine struct {
	db          *database.DB
	webhooks    *webhook.Manager
	executor    Executor
	cfg         Config
	log         zerolog.Logger
	metrics     Metrics
	now         func() time.Time
	jitter      func(time.Duration) time.Duration
	rateLimiter *ratelimit.Limiter

	wake    chan struct{}
	mu      sync.Mutex
	cancel  context.CancelFunc
	done    chan struct{}
	started bool
}

// SetMetrics enables low-cardinality delivery counters.
func (e *Engine) SetMetrics(m Metrics) { e.metrics = m }

// New creates a delivery engine using the Discord webhook API.
func New(db *database.DB, webhooks *webhook.Manager, apiBase string, cfg Config, log zerolog.Logger) *Engine {
	cfg.defaults()
	return newEngine(db, webhooks, NewHTTPExecutor(apiBase, cfg.SendTimeout), cfg, log)
}

func newEngine(db *database.DB, webhooks *webhook.Manager, executor Executor, cfg Config, log zerolog.Logger) *Engine {
	cfg.defaults()
	return &Engine{
		db: db, webhooks: webhooks, executor: executor, cfg: cfg, log: log,
		now: time.Now, jitter: randomJitter, wake: make(chan struct{}, 1),
		rateLimiter: ratelimit.New(cfg.RateLimitMaxEntries, time.Hour),
	}
}

// Start starts the configured workers. Calling it more than once is harmless.
func (e *Engine) Start(ctx context.Context) {
	e.mu.Lock()
	if e.started {
		e.mu.Unlock()
		return
	}
	ctx, e.cancel = context.WithCancel(ctx)
	e.done = make(chan struct{})
	e.started = true
	done := e.done
	e.mu.Unlock()

	var workers sync.WaitGroup
	for i := 0; i < e.cfg.Workers; i++ {
		workers.Go(func() {
			e.runWorker(ctx)
		})
	}
	go func() {
		workers.Wait()
		close(done)
	}()
	e.Wake()
}

// Stop cancels workers and waits until active work has returned.
func (e *Engine) Stop(ctx context.Context) error {
	e.mu.Lock()
	if !e.started {
		e.mu.Unlock()
		return nil
	}
	cancel, done := e.cancel, e.done
	e.mu.Unlock()
	cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Ready reports whether the worker pool has been started and remains active.
func (e *Engine) Ready(context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.started {
		return errors.New("delivery workers are not started")
	}
	select {
	case <-e.done:
		return errors.New("delivery workers have stopped")
	default:
		return nil
	}
}

// Wake prompts workers to check the persistent queue without waiting for the
// polling interval.
func (e *Engine) Wake() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

func (e *Engine) runWorker(ctx context.Context) {
	t := time.NewTicker(e.cfg.Poll)
	defer t.Stop()
	for {
		if ctx.Err() != nil {
			return
		}
		worked, err := e.ProcessOne(ctx)
		if err != nil {
			e.log.Error().Str("component", "delivery").Str("operation", "process").
				Str("result", "error").Err(err).Msg("delivery job processing failed")
		}
		if worked {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-e.wake:
		case <-t.C:
		}
	}
}

// ProcessOne claims and processes at most one eligible job. It is exported so
// callers can run a worker synchronously and tests can exercise recovery.
func (e *Engine) ProcessOne(ctx context.Context) (bool, error) {
	j, err := e.claim(ctx)
	if err != nil || j == nil {
		return false, err
	}
	err = e.process(ctx, j)
	if observer, ok := e.metrics.(interface{ Observe(string, time.Duration) }); ok {
		observer.Observe("delivery_latency_seconds", e.now().Sub(time.Unix(j.createdAt, 0)))
	}
	return true, err
}

type job struct {
	queueID, deliveryID int64
	leaseExpiresAt      int64
	messageID           string
	guildID             string
	channelID           string
	webhookID           string
	webhookMessageID    string
	operation           string
	priorStatus         string
	attempts            int
	createdAt           int64
}

// UnknownJob is an ambiguous delivery that requires an operator decision.
type UnknownJob struct {
	QueueID              int64
	GlobalMessageID      string
	DestinationGuildID   string
	DestinationChannelID string
	Operation            string
	Attempts             int
	LastError            string
	WebhookID            string
	WebhookMessageID     string
	CreatedAt            int64
}

// ListUnknown returns one cursor-paginated page of ambiguous delivery jobs.
func (e *Engine) ListUnknown(ctx context.Context, opts auth.ListOptions) ([]UnknownJob, int64, error) {
	if opts.Limit < 1 || opts.Limit > 100 || opts.AfterID < 0 {
		return nil, 0, &auth.InvalidInputError{Message: "invalid pagination options"}
	}
	op, direction := ">", "ASC"
	cursor := opts.AfterID
	if opts.Desc {
		op, direction = "<", "DESC"
		if cursor == 0 {
			cursor = int64(^uint64(0) >> 1)
		}
	}
	rows, err := e.db.Reader.QueryContext(ctx, `
		SELECT q.id, d.global_message_id, d.destination_guild_id, d.destination_channel_id,
		       q.operation, q.attempts, COALESCE(d.last_error, ''), COALESCE(d.webhook_id, ''),
		       COALESCE(d.webhook_message_id, ''), q.created_at
		FROM delivery_queue q JOIN message_deliveries d ON d.id = q.delivery_id
		WHERE q.status = 'UNKNOWN' AND q.id `+op+` ?
		ORDER BY q.id `+direction+` LIMIT ?`, cursor, opts.Limit+1)
	if err != nil {
		return nil, 0, fmt.Errorf("list unknown delivery jobs: %w", err)
	}
	defer rows.Close()
	jobs := make([]UnknownJob, 0, opts.Limit+1)
	for rows.Next() {
		var j UnknownJob
		if err := rows.Scan(&j.QueueID, &j.GlobalMessageID, &j.DestinationGuildID, &j.DestinationChannelID,
			&j.Operation, &j.Attempts, &j.LastError, &j.WebhookID, &j.WebhookMessageID, &j.CreatedAt); err != nil {
			return nil, 0, fmt.Errorf("scan unknown delivery job: %w", err)
		}
		jobs = append(jobs, j)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("read unknown delivery jobs: %w", err)
	}
	if len(jobs) <= opts.Limit {
		return jobs, 0, nil
	}
	jobs = jobs[:opts.Limit]
	next := jobs[len(jobs)-1].QueueID
	return jobs, next, nil
}

// ReconcileUnknown records an operator-confirmed outcome. RETRY is explicit
// because retrying an ambiguous CREATE can produce a duplicate Discord message.
func (e *Engine) ReconcileUnknown(ctx context.Context, actor string, queueID int64, outcome, discordMessageID, requestID string) error {
	if queueID < 1 {
		return &auth.InvalidInputError{Message: "queue_id must be positive"}
	}
	if outcome != "DELIVERED" && outcome != "RETRY" {
		return &auth.InvalidInputError{Message: "outcome must be DELIVERED or RETRY"}
	}
	if outcome == "DELIVERED" && discordMessageID != "" && !auth.ValidGuildID(discordMessageID) {
		return &auth.InvalidInputError{Message: "discord_message_id must be a numeric Discord ID"}
	}
	if outcome == "RETRY" && discordMessageID != "" {
		return &auth.InvalidInputError{Message: "discord_message_id is only valid for a confirmed CREATE"}
	}

	now := e.now().UTC().Unix()
	reconciledOperation := ""
	err := e.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var operation, deliveryStatus, webhookID, globalID string
		err := tx.QueryRowContext(ctx, `
			SELECT q.operation, d.status, COALESCE(d.webhook_id, ''), d.global_message_id
			FROM delivery_queue q JOIN message_deliveries d ON d.id = q.delivery_id
			WHERE q.id = ? AND q.status = 'UNKNOWN'`, queueID).
			Scan(&operation, &deliveryStatus, &webhookID, &globalID)
		if errors.Is(err, sql.ErrNoRows) {
			return auth.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("load unknown delivery job: %w", err)
		}
		reconciledOperation = operation
		if outcome == "DELIVERED" {
			switch operation {
			case "CREATE":
				if discordMessageID == "" || webhookID == "" {
					return &auth.InvalidInputError{Message: "confirmed CREATE requires discord_message_id"}
				}
				if _, err := tx.ExecContext(ctx, `
					UPDATE message_deliveries
					SET status = 'DELIVERED', webhook_message_id = ?, last_error = NULL, updated_at = ?
					WHERE id = (SELECT delivery_id FROM delivery_queue WHERE id = ?)`, discordMessageID, now, queueID); err != nil {
					return fmt.Errorf("record confirmed message mapping: %w", err)
				}
			case "EDIT":
				if discordMessageID != "" || deliveryStatus != StatusDelivered {
					return &auth.InvalidInputError{Message: "confirmed EDIT must not include discord_message_id"}
				}
				if _, err := tx.ExecContext(ctx, `
					UPDATE message_deliveries SET last_error = NULL, updated_at = ?
					WHERE id = (SELECT delivery_id FROM delivery_queue WHERE id = ?)`, now, queueID); err != nil {
					return fmt.Errorf("clear confirmed edit error: %w", err)
				}
			case "DELETE":
				if discordMessageID != "" || deliveryStatus != StatusDelivered {
					return &auth.InvalidInputError{Message: "confirmed DELETE must not include discord_message_id"}
				}
				if _, err := tx.ExecContext(ctx, `
					UPDATE message_deliveries SET status = 'CANCELLED', last_error = NULL, updated_at = ?
					WHERE id = (SELECT delivery_id FROM delivery_queue WHERE id = ?)`, now, queueID); err != nil {
					return fmt.Errorf("record confirmed message deletion: %w", err)
				}
				if _, err := tx.ExecContext(ctx, `
					UPDATE messages SET deletion_status = 'DELETED', updated_at = ?
					WHERE id = ? AND deletion_status = 'REQUESTED'
					  AND NOT EXISTS (
					    SELECT 1 FROM message_deliveries
					    WHERE global_message_id = ?
					      AND status IN ('PENDING', 'PROCESSING', 'RETRY', 'DELIVERED', 'UNKNOWN')
					  )`, now, globalID, globalID); err != nil {
					return fmt.Errorf("complete reconciled message deletion: %w", err)
				}
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE delivery_queue SET status = 'DELIVERED', lease_expires_at = NULL, updated_at = ?
				WHERE id = ? AND status = 'UNKNOWN'`, now, queueID); err != nil {
				return fmt.Errorf("complete reconciled delivery job: %w", err)
			}
		} else {
			if operation == "CREATE" && deliveryStatus != StatusUnknown {
				return fmt.Errorf("CREATE delivery has inconsistent status %q", deliveryStatus)
			}
			if operation == "CREATE" {
				if _, err := tx.ExecContext(ctx, `
					UPDATE message_deliveries SET status = 'RETRY', last_error = NULL, updated_at = ?
					WHERE id = (SELECT delivery_id FROM delivery_queue WHERE id = ?)`, now, queueID); err != nil {
					return fmt.Errorf("retry reconciled create delivery: %w", err)
				}
			} else if deliveryStatus != StatusDelivered {
				return fmt.Errorf("mapped delivery has inconsistent status %q", deliveryStatus)
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE delivery_queue SET status = 'RETRY', next_attempt_at = ?, lease_expires_at = NULL, updated_at = ?
				WHERE id = ? AND status = 'UNKNOWN'`, now, now, queueID); err != nil {
				return fmt.Errorf("retry reconciled delivery job: %w", err)
			}
		}
		return audit.Write(ctx, tx, audit.Entry{
			ActorID: actor, Action: "delivery.reconcile", ResourceType: "delivery",
			ResourceID: fmt.Sprint(queueID), RequestID: requestID, Result: audit.ResultSuccess,
			At: time.Unix(now, 0), Metadata: map[string]any{
				"outcome": outcome, "operation": operation, "global_message_id": globalID,
			},
		})
	})
	if err != nil {
		return err
	}
	if outcome == "DELIVERED" && reconciledOperation == "CREATE" && e.metrics != nil {
		e.metrics.Inc("messages_delivered_total")
	}
	if outcome == "RETRY" {
		if e.metrics != nil {
			e.metrics.Inc("delivery_retries_total")
		}
		e.Wake()
	}
	return nil
}

func (e *Engine) claim(ctx context.Context) (*job, error) {
	var out *job
	err := e.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		nowTime := e.now()
		now := nowTime.Unix()
		// Expired leases are recoverable after a worker crash or process restart.
		if _, err := tx.ExecContext(ctx, `
			UPDATE delivery_queue
			SET status = 'RETRY', lease_expires_at = NULL, next_attempt_at = ?, updated_at = ?
			WHERE status = 'PROCESSING' AND lease_expires_at <= ?`, now, now, now); err != nil {
			return fmt.Errorf("recover expired delivery leases: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE message_deliveries
			SET status = 'RETRY', updated_at = ?
			WHERE status = 'PROCESSING' AND id IN (
				SELECT delivery_id FROM delivery_queue WHERE status = 'RETRY'
			)`, now); err != nil {
			return fmt.Errorf("recover delivery states: %w", err)
		}

		var j job
		err := tx.QueryRowContext(ctx, `
			SELECT q.id, d.id, d.global_message_id, d.destination_guild_id, d.destination_channel_id,
			       COALESCE(d.webhook_id, ''), COALESCE(d.webhook_message_id, ''), q.operation, d.status, q.attempts, q.created_at
			FROM delivery_queue q
			JOIN message_deliveries d ON d.id = q.delivery_id
			WHERE q.status IN ('PENDING', 'RETRY')
			  AND q.next_attempt_at <= ?
			  AND NOT EXISTS (
			    SELECT 1
			    FROM message_deliveries earlier
			    JOIN delivery_queue earlier_q ON earlier_q.delivery_id = earlier.id
			    WHERE earlier.destination_channel_id = d.destination_channel_id
			      AND earlier.id < d.id
			      AND earlier_q.status NOT IN ('DELIVERED', 'FAILED', 'CANCELLED', 'DEAD_LETTER')
			  )
			    AND NOT EXISTS (
			      SELECT 1 FROM delivery_queue earlier_q
			      WHERE earlier_q.delivery_id = d.id AND earlier_q.id < q.id
			        AND earlier_q.status NOT IN ('DELIVERED', 'FAILED', 'CANCELLED', 'DEAD_LETTER')
			    )
			ORDER BY q.next_attempt_at, q.id
			LIMIT 1`, now).Scan(&j.queueID, &j.deliveryID, &j.messageID, &j.guildID, &j.channelID,
			&j.webhookID, &j.webhookMessageID, &j.operation, &j.priorStatus, &j.attempts, &j.createdAt)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("select delivery job: %w", err)
		}
		lease := nowTime.Add(e.cfg.JobLease).Unix()
		res, err := tx.ExecContext(ctx, `
			UPDATE delivery_queue
			SET status = 'PROCESSING', lease_expires_at = ?, updated_at = ?
			WHERE id = ? AND status IN ('PENDING', 'RETRY')`, lease, now, j.queueID)
		if err != nil {
			return fmt.Errorf("claim delivery job: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return nil
		}
		if _, err := tx.ExecContext(ctx, `UPDATE message_deliveries SET status = 'PROCESSING', updated_at = ? WHERE id = ?`, now, j.deliveryID); err != nil {
			return fmt.Errorf("mark delivery processing: %w", err)
		}
		j.leaseExpiresAt = lease
		out = &j
		return nil
	})
	if err != nil {
		return nil, err
	}
	if out != nil && out.operation != "CREATE" && out.webhookID != "" && out.webhookMessageID != "" {
		out.priorStatus = StatusDelivered
	}
	return out, nil
}

type outgoing struct {
	globalID        string
	sourceGuild     string
	sourceGuildName string
	sourceChannelID string
	sourceMessageID string
	authorName      string
	avatarURL       string
	content         string
	embeds          []json.RawMessage
	attachments     []storedAttachment
	stickers        []storedSticker
	replyFallback   string
}

type storedAttachment struct {
	Filename    string
	ContentType string
	URL         string
}

type storedSticker struct {
	Name string
	URL  string
}

func (e *Engine) process(ctx context.Context, j *job) error {
	if j.operation == "CREATE" {
		destState, err := e.destinationState(ctx, j.channelID)
		if err != nil {
			return err
		}
		switch destState {
		case "MISSING":
			return e.finish(ctx, j, StatusCancelled, "destination_unregistered", 0, nil)
		case "INACTIVE":
			return e.retryWithoutAttempt(ctx, j, "destination_inactive", e.cfg.Poll)
		}
	}

	msg, err := e.loadMessage(ctx, j.messageID, j.guildID, j.channelID)
	if err != nil {
		return e.finish(ctx, j, StatusFailed, "message_unavailable", 0, err)
	}
	if j.attempts >= e.cfg.MaxAttempts {
		return e.finish(ctx, j, StatusDeadLetter, "maximum_attempts_exceeded", 0, nil)
	}
	if j.operation != "CREATE" {
		return e.processMapped(ctx, j, msg)
	}

	if e.metrics != nil {
		e.metrics.Inc("webhook_rotations_total")
	}
	selected, err := e.webhooks.Select(ctx, j.channelID)
	if err != nil {
		if limited, ok := err.(*webhook.RateLimitedError); ok {
			delay := limited.Until.Sub(e.now())
			if delay <= 0 {
				delay = e.cfg.Poll
			}
			return e.retryWithoutAttempt(ctx, j, "webhooks_rate_limited", delay)
		}
		if errors.Is(err, webhook.ErrNoHealthyWebhook) {
			return e.retryWithoutAttempt(ctx, j, "no_healthy_webhook", e.cfg.Poll)
		}
		return fmt.Errorf("select webhook: %w", err)
	}
	if allowed, delay := e.rateLimiter.Allow("webhook:"+selected.WebhookID, e.cfg.RateLimitBurst, e.cfg.RateLimitWindow, e.now()); !allowed {
		return e.retryWithoutAttempt(ctx, j, "webhook_local_rate_limit", delay)
	}

	attempt, err := e.beginAttempt(ctx, j, selected.WebhookID)
	if err != nil {
		return err
	}
	if attempt > e.cfg.MaxAttempts {
		return e.finish(ctx, j, StatusDeadLetter, "maximum_attempts_exceeded", 0, nil)
	}

	sendCtx, cancel := context.WithTimeout(ctx, e.cfg.SendTimeout)
	if e.metrics != nil {
		e.metrics.Inc("webhook_requests_total")
	}
	initialPayload, formatErr := formatMessage(msg)
	if formatErr != nil {
		cancel()
		return e.finish(ctx, j, StatusFailed, "message_format_invalid", 0, formatErr)
	}
	resp, sendErr := e.executor.Execute(sendCtx, selected, initialPayload)
	cancel()
	if sendErr != nil {
		if e.metrics != nil {
			e.metrics.Inc("webhook_errors_total")
		}
		reportCtx, cancel := e.persistenceContext(ctx)
		reportErr := e.webhooks.Report(reportCtx, selected.WebhookID, webhook.Result{NetworkError: true})
		cancel()
		if reportErr != nil {
			e.logWebhookReportError(reportErr)
		}
		persistCtx, persistCancel := e.persistenceContext(ctx)
		defer persistCancel()
		return e.finish(persistCtx, j, StatusUnknown, "discord_outcome_unknown", 0, sendErr)
	}

	report := webhook.Result{StatusCode: resp.StatusCode, RetryAfter: resp.RetryAfter}
	if resp.StatusCode >= 400 && e.metrics != nil {
		e.metrics.Inc("webhook_errors_total")
	}
	reportCtx, cancelReport := e.persistenceContext(ctx)
	reportErr := e.webhooks.Report(reportCtx, selected.WebhookID, report)
	cancelReport()
	if reportErr != nil {
		e.logWebhookReportError(reportErr)
	}
	persistCtx, persistCancel := e.persistenceContext(ctx)
	defer persistCancel()

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300 && auth.ValidGuildID(resp.MessageID):
		err := e.markDelivered(persistCtx, j, selected.WebhookID, resp.MessageID)
		if err != nil {
			return err
		}
		if e.metrics != nil {
			e.metrics.Inc("messages_delivered_total")
		}
		return nil
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return e.finish(persistCtx, j, StatusUnknown, "discord_response_missing_message_id", 0, nil)
	case resp.StatusCode == http.StatusTooManyRequests:
		delay := resp.RetryAfter
		if delay <= 0 {
			delay = time.Second * 5
		}
		return e.retryAfterAttempt(persistCtx, j, "discord_rate_limited", delay, attempt)
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden ||
		resp.StatusCode == http.StatusNotFound || resp.StatusCode >= 500:
		return e.retryAfterAttempt(persistCtx, j, fmt.Sprintf("discord_%d", resp.StatusCode), e.backoff(attempt), attempt)
	case resp.StatusCode >= 400:
		return e.finish(persistCtx, j, StatusFailed, fmt.Sprintf("discord_%d", resp.StatusCode), 0, nil)
	default:
		return e.finish(persistCtx, j, StatusFailed, fmt.Sprintf("discord_unexpected_status_%d", resp.StatusCode), 0, nil)
	}
}

func (e *Engine) processMapped(ctx context.Context, j *job, msg *outgoing) error {
	if j.webhookID == "" || j.webhookMessageID == "" {
		if j.priorStatus != StatusDelivered {
			if j.operation == "DELETE" {
				return e.completeUnmappedDelete(ctx, j)
			}
			return e.finish(ctx, j, StatusCancelled, "message_not_delivered", 0, nil)
		}
		return e.finish(ctx, j, StatusFailed, "delivery_mapping_missing", 0, nil)
	}
	selected, err := e.webhooks.SelectByID(ctx, j.webhookID)
	if errors.Is(err, auth.ErrNotFound) {
		return e.finish(ctx, j, StatusCancelled, "mapped_webhook_missing", 0, nil)
	}
	if err != nil {
		return fmt.Errorf("load mapped webhook: %w", err)
	}
	if allowed, delay := e.rateLimiter.Allow("webhook:"+selected.WebhookID, e.cfg.RateLimitBurst, e.cfg.RateLimitWindow, e.now()); !allowed {
		return e.retryWithoutAttempt(ctx, j, "webhook_local_rate_limit", delay)
	}
	attempt, err := e.beginAttempt(ctx, j, selected.WebhookID)
	if err != nil {
		return err
	}
	if attempt > e.cfg.MaxAttempts {
		return e.finish(ctx, j, StatusDeadLetter, "maximum_attempts_exceeded", 0, nil)
	}
	sendCtx, cancel := context.WithTimeout(ctx, e.cfg.SendTimeout)
	if e.metrics != nil {
		e.metrics.Inc("webhook_requests_total")
	}
	payload := Payload{}
	if j.operation != "DELETE" {
		var formatErr error
		payload, formatErr = formatMessage(msg)
		if formatErr != nil {
			cancel()
			return e.finish(ctx, j, StatusFailed, "message_format_invalid", 0, formatErr)
		}
	}
	resp, sendErr := e.executor.Modify(sendCtx, selected, j.operation, j.webhookMessageID, payload)
	cancel()
	if sendErr != nil {
		if e.metrics != nil {
			e.metrics.Inc("webhook_errors_total")
		}
		reportCtx, reportCancel := e.persistenceContext(ctx)
		reportErr := e.webhooks.Report(reportCtx, selected.WebhookID, webhook.Result{NetworkError: true})
		reportCancel()
		if reportErr != nil {
			e.logWebhookReportError(reportErr)
		}
		persistCtx, persistCancel := e.persistenceContext(ctx)
		defer persistCancel()
		return e.retryAfterAttempt(persistCtx, j, "discord_outcome_retryable", e.backoff(attempt), attempt)
	}

	isAlreadyDeleted := j.operation == "DELETE" && resp.StatusCode == http.StatusNotFound
	if resp.StatusCode >= 400 && !isAlreadyDeleted && e.metrics != nil {
		e.metrics.Inc("webhook_errors_total")
	}
	if !isAlreadyDeleted {
		reportCtx, reportCancel := e.persistenceContext(ctx)
		reportErr := e.webhooks.Report(reportCtx, selected.WebhookID,
			webhook.Result{StatusCode: resp.StatusCode, RetryAfter: resp.RetryAfter})
		reportCancel()
		if reportErr != nil {
			e.logWebhookReportError(reportErr)
		}
	}
	persistCtx, persistCancel := e.persistenceContext(ctx)
	defer persistCancel()
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300 || isAlreadyDeleted:
		return e.completeMapped(persistCtx, j)
	case resp.StatusCode == http.StatusTooManyRequests:
		delay := resp.RetryAfter
		if delay <= 0 {
			delay = 5 * time.Second
		}
		return e.retryAfterAttempt(persistCtx, j, "discord_rate_limited", delay, attempt)
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden || resp.StatusCode >= 500:
		return e.retryAfterAttempt(persistCtx, j, fmt.Sprintf("discord_%d", resp.StatusCode), e.backoff(attempt), attempt)
	case resp.StatusCode >= 400:
		return e.finish(persistCtx, j, StatusFailed, fmt.Sprintf("discord_%d", resp.StatusCode), 0, nil)
	default:
		return e.finish(persistCtx, j, StatusFailed, fmt.Sprintf("discord_unexpected_status_%d", resp.StatusCode), 0, nil)
	}
}

func (e *Engine) completeUnmappedDelete(ctx context.Context, j *job) error {
	return e.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		now := e.now().Unix()
		res, err := tx.ExecContext(ctx, `
			UPDATE delivery_queue SET status = 'DELIVERED', lease_expires_at = NULL, updated_at = ?
			WHERE id = ? AND status = 'PROCESSING' AND lease_expires_at = ? AND lease_expires_at > ?`,
			now, j.queueID, j.leaseExpiresAt, now)
		if err != nil {
			return fmt.Errorf("complete unmapped delete job: %w", err)
		}
		if err := requireOneRow(res, "delivery job"); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `
			UPDATE messages SET deletion_status = 'DELETED', updated_at = ?
			WHERE id = ? AND deletion_status = 'REQUESTED'
			  AND NOT EXISTS (
			    SELECT 1 FROM message_deliveries
			    WHERE global_message_id = ?
			      AND status IN ('PENDING', 'PROCESSING', 'RETRY', 'DELIVERED', 'UNKNOWN')
			  )`, now, j.messageID, j.messageID)
		if err != nil {
			return fmt.Errorf("complete unmapped message deletion: %w", err)
		}
		return nil
	})
}

func (e *Engine) completeMapped(ctx context.Context, j *job) error {
	return e.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		now := e.now().Unix()
		res, err := tx.ExecContext(ctx, `
			UPDATE delivery_queue SET status = 'DELIVERED', lease_expires_at = NULL, updated_at = ?
			WHERE id = ? AND status = 'PROCESSING' AND lease_expires_at = ? AND lease_expires_at > ?`,
			now, j.queueID, j.leaseExpiresAt, now)
		if err != nil {
			return fmt.Errorf("complete mapped delivery job: %w", err)
		}
		if err := requireOneRow(res, "delivery job"); err != nil {
			return err
		}
		if j.operation == "DELETE" {
			res, err = tx.ExecContext(ctx, `UPDATE message_deliveries SET status = 'CANCELLED', updated_at = ? WHERE id = ? AND status = 'PROCESSING'`, now, j.deliveryID)
			if err != nil {
				return fmt.Errorf("complete deleted delivery mapping: %w", err)
			}
			if err := requireOneRow(res, "delivery mapping"); err != nil {
				return err
			}
			_, err = tx.ExecContext(ctx, `
				UPDATE messages SET deletion_status = 'DELETED', updated_at = ?
				WHERE id = ? AND deletion_status = 'REQUESTED'
				  AND NOT EXISTS (
				    SELECT 1 FROM message_deliveries
				    WHERE global_message_id = ?
				      AND status IN ('PENDING', 'PROCESSING', 'RETRY', 'DELIVERED', 'UNKNOWN')
				  )`, now, j.messageID, j.messageID)
			if err != nil {
				return fmt.Errorf("complete message deletion: %w", err)
			}
			return nil
		}
		res, err = tx.ExecContext(ctx, `UPDATE message_deliveries SET status = 'DELIVERED', updated_at = ? WHERE id = ? AND status = 'PROCESSING'`, now, j.deliveryID)
		if err != nil {
			return fmt.Errorf("complete edited delivery mapping: %w", err)
		}
		return requireOneRow(res, "delivery mapping")
	})
}

func (e *Engine) destinationState(ctx context.Context, channelID string) (string, error) {
	var status, guildStatus string
	err := e.db.Reader.QueryRowContext(ctx, `
		SELECT c.status, g.status
		FROM channels c JOIN guilds g ON g.guild_id = c.guild_id
		WHERE c.channel_id = ?`, channelID).Scan(&status, &guildStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return "MISSING", nil
	}
	if err != nil {
		return "", fmt.Errorf("check delivery destination: %w", err)
	}
	if status != "ACTIVE" || guildStatus != "ACTIVE" {
		return "INACTIVE", nil
	}
	return "ACTIVE", nil
}

func (e *Engine) loadMessage(ctx context.Context, messageID, destinationGuildID, destinationChannelID string) (*outgoing, error) {
	var m outgoing
	var avatar, reference sql.NullString
	err := e.db.Reader.QueryRowContext(ctx, `
		SELECT m.id, m.source_guild_id, COALESCE(g.name, m.source_guild_id),
		       m.source_channel_id, m.source_message_id,
		       COALESCE(NULLIF(u.global_name, ''), u.username), u.avatar_url, m.content, m.reference_message_id
		FROM messages m JOIN users u ON u.discord_user_id = m.author_id
		LEFT JOIN guilds g ON g.guild_id = m.source_guild_id
		WHERE m.id = ?`, messageID).Scan(
		&m.globalID, &m.sourceGuild, &m.sourceGuildName, &m.sourceChannelID, &m.sourceMessageID,
		&m.authorName, &avatar, &m.content, &reference)
	if err != nil {
		return nil, fmt.Errorf("load delivery message: %w", err)
	}
	if avatar.Valid {
		m.avatarURL = avatar.String
	}
	if reference.Valid && reference.String != "" {
		if err := e.loadReply(ctx, &m, reference.String, destinationGuildID, destinationChannelID); err != nil {
			return nil, err
		}
	}

	rows, err := e.db.Reader.QueryContext(ctx, `SELECT embed_json FROM message_embeds WHERE message_id = ? ORDER BY embed_index`, messageID)
	if err != nil {
		return nil, fmt.Errorf("load delivery embeds: %w", err)
	}
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			rows.Close()
			return nil, err
		}
		m.embeds = append(m.embeds, json.RawMessage(raw))
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	rows, err = e.db.Reader.QueryContext(ctx, `SELECT filename, content_type, original_url FROM message_attachments WHERE message_id = ? ORDER BY id`, messageID)
	if err != nil {
		return nil, fmt.Errorf("load delivery attachments: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var a storedAttachment
		if err := rows.Scan(&a.Filename, &a.ContentType, &a.URL); err != nil {
			return nil, err
		}
		m.attachments = append(m.attachments, a)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()

	rows, err = e.db.Reader.QueryContext(ctx, `SELECT name, metadata_json FROM message_stickers WHERE message_id = ? ORDER BY id`, messageID)
	if err != nil {
		return nil, fmt.Errorf("load delivery stickers: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var sticker storedSticker
		var metadata sql.NullString
		if err := rows.Scan(&sticker.Name, &metadata); err != nil {
			return nil, fmt.Errorf("scan delivery sticker: %w", err)
		}
		if metadata.Valid {
			var data struct {
				URL string `json:"url"`
			}
			if err := json.Unmarshal([]byte(metadata.String), &data); err != nil {
				return nil, fmt.Errorf("decode sticker metadata: %w", err)
			}
			sticker.URL = data.URL
		}
		m.stickers = append(m.stickers, sticker)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &m, nil
}

func (e *Engine) loadReply(ctx context.Context, m *outgoing, sourceMessageID, destinationGuildID, destinationChannelID string) error {
	var (
		originalGlobalID string
		content          string
		author           string
		deleted          string
	)

	// A reply can target either a user's original Discord message or one of
	// our relayed webhook messages. Webhook messages are deliberately not
	// ingested as source messages, so resolve their destination mapping back
	// to the same global message before looking up the destination-specific
	// webhook ID for this delivery.
	err := e.db.Reader.QueryRowContext(ctx, `
		SELECT original.id, original.content,
		       COALESCE(NULLIF(u.global_name, ''), u.username), original.deletion_status
		FROM messages original
		JOIN users u ON u.discord_user_id = original.author_id
		WHERE original.source_guild_id = ? AND original.source_message_id = ?
		UNION ALL
		SELECT original.id, original.content,
		       COALESCE(NULLIF(u.global_name, ''), u.username), original.deletion_status
		FROM message_deliveries source_delivery
		JOIN messages original ON original.id = source_delivery.global_message_id
		JOIN users u ON u.discord_user_id = original.author_id
		WHERE source_delivery.destination_guild_id = ?
		  AND source_delivery.destination_channel_id = ?
		  AND source_delivery.webhook_message_id = ?
		  AND source_delivery.status = 'DELIVERED'
		LIMIT 1`,
		m.sourceGuild, sourceMessageID,
		m.sourceGuild, m.sourceChannelID, sourceMessageID,
	).Scan(&originalGlobalID, &content, &author, &deleted)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("load original reply message: %w", err)
	}

	// Link to the matching relay message in this destination channel.
	// Never reuse the source message ID in another channel.
	destinationMessageID := ""
	if deleted != "DELETED" {
		err = e.db.Reader.QueryRowContext(ctx, `
			SELECT webhook_message_id FROM message_deliveries
			WHERE global_message_id = ? AND destination_guild_id = ?
			  AND destination_channel_id = ? AND status = 'DELIVERED'
			  AND webhook_message_id != ''`,
			originalGlobalID, destinationGuildID, destinationChannelID,
		).Scan(&destinationMessageID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("load destination reply mapping: %w", err)
		}
	}

	replyLink := discordMessageURL(destinationGuildID, destinationChannelID, destinationMessageID)
	replyAuthor := escapeMarkdownLinkText(author)
	if replyLink == "" {
		m.replyFallback = fmt.Sprintf("**Replying to %s:**", replyAuthor)
	} else {
		m.replyFallback = fmt.Sprintf("**Replying to [%s](%s):**", replyAuthor, replyLink)
	}
	if deleted == "DELETED" {
		m.replyFallback += "\n>>> *(message deleted)*"
	} else if strings.TrimSpace(content) == "" {
		m.replyFallback += "\n>>> *(no text)*"
	} else {
		preview := truncateReplyPreview(strings.TrimSpace(content))
		m.replyFallback += "\n>>> " + preview
	}
	return nil
}

func (e *Engine) beginAttempt(ctx context.Context, j *job, webhookID string) (int, error) {
	var attempt int
	var renewedLease int64
	err := e.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		now := e.now().Unix()
		var currentLease int64
		if err := tx.QueryRowContext(ctx, `
			SELECT attempts, lease_expires_at FROM delivery_queue
			WHERE id = ? AND status = 'PROCESSING' AND lease_expires_at = ? AND lease_expires_at > ?`,
			j.queueID, j.leaseExpiresAt, now).Scan(&attempt, &currentLease); err != nil {
			return fmt.Errorf("read delivery attempts: %w", err)
		}
		attempt++
		renewedLease = e.now().Add(e.cfg.JobLease).Unix()
		if renewedLease <= currentLease {
			renewedLease = currentLease + 1
		}
		res, err := tx.ExecContext(ctx, `
			UPDATE delivery_queue SET attempts = ?, lease_expires_at = ?, updated_at = ?
			WHERE id = ? AND status = 'PROCESSING' AND lease_expires_at = ? AND lease_expires_at > ?`,
			attempt, renewedLease, now, j.queueID, j.leaseExpiresAt, now)
		if err != nil {
			return fmt.Errorf("increment delivery attempts: %w", err)
		}
		if err := requireOneRow(res, "delivery attempt"); err != nil {
			return err
		}
		res, err = tx.ExecContext(ctx, `UPDATE message_deliveries SET attempts = ?, webhook_id = ?, updated_at = ? WHERE id = ? AND status = 'PROCESSING'`, attempt, webhookID, now, j.deliveryID)
		if err != nil {
			return fmt.Errorf("record delivery attempt: %w", err)
		}
		if err := requireOneRow(res, "delivery mapping"); err != nil {
			return err
		}
		return nil
	})
	if err == nil {
		j.leaseExpiresAt = renewedLease
	}
	return attempt, err
}

func (e *Engine) markDelivered(ctx context.Context, j *job, webhookID, messageID string) error {
	return e.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		now := e.now().Unix()
		res, err := tx.ExecContext(ctx, `
			UPDATE message_deliveries
			SET status = 'DELIVERED', webhook_id = ?, webhook_message_id = ?, last_error = NULL, updated_at = ?
			WHERE id = ? AND status = 'PROCESSING'`, webhookID, messageID, now, j.deliveryID)
		if err != nil {
			return fmt.Errorf("store delivered message mapping: %w", err)
		}
		if err := requireOneRow(res, "delivery mapping"); err != nil {
			return err
		}
		res, err = tx.ExecContext(ctx, `
			UPDATE delivery_queue
			SET status = 'DELIVERED', lease_expires_at = NULL, updated_at = ?
			WHERE id = ? AND status = 'PROCESSING' AND lease_expires_at = ? AND lease_expires_at > ?`,
			now, j.queueID, j.leaseExpiresAt, now)
		if err != nil {
			return fmt.Errorf("complete delivery job: %w", err)
		}
		if err := requireOneRow(res, "delivery job"); err != nil {
			return err
		}
		return nil
	})
}

func (e *Engine) retryWithoutAttempt(ctx context.Context, j *job, reason string, delay time.Duration) error {
	return e.finish(ctx, j, StatusRetry, reason, delay, nil)
}

func (e *Engine) retryAfterAttempt(ctx context.Context, j *job, reason string, delay time.Duration, attempt int) error {
	if attempt >= e.cfg.MaxAttempts {
		return e.finish(ctx, j, StatusDeadLetter, reason, 0, nil)
	}
	return e.finish(ctx, j, StatusRetry, reason, delay, nil)
}

func (e *Engine) backoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := min(time.Second<<min(attempt-1, 12), maxRetryDelay)
	return e.jitter(d)
}

func (e *Engine) finish(ctx context.Context, j *job, status, reason string, delay time.Duration, cause error) error {
	reason = safeReason(reason)
	if cause != nil {
		e.log.Error().Str("component", "delivery").Str("operation", "finish").
			Str("delivery_id", fmt.Sprint(j.deliveryID)).Str("result", status).
			Str("reason", reason).Err(cause).Msg("delivery attempt completed")
	}
	err := e.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		now := e.now()
		next := retryAt(now.Unix(), delay)
		deliveryStatus := status
		if j.operation != "CREATE" {
			// A failed edit or delete does not erase the existing remote mapping.
			deliveryStatus = j.priorStatus
		}
		res, err := tx.ExecContext(ctx, `
			UPDATE message_deliveries SET status = ?, last_error = ?, updated_at = ?
			WHERE id = ? AND status = 'PROCESSING'`, deliveryStatus, reason, now.Unix(), j.deliveryID)
		if err != nil {
			return fmt.Errorf("update delivery state: %w", err)
		}
		if err := requireOneRow(res, "delivery state"); err != nil {
			return err
		}
		res, err = tx.ExecContext(ctx, `
			UPDATE delivery_queue
			SET status = ?, next_attempt_at = ?, lease_expires_at = NULL, updated_at = ?
			WHERE id = ? AND status = 'PROCESSING' AND lease_expires_at = ? AND lease_expires_at > ?`,
			status, next, now.Unix(), j.queueID, j.leaseExpiresAt, now.Unix())
		if err != nil {
			return fmt.Errorf("update delivery job: %w", err)
		}
		if err := requireOneRow(res, "delivery job"); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}
	if e.metrics != nil {
		switch status {
		case StatusRetry:
			e.metrics.Inc("delivery_retries_total")
		case StatusDeadLetter:
			e.metrics.Inc("delivery_deadletter_total")
			if j.operation == "CREATE" {
				e.metrics.Inc("messages_failed_total")
			}
		case StatusFailed:
			if j.operation == "CREATE" {
				e.metrics.Inc("messages_failed_total")
			}
		}
	}
	return nil
}

func (e *Engine) persistenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
}

func requireOneRow(res sql.Result, target string) error {
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("check %s update: %w", target, err)
	}
	if n != 1 {
		return fmt.Errorf("%s is no longer leased by this worker", target)
	}
	return nil
}

func retryAt(now int64, delay time.Duration) int64 {
	if delay <= 0 {
		return now
	}
	seconds := int64(delay / time.Second)
	if delay%time.Second > 0 {
		seconds++
	}
	const maxInt64 = int64(^uint64(0) >> 1)
	if now > maxInt64-seconds {
		return maxInt64
	}
	return now + seconds
}

func safeReason(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 160 {
		s = s[:160]
	}
	return s
}

func randomJitter(d time.Duration) time.Duration {
	if d <= 1 {
		return d
	}
	half := d / 2
	return half + time.Duration(rand.Int63n(int64(d-half)+1))
}

func (e *Engine) logWebhookReportError(err error) {
	e.log.Error().Str("component", "delivery").Str("operation", "report_webhook").
		Str("result", "error").Err(err).Msg("could not update webhook health")
}

func formatMessage(m *outgoing) (Payload, error) {
	messageURL := discordMessageURL(m.sourceGuild, m.sourceChannelID, m.sourceMessageID)
	text := message.EmojiFallback(m.content)
	if len([]rune(text)) > maxDiscordContent {
		text = truncateDiscordContent(text)
	}
	var emojiImageURL string
	if emojis := message.ExtractCustomEmojis(strings.TrimSpace(m.content)); len(emojis) == 1 {
		emoji := emojis[0]
		original := fmt.Sprintf("<:%s:%s>", emoji.Name, emoji.ID)
		if emoji.Animated {
			original = fmt.Sprintf("<a:%s:%s>", emoji.Name, emoji.ID)
		}
		if strings.TrimSpace(m.content) == original {
			emojiImageURL = message.EmojiURL(emoji)
		}
	}

	var mediaItems []any
	for _, url := range extractMediaURLsFromContent(m.content) {
		mediaItems = append(mediaItems, galleryItem(url))
	}
	for _, attachment := range m.attachments {
		if isGalleryMedia(attachment.ContentType) {
			mediaItems = append(mediaItems, galleryItem(attachment.URL))
			continue
		}
		text += "\n[" + attachment.Filename + "](" + attachment.URL + ")"
	}
	for _, sticker := range m.stickers {
		if sticker.URL == "" {
			text += "\n[Sticker: " + sticker.Name + "]"
		}
	}

	components := make([]any, 0, 5)
	appendComponent := func(component any) {
		if len(components) < 4 {
			components = append(components, component)
		}
	}
	if emojiImageURL != "" {
		appendComponent(thumbnailCardComponent(truncateComponentText(text), emojiImageURL, "Custom emoji"))
	} else if strings.TrimSpace(text) != "" {
		appendComponent(map[string]any{"type": 10, "content": truncateDiscordContent(text)})
	}
	if m.replyFallback != "" {
		// Render the quoted source message as a custom reply preview
		// inside the Components V2 card, without a Discord-native reference.
		appendComponent(textContainerComponent(truncateComponentText(m.replyFallback)))
	}
	for _, sticker := range m.stickers {
		if sticker.URL != "" {
			appendComponent(thumbnailCardComponent(
				"Sticker: "+sticker.Name,
				sticker.URL,
				sticker.Name,
			))
		}
	}
	for _, rawEmbed := range m.embeds {
		var embed webhookEmbed
		if err := json.Unmarshal(rawEmbed, &embed); err != nil {
			return Payload{}, fmt.Errorf("decode message embed: %w", err)
		}
		embedText := formatEmbedText(embed)
		if embedText != "" {
			appendComponent(textContainerComponent(truncateComponentText(embedText)))
		}
		// Embed thumbnail disabled because the result format is ugly.
		//
		// if embed.Thumbnail != nil && embed.Thumbnail.URL != "" {
		//     thumbnailTitle := embed.Title
		//	   if thumbnailTitle == "" {
		//         thumbnailTitle = "Link preview"
		//	   }
		//	   appendComponent(thumbnailCardComponent(
		//		   thumbnailTitle,
		//		   embed.Thumbnail.URL,
		//		   thumbnailTitle,
		//	   ))
		// }
		if embed.Image != nil && embed.Image.URL != "" {
			mediaItems = append(mediaItems, galleryItem(embed.Image.URL))
		}
		if embed.Video != nil && embed.Video.URL != "" {
			mediaItems = append(mediaItems, galleryItem(embed.Video.URL))
		}
	}

	mediaItems = deduplicateMediaItems(mediaItems)
	for start := 0; start < len(mediaItems) && len(components) < 4; start += 5 {
		end := min(start+5, len(mediaItems))
		appendComponent(map[string]any{
			"type":       17,
			"spoiler":    false,
			"components": []any{map[string]any{"type": 12, "items": mediaItems[start:end]}},
		})
	}

	if messageURL != "" {
		label := truncateRunes(strings.TrimSpace(m.sourceGuildName), 80)
		if label == "" {
			label = "Global chat"
		}
		components = append(components, map[string]any{
			"type": 1,
			"components": []any{map[string]any{
				"type":  2,
				"style": 5,
				"label": label,
				"url":   messageURL,
			}},
		})
	}

	name := truncateRunes(m.authorName, 80)
	return Payload{
		Username: name, AvatarURL: m.avatarURL, Components: components, Flags: 1 << 15,
		AllowedMentions: map[string][]any{"parse": {}},
	}, nil
}

type webhookEmbed struct {
	Title       string       `json:"title"`
	URL         string       `json:"url"`
	Description string       `json:"description"`
	Author      *embedAuthor `json:"author"`
	Footer      *embedFooter `json:"footer"`
	Fields      []embedField `json:"fields"`
	Thumbnail   *embedMedia  `json:"thumbnail"`
	Image       *embedMedia  `json:"image"`
	Video       *embedMedia  `json:"video"`
}

type embedAuthor struct {
	Name string `json:"name"`
	URL  string `json:"url"`
}

type embedFooter struct {
	Text string `json:"text"`
}

type embedField struct {
	Name   string `json:"name"`
	Value  string `json:"value"`
	Inline bool   `json:"inline"`
}

type embedMedia struct {
	URL string `json:"url"`
}

func formatEmbedText(embed webhookEmbed) string {
	var parts []string
	if embed.Author != nil && embed.Author.Name != "" {
		author := "**" + embed.Author.Name + "**"
		if embed.Author.URL != "" {
			author += "\n" + embed.Author.URL
		}
		parts = append(parts, author)
	}
	if embed.Title != "" {
		title := "**" + embed.Title + "**"
		if embed.URL != "" {
			title += "\n" + embed.URL
		}
		parts = append(parts, title)
	}
	if embed.Description != "" {
		parts = append(parts, embed.Description)
	}
	for _, field := range embed.Fields {
		if field.Name != "" && field.Value != "" {
			parts = append(parts, "**"+field.Name+"**\n"+field.Value)
		} else if field.Name != "" {
			parts = append(parts, "**"+field.Name+"**")
		} else if field.Value != "" {
			parts = append(parts, field.Value)
		}
	}
	if embed.Footer != nil && embed.Footer.Text != "" {
		parts = append(parts, "-# "+embed.Footer.Text)
	}
	return strings.Join(parts, "\n\n")
}

func discordMessageURL(guildID, channelID, messageID string) string {
	if !auth.ValidGuildID(guildID) || !auth.ValidGuildID(channelID) || !auth.ValidGuildID(messageID) {
		return ""
	}
	return "https://discord.com/channels/" + guildID + "/" + channelID + "/" + messageID
}

func extractMediaURLsFromContent(content string) []string {
	var urls []string
	for token := range strings.FieldsSeq(content) {
		candidate := strings.Trim(token, "<>()[]{}\"'.,!?")
		lower := strings.ToLower(candidate)
		if strings.HasPrefix(lower, "https://") || strings.HasPrefix(lower, "http://") {
			if isGalleryMediaURL(lower) {
				urls = append(urls, candidate)
			}
		}
	}
	return urls
}

func isGalleryMediaURL(url string) bool {
	for _, extension := range []string{".gif", ".png", ".jpg", ".jpeg", ".webp", ".mp4", ".webm", ".mov", ".mkv"} {
		if strings.Contains(url, extension) {
			return true
		}
	}
	return strings.Contains(url, "tenor.com/view/") ||
		strings.Contains(url, "tenor.com/embed/") ||
		strings.Contains(url, "giphy.com/gifs/") ||
		strings.Contains(url, "giphy.com/clips/")
}

func textContainerComponent(content string) any {
	return map[string]any{
		"type":    17,
		"spoiler": false,
		"components": []any{
			map[string]any{"type": 10, "content": content},
		},
	}
}

func thumbnailCardComponent(content, imageURL, description string) any {
	return map[string]any{
		"type":    17,
		"spoiler": false,
		"components": []any{
			map[string]any{
				"type":       9,
				"components": []any{map[string]any{"type": 10, "content": content}},
				"accessory": map[string]any{
					"type":        11,
					"media":       map[string]string{"url": imageURL},
					"description": description,
					"spoiler":     false,
				},
			},
		},
	}
}

func galleryItem(url string) any {
	return map[string]any{
		"media":   map[string]string{"url": url},
		"spoiler": false,
	}
}

func deduplicateMediaItems(items []any) []any {
	seen := make(map[string]struct{}, len(items))
	out := make([]any, 0, len(items))
	for _, item := range items {
		entry, ok := item.(map[string]any)
		if !ok {
			continue
		}
		media, ok := entry["media"].(map[string]string)
		if !ok {
			continue
		}
		url := strings.TrimSpace(media["url"])
		if url == "" {
			continue
		}
		if _, exists := seen[url]; exists {
			continue
		}
		seen[url] = struct{}{}
		out = append(out, item)
	}
	return out
}

func isGalleryMedia(contentType string) bool {
	return strings.HasPrefix(strings.ToLower(contentType), "image/") ||
		strings.HasPrefix(strings.ToLower(contentType), "video/")
}

func truncateDiscordContent(text string) string {
	return truncateRunesWithEllipsis(text, maxDiscordContent)
}

func truncateComponentText(text string) string {
	return truncateRunesWithEllipsis(text, maxComponentText)
}

func truncateReplyPreview(text string) string {
	runes := []rune(text)
	if len(runes) <= 100 {
		return text
	}
	return string(runes[:100]) + "..."
}

func truncateRunesWithEllipsis(text string, limit int) string {
	runes := []rune(text)
	if len(runes) <= limit {
		return text
	}
	if limit <= 3 {
		return string(runes[:limit])
	}
	return string(runes[:limit-3]) + "..."
}

func escapeMarkdownLinkText(text string) string {
	return strings.NewReplacer(
		"\\", "\\\\",
		"[", "\\[",
		"]", "\\]",
	).Replace(text)
}

func truncateRunes(text string, maxLength int) string {
	runes := []rune(text)
	if len(runes) > maxLength {
		return string(runes[:maxLength])
	}
	return text
}
