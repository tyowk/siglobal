package webhook

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/tyowk/siglobal/internal/audit"
	"github.com/tyowk/siglobal/internal/auth"
)

const (
	// failuresBeforeUnavailable consecutive transient failures take a webhook
	// out of rotation.
	failuresBeforeUnavailable = 3
	defaultRetryAfter         = 5 * time.Second
)

// Result is the outcome of one Discord request made with a webhook, from a
// delivery or from a health probe.
type Result struct {
	StatusCode   int
	RetryAfter   time.Duration
	NetworkError bool
	// Probe is set for health checks, which do not count as a use.
	Probe bool
}

func (m *Manager) failuresReset(webhookID string) {
	m.mu.Lock()
	delete(m.failures, webhookID)
	m.mu.Unlock()
}

func (m *Manager) failuresAdd(webhookID string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.failures[webhookID]; !ok && len(m.failures) >= m.cfg.CacheMaxEntries {
		clear(m.failures)
	}
	m.failures[webhookID]++
	return m.failures[webhookID]
}

// Report applies what Discord said about a webhook:
//
//	2xx          healthy again
//	404          webhook deleted: invalidated
//	401, 403     not accessible: out of rotation, but not treated as deleted
//	429          cooling down for Retry-After; rotation skips it meanwhile
//	5xx, network transient: out of rotation after repeated failures
//	other 4xx    recorded only (a bad payload says nothing about the webhook)
//
// Changes that alter the pool trigger a repair check for the channel.
func (m *Manager) Report(ctx context.Context, webhookID string, r Result) error {
	w, err := m.Get(ctx, webhookID)
	if err != nil {
		return err
	}
	now := m.now().Unix()
	status := w.Status

	switch {
	case !r.NetworkError && r.StatusCode >= 200 && r.StatusCode < 300:
		m.failuresReset(webhookID)
		if r.Probe {
			// A health check is not a use: leave last_used_at alone.
			_, err = m.db.Writer.ExecContext(ctx,
				`UPDATE webhooks SET status = 'ACTIVE', rate_limited_until = NULL WHERE webhook_id = ?`, webhookID)
		} else {
			_, err = m.db.Writer.ExecContext(ctx,
				`UPDATE webhooks SET status = 'ACTIVE', rate_limited_until = NULL, last_used_at = ? WHERE webhook_id = ?`, now, webhookID)
		}
		status = StatusActive
	case !r.NetworkError && r.StatusCode == 404:
		return m.markStatus(ctx, w, StatusDeleted, "discord 404", "", "system")
	case !r.NetworkError && (r.StatusCode == 401 || r.StatusCode == 403):
		return m.markStatus(ctx, w, StatusInaccessible, fmt.Sprintf("discord %d", r.StatusCode), "", "system")
	case !r.NetworkError && r.StatusCode == 429:
		wait := r.RetryAfter
		if wait <= 0 {
			wait = defaultRetryAfter
		}
		if wait > maxRetryAfter {
			wait = maxRetryAfter
		}
		seconds := int64(wait / time.Second)
		if wait%time.Second > 0 {
			seconds++
		}
		_, err = m.db.Writer.ExecContext(ctx,
			`UPDATE webhooks SET rate_limited_until = ?, last_error = 'discord 429', last_error_at = ? WHERE webhook_id = ?`,
			now+seconds, now, webhookID)
	case r.NetworkError || r.StatusCode >= 500:
		msg := "network error"
		if !r.NetworkError {
			msg = fmt.Sprintf("discord %d", r.StatusCode)
		}
		if m.failuresAdd(webhookID) >= failuresBeforeUnavailable && w.Status == StatusActive {
			return m.markStatus(ctx, w, StatusUnavailable, msg, "", "system")
		}
		_, err = m.db.Writer.ExecContext(ctx,
			`UPDATE webhooks SET last_error = ?, last_error_at = ? WHERE webhook_id = ?`, msg, now, webhookID)
	default:
		_, err = m.db.Writer.ExecContext(ctx,
			`UPDATE webhooks SET last_error = ?, last_error_at = ? WHERE webhook_id = ?`, fmt.Sprintf("discord %d", r.StatusCode), now, webhookID)
	}
	if err != nil {
		return fmt.Errorf("record webhook result: %w", err)
	}
	m.invalidatePool(w.ChannelID)
	if status != w.Status {
		return m.reconcileChannel(ctx, w.ChannelID, false)
	}
	return nil
}

// markStatus moves a webhook to a non-active status, records why, and
// triggers a pool check. The reason is a short code, never a response body.
func (m *Manager) markStatus(ctx context.Context, w *Webhook, status, reason, requestID, actor string) error {
	return m.markStatusWithFence(ctx, w, status, reason, requestID, actor, nil)
}

func (m *Manager) markStatusWithFence(ctx context.Context, w *Webhook, status, reason, requestID, actor string, fence *gatewayFence) error {
	now := m.now().Unix()
	err := m.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if fence != nil {
			if err := m.owners.ValidateTx(ctx, tx, fence.gatewayID, fence.channelID, fence.generation); err != nil {
				return err
			}
		}
		res, err := tx.ExecContext(ctx,
			`UPDATE webhooks SET status = ?, last_error = ?, last_error_at = ? WHERE webhook_id = ?`, status, reason, now, w.WebhookID)
		if err != nil {
			return fmt.Errorf("update webhook status: %w", err)
		}
		if n, err := res.RowsAffected(); err != nil {
			return fmt.Errorf("read webhook status update result: %w", err)
		} else if n == 0 {
			return auth.ErrNotFound
		}
		if status == StatusDeleted {
			if err := systemEvent(ctx, tx, "WebhookDeleted", w.WebhookID, map[string]any{"channel_id": w.ChannelID, "reason": reason}, now); err != nil {
				return err
			}
		}
		if actor != "system" {
			return audit.Write(ctx, tx, audit.Entry{
				ActorID: actor, Action: "webhook.mark_" + lower(status), ResourceType: "webhook", ResourceID: w.WebhookID,
				RequestID: requestID, Result: audit.ResultSuccess, At: m.now(),
				Metadata: map[string]any{"channel_id": w.ChannelID, "reason": reason},
			})
		}
		return nil
	})
	if err != nil {
		return err
	}
	m.invalidatePool(w.ChannelID)
	m.log.Warn().Str("component", "webhook").Str("operation", "mark_"+lower(status)).
		Str("webhook_id", w.WebhookID).Str("channel_id", w.ChannelID).Str("reason", reason).Str("result", "ok").
		Msg("webhook taken out of rotation")
	return m.reconcileChannel(ctx, w.ChannelID, false)
}

func lower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + 32
		}
	}
	return string(b)
}

// Probe checks one webhook against Discord and applies the result.
func (m *Manager) Probe(ctx context.Context, webhookID string) (Result, error) {
	w, err := m.Get(ctx, webhookID)
	if err != nil {
		return Result{}, err
	}
	token, err := m.token(ctx, webhookID)
	if err != nil {
		return Result{}, err
	}
	pr, perr := m.discord.Probe(ctx, w.WebhookID, token)
	res := Result{Probe: true}
	if perr != nil {
		res.NetworkError = true
	} else {
		res.StatusCode, res.RetryAfter = pr.StatusCode, pr.RetryAfter
	}
	updated, err := m.db.Writer.ExecContext(ctx, `UPDATE webhooks SET last_probed_at = ? WHERE webhook_id = ?`, m.now().Unix(), webhookID)
	if err != nil {
		return res, fmt.Errorf("record webhook probe time: %w", err)
	}
	n, err := updated.RowsAffected()
	if err != nil {
		return res, fmt.Errorf("read webhook probe update result: %w", err)
	}
	if n == 0 {
		return res, auth.ErrNotFound
	}
	return res, m.Report(ctx, webhookID, res)
}

// token loads and decrypts a webhook's token.
func (m *Manager) token(ctx context.Context, webhookID string) (SecretString, error) {
	var blob []byte
	err := m.db.Reader.QueryRowContext(ctx, `SELECT encrypted_token FROM webhooks WHERE webhook_id = ?`, webhookID).Scan(&blob)
	if errors.Is(err, sql.ErrNoRows) {
		return "", auth.ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("load token: %w", err)
	}
	pt, err := m.cipher.Open(webhookID, blob)
	if err != nil {
		return "", err
	}
	return SecretString(pt), nil
}

// Start runs the background monitor: pool reconciliation and health probes.
func (m *Manager) Start(ctx context.Context) {
	mctx, cancel := context.WithCancel(ctx)
	m.stop = cancel
	m.done = make(chan struct{})
	go func() {
		defer close(m.done)
		t := time.NewTicker(m.cfg.MonitorInterval)
		defer t.Stop()
		for {
			select {
			case <-mctx.Done():
				return
			case <-t.C:
				m.Tick(mctx)
			}
		}
	}()
}

// Stop ends the monitor and waits for it.
func (m *Manager) Stop() {
	if m.stop != nil {
		m.stop()
		<-m.done
	}
}

// Tick is one monitor pass.
func (m *Manager) Tick(ctx context.Context) {
	if err := m.Reconcile(ctx); err != nil {
		m.logErr("reconcile", err)
	}
	m.probeDue(ctx)
}

// probeDue probes webhooks whose last check is older than the probe interval,
// a few per pass so Discord is never hit with a burst.
func (m *Manager) probeDue(ctx context.Context) {
	cutoff := m.now().Add(-m.cfg.ProbeInterval).Unix()
	rows, err := m.db.Reader.QueryContext(ctx, `
		SELECT webhook_id FROM webhooks
		WHERE status <> 'DELETED' AND (last_probed_at IS NULL OR last_probed_at <= ?)
		ORDER BY COALESCE(last_probed_at, 0), id
		LIMIT ?`, cutoff, m.cfg.MaxProbesPerTick)
	if err != nil {
		m.logErr("probe_list", err)
		return
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			m.logErr("probe_list", fmt.Errorf("read webhook probe list: %w", err))
			return
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		m.logErr("probe_list", fmt.Errorf("read webhook probe list: %w", err))
		return
	}
	if err := rows.Close(); err != nil {
		m.logErr("probe_list", fmt.Errorf("close webhook probe list: %w", err))
		return
	}

	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		if _, err := m.Probe(ctx, id); err != nil && !errors.Is(err, auth.ErrNotFound) {
			m.logErr("probe", err)
		}
	}
}
