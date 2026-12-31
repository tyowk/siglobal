package webhook

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

// RepairRequest is the payload of webhook_create and webhook_repair events.
// The gateway creates Count webhooks on Discord and registers each with
// webhook_register, quoting OwnershipGeneration.
type RepairRequest struct {
	RequestID           string   `json:"request_id"`
	ChannelID           string   `json:"channel_id"`
	GuildID             string   `json:"guild_id"`
	OwnershipGeneration int64    `json:"ownership_generation"`
	Count               int      `json:"count"`
	BrokenWebhooks      []string `json:"broken_webhooks"`
}

type poolState struct {
	channelID string
	guildID   string
	status    string
	active    int
}

const poolQuery = `
	SELECT c.channel_id, c.guild_id, c.status,
	       (SELECT count(*) FROM webhooks w WHERE w.channel_id = c.channel_id AND w.status = 'ACTIVE')
	FROM channels c JOIN guilds g ON g.guild_id = c.guild_id AND g.status = 'ACTIVE'
	WHERE c.status IN ('ACTIVE', 'NEEDS_REPAIR')`

// Reconcile checks every channel's pool: a channel without a healthy webhook is
// marked NEEDS_REPAIR (delivery pauses, queued messages stay queued), a channel
// that has one again is reinstated, and the owning gateway is asked to create
// whatever is missing. It attempts all channels and returns their failures
// joined together, with each error annotated by channel ID.
func (m *Manager) Reconcile(ctx context.Context) error {
	return m.reconcile(ctx, "", false)
}

// reconcileChannel checks one channel. force bypasses the request cooldown.
func (m *Manager) reconcileChannel(ctx context.Context, channelID string, force bool) error {
	return m.reconcile(ctx, channelID, force)
}

func (m *Manager) reconcile(ctx context.Context, channelID string, force bool) error {
	q, args := poolQuery+` ORDER BY c.channel_id`, []any(nil)
	if channelID != "" {
		q, args = poolQuery+` AND c.channel_id = ?`, []any{channelID}
	}
	rows, err := m.db.Reader.QueryContext(ctx, q, args...)
	if err != nil {
		return fmt.Errorf("check webhook pools: %w", err)
	}
	var pools []poolState
	for rows.Next() {
		var p poolState
		if err := rows.Scan(&p.channelID, &p.guildID, &p.status, &p.active); err != nil {
			rows.Close()
			return err
		}
		pools = append(pools, p)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	var failures []error
	for _, p := range pools {
		if err := m.applyPool(ctx, p, force); err != nil {
			failures = append(failures, fmt.Errorf("channel %s: %w", p.channelID, err))
			m.logErr("apply_pool", err)
		}
	}
	return errors.Join(failures...)
}

func (m *Manager) applyPool(ctx context.Context, p poolState, force bool) error {
	var failures []error
	now := m.now().Unix()
	newStatus := p.status
	switch {
	case p.active == 0 && p.status == "ACTIVE":
		newStatus = "NEEDS_REPAIR"
	case p.active > 0 && p.status == "NEEDS_REPAIR":
		newStatus = "ACTIVE"
	}
	if newStatus != p.status {
		event := "WebhookRepaired"
		if newStatus == "NEEDS_REPAIR" {
			event = "ChannelNeedsRepair"
		}
		transitioned := false
		err := m.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
			res, err := tx.ExecContext(ctx,
				`UPDATE channels SET status = ?, updated_at = ? WHERE channel_id = ? AND status = ?`, newStatus, now, p.channelID, p.status)
			if err != nil {
				return fmt.Errorf("update channel status: %w", err)
			}
			if n, _ := res.RowsAffected(); n == 0 {
				return nil // changed concurrently (for example suspended)
			}
			transitioned = true
			return systemEvent(ctx, tx, event, p.channelID, map[string]any{"channel_id": p.channelID, "guild_id": p.guildID}, now)
		})
		if err != nil {
			return err
		}
		if transitioned {
			if newStatus == "ACTIVE" && m.metrics != nil {
				m.metrics.Inc("webhook_repairs_total")
			}
			if m.onPoolChange != nil {
				m.onPoolChange()
			}
			m.log.Info().Str("component", "webhook").Str("operation", "channel_status").
				Str("channel_id", p.channelID).Str("status", newStatus).Str("result", "ok").Msg("channel webhook state changed")
			owner, _, ok, err := m.owners.OwnerOf(ctx, p.channelID)
			if err != nil {
				failures = append(failures, fmt.Errorf("lookup owner for config sync: %w", err))
			} else if ok && !m.notifier.SyncGateway(ctx, owner) {
				failures = append(failures, ErrGatewayUnavailable)
			}
		}
	}

	need := m.cfg.PoolSize - p.active
	if need <= 0 {
		m.mu.Lock()
		delete(m.requests, p.channelID)
		m.mu.Unlock()
		return errors.Join(failures...)
	}
	if err := m.requestWebhooks(ctx, p, need, force); err != nil {
		failures = append(failures, err)
	}
	return errors.Join(failures...)
}

// requestWebhooks asks the channel's owning gateway to create webhooks. At most
// one request per channel per cooldown is sent, and nothing is sent when the
// channel has no owner (it is retried on the next pass).
func (m *Manager) requestWebhooks(ctx context.Context, p poolState, need int, force bool) error {
	owner, gen, ok, err := m.owners.OwnerOf(ctx, p.channelID)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	now := m.now()
	m.mu.Lock()
	for channel, requestedAt := range m.requests {
		if now.Sub(requestedAt) >= m.cfg.RequestCooldown {
			delete(m.requests, channel)
		}
	}
	if m.requesting[p.channelID] {
		m.mu.Unlock()
		return nil
	}
	if last, recent := m.requests[p.channelID]; recent && !force && now.Sub(last) < m.cfg.RequestCooldown {
		m.mu.Unlock()
		return nil
	}
	if len(m.requesting) >= m.cfg.CacheMaxEntries {
		m.mu.Unlock()
		return nil
	}
	if len(m.requests)+len(m.requesting) >= m.cfg.CacheMaxEntries {
		clear(m.requests)
	}
	m.requesting[p.channelID] = true
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		delete(m.requesting, p.channelID)
		m.mu.Unlock()
	}()

	rows, err := m.db.Reader.QueryContext(ctx,
		`SELECT webhook_id FROM webhooks WHERE channel_id = ? AND status <> 'ACTIVE' ORDER BY id`, p.channelID)
	if err != nil {
		return fmt.Errorf("list broken webhooks: %w", err)
	}
	broken := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return err
		}
		broken = append(broken, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("read broken webhooks: %w", err)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close broken webhook list: %w", err)
	}

	op := OpWebhookCreate
	if len(broken) > 0 {
		op = OpWebhookRepair
	}
	req := RepairRequest{
		RequestID: newRequestID(), ChannelID: p.channelID, GuildID: p.guildID,
		OwnershipGeneration: gen, Count: need, BrokenWebhooks: broken,
	}
	if !m.notifier.SendToGateway(owner, op, req) {
		return ErrGatewayUnavailable
	}
	m.mu.Lock()
	m.requests[p.channelID] = now
	m.mu.Unlock()
	m.log.Info().Str("component", "webhook").Str("operation", op).
		Str("channel_id", p.channelID).Str("gateway_id", owner).Int("count", need).Str("result", "requested").
		Msg("asked gateway to provide webhooks")
	return nil
}

func systemEvent(ctx context.Context, tx *sql.Tx, eventType, resourceID string, payload map[string]any, now int64) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx,
		`INSERT INTO system_events (event_type, resource_id, payload_json, created_at) VALUES (?, ?, ?, ?)`,
		eventType, resourceID, string(b), now)
	return err
}
