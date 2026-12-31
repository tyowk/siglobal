package webhook

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/tyowk/siglobal/internal/audit"
	"github.com/tyowk/siglobal/internal/auth"
)

// RegisterInput describes a webhook created on Discord.
type RegisterInput struct {
	ChannelID string
	WebhookID string
	Token     SecretString
}

type channelInfo struct {
	guildID     string
	status      string
	guildStatus string
}

func (m *Manager) channel(ctx context.Context, channelID string) (channelInfo, error) {
	var ci channelInfo
	err := m.db.Reader.QueryRowContext(ctx, `
		SELECT c.guild_id, c.status, g.status FROM channels c JOIN guilds g ON g.guild_id = c.guild_id
		WHERE c.channel_id = ?`, channelID).Scan(&ci.guildID, &ci.status, &ci.guildStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return ci, auth.ErrNotFound
	}
	if err != nil {
		return ci, fmt.Errorf("load channel: %w", err)
	}
	return ci, nil
}

// verify checks with Discord that the webhook exists and really belongs to the
// channel and guild it is being registered for. This stops a gateway or admin
// from pointing a channel's deliveries at a webhook in a different channel.
func (m *Manager) verify(ctx context.Context, in RegisterInput, ci channelInfo) error {
	res, err := m.discord.Probe(ctx, in.WebhookID, in.Token)
	if err != nil {
		m.log.Warn().Str("component", "webhook").Str("operation", "verify").Str("result", "unreachable").Err(err).Msg("could not verify webhook with discord")
		return ErrUnavailable
	}
	switch {
	case res.StatusCode == 200:
		if res.WebhookID != in.WebhookID || res.ChannelID != in.ChannelID || res.Type != 1 ||
			(res.GuildID != "" && res.GuildID != ci.guildID) {
			return invalid("webhook does not belong to this channel")
		}
		return nil
	case res.StatusCode == 429 || res.StatusCode >= 500:
		return ErrUnavailable
	default:
		return invalid("discord did not accept this webhook")
	}
}

// Register stores a webhook for a channel after verifying it with Discord.
// Registering a webhook that is already stored for the same channel refreshes
// its token and marks it healthy again.
func (m *Manager) Register(ctx context.Context, actorID string, in RegisterInput, requestID string) (*Webhook, error) {
	return m.register(ctx, actorID, in, requestID, nil)
}

type gatewayFence struct {
	gatewayID  string
	channelID  string
	generation int64
}

func (m *Manager) register(ctx context.Context, actorID string, in RegisterInput, requestID string, fence *gatewayFence) (*Webhook, error) {
	if !ValidWebhookID(in.ChannelID) {
		return nil, invalid("channel_id must be a numeric Discord ID")
	}
	if !ValidWebhookID(in.WebhookID) {
		return nil, invalid("webhook_id must be a numeric Discord ID")
	}
	if !ValidToken(in.Token.Reveal()) {
		return nil, invalid("token is not a valid webhook token")
	}
	ci, err := m.channel(ctx, in.ChannelID)
	if errors.Is(err, auth.ErrNotFound) {
		return nil, invalid("channel is not registered")
	}
	if err != nil {
		return nil, err
	}
	if ci.status == "SUSPENDED" || ci.guildStatus == "SUSPENDED" {
		return nil, invalid("channel is suspended")
	}
	if err := m.verify(ctx, in, ci); err != nil {
		return nil, err
	}
	sealed, err := m.cipher.Seal(in.WebhookID, []byte(in.Token.Reveal()))
	if err != nil {
		return nil, err
	}

	now := m.now().Unix()
	var out Webhook
	err = m.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if fence != nil {
			if err := m.owners.ValidateTx(ctx, tx, fence.gatewayID, fence.channelID, fence.generation); err != nil {
				return err
			}
		}
		var current channelInfo
		err := tx.QueryRowContext(ctx, `
			SELECT c.guild_id, c.status, g.status FROM channels c JOIN guilds g ON g.guild_id = c.guild_id
			WHERE c.channel_id = ?`, in.ChannelID).Scan(&current.guildID, &current.status, &current.guildStatus)
		if errors.Is(err, sql.ErrNoRows) {
			return auth.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("reload channel before webhook registration: %w", err)
		}
		if current.guildID != ci.guildID {
			return invalid("channel registration changed while verifying the webhook")
		}
		if current.status == "SUSPENDED" || current.guildStatus == "SUSPENDED" {
			return invalid("channel is suspended")
		}

		var existingChannel string
		err = tx.QueryRowContext(ctx, `SELECT channel_id FROM webhooks WHERE webhook_id = ?`, in.WebhookID).Scan(&existingChannel)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			var n int
			if err := tx.QueryRowContext(ctx,
				`SELECT count(*) FROM webhooks WHERE channel_id = ? AND status <> 'DELETED'`, in.ChannelID).Scan(&n); err != nil {
				return fmt.Errorf("count webhooks: %w", err)
			}
			if n >= maxWebhooksPerChannel {
				return invalid("channel already has the maximum number of webhooks")
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO webhooks (webhook_id, guild_id, channel_id, encrypted_token, status, created_at)
				VALUES (?, ?, ?, ?, 'ACTIVE', ?)`, in.WebhookID, ci.guildID, in.ChannelID, sealed, now); err != nil {
				return fmt.Errorf("insert webhook: %w", err)
			}
		case err != nil:
			return fmt.Errorf("look up webhook: %w", err)
		case existingChannel != in.ChannelID:
			return conflict("webhook is already registered for another channel")
		default:
			if _, err := tx.ExecContext(ctx, `
				UPDATE webhooks SET encrypted_token = ?, status = 'ACTIVE', last_error = NULL, last_error_at = NULL,
				       rate_limited_until = NULL WHERE webhook_id = ?`, sealed, in.WebhookID); err != nil {
				return fmt.Errorf("update webhook: %w", err)
			}
		}
		// Dead webhooks are replaced, not kept around.
		if _, err := tx.ExecContext(ctx, `DELETE FROM webhooks WHERE channel_id = ? AND status = 'DELETED'`, in.ChannelID); err != nil {
			return fmt.Errorf("purge deleted webhooks: %w", err)
		}
		w, err := scanWebhook(tx.QueryRowContext(ctx, `SELECT `+webhookColumns+` FROM webhooks WHERE webhook_id = ?`, in.WebhookID))
		if err != nil {
			return fmt.Errorf("reload webhook: %w", err)
		}
		out = w
		return audit.Write(ctx, tx, audit.Entry{
			ActorID: actorID, Action: "webhook.register", ResourceType: "webhook", ResourceID: in.WebhookID,
			RequestID: requestID, Result: audit.ResultSuccess, At: m.now(),
			Metadata: map[string]any{"channel_id": in.ChannelID},
		})
	})
	if err != nil {
		return nil, err
	}
	m.invalidatePool(in.ChannelID)
	m.failuresReset(in.WebhookID)
	if err := m.reconcileChannel(ctx, in.ChannelID, false); err != nil {
		m.logErr("reconcile", err)
	}
	return &out, nil
}

// GatewayRegister handles webhook_register: only the gateway that currently
// owns the channel, at its current generation, may register webhooks for it.
func (m *Manager) GatewayRegister(ctx context.Context, gatewayID, channelID string, generation int64, webhookID string, token SecretString, requestID string) (*Webhook, error) {
	if err := m.owners.Validate(ctx, gatewayID, channelID, generation); err != nil {
		return nil, err
	}
	return m.register(ctx, "gateway:"+gatewayID, RegisterInput{ChannelID: channelID, WebhookID: webhookID, Token: token}, requestID,
		&gatewayFence{gatewayID: gatewayID, channelID: channelID, generation: generation})
}

// GatewayUpdate handles webhook_update: replace the token of an existing webhook.
func (m *Manager) GatewayUpdate(ctx context.Context, gatewayID, channelID string, generation int64, webhookID string, token SecretString, requestID string) (*Webhook, error) {
	if err := m.owners.Validate(ctx, gatewayID, channelID, generation); err != nil {
		return nil, err
	}
	w, err := m.Get(ctx, webhookID)
	if err != nil {
		return nil, err
	}
	if w.ChannelID != channelID {
		return nil, auth.ErrNotFound
	}
	return m.register(ctx, "gateway:"+gatewayID, RegisterInput{ChannelID: channelID, WebhookID: webhookID, Token: token}, requestID,
		&gatewayFence{gatewayID: gatewayID, channelID: channelID, generation: generation})
}

// GatewayRemove handles webhook_remove: the owning gateway reports that a
// webhook no longer exists. It is marked deleted and the pool is repaired.
func (m *Manager) GatewayRemove(ctx context.Context, gatewayID, channelID string, generation int64, webhookID, requestID string) error {
	if err := m.owners.Validate(ctx, gatewayID, channelID, generation); err != nil {
		return err
	}
	w, err := m.Get(ctx, webhookID)
	if err != nil {
		return err
	}
	if w.ChannelID != channelID {
		return auth.ErrNotFound
	}
	fence := &gatewayFence{gatewayID: gatewayID, channelID: channelID, generation: generation}
	if err := m.markStatusWithFence(ctx, w, StatusDeleted, "removed by gateway", requestID, "gateway:"+gatewayID, fence); err != nil {
		return err
	}
	return m.reconcileChannel(ctx, channelID, true)
}

// Delete removes a webhook record (admin action). It does not delete the
// webhook on Discord. The pool is then topped up if needed.
func (m *Manager) Delete(ctx context.Context, actorID, webhookID, requestID string) error {
	var channelID string
	err := m.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx, `SELECT channel_id FROM webhooks WHERE webhook_id = ?`, webhookID).Scan(&channelID)
		if errors.Is(err, sql.ErrNoRows) {
			return auth.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("look up webhook: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM webhooks WHERE webhook_id = ?`, webhookID); err != nil {
			return fmt.Errorf("delete webhook: %w", err)
		}
		return audit.Write(ctx, tx, audit.Entry{
			ActorID: actorID, Action: "webhook.delete", ResourceType: "webhook", ResourceID: webhookID,
			RequestID: requestID, Result: audit.ResultSuccess, At: m.now(),
			Metadata: map[string]any{"channel_id": channelID},
		})
	})
	if err != nil {
		return err
	}
	m.invalidatePool(channelID)
	m.failuresReset(webhookID)
	return m.reconcileChannel(ctx, channelID, true)
}
