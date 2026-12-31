package gateway

import (
	"context"
	"database/sql"
	"errors"

	"github.com/tyowk/siglobal/internal/auth"
	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/webhook"
)

type webhookOpData struct {
	ChannelID           string `json:"channel_id"`
	OwnershipGeneration int64  `json:"ownership_generation"`
	WebhookID           string `json:"webhook_id"`
	Token               string `json:"token"`
}

// EnableWebhookOps registers webhook_register, webhook_update and
// webhook_remove. Each requires the channel's current ownership generation, so
// a gateway that lost the channel cannot change its webhooks. Replies are a
// config_sync (under the request id) showing the channel's new webhook count.
// Tokens in these packets are never logged.
func (h *Hub) EnableWebhookOps(mgr *webhook.Manager) {
	decode := func(p Packet, needToken bool) (webhookOpData, error) {
		var d webhookOpData
		if err := decodeStrict(p.Data, &d); err != nil || d.ChannelID == "" || d.WebhookID == "" || (needToken && d.Token == "") {
			return d, &HandlerError{Code: apierrors.InvalidRequest, Message: p.Op + " payload is invalid"}
		}
		return d, nil
	}
	h.Register(OpWebhookRegister, func(ctx context.Context, s *Session, p Packet) error {
		d, err := decode(p, true)
		if err != nil {
			return err
		}
		if err := h.requireChannelShard(ctx, s, d.ChannelID); err != nil {
			return err
		}
		if _, err := mgr.GatewayRegister(ctx, s.GatewayID, d.ChannelID, d.OwnershipGeneration, d.WebhookID, webhook.SecretString(d.Token), p.ID); err != nil {
			return webhookError(err)
		}
		h.pushChannelConfigs(ctx, d.ChannelID, s, p.ID)
		return nil
	})
	h.Register(OpWebhookUpdate, func(ctx context.Context, s *Session, p Packet) error {
		d, err := decode(p, true)
		if err != nil {
			return err
		}
		if err := h.requireChannelShard(ctx, s, d.ChannelID); err != nil {
			return err
		}
		if _, err := mgr.GatewayUpdate(ctx, s.GatewayID, d.ChannelID, d.OwnershipGeneration, d.WebhookID, webhook.SecretString(d.Token), p.ID); err != nil {
			return webhookError(err)
		}
		h.pushChannelConfigs(ctx, d.ChannelID, s, p.ID)
		return nil
	})
	h.Register(OpWebhookRemove, func(ctx context.Context, s *Session, p Packet) error {
		d, err := decode(p, false)
		if err != nil {
			return err
		}
		if err := h.requireChannelShard(ctx, s, d.ChannelID); err != nil {
			return err
		}
		if d.Token != "" {
			return &HandlerError{Code: apierrors.InvalidRequest, Message: "webhook_remove must not include a token"}
		}
		if err := mgr.GatewayRemove(ctx, s.GatewayID, d.ChannelID, d.OwnershipGeneration, d.WebhookID, p.ID); err != nil {
			return webhookError(err)
		}
		h.pushChannelConfigs(ctx, d.ChannelID, s, p.ID)
		return nil
	})
}

func (h *Hub) requireChannelShard(ctx context.Context, session *Session, channelID string) error {
	guildID, err := h.guildForChannel(ctx, channelID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return registryError(auth.ErrNotFound)
		}
		return err
	}
	if !session.ownsShard(shardForGuild(guildID, session.ShardCount)) {
		return &HandlerError{Code: apierrors.Forbidden, Message: "this process does not own the channel's shard"}
	}
	return nil
}

// webhookError maps webhook and ownership errors to protocol error codes.
func webhookError(err error) error {
	switch {
	case errors.Is(err, ErrNotOwner):
		return &HandlerError{Code: apierrors.GatewayNotOwner, Message: "this gateway does not own the channel at that generation"}
	case errors.Is(err, ErrOwnershipExpired):
		return &HandlerError{Code: apierrors.OwnershipExpired, Message: "ownership lease expired"}
	case errors.Is(err, webhook.ErrUnavailable):
		return &HandlerError{Code: apierrors.WebhookUnavailable, Message: "discord could not confirm the webhook right now; retry shortly"}
	}
	if c, ok := errors.AsType[*auth.ConflictError](err); ok {
		return &HandlerError{Code: apierrors.ResourceConflict, Message: c.Message}
	}
	return registryError(err)
}
