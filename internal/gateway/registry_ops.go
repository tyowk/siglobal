package gateway

import (
	"context"
	"database/sql"
	"errors"

	apierrors "github.com/tyowk/siglobal/internal/errors"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/registry"
)

// ApplyRegistryEffects carries out the follow-up a registry change requires:
// tell gateways about channels they lost, grant ownerless channels to
// eligible gateways, and send each affected gateway a fresh config_sync.
func (h *Hub) ApplyRegistryEffects(ctx context.Context, eff registry.Effects) {
	h.applyEffects(ctx, eff, nil, "")
}

func (h *Hub) applyEffects(ctx context.Context, eff registry.Effects, requester *Session, requestID string) {
	h.stateMu.Lock()
	defer h.stateMu.Unlock()

	for _, r := range eff.Revoked {
		h.notify(r.GatewayID, OpOwnershipRevoked, ownershipEvent{
			ChannelID: r.ChannelID, GuildID: r.GuildID, Generation: r.Generation, Reason: r.Reason,
		})
	}
	h.reconcileLocked(ctx)

	replied := false
	for _, gw := range eff.SyncGateways {
		id := ""
		if requester != nil && gw == requester.GatewayID {
			id, replied = requestID, true
		}
		processID := ""
		if requester != nil && gw == requester.GatewayID {
			processID = requester.ProcessID
		}
		h.pushConfigForProcessLocked(ctx, gw, id, processID)
	}
	if requester != nil && !replied {
		h.pushConfigForProcessLocked(ctx, requester.GatewayID, requestID, requester.ProcessID)
	}
}

// pushConfig sends a config_sync to the gateway's live session, if any. id is
// the request being answered, or "" for an unsolicited sync.
func (h *Hub) pushConfig(ctx context.Context, gatewayID, id string) bool {
	h.stateMu.Lock()
	defer h.stateMu.Unlock()
	return h.pushConfigLocked(ctx, gatewayID, id)
}

func (h *Hub) pushConfigLocked(ctx context.Context, gatewayID, id string) bool {
	return h.pushConfigForProcessLocked(ctx, gatewayID, id, "")
}

func (h *Hub) pushConfigForProcessLocked(ctx context.Context, gatewayID, id, requesterProcessID string) bool {
	sessions := h.gatewaySessions(gatewayID)
	if len(sessions) == 0 {
		return false
	}
	cfg, err := h.buildConfig(ctx, gatewayID)
	if err != nil {
		h.logErr("config_sync", sessions[0], err)
		return false
	}
	sent := false
	for _, s := range sessions {
		if !s.isClosed() {
			packetID := ""
			if id != "" && (requesterProcessID == "" || s.ProcessID == requesterProcessID) {
				packetID = id
			}
			sent = s.send(OpConfigSync, packetID, configForSession(cfg, s), true) || sent
		}
	}
	return sent
}

// EnableRegistryOps registers the guild_update and channel_update operations.
// They let a gateway sync display names of guilds and channels it is
// associated with. They never register new guilds or channels and never
// change status: registration is an explicit, audited REST action.
func (h *Hub) EnableRegistryOps(reg *registry.Service) {
	h.Register(OpGuildUpdate, func(ctx context.Context, s *Session, p Packet) error {
		var d struct {
			GuildID string `json:"guild_id"`
			Name    string `json:"name"`
		}
		if err := decodeStrict(p.Data, &d); err != nil {
			return &HandlerError{Code: apierrors.InvalidRequest, Message: "guild_update payload is invalid"}
		}
		if !auth.ValidGuildID(d.GuildID) {
			return &HandlerError{Code: apierrors.InvalidRequest, Message: "guild_id must be a numeric Discord ID"}
		}
		if !s.ownsShard(shardForGuild(d.GuildID, s.ShardCount)) {
			return &HandlerError{Code: apierrors.Forbidden, Message: "this process does not own the guild's shard"}
		}
		eff, err := reg.GatewayRenameGuild(ctx, s.GatewayID, d.GuildID, d.Name, p.ID)
		if err != nil {
			return registryError(err)
		}
		h.applyEffects(ctx, eff, s, p.ID)
		return nil
	})
	h.Register(OpChannelUpdate, func(ctx context.Context, s *Session, p Packet) error {
		var d struct {
			ChannelID string `json:"channel_id"`
			Name      string `json:"name"`
		}
		if err := decodeStrict(p.Data, &d); err != nil {
			return &HandlerError{Code: apierrors.InvalidRequest, Message: "channel_update payload is invalid"}
		}
		if !auth.ValidGuildID(d.ChannelID) {
			return &HandlerError{Code: apierrors.InvalidRequest, Message: "channel_id must be a numeric Discord ID"}
		}
		guildID, err := h.guildForChannel(ctx, d.ChannelID)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return &HandlerError{Code: apierrors.Forbidden, Message: "this gateway is not associated with that resource"}
			}
			return err
		}
		if !s.ownsShard(shardForGuild(guildID, s.ShardCount)) {
			return &HandlerError{Code: apierrors.Forbidden, Message: "this process does not own the channel's shard"}
		}
		eff, err := reg.GatewayRenameChannel(ctx, s.GatewayID, d.ChannelID, d.Name, p.ID)
		if err != nil {
			return registryError(err)
		}
		h.applyEffects(ctx, eff, s, p.ID)
		return nil
	})
}

func (h *Hub) guildForChannel(ctx context.Context, channelID string) (string, error) {
	var guildID string
	if err := h.db.Reader.QueryRowContext(ctx, `SELECT guild_id FROM channels WHERE channel_id = ?`, channelID).Scan(&guildID); err != nil {
		return "", err
	}
	return guildID, nil
}

// registryError maps registry errors to client-visible handler errors; other
// errors are returned unchanged so they are logged and reported generically.
func registryError(err error) error {
	var in *auth.InvalidInputError
	switch {
	case errors.As(err, &in):
		return &HandlerError{Code: apierrors.InvalidRequest, Message: in.Message}
	case errors.Is(err, auth.ErrForbidden):
		return &HandlerError{Code: apierrors.Forbidden, Message: "this gateway is not associated with that resource"}
	case errors.Is(err, auth.ErrNotFound):
		return &HandlerError{Code: apierrors.ResourceNotFound, Message: "the requested resource does not exist"}
	}
	return err
}
