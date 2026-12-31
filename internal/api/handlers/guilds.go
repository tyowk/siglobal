package handlers

import (
	"context"
	"net/http"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/api/responses"
	"github.com/tyowk/siglobal/internal/auth"
	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/registry"
	"github.com/tyowk/siglobal/internal/requestctx"
)

// Registry serves the guild, channel and association endpoints.
type Registry struct {
	Service *registry.Service
	Log     zerolog.Logger
	// Apply carries out the gateway-side effects of a registry change.
	Apply func(ctx context.Context, eff registry.Effects)
}

func (h *Registry) apply(ctx context.Context, eff registry.Effects) {
	if h.Apply != nil {
		h.Apply(ctx, eff)
	}
}

type guildJSON struct {
	GuildID   string `json:"guild_id"`
	Name      string `json:"name"`
	Status    string `json:"status"`
	CreatedAt int64  `json:"created_at"`
	UpdatedAt int64  `json:"updated_at"`
}

func toGuildJSON(g registry.Guild) guildJSON {
	return guildJSON{GuildID: g.GuildID, Name: g.Name, Status: g.Status, CreatedAt: g.CreatedAt, UpdatedAt: g.UpdatedAt}
}

// notFound hides resources outside the caller's scope: they look exactly like
// resources that do not exist.
func notFound(w http.ResponseWriter, r *http.Request) {
	responses.Error(w, r, apierrors.ResourceNotFound, "the requested resource does not exist")
}

func forbidden(w http.ResponseWriter, r *http.Request) {
	responses.Error(w, r, apierrors.Forbidden, "missing required permission")
}

// guildIDParam reads and validates {guild_id}.
func guildIDParam(w http.ResponseWriter, r *http.Request) (string, bool) {
	id := r.PathValue("guild_id")
	if !auth.ValidGuildID(id) {
		responses.Error(w, r, apierrors.InvalidRequest, "invalid guild id")
		return "", false
	}
	return id, true
}

// CreateGuild handles POST /v1/guilds (guild.manage for that guild).
func (h *Registry) CreateGuild(w http.ResponseWriter, r *http.Request) {
	var req struct {
		GuildID    string   `json:"guild_id"`
		Name       string   `json:"name"`
		GatewayIDs []string `json:"gateway_ids"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	ctx := r.Context()
	p := auth.PrincipalFrom(ctx)
	if !p.Can(auth.GuildManage, req.GuildID) || (len(req.GatewayIDs) > 0 && !p.Can(auth.GatewayManage, "")) {
		forbidden(w, r)
		return
	}
	g, eff, err := h.Service.CreateGuild(ctx, p.ActorID(),
		registry.CreateGuildInput{GuildID: req.GuildID, Name: req.Name, GatewayIDs: req.GatewayIDs}, requestctx.RequestID(ctx))
	if err != nil {
		writeServiceError(w, r, h.Log, "guild.create", err)
		return
	}
	h.apply(ctx, eff)
	responses.JSON(w, r, http.StatusCreated, toGuildJSON(*g))
}

// RegisterGuildChannel creates a guild, its first channel and its gateway
// associations atomically. It rejects a guild that is already registered.
func (h *Registry) RegisterGuildChannel(w http.ResponseWriter, r *http.Request) {
	guildID := r.PathValue("guild_id")
	channelID := r.PathValue("channel_id")
	if !auth.ValidGuildID(guildID) || !auth.ValidGuildID(channelID) {
		responses.Error(w, r, apierrors.InvalidRequest, "guild_id and channel_id must be numeric Discord IDs")
		return
	}
	var req struct {
		GuildName   string   `json:"guild_name"`
		ChannelName string   `json:"channel_name"`
		GatewayIDs  []string `json:"gateway_ids"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	ctx := r.Context()
	p := auth.PrincipalFrom(ctx)
	if !p.Can(auth.GuildManage, guildID) || !p.Can(auth.ChannelManage, guildID) {
		notFound(w, r)
		return
	}
	if !p.Can(auth.GatewayManage, "") {
		forbidden(w, r)
		return
	}
	channel, effects, err := h.Service.RegisterGuildChannel(ctx, p.ActorID(),
		registry.RegisterGuildChannelInput{
			GuildID: guildID, GuildName: req.GuildName,
			ChannelID: channelID, ChannelName: req.ChannelName,
			GatewayIDs: req.GatewayIDs,
		}, requestctx.RequestID(ctx))
	if err != nil {
		writeServiceError(w, r, h.Log, "guild_channel.register", err)
		return
	}
	h.apply(ctx, effects)
	responses.JSON(w, r, http.StatusCreated, toChannelJSON(*channel))
}

// ListGuilds handles GET /v1/guilds (guild.read). Guild-limited keys only see
// their own guilds.
func (h *Registry) ListGuilds(w http.ResponseWriter, r *http.Request) {
	opts, ok := parsePage(w, r, "ACTIVE", "SUSPENDED")
	if !ok {
		return
	}
	scope := registry.ScopeFor(auth.PrincipalFrom(r.Context()), auth.GuildRead)
	guilds, next, err := h.Service.ListGuilds(r.Context(), opts, scope)
	if err != nil {
		writeServiceError(w, r, h.Log, "guild.list", err)
		return
	}
	items := make([]guildJSON, len(guilds))
	for i, g := range guilds {
		items[i] = toGuildJSON(g)
	}
	responses.JSON(w, r, http.StatusOK, map[string]any{"items": items, "next_cursor": cursorString(next)})
}

// GetGuild handles GET /v1/guilds/{guild_id} (guild.read).
func (h *Registry) GetGuild(w http.ResponseWriter, r *http.Request) {
	id, ok := guildIDParam(w, r)
	if !ok {
		return
	}
	if !auth.PrincipalFrom(r.Context()).Can(auth.GuildRead, id) {
		notFound(w, r)
		return
	}
	g, err := h.Service.GetGuild(r.Context(), id)
	if err != nil {
		writeServiceError(w, r, h.Log, "guild.get", err)
		return
	}
	responses.JSON(w, r, http.StatusOK, toGuildJSON(*g))
}

// UpdateGuild handles PATCH /v1/guilds/{guild_id} (guild.manage): rename,
// suspend or reinstate.
func (h *Registry) UpdateGuild(w http.ResponseWriter, r *http.Request) {
	id, ok := guildIDParam(w, r)
	if !ok {
		return
	}
	ctx := r.Context()
	p := auth.PrincipalFrom(ctx)
	if !p.Can(auth.GuildManage, id) {
		notFound(w, r)
		return
	}
	var req struct {
		Name   *string `json:"name"`
		Status *string `json:"status"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	g, eff, err := h.Service.UpdateGuild(ctx, p.ActorID(), id, registry.UpdateGuildInput{Name: req.Name, Status: req.Status}, requestctx.RequestID(ctx))
	if err != nil {
		writeServiceError(w, r, h.Log, "guild.update", err)
		return
	}
	h.apply(ctx, eff)
	responses.JSON(w, r, http.StatusOK, toGuildJSON(*g))
}

// DeleteGuild handles DELETE /v1/guilds/{guild_id} (guild.delete).
func (h *Registry) DeleteGuild(w http.ResponseWriter, r *http.Request) {
	id, ok := guildIDParam(w, r)
	if !ok {
		return
	}
	ctx := r.Context()
	p := auth.PrincipalFrom(ctx)
	if !p.Can(auth.GuildDelete, id) {
		notFound(w, r)
		return
	}
	eff, err := h.Service.DeleteGuild(ctx, p.ActorID(), id, requestctx.RequestID(ctx))
	if err != nil {
		writeServiceError(w, r, h.Log, "guild.delete", err)
		return
	}
	h.apply(ctx, eff)
	responses.JSON(w, r, http.StatusOK, map[string]any{"deleted": true, "guild_id": id})
}

type associationJSON struct {
	GatewayID string  `json:"gateway_id"`
	GuildID   string  `json:"guild_id"`
	ChannelID *string `json:"channel_id"`
	CreatedAt int64   `json:"created_at"`
}

// ListGuildGateways handles GET /v1/guilds/{guild_id}/gateways (guild.read).
func (h *Registry) ListGuildGateways(w http.ResponseWriter, r *http.Request) {
	id, ok := guildIDParam(w, r)
	if !ok {
		return
	}
	if !auth.PrincipalFrom(r.Context()).Can(auth.GuildRead, id) {
		notFound(w, r)
		return
	}
	if _, err := h.Service.GetGuild(r.Context(), id); err != nil {
		writeServiceError(w, r, h.Log, "association.list", err)
		return
	}
	list, err := h.Service.ListAssociations(r.Context(), id)
	if err != nil {
		writeServiceError(w, r, h.Log, "association.list", err)
		return
	}
	items := make([]associationJSON, len(list))
	for i, a := range list {
		items[i] = associationJSON{GatewayID: a.GatewayID, GuildID: a.GuildID, ChannelID: a.ChannelID, CreatedAt: a.CreatedAt}
	}
	responses.JSON(w, r, http.StatusOK, map[string]any{"items": items})
}

// associationAccess checks the permissions for changing associations:
// guild.manage for the guild plus gateway.manage globally, because attaching a
// gateway to a guild is an operator decision.
func associationAccess(w http.ResponseWriter, r *http.Request, guildID string) (*auth.Principal, bool) {
	p := auth.PrincipalFrom(r.Context())
	if !p.Can(auth.GuildManage, guildID) {
		notFound(w, r)
		return nil, false
	}
	if !p.Can(auth.GatewayManage, "") {
		forbidden(w, r)
		return nil, false
	}
	return p, true
}

// AddGuildGateway handles POST /v1/guilds/{guild_id}/gateways.
func (h *Registry) AddGuildGateway(w http.ResponseWriter, r *http.Request) {
	id, ok := guildIDParam(w, r)
	if !ok {
		return
	}
	p, ok := associationAccess(w, r, id)
	if !ok {
		return
	}
	var req struct {
		GatewayID string  `json:"gateway_id"`
		ChannelID *string `json:"channel_id"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	ctx := r.Context()
	a, created, eff, err := h.Service.AddAssociation(ctx, p.ActorID(), req.GatewayID, id, req.ChannelID, requestctx.RequestID(ctx))
	if err != nil {
		writeServiceError(w, r, h.Log, "association.create", err)
		return
	}
	h.apply(ctx, eff)
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	responses.JSON(w, r, status, associationJSON{GatewayID: a.GatewayID, GuildID: a.GuildID, ChannelID: a.ChannelID, CreatedAt: a.CreatedAt})
}

// RemoveGuildGateway handles DELETE /v1/guilds/{guild_id}/gateways/{gateway_id}
// with an optional ?channel_id= to remove a channel-level association.
func (h *Registry) RemoveGuildGateway(w http.ResponseWriter, r *http.Request) {
	id, ok := guildIDParam(w, r)
	if !ok {
		return
	}
	p, ok := associationAccess(w, r, id)
	if !ok {
		return
	}
	var channelID *string
	if v := r.URL.Query().Get("channel_id"); v != "" {
		if !auth.ValidGuildID(v) {
			responses.Error(w, r, apierrors.InvalidRequest, "invalid channel id")
			return
		}
		channelID = &v
	}
	ctx := r.Context()
	eff, err := h.Service.RemoveAssociation(ctx, p.ActorID(), r.PathValue("gateway_id"), id, channelID, requestctx.RequestID(ctx))
	if err != nil {
		writeServiceError(w, r, h.Log, "association.delete", err)
		return
	}
	h.apply(ctx, eff)
	responses.JSON(w, r, http.StatusOK, map[string]any{"deleted": true})
}
