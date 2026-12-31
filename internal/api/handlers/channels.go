package handlers

import (
	"net/http"

	"github.com/tyowk/siglobal/internal/api/responses"
	"github.com/tyowk/siglobal/internal/auth"
	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/registry"
	"github.com/tyowk/siglobal/internal/requestctx"
)

type channelJSON struct {
	ChannelID    string `json:"channel_id"`
	GuildID      string `json:"guild_id"`
	Name         string `json:"name"`
	Status       string `json:"status"`
	RegisteredAt int64  `json:"registered_at"`
	UpdatedAt    int64  `json:"updated_at"`

	ReceiveEnabled    bool `json:"receive_enabled"`
	AcceptAttachments bool `json:"accept_attachments"`
	AcceptEmbeds      bool `json:"accept_embeds"`
	AcceptStickers    bool `json:"accept_stickers"`
}

func toChannelJSON(c registry.Channel) channelJSON {
	return channelJSON{ChannelID: c.ChannelID, GuildID: c.GuildID, Name: c.Name, Status: c.Status, RegisteredAt: c.RegisteredAt, UpdatedAt: c.UpdatedAt,
		ReceiveEnabled: c.ReceiveEnabled, AcceptAttachments: c.AcceptAttachments, AcceptEmbeds: c.AcceptEmbeds, AcceptStickers: c.AcceptStickers}
}

// CreateChannel handles POST /v1/channels (channel.manage for the guild).
func (h *Registry) CreateChannel(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ChannelID string `json:"channel_id"`
		GuildID   string `json:"guild_id"`
		Name      string `json:"name"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	ctx := r.Context()
	p := auth.PrincipalFrom(ctx)
	if !p.Can(auth.ChannelManage, req.GuildID) {
		forbidden(w, r)
		return
	}
	ch, eff, err := h.Service.CreateChannel(ctx, p.ActorID(),
		registry.CreateChannelInput{ChannelID: req.ChannelID, GuildID: req.GuildID, Name: req.Name}, requestctx.RequestID(ctx))
	if err != nil {
		writeServiceError(w, r, h.Log, "channel.create", err)
		return
	}
	h.apply(ctx, eff)
	responses.JSON(w, r, http.StatusCreated, toChannelJSON(*ch))
}

// ListChannels handles GET /v1/channels (channel.read), optionally filtered
// with ?guild_id=. Guild-limited keys only see their own guilds' channels.
func (h *Registry) ListChannels(w http.ResponseWriter, r *http.Request) {
	opts, ok := parsePage(w, r, "ACTIVE", "SUSPENDED", "NEEDS_REPAIR")
	if !ok {
		return
	}
	guildID := r.URL.Query().Get("guild_id")
	if guildID != "" && !auth.ValidGuildID(guildID) {
		responses.Error(w, r, apierrors.InvalidRequest, "invalid guild id")
		return
	}
	scope := registry.ScopeFor(auth.PrincipalFrom(r.Context()), auth.ChannelRead)
	chans, next, err := h.Service.ListChannels(r.Context(), opts, scope, guildID)
	if err != nil {
		writeServiceError(w, r, h.Log, "channel.list", err)
		return
	}
	items := make([]channelJSON, len(chans))
	for i, c := range chans {
		items[i] = toChannelJSON(c)
	}
	responses.JSON(w, r, http.StatusOK, map[string]any{"items": items, "next_cursor": cursorString(next)})
}

// channelFor loads the channel named in the path and applies the scope check.
// Channels outside the caller's scope look like channels that do not exist.
func (h *Registry) channelFor(w http.ResponseWriter, r *http.Request, perm auth.Permission) (*registry.Channel, bool) {
	id := r.PathValue("channel_id")
	if !auth.ValidGuildID(id) {
		responses.Error(w, r, apierrors.InvalidRequest, "invalid channel id")
		return nil, false
	}
	ch, err := h.Service.GetChannel(r.Context(), id)
	if err != nil {
		writeServiceError(w, r, h.Log, "channel.get", err)
		return nil, false
	}
	if !auth.PrincipalFrom(r.Context()).Can(perm, ch.GuildID) {
		notFound(w, r)
		return nil, false
	}
	return ch, true
}

// GetChannel handles GET /v1/channels/{channel_id} (channel.read).
func (h *Registry) GetChannel(w http.ResponseWriter, r *http.Request) {
	ch, ok := h.channelFor(w, r, auth.ChannelRead)
	if !ok {
		return
	}
	responses.JSON(w, r, http.StatusOK, toChannelJSON(*ch))
}

// UpdateChannel handles PATCH /v1/channels/{channel_id} (channel.manage):
// rename, suspend or reinstate.
func (h *Registry) UpdateChannel(w http.ResponseWriter, r *http.Request) {
	ch, ok := h.channelFor(w, r, auth.ChannelManage)
	if !ok {
		return
	}
	var req struct {
		Name              *string `json:"name"`
		Status            *string `json:"status"`
		ReceiveEnabled    *bool   `json:"receive_enabled"`
		AcceptAttachments *bool   `json:"accept_attachments"`
		AcceptEmbeds      *bool   `json:"accept_embeds"`
		AcceptStickers    *bool   `json:"accept_stickers"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	ctx := r.Context()
	updated, eff, err := h.Service.UpdateChannel(ctx, auth.PrincipalFrom(ctx).ActorID(), ch.ChannelID,
		registry.UpdateChannelInput{
			Name: req.Name, Status: req.Status, ReceiveEnabled: req.ReceiveEnabled, AcceptAttachments: req.AcceptAttachments,
			AcceptEmbeds: req.AcceptEmbeds, AcceptStickers: req.AcceptStickers,
		}, requestctx.RequestID(ctx))
	if err != nil {
		writeServiceError(w, r, h.Log, "channel.update", err)
		return
	}
	h.apply(ctx, eff)
	responses.JSON(w, r, http.StatusOK, toChannelJSON(*updated))
}

// DeleteChannel handles DELETE /v1/channels/{channel_id} (channel.delete).
func (h *Registry) DeleteChannel(w http.ResponseWriter, r *http.Request) {
	ch, ok := h.channelFor(w, r, auth.ChannelDelete)
	if !ok {
		return
	}
	ctx := r.Context()
	eff, err := h.Service.DeleteChannel(ctx, auth.PrincipalFrom(ctx).ActorID(), ch.ChannelID, requestctx.RequestID(ctx))
	if err != nil {
		writeServiceError(w, r, h.Log, "channel.delete", err)
		return
	}
	h.apply(ctx, eff)
	responses.JSON(w, r, http.StatusOK, map[string]any{"deleted": true, "channel_id": ch.ChannelID})
}
