package handlers

import (
	"net/http"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/api/responses"
	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/moderation"
	"github.com/tyowk/siglobal/internal/requestctx"
)

// Users serves profile and moderation endpoints.
type Users struct {
	Service *moderation.Service
	Log     zerolog.Logger
}

type userJSON struct {
	ID         string  `json:"id"`
	Username   string  `json:"username"`
	GlobalName *string `json:"global_name"`
	AvatarURL  *string `json:"avatar_url"`
	Bot        bool    `json:"bot"`
	FirstSeen  int64   `json:"first_seen_at"`
	LastSeen   int64   `json:"last_seen_at"`
}

type banJSON struct {
	ID            int64   `json:"id"`
	UserID        string  `json:"user_id"`
	Reason        string  `json:"reason"`
	ModeratorID   string  `json:"moderator_id"`
	InternalNotes *string `json:"internal_notes,omitempty"`
	CreatedAt     int64   `json:"created_at"`
	ExpiresAt     *int64  `json:"expires_at"`
	RevokedAt     *int64  `json:"revoked_at"`
	Status        string  `json:"status"`
}

type restrictionJSON struct {
	ID        int64  `json:"id"`
	UserID    string `json:"user_id"`
	GuildID   string `json:"guild_id"`
	ChannelID string `json:"channel_id,omitempty"`
	ActorID   string `json:"actor_id"`
	Reason    string `json:"reason"`
	CreatedAt int64  `json:"created_at"`
	ExpiresAt *int64 `json:"expires_at"`
	RevokedAt *int64 `json:"revoked_at"`
	Status    string `json:"status"`
}

func toBanJSON(b moderation.Ban) banJSON {
	return banJSON{
		ID: b.ID, UserID: b.UserID, Reason: b.Reason, ModeratorID: b.ModeratorID,
		InternalNotes: b.InternalNotes, CreatedAt: b.CreatedAt, ExpiresAt: b.ExpiresAt,
		RevokedAt: b.RevokedAt, Status: b.Status,
	}
}

// Get handles GET /v1/users/{user_id}.
func (h *Users) Get(w http.ResponseWriter, r *http.Request) {
	u, err := h.Service.GetUser(r.Context(), r.PathValue("user_id"))
	if err != nil {
		writeServiceError(w, r, h.Log, "user.get", err)
		return
	}
	responses.JSON(w, r, http.StatusOK, userJSON{
		ID: u.ID, Username: u.Username, GlobalName: u.GlobalName, AvatarURL: u.AvatarURL,
		Bot: u.Bot, FirstSeen: u.FirstSeen, LastSeen: u.LastSeen,
	})
}

// ListBans handles GET /v1/users/{user_id}/bans.
func (h *Users) ListBans(w http.ResponseWriter, r *http.Request) {
	opts, ok := parsePage(w, r, "ACTIVE", "REVOKED", "EXPIRED")
	if !ok {
		return
	}
	bans, next, err := h.Service.ListBans(r.Context(), r.PathValue("user_id"), opts)
	if err != nil {
		writeServiceError(w, r, h.Log, "user.bans.list", err)
		return
	}
	items := make([]banJSON, len(bans))
	for i, b := range bans {
		items[i] = toBanJSON(b)
	}
	responses.JSON(w, r, http.StatusOK, map[string]any{"items": items, "next_cursor": cursorString(next)})
}

// Ban handles POST /v1/users/{user_id}/ban.
func (h *Users) Ban(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Reason        string `json:"reason"`
		InternalNotes string `json:"internal_notes"`
		ExpiresAt     *int64 `json:"expires_at"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	p := auth.PrincipalFrom(r.Context())
	ban, err := h.Service.BanUser(r.Context(), p.ActorID(), r.PathValue("user_id"),
		req.Reason, req.InternalNotes, req.ExpiresAt, requestctx.RequestID(r.Context()))
	if err != nil {
		writeServiceError(w, r, h.Log, "user.ban", err)
		return
	}
	responses.JSON(w, r, http.StatusCreated, toBanJSON(*ban))
}

// Unban handles DELETE /v1/users/{user_id}/ban.
func (h *Users) Unban(w http.ResponseWriter, r *http.Request) {
	p := auth.PrincipalFrom(r.Context())
	userID := r.PathValue("user_id")
	if err := h.Service.UnbanUser(r.Context(), p.ActorID(), userID, requestctx.RequestID(r.Context())); err != nil {
		writeServiceError(w, r, h.Log, "user.unban", err)
		return
	}
	responses.JSON(w, r, http.StatusOK, map[string]string{"user_id": userID, "status": "UNBANNED"})
}

// Restrict handles POST /v1/guilds/{guild_id}/users/{user_id}/restriction.
func (h *Users) Restrict(w http.ResponseWriter, r *http.Request) {
	guildID, userID := r.PathValue("guild_id"), r.PathValue("user_id")
	p := auth.PrincipalFrom(r.Context())
	if !p.Can(auth.ModerationManage, guildID) {
		notFound(w, r)
		return
	}
	var req struct {
		Reason    string `json:"reason"`
		ExpiresAt *int64 `json:"expires_at"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	restriction, err := h.Service.RestrictUser(r.Context(), p.ActorID(), userID, guildID, req.Reason,
		req.ExpiresAt, requestctx.RequestID(r.Context()))
	if err != nil {
		writeServiceError(w, r, h.Log, "user.restrict", err)
		return
	}
	responses.JSON(w, r, http.StatusCreated, restrictionJSON{
		ID: restriction.ID, UserID: restriction.UserID, GuildID: restriction.GuildID,
		ActorID: restriction.ActorID, Reason: restriction.Reason, CreatedAt: restriction.CreatedAt,
		ExpiresAt: restriction.ExpiresAt, RevokedAt: restriction.RevokedAt, Status: restriction.Status,
	})
}

// Unrestrict handles DELETE /v1/guilds/{guild_id}/users/{user_id}/restriction.
func (h *Users) Unrestrict(w http.ResponseWriter, r *http.Request) {
	guildID, userID := r.PathValue("guild_id"), r.PathValue("user_id")
	p := auth.PrincipalFrom(r.Context())
	if !p.Can(auth.ModerationManage, guildID) {
		notFound(w, r)
		return
	}
	if err := h.Service.UnrestrictUser(r.Context(), p.ActorID(), userID, guildID, requestctx.RequestID(r.Context())); err != nil {
		writeServiceError(w, r, h.Log, "user.unrestrict", err)
		return
	}
	responses.JSON(w, r, http.StatusOK, map[string]string{"user_id": userID, "status": "UNRESTRICTED"})
}

// RestrictChannel handles POST /v1/channels/{channel_id}/users/{user_id}/restriction.
func (h *Users) RestrictChannel(w http.ResponseWriter, r *http.Request) {
	channelID, userID := r.PathValue("channel_id"), r.PathValue("user_id")
	p := auth.PrincipalFrom(r.Context())
	guildID, err := h.Service.GuildForChannel(r.Context(), channelID)
	if err != nil {
		writeServiceError(w, r, h.Log, "user.restrict_channel", err)
		return
	}
	if !p.Can(auth.ModerationManage, guildID) {
		notFound(w, r)
		return
	}
	var req struct {
		Reason    string `json:"reason"`
		ExpiresAt *int64 `json:"expires_at"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	restriction, err := h.Service.RestrictChannelUser(r.Context(), p.ActorID(), userID, channelID,
		req.Reason, req.ExpiresAt, requestctx.RequestID(r.Context()))
	if err != nil {
		writeServiceError(w, r, h.Log, "user.restrict_channel", err)
		return
	}
	responses.JSON(w, r, http.StatusCreated, restrictionJSON{
		ID: restriction.ID, UserID: restriction.UserID, GuildID: restriction.GuildID,
		ChannelID: restriction.ChannelID, ActorID: restriction.ActorID, Reason: restriction.Reason,
		CreatedAt: restriction.CreatedAt, ExpiresAt: restriction.ExpiresAt,
		RevokedAt: restriction.RevokedAt, Status: restriction.Status,
	})
}

// UnrestrictChannel handles DELETE /v1/channels/{channel_id}/users/{user_id}/restriction.
func (h *Users) UnrestrictChannel(w http.ResponseWriter, r *http.Request) {
	channelID, userID := r.PathValue("channel_id"), r.PathValue("user_id")
	p := auth.PrincipalFrom(r.Context())
	guildID, err := h.Service.GuildForChannel(r.Context(), channelID)
	if err != nil {
		writeServiceError(w, r, h.Log, "user.unrestrict_channel", err)
		return
	}
	if !p.Can(auth.ModerationManage, guildID) {
		notFound(w, r)
		return
	}
	if err := h.Service.UnrestrictChannelUser(r.Context(), p.ActorID(), userID, channelID, requestctx.RequestID(r.Context())); err != nil {
		writeServiceError(w, r, h.Log, "user.unrestrict_channel", err)
		return
	}
	responses.JSON(w, r, http.StatusOK, map[string]string{"user_id": userID, "status": "UNRESTRICTED"})
}
