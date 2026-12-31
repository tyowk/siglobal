package handlers

import (
	"net/http"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/api/responses"
	"github.com/tyowk/siglobal/internal/auth"
	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/registry"
	"github.com/tyowk/siglobal/internal/requestctx"
	"github.com/tyowk/siglobal/internal/webhook"
)

// Webhooks serves /v1/webhooks. Responses never include webhook tokens.
type Webhooks struct {
	Manager  *webhook.Manager
	Registry *registry.Service
	Log      zerolog.Logger
}

type webhookJSON struct {
	WebhookID        string  `json:"webhook_id"`
	GuildID          string  `json:"guild_id"`
	ChannelID        string  `json:"channel_id"`
	Status           string  `json:"status"`
	CreatedAt        int64   `json:"created_at"`
	LastUsedAt       *int64  `json:"last_used_at"`
	LastErrorAt      *int64  `json:"last_error_at"`
	LastError        *string `json:"last_error"`
	RateLimitedUntil *int64  `json:"rate_limited_until"`
}

func toWebhookJSON(w webhook.Webhook) webhookJSON {
	return webhookJSON{
		WebhookID: w.WebhookID, GuildID: w.GuildID, ChannelID: w.ChannelID, Status: w.Status, CreatedAt: w.CreatedAt,
		LastUsedAt: w.LastUsedAt, LastErrorAt: w.LastErrorAt, LastError: w.LastError, RateLimitedUntil: w.RateLimitedUntil,
	}
}

// List handles GET /v1/webhooks (webhook.read).
func (h *Webhooks) List(w http.ResponseWriter, r *http.Request) {
	opts, ok := parsePage(w, r, "ACTIVE", "UNAVAILABLE", "INACCESSIBLE", "DELETED")
	if !ok {
		return
	}
	q := r.URL.Query()
	f := webhook.Filter{ChannelID: q.Get("channel_id"), GuildID: q.Get("guild_id")}
	if (f.ChannelID != "" && !auth.ValidGuildID(f.ChannelID)) || (f.GuildID != "" && !auth.ValidGuildID(f.GuildID)) {
		responses.Error(w, r, apierrors.InvalidRequest, "invalid channel_id or guild_id filter")
		return
	}
	scope := registry.ScopeFor(auth.PrincipalFrom(r.Context()), auth.WebhookRead)
	list, next, err := h.Manager.List(r.Context(), opts, scope, f)
	if err != nil {
		writeServiceError(w, r, h.Log, "webhook.list", err)
		return
	}
	items := make([]webhookJSON, len(list))
	for i, wh := range list {
		items[i] = toWebhookJSON(wh)
	}
	responses.JSON(w, r, http.StatusOK, map[string]any{"items": items, "next_cursor": cursorString(next)})
}

// load fetches the webhook named in the path and applies the scope check;
// webhooks outside the caller's scope look like they do not exist.
func (h *Webhooks) load(w http.ResponseWriter, r *http.Request, perm auth.Permission) (*webhook.Webhook, bool) {
	id := r.PathValue("webhook_id")
	if !webhook.ValidWebhookID(id) {
		responses.Error(w, r, apierrors.InvalidRequest, "invalid webhook id")
		return nil, false
	}
	wh, err := h.Manager.Get(r.Context(), id)
	if err != nil {
		writeServiceError(w, r, h.Log, "webhook.get", err)
		return nil, false
	}
	if !auth.PrincipalFrom(r.Context()).Can(perm, wh.GuildID) {
		notFound(w, r)
		return nil, false
	}
	return wh, true
}

// Get handles GET /v1/webhooks/{webhook_id} (webhook.read).
func (h *Webhooks) Get(w http.ResponseWriter, r *http.Request) {
	wh, ok := h.load(w, r, auth.WebhookRead)
	if !ok {
		return
	}
	responses.JSON(w, r, http.StatusOK, toWebhookJSON(*wh))
}

// Register handles POST /v1/webhooks/register (webhook.manage for the channel's
// guild). The webhook is verified with Discord before it is stored.
func (h *Webhooks) Register(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ChannelID string `json:"channel_id"`
		WebhookID string `json:"webhook_id"`
		Token     string `json:"token"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	ctx := r.Context()
	p := auth.PrincipalFrom(ctx)
	// An unknown channel and a channel outside the caller's scope answer alike.
	ch, err := h.Registry.GetChannel(ctx, req.ChannelID)
	if err != nil || !p.Can(auth.WebhookManage, ch.GuildID) {
		forbidden(w, r)
		return
	}
	wh, err := h.Manager.Register(ctx, p.ActorID(),
		webhook.RegisterInput{ChannelID: req.ChannelID, WebhookID: req.WebhookID, Token: webhook.SecretString(req.Token)},
		requestctx.RequestID(ctx))
	if err != nil {
		writeServiceError(w, r, h.Log, "webhook.register", err)
		return
	}
	responses.JSON(w, r, http.StatusCreated, toWebhookJSON(*wh))
}

// Delete handles DELETE /v1/webhooks/{webhook_id} (webhook.manage). It removes
// the backend's record only; the webhook is not deleted on Discord.
func (h *Webhooks) Delete(w http.ResponseWriter, r *http.Request) {
	wh, ok := h.load(w, r, auth.WebhookManage)
	if !ok {
		return
	}
	ctx := r.Context()
	if err := h.Manager.Delete(ctx, auth.PrincipalFrom(ctx).ActorID(), wh.WebhookID, requestctx.RequestID(ctx)); err != nil {
		writeServiceError(w, r, h.Log, "webhook.delete", err)
		return
	}
	responses.JSON(w, r, http.StatusOK, map[string]any{"deleted": true, "webhook_id": wh.WebhookID})
}

// Repair handles POST /v1/webhooks/{webhook_id}/repair (webhook.manage): check
// the webhook against Discord now and ask the owning gateway for replacements
// if the channel's pool is short.
func (h *Webhooks) Repair(w http.ResponseWriter, r *http.Request) {
	wh, ok := h.load(w, r, auth.WebhookManage)
	if !ok {
		return
	}
	updated, err := h.Manager.RepairNow(r.Context(), wh.WebhookID)
	if err != nil {
		writeServiceError(w, r, h.Log, "webhook.repair", err)
		return
	}
	responses.JSON(w, r, http.StatusOK, toWebhookJSON(*updated))
}
