package handlers

import (
	"encoding/json"
	"net/http"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/api/responses"
	"github.com/tyowk/siglobal/internal/auth"
	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/message"
	"github.com/tyowk/siglobal/internal/registry"
	"github.com/tyowk/siglobal/internal/requestctx"
)

// Messages serves read and moderation access to accepted messages.
type Messages struct {
	Store *message.Store
	Log   zerolog.Logger
}

type messageAuthorJSON struct {
	ID         string  `json:"id"`
	Username   string  `json:"username"`
	GlobalName *string `json:"global_name"`
	AvatarURL  *string `json:"avatar_url"`
	Bot        bool    `json:"bot"`
}

type attachmentJSON struct {
	ID          string `json:"id"`
	Filename    string `json:"filename"`
	ContentType string `json:"content_type"`
	Size        int64  `json:"size"`
	Width       *int   `json:"width"`
	Height      *int   `json:"height"`
	URL         string `json:"url"`
	ProxyURL    string `json:"proxy_url,omitempty"`
}

type stickerJSON struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	FormatType int    `json:"format_type"`
	URL        string `json:"url,omitempty"`
}

type messageJSON struct {
	ID                 string            `json:"id"`
	SourceMessageID    string            `json:"source_message_id"`
	GuildID            string            `json:"guild_id"`
	ChannelID          string            `json:"channel_id"`
	Author             messageAuthorJSON `json:"author"`
	Content            string            `json:"content"`
	ReferenceMessageID *string           `json:"reference_message_id"`
	Attachments        []attachmentJSON  `json:"attachments"`
	Embeds             []json.RawMessage `json:"embeds"`
	Stickers           []stickerJSON     `json:"stickers"`
	CreatedAt          int64             `json:"created_at"`
	UpdatedAt          int64             `json:"updated_at"`
	ExpiresAt          int64             `json:"expires_at"`
	DeletionStatus     string            `json:"deletion_status"`
}

func toMessageJSON(m message.StoredMessage) messageJSON {
	out := messageJSON{
		ID: m.ID, SourceMessageID: m.SourceMessageID, GuildID: m.GuildID, ChannelID: m.ChannelID,
		Author:  messageAuthorJSON{ID: m.Author.ID, Username: m.Author.Username, GlobalName: m.Author.GlobalName, AvatarURL: m.Author.AvatarURL, Bot: m.Author.Bot},
		Content: m.Content, ReferenceMessageID: m.ReferenceMessageID, Embeds: m.Embeds,
		CreatedAt: m.CreatedAt, UpdatedAt: m.UpdatedAt, ExpiresAt: m.ExpiresAt, DeletionStatus: m.DeletionStatus,
		Attachments: make([]attachmentJSON, len(m.Attachments)), Stickers: make([]stickerJSON, len(m.Stickers)),
	}
	for i, a := range m.Attachments {
		out.Attachments[i] = attachmentJSON{ID: a.ID, Filename: a.Filename, ContentType: a.ContentType, Size: a.Size,
			Width: a.Width, Height: a.Height, URL: a.URL, ProxyURL: a.ProxyURL}
	}
	for i, s := range m.Stickers {
		out.Stickers[i] = stickerJSON{ID: s.ID, Name: s.Name, FormatType: s.FormatType, URL: s.URL}
	}
	return out
}

// List handles GET /v1/messages (message.read). Filters: guild_id, channel_id
// and author_id (source IDs) and status (deletion status).
func (h *Messages) List(w http.ResponseWriter, r *http.Request) {
	opts, ok := parsePage(w, r, "NONE", "REQUESTED", "DELETED")
	if !ok {
		return
	}
	q := r.URL.Query()
	f := message.Filter{GuildID: q.Get("guild_id"), ChannelID: q.Get("channel_id"), AuthorID: q.Get("author_id")}
	for _, v := range []string{f.GuildID, f.ChannelID, f.AuthorID} {
		if v != "" && !auth.ValidGuildID(v) {
			responses.Error(w, r, apierrors.InvalidRequest, "guild_id, channel_id and author_id must be numeric Discord IDs")
			return
		}
	}
	scope := registry.ScopeFor(auth.PrincipalFrom(r.Context()), auth.MessageRead)
	msgs, next, err := h.Store.List(r.Context(), opts, scope, f)
	if err != nil {
		writeServiceError(w, r, h.Log, "message.list", err)
		return
	}
	items := make([]messageJSON, len(msgs))
	for i, m := range msgs {
		items[i] = toMessageJSON(m)
	}
	responses.JSON(w, r, http.StatusOK, map[string]any{"items": items, "next_cursor": cursorString(next)})
}

// Get handles GET /v1/messages/{message_id} (message.read). Messages from
// guilds outside the caller's scope look like they do not exist.
func (h *Messages) Get(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("message_id")
	if !message.ValidGlobalID(id) {
		responses.Error(w, r, apierrors.InvalidRequest, "invalid message id")
		return
	}
	m, err := h.Store.Get(r.Context(), id)
	if err != nil {
		writeServiceError(w, r, h.Log, "message.get", err)
		return
	}
	if !auth.PrincipalFrom(r.Context()).Can(auth.MessageRead, m.GuildID) {
		notFound(w, r)
		return
	}
	responses.JSON(w, r, http.StatusOK, toMessageJSON(*m))
}

// Edit handles PATCH /v1/messages/{message_id}.
func (h *Messages) Edit(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("message_id")
	if !message.ValidGlobalID(id) {
		responses.Error(w, r, apierrors.InvalidRequest, "invalid message id")
		return
	}
	var req struct {
		Content string `json:"content"`
		Reason  string `json:"reason"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	ctx := r.Context()
	m, err := h.Store.Get(ctx, id)
	if err != nil {
		writeServiceError(w, r, h.Log, "message.edit", err)
		return
	}
	p := auth.PrincipalFrom(ctx)
	if !p.Can(auth.MessageEdit, m.GuildID) {
		notFound(w, r)
		return
	}
	if err := h.Store.ModerateEdit(ctx, p.ActorID(), id, req.Content, req.Reason, requestctx.RequestID(ctx)); err != nil {
		writeServiceError(w, r, h.Log, "message.edit", err)
		return
	}
	responses.JSON(w, r, http.StatusAccepted, map[string]string{"message_id": id, "status": "EDIT_QUEUED"})
}

// Delete handles DELETE /v1/messages/{message_id}.
func (h *Messages) Delete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("message_id")
	if !message.ValidGlobalID(id) {
		responses.Error(w, r, apierrors.InvalidRequest, "invalid message id")
		return
	}
	ctx := r.Context()
	m, err := h.Store.Get(ctx, id)
	if err != nil {
		writeServiceError(w, r, h.Log, "message.delete", err)
		return
	}
	p := auth.PrincipalFrom(ctx)
	if !p.Can(auth.MessageDelete, m.GuildID) {
		notFound(w, r)
		return
	}
	if err := h.Store.ModerateDelete(ctx, p.ActorID(), id, r.URL.Query().Get("reason"), requestctx.RequestID(ctx)); err != nil {
		writeServiceError(w, r, h.Log, "message.delete", err)
		return
	}
	responses.JSON(w, r, http.StatusAccepted, map[string]string{"message_id": id, "status": "DELETE_REQUESTED"})
}
