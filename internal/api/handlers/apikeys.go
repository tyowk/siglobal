package handlers

import (
	"net/http"
	"strconv"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/api/responses"
	"github.com/tyowk/siglobal/internal/auth"
	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/requestctx"
)

// APIKeys serves /v1/apikeys.
type APIKeys struct {
	Auth *auth.Service
	Log  zerolog.Logger
}

type grantJSON struct {
	Permission string  `json:"permission"`
	GuildScope *string `json:"guild_scope"`
}

type createKeyRequest struct {
	Name        string      `json:"name"`
	Permissions []grantJSON `json:"permissions"`
	ExpiresAt   *int64      `json:"expires_at"`
}

type updateKeyRequest struct {
	Name        *string      `json:"name"`
	Permissions *[]grantJSON `json:"permissions"`
}

type keyJSON struct {
	ID          int64        `json:"id"`
	Name        string       `json:"name"`
	OwnerID     string       `json:"owner_id"`
	Status      string       `json:"status"`
	CreatedAt   int64        `json:"created_at"`
	ExpiresAt   *int64       `json:"expires_at"`
	LastUsedAt  *int64       `json:"last_used_at"`
	RevokedAt   *int64       `json:"revoked_at"`
	Permissions []auth.Grant `json:"permissions"`
}

func toKeyJSON(k auth.APIKey) keyJSON {
	perms := k.Permissions
	if perms == nil {
		perms = []auth.Grant{}
	}
	return keyJSON{
		ID: k.ID, Name: k.Name, OwnerID: k.OwnerID, Status: k.Status, CreatedAt: k.CreatedAt,
		ExpiresAt: k.ExpiresAt, LastUsedAt: k.LastUsedAt, RevokedAt: k.RevokedAt, Permissions: perms,
	}
}

// Create handles POST /v1/apikeys (apikey.create). The key is returned once.
func (h *APIKeys) Create(w http.ResponseWriter, r *http.Request) {
	var req createKeyRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	grants := make([]auth.Grant, len(req.Permissions))
	for i, g := range req.Permissions {
		grants[i] = auth.Grant{Permission: auth.Permission(g.Permission), GuildScope: g.GuildScope}
	}
	ctx := r.Context()
	key, secret, err := h.Auth.CreateAPIKey(ctx, auth.PrincipalFrom(ctx),
		auth.CreateAPIKeyInput{Name: req.Name, Grants: grants, ExpiresAt: req.ExpiresAt}, requestctx.RequestID(ctx))
	if err != nil {
		writeServiceError(w, r, h.Log, "apikey.create", err)
		return
	}
	responses.JSON(w, r, http.StatusCreated, struct {
		keyJSON
		Key string `json:"key"`
	}{keyJSON: toKeyJSON(*key), Key: secret})
}

// List handles GET /v1/apikeys (apikey.read).
func (h *APIKeys) List(w http.ResponseWriter, r *http.Request) {
	opts, ok := parsePage(w, r, "ACTIVE", "REVOKED")
	if !ok {
		return
	}
	keys, next, err := h.Auth.ListAPIKeys(r.Context(), opts)
	if err != nil {
		writeServiceError(w, r, h.Log, "apikey.list", err)
		return
	}
	items := make([]keyJSON, len(keys))
	for i, k := range keys {
		items[i] = toKeyJSON(k)
	}
	responses.JSON(w, r, http.StatusOK, map[string]any{"items": items, "next_cursor": cursorString(next)})
}

func keyID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("key_id"), 10, 64)
	if err != nil || id < 1 {
		responses.Error(w, r, apierrors.InvalidRequest, "invalid key id")
		return 0, false
	}
	return id, true
}

// Get handles GET /v1/apikeys/{key_id} (apikey.read).
func (h *APIKeys) Get(w http.ResponseWriter, r *http.Request) {
	id, ok := keyID(w, r)
	if !ok {
		return
	}
	key, err := h.Auth.GetAPIKey(r.Context(), id)
	if err != nil {
		writeServiceError(w, r, h.Log, "apikey.get", err)
		return
	}
	responses.JSON(w, r, http.StatusOK, toKeyJSON(*key))
}

// Update handles PATCH /v1/apikeys/{key_id} (apikey.create).
func (h *APIKeys) Update(w http.ResponseWriter, r *http.Request) {
	id, ok := keyID(w, r)
	if !ok {
		return
	}
	var req updateKeyRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	var grants *[]auth.Grant
	if req.Permissions != nil {
		converted := make([]auth.Grant, len(*req.Permissions))
		for i, g := range *req.Permissions {
			converted[i] = auth.Grant{Permission: auth.Permission(g.Permission), GuildScope: g.GuildScope}
		}
		grants = &converted
	}
	ctx := r.Context()
	key, err := h.Auth.UpdateAPIKey(ctx, auth.PrincipalFrom(ctx), id,
		auth.UpdateAPIKeyInput{Name: req.Name, Grants: grants}, requestctx.RequestID(ctx))
	if err != nil {
		writeServiceError(w, r, h.Log, "apikey.update", err)
		return
	}
	responses.JSON(w, r, http.StatusOK, toKeyJSON(*key))
}

// Revoke handles DELETE /v1/apikeys/{key_id} (apikey.revoke).
func (h *APIKeys) Revoke(w http.ResponseWriter, r *http.Request) {
	id, ok := keyID(w, r)
	if !ok {
		return
	}
	ctx := r.Context()
	key, err := h.Auth.RevokeAPIKey(ctx, auth.PrincipalFrom(ctx), id, requestctx.RequestID(ctx))
	if err != nil {
		writeServiceError(w, r, h.Log, "apikey.revoke", err)
		return
	}
	responses.JSON(w, r, http.StatusOK, toKeyJSON(*key))
}
