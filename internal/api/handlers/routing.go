package handlers

import (
	"net/http"
	"strconv"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/api/responses"
	"github.com/tyowk/siglobal/internal/auth"
	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/requestctx"
	"github.com/tyowk/siglobal/internal/routing"
)

// Routing serves the network exclusion endpoints.
type Routing struct {
	Router *routing.Router
	Log    zerolog.Logger
}

type exclusionJSON struct {
	ID                 int64   `json:"id"`
	SourceGuildID      string  `json:"source_guild_id"`
	DestinationGuildID string  `json:"destination_guild_id"`
	Reason             *string `json:"reason"`
	CreatedBy          string  `json:"created_by"`
	CreatedAt          int64   `json:"created_at"`
}

func toExclusionJSON(e routing.Exclusion) exclusionJSON {
	return exclusionJSON{ID: e.ID, SourceGuildID: e.SourceGuildID, DestinationGuildID: e.DestinationGuildID, Reason: e.Reason, CreatedBy: e.CreatedBy, CreatedAt: e.CreatedAt}
}

// ListExclusions handles GET /v1/routing/exclusions (system.read).
func (h *Routing) ListExclusions(w http.ResponseWriter, r *http.Request) {
	opts, ok := parsePage(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	f := routing.ExclusionFilter{SourceGuildID: q.Get("source_guild_id"), DestinationGuildID: q.Get("destination_guild_id")}
	for _, v := range []string{f.SourceGuildID, f.DestinationGuildID} {
		if v != "" && !auth.ValidGuildID(v) {
			responses.Error(w, r, apierrors.InvalidRequest, "guild filters must be numeric Discord IDs")
			return
		}
	}
	list, next, err := h.Router.ListExclusions(r.Context(), opts, f)
	if err != nil {
		writeServiceError(w, r, h.Log, "routing.list", err)
		return
	}
	items := make([]exclusionJSON, len(list))
	for i, e := range list {
		items[i] = toExclusionJSON(e)
	}
	responses.JSON(w, r, http.StatusOK, map[string]any{"items": items, "next_cursor": cursorString(next)})
}

// CreateExclusion handles POST /v1/routing/exclusions (system.manage).
func (h *Routing) CreateExclusion(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SourceGuildID      string `json:"source_guild_id"`
		DestinationGuildID string `json:"destination_guild_id"`
		Reason             string `json:"reason"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	ctx := r.Context()
	ex, err := h.Router.AddExclusion(ctx, auth.PrincipalFrom(ctx).ActorID(), req.SourceGuildID, req.DestinationGuildID, req.Reason, requestctx.RequestID(ctx))
	if err != nil {
		writeServiceError(w, r, h.Log, "routing.create", err)
		return
	}
	responses.JSON(w, r, http.StatusCreated, toExclusionJSON(*ex))
}

// DeleteExclusion handles DELETE /v1/routing/exclusions/{exclusion_id} (system.manage).
func (h *Routing) DeleteExclusion(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("exclusion_id"), 10, 64)
	if err != nil || id < 1 {
		responses.Error(w, r, apierrors.InvalidRequest, "invalid exclusion id")
		return
	}
	ctx := r.Context()
	if err := h.Router.RemoveExclusion(ctx, auth.PrincipalFrom(ctx).ActorID(), id, requestctx.RequestID(ctx)); err != nil {
		writeServiceError(w, r, h.Log, "routing.delete", err)
		return
	}
	responses.JSON(w, r, http.StatusOK, map[string]any{"deleted": true, "id": id})
}
