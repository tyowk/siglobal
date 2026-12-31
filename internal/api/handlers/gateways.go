package handlers

import (
	"context"
	"net/http"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/api/responses"
	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/gateway"
	"github.com/tyowk/siglobal/internal/requestctx"
)

// Gateways serves /v1/gateways.
type Gateways struct {
	Auth *auth.Service
	Log  zerolog.Logger
	// Sessions reports live WebSocket sessions. Optional.
	Sessions SessionLookup
	// OnRevoked runs after a gateway credential is revoked, to disconnect the
	// live session and hand off its channels. Optional.
	OnRevoked func(ctx context.Context, gatewayID string)
}

// SessionLookup reports a gateway's live session.
type SessionLookup interface {
	SessionInfo(gatewayID string) (gateway.SessionInfo, bool)
	SessionInfos(gatewayID string) []gateway.SessionInfo
}

type sessionJSON struct {
	SessionID       string `json:"session_id"`
	ProcessID       string `json:"process_id"`
	ShardCount      int    `json:"shard_count"`
	ShardIDs        []int  `json:"shard_ids"`
	ConnectedAt     int64  `json:"connected_at"`
	LastHeartbeatAt int64  `json:"last_heartbeat_at"`
	LatencyMillis   int64  `json:"latency_ms"`
	MissedBeats     int    `json:"missed_heartbeats"`
}

type gatewayJSON struct {
	GatewayID  string        `json:"gateway_id"`
	Name       string        `json:"name"`
	Status     string        `json:"status"`
	CreatedAt  int64         `json:"created_at"`
	LastSeenAt *int64        `json:"last_seen_at"`
	RevokedAt  *int64        `json:"revoked_at"`
	Online     bool          `json:"online"`
	Session    *sessionJSON  `json:"session"`
	Sessions   []sessionJSON `json:"sessions"`
}

type createGatewayRequest struct {
	Name string `json:"name"`
}

func (h *Gateways) toJSON(g auth.Gateway) gatewayJSON {
	out := gatewayJSON{
		GatewayID: g.ID, Name: g.Name, Status: g.Status, CreatedAt: g.CreatedAt,
		LastSeenAt: g.LastSeenAt, RevokedAt: g.RevokedAt, Sessions: []sessionJSON{},
	}
	if h.Sessions != nil {
		infos := h.Sessions.SessionInfos(g.ID)
		out.Sessions = make([]sessionJSON, 0, len(infos))
		for _, si := range infos {
			out.Sessions = append(out.Sessions, sessionJSON{
				SessionID: si.SessionID, ProcessID: si.ProcessID, ShardCount: si.ShardCount, ShardIDs: si.ShardIDs,
				ConnectedAt: si.ConnectedAt.Unix(), LastHeartbeatAt: si.LastHeartbeatAt.Unix(),
				LatencyMillis: si.LatencyMillis, MissedBeats: si.Missed,
			})
		}
		if len(out.Sessions) > 0 {
			out.Online = true
			out.Session = &out.Sessions[0]
		} else if si, ok := h.Sessions.SessionInfo(g.ID); ok {
			out.Online = true
			out.Session = &sessionJSON{SessionID: si.SessionID, ConnectedAt: si.ConnectedAt.Unix()}
		}
	}
	return out
}

// Create handles POST /v1/gateways (gateway.manage). The gateway credential is
// returned once.
func (h *Gateways) Create(w http.ResponseWriter, r *http.Request) {
	var req createGatewayRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	ctx := r.Context()
	gw, credential, err := h.Auth.IssueGateway(ctx, auth.PrincipalFrom(ctx), req.Name, requestctx.RequestID(ctx))
	if err != nil {
		writeServiceError(w, r, h.Log, "gateway.create", err)
		return
	}
	responses.JSON(w, r, http.StatusCreated, struct {
		gatewayJSON
		Credential string `json:"credential"`
	}{gatewayJSON: h.toJSON(*gw), Credential: credential})
}

// List handles GET /v1/gateways (gateway.read).
func (h *Gateways) List(w http.ResponseWriter, r *http.Request) {
	opts, ok := parsePage(w, r, "ACTIVE", "REVOKED")
	if !ok {
		return
	}
	gws, next, err := h.Auth.ListGateways(r.Context(), opts)
	if err != nil {
		writeServiceError(w, r, h.Log, "gateway.list", err)
		return
	}
	items := make([]gatewayJSON, len(gws))
	for i, g := range gws {
		items[i] = h.toJSON(g)
	}
	responses.JSON(w, r, http.StatusOK, map[string]any{"items": items, "next_cursor": cursorString(next)})
}

// Get handles GET /v1/gateways/{gateway_id} (gateway.read).
func (h *Gateways) Get(w http.ResponseWriter, r *http.Request) {
	gw, err := h.Auth.GetGateway(r.Context(), r.PathValue("gateway_id"))
	if err != nil {
		writeServiceError(w, r, h.Log, "gateway.get", err)
		return
	}
	responses.JSON(w, r, http.StatusOK, h.toJSON(*gw))
}

// Update handles PATCH /v1/gateways/{gateway_id} (gateway.manage).
func (h *Gateways) Update(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name string `json:"name"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	ctx := r.Context()
	gw, err := h.Auth.UpdateGateway(ctx, auth.PrincipalFrom(ctx), r.PathValue("gateway_id"), req.Name, requestctx.RequestID(ctx))
	if err != nil {
		writeServiceError(w, r, h.Log, "gateway.update", err)
		return
	}
	responses.JSON(w, r, http.StatusOK, h.toJSON(*gw))
}

// Revoke handles DELETE /v1/gateways/{gateway_id} (gateway.revoke).
func (h *Gateways) Revoke(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	gw, err := h.Auth.RevokeGateway(ctx, auth.PrincipalFrom(ctx), r.PathValue("gateway_id"), requestctx.RequestID(ctx))
	if err != nil {
		writeServiceError(w, r, h.Log, "gateway.revoke", err)
		return
	}
	if h.OnRevoked != nil {
		h.OnRevoked(ctx, gw.ID)
	}
	responses.JSON(w, r, http.StatusOK, h.toJSON(*gw))
}
