package handlers

import (
	"net/http"
	"strconv"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/api/responses"
	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/delivery"
	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/requestctx"
)

// Deliveries exposes operator reconciliation for ambiguous webhook outcomes.
type Deliveries struct {
	Engine *delivery.Engine
	Log    zerolog.Logger
}

type unknownDeliveryJSON struct {
	QueueID              int64  `json:"queue_id"`
	GlobalMessageID      string `json:"global_message_id"`
	DestinationGuildID   string `json:"destination_guild_id"`
	DestinationChannelID string `json:"destination_channel_id"`
	Operation            string `json:"operation"`
	Attempts             int    `json:"attempts"`
	LastError            string `json:"last_error"`
	WebhookID            string `json:"webhook_id,omitempty"`
	WebhookMessageID     string `json:"webhook_message_id,omitempty"`
	CreatedAt            int64  `json:"created_at"`
}

func toUnknownDeliveryJSON(j delivery.UnknownJob) unknownDeliveryJSON {
	return unknownDeliveryJSON{
		QueueID: j.QueueID, GlobalMessageID: j.GlobalMessageID,
		DestinationGuildID: j.DestinationGuildID, DestinationChannelID: j.DestinationChannelID,
		Operation: j.Operation, Attempts: j.Attempts, LastError: j.LastError,
		WebhookID: j.WebhookID, WebhookMessageID: j.WebhookMessageID, CreatedAt: j.CreatedAt,
	}
}

// ListUnknown returns ambiguous queue entries for system operators.
func (h *Deliveries) ListUnknown(w http.ResponseWriter, r *http.Request) {
	opts, ok := parsePage(w, r)
	if !ok {
		return
	}
	jobs, next, err := h.Engine.ListUnknown(r.Context(), opts)
	if err != nil {
		writeServiceError(w, r, h.Log, "delivery.list_unknown", err)
		return
	}
	items := make([]unknownDeliveryJSON, len(jobs))
	for i, job := range jobs {
		items[i] = toUnknownDeliveryJSON(job)
	}
	responses.JSON(w, r, http.StatusOK, map[string]any{"items": items, "next_cursor": cursorString(next)})
}

// Reconcile handles an explicit operator decision for an UNKNOWN job.
func (h *Deliveries) Reconcile(w http.ResponseWriter, r *http.Request) {
	queueID, err := strconv.ParseInt(r.PathValue("queue_id"), 10, 64)
	if err != nil || queueID < 1 {
		responses.Error(w, r, apierrors.InvalidRequest, "invalid queue_id")
		return
	}
	var req struct {
		Outcome          string `json:"outcome"`
		DiscordMessageID string `json:"discord_message_id,omitempty"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	ctx := r.Context()
	if err := h.Engine.ReconcileUnknown(ctx, auth.PrincipalFrom(ctx).ActorID(), queueID,
		req.Outcome, req.DiscordMessageID, requestctx.RequestID(ctx)); err != nil {
		writeServiceError(w, r, h.Log, "delivery.reconcile", err)
		return
	}
	responses.JSON(w, r, http.StatusOK, map[string]any{
		"queue_id": queueID, "outcome": req.Outcome, "status": "RECONCILED",
	})
}
