// Package handlers contains the REST endpoint handlers.
package handlers

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/api/middleware"
	"github.com/tyowk/siglobal/internal/api/responses"
	"github.com/tyowk/siglobal/internal/auth"
	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/requestctx"
	"github.com/tyowk/siglobal/internal/webhook"
)

// decodeJSON reads exactly one JSON object into dst, rejecting unknown fields
// and trailing data. It writes the error response itself and returns false on
// failure. Parse errors are never echoed back to the client.
func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	if mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mt != "application/json" {
		responses.Error(w, r, apierrors.InvalidRequest, "Content-Type must be application/json")
		return false
	}
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	err := dec.Decode(dst)
	if err == nil {
		if _, extra := dec.Token(); !errors.Is(extra, io.EOF) {
			err = errors.New("trailing data")
		}
	}
	if err != nil {
		if middleware.ErrBodyTooLarge(err) {
			responses.Error(w, r, apierrors.PayloadTooLarge, "request body is too large")
		} else {
			responses.Error(w, r, apierrors.InvalidRequest, "request body is not valid for this endpoint")
		}
		return false
	}
	return true
}

// writeServiceError maps service errors to safe API responses. Unexpected
// errors are logged and reported generically.
func writeServiceError(w http.ResponseWriter, r *http.Request, log zerolog.Logger, op string, err error) {
	var in *auth.InvalidInputError
	var conflict *auth.ConflictError
	switch {
	case errors.Is(err, webhook.ErrUnavailable):
		responses.Error(w, r, apierrors.WebhookUnavailable, "discord could not confirm the webhook right now; retry shortly")
	case errors.As(err, &conflict):
		responses.Error(w, r, apierrors.ResourceConflict, conflict.Message)
	case errors.As(err, &in):
		responses.Error(w, r, apierrors.InvalidRequest, in.Message)
	case errors.Is(err, auth.ErrNotFound):
		responses.Error(w, r, apierrors.ResourceNotFound, "the requested resource does not exist")
	case errors.Is(err, auth.ErrForbidden):
		responses.Error(w, r, apierrors.Forbidden, "operation not permitted")
	default:
		log.Error().
			Str("component", "api").
			Str("operation", op).
			Str("request_id", requestctx.RequestID(r.Context())).
			Str("error_code", string(apierrors.InternalError)).
			Err(err).
			Msg("request failed")
		responses.Error(w, r, apierrors.InternalError, "internal server error")
	}
}

const (
	defaultPageSize = 50
	maxPageSize     = 100
)

// parsePage reads limit, cursor, order and status from the query string. It
// writes the error response itself and returns false on failure.
func parsePage(w http.ResponseWriter, r *http.Request, statuses ...string) (auth.ListOptions, bool) {
	q := r.URL.Query()
	opts := auth.ListOptions{Limit: defaultPageSize}

	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > maxPageSize {
			responses.Error(w, r, apierrors.InvalidRequest, "limit must be between 1 and "+strconv.Itoa(maxPageSize))
			return opts, false
		}
		opts.Limit = n
	}
	switch q.Get("order") {
	case "", "asc":
	case "desc":
		opts.Desc = true
	default:
		responses.Error(w, r, apierrors.InvalidRequest, "order must be asc or desc")
		return opts, false
	}
	if v := q.Get("cursor"); v != "" {
		raw, err := base64.RawURLEncoding.DecodeString(v)
		id, perr := strconv.ParseInt(string(raw), 10, 64)
		if err != nil || perr != nil || id < 1 {
			responses.Error(w, r, apierrors.InvalidRequest, "invalid cursor")
			return opts, false
		}
		opts.AfterID = id
	}
	if v := q.Get("status"); v != "" {
		ok := false
		for _, s := range statuses {
			ok = ok || s == v
		}
		if !ok {
			responses.Error(w, r, apierrors.InvalidRequest, "invalid status filter")
			return opts, false
		}
		opts.Status = v
	}
	return opts, true
}

// cursorString encodes a next-page cursor, or returns nil when there is none.
func cursorString(next int64) *string {
	if next == 0 {
		return nil
	}
	s := base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(next, 10)))
	return &s
}
