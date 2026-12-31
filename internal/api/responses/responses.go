// Package responses writes the consistent JSON envelopes used by every API
// endpoint.
package responses

import (
	"encoding/json"
	"net/http"

	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/requestctx"
)

type successBody struct {
	Success   bool   `json:"success"`
	Data      any    `json:"data"`
	RequestID string `json:"request_id"`
}

type errorDetail struct {
	Code    apierrors.Code `json:"code"`
	Message string         `json:"message"`
}

type errorBody struct {
	Success   bool        `json:"success"`
	Error     errorDetail `json:"error"`
	RequestID string      `json:"request_id"`
}

// JSON writes a success envelope. A nil data value is sent as {}.
func JSON(w http.ResponseWriter, r *http.Request, status int, data any) {
	if data == nil {
		data = struct{}{}
	}
	write(w, status, successBody{Success: true, Data: data, RequestID: requestctx.RequestID(r.Context())})
}

// Error writes an error envelope. The HTTP status comes from the code. The
// message must be safe for clients: never pass stack traces, SQL errors or
// credentials.
func Error(w http.ResponseWriter, r *http.Request, code apierrors.Code, message string) {
	write(w, apierrors.HTTPStatus(code), errorBody{
		Success:   false,
		Error:     errorDetail{Code: code, Message: message},
		RequestID: requestctx.RequestID(r.Context()),
	})
}

func write(w http.ResponseWriter, status int, body any) {
	buf, err := json.Marshal(body)
	if err != nil {
		// Marshalling our own envelope types only fails if the caller passed an
		// unencodable data value. Fall back to a fixed, safe response.
		status = http.StatusInternalServerError
		buf = []byte(`{"success":false,"error":{"code":"INTERNAL_ERROR","message":"internal server error"},"request_id":""}`)
	}
	h := w.Header()
	h.Set("Content-Type", "application/json; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(append(buf, '\n'))
}
