package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/api/middleware"
	"github.com/tyowk/siglobal/internal/health"
)

type envelope struct {
	Success bool            `json:"success"`
	Data    json.RawMessage `json:"data"`
	Error   *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
	RequestID string `json:"request_id"`
}

func newTestRouter(t *testing.T) (http.Handler, *health.Registry, *bytes.Buffer) {
	t.Helper()
	var logs bytes.Buffer
	log := zerolog.New(&logs)
	hr := health.New(log)
	return NewRouter(Deps{Log: log, Health: hr}), hr, &logs
}

func do(t *testing.T, h http.Handler, method, path string, hdr map[string]string) (*httptest.ResponseRecorder, envelope) {
	t.Helper()
	req := httptest.NewRequest(method, path, nil)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var env envelope
	if method != http.MethodHead {
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
			t.Fatalf("response is not a JSON envelope: %v: %q", err, rec.Body.String())
		}
	}
	return rec, env
}

func TestLiveness(t *testing.T) {
	h, hr, _ := newTestRouter(t)
	hr.Register("broken", func(context.Context) error { return errors.New("down") })
	for _, path := range []string{"/health/live", "/v1/health/live"} {
		rec, env := do(t, h, http.MethodGet, path, nil)
		if rec.Code != 200 || !env.Success || env.RequestID == "" {
			t.Fatalf("%s: code=%d env=%+v", path, rec.Code, env)
		}
	}
}

func TestReadinessReflectsChecks(t *testing.T) {
	h, hr, logs := newTestRouter(t)

	rec, env := do(t, h, http.MethodGet, "/health/ready", nil)
	if rec.Code != 200 || !env.Success {
		t.Fatalf("empty registry should be ready: %d", rec.Code)
	}

	hr.Register("database", func(context.Context) error { return errors.New("secret-dsn-detail") })
	for _, path := range []string{"/health", "/health/ready", "/v1/health", "/v1/health/ready"} {
		rec, env := do(t, h, http.MethodGet, path, nil)
		if rec.Code != 503 || env.Success || env.Error == nil || env.Error.Code != "SERVICE_UNAVAILABLE" {
			t.Fatalf("%s: code=%d env=%+v", path, rec.Code, env)
		}
		if strings.Contains(rec.Body.String(), "secret-dsn-detail") || strings.Contains(rec.Body.String(), "database") {
			t.Fatalf("%s leaks check details: %s", path, rec.Body.String())
		}
	}
	if !strings.Contains(logs.String(), "secret-dsn-detail") {
		t.Fatal("failing check detail should be logged")
	}
}

func TestReadinessFailsWhileShuttingDown(t *testing.T) {
	h, hr, _ := newTestRouter(t)
	hr.SetShuttingDown()
	if rec, _ := do(t, h, http.MethodGet, "/health/ready", nil); rec.Code != 503 {
		t.Fatalf("ready during shutdown = %d, want 503", rec.Code)
	}
	if rec, _ := do(t, h, http.MethodGet, "/health/live", nil); rec.Code != 200 {
		t.Fatalf("live during shutdown = %d, want 200", rec.Code)
	}
}

func TestNotFoundAndMethodNotAllowedAreJSON(t *testing.T) {
	h, _, _ := newTestRouter(t)

	rec, env := do(t, h, http.MethodGet, "/nope", nil)
	if rec.Code != 404 || env.Error == nil || env.Error.Code != "RESOURCE_NOT_FOUND" {
		t.Fatalf("404: code=%d env=%+v", rec.Code, env)
	}

	rec, env = do(t, h, http.MethodPost, "/health", nil)
	if rec.Code != 405 || env.Error == nil || env.Error.Code != "METHOD_NOT_ALLOWED" {
		t.Fatalf("405: code=%d env=%+v", rec.Code, env)
	}
	if got := rec.Header().Get("Allow"); got != "GET, HEAD" {
		t.Fatalf("Allow = %q", got)
	}
}

func TestHeadRequestsWork(t *testing.T) {
	h, _, _ := newTestRouter(t)
	rec, _ := do(t, h, http.MethodHead, "/health/live", nil)
	if rec.Code != 200 {
		t.Fatalf("HEAD = %d", rec.Code)
	}
}

func TestRequestIDHandling(t *testing.T) {
	h, _, _ := newTestRouter(t)

	rec, env := do(t, h, http.MethodGet, "/health/live", map[string]string{"X-Request-ID": "client-id_1.2"})
	if env.RequestID != "client-id_1.2" || rec.Header().Get("X-Request-ID") != "client-id_1.2" {
		t.Fatalf("safe client ID should be kept: %+v", env)
	}

	for _, bad := range []string{"has space", "new\nline", strings.Repeat("a", 65), "<script>"} {
		rec, env := do(t, h, http.MethodGet, "/health/live", map[string]string{"X-Request-ID": bad})
		if env.RequestID == bad || env.RequestID == "" || rec.Header().Get("X-Request-ID") != env.RequestID {
			t.Fatalf("unsafe ID %q was not replaced: %+v", bad, env)
		}
	}

	_, a := do(t, h, http.MethodGet, "/health/live", nil)
	_, b := do(t, h, http.MethodGet, "/health/live", nil)
	if a.RequestID == b.RequestID {
		t.Fatal("generated request IDs are not unique")
	}
}

func TestSecurityHeaders(t *testing.T) {
	h, _, _ := newTestRouter(t)
	rec, _ := do(t, h, http.MethodGet, "/health/live", nil)
	if rec.Header().Get("X-Content-Type-Options") != "nosniff" || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("missing headers: %v", rec.Header())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("content type = %q", ct)
	}
}

func TestPanicIsRecoveredWithoutLeakingDetails(t *testing.T) {
	var logs bytes.Buffer
	log := zerolog.New(&logs)
	boom := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("super-secret-panic-value") })
	h := middleware.Chain(boom,
		middleware.RequestID(), middleware.AccessLog(log), middleware.Recover(log))

	rec, env := do(t, h, http.MethodGet, "/", nil)
	if rec.Code != 500 || env.Error == nil || env.Error.Code != "INTERNAL_ERROR" {
		t.Fatalf("code=%d env=%+v", rec.Code, env)
	}
	if strings.Contains(rec.Body.String(), "super-secret") {
		t.Fatalf("panic value leaked to client: %s", rec.Body.String())
	}
	if !strings.Contains(logs.String(), "super-secret-panic-value") || !strings.Contains(logs.String(), "stack") {
		t.Fatalf("panic details should be logged: %s", logs.String())
	}
	if !strings.Contains(logs.String(), `"status":500`) {
		t.Fatalf("access log should record 500: %s", logs.String())
	}
}

func TestPanicAfterResponseStartedDoesNotCorruptResponse(t *testing.T) {
	log := zerolog.Nop()
	partial := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, "partial")
		panic("late")
	})
	h := middleware.Chain(partial, middleware.AccessLog(log), middleware.Recover(log))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusAccepted || rec.Body.String() != "partial" {
		t.Fatalf("response was altered: %d %q", rec.Code, rec.Body.String())
	}
}

func TestAccessLogOmitsQueryString(t *testing.T) {
	h, _, logs := newTestRouter(t)
	do(t, h, http.MethodGet, "/health/live?token=SHOULD_NOT_APPEAR", nil)
	out := logs.String()
	if strings.Contains(out, "SHOULD_NOT_APPEAR") {
		t.Fatalf("query string logged: %s", out)
	}
	for _, want := range []string{`"component":"http"`, `"request_id"`, `"status":200`, `"duration"`, `"operation":"GET /health/live"`} {
		if !strings.Contains(out, want) {
			t.Errorf("access log missing %s: %s", want, out)
		}
	}
}

func TestBodyLimit(t *testing.T) {
	var gotErr error
	h := middleware.BodyLimit(8)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, gotErr = io.ReadAll(r.Body)
	}))
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(strings.Repeat("x", 100)))
	h.ServeHTTP(httptest.NewRecorder(), req)
	if !middleware.ErrBodyTooLarge(gotErr) {
		t.Fatalf("expected body-too-large error, got %v", gotErr)
	}
}
