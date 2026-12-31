package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
	"github.com/tyowk/siglobal/internal/health"
	"github.com/tyowk/siglobal/internal/metrics"
)

func TestMetricsEndpointIsProtectedAndPrometheusCompatible(t *testing.T) {
	ctx := context.Background()
	db, err := database.Open(ctx, database.Options{Path: filepath.Join(t.TempDir(), "test.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	masterKey, masterSecret, err := auth.NewMasterKey()
	if err != nil {
		t.Fatal(err)
	}
	log := zerolog.Nop()
	router := NewRouter(Deps{
		Log: log, Health: health.New(log), Auth: auth.NewService(db, masterKey, log),
		Throttle: auth.NewThrottle(10, time.Minute), Metrics: metrics.New(db),
	})
	unauthenticated := httptest.NewRecorder()
	router.ServeHTTP(unauthenticated, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if unauthenticated.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated metrics status = %d", unauthenticated.Code)
	}

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Authorization", "Bearer "+masterSecret)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/plain") {
		t.Fatalf("metrics response = %d %q", rec.Code, rec.Header().Get("Content-Type"))
	}
	for _, metric := range []string{
		"siglobal_api_requests_total", "siglobal_pending_deliveries", "siglobal_active_webhooks",
	} {
		if !strings.Contains(rec.Body.String(), metric) {
			t.Errorf("missing metric %s", metric)
		}
	}
}
