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
	"github.com/tyowk/siglobal/internal/delivery"
	"github.com/tyowk/siglobal/internal/health"
	"github.com/tyowk/siglobal/internal/webhook"
)

func TestUnknownDeliveryOperationsRequireSystemPermissions(t *testing.T) {
	ctx := context.Background()
	db, err := database.Open(ctx, database.Options{Path: filepath.Join(t.TempDir(), "test.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	log := zerolog.Nop()
	masterKey, masterSecret, err := auth.NewMasterKey()
	if err != nil {
		t.Fatal(err)
	}
	authSvc := auth.NewService(db, masterKey, log)
	master, err := authSvc.AuthenticateBearer(ctx, masterSecret)
	if err != nil {
		t.Fatal(err)
	}
	_, token, err := authSvc.CreateAPIKey(ctx, master, auth.CreateAPIKeyInput{
		Name: "limited", Grants: []auth.Grant{{Permission: auth.MetricsRead}},
	}, "test")
	if err != nil {
		t.Fatal(err)
	}
	cipher, err := webhook.NewCipher([]byte("0123456789abcdef0123456789ABCDEF"))
	if err != nil {
		t.Fatal(err)
	}
	manager := webhook.NewManager(db, cipher, webhook.NewDiscordClient("https://discord.com/api/v10", time.Second),
		nil, nil, webhook.Config{}, log)
	engine := delivery.New(db, manager, "https://discord.com/api/v10", delivery.Config{}, log)
	router := NewRouter(Deps{
		Log: log, Health: health.New(log), Auth: authSvc,
		Throttle: auth.NewThrottle(10, time.Minute), Deliveries: engine,
	})

	for _, tc := range []struct {
		method, path, body string
	}{
		{http.MethodGet, "/v1/deliveries/unknown", ""},
		{http.MethodPost, "/v1/deliveries/1/reconcile", `{"outcome":"RETRY"}`},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Errorf("%s %s without system permission = %d, want 403", tc.method, tc.path, rec.Code)
		}
	}

	req := httptest.NewRequest(http.MethodGet, "/v1/deliveries/unknown", nil)
	req.Header.Set("Authorization", "Bearer "+masterSecret)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("master list unknown deliveries = %d, body=%s", rec.Code, rec.Body.String())
	}
}
