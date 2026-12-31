package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
	"github.com/tyowk/siglobal/internal/gateway"
	"github.com/tyowk/siglobal/internal/health"
	"github.com/tyowk/siglobal/internal/registry"
	"github.com/tyowk/siglobal/internal/webhook"
	"github.com/tyowk/siglobal/internal/webhook/webhooktest"
)

const (
	apiTokA = "tokenAAAAAAAAAAAAAAAAAAAAAAAA"
	apiTokB = "tokenBBBBBBBBBBBBBBBBBBBBBBBB"
)

type whAPIEnv struct {
	*regEnv
	discord *webhooktest.Discord
	mgr     *webhook.Manager
}

func newWebhookAPIEnv(t *testing.T) *whAPIEnv {
	t.Helper()
	db, err := database.Open(context.Background(), database.Options{Path: filepath.Join(t.TempDir(), "t.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	mk, secret, _ := auth.NewMasterKey()
	var logs bytes.Buffer
	log := zerolog.New(&logs)
	svc := auth.NewService(db, mk, log)
	throttle := auth.NewThrottle(1000, time.Minute)
	hub := gateway.NewHub(db, svc, throttle, gateway.Config{}, log)
	reg := registry.NewService(db, log)
	disc := webhooktest.New(t)
	c, err := webhook.NewCipher(bytes.Repeat([]byte{9, 8, 7, 6}, 8))
	if err != nil {
		t.Fatal(err)
	}
	mgr := webhook.NewManager(db, c, webhook.NewDiscordClient(disc.URL(), 2*time.Second), hub.Ownership(), hub,
		webhook.Config{PoolSize: 3}, log)
	h := NewRouter(Deps{Log: log, Health: health.New(log), Auth: svc, Throttle: throttle, Gateway: hub, Registry: reg, Webhooks: mgr})
	return &whAPIEnv{regEnv: &regEnv{authEnv: &authEnv{h: h, svc: svc, master: secret, logs: &logs}, db: db}, discord: disc, mgr: mgr}
}

func TestWebhookEndpointsEndToEnd(t *testing.T) {
	e := newWebhookAPIEnv(t)
	m := e.master
	e.do(t, m, http.MethodPost, "/v1/guilds", `{"guild_id":"111","name":"Mine"}`)
	e.do(t, m, http.MethodPost, "/v1/channels", `{"channel_id":"1111","guild_id":"111","name":"c"}`)
	e.discord.Add("501", apiTokA, "1111", "111")

	// Register: verified with Discord, never echoes the token.
	body := `{"channel_id":"1111","webhook_id":"501","token":"` + apiTokA + `"}`
	st, env := e.do(t, m, http.MethodPost, "/v1/webhooks/register", body)
	if st != 201 || strings.Contains(string(env.Data), apiTokA) || !strings.Contains(string(env.Data), `"status":"ACTIVE"`) {
		t.Fatalf("register: %d %s", st, env.Data)
	}
	for _, path := range []string{"/v1/webhooks", "/v1/webhooks/501", "/v1/webhooks?channel_id=1111&status=ACTIVE"} {
		st, env := e.do(t, m, http.MethodGet, path, "")
		if st != 200 || strings.Contains(string(env.Data), apiTokA) || strings.Contains(string(env.Data), "token") || !strings.Contains(string(env.Data), `"501"`) {
			t.Fatalf("GET %s: %d %s", path, st, env.Data)
		}
	}
	if strings.Contains(e.logs.String(), apiTokA) {
		t.Fatal("token reached the logs")
	}

	// Validation.
	for name, c := range map[string]struct {
		body string
		want int
	}{
		"unknown channel": {`{"channel_id":"9999","webhook_id":"501","token":"` + apiTokA + `"}`, 403},
		"bad token":       {`{"channel_id":"1111","webhook_id":"501","token":"x"}`, 400},
		"unknown field":   {`{"channel_id":"1111","webhook_id":"501","token":"` + apiTokA + `","x":1}`, 400},
		"wrong channel":   {`{"channel_id":"1111","webhook_id":"502","token":"` + apiTokB + `"}`, 400},
	} {
		if st, _ := e.do(t, m, http.MethodPost, "/v1/webhooks/register", c.body); st != c.want {
			t.Errorf("%s: %d, want %d", name, st, c.want)
		}
	}
	e.discord.Add("503", apiTokB, "1111", "111")
	e.discord.SetDown(true)
	if st, env := e.do(t, m, http.MethodPost, "/v1/webhooks/register", `{"channel_id":"1111","webhook_id":"503","token":"`+apiTokB+`"}`); st != 503 || code(env) != "WEBHOOK_UNAVAILABLE" {
		t.Fatalf("discord down: %d %s", st, code(env))
	}
	e.discord.SetDown(false)

	// Manual repair probes now and flags a deleted webhook.
	e.discord.Delete("501")
	st, env = e.do(t, m, http.MethodPost, "/v1/webhooks/501/repair", "")
	if st != 200 || !strings.Contains(string(env.Data), `"DELETED"`) {
		t.Fatalf("repair: %d %s", st, env.Data)
	}
	// Admin delete removes the record only.
	if st, _ := e.do(t, m, http.MethodDelete, "/v1/webhooks/501", ""); st != 200 {
		t.Fatalf("delete: %d", st)
	}
	if st, _ := e.do(t, m, http.MethodGet, "/v1/webhooks/501", ""); st != 404 {
		t.Fatalf("get deleted: %d", st)
	}
	if st, _ := e.do(t, m, http.MethodGet, "/v1/webhooks/abc", ""); st != 400 {
		t.Fatalf("bad id: %d", st)
	}
	if st, _ := e.do(t, m, http.MethodPut, "/v1/webhooks/501", "{}"); st != 405 {
		t.Fatalf("method: %d", st)
	}
	var d struct{ Items []json.RawMessage }
	_, env = e.do(t, m, http.MethodGet, "/v1/webhooks", "")
	_ = json.Unmarshal(env.Data, &d)
	if len(d.Items) != 0 {
		t.Fatalf("%d webhooks left", len(d.Items))
	}
}

func TestWebhookEndpointsRespectGuildScope(t *testing.T) {
	e := newWebhookAPIEnv(t)
	m := e.master
	for _, g := range []string{"111", "222"} {
		e.do(t, m, http.MethodPost, "/v1/guilds", `{"guild_id":"`+g+`","name":"g"}`)
		e.do(t, m, http.MethodPost, "/v1/channels", `{"channel_id":"`+g+`1","guild_id":"`+g+`","name":"c"}`)
	}
	e.discord.Add("601", apiTokA, "1111", "111")
	e.discord.Add("602", apiTokB, "2221", "222")
	e.do(t, m, http.MethodPost, "/v1/webhooks/register", `{"channel_id":"1111","webhook_id":"601","token":"`+apiTokA+`"}`)
	e.do(t, m, http.MethodPost, "/v1/webhooks/register", `{"channel_id":"2221","webhook_id":"602","token":"`+apiTokB+`"}`)

	key := e.scopedKey(t, `{"permission":"webhook.read","guild_scope":"111"},{"permission":"webhook.manage","guild_scope":"111"}`)
	if st, env := e.do(t, key, http.MethodGet, "/v1/webhooks", ""); st != 200 || strings.Contains(string(env.Data), `"602"`) || !strings.Contains(string(env.Data), `"601"`) {
		t.Fatalf("list: %d %s", st, env.Data)
	}
	if st, _ := e.do(t, key, http.MethodGet, "/v1/webhooks/601", ""); st != 200 {
		t.Fatalf("own webhook: %d", st)
	}
	for _, c := range []struct{ method, path string }{
		{http.MethodGet, "/v1/webhooks/602"}, {http.MethodDelete, "/v1/webhooks/602"}, {http.MethodPost, "/v1/webhooks/602/repair"},
	} {
		if st, env := e.do(t, key, c.method, c.path, ""); st != 404 || code(env) != "RESOURCE_NOT_FOUND" {
			t.Errorf("%s %s: %d", c.method, c.path, st)
		}
	}
	// Registering into another guild's channel, or an unknown channel, looks the same: 403.
	e.discord.Add("603", apiTokA, "2221", "222")
	for _, ch := range []string{"2221", "9999"} {
		if st, _ := e.do(t, key, http.MethodPost, "/v1/webhooks/register", `{"channel_id":"`+ch+`","webhook_id":"603","token":"`+apiTokA+`"}`); st != 403 {
			t.Errorf("register for channel %s: %d", ch, st)
		}
	}
	// No webhook permission at all: stopped at the route.
	if st, _ := e.do(t, e.scopedKey(t, `{"permission":"guild.read"}`), http.MethodGet, "/v1/webhooks", ""); st != 403 {
		t.Fatalf("unrelated key: %d", st)
	}
}
