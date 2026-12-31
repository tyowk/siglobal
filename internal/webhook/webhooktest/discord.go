// Package webhooktest provides a fake Discord webhook API for tests.
package webhooktest

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

type hook struct {
	token, channelID, guildID string
	status                    int // 0 = healthy
	retryAfter                string
	typ                       int
}

// Discord is a fake of GET /webhooks/{id}/{token}.
type Discord struct {
	server *httptest.Server
	mu     sync.Mutex
	hooks  map[string]*hook
	down   bool
	calls  atomic.Int64
}

// New starts the fake. It stops when the test ends.
func New(t testing.TB) *Discord {
	d := &Discord{hooks: map[string]*hook{}}
	d.server = httptest.NewServer(http.HandlerFunc(d.serve))
	t.Cleanup(d.server.Close)
	return d
}

// URL is the base URL to give to webhook.NewDiscordClient.
func (d *Discord) URL() string { return d.server.URL }

// Calls returns how many requests the fake has received.
func (d *Discord) Calls() int { return int(d.calls.Load()) }

// Add makes a healthy incoming webhook exist on the fake.
func (d *Discord) Add(id, token, channelID, guildID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.hooks[id] = &hook{token: token, channelID: channelID, guildID: guildID, typ: 1}
}

// SetStatus forces an HTTP status for the webhook (0 restores health).
func (d *Discord) SetStatus(id string, status int, retryAfter string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if h, ok := d.hooks[id]; ok {
		h.status, h.retryAfter = status, retryAfter
	}
}

// Delete removes the webhook, so Discord answers 404.
func (d *Discord) Delete(id string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.hooks, id)
}

// SetDown makes every request answer 503.
func (d *Discord) SetDown(down bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.down = down
}

func (d *Discord) serve(w http.ResponseWriter, r *http.Request) {
	d.calls.Add(1)
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/webhooks/"), "/")
	if r.Method != http.MethodGet || !strings.HasPrefix(r.URL.Path, "/webhooks/") || len(parts) != 2 {
		http.NotFound(w, r)
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.down {
		http.Error(w, "down", http.StatusServiceUnavailable)
		return
	}
	h, ok := d.hooks[parts[0]]
	switch {
	case !ok:
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"message":"Unknown Webhook","code":10015}`))
	case h.token != parts[1]:
		w.WriteHeader(http.StatusUnauthorized)
	case h.status != 0:
		if h.retryAfter != "" {
			w.Header().Set("Retry-After", h.retryAfter)
		}
		w.WriteHeader(h.status)
	default:
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": parts[0], "type": h.typ, "channel_id": h.channelID, "guild_id": h.guildID, "name": "SiGlobal",
		})
	}
}
