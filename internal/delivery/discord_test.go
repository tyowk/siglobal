package delivery

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tyowk/siglobal/internal/webhook"
)

const executorToken = "tokenAAAAAAAAAAAAAAAAAAAAAAAA"

func TestHTTPExecutorWaitsForWebhookMessageAndSuppressesMentions(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Query().Get("wait") != "true" {
			t.Errorf("request = %s %s", r.Method, r.URL.String())
		}
		if !strings.HasSuffix(r.URL.Path, "/3000/"+executorToken) {
			t.Errorf("unexpected webhook path %q", r.URL.Path)
		}
		var payload map[string]any
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Errorf("decode payload: %v", err)
		}
		mentions, ok := payload["allowed_mentions"].(map[string]any)
		if !ok {
			t.Fatalf("allowed_mentions missing: %#v", payload)
		}
		parse, ok := mentions["parse"].([]any)
		if !ok || len(parse) != 0 {
			t.Fatalf("mentions were not suppressed: %#v", mentions)
		}
		if payload["flags"] != float64(1<<15) {
			t.Errorf("Components V2 flag = %#v", payload["flags"])
		}
		components, ok := payload["components"].([]any)
		if !ok || len(components) == 0 {
			t.Errorf("Components V2 components missing: %#v", payload["components"])
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"987654321"}`))
	}))
	defer server.Close()

	executor := NewHTTPExecutor(server.URL, time.Second)
	got, err := executor.Execute(context.Background(), &webhook.Selected{
		WebhookID: "3000", Token: webhook.SecretString(executorToken),
	}, Payload{
		Flags: 1 << 15,
		Components: []any{map[string]any{
			"type": 17,
			"components": []any{map[string]any{
				"type": 10, "content": "@everyone",
			}},
		}},
		AllowedMentions: map[string][]any{"parse": {}},
	})
	if err != nil || got.StatusCode != http.StatusOK || got.MessageID != "987654321" {
		t.Fatalf("Execute = %+v, %v", got, err)
	}
}

func TestHTTPExecutorModifiesMappedWebhookMessage(t *testing.T) {
	requests := 0
	messageURL := "https://discord.com/channels/200/2000/987654321"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.Method != http.MethodPatch || r.URL.Path != "/webhooks/3000/"+executorToken+"/messages/987654321" {
			t.Errorf("request = %s %s", r.Method, r.URL.String())
		}
		if r.URL.Query().Get("wait") != "" {
			t.Errorf("modify request unexpectedly set wait=true")
		}
		var payload map[string]any
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Errorf("decode edit payload: %v", err)
		}
		if payload["flags"] != float64(1<<15) || payload["content"] != nil || payload["embeds"] != nil {
			t.Errorf("edit payload is not Components V2: %#v", payload)
		}
		components, ok := payload["components"].([]any)
		if !ok || len(components) != 1 {
			t.Fatalf("edit components = %#v", payload["components"])
		}
		row, ok := components[0].(map[string]any)
		if !ok {
			t.Fatalf("permalink row = %#v", components[0])
		}
		buttons, ok := row["components"].([]any)
		if !ok || len(buttons) != 1 {
			t.Fatalf("permalink buttons = %#v", row["components"])
		}
		button, ok := buttons[0].(map[string]any)
		if !ok || button["label"] != "Server" || button["url"] != messageURL {
			t.Errorf("permalink button = %#v", buttons[0])
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	got, err := NewHTTPExecutor(server.URL, time.Second).Modify(context.Background(), &webhook.Selected{
		WebhookID: "3000", Token: webhook.SecretString(executorToken),
	}, "EDIT", "987654321", Payload{
		Flags: 1 << 15,
		Components: []any{map[string]any{
			"type": 1,
			"components": []any{map[string]any{
				"type": 2, "style": 5, "label": "Server", "url": messageURL,
			}},
		}},
		AllowedMentions: map[string][]any{"parse": {}},
	})
	if err != nil || got.StatusCode != http.StatusNoContent || requests != 1 {
		t.Fatalf("Modify = %+v, %v; requests=%d", got, err, requests)
	}
}

func TestHTTPExecutorPreservesLongRetryAfter(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "99999")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()

	got, err := NewHTTPExecutor(server.URL, time.Second).Execute(context.Background(), &webhook.Selected{
		WebhookID: "3000", Token: webhook.SecretString(executorToken),
	}, Payload{Content: "hello"})
	if err != nil || got.StatusCode != http.StatusTooManyRequests || got.RetryAfter != 99999*time.Second {
		t.Fatalf("Execute = %+v, %v", got, err)
	}
}

func TestHTTPExecutorDoesNotFollowRedirectsOrLeakTokenInErrors(t *testing.T) {
	var redirectHit atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { redirectHit.Store(true) }))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer redirect.Close()

	executor := NewHTTPExecutor(redirect.URL, time.Second)
	got, err := executor.Execute(context.Background(), &webhook.Selected{
		WebhookID: "3000", Token: webhook.SecretString(executorToken),
	}, Payload{Content: "hello"})
	if err != nil || got.StatusCode != http.StatusFound || redirectHit.Load() {
		t.Fatalf("redirect followed: %+v, %v, hit=%v", got, err, redirectHit.Load())
	}

	_, err = NewHTTPExecutor("http://127.0.0.1:1", time.Second).Execute(context.Background(), &webhook.Selected{
		WebhookID: "3000", Token: webhook.SecretString(executorToken),
	}, Payload{Content: "hello"})
	if err == nil || strings.Contains(err.Error(), executorToken) || strings.Contains(err.Error(), "/webhooks/") {
		t.Fatalf("request error leaks webhook credentials: %v", err)
	}
}
