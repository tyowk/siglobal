package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

type testWebhookHandler struct{}

func (testWebhookHandler) CreateWebhook(context.Context, string, int) (WebhookCredentials, error) {
	return WebhookCredentials{}, errors.New("unexpected webhook creation")
}

func (testWebhookHandler) DeleteWebhook(context.Context, string, string) error {
	return nil
}

type blockingWebhookHandler struct {
	created chan struct{}
	release chan struct{}
	mu      sync.Mutex
	deleted []string
}

func (h *blockingWebhookHandler) CreateWebhook(context.Context, string, int) (WebhookCredentials, error) {
	close(h.created)
	<-h.release
	return WebhookCredentials{ID: "webhook-1", Token: "secret"}, nil
}

func (h *blockingWebhookHandler) DeleteWebhook(_ context.Context, _, webhookID string) error {
	h.mu.Lock()
	h.deleted = append(h.deleted, webhookID)
	h.mu.Unlock()
	return nil
}

func TestSessionUsesPermanentAPIKeyForGatewayAndREST(t *testing.T) {
	identifyData := make(chan map[string]any, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx := r.Context()
		if err := conn.Write(ctx, websocket.MessageText, []byte(`{"op":"hello","data":{"heartbeat_interval":30000,"protocol_version":1}}`)); err != nil {
			t.Errorf("write hello: %v", err)
			return
		}
		_, raw, err := conn.Read(ctx)
		if err != nil {
			t.Errorf("read identify: %v", err)
			return
		}
		var packet GatewayPacket
		if err := json.Unmarshal(raw, &packet); err != nil {
			t.Errorf("decode identify: %v", err)
			return
		}
		var data map[string]any
		if err := json.Unmarshal(packet.Data, &data); err != nil {
			t.Errorf("decode identify data: %v", err)
			return
		}
		identifyData <- data
		ready, _ := json.Marshal(map[string]any{"op": "ready", "sequence": 1, "data": map[string]any{
			"session_id": "session-1", "gateway_id": "gateway-1", "process_id": data["process_id"],
			"shard_count": 2, "shard_ids": []int{1}, "heartbeat_interval": 30000,
			"server_time": 1, "protocol_version": 1, "resumed": false,
		}})
		for _, packet := range [][]byte{
			ready,
			[]byte(`{"op":"config_sync","sequence":2,"data":{"guilds":[],"settings":{"heartbeat_interval":30000,"webhook_pool_size":1}}}`),
		} {
			if err := conn.Write(ctx, websocket.MessageText, packet); err != nil {
				t.Errorf("write session packet: %v", err)
				return
			}
		}
		_, _, _ = conn.Read(ctx)
	}))
	defer server.Close()

	session, err := NewSession(SessionConfig{
		BaseURL:    server.URL,
		Credential: "gateway-connect-key",
		RESTToken:  "rest-admin-key",
		ShardCount: 2,
		ShardIDs:   []int{1},
		Webhooks:   testWebhookHandler{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if session.Client.token != "rest-admin-key" {
		t.Fatal("REST token was not retained by the REST client")
	}
	if err := session.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case data := <-identifyData:
		if data["credential"] != "gateway-connect-key" {
			t.Fatalf("gateway identify credential = %v", data["credential"])
		}
		if data["shard_count"] != float64(2) || len(data["shard_ids"].([]any)) != 1 {
			t.Fatalf("gateway shard assignment = %#v", data)
		}
	case <-time.After(time.Second):
		t.Fatal("server did not receive gateway identify")
	}
	if err := session.Close(); err != nil {
		t.Fatalf("close session: %v", err)
	}
}

func TestSessionCloseCancelsGatewayHandshake(t *testing.T) {
	accepted := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}

		close(accepted)
		_, _, _ = conn.Read(r.Context())
		_ = conn.CloseNow()
	}))
	defer server.Close()

	session, err := NewSession(SessionConfig{
		BaseURL:    server.URL,
		Credential: "sg_gateway_test",
		Webhooks:   testWebhookHandler{},
	})
	if err != nil {
		t.Fatal(err)
	}

	connectResult := make(chan error, 1)
	go func() {
		connectResult <- session.Connect(context.Background())
	}()
	select {
	case <-accepted:
	case <-time.After(time.Second):
		t.Fatal("gateway websocket was not accepted")
	}
	if err := session.Connect(context.Background()); err == nil {
		t.Fatal("concurrent Connect unexpectedly succeeded")
	}

	closed := make(chan error, 1)
	go func() { closed <- session.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close returned an error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close did not cancel the identify handshake")
	}
	select {
	case err := <-connectResult:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Connect error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Connect did not return after Close")
	}
}

func TestWebhookCreatedAfterOwnershipChangeIsDeleted(t *testing.T) {
	handler := &blockingWebhookHandler{
		created: make(chan struct{}),
		release: make(chan struct{}),
	}
	session := &Session{
		cfg:      SessionConfig{Webhooks: handler},
		channels: map[string]channelState{"channel-1": {guildID: "guild-1", generation: 1, owned: true}},
	}
	result := make(chan error, 1)
	go func() {
		result <- session.provision(context.Background(), GatewayWebhookRequest{
			RequestID: "request-1", GuildID: "guild-1", ChannelID: "channel-1",
			OwnershipGeneration: 1, Count: 1,
		})
	}()

	<-handler.created
	session.mu.Lock()
	session.channels["channel-1"] = channelState{guildID: "guild-1", generation: 2, owned: true}
	session.mu.Unlock()
	close(handler.release)

	if err := <-result; err == nil {
		t.Fatal("provision unexpectedly succeeded after ownership changed")
	}
	handler.mu.Lock()
	defer handler.mu.Unlock()
	if len(handler.deleted) != 1 || handler.deleted[0] != "webhook-1" {
		t.Fatalf("created webhook cleanup = %v, want [webhook-1]", handler.deleted)
	}
}

func TestSessionCloseSettlesPendingRequest(t *testing.T) {
	requestReceived := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept websocket: %v", err)
			return
		}
		defer func() { _ = conn.CloseNow() }()
		ctx := r.Context()
		if err := conn.Write(ctx, websocket.MessageText, []byte(
			`{"op":"hello","data":{"heartbeat_interval":30000,"protocol_version":1}}`,
		)); err != nil {
			t.Errorf("write hello: %v", err)
			return
		}
		_, raw, err := conn.Read(ctx)
		if err != nil {
			t.Errorf("read identify: %v", err)
			return
		}
		var identify GatewayPacket
		if err := json.Unmarshal(raw, &identify); err != nil {
			t.Errorf("decode identify: %v", err)
			return
		}
		var data map[string]any
		if err := json.Unmarshal(identify.Data, &data); err != nil {
			t.Errorf("decode identify data: %v", err)
			return
		}
		ready, _ := json.Marshal(map[string]any{"op": "ready", "sequence": 1, "data": map[string]any{
			"session_id": "session-1", "gateway_id": "gateway-1", "process_id": data["process_id"],
			"shard_count": 1, "shard_ids": []int{0}, "heartbeat_interval": 30000,
			"server_time": 1, "protocol_version": 1, "resumed": false,
		}})
		for _, packet := range [][]byte{
			ready,
			[]byte(`{"op":"config_sync","sequence":2,"data":{"guilds":[],"settings":{"heartbeat_interval":30000,"webhook_pool_size":1}}}`),
		} {
			if err := conn.Write(ctx, websocket.MessageText, packet); err != nil {
				t.Errorf("write session packet: %v", err)
				return
			}
		}
		if _, _, err := conn.Read(ctx); err != nil {
			t.Errorf("read pending request: %v", err)
			return
		}
		close(requestReceived)
		_, _, _ = conn.Read(ctx)
	}))
	defer server.Close()

	session, err := NewSession(SessionConfig{
		BaseURL:    server.URL,
		Credential: "sg_gateway_test",
		Webhooks:   testWebhookHandler{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := session.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	requestResult := make(chan error, 1)
	go func() {
		_, err := session.request(context.Background(), "guild_update", "pending-1", struct{}{}, "config_sync")
		requestResult <- err
	}()
	select {
	case <-requestReceived:
	case <-time.After(time.Second):
		t.Fatal("server did not receive pending request")
	}
	if err := session.Close(); err != nil {
		t.Fatalf("close session: %v", err)
	}
	select {
	case err := <-requestResult:
		if err == nil {
			t.Fatal("pending request succeeded without a response")
		}
	case <-time.After(time.Second):
		t.Fatal("pending request did not settle after close")
	}
}

func TestSessionReconnectResumesLastObservedSequence(t *testing.T) {
	firstIdentify := make(chan map[string]any, 1)
	secondIdentify := make(chan map[string]any, 1)
	disconnectFirst := make(chan struct{})
	var connections atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close(websocket.StatusNormalClosure, "done") }()
		ctx := r.Context()
		if err := conn.Write(ctx, websocket.MessageText, []byte(`{"op":"hello","data":{"heartbeat_interval":30000,"protocol_version":1}}`)); err != nil {
			t.Errorf("write hello: %v", err)
			return
		}
		_, raw, err := conn.Read(ctx)
		if err != nil {
			t.Errorf("read identify: %v", err)
			return
		}
		var identify GatewayPacket
		if err := json.Unmarshal(raw, &identify); err != nil {
			t.Errorf("decode identify: %v", err)
			return
		}
		var data map[string]any
		if err := json.Unmarshal(identify.Data, &data); err != nil {
			t.Errorf("decode identify data: %v", err)
			return
		}
		current := int(connections.Add(1))
		if current == 1 {
			firstIdentify <- data
		} else {
			secondIdentify <- data
		}
		resumed := current > 1
		readySequence, configSequence := 1, 2
		if resumed {
			readySequence, configSequence = 3, 4
		}
		ready, _ := json.Marshal(map[string]any{
			"op": "ready", "sequence": readySequence,
			"data": map[string]any{
				"session_id": "session-1", "gateway_id": "gateway-1", "process_id": data["process_id"],
				"shard_count": 1, "shard_ids": []int{0}, "heartbeat_interval": 30_000,
				"server_time": 1, "protocol_version": 1, "resumed": resumed,
			},
		})
		configSync, _ := json.Marshal(map[string]any{
			"op": "config_sync", "sequence": configSequence,
			"data": map[string]any{
				"guilds": []any{},
				"settings": map[string]any{
					"heartbeat_interval": 30_000,
					"webhook_pool_size":  1,
				},
			},
		})
		if err := conn.Write(ctx, websocket.MessageText, ready); err != nil {
			t.Errorf("write ready: %v", err)
			return
		}
		if err := conn.Write(ctx, websocket.MessageText, configSync); err != nil {
			t.Errorf("write config_sync: %v", err)
			return
		}
		if current == 1 {
			<-disconnectFirst
			_ = conn.CloseNow()
			return
		}
		_, _, _ = conn.Read(ctx)
	}))
	defer server.Close()

	session, err := NewSession(SessionConfig{
		BaseURL:           server.URL,
		Credential:        "sg_gateway_test",
		Webhooks:          testWebhookHandler{},
		ReconnectMinDelay: 5 * time.Millisecond,
		ReconnectMaxDelay: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	runResult := make(chan error, 1)
	go func() { runResult <- session.Run(runCtx) }()
	first := <-firstIdentify
	close(disconnectFirst)
	second := <-secondIdentify
	resume, ok := second["resume"].(map[string]any)
	if !ok || resume["session_id"] != "session-1" || resume["process_id"] != first["process_id"] || resume["sequence"] != float64(2) {
		t.Fatalf("reconnect identify resume = %#v", second["resume"])
	}
	cancel()
	select {
	case err := <-runResult:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run returned %v after cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("session Run did not stop after cancellation")
	}
}
