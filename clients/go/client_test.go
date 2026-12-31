package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestRESTClientUnwrapsEnvelopeAndEncodesQueries(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/prefix/v1/guilds" {
			t.Errorf("path = %q", r.URL.Path)
		}
		if r.URL.Query().Get("limit") != "7" || r.URL.Query().Get("cursor") != "abc_DEF" ||
			r.URL.Query().Get("order") != "desc" || r.URL.Query().Get("status") != "ACTIVE" {
			t.Errorf("query = %v", r.URL.Query())
		}
		if got := r.Header.Get("Authorization"); got != "Bearer test-token" {
			t.Errorf("Authorization = %q", got)
		}
		if got := r.Header.Get("Accept"); got != "application/json" {
			t.Errorf("Accept = %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"success":true,"data":{"items":[{"guild_id":"100","name":"guild","status":"ACTIVE","created_at":1,"updated_at":2}],"next_cursor":"next"},"request_id":"req-1"}`)
	}))
	defer server.Close()

	c, err := New(server.URL+"/prefix", "test-token")
	if err != nil {
		t.Fatal(err)
	}
	page, err := c.ListGuilds(context.Background(), PageOptions{
		Limit: 7, Cursor: "abc_DEF", Order: "desc", Status: "ACTIVE",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].GuildID != "100" || page.NextCursor == nil || *page.NextCursor != "next" {
		t.Fatalf("page = %+v", page)
	}
}

func TestRESTClientReturnsStructuredAPIError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprint(w, `{"success":false,"error":{"code":"FORBIDDEN","message":"permission required"},"request_id":"req-denied"}`)
	}))
	defer server.Close()

	c, err := New(server.URL, "test-token")
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.GetGateway(context.Background(), "gw")
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error = %T %v, want *APIError", err, err)
	}
	if apiErr.StatusCode != http.StatusForbidden || apiErr.Code != "FORBIDDEN" || apiErr.RequestID != "req-denied" {
		t.Fatalf("API error = %+v", apiErr)
	}
}

func TestRegisterGuildChannelUsesOneAtomicRequest(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != http.MethodPut || r.URL.Path != "/v1/guilds/100/channels/200" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		var body struct {
			GuildName   string   `json:"guild_name"`
			ChannelName string   `json:"channel_name"`
			GatewayIDs  []string `json:"gateway_ids"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if body.GuildName != "Guild" || body.ChannelName != "general" ||
			fmt.Sprint(body.GatewayIDs) != "[gw-1 gw-2]" {
			t.Errorf("request body = %+v", body)
		}
		_, _ = fmt.Fprint(w, `{"success":true,"data":{"guild_id":"100","channel_id":"200","name":"general","status":"ACTIVE"},"request_id":"registered"}`)
	}))
	defer server.Close()

	c, err := New(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	channel, err := c.RegisterGuildChannel(context.Background(), RegisterGuildChannelRequest{
		GuildID: "100", GuildName: "Guild",
		ChannelID: "200", ChannelName: "general",
		GatewayIDs: []string{"gw-1", "gw-2", "gw-1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if channel.ChannelID != "200" {
		t.Fatalf("channel = %+v", channel)
	}
	if calls != 1 {
		t.Fatalf("request count = %d, want 1", calls)
	}
}

func TestNewRejectsInvalidBaseURLAndDoRejectsExternalPath(t *testing.T) {
	for _, base := range []string{"", "/relative", "ftp://example.com", "https://example.com/?token=x", "https://user:pass@example.com"} {
		if _, err := New(base, "token"); err == nil {
			t.Errorf("New(%q) unexpectedly succeeded", base)
		}
	}
	c, err := New("https://example.com", "token")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Do(context.Background(), http.MethodGet, "//example.org/path", nil, nil); err == nil {
		t.Fatal("Do accepted an external path")
	}
}

func TestDialGatewayAndSendOperationAreDiscordLibraryAgnostic(t *testing.T) {
	received := make(chan GatewayPacket, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/prefix/v1/gateway" {
			t.Errorf("gateway path = %q", r.URL.Path)
		}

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
		received <- identify
		var identifyData map[string]any
		if err := json.Unmarshal(identify.Data, &identifyData); err != nil {
			t.Errorf("decode identify data: %v", err)
			return
		}
		ready, _ := json.Marshal(map[string]any{"op": "ready", "data": map[string]any{
			"session_id": "sess", "gateway_id": "gw", "process_id": identifyData["process_id"],
			"shard_count": 1, "shard_ids": []int{0}, "heartbeat_interval": 30000,
			"server_time": 1, "protocol_version": 1, "resumed": false,
		}})
		if err := conn.Write(ctx, websocket.MessageText, ready); err != nil {
			t.Errorf("write ready: %v", err)
			return
		}
		_, raw, err = conn.Read(ctx)
		if err != nil {
			t.Errorf("read wrapper packet: %v", err)
			return
		}
		var operation GatewayPacket
		if err := json.Unmarshal(raw, &operation); err != nil {
			t.Errorf("decode wrapper packet: %v", err)
			return
		}
		received <- operation
	}))
	defer server.Close()

	c, err := New(server.URL+"/prefix", "admin-token")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	gateway, err := c.DialGatewayCredential(ctx, "sg_gateway_test", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = gateway.Close() }()
	if gateway.Ready.SessionID != "sess" || gateway.GatewayHeartbeatPeriod() != 30*time.Second {
		t.Fatalf("ready = %+v; interval = %s", gateway.Ready, gateway.GatewayHeartbeatPeriod())
	}
	if err := gateway.SendMessageCreate(ctx, MessageCreateData{
		OwnershipGeneration: 4,
		Message: GatewayIncomingMessage{
			MessageID: "123", GuildID: "1", ChannelID: "2",
			Author:  GatewayMessageAuthor{ID: "3", Username: "bot"},
			Content: "hello", Timestamp: 1,
		},
	}, "event-1"); err != nil {
		t.Fatal(err)
	}

	identify := <-received
	var identifyData map[string]any
	if err := json.Unmarshal(identify.Data, &identifyData); err != nil {
		t.Fatal(err)
	}
	if identify.Op != "identify" || identifyData["credential"] != "sg_gateway_test" ||
		identifyData["process_id"] == "" {
		t.Fatalf("identify packet = %+v data=%v", identify, identifyData)
	}
	operation := <-received
	if operation.Op != "message_create" || operation.ID != "event-1" {
		t.Fatalf("operation packet = %+v", operation)
	}
}

func TestGatewayRunWithContextStopsHandlerAndReaderOnCancellation(t *testing.T) {
	dispatchSent := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept websocket: %v", err)
			return
		}
		defer func() { _ = conn.CloseNow() }()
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
		ready, _ := json.Marshal(map[string]any{"op": "ready", "data": map[string]any{
			"session_id": "sess", "gateway_id": "gw", "process_id": data["process_id"],
			"shard_count": 1, "shard_ids": []int{0}, "heartbeat_interval": 30000,
			"server_time": 1, "protocol_version": 1, "resumed": false,
		}})
		if err := conn.Write(ctx, websocket.MessageText, ready); err != nil {
			t.Errorf("write ready: %v", err)
			return
		}
		if err := conn.Write(ctx, websocket.MessageText, []byte(`{"op":"dispatch","sequence":1,"data":{}}`)); err != nil {
			t.Errorf("write dispatch: %v", err)
			return
		}
		close(dispatchSent)
		_, _, _ = conn.Read(ctx)
	}))
	defer server.Close()

	client, err := New(server.URL, "admin-token")
	if err != nil {
		t.Fatal(err)
	}
	connection, err := client.DialGatewayCredential(context.Background(), "sg_gateway_test", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close() }()

	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	handlerStarted := make(chan struct{})
	runDone := make(chan error, 1)
	go func() {
		runDone <- connection.RunWithContext(runCtx, func(ctx context.Context, _ GatewayPacket) error {
			close(handlerStarted)
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	select {
	case <-dispatchSent:
	case <-time.After(time.Second):
		t.Fatal("server did not send the dispatch")
	}
	select {
	case <-handlerStarted:
	case <-time.After(time.Second):
		t.Fatal("packet handler did not start")
	}
	cancel()
	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("RunWithContext returned %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("RunWithContext did not stop after handler cancellation")
	}
}

func TestDialGatewaySendsResumeAndTracksReadySequence(t *testing.T) {
	identifyData := make(chan map[string]any, 1)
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
		identifyData <- data
		if err := conn.Write(ctx, websocket.MessageText, []byte(`{"op":"ready","sequence":9,"data":{"session_id":"sess","gateway_id":"gw","process_id":"process-1","shard_count":1,"shard_ids":[0],"heartbeat_interval":30000,"server_time":1,"protocol_version":1,"resumed":true}}`)); err != nil {
			t.Errorf("write ready: %v", err)
		}
		_, _, _ = conn.Read(ctx)
	}))
	defer server.Close()

	client, err := New(server.URL, "admin-token")
	if err != nil {
		t.Fatal(err)
	}
	resume := &GatewayResume{SessionID: "previous-session", ProcessID: "process-1", Sequence: 8}
	connection, err := client.DialGatewayCredential(context.Background(), "sg_gateway_test", resume)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close() }()

	data := <-identifyData
	gotResume, ok := data["resume"].(map[string]any)
	if !ok || gotResume["session_id"] != resume.SessionID || gotResume["sequence"] != float64(resume.Sequence) {
		t.Fatalf("identify resume = %#v", data["resume"])
	}
	if connection.LastSequence() != 9 {
		t.Fatalf("LastSequence() = %d, want 9", connection.LastSequence())
	}
}
