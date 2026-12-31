package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
	"github.com/tyowk/siglobal/internal/gateway"
	"github.com/tyowk/siglobal/internal/health"
)

// TestGatewayEndToEndThroughRouter drives the real router: REST creates a
// gateway, the WebSocket connects through the full middleware chain, REST
// shows it online, and revoking it over REST disconnects the live session.
func TestGatewayEndToEndThroughRouter(t *testing.T) {
	db, err := database.Open(context.Background(), database.Options{Path: filepath.Join(t.TempDir(), "t.db")})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	mk, master, _ := auth.NewMasterKey()
	log := zerolog.Nop()
	svc := auth.NewService(db, mk, log)
	throttle := auth.NewThrottle(10, time.Minute)
	hub := gateway.NewHub(db, svc, throttle, gateway.Config{}, log)
	if err := hub.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	router := NewRouter(Deps{Log: log, Health: health.New(log), Auth: svc, Throttle: throttle, Gateway: hub})
	srv := httptest.NewServer(router)
	t.Cleanup(func() {
		srv.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = hub.Shutdown(ctx)
		_ = db.Close()
	})

	rest := func(method, path, body string) (int, json.RawMessage) {
		t.Helper()
		req, _ := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+master)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var env envelope
		_ = json.NewDecoder(resp.Body).Decode(&env)
		return resp.StatusCode, env.Data
	}

	code, data := rest(http.MethodPost, "/v1/gateways", `{"name":"bot"}`)
	var created struct {
		GatewayID  string `json:"gateway_id"`
		Credential string `json:"credential"`
	}
	if err := json.Unmarshal(data, &created); err != nil || code != 201 {
		t.Fatalf("create gateway: %d %s", code, data)
	}
	if created.Credential == "" {
		t.Fatalf("gateway creation did not return credential: %s", data)
	}
	if !strings.HasPrefix(created.GatewayID, "gwid_") || !strings.HasPrefix(created.Credential, "sg_gateway_") {
		t.Fatalf("unexpected gateway identity format: %+v", created)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/gateway"
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("dial through router: %v", err)
	}
	defer conn.CloseNow()

	read := func() map[string]any {
		t.Helper()
		_, b, err := conn.Read(ctx)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		return m
	}
	if m := read(); m["op"] != "hello" {
		t.Fatalf("expected hello, got %v", m)
	}
	ident, _ := json.Marshal(map[string]any{"op": "identify", "id": "i1", "data": map[string]any{
		"credential": created.Credential, "process_id": "integration-process-1", "protocol_version": 1,
		"shard_count": 2, "shard_ids": []int{0}}})
	if err := conn.Write(ctx, websocket.MessageText, ident); err != nil {
		t.Fatal(err)
	}
	if m := read(); m["op"] != "ready" {
		t.Fatalf("expected ready, got %v", m)
	}
	read() // config_sync

	secondConn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("dial second process through router: %v", err)
	}
	defer secondConn.CloseNow()
	_, hello, err := secondConn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var helloPacket map[string]any
	if err := json.Unmarshal(hello, &helloPacket); err != nil || helloPacket["op"] != "hello" {
		t.Fatalf("second process hello = %s, err=%v", hello, err)
	}
	secondIdentify, _ := json.Marshal(map[string]any{"op": "identify", "id": "i2", "data": map[string]any{
		"credential": created.Credential, "process_id": "integration-process-2", "protocol_version": 1,
		"shard_count": 2, "shard_ids": []int{1}}})
	if err := secondConn.Write(ctx, websocket.MessageText, secondIdentify); err != nil {
		t.Fatal(err)
	}
	_, secondReady, err := secondConn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var secondReadyPacket map[string]any
	if err := json.Unmarshal(secondReady, &secondReadyPacket); err != nil || secondReadyPacket["op"] != "ready" {
		t.Fatalf("second process ready = %s, err=%v", secondReady, err)
	}
	_, _, err = secondConn.Read(ctx) // config_sync
	if err != nil {
		t.Fatal(err)
	}

	// Gateway credential must not authenticate REST.
	badReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/gateways", nil)
	badReq.Header.Set("Authorization", "Bearer "+created.Credential)
	badResp, err := http.DefaultClient.Do(badReq)
	if err != nil {
		t.Fatal(err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != 401 {
		t.Fatalf("gateway credential on REST status = %d", badResp.StatusCode)
	}

	code, data = rest(http.MethodGet, "/v1/gateways/"+created.GatewayID, "")
	var gw struct {
		Online   bool `json:"online"`
		Sessions []struct {
			ProcessID string `json:"process_id"`
			ShardIDs  []int  `json:"shard_ids"`
		} `json:"sessions"`
		Session *struct {
			SessionID string `json:"session_id"`
		} `json:"session"`
	}
	if err := json.Unmarshal(data, &gw); err != nil || code != 200 || !gw.Online || gw.Session == nil ||
		gw.Session.SessionID == "" || len(gw.Sessions) != 2 || gw.Sessions[0].ProcessID == "" ||
		gw.Sessions[1].ProcessID == "" || gw.Sessions[0].ProcessID == gw.Sessions[1].ProcessID {
		t.Fatalf("gateway should be online: %d %s", code, data)
	}
	if strings.Contains(string(data), created.Credential) || strings.Contains(string(data), `"credential"`) {
		t.Fatal("gateway credential exposed")
	}

	// Wrong method on the WebSocket route is a JSON 405.
	if resp, err := http.Post(srv.URL+"/v1/gateway", "application/json", nil); err != nil || resp.StatusCode != 405 {
		t.Fatalf("POST /v1/gateway: %v %v", resp, err)
	}

	if code, _ := rest(http.MethodDelete, "/v1/gateways/"+created.GatewayID, ""); code != 200 {
		t.Fatalf("revoke: %d", code)
	}
	for _, processConn := range []*websocket.Conn{conn, secondConn} {
		var closeCode websocket.StatusCode = -1
		for {
			if _, _, err := processConn.Read(ctx); err != nil {
				closeCode = websocket.CloseStatus(err)
				break
			}
		}
		if int(closeCode) != gateway.CloseGatewayRevoked {
			t.Fatalf("revoked session close code = %d", closeCode)
		}
	}
	code, data = rest(http.MethodGet, "/v1/gateways/"+created.GatewayID, "")
	if err := json.Unmarshal(data, &gw); err != nil || gw.Online {
		t.Fatalf("revoked gateway still online: %d %s", code, data)
	}
}
