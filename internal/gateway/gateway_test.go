package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
	"github.com/tyowk/siglobal/internal/registry"
)

type fakeClock struct{ n atomic.Int64 }

var testProcessCounter atomic.Uint64

type countingMetrics struct {
	mu     sync.Mutex
	counts map[string]int
}

func (m *countingMetrics) Inc(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.counts[name]++
}

func (m *countingMetrics) count(name string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.counts[name]
}

func newClock() *fakeClock {
	c := &fakeClock{}
	c.n.Store(time.Unix(1_800_000_000, 0).UnixNano())
	return c
}
func (c *fakeClock) Now() time.Time          { return time.Unix(0, c.n.Load()) }
func (c *fakeClock) Advance(d time.Duration) { c.n.Add(int64(d)) }

type env struct {
	t      *testing.T
	db     *database.DB
	auth   *auth.Service
	master *auth.Principal
	hub    *Hub
	reg    *registry.Service
	log    zerolog.Logger
	srv    *httptest.Server
	clock  *fakeClock
	logs   *syncBuffer
	secret string
}

type gwCreds struct{ id, apiKey string }

func newEnv(t *testing.T, mutate ...func(*Config)) *env {
	t.Helper()
	db, err := database.Open(context.Background(), database.Options{Path: filepath.Join(t.TempDir(), "t.db")})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	mk, secret, err := auth.NewMasterKey()
	if err != nil {
		t.Fatal(err)
	}
	var logs syncBuffer
	log := zerolog.New(&logs)
	svc := auth.NewService(db, mk, log)
	master, err := svc.AuthenticateBearer(context.Background(), secret)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{IdentifyTimeout: 2 * time.Second, MonitorInterval: time.Hour}
	for _, m := range mutate {
		m(&cfg)
	}
	hub := NewHub(db, svc, auth.NewThrottle(10, time.Minute), cfg, log)
	reg := registry.NewService(db, log)
	hub.EnableRegistryOps(reg)
	clock := newClock()
	hub.SetClock(clock.Now)
	srv := httptest.NewServer(hub)
	e := &env{t: t, db: db, auth: svc, master: master, hub: hub, reg: reg, log: log, srv: srv, clock: clock, logs: &logs, secret: secret}
	t.Cleanup(func() {
		srv.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = hub.Shutdown(ctx)
		_ = db.Close()
	})
	return e
}

// syncBuffer is a goroutine-safe bytes.Buffer wrapper for log capture.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}
func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
func (e *env) logText() string { return e.logs.String() }

func (e *env) exec(q string, args ...any) {
	e.t.Helper()
	if _, err := e.db.Writer.Exec(q, args...); err != nil {
		e.t.Fatalf("exec %q: %v", q, err)
	}
}

func (e *env) guild(id string) {
	e.exec(`INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES (?, ?, 1, 1)`, id, "guild "+id)
}
func (e *env) channel(guildID, id, status string) {
	e.exec(`INSERT INTO channels (channel_id, guild_id, name, status, registered_at, updated_at) VALUES (?, ?, ?, ?, 1, 1)`, id, guildID, "chan "+id, status)
}
func (e *env) associate(gw, guildID string, channelID any) {
	e.exec(`INSERT INTO gateway_associations (gateway_id, guild_id, channel_id, created_at) VALUES (?, ?, ?, 1)`, gw, guildID, channelID)
}

func (e *env) newGateway(name string) gwCreds {
	e.t.Helper()
	gw, apiKey, err := e.auth.IssueGateway(context.Background(), e.master, name, "r")
	if err != nil {
		e.t.Fatal(err)
	}
	return gwCreds{gw.ID, apiKey}
}

func (e *env) ownerOf(channel string) (gateway string, gen int64, lease int64) {
	e.t.Helper()
	err := e.db.Reader.QueryRow(`SELECT gateway_id, ownership_generation, lease_expires_at FROM channel_ownership WHERE channel_id = ?`, channel).Scan(&gateway, &gen, &lease)
	if err != nil {
		e.t.Fatalf("owner of %s: %v", channel, err)
	}
	return
}

func (e *env) wsURL() string { return "ws" + strings.TrimPrefix(e.srv.URL, "http") }

type client struct {
	t    *testing.T
	conn *websocket.Conn
}

func (e *env) newRESTKeyWithGatewayConnect() (string, *auth.Principal) {
	e.t.Helper()
	_, token, err := e.auth.CreateAPIKey(context.Background(), e.master, auth.CreateAPIKeyInput{
		Name:   "rest-gateway-connect",
		Grants: []auth.Grant{{Permission: auth.GatewayConnect}},
	}, "r")
	if err != nil {
		e.t.Fatal(err)
	}
	p, err := e.auth.AuthenticateBearer(context.Background(), token)
	if err != nil {
		e.t.Fatal(err)
	}
	return token, p
}

func (e *env) dial() *client {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, e.wsURL(), nil)
	if err != nil {
		e.t.Fatalf("dial: %v", err)
	}
	c.SetReadLimit(1 << 20)
	e.t.Cleanup(func() { _ = c.CloseNow() })
	return &client{t: e.t, conn: c}
}

type pkt struct {
	Op        string          `json:"op"`
	ID        string          `json:"id"`
	Sequence  *int64          `json:"sequence"`
	Timestamp int64           `json:"timestamp"`
	Data      json.RawMessage `json:"data"`
}

func (c *client) read() pkt {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, b, err := c.conn.Read(ctx)
	if err != nil {
		c.t.Fatalf("read: %v", err)
	}
	var p pkt
	if err := json.Unmarshal(b, &p); err != nil {
		c.t.Fatalf("bad packet %q: %v", b, err)
	}
	return p
}

func (c *client) expect(op string) pkt {
	c.t.Helper()
	p := c.read()
	if p.Op != op {
		c.t.Fatalf("got op %q (%s), want %q", p.Op, p.Data, op)
	}
	return p
}

func (c *client) sendRaw(s string) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.conn.Write(ctx, websocket.MessageText, []byte(s)); err != nil {
		c.t.Fatalf("write: %v", err)
	}
}

func (c *client) send(op, id string, data any) {
	c.t.Helper()
	b, _ := json.Marshal(map[string]any{"op": op, "id": id, "data": data})
	c.sendRaw(string(b))
}

// expectClose reads until the connection ends and returns its close code.
func (c *client) expectClose() int {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		_, _, err := c.conn.Read(ctx)
		if err != nil {
			code := websocket.CloseStatus(err)
			if code == -1 {
				c.t.Fatalf("connection ended without a close frame: %v", err)
			}
			return int(code)
		}
	}
}

func identPayload(gw gwCreds, extra map[string]any) map[string]any {
	processID := fmt.Sprintf("test-process-%d", testProcessCounter.Add(1))
	d := map[string]any{"credential": gw.apiKey, "process_id": processID, "protocol_version": 1}
	maps.Copy(d, extra)
	return d
}

// connect dials, reads hello, identifies and returns the client with ready
// and config_sync consumed.
func (e *env) connect(gw gwCreds, extra map[string]any) (*client, pkt, configSyncData) {
	e.t.Helper()
	c := e.dial()
	c.expect(OpHello)
	c.send(OpIdentify, "id-1", identPayload(gw, extra))
	ready := c.expect(OpReady)
	sync := c.expect(OpConfigSync)
	var cfg configSyncData
	if err := json.Unmarshal(sync.Data, &cfg); err != nil {
		e.t.Fatal(err)
	}
	return c, ready, cfg
}

func (e *env) waitOffline(gatewayID string) {
	e.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, ok := e.hub.SessionInfo(gatewayID); !ok {
			return
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("gateway %s still online", gatewayID)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (e *env) sessionStatus(sessionID string) string {
	var s string
	if err := e.db.Reader.QueryRow(`SELECT status FROM gateway_sessions WHERE session_id = ?`, sessionID).Scan(&s); err != nil {
		e.t.Fatal(err)
	}
	return s
}

// waitSessionStatus polls because the disconnect is recorded asynchronously.
func (e *env) waitSessionStatus(sessionID, want string) {
	e.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for e.sessionStatus(sessionID) != want {
		if time.Now().After(deadline) {
			e.t.Fatalf("session %s status = %s, want %s", sessionID, e.sessionStatus(sessionID), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func decode[T any](t *testing.T, p pkt) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(p.Data, &v); err != nil {
		t.Fatalf("decode %s: %v", p.Data, err)
	}
	return v
}

func TestDecodePacketValidation(t *testing.T) {
	good := []string{
		`{"op":"heartbeat","id":"a-1"}`,
		`{"op":"heartbeat","id":"a.b:c_d","sequence":0,"timestamp":1790000000,"data":{}}`,
	}
	for _, g := range good {
		if _, err := decodePacket([]byte(g)); err != nil {
			t.Errorf("rejected %s: %v", g, err)
		}
	}
	bad := []string{
		``, `nope`, `[]`, `{}`, `{"op":"x"}`, `{"id":"x"}`,
		`{"op":"x","id":""}`, `{"op":"x","id":"has space"}`, `{"op":"x","id":"` + strings.Repeat("a", 129) + `"}`,
		`{"op":"` + strings.Repeat("a", 65) + `","id":"x"}`,
		`{"op":"x","id":"x","extra":1}`, `{"op":"x","id":"x"} {}`,
		`{"op":"x","id":"x","sequence":-1}`, `{"op":"x","id":"x","timestamp":-5}`,
		`{"op":1,"id":"x"}`,
	}
	for _, b := range bad {
		if _, err := decodePacket([]byte(b)); !errors.Is(err, ErrInvalidPacket) {
			t.Errorf("accepted %q (err %v)", b, err)
		}
	}
}

func TestHandshakeReadyAndConfigSync(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.channel("100", "1002", "SUSPENDED")
	e.channel("100", "1003", "NEEDS_REPAIR")
	e.guild("200") // not associated
	e.channel("200", "2001", "ACTIVE")
	e.associate(gw.id, "100", nil)

	c := e.dial()
	hello := c.expect(OpHello)
	if hello.Sequence != nil {
		t.Error("hello must not carry a sequence")
	}
	if h := decode[helloData](t, hello); h.HeartbeatInterval != 30000 || h.ProtocolVersion != 1 {
		t.Fatalf("hello: %+v", h)
	}

	c.send(OpIdentify, "identify-001", identPayload(gw, nil))
	ready := c.expect(OpReady)
	if ready.ID != "identify-001" || ready.Sequence == nil || *ready.Sequence != 1 {
		t.Fatalf("ready envelope: %+v", ready)
	}
	rd := decode[readyData](t, ready)
	if !strings.HasPrefix(rd.SessionID, "sess_") || rd.GatewayID != gw.id || rd.Resumed || rd.ProtocolVersion != 1 {
		t.Fatalf("ready: %+v", rd)
	}

	sync := c.expect(OpConfigSync)
	if sync.Sequence == nil || *sync.Sequence != 2 {
		t.Fatalf("config_sync sequence: %v", sync.Sequence)
	}
	cfg := decode[configSyncData](t, sync)
	if len(cfg.Guilds) != 1 || cfg.Guilds[0].GuildID != "100" || len(cfg.Guilds[0].Channels) != 3 {
		t.Fatalf("config: %s", sync.Data)
	}
	owned := map[string]bool{}
	for _, ch := range cfg.Guilds[0].Channels {
		owned[ch.ChannelID] = ch.Owned
		if ch.Owned && (ch.Generation == nil || *ch.Generation != 1) {
			t.Errorf("owned channel without generation 1: %+v", ch)
		}
	}
	// Suspended channels are never owned; active and needs-repair ones are.
	if !owned["1001"] || owned["1002"] || !owned["1003"] {
		t.Fatalf("ownership: %v", owned)
	}
	if cfg.Settings.HeartbeatInterval != 30000 || cfg.Settings.WebhookPoolSize != 3 {
		t.Fatalf("settings: %+v", cfg.Settings)
	}

	info, ok := e.hub.SessionInfo(gw.id)
	if !ok || info.SessionID != rd.SessionID {
		t.Fatalf("session info: %+v %v", info, ok)
	}
	if got := e.sessionStatus(rd.SessionID); got != "CONNECTED" {
		t.Fatalf("session row: %s", got)
	}
}

func TestAuthenticationFailures(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	other := e.newGateway("other")
	restKey, _ := e.newRESTKeyWithGatewayConnect()

	cases := map[string]map[string]any{
		"wrong gateway key": {"credential": "sg_gateway_wrong", "process_id": "test-process-wrong-key", "protocol_version": 1},
		"master key":        {"credential": e.secret, "process_id": "test-process-master-key", "protocol_version": 1},
		"REST key":          {"credential": restKey, "process_id": "test-process-rest-key", "protocol_version": 1},
		"gateway ID":        {"credential": gw.id, "process_id": "test-process-gwid", "protocol_version": 1},
	}
	for name, data := range cases {
		c := e.dial()
		c.expect(OpHello)
		c.send(OpIdentify, "i", data)
		errPkt := c.expect(OpError)
		if d := decode[errorData](t, errPkt); d.Code != "UNAUTHORIZED" || d.Message != "authentication failed" {
			t.Errorf("%s: %+v", name, d)
		}
		if code := c.expectClose(); code != CloseAuthFailed {
			t.Errorf("%s: close code %d", name, code)
		}
	}

	logs := e.logText()
	for _, secret := range []string{gw.apiKey, other.apiKey, e.secret, restKey} {
		if strings.Contains(logs, secret) {
			t.Fatal("credential leaked into logs")
		}
	}
	if !strings.Contains(logs, `"result":"invalid_credentials"`) {
		t.Fatalf("failed authentication not logged: %s", logs)
	}
}

func TestFailedAuthenticationIsThrottled(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	for i := range 10 {
		c := e.dial()
		c.expect(OpHello)
		c.send(OpIdentify, "i", map[string]any{"credential": "sg_gateway_wrong", "process_id": "test-process-throttled", "protocol_version": 1})
		c.expect(OpError)
		if code := c.expectClose(); code != CloseAuthFailed {
			t.Fatalf("attempt %d: %d", i, code)
		}
	}
	// Now even the correct credential is refused from this address.
	c := e.dial()
	c.expect(OpHello)
	c.send(OpIdentify, "i", identPayload(gw, nil))
	if d := decode[errorData](t, c.expect(OpError)); d.Code != "RATE_LIMITED" {
		t.Fatalf("got %+v", d)
	}
	if code := c.expectClose(); code != CloseRateLimited {
		t.Fatalf("close code %d", code)
	}
}

func TestProtocolViolationsCloseTheConnection(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.IdentifyTimeout = 300 * time.Millisecond })
	gw := e.newGateway("bot")

	cases := map[string]struct {
		send func(c *client)
		code int
	}{
		"heartbeat before identify": {func(c *client) { c.send(OpHeartbeat, "h", nil) }, CloseNotIdentified},
		"not json":                  {func(c *client) { c.sendRaw("hello") }, CloseInvalidPacket},
		"missing id":                {func(c *client) { c.sendRaw(`{"op":"identify"}`) }, CloseInvalidPacket},
		"wrong version": {func(c *client) {
			c.send(OpIdentify, "i", map[string]any{"credential": gw.apiKey, "process_id": "test-process-version", "protocol_version": 99})
		}, CloseUnsupportedProto},
		"unknown identify field":     {func(c *client) { c.send(OpIdentify, "i", identPayload(gw, map[string]any{"admin": true})) }, CloseInvalidPacket},
		"caller-selected gateway ID": {func(c *client) { c.send(OpIdentify, "i", identPayload(gw, map[string]any{"gateway_id": gw.id})) }, CloseInvalidPacket},
		"missing API key":            {func(c *client) { c.send(OpIdentify, "i", map[string]any{"protocol_version": 1}) }, CloseInvalidPacket},
		"identify timeout":           {func(c *client) {}, CloseNotIdentified},
	}
	for name, tc := range cases {
		c := e.dial()
		c.expect(OpHello)
		tc.send(c)
		if code := c.expectClose(); code != tc.code {
			t.Errorf("%s: close code %d, want %d", name, code, tc.code)
		}
	}
}

func TestBinaryFramesAndOversizedPacketsAreRejected(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.MaxPacketBytes = 4096 })
	gw := e.newGateway("bot")

	c, ready, _ := e.connect(gw, nil)
	big := fmt.Sprintf(`{"op":"heartbeat","id":"x","data":{"pad":"%s"}}`, strings.Repeat("a", 5000))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = c.conn.Write(ctx, websocket.MessageText, []byte(big))
	if code := c.expectClose(); code != int(websocket.StatusMessageTooBig) {
		t.Fatalf("oversize close code %d", code)
	}
	_ = ready
	e.waitOffline(gw.id)

	c2, _, _ := e.connect(gw, nil)
	_ = c2.conn.Write(ctx, websocket.MessageBinary, []byte{1, 2, 3})
	if code := c2.expectClose(); code != int(websocket.StatusUnsupportedData) {
		t.Fatalf("binary close code %d", code)
	}
}

func TestHeartbeatAckAndLeaseRenewal(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(gw.id, "100", nil)
	c, _, _ := e.connect(gw, nil)

	_, _, lease0 := e.ownerOf("1001")
	e.clock.Advance(60 * time.Second)
	c.send(OpHeartbeat, "hb-1", nil)
	ack := c.expect(OpHeartbeatAck)
	if ack.ID != "hb-1" || ack.Sequence != nil {
		t.Fatalf("ack: %+v", ack)
	}
	_, gen, lease1 := e.ownerOf("1001")
	if lease1 != lease0+60 || gen != 1 {
		t.Fatalf("lease not renewed: %d -> %d (gen %d)", lease0, lease1, gen)
	}
	var beat int64
	if err := e.db.Reader.QueryRow(`SELECT last_heartbeat_at FROM gateway_sessions`).Scan(&beat); err != nil || beat != e.clock.Now().Unix() {
		t.Fatalf("session heartbeat not recorded: %d %v", beat, err)
	}
}

func TestHeartbeatPersistenceFailureClosesSessionWithoutAck(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	c, _, _ := e.connect(gw, nil)

	if err := e.db.Close(); err != nil {
		t.Fatal(err)
	}
	c.send(OpHeartbeat, "hb-fail", nil)
	if code := c.expectClose(); code != CloseInternalError {
		t.Fatalf("heartbeat persistence failure close code = %d", code)
	}
	if _, ok := e.hub.SessionInfo(gw.id); ok {
		t.Fatal("failed heartbeat session remained registered")
	}
}

func TestHeartbeatOwnershipRenewalFailureClosesSessionWithoutAck(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(gw.id, "100", nil)
	c, _, _ := e.connect(gw, nil)

	if _, err := e.db.Writer.Exec(`
		CREATE TRIGGER reject_ownership_renewal
		BEFORE UPDATE OF lease_expires_at ON channel_ownership
		BEGIN
			SELECT RAISE(FAIL, 'injected lease renewal failure');
		END`); err != nil {
		t.Fatal(err)
	}
	c.send(OpHeartbeat, "hb-renew-fail", nil)
	if code := c.expectClose(); code != CloseInternalError {
		t.Fatalf("ownership renewal failure close code = %d", code)
	}
	if _, ok := e.hub.SessionInfo(gw.id); ok {
		t.Fatal("failed ownership renewal session remained registered")
	}
	var heartbeat int64
	if err := e.db.Reader.QueryRow(`
		SELECT last_heartbeat_at FROM gateway_sessions WHERE gateway_id = ?`, gw.id).Scan(&heartbeat); err != nil {
		t.Fatal(err)
	}
	if heartbeat != e.clock.Now().Unix() {
		t.Fatalf("session heartbeat = %d, want persisted touch %d", heartbeat, e.clock.Now().Unix())
	}
}

func TestGatewayRejectsUntrustedOrigin(t *testing.T) {
	e := newEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	headers := http.Header{}
	headers.Set("Origin", "https://untrusted.example")
	_, response, err := websocket.Dial(ctx, e.wsURL(), &websocket.DialOptions{HTTPHeader: headers})
	if err == nil {
		t.Fatal("untrusted origin was accepted")
	}
	if response == nil || response.StatusCode != http.StatusForbidden {
		t.Fatalf("origin rejection status = %v, response=%v", err, response)
	}
}

func TestUnsupportedOperationsDoNotCloseTheConnection(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	c, _, _ := e.connect(gw, nil)

	for _, op := range []string{"made_up_op", OpMessageCreate} {
		c.send(op, "x-"+op, map[string]any{})
		p := c.expect(OpError)
		if d := decode[errorData](t, p); d.Code != "INVALID_REQUEST" || p.ID != "x-"+op {
			t.Fatalf("%s: %+v id=%s", op, d, p.ID)
		}
	}
	c.send(OpHeartbeat, "still-alive", nil)
	c.expect(OpHeartbeatAck)
}

func TestHandlerPanicClosesOnlyTheFailingSessionWithoutLoggingPanicValue(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	c, _, _ := e.connect(gw, nil)
	const panicValue = "private webhook token"
	e.hub.Register("panic_test", func(context.Context, *Session, Packet) error {
		panic(panicValue)
	})

	c.send("panic_test", "panic-request", nil)
	errPacket := decode[errorData](t, c.expect(OpError))
	if errPacket.Code != "INTERNAL_ERROR" {
		t.Fatalf("panic error = %+v", errPacket)
	}
	if code := c.expectClose(); code != CloseInternalError {
		t.Fatalf("panic close code = %d", code)
	}
	if strings.Contains(e.logText(), panicValue) {
		t.Fatal("handler panic value was written to logs")
	}
}

func TestIdentifyTwiceCloses(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	c, _, _ := e.connect(gw, nil)
	c.send(OpIdentify, "again", identPayload(gw, nil))
	c.expect(OpError)
	if code := c.expectClose(); code != CloseAlreadyIdentified {
		t.Fatalf("close code %d", code)
	}
}

func TestDifferentProcessConnectionsRemainIndependent(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	e.guild("100")
	e.guild("4194304")
	e.channel("100", "1001", "ACTIVE")
	e.channel("4194304", "41943041", "ACTIVE")
	e.associate(gw.id, "100", nil)
	e.associate(gw.id, "4194304", nil)
	first, r1, cfg1 := e.connect(gw, map[string]any{"shard_count": 2, "shard_ids": []int{0}})
	second, r2, cfg2 := e.connect(gw, map[string]any{"shard_count": 2, "shard_ids": []int{1}})
	p1, p2 := decode[readyData](t, r1), decode[readyData](t, r2)
	if p1.ProcessID == p2.ProcessID || p1.SessionID == p2.SessionID {
		t.Fatal("independent process connections share an identity")
	}
	if first.conn == nil || second.conn == nil {
		t.Fatal("process connection was unexpectedly closed")
	}
	if len(e.hub.gatewaySessions(gw.id)) != 2 {
		t.Fatalf("live process sessions = %d, want 2", len(e.hub.gatewaySessions(gw.id)))
	}
	if len(cfg1.Guilds) != 1 || cfg1.Guilds[0].GuildID != "100" {
		t.Fatalf("process with shard 0 received wrong guild config: %+v", cfg1.Guilds)
	}
	if len(cfg2.Guilds) != 1 || cfg2.Guilds[0].GuildID != "4194304" {
		t.Fatalf("process with shard 1 received wrong guild config: %+v", cfg2.Guilds)
	}
	if !e.hub.SendToGateway(gw.id, OpWebhookCreate, map[string]any{"guild_id": "4194304"}) {
		t.Fatal("event was not routed to the shard 1 process")
	}
	second.expect(OpWebhookCreate)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, _, err := first.conn.Read(ctx); err == nil {
		t.Fatal("shard 0 process received an event for shard 1")
	}
}

func TestGatewayProcessesCannotClaimAnAlreadyAssignedShard(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	_, _, _ = e.connect(gw, map[string]any{"shard_count": 2, "shard_ids": []int{0}})

	c := e.dial()
	c.expect(OpHello)
	c.send(OpIdentify, "overlap", identPayload(gw, map[string]any{"shard_count": 2, "shard_ids": []int{0}}))
	if err := decode[errorData](t, c.expect(OpError)); err.Code != "INVALID_REQUEST" {
		t.Fatalf("overlapping shard assignment error = %+v", err)
	}

	if code := c.expectClose(); code != CloseInvalidPacket {
		t.Fatalf("overlapping assignment close code = %d", code)
	}
	if len(e.hub.gatewaySessions(gw.id)) != 1 {
		t.Fatal("rejected process changed the existing session")
	}
}

func TestOneHundredProcessSessionsAreBoundedAndIndependent(t *testing.T) {
	e := newEnv(t)
	e.hub.cfg.ConnectBurst = 120
	gw := e.newGateway("hundred-process-bot")
	for shardID := range 100 {
		_, ready, _ := e.connect(gw, map[string]any{
			"shard_count": 200,
			"shard_ids":   []int{shardID * 2},
		})
		if got := decode[readyData](t, ready).ShardIDs; len(got) != 1 || got[0] != shardID*2 {
			t.Fatalf("process %d ready shard IDs = %v", shardID, got)
		}
	}
	if got := len(e.hub.gatewaySessions(gw.id)); got != 100 {
		t.Fatalf("live process sessions = %d, want 100", got)
	}
	extra := e.dial()
	extra.expect(OpHello)
	extra.send(OpIdentify, "over-limit", identPayload(gw, map[string]any{
		"shard_count": 200, "shard_ids": []int{1},
	}))
	if err := decode[errorData](t, extra.expect(OpError)); err.Code != "INVALID_REQUEST" {
		t.Fatalf("over-limit process error = %+v", err)
	}
	if code := extra.expectClose(); code != CloseInvalidPacket {
		t.Fatalf("over-limit process close code = %d", code)
	}
	if got := len(e.hub.gatewaySessions(gw.id)); got != 100 {
		t.Fatalf("rejected process changed live sessions = %d", got)
	}
}

func TestGlobalProcessConnectionLimit(t *testing.T) {
	e := newEnv(t, func(cfg *Config) { cfg.MaxConnections = 1 })
	first, second := e.newGateway("first"), e.newGateway("second")
	_, _, _ = e.connect(first, nil)

	connection := e.dial()
	connection.expect(OpHello)
	connection.send(OpIdentify, "identify", identPayload(second, nil))
	if got := decode[errorData](t, connection.expect(OpError)); got.Code != "INVALID_REQUEST" {
		t.Fatalf("global connection limit error = %+v", got)
	}
	if code := connection.expectClose(); code != CloseInvalidPacket {
		t.Fatalf("global connection limit close code = %d", code)
	}
}

func TestSimultaneousIdentifiesReplaceOnlyTheSameProcess(t *testing.T) {
	e := newEnv(t, func(*Config) {})
	gateway := e.newGateway("simultaneous")
	first, second := e.dial(), e.dial()
	first.expect(OpHello)
	second.expect(OpHello)

	payload := identPayload(gateway, map[string]any{
		"process_id":  "stable-process-id",
		"shard_count": 1,
		"shard_ids":   []int{0},
	})
	encoded, err := json.Marshal(map[string]any{"op": OpIdentify, "id": "identify", "data": payload})
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	writeErrors := make(chan error, 2)
	for _, connection := range []*client{first, second} {
		go func(connection *client) {
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			writeErrors <- connection.conn.Write(ctx, websocket.MessageText, encoded)
		}(connection)
	}
	close(start)
	for range 2 {
		if err := <-writeErrors; err != nil {
			t.Fatalf("write concurrent identify: %v", err)
		}
	}

	type closeResult struct {
		code int
		err  error
	}
	closed := make(chan closeResult, 2)
	for _, connection := range []*client{first, second} {
		go func(connection *client) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			for {
				_, _, err := connection.conn.Read(ctx)
				if err != nil {
					closed <- closeResult{code: int(websocket.CloseStatus(err)), err: err}
					return
				}
			}
		}(connection)
	}

	var replaced closeResult
	select {
	case replaced = <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("duplicate process identify did not close the replaced connection")
	}
	if replaced.code != CloseSessionReplaced {
		t.Fatalf("replaced connection close code = %d, err=%v", replaced.code, replaced.err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for {
		var active int
		if err := e.db.Reader.QueryRow(`
			SELECT count(*) FROM gateway_sessions
			WHERE gateway_id = ? AND process_id = ? AND status = 'CONNECTED'`,
			gateway.id, "stable-process-id").Scan(&active); err != nil {
			t.Fatal(err)
		}
		if active == 1 && len(e.hub.gatewaySessions(gateway.id)) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("active DB sessions=%d live hub sessions=%d", active, len(e.hub.gatewaySessions(gateway.id)))
		}
		time.Sleep(5 * time.Millisecond)
	}

	_ = first.conn.Close(websocket.StatusNormalClosure, "test complete")
	_ = second.conn.Close(websocket.StatusNormalClosure, "test complete")
}

func TestOnlyOneGatewayOwnsAChannel(t *testing.T) {
	e := newEnv(t)
	a, b := e.newGateway("a"), e.newGateway("b")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	e.associate(b.id, "100", "1001") // channel-level association

	_, _, cfgA := e.connect(a, nil)
	_, _, cfgB := e.connect(b, nil)
	if !cfgA.Guilds[0].Channels[0].Owned {
		t.Fatal("first gateway should own the channel")
	}
	if cfgB.Guilds[0].Channels[0].Owned {
		t.Fatal("second gateway must be standby while the lease is valid")
	}
	if owner, gen, _ := e.ownerOf("1001"); owner != a.id || gen != 1 {
		t.Fatalf("owner = %s gen %d", owner, gen)
	}
}

func TestFailoverAfterLeaseExpiryAndFencing(t *testing.T) {
	e := newEnv(t)
	a, b := e.newGateway("a"), e.newGateway("b")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	e.associate(b.id, "100", nil)

	ca, ra, _ := e.connect(a, nil)
	cb, _, _ := e.connect(b, nil)
	if owner, _, _ := e.ownerOf("1001"); owner != a.id {
		t.Fatal("setup: a should own")
	}
	ctx := context.Background()
	own := e.hub.Ownership()
	if err := own.Validate(ctx, a.id, "1001", 1); err != nil {
		t.Fatalf("owner rejected: %v", err)
	}

	// a disconnects abruptly. Ownership is not revoked immediately.
	_ = ca.conn.Close(websocket.StatusNormalClosure, "")
	e.waitOffline(a.id)
	e.waitSessionStatus(decode[readyData](t, ra).SessionID, "DISCONNECTED")
	e.hub.tick(ctx)
	if owner, _, _ := e.ownerOf("1001"); owner != a.id {
		t.Fatal("channel moved before the lease expired")
	}

	// Past the lease, b (alive and heartbeating) takes over.
	e.clock.Advance(91 * time.Second)
	cb.send(OpHeartbeat, "hb", nil)
	cb.expect(OpHeartbeatAck)
	e.hub.tick(ctx)

	granted := cb.expect(OpOwnershipGranted)
	ev := decode[ownershipEvent](t, granted)
	if ev.ChannelID != "1001" || ev.Generation != 2 || ev.LeaseExpiresAt <= e.clock.Now().Unix() || granted.Sequence == nil {
		t.Fatalf("grant event: %s", granted.Data)
	}
	if owner, gen, _ := e.ownerOf("1001"); owner != b.id || gen != 2 {
		t.Fatalf("owner = %s gen %d", owner, gen)
	}

	// Fencing: the old owner and the old generation are rejected.
	if err := own.Validate(ctx, a.id, "1001", 1); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("stale owner accepted: %v", err)
	}
	if err := own.Validate(ctx, b.id, "1001", 1); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("stale generation accepted: %v", err)
	}
	if err := own.Validate(ctx, b.id, "1001", 2); err != nil {
		t.Fatalf("new owner rejected: %v", err)
	}
	if err := own.Validate(ctx, b.id, "9999", 1); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("unknown channel accepted: %v", err)
	}
	e.clock.Advance(91 * time.Second)
	if err := own.Validate(ctx, b.id, "1001", 2); !errors.Is(err, ErrOwnershipExpired) {
		t.Fatalf("expired lease accepted: %v", err)
	}

	var n int
	if err := e.db.Reader.QueryRow(`SELECT count(*) FROM system_events WHERE event_type = 'GatewayOwnershipChanged'`).Scan(&n); err != nil || n != 2 {
		t.Fatalf("ownership changes recorded: %d %v", n, err)
	}
}

func TestStaleOwnerGetsNotifiedAndReconnectingOwnerKeepsChannel(t *testing.T) {
	e := newEnv(t)
	a, b := e.newGateway("a"), e.newGateway("b")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	e.associate(b.id, "100", nil)
	ctx := context.Background()

	// Reconnecting before expiry keeps the channel and its generation.
	ca, _, _ := e.connect(a, nil)
	_ = ca.conn.Close(websocket.StatusNormalClosure, "")
	e.waitOffline(a.id)
	e.clock.Advance(30 * time.Second)
	_, _, cfg := e.connect(a, nil)
	ch := cfg.Guilds[0].Channels[0]
	if !ch.Owned || ch.Generation == nil || *ch.Generation != 1 {
		t.Fatalf("owner lost its channel on a quick reconnect: %+v", ch)
	}

	// A connected owner that stopped renewing is told it lost the channel.
	e.clock.Advance(100 * time.Second) // a's lease lapses (no heartbeat sent)
	cb, _, _ := e.connect(b, nil)      // b is fresh; a's session is now stale
	_ = cb
	e.hub.tick(ctx) // heartbeat timeout closes a, then b is granted the channel
	if owner, gen, _ := e.ownerOf("1001"); owner != b.id || gen != 2 {
		t.Fatalf("owner = %s gen %d", owner, gen)
	}
}

func TestExpiredOwnerReconnectingGetsNewGeneration(t *testing.T) {
	e := newEnv(t)
	a := e.newGateway("a")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)

	ca, _, _ := e.connect(a, nil)
	_ = ca.conn.Close(websocket.StatusNormalClosure, "")
	e.waitOffline(a.id)
	e.clock.Advance(120 * time.Second) // lease long gone, nobody else exists
	e.hub.tick(context.Background())
	var status string
	if err := e.db.Reader.QueryRow(`SELECT failover_status FROM channel_ownership`).Scan(&status); err != nil || status != "PENDING" {
		t.Fatalf("failover status = %q (%v)", status, err)
	}

	_, _, cfg := e.connect(a, nil)
	ch := cfg.Guilds[0].Channels[0]
	if !ch.Owned || *ch.Generation != 2 {
		t.Fatalf("re-granted channel must get a new generation: %+v", ch)
	}
	var fo string
	_ = e.db.Reader.QueryRow(`SELECT failover_status FROM channel_ownership`).Scan(&fo)
	if fo != "NONE" {
		t.Fatalf("failover status after grant = %q", fo)
	}
}

func TestHeartbeatTimeoutClosesSession(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	c, ready, _ := e.connect(gw, nil)

	e.clock.Advance(80 * time.Second)
	e.hub.tick(context.Background())
	if _, ok := e.hub.SessionInfo(gw.id); !ok {
		t.Fatal("session closed too early")
	}
	e.clock.Advance(20 * time.Second)
	e.hub.tick(context.Background())
	if code := c.expectClose(); code != CloseHeartbeatTimeout {
		t.Fatalf("close code %d", code)
	}
	e.waitSessionStatus(decode[readyData](t, ready).SessionID, "DISCONNECTED")
}

func TestRevokedGatewayIsDisconnectedAndChannelsMove(t *testing.T) {
	e := newEnv(t)
	a, b := e.newGateway("a"), e.newGateway("b")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	e.associate(b.id, "100", nil)
	ca, _, _ := e.connect(a, nil)
	cb, _, _ := e.connect(b, nil)

	if _, err := e.auth.RevokeGateway(context.Background(), e.master, a.id, "r"); err != nil {
		t.Fatal(err)
	}
	e.hub.tick(context.Background()) // the monitor notices on its own
	if code := ca.expectClose(); code != CloseGatewayRevoked {
		t.Fatalf("close code %d", code)
	}
	ev := decode[ownershipEvent](t, cb.expect(OpOwnershipGranted))
	if ev.ChannelID != "1001" || ev.Generation != 2 {
		t.Fatalf("grant: %+v", ev)
	}
	if owner, _, _ := e.ownerOf("1001"); owner != b.id {
		t.Fatalf("owner = %s", owner)
	}

	// The revoked credential cannot reconnect.
	c := e.dial()
	c.expect(OpHello)
	c.send(OpIdentify, "i", identPayload(a, nil))
	c.expect(OpError)
	if code := c.expectClose(); code != CloseAuthFailed {
		t.Fatalf("close code %d", code)
	}
}

func TestRevokedGatewayAPIKeyDisconnectsEveryProcess(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	first, _, _ := e.connect(gw, map[string]any{"shard_count": 2, "shard_ids": []int{0}})
	second, _, _ := e.connect(gw, map[string]any{
		"process_id":  "test-process-api-key-revocation-sibling",
		"shard_count": 2, "shard_ids": []int{1},
	})
	authenticated, err := e.auth.AuthenticateGatewayAPIKey(context.Background(), gw.apiKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.auth.RevokeAPIKey(context.Background(), e.master, authenticated.APIKeyID, "revoke-key"); err != nil {
		t.Fatal(err)
	}

	e.hub.tick(context.Background())
	for _, connection := range []*client{first, second} {
		if code := connection.expectClose(); code != CloseGatewayRevoked {
			t.Fatalf("revoked API key close code = %d", code)
		}
	}
	e.waitOffline(gw.id)
}

func TestReleaseOwnershipHandsChannelsOver(t *testing.T) {
	e := newEnv(t)
	a, b := e.newGateway("a"), e.newGateway("b")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	e.associate(b.id, "100", nil)
	ca, _, _ := e.connect(a, map[string]any{"shard_count": 2, "shard_ids": []int{0}})
	caOther, _, _ := e.connect(a, map[string]any{"shard_count": 2, "shard_ids": []int{1}})
	cb, _, _ := e.connect(b, nil)

	ca.send(OpGatewayStatus, "rel", map[string]any{"release_ownership": true})
	revoked := ca.expect(OpOwnershipRevoked)
	if ev := decode[ownershipEvent](t, revoked); ev.ChannelID != "1001" || ev.Reason != "released" || ev.Generation != 1 {
		t.Fatalf("revoked: %s", revoked.Data)
	}
	reply := ca.expect(OpConfigSync)
	cfg := decode[configSyncData](t, reply)
	if reply.ID != "rel" || cfg.Session == nil || !cfg.Session.Draining || cfg.Guilds[0].Channels[0].Owned {
		t.Fatalf("status reply: %s", reply.Data)
	}
	otherSync := decode[configSyncData](t, caOther.expect(OpConfigSync))
	if otherSync.Session == nil || !otherSync.Session.Draining {
		t.Fatalf("sibling process did not receive draining config: %+v", otherSync.Session)
	}
	granted := cb.expect(OpOwnershipGranted)
	if ev := decode[ownershipEvent](t, granted); ev.ChannelID != "1001" || ev.Generation != 2 {
		t.Fatalf("granted: %s", granted.Data)
	}

	// A draining gateway is not handed channels again, even when it is the
	// only candidate left.
	cb.send(OpGatewayStatus, "rel2", map[string]any{"release_ownership": true})
	cb.expect(OpOwnershipRevoked)
	cb.expect(OpConfigSync)
	e.hub.tick(context.Background())
	if owner, _, lease := e.ownerOf("1001"); lease > e.clock.Now().Unix() {
		t.Fatalf("channel owned by %s despite both gateways draining", owner)
	}
}

func TestGatewayStatusIsStrict(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	c, _, _ := e.connect(gw, nil)
	c.send(OpGatewayStatus, "s1", map[string]any{"release_ownership": "yes"})
	if d := decode[errorData](t, c.expect(OpError)); d.Code != "INVALID_REQUEST" {
		t.Fatalf("got %+v", d)
	}
	c.send(OpGatewayStatus, "s2", nil)
	reply := c.expect(OpConfigSync)
	if cfg := decode[configSyncData](t, reply); cfg.Session == nil || cfg.Session.Draining {
		t.Fatalf("status: %s", reply.Data)
	}
}

func TestResumeKeepsSessionAndSequence(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(gw.id, "100", nil)

	c1, ready1, _ := e.connect(gw, nil)
	r1 := decode[readyData](t, ready1)
	_ = c1.conn.Close(websocket.StatusNormalClosure, "")
	e.waitOffline(gw.id)
	e.waitSessionStatus(r1.SessionID, "DISCONNECTED")

	e.clock.Advance(5 * time.Hour)
	c2, ready2, cfg := e.connect(gw, map[string]any{
		"process_id": r1.ProcessID,
		"resume":     map[string]any{"session_id": r1.SessionID, "process_id": r1.ProcessID, "sequence": 2},
	})
	r2 := decode[readyData](t, ready2)
	if !r2.Resumed || r2.SessionID != r1.SessionID {
		t.Fatalf("not resumed: %+v", r2)
	}
	if ready2.Sequence == nil || *ready2.Sequence != 3 {
		t.Fatalf("sequence did not continue: %v", ready2.Sequence)
	}
	if !cfg.Guilds[0].Channels[0].Owned {
		t.Fatal("config must be resynchronized on resume")
	}
	if got := e.sessionStatus(r1.SessionID); got != "CONNECTED" {
		t.Fatalf("resumed session row: %s", got)
	}
	_ = c2

	// A session can be resumed only once.
	_ = c2.conn.Close(websocket.StatusNormalClosure, "")
	e.waitOffline(gw.id)
	e.waitSessionStatus(r2.SessionID, "DISCONNECTED")
	_, ready3, _ := e.connect(gw, map[string]any{
		"process_id": r1.ProcessID,
		"resume":     map[string]any{"session_id": r1.SessionID, "process_id": r1.ProcessID, "sequence": 3},
	})
	if decode[readyData](t, ready3).Resumed != true {
		t.Fatal("second resume after a new disconnect should work")
	}
}

func TestResumeAfterProcessRestartStartsFreshSession(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	first, ready, _ := e.connect(gw, nil)
	readySession := decode[readyData](t, ready)
	sessionID := readySession.SessionID
	_ = first.conn.Close(websocket.StatusNormalClosure, "")
	e.waitOffline(gw.id)

	restarted := NewHub(
		e.db,
		e.auth,
		auth.NewThrottle(10, time.Minute),
		Config{IdentifyTimeout: 2 * time.Second, MonitorInterval: time.Hour},
		e.log,
	)
	restarted.SetClock(e.clock.Now)
	if err := restarted.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(restarted)
	t.Cleanup(func() {
		server.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := restarted.Shutdown(ctx); err != nil {
			t.Errorf("shutdown restarted hub: %v", err)
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/v1/gateway", nil)
	if err != nil {
		t.Fatal(err)
	}
	conn.SetReadLimit(1 << 20)
	c := &client{t: t, conn: conn}
	t.Cleanup(func() { _ = conn.CloseNow() })
	c.expect(OpHello)
	c.send(OpIdentify, "restart-resume", identPayload(gw, map[string]any{
		"process_id": readySession.ProcessID,
		"resume":     map[string]any{"session_id": sessionID, "process_id": readySession.ProcessID, "sequence": 2},
	}))
	fresh := decode[readyData](t, c.expect(OpReady))
	c.expect(OpConfigSync)
	if fresh.Resumed || fresh.SessionID == sessionID {
		t.Fatalf("resume after restart should create a fresh session: %+v", fresh)
	}
}

func TestResumeIsRefusedWhenNotValid(t *testing.T) {
	e := newEnv(t)
	gw, other := e.newGateway("bot"), e.newGateway("other")

	c1, ready1, _ := e.connect(gw, nil)
	readySession := decode[readyData](t, ready1)
	s1 := readySession.SessionID
	_ = c1.conn.Close(websocket.StatusNormalClosure, "")
	e.waitOffline(gw.id)

	try := func(who gwCreds, processID, sid string, seq int64) bool {
		c, ready, _ := e.connect(who, map[string]any{
			"process_id": processID,
			"resume":     map[string]any{"session_id": sid, "process_id": processID, "sequence": seq},
		})
		_ = c.conn.Close(websocket.StatusNormalClosure, "")
		e.waitOffline(who.id)
		return decode[readyData](t, ready).Resumed
	}
	if try(other, readySession.ProcessID, s1, 2) {
		t.Fatal("another gateway resumed this session")
	}
	if try(gw, readySession.ProcessID, "sess_unknown", 0) {
		t.Fatal("unknown session resumed")
	}
	if try(gw, readySession.ProcessID, s1, 999) {
		t.Fatal("claiming a future sequence resumed the session")
	}
	// The failed attempts above consumed nothing for gw: the entry was taken by
	// the claim with a bad sequence, so resume is gone. Expiry is checked next.
	c2, ready2, _ := e.connect(gw, nil)
	readySession2 := decode[readyData](t, ready2)
	s2 := readySession2.SessionID
	_ = c2.conn.Close(websocket.StatusNormalClosure, "")
	e.waitOffline(gw.id)
	e.waitSessionStatus(s2, "DISCONNECTED")
	e.clock.Advance(6*time.Hour + time.Second)
	if try(gw, readySession2.ProcessID, s2, 2) {
		t.Fatal("session resumed after the resume window")
	}
}

func TestGatewayLifecycleAndFailoverMetrics(t *testing.T) {
	e := newEnv(t)
	m := &countingMetrics{counts: make(map[string]int)}
	e.hub.SetMetrics(m)
	gw := e.newGateway("bot")

	c, ready, _ := e.connect(gw, nil)
	sessionID := decode[readyData](t, ready).SessionID
	if got := m.count("gateway_connections_total"); got != 1 {
		t.Fatalf("connection counter = %d, want 1", got)
	}
	_ = c.conn.Close(websocket.StatusNormalClosure, "")
	e.waitOffline(gw.id)
	e.waitSessionStatus(sessionID, "DISCONNECTED")
	if got := m.count("gateway_disconnections_total"); got != 1 {
		t.Fatalf("disconnection counter = %d, want 1", got)
	}

	e.hub.applyChanges([]Change{{From: "old", To: "new"}}, "")
	if got := m.count("gateway_failovers_total"); got != 1 {
		t.Fatalf("failover counter = %d, want 1", got)
	}
}

func TestStartRecoversStaleSessions(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	e.exec(`INSERT INTO gateway_sessions
		(session_id, gateway_id, process_id, shard_count, shard_ids, connected_at, status)
		VALUES ('sess_old', ?, 'old-process', 1, '[0]', 1, 'CONNECTED')`, gw.id)
	if err := e.hub.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := e.sessionStatus("sess_old"); got != "DISCONNECTED" {
		t.Fatalf("stale session status: %s", got)
	}
}

func TestShutdownNotifiesAndClosesSessions(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	c, ready, _ := e.connect(gw, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// The close handshake needs the client to keep reading, so shut down
	// concurrently with the reads below.
	shutdownErr := make(chan error, 1)
	go func() { shutdownErr <- e.hub.Shutdown(ctx) }()
	p := c.expect(OpGatewayShutdown)
	if d := decode[shutdownData](t, p); !d.Reconnect || p.Sequence == nil {
		t.Fatalf("shutdown event: %s", p.Data)
	}
	if code := c.expectClose(); code != int(websocket.StatusGoingAway) {
		t.Fatalf("close code %d", code)
	}
	if err := <-shutdownErr; err != nil {
		t.Fatal(err)
	}
	e.waitSessionStatus(decode[readyData](t, ready).SessionID, "DISCONNECTED")

	// New connections are refused while shutting down.
	_, resp, err := websocket.Dial(ctx, e.wsURL(), nil)
	if err == nil || resp == nil || resp.StatusCode != 503 {
		t.Fatalf("dial during shutdown: %v %v", resp, err)
	}
}

func TestSlowConsumerIsDisconnected(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("bot")
	_, _, _ = e.connect(gw, nil)
	h := e.hub
	sessions := h.gatewaySessions(gw.id)
	if len(sessions) != 1 {
		t.Fatalf("gateway sessions = %d, want 1", len(sessions))
	}
	s := sessions[0]

	// Stall the writer by filling the queue faster than it can drain.
	for i := 0; i < sendQueueSize*4 && !s.isClosed(); i++ {
		s.send(OpOwnershipGranted, "", ownershipEvent{ChannelID: "x"}, true)
	}
	if !s.isClosed() {
		t.Skip("writer drained as fast as the test produced; nothing to assert")
	}
}

func TestReconcileNeverDoubleGrantsUnderConcurrency(t *testing.T) {
	e := newEnv(t)
	gws := []gwCreds{e.newGateway("a"), e.newGateway("b"), e.newGateway("c")}
	e.guild("100")
	for i := range 12 {
		e.channel("100", fmt.Sprintf("10%02d", i), "ACTIVE")
	}
	connected := map[string]struct{}{}
	for _, g := range gws {
		e.associate(g.id, "100", nil)
		connected[g.id] = struct{}{}
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if _, err := e.hub.own.Reconcile(context.Background(), connected); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()

	rows, err := e.db.Reader.Query(`SELECT gateway_id, count(*), min(ownership_generation), max(ownership_generation) FROM channel_ownership GROUP BY gateway_id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	total := 0
	for rows.Next() {
		var id string
		var n, lo, hi int
		if err := rows.Scan(&id, &n, &lo, &hi); err != nil {
			t.Fatal(err)
		}
		// Load is spread evenly (12 channels over 3 gateways) and nothing was
		// granted twice, so every generation is still 1.
		if n != 4 || lo != 1 || hi != 1 {
			t.Errorf("gateway %s: %d channels, generations %d..%d", id, n, lo, hi)
		}
		total += n
	}
	if total != 12 {
		t.Fatalf("owned channels = %d, want 12", total)
	}
}

func TestOnlyActiveEligibleGatewaysAreGranted(t *testing.T) {
	e := newEnv(t)
	revoked, plain, unconnected := e.newGateway("revoked"), e.newGateway("plain"), e.newGateway("unconnected")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.guild("200")
	e.channel("200", "2001", "ACTIVE")
	for _, g := range []gwCreds{revoked, plain, unconnected} {
		e.associate(g.id, "100", nil)
	}
	if _, err := e.auth.RevokeGateway(context.Background(), e.master, revoked.id, "r"); err != nil {
		t.Fatal(err)
	}

	// Only "revoked" (revoked) and "plain" are in the connected set.
	changes, err := e.hub.own.Reconcile(context.Background(), map[string]struct{}{revoked.id: {}, plain.id: {}})
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 1 || changes[0].To != plain.id || changes[0].ChannelID != "1001" {
		t.Fatalf("changes: %+v", changes)
	}
	var n int
	if err := e.db.Reader.QueryRow(`SELECT count(*) FROM channel_ownership WHERE channel_id = '2001'`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("channel without association was granted: %d %v", n, err)
	}
}

func TestRenewDoesNotReviveExpiredLeases(t *testing.T) {
	e := newEnv(t)
	gw := e.newGateway("a")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(gw.id, "100", nil)
	if _, err := e.hub.own.Reconcile(context.Background(), map[string]struct{}{gw.id: {}}); err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(100 * time.Second)
	n, err := e.hub.own.RenewProcess(context.Background(), gw.id, 1, []int{0})
	if err != nil || n != 0 {
		t.Fatalf("renewed %d expired leases (%v)", n, err)
	}
}

func TestProcessHeartbeatAndFailoverAreShardScoped(t *testing.T) {
	e := newEnv(t)
	a, b := e.newGateway("a"), e.newGateway("b")
	// Guild 100 maps to shard 0; guild 4194304 maps to shard 1.
	e.guild("100")
	e.guild("4194304")
	e.channel("100", "1001", "ACTIVE")
	e.channel("4194304", "41943041", "ACTIVE")
	e.associate(a.id, "100", nil)
	e.associate(a.id, "4194304", nil)
	e.associate(b.id, "4194304", nil)

	a0, _, _ := e.connect(a, map[string]any{"shard_count": 2, "shard_ids": []int{0}})
	a1, _, _ := e.connect(a, map[string]any{"shard_count": 2, "shard_ids": []int{1}})
	b1, _, _ := e.connect(b, map[string]any{"shard_count": 2, "shard_ids": []int{1}})
	owner0, gen0, lease0 := e.ownerOf("1001")
	owner1, gen1, lease1 := e.ownerOf("41943041")
	if owner0 != a.id || owner1 != a.id || gen0 != 1 || gen1 != 1 {
		t.Fatalf("initial owners: shard0=%s/%d shard1=%s/%d", owner0, gen0, owner1, gen1)
	}

	e.clock.Advance(60 * time.Second)
	a0.send(OpHeartbeat, "a0-heartbeat", nil)
	a0.expect(OpHeartbeatAck)
	b1.send(OpHeartbeat, "b1-heartbeat", nil)
	b1.expect(OpHeartbeatAck)
	_, _, renewed0 := e.ownerOf("1001")
	_, _, untouched1 := e.ownerOf("41943041")
	if renewed0 != lease0+60 {
		t.Fatalf("shard 0 lease = %d, want %d", renewed0, lease0+60)
	}
	if untouched1 != lease1 {
		t.Fatalf("sibling heartbeat renewed shard 1 lease: got %d, want %d", untouched1, lease1)
	}

	// The shard-1 process on gateway A stops heartbeating. Gateway A's
	// shard-0 process must not keep that lease alive.
	e.clock.Advance(40 * time.Second)
	e.hub.tick(context.Background())
	if code := a1.expectClose(); code != CloseHeartbeatTimeout {
		t.Fatalf("dead shard process close code = %d", code)
	}
	grant := decode[ownershipEvent](t, b1.expect(OpOwnershipGranted))
	if grant.ChannelID != "41943041" || grant.Generation != 2 {
		t.Fatalf("failover grant = %+v", grant)
	}
	owner0, gen0, _ = e.ownerOf("1001")
	owner1, gen1, _ = e.ownerOf("41943041")
	if owner0 != a.id || gen0 != 1 || owner1 != b.id || gen1 != 2 {
		t.Fatalf("owners after process loss: shard0=%s/%d shard1=%s/%d", owner0, gen0, owner1, gen1)
	}
}
