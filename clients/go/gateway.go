package client

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

const GatewayProtocolVersion = 1

// GatewayPacket is a protocol envelope. Data stays raw so callers can decode
// events with their own Discord library or application models.
type GatewayPacket struct {
	Op        string          `json:"op"`
	ID        string          `json:"id,omitempty"`
	Sequence  int64           `json:"sequence,omitempty"`
	Timestamp int64           `json:"timestamp,omitempty"`
	Data      json.RawMessage `json:"data,omitempty"`
}

type GatewayResume struct {
	SessionID string `json:"session_id"`
	ProcessID string `json:"process_id"`
	Sequence  int64  `json:"sequence"`
}

// GatewayProcessConfig assigns this OS process a non-overlapping subset of the
// logical gateway's Discord shards. A zero value selects the single-process
// default (shard 0 of 1).
type GatewayProcessConfig struct {
	ShardCount int
	ShardIDs   []int
}

type GatewayHello struct {
	HeartbeatInterval int64 `json:"heartbeat_interval"`
	ProtocolVersion   int   `json:"protocol_version"`
}

type GatewayReady struct {
	SessionID         string `json:"session_id"`
	GatewayID         string `json:"gateway_id"`
	ProcessID         string `json:"process_id"`
	ShardCount        int    `json:"shard_count"`
	ShardIDs          []int  `json:"shard_ids"`
	HeartbeatInterval int64  `json:"heartbeat_interval"`
	ServerTime        int64  `json:"server_time"`
	ProtocolVersion   int    `json:"protocol_version"`
	Resumed           bool   `json:"resumed"`
}

// GatewayProtocolError reports an error packet received during identify.
type GatewayProtocolError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *GatewayProtocolError) Error() string {
	return fmt.Sprintf("siglobal gateway %s: %s", e.Code, e.Message)
}

// GatewayConnection is a protocol-level connection independent of any Discord
// API wrapper. Wrapper libraries can translate their own models to the JSON
// protocol and use SendOperation or Read.
type GatewayConnection struct {
	conn      *websocket.Conn
	Ready     GatewayReady
	Hello     GatewayHello
	nextID    atomic.Uint64
	sequence  atomic.Int64
	writeMu   sync.Mutex
	closeOnce sync.Once
	closeErr  error
}

type identifyPayload struct {
	Credential      string         `json:"credential"`
	ProcessID       string         `json:"process_id"`
	ShardCount      int            `json:"shard_count"`
	ShardIDs        []int          `json:"shard_ids"`
	ProtocolVersion int            `json:"protocol_version"`
	Resume          *GatewayResume `json:"resume,omitempty"`
}

// DialGatewayCredential connects a process using a permanent gateway credential
// (sg_gateway_...) explicitly authorized for gateway access.
func (c *Client) DialGatewayCredential(ctx context.Context, credential string, resume *GatewayResume, processConfigs ...GatewayProcessConfig) (*GatewayConnection, error) {
	if credential == "" {
		return nil, errors.New("siglobal client: gateway credential is required")
	}
	return c.dialGateway(ctx, credential, resumeProcessID(resume), resume, processConfigs...)
}

func (c *Client) dialGateway(ctx context.Context, credential, processID string, resume *GatewayResume, processConfigs ...GatewayProcessConfig) (*GatewayConnection, error) {
	if credential == "" {
		return nil, errors.New("siglobal client: gateway credential is required")
	}
	if len(processConfigs) > 1 {
		return nil, errors.New("siglobal client: at most one gateway process config is allowed")
	}
	if processID == "" {
		var err error
		processID, err = newProcessID()
		if err != nil {
			return nil, fmt.Errorf("generate process ID: %w", err)
		}
	}
	processConfig := GatewayProcessConfig{ShardCount: 1, ShardIDs: []int{0}}
	if len(processConfigs) == 1 {
		processConfig = processConfigs[0]
		if processConfig.ShardCount == 0 && len(processConfig.ShardIDs) == 0 {
			processConfig = GatewayProcessConfig{ShardCount: 1, ShardIDs: []int{0}}
		}
	}
	if processConfig.ShardCount < 1 || processConfig.ShardCount > 10_000 ||
		len(processConfig.ShardIDs) < 1 || len(processConfig.ShardIDs) > processConfig.ShardCount {
		return nil, errors.New("siglobal client: shard count and shard IDs are invalid")
	}
	seenShards := make(map[int]struct{}, len(processConfig.ShardIDs))
	for _, shardID := range processConfig.ShardIDs {
		if shardID < 0 || shardID >= processConfig.ShardCount {
			return nil, errors.New("siglobal client: shard ID is outside shard count")
		}
		if _, ok := seenShards[shardID]; ok {
			return nil, errors.New("siglobal client: duplicate shard ID")
		}
		seenShards[shardID] = struct{}{}
	}
	if resume != nil && (resume.SessionID == "" || resume.ProcessID == "" || resume.Sequence < 0) {
		return nil, errors.New("siglobal client: resume requires a session ID and non-negative sequence")
	}
	if resume != nil && resume.ProcessID != processID {
		return nil, errors.New("siglobal client: resume process ID does not match the SDK process identity")
	}
	target, err := GatewayURL(c.baseURL.String())
	if err != nil {
		return nil, err
	}
	conn, _, err := websocket.Dial(ctx, target, &websocket.DialOptions{HTTPClient: c.httpClient})
	if err != nil {
		return nil, fmt.Errorf("dial gateway: %w", err)
	}
	conn.SetReadLimit(1 << 20)
	g := &GatewayConnection{conn: conn}
	fail := func(err error) (*GatewayConnection, error) {
		_ = conn.Close(websocket.StatusInternalError, "identify failed")
		return nil, err
	}
	first, err := g.Read(ctx)
	if err != nil {
		return fail(fmt.Errorf("read gateway hello: %w", err))
	}
	if first.Op != "hello" {
		return fail(fmt.Errorf("expected gateway hello, received %q", first.Op))
	}
	if err := json.Unmarshal(first.Data, &g.Hello); err != nil {
		return fail(fmt.Errorf("decode gateway hello: %w", err))
	}
	if g.Hello.ProtocolVersion != GatewayProtocolVersion {
		return fail(fmt.Errorf("server protocol version %d is not supported", g.Hello.ProtocolVersion))
	}
	if g.Hello.HeartbeatInterval <= 0 || g.Hello.HeartbeatInterval > 300_000 {
		return fail(fmt.Errorf("server heartbeat interval %dms is invalid", g.Hello.HeartbeatInterval))
	}
	if err := g.SendOperation(ctx, "identify", "", identifyPayload{
		Credential: credential, ProcessID: processID,
		ShardCount: processConfig.ShardCount, ShardIDs: processConfig.ShardIDs,
		ProtocolVersion: GatewayProtocolVersion, Resume: resume,
	}); err != nil {
		return fail(fmt.Errorf("send gateway identify: %w", err))
	}
	for {
		packet, err := g.Read(ctx)
		if err != nil {
			return fail(fmt.Errorf("wait for gateway ready: %w", err))
		}
		switch packet.Op {
		case "error":
			var protocolErr GatewayProtocolError
			if err := json.Unmarshal(packet.Data, &protocolErr); err != nil {
				return fail(fmt.Errorf("decode gateway error: %w", err))
			}
			return fail(&protocolErr)
		case "ready":
			if err := json.Unmarshal(packet.Data, &g.Ready); err != nil {
				return fail(fmt.Errorf("decode gateway ready: %w", err))
			}
			if g.Ready.SessionID == "" || g.Ready.GatewayID == "" ||
				g.Ready.ProcessID != processID || g.Ready.ShardCount != processConfig.ShardCount ||
				len(g.Ready.ShardIDs) != len(processConfig.ShardIDs) ||
				g.Ready.HeartbeatInterval <= 0 || g.Ready.HeartbeatInterval > 300_000 ||
				g.Ready.ProtocolVersion != GatewayProtocolVersion {
				return fail(errors.New("siglobal gateway: server sent an invalid ready packet"))
			}
			for i, shardID := range processConfig.ShardIDs {
				if g.Ready.ShardIDs[i] != shardID {
					return fail(errors.New("siglobal gateway: server changed the process shard assignment"))
				}
			}
			return g, nil
		}
	}
}

func newProcessID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return "proc_" + hex.EncodeToString(raw[:]), nil
}

func resumeProcessID(resume *GatewayResume) string {
	if resume == nil {
		return ""
	}
	return resume.ProcessID
}

// Read receives one text-frame protocol packet.
func (g *GatewayConnection) Read(ctx context.Context) (GatewayPacket, error) {
	var packet GatewayPacket
	kind, data, err := g.conn.Read(ctx)
	if err != nil {
		return packet, err
	}
	if kind != websocket.MessageText {
		return packet, errors.New("siglobal gateway: expected a JSON text frame")
	}
	if err := json.Unmarshal(data, &packet); err != nil {
		return packet, fmt.Errorf("decode gateway packet: %w", err)
	}
	if packet.Op == "" {
		return packet, errors.New("siglobal gateway: packet has no operation")
	}
	if packet.ID != "" && len(packet.ID) > 128 {
		return packet, errors.New("siglobal gateway: packet request ID exceeds 128 characters")
	}
	if packet.Sequence < 0 {
		return packet, errors.New("siglobal gateway: packet sequence must not be negative")
	}
	if len(data) > 1<<20 {
		return packet, errors.New("siglobal gateway: packet exceeds 1 MiB")
	}
	for current := g.sequence.Load(); packet.Sequence > current; current = g.sequence.Load() {
		if g.sequence.CompareAndSwap(current, packet.Sequence) {
			break
		}
	}
	return packet, nil
}

// LastSequence returns the highest server dispatch sequence observed on this connection.
func (g *GatewayConnection) LastSequence() int64 {
	return g.sequence.Load()
}

// SendOperation sends an operation with JSON-encoded data. An empty id gets a
// generated request ID. Pass data from a Discord wrapper after mapping it to
// the documented SiGlobal payload; no wrapper-specific dependency is needed.
func (g *GatewayConnection) SendOperation(ctx context.Context, op, id string, data any) error {
	if strings.TrimSpace(op) == "" {
		return errors.New("siglobal gateway: operation is required")
	}
	if id == "" {
		id = fmt.Sprintf("client-%d", g.nextID.Add(1))
	}
	if len(id) > 128 || strings.ContainsAny(id, " \t\r\n") {
		return errors.New("siglobal gateway: request ID must be 1-128 characters without whitespace")
	}
	payload, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("encode gateway operation: %w", err)
	}
	packet, err := json.Marshal(GatewayPacket{Op: op, ID: id, Data: payload})
	if err != nil {
		return fmt.Errorf("encode gateway packet: %w", err)
	}
	g.writeMu.Lock()
	defer g.writeMu.Unlock()
	if err := g.conn.Write(ctx, websocket.MessageText, packet); err != nil {
		return fmt.Errorf("write gateway packet: %w", err)
	}
	return nil
}

// SendMessageCreate submits a typed message payload using the ownership fence.
func (g *GatewayConnection) SendMessageCreate(ctx context.Context, data MessageCreateData, id string) error {
	return g.SendOperation(ctx, "message_create", id, data)
}

// SendWebhookRegister registers a Discord webhook created by this gateway.
// Read the correlated config_sync or error packet to confirm server validation.
func (g *GatewayConnection) SendWebhookRegister(ctx context.Context, data RegisterWebhookRequest, generation int64, id string) error {
	payload := struct {
		ChannelID           string `json:"channel_id"`
		OwnershipGeneration int64  `json:"ownership_generation"`
		WebhookID           string `json:"webhook_id"`
		Token               string `json:"token"`
	}{
		ChannelID:           data.ChannelID,
		OwnershipGeneration: generation,
		WebhookID:           data.WebhookID,
		Token:               data.Token,
	}
	return g.SendOperation(ctx, "webhook_register", id, payload)
}

// Heartbeat sends a gateway heartbeat using a unique client packet ID.
func (g *GatewayConnection) Heartbeat(ctx context.Context) error {
	return g.SendOperation(ctx, "heartbeat", "", map[string]any{})
}

// Run reads packets, sends heartbeats automatically, and calls handle for each
// packet until the context is cancelled, the connection closes, or handle fails.
// The handler must return promptly; use RunWithContext when it performs work
// that should stop when ctx is cancelled.
func (g *GatewayConnection) Run(ctx context.Context, handle func(GatewayPacket) error) error {
	if handle == nil {
		return errors.New("siglobal gateway: packet handler is required")
	}
	return g.RunWithContext(ctx, func(_ context.Context, packet GatewayPacket) error {
		return handle(packet)
	})
}

// RunWithContext reads packets, sends heartbeats automatically, and calls
// handle with the run context until cancellation, connection closure, or an
// error. Handlers doing blocking work should observe the supplied context.
func (g *GatewayConnection) RunWithContext(ctx context.Context, handle func(context.Context, GatewayPacket) error) error {
	if handle == nil {
		return errors.New("siglobal gateway: packet handler is required")
	}
	interval := g.GatewayHeartbeatPeriod()
	if interval <= 0 {
		return errors.New("siglobal gateway: ready packet has an invalid heartbeat interval")
	}

	type readResult struct {
		packet GatewayPacket
		err    error
	}
	readCtx, cancel := context.WithCancel(ctx)
	packets := make(chan readResult, 1)
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		for {
			packet, err := g.Read(readCtx)
			select {
			case packets <- readResult{packet: packet, err: err}:
			case <-readCtx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	defer func() {
		cancel()
		<-readDone
	}()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := g.Heartbeat(ctx); err != nil {
				return err
			}
		case result := <-packets:
			if result.err != nil {
				return result.err
			}
			func() {
				defer func() {
					if recover() != nil {
						result.err = errors.New("siglobal gateway: packet handler panicked")
					}
				}()
				result.err = handle(ctx, result.packet)
			}()
			if result.err != nil {
				return result.err
			}
		}
	}
}

// Close gracefully closes the gateway connection.
func (g *GatewayConnection) Close() error {
	g.closeOnce.Do(func() {
		g.closeErr = g.conn.Close(websocket.StatusNormalClosure, "client shutdown")
	})
	return g.closeErr
}

// GatewayURL returns the WebSocket endpoint corresponding to an HTTP(S) base URL.
func GatewayURL(baseURL string) (string, error) {
	target, err := url.Parse(strings.TrimRight(strings.TrimSpace(baseURL), "/"))
	if err != nil || target.Host == "" || target.User != nil || (target.Scheme != "http" && target.Scheme != "https") {
		return "", errors.New("siglobal client: BaseURL must be an absolute http or https URL")
	}
	if target.RawQuery != "" || target.Fragment != "" {
		return "", errors.New("siglobal client: BaseURL must not contain a query or fragment")
	}
	if target.Scheme == "https" {
		target.Scheme = "wss"
	} else {
		target.Scheme = "ws"
	}
	target.Path = strings.TrimRight(target.Path, "/") + "/v1/gateway"
	target.RawPath = ""
	return target.String(), nil
}

// GatewayHeartbeatPeriod returns the server-provided heartbeat cadence.
func (g *GatewayConnection) GatewayHeartbeatPeriod() time.Duration {
	return time.Duration(g.Ready.HeartbeatInterval) * time.Millisecond
}
