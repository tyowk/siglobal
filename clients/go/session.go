package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrNotConnected   = errors.New("siglobal session: not connected")
	ErrNotOwned       = errors.New("siglobal session: this gateway does not own the channel")
	ErrNothingToRelay = errors.New("siglobal session: the message has nothing that can be forwarded")
)

const (
	defaultRequestTimeout = 15 * time.Second
	defaultPoolTimeout    = 60 * time.Second
	defaultSyncTimeout    = 15 * time.Second
)

type WebhookCredentials struct {
	ID    string
	Token string
}

type WebhookHandler interface {
	CreateWebhook(ctx context.Context, channelID string, index int) (WebhookCredentials, error)
	DeleteWebhook(ctx context.Context, channelID, webhookID string) error
}

type SessionConfig struct {
	BaseURL           string
	Credential        string // gateway credential (sg_gateway_...) for WebSocket auth
	RESTToken         string // optional REST key (sg_rest_...) for Setup/admin REST calls
	ShardCount        int
	ShardIDs          []int
	Webhooks          WebhookHandler
	HTTPClient        *http.Client
	SyncTimeout       time.Duration
	ReconnectMinDelay time.Duration
	ReconnectMaxDelay time.Duration
}

type GatewayConfigChannel struct {
	ChannelID           string `json:"channel_id"`
	Name                string `json:"name"`
	Status              string `json:"status"`
	Owned               bool   `json:"owned"`
	OwnershipGeneration *int64 `json:"ownership_generation"`
	LeaseExpiresAt      *int64 `json:"lease_expires_at"`
	ActiveWebhooks      int    `json:"active_webhooks"`
}

type GatewayConfigGuild struct {
	GuildID  string                 `json:"guild_id"`
	Name     string                 `json:"name"`
	Status   string                 `json:"status"`
	Channels []GatewayConfigChannel `json:"channels"`
}

type GatewayConfigSync struct {
	Guilds   []GatewayConfigGuild `json:"guilds"`
	Settings struct {
		HeartbeatInterval int64 `json:"heartbeat_interval"`
		WebhookPoolSize   int   `json:"webhook_pool_size"`
	} `json:"settings"`
	Session *GatewaySessionStatus `json:"session,omitempty"`
}

type GatewaySessionStatus struct {
	SessionID        string `json:"session_id"`
	ConnectedAt      int64  `json:"connected_at"`
	LatencyMillis    int64  `json:"latency_ms"`
	MissedHeartbeats int    `json:"missed_heartbeats"`
	Draining         bool   `json:"draining"`
}

type GatewayWebhookRequest struct {
	RequestID           string   `json:"request_id"`
	GuildID             string   `json:"guild_id"`
	ChannelID           string   `json:"channel_id"`
	OwnershipGeneration int64    `json:"ownership_generation"`
	Count               int      `json:"count"`
	BrokenWebhooks      []string `json:"broken_webhooks,omitempty"`
}

type MessageAck struct {
	Accepted        bool   `json:"accepted"`
	GlobalMessageID string `json:"global_message_id"`
	Status          string `json:"status"`
	Duplicate       bool   `json:"duplicate"`
}

type RelayAuthor struct {
	ID         string
	Username   string
	GlobalName *string
	AvatarURL  *string
	Bot        bool
}

type RelayMessage struct {
	ID          string
	GuildID     string
	ChannelID   string
	Author      RelayAuthor
	Content     string
	Attachments []Attachment
	Embeds      []json.RawMessage
	Stickers    []Sticker
	Components  []json.RawMessage
	ReplyTo     string
	CreatedAt   time.Time
}

type SetupOptions struct {
	GuildID        string
	GuildName      string
	ChannelID      string
	ChannelName    string
	GatewayIDs     []string
	WebhookTimeout time.Duration
}

type channelState struct {
	guildID    string
	generation int64
	owned      bool
}

type ownershipEvent struct {
	ChannelID           string `json:"channel_id"`
	GuildID             string `json:"guild_id"`
	OwnershipGeneration int64  `json:"ownership_generation"`
}

type SetupResult struct {
	Channel        Channel
	ActiveWebhooks int
}

type Session struct {
	Client *Client

	cfg    SessionConfig
	nextID atomic.Uint64

	mu             sync.Mutex
	conn           *GatewayConnection
	cancel         context.CancelFunc
	connectCancel  context.CancelFunc
	connectAttempt uint64
	connecting     bool
	connectDone    chan struct{}
	gatewayID      string
	sessionID      string
	processID      string
	sequence       int64
	done           chan struct{}
	err            error
	channels       map[string]channelState
	synced         chan struct{}
	latest         *GatewayConfigSync
	changed        chan struct{}
	pending        map[string]chan GatewayPacket
	inFlight       map[string]struct{}

	onConfig  func(GatewayConfigSync)
	onError   func(error)
	runActive bool
	runStop   chan struct{}
}

func NewSession(cfg SessionConfig) (*Session, error) {
	if cfg.Credential == "" {
		return nil, errors.New("siglobal session: gateway credential is required")
	}
	if cfg.Webhooks == nil {
		return nil, errors.New("siglobal session: Webhooks handler is required")
	}
	if cfg.ReconnectMinDelay <= 0 {
		cfg.ReconnectMinDelay = 500 * time.Millisecond
	}
	if cfg.ReconnectMaxDelay <= 0 {
		cfg.ReconnectMaxDelay = 30 * time.Second
	}
	if cfg.ReconnectMaxDelay < cfg.ReconnectMinDelay {
		return nil, errors.New("siglobal session: ReconnectMaxDelay must be at least ReconnectMinDelay")
	}
	restToken := cfg.RESTToken
	rest, err := NewWithConfig(Config{BaseURL: cfg.BaseURL, Token: restToken, HTTPClient: cfg.HTTPClient})
	if err != nil {
		return nil, err
	}
	processID, err := newProcessID()
	if err != nil {
		return nil, fmt.Errorf("siglobal session: generate process ID: %w", err)
	}
	return &Session{
		Client:    rest,
		cfg:       cfg,
		processID: processID,
		channels:  make(map[string]channelState),
		changed:   make(chan struct{}),
		synced:    make(chan struct{}),
		pending:   make(map[string]chan GatewayPacket),
		inFlight:  make(map[string]struct{}),
	}, nil
}

func (s *Session) OnConfigSync(handler func(GatewayConfigSync)) {
	s.mu.Lock()
	s.onConfig = handler
	s.mu.Unlock()
}

func (s *Session) OnError(handler func(error)) {
	s.mu.Lock()
	s.onError = handler
	s.mu.Unlock()
}

func (s *Session) Connect(ctx context.Context) error {
	s.mu.Lock()
	if s.conn != nil || s.connecting {
		s.mu.Unlock()
		return errors.New("siglobal session: already connected or connecting")
	}
	s.connecting = true
	s.connectAttempt++
	attempt := s.connectAttempt
	connectCtx, connectCancel := context.WithCancel(ctx)
	s.connectCancel = connectCancel
	connectDone := make(chan struct{})
	s.connectDone = connectDone
	var resume *GatewayResume
	if s.sessionID != "" {
		resume = &GatewayResume{SessionID: s.sessionID, ProcessID: s.processID, Sequence: s.sequence}
	}
	s.mu.Unlock()
	defer close(connectDone)

	processConfig := GatewayProcessConfig{ShardCount: s.cfg.ShardCount, ShardIDs: s.cfg.ShardIDs}
	var conn *GatewayConnection
	var err error
	conn, err = s.Client.dialGateway(connectCtx, s.cfg.Credential, s.processID, resume, processConfig)
	connectCancel()
	s.mu.Lock()
	if attempt != s.connectAttempt {
		s.mu.Unlock()
		if conn != nil {
			_ = conn.Close()
		}
		return context.Canceled
	}
	s.connecting = false
	s.connectCancel = nil
	if err != nil {
		s.mu.Unlock()
		return err
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	s.conn = conn
	s.cancel = cancel
	s.done = done
	s.err = nil
	s.sessionID = conn.Ready.SessionID
	s.processID = conn.Ready.ProcessID
	s.gatewayID = conn.Ready.GatewayID
	s.sequence = conn.LastSequence()
	s.synced = make(chan struct{})
	synced := s.synced
	s.mu.Unlock()

	go func() {
		err := conn.RunWithContext(runCtx, func(handlerCtx context.Context, packet GatewayPacket) error {
			s.handle(handlerCtx, packet)
			return nil
		})
		s.finish(err)
		close(done)
	}()

	timeout := s.cfg.SyncTimeout
	if timeout <= 0 {
		timeout = defaultSyncTimeout
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-synced:
		return nil
	case <-done:
		if err := s.Err(); err != nil {
			return err
		}
		return ErrNotConnected
	case <-timer.C:
		_ = s.Close()
		return errors.New("siglobal session: timed out waiting for config_sync")
	case <-ctx.Done():
		_ = s.Close()
		return ctx.Err()
	}
}

// Run connects the session and automatically reconnects with bounded
// exponential backoff and jitter until ctx is cancelled or Close is called.
// Connect remains available for applications that want to own retry policy.
func (s *Session) Run(ctx context.Context) error {
	s.mu.Lock()
	if s.runActive || s.conn != nil || s.connecting {
		s.mu.Unlock()
		return errors.New("siglobal session: already connected, connecting, or running")
	}
	s.runActive = true
	stop := make(chan struct{})
	s.runStop = stop
	minimum, maximum := s.cfg.ReconnectMinDelay, s.cfg.ReconnectMaxDelay
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.runActive = false
		if s.runStop == stop {
			s.runStop = nil
		}
		s.mu.Unlock()
	}()

	attempt := 0
	for {
		if ctx.Err() != nil || sessionRunStopped(stop) {
			return ctx.Err()
		}
		if err := s.Connect(ctx); err != nil {
			if ctx.Err() != nil || sessionRunStopped(stop) {
				return ctx.Err()
			}
			if protocolErr, ok := errors.AsType[*GatewayProtocolError](err); ok {
				switch protocolErr.Code {
				case "UNAUTHORIZED", "FORBIDDEN":
					return err
				case "INVALID_REQUEST":
					s.mu.Lock()
					hasResume := s.sessionID != ""
					if hasResume {
						s.sessionID = ""
						s.sequence = 0
					}
					s.mu.Unlock()
					if !hasResume {
						return err
					}
				}
			}
			s.report(err)
			if !waitForSessionRetry(ctx, stop, sessionRetryDelay(minimum, maximum, attempt)) {
				return ctx.Err()
			}
			if attempt < 30 {
				attempt++
			}
			continue
		}

		attempt = 0
		done := s.Done()
		select {
		case <-ctx.Done():
			if err := s.Close(); err != nil {
				return errors.Join(ctx.Err(), fmt.Errorf("close gateway during session shutdown: %w", err))
			}
			return ctx.Err()
		case <-stop:
			return nil
		case <-done:
			if ctx.Err() != nil || sessionRunStopped(stop) {
				return ctx.Err()
			}
			if err := s.Err(); err != nil {
				s.report(err)
			}
		}
		if !waitForSessionRetry(ctx, stop, sessionRetryDelay(minimum, maximum, attempt)) {
			return ctx.Err()
		}
		if attempt < 30 {
			attempt++
		}
	}
}

func sessionRetryDelay(minimum, maximum time.Duration, attempt int) time.Duration {
	delay := minimum
	for range attempt {
		if delay >= maximum/2 {
			delay = maximum
			break
		}
		delay *= 2
	}
	if delay > maximum {
		delay = maximum
	}
	jitterRange := delay/2 + 1
	return delay/2 + time.Duration(rand.Int64N(int64(jitterRange)))
}

func waitForSessionRetry(ctx context.Context, stop <-chan struct{}, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-stop:
		return false
	case <-timer.C:
		return true
	}
}

func sessionRunStopped(stop <-chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}

func (s *Session) Done() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done == nil {
		closed := make(chan struct{})
		close(closed)
		return closed
	}
	return s.done
}

func (s *Session) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *Session) Close() error {
	s.mu.Lock()
	if s.runStop != nil {
		close(s.runStop)
		s.runStop = nil
	}
	if s.connecting {
		s.connectAttempt++
		s.connecting = false
		connectCancel := s.connectCancel
		connectDone := s.connectDone
		s.connectCancel = nil
		s.mu.Unlock()
		if connectCancel != nil {
			connectCancel()
		}
		if connectDone != nil {
			<-connectDone
		}
		return nil
	}
	cancel := s.cancel
	conn := s.conn
	done := s.done
	s.mu.Unlock()
	if conn == nil {
		return nil
	}
	cancel()
	err := conn.Close()
	<-done
	return err
}

func (s *Session) Owns(channelID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	channel, ok := s.channels[channelID]
	return ok && channel.owned
}

func (s *Session) Setup(ctx context.Context, options SetupOptions) (SetupResult, error) {
	s.mu.Lock()
	conn := s.conn
	s.mu.Unlock()
	if conn == nil {
		return SetupResult{}, ErrNotConnected
	}
	gatewayIDs := options.GatewayIDs
	if len(gatewayIDs) == 0 {
		gatewayIDs = []string{s.gatewayID}
	}
	channel, err := s.Client.RegisterGuildChannel(ctx, RegisterGuildChannelRequest{
		GuildID:     options.GuildID,
		GuildName:   options.GuildName,
		ChannelID:   options.ChannelID,
		ChannelName: options.ChannelName,
		GatewayIDs:  gatewayIDs,
	})
	if err != nil {
		return SetupResult{}, err
	}
	timeout := options.WebhookTimeout
	if timeout <= 0 {
		timeout = defaultPoolTimeout
	}
	active, err := s.waitForPool(ctx, channel.ChannelID, timeout)
	if err != nil {
		return SetupResult{}, err
	}
	return SetupResult{Channel: channel, ActiveWebhooks: active}, nil
}

func (s *Session) Relay(ctx context.Context, message RelayMessage) (MessageAck, error) {
	s.mu.Lock()
	channel, ok := s.channels[message.ChannelID]
	s.mu.Unlock()
	if !ok || !channel.owned || channel.guildID != message.GuildID {
		return MessageAck{}, ErrNotOwned
	}
	message.Content = TruncateContent(message.Content)
	message.Attachments = FilterAttachments(message.Attachments)
	message.Embeds = FilterEmbeds(message.Embeds)
	message.Stickers = FilterStickers(message.Stickers)
	if strings.TrimSpace(message.Content) == "" && len(message.Attachments) == 0 &&
		len(message.Embeds) == 0 && len(message.Stickers) == 0 {
		return MessageAck{}, ErrNothingToRelay
	}
	createdAt := message.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now()
	}
	incoming := GatewayIncomingMessage{
		MessageID: message.ID,
		GuildID:   message.GuildID,
		ChannelID: message.ChannelID,
		Author: GatewayMessageAuthor{
			ID:         message.Author.ID,
			Username:   message.Author.Username,
			GlobalName: message.Author.GlobalName,
			AvatarURL:  message.Author.AvatarURL,
			Bot:        message.Author.Bot,
		},
		Content:     message.Content,
		Attachments: message.Attachments,
		Embeds:      message.Embeds,
		Stickers:    message.Stickers,
		Components:  message.Components,
		Timestamp:   createdAt.Unix(),
	}
	if message.ReplyTo != "" {
		incoming.Reference = &GatewayMessageReference{MessageID: message.ReplyTo}
	}
	packet, err := s.request(ctx, "message_create", "relay-"+message.ID, MessageCreateData{
		OwnershipGeneration: channel.generation,
		Message:             incoming,
	}, "message_ack")
	if err != nil {
		return MessageAck{}, err
	}
	var ack MessageAck
	if err := json.Unmarshal(packet.Data, &ack); err != nil {
		return MessageAck{}, fmt.Errorf("decode message acknowledgement: %w", err)
	}
	return ack, nil
}

func (s *Session) request(ctx context.Context, op, id string, data any, responseOp string) (GatewayPacket, error) {
	if id == "" {
		id = fmt.Sprintf("session-%d", s.nextID.Add(1))
	}
	ctx, cancel := context.WithTimeout(ctx, defaultRequestTimeout)
	defer cancel()

	reply := make(chan GatewayPacket, 1)
	s.mu.Lock()
	conn := s.conn
	done := s.done
	if conn == nil || s.err != nil {
		err := s.err
		s.mu.Unlock()
		if err != nil {
			return GatewayPacket{}, err
		}
		return GatewayPacket{}, ErrNotConnected
	}
	if _, exists := s.pending[id]; exists {
		s.mu.Unlock()
		return GatewayPacket{}, fmt.Errorf("siglobal session: request %q is already in flight", id)
	}
	s.pending[id] = reply
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.pending, id)
		s.mu.Unlock()
	}()

	if err := conn.SendOperation(ctx, op, id, data); err != nil {
		return GatewayPacket{}, err
	}
	select {
	case packet := <-reply:
		if packet.Op == "error" {
			var protocolErr GatewayProtocolError
			if err := json.Unmarshal(packet.Data, &protocolErr); err != nil {
				return GatewayPacket{}, fmt.Errorf("decode gateway error: %w", err)
			}
			return GatewayPacket{}, &protocolErr
		}
		if responseOp != "" && packet.Op != responseOp {
			return GatewayPacket{}, fmt.Errorf("siglobal session: expected %s, received %s", responseOp, packet.Op)
		}
		return packet, nil
	case <-done:
		if err := s.Err(); err != nil {
			return GatewayPacket{}, err
		}
		return GatewayPacket{}, ErrNotConnected
	case <-ctx.Done():
		return GatewayPacket{}, ctx.Err()
	}
}

func (s *Session) handle(ctx context.Context, packet GatewayPacket) {
	s.mu.Lock()
	if packet.Sequence > s.sequence {
		s.sequence = packet.Sequence
	}
	s.mu.Unlock()
	switch packet.Op {
	case "config_sync":
		var config GatewayConfigSync
		if err := json.Unmarshal(packet.Data, &config); err != nil {
			s.report(fmt.Errorf("decode config_sync: %w", err))
		} else {
			s.applyConfig(config)
		}
	case "webhook_create", "webhook_repair":
		var request GatewayWebhookRequest
		if err := json.Unmarshal(packet.Data, &request); err != nil || request.RequestID == "" ||
			request.Count < 1 || request.Count > 15 {
			s.report(errors.New("siglobal session: invalid webhook request"))
			return
		}
		s.startProvisioning(ctx, request)
		return
	case "ownership_granted":
		var event ownershipEvent
		if err := json.Unmarshal(packet.Data, &event); err == nil {
			s.mu.Lock()
			s.channels[event.ChannelID] = channelState{guildID: event.GuildID, generation: event.OwnershipGeneration, owned: true}
			s.mu.Unlock()
		}
		return
	case "ownership_revoked":
		var event ownershipEvent
		if err := json.Unmarshal(packet.Data, &event); err == nil {
			s.mu.Lock()
			if channel, ok := s.channels[event.ChannelID]; ok && channel.owned && channel.generation == event.OwnershipGeneration {
				channel.owned = false
				s.channels[event.ChannelID] = channel
			}
			s.mu.Unlock()
		}
		return
	case "gateway_shutdown":
		s.report(errors.New("siglobal session: gateway shutting down"))
	}
	if packet.ID == "" {
		if packet.Op == "error" {
			var protocolErr GatewayProtocolError
			if json.Unmarshal(packet.Data, &protocolErr) == nil {
				s.report(&protocolErr)
			}
		}
		return
	}
	s.mu.Lock()
	reply, ok := s.pending[packet.ID]
	s.mu.Unlock()
	if ok {
		select {
		case reply <- packet:
		default:
		}
	}
}

func (s *Session) applyConfig(config GatewayConfigSync) {
	channels := make(map[string]channelState)
	for _, guild := range config.Guilds {
		if guild.Status != "ACTIVE" {
			continue
		}
		for _, channel := range guild.Channels {
			if channel.Status != "ACTIVE" && channel.Status != "NEEDS_REPAIR" {
				continue
			}
			state := channelState{guildID: guild.GuildID}
			if channel.Owned && channel.OwnershipGeneration != nil {
				state.owned = true
				state.generation = *channel.OwnershipGeneration
			}
			channels[channel.ChannelID] = state
		}
	}
	s.mu.Lock()
	s.channels = channels
	s.latest = &config
	close(s.changed)
	s.changed = make(chan struct{})
	select {
	case <-s.synced:
	default:
		close(s.synced)
	}
	handler := s.onConfig
	s.mu.Unlock()
	if handler != nil {
		func() {
			defer func() {
				if recover() != nil {
					s.report(errors.New("siglobal session: config handler panicked"))
				}
			}()
			handler(config)
		}()
	}
}

func (s *Session) stillOwns(request GatewayWebhookRequest) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	channel, ok := s.channels[request.ChannelID]
	return ok && channel.owned && channel.guildID == request.GuildID && channel.generation == request.OwnershipGeneration
}

func (s *Session) startProvisioning(ctx context.Context, request GatewayWebhookRequest) {
	s.mu.Lock()
	if _, busy := s.inFlight[request.RequestID]; busy {
		s.mu.Unlock()
		return
	}
	if len(s.inFlight) >= 128 {
		s.mu.Unlock()
		s.report(errors.New("siglobal session: webhook provisioning queue is full"))
		return
	}
	s.inFlight[request.RequestID] = struct{}{}
	s.mu.Unlock()
	go func() {
		defer func() {
			s.mu.Lock()
			delete(s.inFlight, request.RequestID)
			s.mu.Unlock()
		}()
		if err := s.provision(ctx, request); err != nil {
			s.report(err)
		}
	}()
}

func (s *Session) provision(ctx context.Context, request GatewayWebhookRequest) error {
	for index := 1; index <= request.Count; index++ {
		if !s.stillOwns(request) {
			return errors.New("siglobal session: channel ownership changed; wait for ownership to stabilize")
		}
		webhook, err := s.cfg.Webhooks.CreateWebhook(ctx, request.ChannelID, index)
		if err != nil {
			return err
		}
		if webhook.ID == "" || webhook.Token == "" {
			if webhook.ID != "" {
				_ = s.cfg.Webhooks.DeleteWebhook(ctx, request.ChannelID, webhook.ID)
			}
			return errors.New("siglobal session: webhook handler returned no ID or token")
		}
		if !s.stillOwns(request) {
			if err := s.cfg.Webhooks.DeleteWebhook(ctx, request.ChannelID, webhook.ID); err != nil {
				return err
			}
			return errors.New("siglobal session: channel ownership changed while creating webhooks")
		}
		_, err = s.request(ctx, "webhook_register", "", struct {
			ChannelID           string `json:"channel_id"`
			OwnershipGeneration int64  `json:"ownership_generation"`
			WebhookID           string `json:"webhook_id"`
			Token               string `json:"token"`
		}{request.ChannelID, request.OwnershipGeneration, webhook.ID, webhook.Token}, "config_sync")
		if err != nil {
			if _, ok := errors.AsType[*GatewayProtocolError](err); ok {
				if cleanup := s.cfg.Webhooks.DeleteWebhook(ctx, request.ChannelID, webhook.ID); cleanup != nil {
					return errors.Join(err, cleanup)
				}
			}
			return err
		}
	}
	return nil
}

func (s *Session) waitForPool(ctx context.Context, channelID string, timeout time.Duration) (int, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		s.mu.Lock()
		latest := s.latest
		changed := s.changed
		done := s.done
		s.mu.Unlock()
		if latest != nil && latest.Settings.WebhookPoolSize > 0 {
			for _, guild := range latest.Guilds {
				for _, channel := range guild.Channels {
					if channel.ChannelID == channelID && channel.Status == "ACTIVE" &&
						channel.ActiveWebhooks >= latest.Settings.WebhookPoolSize {
						return channel.ActiveWebhooks, nil
					}
				}
			}
		}
		select {
		case <-changed:
		case <-done:
			if err := s.Err(); err != nil {
				return 0, err
			}
			return 0, ErrNotConnected
		case <-timer.C:
			return 0, fmt.Errorf("siglobal session: webhook pool for channel %s was not ready in %s", channelID, timeout)
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

func (s *Session) report(err error) {
	s.mu.Lock()
	handler := s.onError
	s.mu.Unlock()
	if handler != nil {
		func() {
			defer func() {
				if recover() != nil {
					fmt.Println("siglobal session: error handler panicked")
				}
			}()
			handler(err)
		}()
	}
}

func (s *Session) finish(err error) {
	if err == nil || errors.Is(err, context.Canceled) {
		err = ErrNotConnected
	}
	s.mu.Lock()
	s.err = err
	s.conn = nil
	s.cancel = nil
	s.done = nil
	s.channels = make(map[string]channelState)
	s.latest = nil
	for id, ch := range s.pending {
		select {
		case ch <- GatewayPacket{Op: "error", ID: id, Data: json.RawMessage(`{"code":"INTERNAL_ERROR","message":"gateway connection closed"}`)}:
		default:
		}
		delete(s.pending, id)
	}
	s.mu.Unlock()
}
