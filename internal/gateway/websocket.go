package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/api/responses"
	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/ratelimit"
	"github.com/tyowk/siglobal/internal/requestctx"
)

// Config holds the hub's timing and size limits. Zero values get defaults.
type Config struct {
	HeartbeatInterval      time.Duration
	HeartbeatTimeout       time.Duration
	OwnershipLease         time.Duration
	ResumeWindow           time.Duration
	IdentifyTimeout        time.Duration
	MonitorInterval        time.Duration
	WriteTimeout           time.Duration
	MaxPacketBytes         int64
	WebhookPoolSize        int
	CacheMaxEntries        int
	ConnectBurst           int
	ConnectWindow          time.Duration
	MaxProcessesPerGateway int
	MaxConnections         int
}

func (c *Config) applyDefaults() {
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&c.HeartbeatInterval, 30*time.Second)
	def(&c.HeartbeatTimeout, 90*time.Second)
	def(&c.OwnershipLease, 90*time.Second)
	def(&c.ResumeWindow, 6*time.Hour)
	def(&c.IdentifyTimeout, 10*time.Second)
	def(&c.MonitorInterval, 5*time.Second)
	def(&c.WriteTimeout, 10*time.Second)
	if c.MaxPacketBytes <= 0 {
		c.MaxPacketBytes = 256 * 1024
	}
	if c.WebhookPoolSize <= 0 {
		c.WebhookPoolSize = 3
	}
	if c.CacheMaxEntries <= 0 {
		c.CacheMaxEntries = 50000
	}
	if c.ConnectBurst <= 0 {
		c.ConnectBurst = 20
	}
	if c.ConnectWindow <= 0 {
		c.ConnectWindow = time.Minute
	}
	if c.MaxProcessesPerGateway <= 0 {
		c.MaxProcessesPerGateway = 100
	}
	if c.MaxConnections <= 0 {
		c.MaxConnections = 1000
	}
}

// GatewayAuthenticator verifies a gateway-associated API key.
type GatewayAuthenticator interface {
	AuthenticateGatewayAPIKey(ctx context.Context, apiKey string) (*auth.Gateway, error)
}

// Handler processes one client packet after identify. Return a *HandlerError
// to choose the error code sent to the client; any other error is reported
// generically and logged.
type Handler func(ctx context.Context, s *Session, p Packet) error

type Metrics interface {
	Inc(string)
}

type resumeState struct {
	gatewayID  string
	processID  string
	sessionID  string
	shardCount int
	shardIDs   []int
	lastSeq    int64
	expires    time.Time
}

// Hub accepts gateway connections and owns the live sessions.
type Hub struct {
	cfg            Config
	db             *database.DB
	auth           GatewayAuthenticator
	throttle       *auth.Throttle
	connectLimiter *ratelimit.Limiter
	own            *Ownership
	store          sessionStore
	log            zerolog.Logger
	now            func() time.Time

	baseCtx    context.Context
	baseCancel context.CancelFunc

	stateMu           sync.Mutex
	mu                sync.Mutex
	sessions          map[string]map[string]*Session // gateway ID -> process ID -> live session
	resumable         map[string]resumeState
	handlers          map[string]Handler
	shuttingDown      bool
	onOwnership       func(ctx context.Context)
	ownershipHookWake chan struct{}
	ownershipHookDone chan struct{}
	ownershipHookOnce sync.Once
	metrics           Metrics

	wg          sync.WaitGroup
	monitorStop context.CancelFunc
	monitorDone chan struct{}
}

// NewHub creates a hub. throttle may be nil.
func NewHub(db *database.DB, authn GatewayAuthenticator, throttle *auth.Throttle, cfg Config, log zerolog.Logger) *Hub {
	cfg.applyDefaults()
	base, cancel := context.WithCancel(context.Background())
	h := &Hub{
		cfg:               cfg,
		db:                db,
		auth:              authn,
		throttle:          throttle,
		connectLimiter:    ratelimit.New(cfg.CacheMaxEntries, time.Hour),
		own:               NewOwnership(db, cfg.OwnershipLease),
		store:             sessionStore{db: db},
		log:               log,
		now:               time.Now,
		baseCtx:           base,
		baseCancel:        cancel,
		sessions:          make(map[string]map[string]*Session),
		resumable:         make(map[string]resumeState),
		handlers:          make(map[string]Handler),
		ownershipHookWake: make(chan struct{}, 1),
	}
	h.Register(OpHeartbeat, h.handleHeartbeat)
	h.Register(OpGatewayStatus, h.handleStatus)
	return h
}

// SetClock replaces the clock (tests).
func (h *Hub) SetClock(now func() time.Time) {
	h.now = now
	h.own.now = now
}

// Register installs the handler for a client operation. Later phases register
// message, webhook and guild operations here. Call before serving.
func (h *Hub) Register(op string, fn Handler) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.handlers[op] = fn
}

// Ownership exposes the ownership manager for event validation.
func (h *Hub) Ownership() *Ownership { return h.own }

func (h *Hub) logErr(op string, s *Session, err error) {
	h.log.Error().
		Str("component", "gateway").Str("operation", op).
		Str("gateway_id", s.GatewayID).Str("session_id", s.ID).
		Str("result", "error").Str("error_code", string(apierrors.InternalError)).
		Err(err).Msg("gateway operation failed")
}

// Start recovers sessions left over from a previous process and starts the
// background monitor.
func (h *Hub) Start(ctx context.Context) error {
	n, err := h.store.disconnectAll(ctx, h.now().Unix())
	if err != nil {
		return err
	}
	if n > 0 {
		h.log.Info().Str("component", "gateway").Str("operation", "recover_sessions").Int64("sessions", n).
			Msg("marked sessions from a previous run as disconnected")
	}
	mctx, cancel := context.WithCancel(h.baseCtx)
	h.monitorStop = cancel
	h.monitorDone = make(chan struct{})
	go func() {
		defer close(h.monitorDone)
		t := time.NewTicker(h.cfg.MonitorInterval)
		defer t.Stop()
		for {
			select {
			case <-mctx.Done():
				return
			case <-t.C:
				h.tick(mctx)
			}
		}
	}()
	return nil
}

// tick is one monitor pass: detect dead and revoked gateways, fail channels
// over, expire stale resume state.
func (h *Hub) tick(ctx context.Context) {
	h.checkHeartbeats(h.now())
	h.checkRevoked(ctx)
	h.reconcile(ctx)
	h.pruneResumable(h.now())
}

func (h *Hub) reconcile(ctx context.Context) {
	h.stateMu.Lock()
	defer h.stateMu.Unlock()
	h.reconcileLocked(ctx)
}

func (h *Hub) reconcileLocked(ctx context.Context) {
	changes, err := h.own.ReconcileProcesses(ctx, h.connectedProcesses())
	if err != nil {
		h.log.Error().Str("component", "gateway").Str("operation", "reconcile_ownership").Str("result", "error").Err(err).Msg("ownership reconcile failed")
		return
	}
	h.applyChanges(changes, "")
}

func (h *Hub) checkRevoked(ctx context.Context) {
	sessions := h.snapshotSessions()
	ids := make([]string, 0, len(sessions))
	seen := make(map[string]struct{}, len(sessions))
	for _, s := range sessions {
		if _, ok := seen[s.GatewayID]; !ok {
			seen[s.GatewayID] = struct{}{}
			ids = append(ids, s.GatewayID)
		}
	}
	inactive, err := h.store.inactiveGateways(ctx, ids)
	if err != nil {
		h.log.Error().Str("component", "gateway").Str("operation", "check_revoked").Err(err).Msg("could not check gateway status")
		return
	}
	toRevoke := make(map[string]struct{}, len(inactive))
	for _, id := range inactive {
		toRevoke[id] = struct{}{}
	}
	keyToGateway := make(map[int64]string)
	keyIDs := make([]int64, 0)
	for _, s := range sessions {
		if s.APIKeyID == 0 {
			continue
		}
		if _, ok := keyToGateway[s.APIKeyID]; !ok {
			keyToGateway[s.APIKeyID] = s.GatewayID
			keyIDs = append(keyIDs, s.APIKeyID)
		}
	}
	inactiveKeys, err := h.store.inactiveAPIKeys(ctx, keyIDs, h.now().Unix())
	if err != nil {
		h.log.Error().Str("component", "gateway").Str("operation", "check_revoked_api_keys").Err(err).Msg("could not check gateway API-key status")
		return
	}
	for _, keyID := range inactiveKeys {
		toRevoke[keyToGateway[keyID]] = struct{}{}
	}
	for id := range toRevoke {
		h.RevokeGateway(ctx, id)
	}
}

// RevokeGateway disconnects the gateway's live session and hands its channels
// to other gateways. The database must already show the gateway as revoked.
func (h *Hub) RevokeGateway(ctx context.Context, gatewayID string) {
	h.stateMu.Lock()
	defer h.stateMu.Unlock()

	h.mu.Lock()
	sessions := h.sessions[gatewayID]
	h.mu.Unlock()
	for _, s := range sessions {
		s.resumable.Store(false)
		s.close(CloseGatewayRevoked, "credential revoked")
	}
	if _, err := h.own.Release(ctx, gatewayID); err != nil {
		h.log.Error().Str("component", "gateway").Str("operation", "release_ownership").Str("gateway_id", gatewayID).Err(err).Msg("release failed")
		return
	}
	changes, err := h.own.ReconcileProcesses(ctx, h.connectedProcessesExcluding(gatewayID))
	if err != nil {
		h.log.Error().Str("component", "gateway").Str("operation", "reconcile_ownership").Err(err).Msg("ownership reconcile failed")
		return
	}
	h.applyChanges(changes, gatewayID)
}

// snapshotSessions returns the live sessions.
func (h *Hub) snapshotSessions() []*Session {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]*Session, 0)
	for _, processes := range h.sessions {
		for _, s := range processes {
			out = append(out, s)
		}
	}
	return out
}

func (h *Hub) gatewaySessions(gatewayID string) []*Session {
	h.mu.Lock()
	defer h.mu.Unlock()
	processes := h.sessions[gatewayID]
	out := make([]*Session, 0, len(processes))
	for _, s := range processes {
		out = append(out, s)
	}
	return out
}

func (h *Hub) validateProcessAssignmentLocked(s *Session) error {
	liveCount := 0
	globalLiveCount := 0
	for gatewayID, processes := range h.sessions {
		for _, existing := range processes {
			if existing.isClosed() || (gatewayID == s.GatewayID && existing.ProcessID == s.ProcessID) {
				continue
			}
			globalLiveCount++
			if gatewayID != s.GatewayID {
				continue
			}
			liveCount++
			if existing.ShardCount != s.ShardCount {
				return errors.New("all processes for a gateway must use the same shard_count")
			}
			for _, shardID := range s.ShardIDs {
				if existing.ownsShard(shardID) {
					return fmt.Errorf("shard %d is already assigned to another process", shardID)
				}
			}
		}
	}
	if globalLiveCount >= h.cfg.MaxConnections {
		return fmt.Errorf("server already has the maximum of %d gateway connections", h.cfg.MaxConnections)
	}
	if liveCount >= h.cfg.MaxProcessesPerGateway {
		return fmt.Errorf("gateway already has the maximum of %d connected processes", h.cfg.MaxProcessesPerGateway)
	}
	return nil
}

func shardForGuild(guildID string, shardCount int) int {
	if shardCount <= 1 {
		return 0
	}
	guildIDValue, err := strconv.ParseUint(guildID, 10, 64)
	if err != nil {
		return -1
	}
	return int((guildIDValue >> 22) % uint64(shardCount))
}

func guildIDFromData(data any) string {
	raw, err := json.Marshal(data)
	if err != nil {
		return ""
	}
	var payload struct {
		GuildID string `json:"guild_id"`
	}
	if json.Unmarshal(raw, &payload) != nil {
		return ""
	}
	return payload.GuildID
}

// connectedProcesses returns live, heartbeating process shard assignments.
func (h *Hub) connectedProcesses() map[string][]ProcessAssignment {
	return h.connectedProcessesExcluding("")
}

func (h *Hub) connectedProcessesExcluding(exclude string) map[string][]ProcessAssignment {
	now := h.now()
	out := map[string][]ProcessAssignment{}
	for _, s := range h.snapshotSessions() {
		if s.GatewayID == exclude || s.draining.Load() || s.isClosed() {
			continue
		}
		if now.Sub(time.Unix(0, s.lastHeartbeat.Load())) > h.cfg.HeartbeatTimeout {
			continue
		}
		out[s.GatewayID] = append(out[s.GatewayID], ProcessAssignment{
			ShardCount: s.ShardCount,
			ShardIDs:   append([]int(nil), s.ShardIDs...),
		})
	}
	return out
}

// SetOwnershipHook registers fn to run after ownership changes, so webhook
// pools of newly owned channels are checked promptly.
func (h *Hub) SetOwnershipHook(fn func(ctx context.Context)) {
	h.mu.Lock()
	h.onOwnership = fn
	h.mu.Unlock()
	if fn != nil {
		h.ownershipHookOnce.Do(func() {
			h.ownershipHookDone = make(chan struct{})
			go h.runOwnershipHook()
		})
	}
}

func (h *Hub) runOwnershipHook() {
	defer close(h.ownershipHookDone)
	for {
		select {
		case <-h.baseCtx.Done():
			return
		case <-h.ownershipHookWake:
			h.mu.Lock()
			hook := h.onOwnership
			h.mu.Unlock()
			if hook != nil {
				hook(h.baseCtx)
			}
		}
	}
}

// SetMetrics installs the process metrics registry.
func (h *Hub) SetMetrics(metrics Metrics) {
	h.metrics = metrics
}

// SendToGateway sends an event to the gateway's live session, reporting
// whether there was one.
func (h *Hub) SendToGateway(gatewayID, op string, data any) bool {
	sessions := h.gatewaySessions(gatewayID)
	if len(sessions) == 0 {
		return false
	}
	guildID := guildIDFromData(data)
	sent := false
	for _, s := range sessions {
		if s.isClosed() || (guildID != "" && !s.ownsShard(shardForGuild(guildID, s.ShardCount))) {
			continue
		}
		sent = s.send(op, "", data, true) || sent
	}
	return sent
}

// SyncGateway sends the gateway a fresh config_sync.
func (h *Hub) SyncGateway(ctx context.Context, gatewayID string) bool {
	return h.pushConfig(ctx, gatewayID, "")
}

// pushChannelConfigs refreshes every gateway serving channelID after a
// webhook change. The requester gets the correlated reply; its peers get an
// unsolicited config_sync with the same authoritative webhook count.
func (h *Hub) pushChannelConfigs(ctx context.Context, channelID string, requester *Session, requestID string) {
	rows, err := h.db.Reader.QueryContext(ctx, `
		SELECT DISTINCT a.gateway_id
		FROM gateway_associations a
		JOIN channels c ON c.guild_id = a.guild_id
		WHERE c.channel_id = ? AND a.association_status = 'ACTIVE'
		  AND (a.channel_id IS NULL OR a.channel_id = ?)
		ORDER BY a.gateway_id`, channelID, channelID)
	if err != nil {
		h.log.Error().Err(err).Str("component", "gateway").Str("operation", "webhook.config_sync").
			Str("channel_id", channelID).Msg("could not load channel gateway associations")
		h.pushConfigForProcess(ctx, requester.GatewayID, requestID, requester.ProcessID)
		return
	}
	var (
		gatewayIDs     []string
		requesterFound bool
	)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			h.log.Error().Err(err).Str("component", "gateway").Str("operation", "webhook.config_sync").
				Str("channel_id", channelID).Msg("could not read channel gateway associations")
			h.pushConfigForProcess(ctx, requester.GatewayID, requestID, requester.ProcessID)
			return
		}
		gatewayIDs = append(gatewayIDs, id)
		requesterFound = requesterFound || id == requester.GatewayID
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		h.log.Error().Err(err).Str("component", "gateway").Str("operation", "webhook.config_sync").
			Str("channel_id", channelID).Msg("could not read channel gateway associations")
		h.pushConfigForProcess(ctx, requester.GatewayID, requestID, requester.ProcessID)
		return
	}
	_ = rows.Close()
	for _, id := range gatewayIDs {
		if id == requester.GatewayID {
			h.pushConfigForProcess(ctx, id, requestID, requester.ProcessID)
		} else {
			h.pushConfig(ctx, id, "")
		}
	}
	if !requesterFound {
		h.pushConfigForProcess(ctx, requester.GatewayID, requestID, requester.ProcessID)
	}
}

func (h *Hub) pushConfigForProcess(ctx context.Context, gatewayID, id, processID string) bool {
	h.stateMu.Lock()
	defer h.stateMu.Unlock()
	return h.pushConfigForProcessLocked(ctx, gatewayID, id, processID)
}

// applyChanges tells gateways about ownership transfers. Notifications to the
// gateway named by skip are omitted because it learns the state another way.
func (h *Hub) applyChanges(changes []Change, skip string) {
	if len(changes) > 0 {
		h.mu.Lock()
		hasHook := h.onOwnership != nil
		h.mu.Unlock()
		if hasHook {
			select {
			case h.ownershipHookWake <- struct{}{}:
			default:
			}
		}
	}
	for _, ch := range changes {
		if ch.From != "" && ch.From != ch.To && h.metrics != nil {
			h.metrics.Inc("gateway_failovers_total")
		}
		if ch.From != "" && ch.From != ch.To && ch.From != skip {
			h.notify(ch.From, OpOwnershipRevoked, ownershipEvent{
				ChannelID: ch.ChannelID, GuildID: ch.GuildID, Generation: ch.PrevGeneration, Reason: "ownership_expired",
			})
		}
		if ch.To != skip {
			h.notify(ch.To, OpOwnershipGranted, ownershipEvent{
				ChannelID: ch.ChannelID, GuildID: ch.GuildID, Generation: ch.Generation, LeaseExpiresAt: ch.LeaseExpiresAt,
			})
		}
		h.log.Info().
			Str("component", "gateway").Str("operation", "ownership_changed").
			Str("channel_id", ch.ChannelID).Str("from", ch.From).Str("to", ch.To).
			Int64("generation", ch.Generation).Str("result", "ok").
			Msg("channel ownership changed")
	}
}

func (h *Hub) notify(gatewayID, op string, data any) {
	guildID := guildIDFromData(data)
	for _, s := range h.gatewaySessions(gatewayID) {
		if guildID != "" && !s.ownsShard(shardForGuild(guildID, s.ShardCount)) {
			continue
		}
		s.send(op, "", data, true)
	}
}

// SessionInfo describes the live session of a gateway, if any.
func (h *Hub) SessionInfo(gatewayID string) (SessionInfo, bool) {
	sessions := h.SessionInfos(gatewayID)
	if len(sessions) > 0 {
		return sessions[0], true
	}
	return SessionInfo{}, false
}

// SessionInfos returns the live process sessions belonging to a logical gateway.
func (h *Hub) SessionInfos(gatewayID string) []SessionInfo {
	live := h.gatewaySessions(gatewayID)
	out := make([]SessionInfo, 0, len(live))
	for _, s := range live {
		if !s.isClosed() {
			out = append(out, s.info(h.now(), h.cfg.HeartbeatInterval))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ProcessID < out[j].ProcessID })
	return out
}

// register replaces only an older connection for the same process.
func (h *Hub) register(s *Session) error {
	h.mu.Lock()
	if err := h.validateProcessAssignmentLocked(s); err != nil {
		h.mu.Unlock()
		return err
	}
	processes := h.sessions[s.GatewayID]
	if processes == nil {
		processes = make(map[string]*Session)
		h.sessions[s.GatewayID] = processes
	}
	old := processes[s.ProcessID]
	processes[s.ProcessID] = s
	h.mu.Unlock()
	if old != nil && old != s {
		old.close(CloseSessionReplaced, "process session replaced by a new connection")
	}
	return nil
}

// unregister removes s and remembers it for resumption after persistence has
// recorded the disconnect.
func (h *Hub) unregister(s *Session, resumable bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	processes := h.sessions[s.GatewayID]
	if processes[s.ProcessID] != s {
		return
	}
	delete(processes, s.ProcessID)
	if len(processes) == 0 {
		delete(h.sessions, s.GatewayID)
	}
	if resumable && s.ID != "" && s.resumable.Load() && !h.shuttingDown {
		now := h.now()
		for id, rs := range h.resumable {
			if !now.Before(rs.expires) {
				delete(h.resumable, id)
			}
		}
		if _, exists := h.resumable[s.ID]; !exists && len(h.resumable) >= h.cfg.CacheMaxEntries {
			var oldestID string
			var earliest time.Time
			for id, rs := range h.resumable {
				if oldestID == "" || rs.expires.Before(earliest) {
					oldestID, earliest = id, rs.expires
				}
			}
			delete(h.resumable, oldestID)
		}
		h.resumable[s.ID] = resumeState{
			gatewayID: s.GatewayID, processID: s.ProcessID, sessionID: s.ID,
			shardCount: s.ShardCount, shardIDs: append([]int(nil), s.ShardIDs...), lastSeq: s.lastSequence(),
			expires: now.Add(h.cfg.ResumeWindow),
		}
	}
}

func (h *Hub) takeResumable(sessionID, gatewayID, processID string, clientSeq int64) (resumeState, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	rs, ok := h.resumable[sessionID]
	if !ok {
		return resumeState{}, false
	}
	if rs.gatewayID != gatewayID || rs.processID != processID || !h.now().Before(rs.expires) || clientSeq < 0 || clientSeq > rs.lastSeq {
		return resumeState{}, false
	}
	delete(h.resumable, sessionID)
	return rs, true
}

func (h *Hub) pruneResumable(now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for id, rs := range h.resumable {
		if !now.Before(rs.expires) {
			delete(h.resumable, id)
		}
	}
}

// startSession runs after a successful identify.
func (h *Hub) startSession(ctx context.Context, s *Session, p Packet, d *identifyData) bool {
	resumed := false
	if d.Resume != nil {
		if rs, ok := h.takeResumable(d.Resume.SessionID, s.GatewayID, d.ProcessID, d.Resume.Sequence); ok &&
			rs.shardCount == s.ShardCount && equalShardIDs(rs.shardIDs, s.ShardIDs) {
			s.ID, s.ProcessID, resumed = rs.sessionID, rs.processID, true
			s.sendMu.Lock()
			s.seq = rs.lastSeq
			s.sendMu.Unlock()
		}
	}
	if d.Resume != nil && h.metrics != nil {
		if resumed {
			h.metrics.Inc("gateway_resume_success_total")
		} else {
			h.metrics.Inc("gateway_resume_failure_total")
		}
	}
	if !resumed {
		id, err := newSessionID()
		if err != nil {
			h.logErr("identify", s, err)
			s.sendError(p.ID, apierrors.InternalError, "internal server error")
			s.close(int(websocket.StatusInternalError), "internal error")
			return false
		}
		s.ID = id
		s.ProcessID = d.ProcessID
	}

	now := h.now()
	s.ConnectedAt = now
	s.lastHeartbeat.Store(now.UnixNano())

	var err error
	if resumed {
		var existed bool
		if existed, err = h.store.reopen(ctx, s.ID, s.GatewayID, s.ProcessID, s.ShardCount, s.ShardIDs, now.Unix()); err == nil && !existed {
			err = h.store.create(ctx, s.ID, s.GatewayID, s.ProcessID, s.ShardCount, s.ShardIDs, now.Unix())
		}
	} else {
		err = h.store.create(ctx, s.ID, s.GatewayID, s.ProcessID, s.ShardCount, s.ShardIDs, now.Unix())
	}
	if err != nil {
		h.logErr("identify", s, err)
		s.sendError(p.ID, apierrors.InternalError, "internal server error")
		s.close(int(websocket.StatusInternalError), "internal error")
		return false
	}
	if err := h.register(s); err != nil {
		_ = h.store.markDisconnected(ctx, s.ID, now.Unix())
		s.sendError(p.ID, apierrors.InvalidRequest, err.Error())
		s.close(CloseInvalidPacket, "invalid process assignment")
		return false
	}

	s.send(OpReady, p.ID, readyData{
		SessionID: s.ID, GatewayID: s.GatewayID, ProcessID: s.ProcessID,
		ShardCount: s.ShardCount, ShardIDs: append([]int(nil), s.ShardIDs...),
		HeartbeatInterval: h.cfg.HeartbeatInterval.Milliseconds(),
		ServerTime:        now.Unix(), ProtocolVersion: ProtocolVersion, Resumed: resumed,
	}, true)
	if h.metrics != nil {
		h.metrics.Inc("gateway_connections_total")
	}

	// Ownership revalidation: the gateway never assumes what it owns. Claim
	// whatever is ownerless, then tell it the authoritative state.
	h.stateMu.Lock()
	defer h.stateMu.Unlock()
	h.reconcileForLocked(ctx, s.GatewayID)
	cfg, err := h.buildConfig(ctx, s.GatewayID)
	if err != nil {
		h.logErr("config_sync", s, err)
		s.sendError(p.ID, apierrors.InternalError, "internal server error")
		s.close(int(websocket.StatusInternalError), "internal error")
		return false
	}
	s.send(OpConfigSync, "", configForSession(cfg, s), true)

	h.log.Info().
		Str("component", "gateway").Str("operation", "session_started").
		Str("gateway_id", s.GatewayID).Str("session_id", s.ID).Str("request_id", s.RequestID).
		Bool("resumed", resumed).Str("result", "ok").Msg("gateway session started")
	return true
}

func equalShardIDs(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (h *Hub) reconcileForLocked(ctx context.Context, gatewayID string) {
	changes, err := h.own.ReconcileProcesses(ctx, h.connectedProcesses())
	if err != nil {
		h.log.Error().Str("component", "gateway").Str("operation", "reconcile_ownership").Str("result", "error").Err(err).Msg("ownership reconcile failed")
		return
	}
	h.applyChanges(changes, gatewayID)
}

// handleStatus answers gateway_status with a fresh config_sync that also
// carries session details. {"release_ownership": true} hands every channel to
// other gateways and marks all processes in this logical gateway as draining.
func (h *Hub) handleStatus(ctx context.Context, s *Session, p Packet) error {
	h.stateMu.Lock()
	defer h.stateMu.Unlock()

	var req struct {
		ReleaseOwnership bool `json:"release_ownership"`
	}
	if len(p.Data) > 0 {
		if err := decodeStrict(p.Data, &req); err != nil {
			return &HandlerError{Code: apierrors.InvalidRequest, Message: "gateway_status payload is invalid"}
		}
	}
	processes := h.gatewaySessions(s.GatewayID)
	if req.ReleaseOwnership {
		for _, process := range processes {
			process.draining.Store(true)
		}
		released, err := h.own.Release(ctx, s.GatewayID)
		if err != nil {
			return err
		}
		for _, oc := range released {
			h.notify(s.GatewayID, OpOwnershipRevoked, ownershipEvent{
				ChannelID: oc.ChannelID, GuildID: oc.GuildID, Generation: oc.Generation, Reason: "released",
			})
		}
		changes, err := h.own.ReconcileProcesses(ctx, h.connectedProcesses())
		if err != nil {
			return err
		}
		h.applyChanges(changes, s.GatewayID)
	}
	cfg, err := h.buildConfig(ctx, s.GatewayID)
	if err != nil {
		return err
	}
	if !req.ReleaseOwnership {
		processes = []*Session{s}
	}
	for _, process := range processes {
		info := process.info(h.now(), h.cfg.HeartbeatInterval)
		processConfig := configForSession(cfg, process)
		processConfig.Session = &sessionStatus{
			SessionID: info.SessionID, ConnectedAt: info.ConnectedAt.Unix(), LatencyMillis: info.LatencyMillis,
			MissedHeartbeats: info.Missed, Draining: process.draining.Load(),
		}
		replyID := ""
		if process == s {
			replyID = p.ID
		}
		process.send(OpConfigSync, replyID, processConfig, true)
	}
	return nil
}

// Shutdown tells every gateway to reconnect, closes the sessions and waits for
// them to finish. Leases are left to expire so a restart does not reshuffle
// channels.
func (h *Hub) Shutdown(ctx context.Context) error {
	h.mu.Lock()
	h.shuttingDown = true
	h.mu.Unlock()

	if h.monitorStop != nil {
		h.monitorStop()
		<-h.monitorDone
	}
	for _, s := range h.snapshotSessions() {
		s.send(OpGatewayShutdown, "", shutdownData{Reason: "server shutting down", Reconnect: true}, true)
		s.close(int(websocket.StatusGoingAway), "server shutting down")
	}

	done := make(chan struct{})
	go func() { h.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		h.baseCancel()
		return ctx.Err()
	}
	h.baseCancel()
	if h.ownershipHookDone != nil {
		select {
		case <-h.ownershipHookDone:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// ServeHTTP upgrades the request and runs the session until it ends.
func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if origin := r.Header.Get("Origin"); origin != "" {
		u, err := url.Parse(origin)
		expectedHTTP := "http://" + r.Host
		expectedHTTPS := "https://" + r.Host
		if err != nil || u.Host == "" || (origin != expectedHTTP && origin != expectedHTTPS) {
			http.Error(w, "gateway origin not allowed", http.StatusForbidden)
			return
		}
	}
	h.mu.Lock()
	if h.shuttingDown {
		h.mu.Unlock()
		responses.Error(w, r, apierrors.ServiceUnavailable, "server is shutting down")
		return
	}
	h.wg.Add(1)
	h.mu.Unlock()
	defer h.wg.Done()

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{CompressionMode: websocket.CompressionDisabled})
	if err != nil {
		return // Accept has already written the HTTP error response
	}
	conn.SetReadLimit(h.cfg.MaxPacketBytes)

	s := newSession(h, conn)
	s.RequestID = requestctx.RequestID(r.Context())
	s.ClientIP = requestctx.ClientIP(r.Context())
	if s.ClientIP == "" {
		s.ClientIP, _, _ = net.SplitHostPort(r.RemoteAddr)
	}

	ctx, cancel := context.WithCancel(h.baseCtx)
	defer cancel()
	go s.writeLoop(ctx)

	s.send(OpHello, "hello", helloData{HeartbeatInterval: h.cfg.HeartbeatInterval.Milliseconds(), ProtocolVersion: ProtocolVersion}, false)

	if h.handshake(ctx, s) {
		go s.pingLoop(ctx)
		h.readLoop(ctx, s)
	}

	s.close(int(websocket.StatusNormalClosure), "")
	<-s.writerDone
	h.finish(s)
}

// handshake reads and processes the identify packet. The identify deadline is
// enforced with a timer that closes the session rather than a read deadline,
// because a cancelled read tears the connection down without a close frame.
func (h *Hub) handshake(ctx context.Context, s *Session) bool {
	timer := time.AfterFunc(h.cfg.IdentifyTimeout, func() { s.close(CloseNotIdentified, "identify timeout") })
	typ, data, err := s.conn.Read(ctx)
	timer.Stop()
	if err != nil {
		s.close(CloseNotIdentified, "identify required")
		return false
	}
	if typ != websocket.MessageText {
		s.close(int(websocket.StatusUnsupportedData), "text frames only")
		return false
	}
	p, err := decodePacket(data)
	if err != nil {
		s.sendError("", apierrors.InvalidRequest, "malformed packet")
		s.close(CloseInvalidPacket, "malformed packet")
		return false
	}
	if p.Op != OpIdentify {
		s.sendError(p.ID, apierrors.Unauthorized, "identify first")
		s.close(CloseNotIdentified, "identify required")
		return false
	}
	return h.identify(ctx, s, p)
}

func (h *Hub) readLoop(ctx context.Context, s *Session) {
	for {
		typ, data, err := s.conn.Read(ctx)
		if err != nil {
			return
		}
		if typ != websocket.MessageText {
			s.close(int(websocket.StatusUnsupportedData), "text frames only")
			return
		}
		p, err := decodePacket(data)
		if err != nil {
			s.sendError("", apierrors.InvalidRequest, "malformed packet")
			s.close(CloseInvalidPacket, "malformed packet")
			return
		}
		if p.Sequence != nil {
			s.clientSeq.Store(*p.Sequence)
		}
		h.dispatch(ctx, s, p)
		if s.isClosed() {
			return
		}
	}
}

func (h *Hub) dispatch(ctx context.Context, s *Session, p Packet) {
	defer func() {
		if recovered := recover(); recovered != nil {
			h.log.Error().
				Str("component", "gateway").Str("operation", "handler_panic").
				Str("gateway_id", s.GatewayID).Str("session_id", s.ID).
				Str("op", p.Op).Str("panic_type", fmt.Sprintf("%T", recovered)).
				Msg("gateway handler panicked")
			s.sendError(p.ID, apierrors.InternalError, "internal handler error")
			s.close(CloseInternalError, "internal handler error")
		}
	}()
	if p.Op == OpIdentify {
		s.sendError(p.ID, apierrors.InvalidRequest, "already identified")
		s.close(CloseAlreadyIdentified, "already identified")
		return
	}
	h.mu.Lock()
	fn := h.handlers[p.Op]
	h.mu.Unlock()
	if fn == nil {
		s.sendError(p.ID, apierrors.InvalidRequest, "unsupported operation")
		return
	}
	if err := fn(ctx, s, p); err != nil {
		if he, ok := errors.AsType[*HandlerError](err); ok {
			s.sendError(p.ID, he.Code, he.Message)
			return
		}
		h.logErr("dispatch_"+p.Op, s, err)
		s.sendError(p.ID, apierrors.InternalError, "internal server error")
	}
}

// finish releases the session's registration and records the disconnect.
func (h *Hub) finish(s *Session) {
	if s.ID == "" || s.GatewayID == "" {
		return // never identified
	}
	if h.metrics != nil {
		h.metrics.Inc("gateway_disconnections_total")
	}
	bg, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := h.store.markDisconnected(bg, s.ID, h.now().Unix())
	if err != nil {
		h.logErr("disconnect", s, err)
	}
	h.unregister(s, err == nil)
	h.log.Info().
		Str("component", "gateway").Str("operation", "session_ended").
		Str("gateway_id", s.GatewayID).Str("session_id", s.ID).
		Int("close_code", int(s.closeCode)).Str("close_reason", s.closeReason).
		Dur("duration", h.now().Sub(s.ConnectedAt)).Str("result", "ok").
		Msg("gateway session ended")
}
