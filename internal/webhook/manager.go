package webhook

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
)

// Operations the backend sends to a channel's owning gateway.
const (
	OpWebhookCreate = "webhook_create"
	OpWebhookRepair = "webhook_repair"
)

// Webhook statuses.
const (
	StatusActive       = "ACTIVE"
	StatusUnavailable  = "UNAVAILABLE"
	StatusInaccessible = "INACCESSIBLE"
	StatusDeleted      = "DELETED"
)

// maxWebhooksPerChannel is Discord's limit.
const maxWebhooksPerChannel = 15
const defaultCacheMaxEntries = 50000

// Errors returned to callers.
var (
	// ErrUnavailable means Discord could not confirm the webhook right now;
	// the caller may retry later.
	ErrUnavailable = errors.New("discord is unavailable")
	// ErrNoHealthyWebhook means the channel has no usable webhook.
	ErrNoHealthyWebhook = errors.New("no healthy webhook for channel")
	// ErrGatewayUnavailable means a required gateway notification was not
	// accepted by a live session. Reconciliation can be retried later.
	ErrGatewayUnavailable = errors.New("owning gateway is unavailable")
)

// RateLimitedError is returned by Select when every healthy webhook is cooling
// down after a 429. Until is when the first one becomes usable again.
type RateLimitedError struct{ Until time.Time }

func (e *RateLimitedError) Error() string { return "all webhooks are rate limited" }

// Notifier delivers requests to gateways. The gateway hub implements it.
type Notifier interface {
	// SendToGateway sends an event to the gateway's live session and reports
	// whether it was queued successfully.
	SendToGateway(gatewayID, op string, data any) bool
	// SyncGateway sends the gateway a fresh config_sync and reports whether it
	// was queued successfully.
	SyncGateway(ctx context.Context, gatewayID string) bool
}

// Owners answers who owns a channel. The gateway ownership manager
// implements it.
type Owners interface {
	OwnerOf(ctx context.Context, channelID string) (gatewayID string, generation int64, ok bool, err error)
	// Validate returns nil only if gatewayID owns channelID at generation.
	Validate(ctx context.Context, gatewayID, channelID string, generation int64) error
	// ValidateTx checks ownership in the mutation's write transaction.
	ValidateTx(ctx context.Context, tx *sql.Tx, gatewayID, channelID string, generation int64) error
}

// Config holds the manager's tunables.
type Config struct {
	PoolSize         int           // desired webhooks per channel
	ProbeInterval    time.Duration // how often each webhook is checked
	MonitorInterval  time.Duration // how often the monitor runs
	RequestCooldown  time.Duration // minimum gap between repair requests per channel
	MaxProbesPerTick int
	CacheMaxEntries  int
	PoolCacheTTL     time.Duration
}

func (c *Config) applyDefaults() {
	if c.PoolSize <= 0 {
		c.PoolSize = 3
	}
	if c.ProbeInterval <= 0 {
		c.ProbeInterval = 30 * time.Minute
	}
	if c.MonitorInterval <= 0 {
		c.MonitorInterval = 30 * time.Second
	}
	if c.RequestCooldown <= 0 {
		c.RequestCooldown = time.Minute
	}
	if c.MaxProbesPerTick <= 0 {
		c.MaxProbesPerTick = 10
	}
	if c.CacheMaxEntries <= 0 {
		c.CacheMaxEntries = defaultCacheMaxEntries
	}
	if c.PoolCacheTTL <= 0 {
		c.PoolCacheTTL = time.Second
	}
}

// Webhook is a stored webhook. The token is never part of it.
type Webhook struct {
	WebhookID        string
	GuildID          string
	ChannelID        string
	Status           string
	CreatedAt        int64
	LastUsedAt       *int64
	LastErrorAt      *int64
	LastError        *string
	RateLimitedUntil *int64
}

// Manager owns webhook pools.
type Manager struct {
	db       *database.DB
	cipher   *Cipher
	discord  *DiscordClient
	owners   Owners
	notifier Notifier
	cfg      Config
	log      zerolog.Logger
	now      func() time.Time

	mu         sync.Mutex
	rr         map[string]*atomic.Uint64 // round-robin cursor per channel
	requests   map[string]time.Time      // last successful repair request per channel
	requesting map[string]bool           // channels with a repair request currently being sent
	failures   map[string]int            // consecutive transient failures per webhook
	poolCache  map[string]poolCacheEntry
	poolGen    uint64

	onPoolChange func()
	metrics      interface{ Inc(string) }

	stop context.CancelFunc
	done chan struct{}
}

// NewManager creates the manager. cipher must be non-nil.
func NewManager(db *database.DB, c *Cipher, discord *DiscordClient, owners Owners, notifier Notifier, cfg Config, log zerolog.Logger) *Manager {
	cfg.applyDefaults()
	return &Manager{
		db: db, cipher: c, discord: discord, owners: owners, notifier: notifier, cfg: cfg, log: log,
		now:        time.Now,
		rr:         make(map[string]*atomic.Uint64),
		requests:   make(map[string]time.Time),
		requesting: make(map[string]bool),
		failures:   make(map[string]int),
		poolCache:  make(map[string]poolCacheEntry),
	}
}

type poolCandidate struct {
	id, guild string
	blob      []byte
	limited   sql.NullInt64
}

type poolCacheEntry struct {
	candidates []poolCandidate
	expiresAt  time.Time
}

// SetClock replaces the clock (tests).
func (m *Manager) SetClock(now func() time.Time) { m.now = now }

// SetOnPoolChange registers fn to run when a channel moves between ACTIVE and
// NEEDS_REPAIR, which changes whether it can receive deliveries.
func (m *Manager) SetOnPoolChange(fn func()) { m.onPoolChange = fn }

// SetMetrics installs the process metrics registry.
func (m *Manager) SetMetrics(metrics interface{ Inc(string) }) { m.metrics = metrics }

// SelfTest backs the readiness check.
func (m *Manager) SelfTest() error { return m.cipher.SelfTest() }

func invalid(format string, args ...any) error {
	return &auth.InvalidInputError{Message: fmt.Sprintf(format, args...)}
}

func conflict(format string, args ...any) error {
	return &auth.ConflictError{Message: fmt.Sprintf(format, args...)}
}

func newRequestID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "wreq_" + hex.EncodeToString(b[:])
}

func (m *Manager) logErr(op string, err error) {
	m.log.Error().Str("component", "webhook").Str("operation", op).Str("result", "error").Err(err).Msg("webhook operation failed")
}

const webhookColumns = `webhook_id, guild_id, channel_id, status, created_at, last_used_at, last_error_at, last_error, rate_limited_until`

func scanWebhook(r interface{ Scan(...any) error }) (Webhook, error) {
	var (
		w                    Webhook
		used, errAt, limited sql.NullInt64
		lastErr              sql.NullString
	)
	if err := r.Scan(&w.WebhookID, &w.GuildID, &w.ChannelID, &w.Status, &w.CreatedAt, &used, &errAt, &lastErr, &limited); err != nil {
		return Webhook{}, err
	}
	if used.Valid {
		w.LastUsedAt = &used.Int64
	}
	if errAt.Valid {
		w.LastErrorAt = &errAt.Int64
	}
	if lastErr.Valid {
		w.LastError = &lastErr.String
	}
	if limited.Valid {
		w.RateLimitedUntil = &limited.Int64
	}
	return w, nil
}
