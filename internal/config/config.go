// Package config loads and validates SiGlobal's environment-variable
// configuration.
package config

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"
)

// Secret holds sensitive bytes and never reveals them through fmt, logging or
// JSON encoding.
type Secret []byte

const redacted = "[REDACTED]"

func (Secret) String() string   { return redacted }
func (Secret) GoString() string { return redacted }

// MarshalJSON always emits a redaction marker.
func (Secret) MarshalJSON() ([]byte, error) { return []byte(`"` + redacted + `"`), nil }

// MarshalText always emits a redaction marker.
func (Secret) MarshalText() ([]byte, error) { return []byte(redacted), nil }

// Config is the validated process configuration.
type Config struct {
	Env              string
	HTTPAddr         string
	DatabasePath     string
	LogLevel         string
	LogColor         bool
	LogFormat        string
	WebsocketEnabled bool

	HeartbeatInterval time.Duration
	HeartbeatTimeout  time.Duration
	ResumeWindow      time.Duration
	SessionRetention  time.Duration
	// OwnershipLease is how long a channel ownership lease lasts without a
	// heartbeat renewing it.
	OwnershipLease time.Duration
	// WebhookProbeInterval is how often each stored webhook is checked against
	// Discord to detect deleted or inaccessible webhooks.
	WebhookProbeInterval time.Duration
	// DiscordAPIBase is the Discord REST base URL.
	DiscordAPIBase string
	// WebsocketMaxPacket is the largest accepted WebSocket packet in bytes.
	WebsocketMaxPacket      int
	WebsocketMaxConnections int

	MessageRetention     time.Duration
	DeliveryRetention    time.Duration
	AuditRetention       time.Duration
	ModerationRetention  time.Duration
	MetricsRetention     time.Duration
	CleanupInterval      time.Duration
	VacuumInterval       time.Duration
	VacuumMinFreePages   int
	VacuumMinFreePercent int
	BackupDir            string
	BackupInterval       time.Duration
	BackupRetention      time.Duration
	WebhookPoolSize      int
	DeliveryWorkers      int
	DeliveryMaxAttempts  int
	CacheMaxEntries      int
	MessageUserBurst     int
	MessageUserWindow    time.Duration
	MessageGuildBurst    int
	MessageGuildWindow   time.Duration
	MessageChannelBurst  int
	MessageChannelWindow time.Duration
	MessageBlockedTerms  []string

	// EncryptionKey is the AES-256 key used to encrypt webhook tokens at rest.
	EncryptionKey Secret
	MasterKeyMode string
	// MasterKeySocket is a mode-0600 Unix socket for trusted local key retrieval.
	// The key itself remains in memory. "-" disables local retrieval.
	MasterKeySocket string
	// TrustedProxies are the reverse proxies whose X-Forwarded-For header is
	// believed when resolving the client IP.
	TrustedProxies []netip.Prefix

	HTTPReadHeaderTimeout time.Duration
	HTTPReadTimeout       time.Duration
	HTTPWriteTimeout      time.Duration
	HTTPIdleTimeout       time.Duration
	ShutdownTimeout       time.Duration
}

// IsProduction reports whether the process runs in the production environment.
func (c *Config) IsProduction() bool { return c.Env == EnvironmentProduction }

// Load reads the configuration from the process environment.
func Load() (*Config, error) { return LoadFrom(os.LookupEnv) }

// LoadFrom reads the configuration using lookup, which has the signature of
// os.LookupEnv. All problems are reported together. Error messages never
// contain the encryption key.
func LoadFrom(lookup func(string) (string, bool)) (*Config, error) {
	cfg := defaults()
	p := &parser{lookup: lookup}

	p.str(EnvEnv, &cfg.Env)
	p.str(EnvHTTPAddr, &cfg.HTTPAddr)
	p.str(EnvDatabasePath, &cfg.DatabasePath)
	p.str(EnvLogLevel, &cfg.LogLevel)
	p.boolean(EnvLogColor, &cfg.LogColor)
	p.str(EnvLogFormat, &cfg.LogFormat)
	p.boolean(EnvWebsocketEnabled, &cfg.WebsocketEnabled)
	p.duration(EnvHeartbeatInterval, &cfg.HeartbeatInterval)
	p.duration(EnvHeartbeatTimeout, &cfg.HeartbeatTimeout)
	p.duration(EnvResumeWindow, &cfg.ResumeWindow)
	p.duration(EnvSessionRetention, &cfg.SessionRetention)
	p.duration(EnvOwnershipLease, &cfg.OwnershipLease)
	p.duration(EnvWebhookProbeInterval, &cfg.WebhookProbeInterval)
	p.str(EnvDiscordAPIBase, &cfg.DiscordAPIBase)
	p.integer(EnvWebsocketMaxPacket, &cfg.WebsocketMaxPacket)
	p.integer(EnvWebsocketMaxConns, &cfg.WebsocketMaxConnections)
	p.duration(EnvMessageRetention, &cfg.MessageRetention)
	p.duration(EnvDeliveryRetention, &cfg.DeliveryRetention)
	p.duration(EnvAuditRetention, &cfg.AuditRetention)
	p.duration(EnvModerationRetention, &cfg.ModerationRetention)
	p.duration(EnvMetricsRetention, &cfg.MetricsRetention)
	p.duration(EnvCleanupInterval, &cfg.CleanupInterval)
	p.duration(EnvVacuumInterval, &cfg.VacuumInterval)
	p.integer(EnvVacuumMinFreePages, &cfg.VacuumMinFreePages)
	p.integer(EnvVacuumMinFreePercent, &cfg.VacuumMinFreePercent)
	p.str(EnvBackupDir, &cfg.BackupDir)
	p.duration(EnvBackupInterval, &cfg.BackupInterval)
	p.duration(EnvBackupRetention, &cfg.BackupRetention)
	p.integer(EnvWebhookPoolSize, &cfg.WebhookPoolSize)
	p.integer(EnvDeliveryWorkers, &cfg.DeliveryWorkers)
	p.integer(EnvDeliveryMaxAttempts, &cfg.DeliveryMaxAttempts)
	p.integer(EnvCacheMaxEntries, &cfg.CacheMaxEntries)
	p.integer(EnvMessageUserBurst, &cfg.MessageUserBurst)
	p.duration(EnvMessageUserWindow, &cfg.MessageUserWindow)
	p.integer(EnvMessageGuildBurst, &cfg.MessageGuildBurst)
	p.duration(EnvMessageGuildWindow, &cfg.MessageGuildWindow)
	p.integer(EnvMessageChannelBurst, &cfg.MessageChannelBurst)
	p.duration(EnvMessageChannelWindow, &cfg.MessageChannelWindow)
	p.str(EnvMasterKeyMode, &cfg.MasterKeyMode)
	p.str(EnvMasterKeySocket, &cfg.MasterKeySocket)
	p.prefixes(EnvTrustedProxies, &cfg.TrustedProxies)
	var blockedTerms string
	p.str(EnvMessageBlockedTerms, &blockedTerms)
	for term := range strings.SplitSeq(blockedTerms, ",") {
		if term = strings.TrimSpace(term); term != "" {
			cfg.MessageBlockedTerms = append(cfg.MessageBlockedTerms, term)
		}
	}
	p.duration(EnvHTTPReadHeaderTimeout, &cfg.HTTPReadHeaderTimeout)
	p.duration(EnvHTTPReadTimeout, &cfg.HTTPReadTimeout)
	p.duration(EnvHTTPWriteTimeout, &cfg.HTTPWriteTimeout)
	p.duration(EnvHTTPIdleTimeout, &cfg.HTTPIdleTimeout)
	p.duration(EnvShutdownTimeout, &cfg.ShutdownTimeout)

	keyInvalid := false
	if raw, ok := p.get(EnvEncryptionKey); ok {
		key, err := decodeKey(raw)
		if err != nil {
			keyInvalid = true
			p.errs = append(p.errs, fmt.Errorf("%s: %w", EnvEncryptionKey, err))
		} else {
			cfg.EncryptionKey = key
		}
	}

	// Report parse and validation problems together. A value that failed to
	// parse keeps its default, so validating the rest adds no false errors.
	errs := append(p.errs, cfg.validate(keyInvalid)...)
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// decodeKey decodes a standard base64 AES-256 key. The error text deliberately
// omits the value.
func decodeKey(raw string) (Secret, error) {
	key, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return nil, errors.New("must be standard base64 (generate with: openssl rand -base64 32)")
	}
	if len(key) != EncryptionKeySize {
		return nil, fmt.Errorf("must decode to exactly %d bytes", EncryptionKeySize)
	}
	allSame := true
	for _, b := range key[1:] {
		if b != key[0] {
			allSame = false
			break
		}
	}
	if allSame {
		return nil, errors.New("key is trivially weak")
	}
	return Secret(key), nil
}

type parser struct {
	lookup func(string) (string, bool)
	errs   []error
}

// get returns the trimmed value of name; empty values count as unset.
func (p *parser) get(name string) (string, bool) {
	v, ok := p.lookup(name)
	v = strings.TrimSpace(v)
	if !ok || v == "" {
		return "", false
	}
	return v, true
}

func (p *parser) str(name string, dst *string) {
	if v, ok := p.get(name); ok {
		*dst = v
	}
}

func (p *parser) boolean(name string, dst *bool) {
	v, ok := p.get(name)
	if !ok {
		return
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		p.errs = append(p.errs, fmt.Errorf("%s: %q is not a valid boolean", name, clip(v)))
		return
	}
	*dst = b
}

func (p *parser) integer(name string, dst *int) {
	v, ok := p.get(name)
	if !ok {
		return
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		p.errs = append(p.errs, fmt.Errorf("%s: %q is not a valid integer", name, clip(v)))
		return
	}
	*dst = n
}

func (p *parser) duration(name string, dst *time.Duration) {
	v, ok := p.get(name)
	if !ok {
		return
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		p.errs = append(p.errs, fmt.Errorf("%s: %q is not a valid duration (example: 30s)", name, clip(v)))
		return
	}
	*dst = d
}

// prefixes parses a comma-separated list of IPs and CIDR ranges.
func (p *parser) prefixes(name string, dst *[]netip.Prefix) {
	v, ok := p.get(name)
	if !ok {
		return
	}
	var out []netip.Prefix
	for part := range strings.SplitSeq(v, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if strings.Contains(part, "/") {
			pf, err := netip.ParsePrefix(part)
			if err != nil {
				p.errs = append(p.errs, fmt.Errorf("%s: %q is not a valid CIDR range", name, clip(part)))
				continue
			}
			out = append(out, pf)
			continue
		}
		addr, err := netip.ParseAddr(part)
		if err != nil {
			p.errs = append(p.errs, fmt.Errorf("%s: %q is not a valid IP address", name, clip(part)))
			continue
		}
		addr = addr.Unmap()
		out = append(out, netip.PrefixFrom(addr, addr.BitLen()))
	}
	*dst = out
}

// clip bounds echoed input so error messages stay small.
func clip(s string) string {
	const max = 64
	if len(s) > max {
		return s[:max] + "..."
	}
	return s
}
