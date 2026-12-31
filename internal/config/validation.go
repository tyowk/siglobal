package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Validate checks the configuration for internal consistency and security.
// All problems are reported together.
func (c *Config) Validate() error {
	return errors.Join(c.validate(false)...)
}

// validate returns every problem found. keyAlreadyRejected suppresses the
// "key required" error when a key was supplied but failed to decode, since
// that failure has already been reported.
func (c *Config) validate(keyAlreadyRejected bool) []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	switch c.Env {
	case EnvironmentProduction, EnvironmentDevelopment, EnvironmentTest:
	default:
		add("%s: must be one of production, development, test", EnvEnv)
	}

	if err := validateAddr(c.HTTPAddr); err != nil {
		add("%s: %v", EnvHTTPAddr, err)
	}
	if c.DatabasePath == "" {
		add("%s: must not be empty", EnvDatabasePath)
	}
	if c.BackupDir == "" {
		add("%s: must not be empty", EnvBackupDir)
	}

	if base, err := url.Parse(c.DiscordAPIBase); err != nil || base.Host == "" || base.RawQuery != "" || base.User != nil ||
		(base.Scheme != "https" && !(base.Scheme == "http" && !c.IsProduction())) {
		add("%s: must be an https URL (http is allowed outside production)", EnvDiscordAPIBase)
	}

	switch c.LogLevel {
	case "trace", "debug", "info", "warn", "error":
	default:
		add("%s: must be one of trace, debug, info, warn, error", EnvLogLevel)
	}
	switch c.LogFormat {
	case "", "auto", "json":
	default:
		add("%s: must be auto or json", EnvLogFormat)
	}

	positive := func(name string, d time.Duration) {
		if d <= 0 {
			add("%s: must be greater than zero", name)
		}
	}
	positive(EnvHeartbeatInterval, c.HeartbeatInterval)
	positive(EnvHeartbeatTimeout, c.HeartbeatTimeout)
	positive(EnvResumeWindow, c.ResumeWindow)
	positive(EnvSessionRetention, c.SessionRetention)
	positive(EnvOwnershipLease, c.OwnershipLease)
	positive(EnvWebhookProbeInterval, c.WebhookProbeInterval)
	positive(EnvMessageUserWindow, c.MessageUserWindow)
	positive(EnvMessageGuildWindow, c.MessageGuildWindow)
	positive(EnvMessageChannelWindow, c.MessageChannelWindow)
	positive(EnvMessageRetention, c.MessageRetention)
	positive(EnvDeliveryRetention, c.DeliveryRetention)
	positive(EnvAuditRetention, c.AuditRetention)
	positive(EnvModerationRetention, c.ModerationRetention)
	positive(EnvMetricsRetention, c.MetricsRetention)
	positive(EnvCleanupInterval, c.CleanupInterval)
	if c.VacuumInterval < 0 {
		add("%s: must be zero (disabled) or greater than zero", EnvVacuumInterval)
	}
	if c.VacuumMinFreePages < 1 {
		add("%s: must be at least 1", EnvVacuumMinFreePages)
	}
	positive(EnvBackupInterval, c.BackupInterval)
	positive(EnvBackupRetention, c.BackupRetention)
	positive(EnvHTTPReadHeaderTimeout, c.HTTPReadHeaderTimeout)
	positive(EnvHTTPReadTimeout, c.HTTPReadTimeout)
	positive(EnvHTTPWriteTimeout, c.HTTPWriteTimeout)
	positive(EnvHTTPIdleTimeout, c.HTTPIdleTimeout)
	positive(EnvShutdownTimeout, c.ShutdownTimeout)
	if c.HeartbeatInterval > 0 && c.HeartbeatTimeout > 0 && c.HeartbeatTimeout <= c.HeartbeatInterval {
		add("%s: must be greater than %s", EnvHeartbeatTimeout, EnvHeartbeatInterval)
	}

	if c.HeartbeatInterval > 0 && c.OwnershipLease > 0 && c.OwnershipLease <= c.HeartbeatInterval {
		add("%s: must be greater than %s so heartbeats can renew leases", EnvOwnershipLease, EnvHeartbeatInterval)
	}

	// Discord allows at most 15 webhooks per channel.
	bounded := func(name string, v, lo, hi int) {
		if v < lo || v > hi {
			add("%s: must be between %d and %d", name, lo, hi)
		}
	}
	bounded(EnvVacuumMinFreePercent, c.VacuumMinFreePercent, 1, 100)
	bounded(EnvWebsocketMaxPacket, c.WebsocketMaxPacket, 4096, 8<<20)
	bounded(EnvWebsocketMaxConns, c.WebsocketMaxConnections, 1, 100000)
	bounded(EnvWebhookPoolSize, c.WebhookPoolSize, 1, 15)
	bounded(EnvDeliveryWorkers, c.DeliveryWorkers, 1, 256)
	bounded(EnvDeliveryMaxAttempts, c.DeliveryMaxAttempts, 1, 100)
	bounded(EnvCacheMaxEntries, c.CacheMaxEntries, 1, 10_000_000)
	bounded(EnvMessageUserBurst, c.MessageUserBurst, 1, 100000)
	bounded(EnvMessageGuildBurst, c.MessageGuildBurst, 1, 1000000)
	bounded(EnvMessageChannelBurst, c.MessageChannelBurst, 1, 1000000)
	if len(c.MessageBlockedTerms) > 100 {
		add("%s: at most 100 terms are allowed", EnvMessageBlockedTerms)
	}
	for _, term := range c.MessageBlockedTerms {
		if len(term) > 100 || strings.ContainsAny(term, "\r\n\x00") {
			add("%s: terms must be at most 100 bytes and contain no line breaks or NUL", EnvMessageBlockedTerms)
			break
		}
	}

	if c.MasterKeySocket == "" {
		add("%s: must not be empty (use %q to disable)", EnvMasterKeySocket, MasterKeySocketDisabled)
	}
	if c.MasterKeyMode != MasterKeyModeEphemeral {
		add("%s: only %q is supported", EnvMasterKeyMode, MasterKeyModeEphemeral)
	}

	if len(c.EncryptionKey) == 0 {
		if c.IsProduction() && !keyAlreadyRejected {
			add("%s: required in production", EnvEncryptionKey)
		}
	} else if len(c.EncryptionKey) != EncryptionKeySize {
		add("%s: must be exactly %d bytes", EnvEncryptionKey, EncryptionKeySize)
	}

	return errs
}

func validateAddr(addr string) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return errors.New("must be host:port")
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 0 || n > 65535 {
		return errors.New("port must be between 0 and 65535")
	}
	return nil
}
