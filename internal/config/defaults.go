package config

import "time"

// Environment variable names.
const (
	EnvEnv                   = "SIGLOBAL_ENV"
	EnvHTTPAddr              = "SIGLOBAL_HTTP_ADDR"
	EnvDatabasePath          = "SIGLOBAL_DATABASE_PATH"
	EnvLogLevel              = "SIGLOBAL_LOG_LEVEL"
	EnvLogColor              = "SIGLOBAL_LOG_COLOR"
	EnvLogFormat             = "SIGLOBAL_LOG_FORMAT"
	EnvWebsocketEnabled      = "SIGLOBAL_WEBSOCKET_ENABLED"
	EnvHeartbeatInterval     = "SIGLOBAL_HEARTBEAT_INTERVAL"
	EnvHeartbeatTimeout      = "SIGLOBAL_HEARTBEAT_TIMEOUT"
	EnvResumeWindow          = "SIGLOBAL_RESUME_WINDOW"
	EnvSessionRetention      = "SIGLOBAL_SESSION_RETENTION"
	EnvMessageRetention      = "SIGLOBAL_MESSAGE_RETENTION"
	EnvDeliveryRetention     = "SIGLOBAL_DELIVERY_RETENTION"
	EnvAuditRetention        = "SIGLOBAL_AUDIT_RETENTION"
	EnvModerationRetention   = "SIGLOBAL_MODERATION_RETENTION"
	EnvMetricsRetention      = "SIGLOBAL_METRICS_RETENTION"
	EnvCleanupInterval       = "SIGLOBAL_CLEANUP_INTERVAL"
	EnvVacuumInterval        = "SIGLOBAL_VACUUM_INTERVAL"
	EnvVacuumMinFreePages    = "SIGLOBAL_VACUUM_MIN_FREE_PAGES"
	EnvVacuumMinFreePercent  = "SIGLOBAL_VACUUM_MIN_FREE_PERCENT"
	EnvBackupDir             = "SIGLOBAL_BACKUP_DIR"
	EnvBackupInterval        = "SIGLOBAL_BACKUP_INTERVAL"
	EnvBackupRetention       = "SIGLOBAL_BACKUP_RETENTION"
	EnvWebhookPoolSize       = "SIGLOBAL_WEBHOOK_POOL_SIZE"
	EnvDeliveryWorkers       = "SIGLOBAL_DELIVERY_WORKERS"
	EnvDeliveryMaxAttempts   = "SIGLOBAL_DELIVERY_MAX_ATTEMPTS"
	EnvCacheMaxEntries       = "SIGLOBAL_CACHE_MAX_ENTRIES"
	EnvEncryptionKey         = "SIGLOBAL_ENCRYPTION_KEY"
	EnvMasterKeyMode         = "SIGLOBAL_MASTER_KEY_MODE"
	EnvHTTPReadHeaderTimeout = "SIGLOBAL_HTTP_READ_HEADER_TIMEOUT"
	EnvHTTPReadTimeout       = "SIGLOBAL_HTTP_READ_TIMEOUT"
	EnvHTTPWriteTimeout      = "SIGLOBAL_HTTP_WRITE_TIMEOUT"
	EnvHTTPIdleTimeout       = "SIGLOBAL_HTTP_IDLE_TIMEOUT"
	EnvShutdownTimeout       = "SIGLOBAL_SHUTDOWN_TIMEOUT"
	EnvTrustedProxies        = "SIGLOBAL_TRUSTED_PROXIES"
	EnvOwnershipLease        = "SIGLOBAL_OWNERSHIP_LEASE"
	EnvWebhookProbeInterval  = "SIGLOBAL_WEBHOOK_PROBE_INTERVAL"
	EnvDiscordAPIBase        = "SIGLOBAL_DISCORD_API_BASE"
	EnvWebsocketMaxPacket    = "SIGLOBAL_WEBSOCKET_MAX_PACKET_BYTES"
	EnvWebsocketMaxConns     = "SIGLOBAL_WEBSOCKET_MAX_CONNECTIONS"
	EnvMasterKeySocket       = "SIGLOBAL_MASTER_KEY_SOCKET"
	EnvMessageUserBurst      = "SIGLOBAL_MESSAGE_USER_BURST"
	EnvMessageUserWindow     = "SIGLOBAL_MESSAGE_USER_WINDOW"
	EnvMessageGuildBurst     = "SIGLOBAL_MESSAGE_GUILD_BURST"
	EnvMessageGuildWindow    = "SIGLOBAL_MESSAGE_GUILD_WINDOW"
	EnvMessageChannelBurst   = "SIGLOBAL_MESSAGE_CHANNEL_BURST"
	EnvMessageChannelWindow  = "SIGLOBAL_MESSAGE_CHANNEL_WINDOW"
	EnvMessageBlockedTerms   = "SIGLOBAL_MESSAGE_BLOCKED_TERMS"
)

// Environment names.
const (
	EnvironmentProduction  = "production"
	EnvironmentDevelopment = "development"
	EnvironmentTest        = "test"
)

// MasterKeyModeEphemeral is the only supported master key mode: the key lives
// in memory only and is regenerated on every start.
const MasterKeyModeEphemeral = "ephemeral"

// MasterKeySocketDisabled disables local retrieval of the runtime master key.
const MasterKeySocketDisabled = "-"

// EncryptionKeySize is the required AES-256 key length in bytes.
const EncryptionKeySize = 32

// defaults returns the default configuration.
//
// The default environment is production so that an unconfigured process fails
// closed (it will refuse to start without an encryption key) instead of
// silently running with weaker security.
func defaults() Config {
	return Config{
		Env:                     EnvironmentProduction,
		HTTPAddr:                "127.0.0.1:8080",
		DatabasePath:            "./data/siglobal.db",
		LogLevel:                "info",
		LogColor:                false,
		LogFormat:               "auto",
		WebsocketEnabled:        true,
		HeartbeatInterval:       30 * time.Second,
		HeartbeatTimeout:        90 * time.Second,
		ResumeWindow:            6 * time.Hour,
		SessionRetention:        6 * time.Hour,
		OwnershipLease:          90 * time.Second,
		WebhookProbeInterval:    30 * time.Minute,
		DiscordAPIBase:          "https://discord.com/api/v10",
		WebsocketMaxPacket:      256 * 1024,
		WebsocketMaxConnections: 1000,
		MessageRetention:        168 * time.Hour,
		DeliveryRetention:       168 * time.Hour,
		AuditRetention:          365 * 24 * time.Hour,
		ModerationRetention:     5 * 365 * 24 * time.Hour,
		MetricsRetention:        30 * 24 * time.Hour,
		CleanupInterval:         time.Hour,
		VacuumInterval:          24 * time.Hour,
		VacuumMinFreePages:      1000,
		VacuumMinFreePercent:    20,
		BackupDir:               "./data/backups",
		BackupInterval:          24 * time.Hour,
		BackupRetention:         30 * 24 * time.Hour,
		WebhookPoolSize:         3,
		DeliveryWorkers:         8,
		DeliveryMaxAttempts:     10,
		CacheMaxEntries:         50000,
		MessageUserBurst:        5,
		MessageUserWindow:       10 * time.Second,
		MessageGuildBurst:       100,
		MessageGuildWindow:      10 * time.Second,
		MessageChannelBurst:     25,
		MessageChannelWindow:    10 * time.Second,
		MasterKeyMode:           MasterKeyModeEphemeral,
		MasterKeySocket:         "./data/master.sock",

		HTTPReadHeaderTimeout: 10 * time.Second,
		HTTPReadTimeout:       30 * time.Second,
		HTTPWriteTimeout:      30 * time.Second,
		HTTPIdleTimeout:       120 * time.Second,
		ShutdownTimeout:       30 * time.Second,
	}
}
