// Package app wires configuration, storage and the HTTP server together and
// owns the process lifecycle.
package app

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/api"
	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/backup"
	"github.com/tyowk/siglobal/internal/config"
	"github.com/tyowk/siglobal/internal/database"
	"github.com/tyowk/siglobal/internal/delivery"
	"github.com/tyowk/siglobal/internal/gateway"
	"github.com/tyowk/siglobal/internal/health"
	"github.com/tyowk/siglobal/internal/logging"
	"github.com/tyowk/siglobal/internal/maintenance"
	"github.com/tyowk/siglobal/internal/message"
	"github.com/tyowk/siglobal/internal/metrics"
	"github.com/tyowk/siglobal/internal/moderation"
	"github.com/tyowk/siglobal/internal/registry"
	"github.com/tyowk/siglobal/internal/routing"
	"github.com/tyowk/siglobal/internal/systemevents"
	"github.com/tyowk/siglobal/internal/webhook"
)

const (
	// authFailLimit failed authentications per client IP within authFailWindow
	// block that IP until the window ends.
	authFailLimit  = 10
	authFailWindow = time.Minute
)

// App is a fully initialized SiGlobal process that has not started serving.
type App struct {
	cfg      *config.Config
	log      zerolog.Logger
	db       *database.DB
	health   *health.Registry
	server   *http.Server
	shutdown *shutdownStack
}

// New opens the database, applies migrations and builds the HTTP server. On
// failure everything already opened is closed.
func New(ctx context.Context, cfg *config.Config, log zerolog.Logger) (a *App, err error) {
	// Components add their own "component" field, so each gets the untagged
	// base logger; only this package's own lines are tagged "app".
	base := log
	log = logging.Component(base, "app")
	stack := newShutdownStack(base)
	defer func() {
		if err != nil {
			sctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
			defer cancel()
			_ = stack.run(sctx)
		}
	}()

	db, err := database.Open(ctx, database.Options{Path: cfg.DatabasePath})
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	stack.add("database", func(context.Context) error { return db.Close() })

	if err := db.Migrate(ctx); err != nil {
		return nil, fmt.Errorf("migrate database: %w", err)
	}
	if err := db.CheckMigrations(ctx); err != nil {
		return nil, fmt.Errorf("verify migrations: %w", err)
	}

	master, _, err := auth.NewMasterKey()
	if err != nil {
		return nil, fmt.Errorf("generate master key: %w", err)
	}
	if cfg.MasterKeySocket == config.MasterKeySocketDisabled {
		log.Warn().Str("operation", "master_key").
			Msg("local master key socket is disabled: API keys cannot be bootstrapped through this process")
	} else {
		socket, err := master.StartLocalMasterKeySocket(ctx, cfg.MasterKeySocket)
		if err != nil {
			return nil, fmt.Errorf("start local master key socket: %w", err)
		}
		stack.add("master_key_socket", socket.Close)
		log.Info().Str("operation", "master_key").Str("path", cfg.MasterKeySocket).
			Msg("runtime master key is available through the permission-restricted local socket")
	}

	authSvc := auth.NewService(db, master, base)
	authSvc.SetCacheMaxEntries(cfg.CacheMaxEntries)
	metricsSvc := metrics.New(db)
	db.SetObserver(metricsSvc)
	eventWorker := systemevents.New(db, time.Second, base)
	eventWorker.Start(ctx)
	stack.add("system_events", eventWorker.Stop)
	throttle := auth.NewThrottle(authFailLimit, authFailWindow)

	reg := registry.NewService(db, base)
	rt := routing.New(db, base)
	rt.SetMaxEntries(cfg.CacheMaxEntries)
	moderationSvc := moderation.New(db)
	moderationSvc.SetProfileCacheMaxEntries(cfg.CacheMaxEntries)

	var hub *gateway.Hub
	var proc *message.Processor
	var deliveries *delivery.Engine
	if cfg.WebsocketEnabled {
		hub = gateway.NewHub(db, authSvc, throttle, gateway.Config{
			HeartbeatInterval: cfg.HeartbeatInterval,
			HeartbeatTimeout:  cfg.HeartbeatTimeout,
			ResumeWindow:      cfg.ResumeWindow,
			OwnershipLease:    cfg.OwnershipLease,
			MaxPacketBytes:    int64(cfg.WebsocketMaxPacket),
			MaxConnections:    cfg.WebsocketMaxConnections,
			WebhookPoolSize:   cfg.WebhookPoolSize,
			CacheMaxEntries:   cfg.CacheMaxEntries,
		}, base)
		hub.SetMetrics(metricsSvc)
		hub.EnableRegistryOps(reg)
		proc = message.NewProcessor(db, gateway.MessageOwnership(hub.Ownership()), cfg.MessageRetention, base)
		proc.SetPolicy(message.Policy{
			UserBurst: cfg.MessageUserBurst, UserWindow: cfg.MessageUserWindow,
			GuildBurst: cfg.MessageGuildBurst, GuildWindow: cfg.MessageGuildWindow,
			ChannelBurst: cfg.MessageChannelBurst, ChannelWindow: cfg.MessageChannelWindow,
			BlockedTerms: cfg.MessageBlockedTerms,
		}, cfg.CacheMaxEntries)
		proc.SetMetrics(metricsSvc)
		proc.SetBanCacheMaxEntries(cfg.CacheMaxEntries)
		moderationSvc.SetOnBanChange(proc.InvalidateBan)
		proc.OnUserUpdate = moderationSvc.InvalidateUser
		proc.OnAccepted = rt.OnAccepted // destination snapshot, inside the acceptance transaction
		hub.EnableMessageOps(proc)
		if err := hub.Start(ctx); err != nil {
			return nil, fmt.Errorf("start gateway hub: %w", err)
		}
	}

	var whMgr *webhook.Manager
	if len(cfg.EncryptionKey) > 0 {
		cph, err := webhook.NewCipher(cfg.EncryptionKey)
		if err != nil {
			return nil, fmt.Errorf("init webhook encryption: %w", err)
		}
		var (
			owners   webhook.Owners
			notifier webhook.Notifier = noopNotifier{}
		)
		if hub != nil {
			owners, notifier = hub.Ownership(), hub
		} else {
			owners = gateway.NewOwnership(db, cfg.OwnershipLease)
		}
		whMgr = webhook.NewManager(db, cph, webhook.NewDiscordClient(cfg.DiscordAPIBase, 10*time.Second), owners, notifier,
			webhook.Config{PoolSize: cfg.WebhookPoolSize, ProbeInterval: cfg.WebhookProbeInterval, CacheMaxEntries: cfg.CacheMaxEntries}, base)
		whMgr.SetMetrics(metricsSvc)
		if hub != nil {
			hub.EnableWebhookOps(whMgr)
			hub.SetOwnershipHook(func(ctx context.Context) {
				if err := whMgr.Reconcile(ctx); err != nil {
					log.Warn().Str("operation", "webhook_reconcile").Err(err).Msg("webhook pool check failed")
				}
			})
		}
		whMgr.SetOnPoolChange(rt.Invalidate)
		reg.SetOnChange(func() {
			rt.Invalidate()
			whMgr.InvalidatePools()
		})
		whMgr.Start(ctx)
		stack.add("webhook_monitor", func(context.Context) error { whMgr.Stop(); return nil })
	} else {
		reg.SetOnChange(rt.Invalidate)
		log.Warn().Str("operation", "webhooks").Msg("webhook management is disabled: SIGLOBAL_ENCRYPTION_KEY is not set")
	}

	hr := health.New(base)
	hr.Register("database", db.Ping)
	hr.Register("migrations", db.CheckMigrations)
	cleaner := maintenance.NewCleaner(db, maintenance.Retention{
		Delivery: cfg.DeliveryRetention, Audit: cfg.AuditRetention,
		Moderation: cfg.ModerationRetention, Metrics: cfg.MetricsRetention,
		Sessions:             cfg.SessionRetention,
		Interval:             cfg.CleanupInterval,
		VacuumInterval:       cfg.VacuumInterval,
		VacuumMinFreePages:   cfg.VacuumMinFreePages,
		VacuumMinFreePercent: cfg.VacuumMinFreePercent,
	}, base)
	cleaner.Start(ctx)
	stack.add("retention_worker", cleaner.Stop)
	hr.Register("retention_worker", cleaner.Ready)
	backupWorker, err := backup.NewWorker(db, backup.Config{
		Directory: cfg.BackupDir, Interval: cfg.BackupInterval, Retention: cfg.BackupRetention,
	}, base)
	if err != nil {
		return nil, fmt.Errorf("initialize backup worker: %w", err)
	}
	backupWorker.Start(ctx)
	stack.add("backup_worker", backupWorker.Stop)
	hr.Register("backup_worker", backupWorker.Ready)
	if whMgr != nil {
		hr.Register("encryption", func(context.Context) error { return whMgr.SelfTest() })
		deliveries = delivery.New(db, whMgr, cfg.DiscordAPIBase, delivery.Config{
			Workers: cfg.DeliveryWorkers, MaxAttempts: cfg.DeliveryMaxAttempts, RateLimitMaxEntries: cfg.CacheMaxEntries,
		}, base)
		metricsSvc.SetActiveWorkers(cfg.DeliveryWorkers)
		deliveries.Start(ctx)
		stack.add("delivery_workers", deliveries.Stop)
		hr.Register("delivery_workers", deliveries.Ready)
		if proc != nil {
			proc.Wake = deliveries.Wake
		}
	}
	hr.Register("configuration", func(context.Context) error { return cfg.Validate() })
	messageStore := message.NewStore(db)
	messageStore.SetMetrics(metricsSvc)

	srv := &http.Server{
		Handler: api.NewRouter(api.Deps{
			Log: base, Health: hr, Auth: authSvc, Throttle: throttle, TrustedProxies: cfg.TrustedProxies, Gateway: hub, Registry: reg, Webhooks: whMgr, Messages: messageStore, Moderation: moderationSvc, Metrics: metricsSvc, Deliveries: deliveries, Routing: rt,
		}),
		ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
		ReadTimeout:       cfg.HTTPReadTimeout,
		WriteTimeout:      cfg.HTTPWriteTimeout,
		IdleTimeout:       cfg.HTTPIdleTimeout,
		MaxHeaderBytes:    1 << 20,
	}
	stack.add("http_server", srv.Shutdown)
	if hub != nil {
		// Registered after the HTTP server so it stops first: net/http does not
		// wait for upgraded connections.
		stack.add("gateway_hub", hub.Shutdown)
	}

	return &App{cfg: cfg, log: log, db: db, health: hr, server: srv, shutdown: stack}, nil
}

// Run serves HTTP until ctx is cancelled or the server fails, then shuts down
// gracefully within cfg.ShutdownTimeout.
func (a *App) Run(ctx context.Context) error {
	ln, err := net.Listen("tcp", a.cfg.HTTPAddr)
	if err != nil {
		_ = a.Shutdown()
		return fmt.Errorf("listen on %s: %w", a.cfg.HTTPAddr, err)
	}
	return a.serve(ctx, ln)
}

func (a *App) serve(ctx context.Context, ln net.Listener) error {
	a.log.Info().
		Str("operation", "serve").
		Str("addr", ln.Addr().String()).
		Str("env", a.cfg.Env).
		Msg("listening")

	errCh := make(chan error, 1)
	go func() { errCh <- a.server.Serve(ln) }()

	var serveErr error
	select {
	case <-ctx.Done():
		a.log.Info().Str("operation", "serve").Msg("shutdown requested")
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			serveErr = fmt.Errorf("http server: %w", err)
		}
	}

	if err := a.Shutdown(); err != nil && serveErr == nil {
		serveErr = err
	}
	return serveErr
}

// Shutdown stops the HTTP server and closes the database. It is idempotent.
// Readiness fails first so traffic drains before connections close.
func (a *App) Shutdown() error {
	a.health.SetShuttingDown()
	ctx, cancel := context.WithTimeout(context.Background(), a.cfg.ShutdownTimeout)
	defer cancel()
	return a.shutdown.run(ctx)
}

// noopNotifier is used when the WebSocket gateway is disabled: nobody can be
// asked to create webhooks.
type noopNotifier struct{}

func (noopNotifier) SendToGateway(string, string, any) bool   { return false }
func (noopNotifier) SyncGateway(context.Context, string) bool { return false }
