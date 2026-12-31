# Operations

Running SiGlobal day to day: deploying, upgrading, watching it, backing it up and fixing it when it misbehaves.

## Contents

- [Deployment](#deployment)
- [Health](#health)
- [Logging](#logging)
- [Metrics](#metrics)
- [Retention](#retention)
- [Backup and restore](#backup-and-restore)
- [Ambiguous delivery outcomes](#ambiguous-delivery-outcomes)
- [Troubleshooting](#troubleshooting)

## Deployment

SiGlobal is a single static binary. Download a release archive (Linux, macOS and Windows, amd64 and arm64, published by tagging `v*`) or build it with `make build`. It has no runtime dependencies, because SQLite is embedded.

> [!IMPORTANT]
> Run **one SiGlobal server process per SQLite database**. The current server is not a clustered deployment.

### Scaling boundaries (current)

- One **logical bot/gateway installation** can connect through multiple bot processes and machines.
- Each bot process maintains its own direct WebSocket connection to the SiGlobal server.
- Bot processes for the same logical gateway share the same gateway ID and persistent gateway credential.
- Shard ownership must not overlap across processes.
- **One SiGlobal server process per SQLite database** is supported.
- **Server clustering and shared multi-process server state are not supported.** Do not run multiple SiGlobal server instances against the same SQLite database.

### systemd

Save this as `/etc/systemd/system/siglobal.service`:

```ini
[Unit]
Description=SiGlobal
After=network-online.target
Wants=network-online.target

[Service]
User=siglobal
Group=siglobal
EnvironmentFile=/etc/siglobal/siglobal.env
ExecStart=/usr/local/bin/siglobal
Restart=on-failure
RestartSec=3
TimeoutStopSec=45
RuntimeDirectory=siglobal
RuntimeDirectoryMode=0700
StateDirectory=siglobal
StateDirectoryMode=0700
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
ReadWritePaths=/var/lib/siglobal

[Install]
WantedBy=multi-user.target
```

And the environment file at `/etc/siglobal/siglobal.env`, which should be mode `0600` and owned by root. Fill in the encryption key with the output of `openssl rand -base64 32`:

```sh
SIGLOBAL_ENV=production
SIGLOBAL_HTTP_ADDR=127.0.0.1:8080
SIGLOBAL_DATABASE_PATH=/var/lib/siglobal/siglobal.db
SIGLOBAL_BACKUP_DIR=/var/lib/siglobal/backups
SIGLOBAL_MASTER_KEY_SOCKET=/run/siglobal/master.sock
SIGLOBAL_TRUSTED_PROXIES=127.0.0.1
SIGLOBAL_ENCRYPTION_KEY=REPLACE_WITH_GENERATED_BASE64_KEY
```

`TimeoutStopSec` should be longer than `SIGLOBAL_SHUTDOWN_TIMEOUT` (30 s by default). To read the master key on this host:

```sh
sudo -u siglobal siglobal master-key /run/siglobal/master.sock
```

### Reverse proxy and TLS

SiGlobal doesn't terminate TLS. Put it behind a proxy that does, and make sure WebSocket upgrades are forwarded. For nginx:

```nginx
location / {
    proxy_pass http://127.0.0.1:8080;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection $connection_upgrade;
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-For $remote_addr;
    proxy_read_timeout 3600s;
}
```

`$connection_upgrade` comes from a `map` block:

```nginx
map $http_upgrade $connection_upgrade {
    default upgrade;
    '' close;
}
```

Three details matter here:

- `proxy_set_header X-Forwarded-For $remote_addr` stops clients from supplying their own value.
- List the proxy in `SIGLOBAL_TRUSTED_PROXIES`.
- Keep `proxy_read_timeout` well above the heartbeat interval.

### Upgrades

1. Take a backup, or confirm the latest scheduled one is recent.
2. Stop the service. It drains gracefully, and bots reconnect on their own.
3. Replace the binary and start it. Migrations run at startup, and `/health/ready` fails until they've finished.
4. Confirm `/health/ready`, then check `siglobal_active_gateways` and that deliveries are draining.

After a restart, bots reconnect and get a fresh session and `config_sync`. The server doesn't replay dispatch history, so a reconnect restores configuration, not events missed during downtime. Messages already committed to SQLite and queued deliveries remain durable. See [protocol reconnect behavior](protocol.md#resume).

> [!WARNING]
> Downgrading after a migration isn't supported. Restore a backup taken before the upgrade instead.

## Health

| Probe                               | Use                                                                              |
| ----------------------------------- | -------------------------------------------------------------------------------- |
| `GET /health/live`                  | Liveness. The process is up.                                                     |
| `GET /health/ready` (and `/health`) | Readiness: database, migrations, configuration, encryption and delivery workers. |

Readiness returns only success or failure. The reason is in the logs.

## Logging

- **Production** logs use a human-readable console format.
- **Development** logs are JSON on stdout, one object per line, and `SIGLOBAL_ENV=test` also uses JSON.
- `SIGLOBAL_LOG_LEVEL` controls verbosity.
- `SIGLOBAL_LOG_COLOR=true` turns on ANSI color in production terminals.
- `SIGLOBAL_LOG_FORMAT=json` keeps production output machine-readable for log collectors.
- Timestamps are UTC.

Every request has a `request_id`, which is also returned to the client in the response. Credentials and webhook tokens are never logged.

## Metrics

`GET /metrics` exposes Prometheus text format and needs a bearer credential with global `metrics.read`. Metrics carry no user, message, guild or channel identifiers. Counters reset on restart, database-backed gauges are read from SQLite at scrape time, and the active-worker gauge reports the configured worker count.

A Prometheus scrape config:

```yaml
scrape_configs:
    - job_name: siglobal
      metrics_path: /metrics
      authorization:
          credentials_file: /etc/prometheus/siglobal.key
      static_configs:
          - targets: ["siglobal.internal:8080"]
```

### Metric reference

| Metric                                                                                                                                   | Type      | Meaning                                |
| ---------------------------------------------------------------------------------------------------------------------------------------- | --------- | -------------------------------------- |
| `siglobal_active_gateways`                                                                                                               | gauge     | Connected gateway sessions.            |
| `siglobal_registered_guilds`, `siglobal_registered_channels`                                                                             | gauge     | Registrations.                         |
| `siglobal_active_webhooks`                                                                                                               | gauge     | Webhooks in `ACTIVE` status.           |
| `siglobal_pending_deliveries`                                                                                                            | gauge     | Jobs waiting (`PENDING` or `RETRY`).   |
| `siglobal_processing_deliveries`                                                                                                         | gauge     | Jobs being sent.                       |
| `siglobal_delivery_retry_jobs`, `siglobal_delivery_deadletter_jobs`                                                                      | gauge     | Jobs in `RETRY` and `DEAD_LETTER`.     |
| `siglobal_active_workers`                                                                                                                | gauge     | Configured delivery worker count.      |
| `siglobal_database_connections`                                                                                                          | gauge     | Open SQLite connections.               |
| `siglobal_moderation_actions_retained`                                                                                                   | gauge     | Moderation log rows.                   |
| `siglobal_messages_received_total`, `siglobal_messages_processed_total`, `siglobal_messages_rejected_total`                              | counter   | Gateway message intake.                |
| `siglobal_messages_delivered_total`, `siglobal_messages_failed_total`                                                                    | counter   | Delivery outcomes.                     |
| `siglobal_delivery_retries_total`, `siglobal_delivery_deadletter_total`                                                                  | counter   | Retries and dead letters.              |
| `siglobal_webhook_requests_total`, `siglobal_webhook_errors_total`, `siglobal_webhook_rotations_total`, `siglobal_webhook_repairs_total` | counter   | Webhook activity.                      |
| `siglobal_gateway_connections_total`, `siglobal_gateway_disconnections_total`, `siglobal_gateway_failovers_total`                        | counter   | Gateway churn and ownership failovers. |
| `siglobal_api_requests_total`, `siglobal_moderation_actions_total`                                                                       | counter   | REST traffic and moderation actions.   |
| `siglobal_message_processing_seconds`                                                                                                    | histogram | Time to accept a message.              |
| `siglobal_delivery_latency_seconds`                                                                                                      | histogram | Time to deliver to Discord.            |
| `siglobal_websocket_latency_seconds`                                                                                                     | histogram | Gateway ping latency.                  |
| `siglobal_database_operation_seconds`                                                                                                    | histogram | Database operation time.               |

### System-event backlog

The backlog shows up in `siglobal_pending_system_events`, `siglobal_oldest_pending_system_event_age_seconds` and `siglobal_deadletter_system_events`.

- Unknown event types are quarantined instead of blocking later events.
- Handler failures are retried up to five times, then quarantined.
- Quarantined events are kept for the configured delivery-retention period, then removed by the cleanup worker.

To investigate, take a database backup first, then inspect `system_events` (`id`, `event_type`, `resource_id`, `attempt_count`, `last_error`, `dead_lettered_at`).

After deploying the missing or fixed handler, an operator can explicitly requeue an event:

```sql
UPDATE system_events
SET attempt_count = 0, last_error = NULL, dead_lettered_at = NULL
WHERE id = ? AND processed_at IS NULL
```

> [!CAUTION]
> Check that the event and its handler are safe to replay before you requeue anything.

### Suggested alerts

| Condition                                              | Why                                                         |
| ------------------------------------------------------ | ----------------------------------------------------------- |
| `/health/ready` failing for 2 minutes                  | The service can't accept traffic.                           |
| `siglobal_active_gateways == 0` for 5 minutes          | No bot is connected, so no messages are coming in.          |
| `siglobal_pending_deliveries` rising for 10 minutes    | Delivery is behind or stuck.                                |
| `increase(siglobal_delivery_deadletter_total[1h]) > 0` | Messages are failing permanently.                           |
| `increase(siglobal_gateway_failovers_total[15m]) > 3`  | A bot is flapping.                                          |
| `siglobal_active_webhooks` dropping                    | Webhooks are being deleted or are inaccessible.             |
| Any `UNKNOWN` delivery (`GET /v1/deliveries/unknown`)  | An operator decision is needed, and it blocks that channel. |
| No successful backup for 2 intervals                   | Recovery would lose more data than planned.                 |

## Retention

Cleanup runs every `SIGLOBAL_CLEANUP_INTERVAL`.

- Message content and attachment, embed and sticker data are purged after each message's `expires_at`, once no delivery or moderation job is active.
- Delivery mappings and message metadata are kept for `SIGLOBAL_DELIVERY_RETENTION`.
- Audit, moderation, metrics and disconnected-session records use their own settings.
- Pending and ambiguous delivery jobs are never removed by cleanup.
- Expired bans and restrictions are removed too.

## Backup and restore

The service takes a backup at startup and then every `SIGLOBAL_BACKUP_INTERVAL`. Backups use SQLite's online backup API, are checked with `PRAGMA integrity_check`, are stored with mode `0600` in a `0700` directory as `siglobal-*.db`, and are pruned after `SIGLOBAL_BACKUP_RETENTION`.

Copy the backup directory off the host regularly. A backup on the same disk doesn't survive the disk.

> [!WARNING]
> **Never copy the live database file directly.** SQLite WAL state can hold committed data that isn't in the main file.

### To restore

1. Stop SiGlobal and preserve the current database file and logs for diagnosis.
2. Choose a verified `siglobal-*.db` backup and copy it to `SIGLOBAL_DATABASE_PATH`. Set the file to mode `0600` and its directory to `0700`. Remove any leftover `-wal` and `-shm` files next to the old database.
3. Provide the `SIGLOBAL_ENCRYPTION_KEY` that was active when the backup was made. Without it, stored webhook tokens can't be decrypted.
4. Start SiGlobal. Startup verifies and migrates the restored schema before it accepts traffic. Confirm `/health/ready` succeeds.
5. Retrieve the new master key with `siglobal master-key`. It's regenerated at each start.
6. Verify pending delivery jobs, webhook mappings, credentials and moderation history before you return the service to users. Bots reconnect and receive a fresh `config_sync`.

Rehearse this procedure now and then, before you need it.

## Ambiguous delivery outcomes

A delivery whose Discord outcome is uncertain is stored as `UNKNOWN`. It isn't retried automatically, and it blocks later messages to that destination until an operator resolves it.

1. **List them** with `GET /v1/deliveries/unknown` (`system.read`).
2. **Look** at the destination channel in Discord to see whether the message was posted.
3. **Resolve it** with `POST /v1/deliveries/{queue_id}/reconcile` (`system.manage`):
    - Posted: `{"outcome": "DELIVERED", "discord_message_id": "..."}` for a CREATE, or `{"outcome": "DELIVERED"}` for a confirmed EDIT or DELETE.
    - Not posted: `{"outcome": "RETRY"}`.

> [!CAUTION]
> Use `RETRY` only after you've verified that Discord did not apply the operation. Retrying an ambiguous CREATE can post a duplicate.

Every decision is audited, and a resolved job is no longer listed.

## Troubleshooting

| Symptom                                                  | Likely cause and action                                                                                                                              |
| -------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| Server exits at startup naming `SIGLOBAL_ENCRYPTION_KEY` | Production requires a 32-byte base64 key. Set it, or use `SIGLOBAL_ENV=development` locally.                                                         |
| `/health/ready` fails                                    | Read the log for the failing check: database, migration, configuration, encryption or delivery workers.                                              |
| `webhook management is disabled` in the log              | `SIGLOBAL_ENCRYPTION_KEY` isn't set. Set it and restart.                                                                                             |
| Bot connects but receives no channels                    | The channel isn't registered, or the gateway isn't associated with the guild. Check `GET /v1/guilds/{id}/gateways`.                                  |
| Channel stuck in `NEEDS_REPAIR`                          | No healthy webhook. Make sure the owning bot is connected and has **Manage Webhooks**, then trigger `POST /v1/webhooks/{id}/repair`.                 |
| Messages accepted but never delivered                    | Check `siglobal_pending_deliveries`, the channel's webhook status, and `UNKNOWN` deliveries blocking that destination.                               |
| `GATEWAY_NOT_OWNER` or `OWNERSHIP_EXPIRED`               | The bot sent with a stale generation or after losing the lease. Wait for `config_sync`, then use the new generation. The SDKs do this automatically. |
| Every client is rate limited together                    | `SIGLOBAL_TRUSTED_PROXIES` doesn't include your proxy, so all clients share the proxy's IP.                                                          |
| Bot disconnects every few minutes                        | The proxy is closing idle WebSockets. Raise its read timeout above the heartbeat interval.                                                           |
| Webhook `WEBHOOK_UNAVAILABLE`                            | Discord was unreachable or rejected the webhook. Retry shortly and check outbound connectivity to `discord.com`.                                     |
| Restored database but webhooks fail                      | The encryption key doesn't match the one used when the backup was made.                                                                              |
