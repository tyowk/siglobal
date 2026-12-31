# Configuration

SiGlobal is configured entirely through environment variables. There's no configuration file. `.env.example` is only a template, and SiGlobal doesn't load it itself, so export the variables from your shell or process supervisor (systemd `EnvironmentFile=`, Docker `--env-file` and so on).

Invalid configuration stops the process at startup and reports **every** problem at once, so you don't have to fix them one at a time. Durations use Go syntax, such as `30s`, `90m` or `168h`.

## Contents

- [Core](#core)
- [Keys](#keys)
- [Gateway (WebSocket)](#gateway-websocket)
- [Webhooks and delivery](#webhooks-and-delivery)
- [Message limits](#message-limits)
- [Retention and maintenance](#retention-and-maintenance)
- [HTTP server](#http-server)
- [Example](#example)

## Core

| Variable                 | Default              | Description                                                                                                 |
| ------------------------ | -------------------- | ----------------------------------------------------------------------------------------------------------- |
| `SIGLOBAL_ENV`           | `production`         | `production`, `development` or `test`. Production requires an encryption key and an https Discord API base. |
| `SIGLOBAL_HTTP_ADDR`     | `127.0.0.1:8080`     | Listen address as `host:port`. Bind to loopback and terminate TLS in a reverse proxy.                       |
| `SIGLOBAL_DATABASE_PATH` | `./data/siglobal.db` | SQLite database file. Its directory is created with mode `0700`.                                            |
| `SIGLOBAL_LOG_LEVEL`     | `info`               | `trace`, `debug`, `info`, `warn` or `error`.                                                                |
| `SIGLOBAL_LOG_COLOR`     | `false`              | Turns on ANSI color for production pretty-console output. Keep it off for redirected or container output.   |
| `SIGLOBAL_LOG_FORMAT`    | `auto`               | `auto` picks pretty console logs in production and JSON otherwise. `json` forces JSON for log collectors.   |

Development and test logs are newline-delimited JSON. Production defaults to human-readable console logs, and timestamps are UTC. The log format is chosen centrally, so if you collect production logs as JSON, set `SIGLOBAL_LOG_FORMAT=json`.

## Keys

| Variable                     | Default              | Description                                                                                                                                                                                        |
| ---------------------------- | -------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `SIGLOBAL_ENCRYPTION_KEY`    | empty                | Standard base64 of exactly 32 random bytes (`openssl rand -base64 32`). Required in production. Without it, webhook management and delivery are disabled. Back it up separately from the database. |
| `SIGLOBAL_MASTER_KEY_MODE`   | `ephemeral`          | The only supported mode. The master key is generated at each start and held in memory.                                                                                                             |
| `SIGLOBAL_MASTER_KEY_SOCKET` | `./data/master.sock` | Unix socket (mode `0600`) that `siglobal master-key` reads. Use `-` to disable local retrieval.                                                                                                    |

## Gateway (WebSocket)

| Variable                              | Default  | Constraints               | Description                                                                                                                                         |
| ------------------------------------- | -------- | ------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| `SIGLOBAL_WEBSOCKET_ENABLED`          | `true`   |                           | Disable it to run the REST API without the bot gateway.                                                                                             |
| `SIGLOBAL_HEARTBEAT_INTERVAL`         | `30s`    | greater than 0            | Heartbeat interval sent to bots.                                                                                                                    |
| `SIGLOBAL_HEARTBEAT_TIMEOUT`          | `90s`    | greater than the interval | A session with no heartbeat for this long is closed.                                                                                                |
| `SIGLOBAL_RESUME_WINDOW`              | `6h`     | greater than zero         | How long a disconnected process session can be resumed. Separate from heartbeat liveness.                                                           |
| `SIGLOBAL_SESSION_RETENTION`          | `6h`     | greater than zero         | How long disconnected session records stay before cleanup.                                                                                          |
| `SIGLOBAL_OWNERSHIP_LEASE`            | `90s`    | greater than the interval | Channel ownership lease. Each process heartbeat renews only the channel leases for that process's assigned shards. This is also the failover delay. |
| `SIGLOBAL_WEBSOCKET_MAX_PACKET_BYTES` | `262144` | 4096 to 8388608           | Largest accepted gateway packet.                                                                                                                    |
| `SIGLOBAL_WEBSOCKET_MAX_CONNECTIONS`  | `1000`   | 1 to 100000               | Global cap on active gateway process connections.                                                                                                   |

> [!TIP]
> `SIGLOBAL_OWNERSHIP_LEASE` doubles as your failover delay. A shorter lease means a faster takeover when a bot dies, at the cost of less slack for slow heartbeats.

## Webhooks and delivery

| Variable                          | Default                       | Constraints         | Description                                                                            |
| --------------------------------- | ----------------------------- | ------------------- | -------------------------------------------------------------------------------------- |
| `SIGLOBAL_WEBHOOK_POOL_SIZE`      | `3`                           | 1 to 15             | Webhooks per channel. 15 is Discord's per-channel limit.                               |
| `SIGLOBAL_WEBHOOK_PROBE_INTERVAL` | `30m`                         | greater than 0      | How often stored webhooks are probed against Discord (staggered, at most 10 per pass). |
| `SIGLOBAL_DISCORD_API_BASE`       | `https://discord.com/api/v10` | https in production | Discord API base. Override only for testing.                                           |
| `SIGLOBAL_DELIVERY_WORKERS`       | `8`                           | 1 to 256            | Concurrent delivery workers.                                                           |
| `SIGLOBAL_DELIVERY_MAX_ATTEMPTS`  | `10`                          | 1 to 100            | Attempts before a retryable delivery becomes `DEAD_LETTER`.                            |

> [!WARNING]
> Database schema changes are only supported through the documented migration path for a release. Existing local/development databases are not automatically upgraded across schema revisions; back up any data you need and recreate the local database before starting a newer build.

## Message limits

Token buckets protect the network from floods. Each one takes a burst size and a window.

| Variable                          | Default | Constraints       | Description                                                                                                                                                       |
| --------------------------------- | ------- | ----------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `SIGLOBAL_MESSAGE_USER_BURST`     | `5`     | 1 to 100000       | Messages per author within the window.                                                                                                                            |
| `SIGLOBAL_MESSAGE_USER_WINDOW`    | `10s`   | greater than 0    | Window for the per-author limit.                                                                                                                                  |
| `SIGLOBAL_MESSAGE_GUILD_BURST`    | `100`   | 1 to 1000000      | Messages per source guild within the window.                                                                                                                      |
| `SIGLOBAL_MESSAGE_GUILD_WINDOW`   | `10s`   | greater than 0    | Window for the per-guild limit.                                                                                                                                   |
| `SIGLOBAL_MESSAGE_CHANNEL_BURST`  | `25`    | 1 to 1000000      | Messages per source channel within the window.                                                                                                                    |
| `SIGLOBAL_MESSAGE_CHANNEL_WINDOW` | `10s`   | greater than 0    | Window for the per-channel limit.                                                                                                                                 |
| `SIGLOBAL_MESSAGE_BLOCKED_TERMS`  | empty   | at most 100 terms | Comma-separated, case-insensitive terms. A message containing one is rejected with `MESSAGE_FILTERED`. Each term is at most 100 bytes with no line breaks or NUL. |

## Retention and maintenance

| Variable                           | Default          | Description                                                                                    |
| ---------------------------------- | ---------------- | ---------------------------------------------------------------------------------------------- |
| `SIGLOBAL_MESSAGE_RETENTION`       | `168h`           | How long message content and attachment, embed and sticker data are kept (7 days).             |
| `SIGLOBAL_DELIVERY_RETENTION`      | `168h`           | How long delivery mappings and message metadata are kept.                                      |
| `SIGLOBAL_AUDIT_RETENTION`         | `8760h`          | Audit log retention (1 year).                                                                  |
| `SIGLOBAL_MODERATION_RETENTION`    | `43800h`         | Moderation history retention (5 years).                                                        |
| `SIGLOBAL_METRICS_RETENTION`       | `720h`           | Retention of metrics and disconnected session records (30 days).                               |
| `SIGLOBAL_CLEANUP_INTERVAL`        | `1h`             | How often the retention worker runs.                                                           |
| `SIGLOBAL_VACUUM_INTERVAL`         | `24h`            | How often SQLite free-space thresholds are checked. Set to `0s` to disable VACUUM maintenance. |
| `SIGLOBAL_VACUUM_MIN_FREE_PAGES`   | `1000`           | Minimum number of reusable SQLite pages required before VACUUM runs.                           |
| `SIGLOBAL_VACUUM_MIN_FREE_PERCENT` | `20`             | Minimum percentage of database pages that must be free before VACUUM runs (1 to 100).          |
| `SIGLOBAL_BACKUP_DIR`              | `./data/backups` | Backup directory (mode `0700`, files `0600`).                                                  |
| `SIGLOBAL_BACKUP_INTERVAL`         | `24h`            | Interval between online backups. One is also taken at startup.                                 |
| `SIGLOBAL_BACKUP_RETENTION`        | `720h`           | Backups older than this are deleted.                                                           |
| `SIGLOBAL_CACHE_MAX_ENTRIES`       | `50000`          | Bound for in-memory caches (1 to 10000000). Caches are rebuilt from SQLite after a restart.    |

### About VACUUM

Retention deletes rows, but SQLite normally keeps the freed pages for reuse, so the database file may not shrink right away. VACUUM rebuilds the file and can reclaim that space.

The worker checks immediately at startup, then no more often than the configured interval while the process runs, and only when **both** free-page thresholds are met. It can use a lot of I/O and temporarily needs extra disk space. On large databases, use conservative thresholds and schedule it for a quieter period.

## HTTP server

| Variable                            | Default | Description                                                                                                 |
| ----------------------------------- | ------- | ----------------------------------------------------------------------------------------------------------- |
| `SIGLOBAL_HTTP_READ_HEADER_TIMEOUT` | `10s`   | Time allowed to read request headers.                                                                       |
| `SIGLOBAL_HTTP_READ_TIMEOUT`        | `30s`   | Time allowed to read a whole request.                                                                       |
| `SIGLOBAL_HTTP_WRITE_TIMEOUT`       | `30s`   | Time allowed to write a response. WebSocket sessions are long-lived and are governed by heartbeats instead. |
| `SIGLOBAL_HTTP_IDLE_TIMEOUT`        | `120s`  | Keep-alive idle timeout.                                                                                    |
| `SIGLOBAL_SHUTDOWN_TIMEOUT`         | `30s`   | Time allowed for graceful shutdown before connections are closed.                                           |
| `SIGLOBAL_TRUSTED_PROXIES`          | empty   | Comma-separated IPs and CIDRs of reverse proxies whose `X-Forwarded-For` is trusted.                        |

### Why trusted proxies matter

Failed-authentication throttling is per client IP, which makes `SIGLOBAL_TRUSTED_PROXIES` a security setting.

| Situation                                | What happens                                                                |
| ---------------------------------------- | --------------------------------------------------------------------------- |
| Left empty                               | The connecting address is used                                              |
| Your proxy isn't listed                  | Every client appears to come from the proxy and they all share one throttle |
| You list a proxy that clients can bypass | Clients can spoof their IP                                                  |

## Example

A typical production environment. Take the encryption key from your secret store rather than pasting it into a file you commit.

```sh
SIGLOBAL_ENV=production
SIGLOBAL_HTTP_ADDR=127.0.0.1:8080
SIGLOBAL_DATABASE_PATH=/var/lib/siglobal/siglobal.db
SIGLOBAL_BACKUP_DIR=/var/lib/siglobal/backups
SIGLOBAL_MASTER_KEY_SOCKET=/run/siglobal/master.sock
SIGLOBAL_TRUSTED_PROXIES=127.0.0.1
SIGLOBAL_ENCRYPTION_KEY=...
```
