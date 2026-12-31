# Security

How SiGlobal handles credentials, permissions and data, plus a checklist for hardening a deployment.

## Credentials

| Credential         | Format        | Stored as              | Lifetime                                                                |
| ------------------ | ------------- | ---------------------- | ----------------------------------------------------------------------- |
| Runtime master key | `sg_master_`  | Memory only            | Regenerated at every start. Never logged or written to disk.            |
| REST API key       | `sg_rest_`    | SHA-256 hash           | Until revoked or expired. 256-bit random, shown once.                   |
| Gateway credential | `sg_gateway_` | SHA-256 hash           | One permanent credential tied to a gateway and shared by its processes. |
| Gateway ID         | `gwid_`       | Plain identifier       | Public/non-secret identifier for the logical gateway.                   |
| Webhook token      | Discord       | AES-256-GCM ciphertext | Until the webhook is removed.                                           |

A few rules behind that table:

- You fetch the master key locally with `siglobal master-key`, over a Unix socket created with mode `0600`. It's for bootstrapping, and it's never accepted for gateway connections. Once you've created your administrative keys, set `SIGLOBAL_MASTER_KEY_SOCKET=-` to disable retrieval.
- Only `Authorization: Bearer` is accepted. Credentials in the query string are ignored.
- Every authentication failure returns the same generic `401`, and failed attempts are throttled per client IP (10 per minute) before the server answers `429`.
- REST endpoints accept only `sg_rest_` keys (and the master key for bootstrap). `sg_gateway_` credentials are rejected on REST.
- Gateway WebSocket authentication accepts only the gateway's own permanent `sg_gateway_` credential with the global `gateway.connect` permission. REST keys and master keys are rejected. The client sends no gateway ID and no temporary credential.
- Gateway IDs (`gwid_...`) are public identifiers, not secrets; never treat them as credentials.
- Processes of one logical bot installation share a gateway credential. Give each process only that scoped gateway credential, never an administrative REST key. The server validates non-overlapping shard assignments and routes each guild's operations to its assigned process.

## Permissions

Permissions are deny-by-default. There are 26 named permissions, listed in the [API reference](api.md#permissions).

- A key can grant only permissions it holds itself, in the same or a narrower scope, so privileges can't be escalated. Denied escalation attempts are audited.
- A grant can be scoped to a single guild. A guild-scoped grant never satisfies a global check, and out-of-scope resources answer `404` so their existence isn't revealed.
- Give every tool the narrowest key that works, and set `expires_at` on keys for short-lived work.
- Revocation takes effect on the very next request.

## Data protection

- **Webhook tokens** are encrypted with AES-256-GCM, using a random nonce and the webhook ID as authenticated data. They never show up in API responses, logs or audit records, and they're held in a type that prints `[REDACTED]` if anything ever formats it.
- **The encryption key**, `SIGLOBAL_ENCRYPTION_KEY`, must be exactly 32 random bytes in standard base64. Production refuses to start without it. Back it up separately from the database, because backups can't be decrypted without it.
- **File permissions:** the database file, backups and the master-key socket are created owner-only (`0600`, and `0700` for directories).
- **Media:** only references to Discord media are stored, never the files. Message content is purged after `SIGLOBAL_MESSAGE_RETENTION`.
- **Logs:** audit and moderation logs are append-only, since database triggers reject updates, and they're kept apart from application logs.

## Input and output safety

- Request bodies are size limited: 1 MiB over REST and `SIGLOBAL_WEBSOCKET_MAX_PACKET_BYTES` over the gateway. REST bodies reject unknown fields and trailing data.
- Names and file names lose control characters and bidirectional-override characters.
- Attachment, avatar and sticker URLs must be on `cdn.discordapp.com` or `media.discordapp.net`, over https, with no credentials or ports. Embeds are rebuilt from a whitelist of known fields.
- Delivery sets `allowed_mentions.parse` to empty, so forwarded `@everyone`, `@here`, role and user mentions never ping.
- Discord webhook calls never follow redirects, and request and response sizes are bounded.
- Messages from webhooks, including this network's own deliveries, are refused to prevent loops.
- Webhook registration is verified with Discord, so a gateway can't point a channel at a webhook that belongs somewhere else.
- Responses carry `Cache-Control: no-store`, `X-Content-Type-Options: nosniff` and `Referrer-Policy: no-referrer`.

## Abuse controls

- Per-user, per-guild and per-channel message rate limits, and an optional blocked-terms filter.
- REST rate limits per client IP (120 per minute) and per API key (60 per minute).
- Global bans, guild and channel restrictions with expiry, guild and channel suspension, and directional guild exclusions.
- Gateways are fenced by ownership generation, so a stale or partitioned bot can't submit messages.

## Hardening checklist

### Network

- [ ] Run behind a TLS-terminating reverse proxy. SiGlobal itself serves plain HTTP and WebSocket, so use `https://` and `wss://` for everything outside the host.
- [ ] Bind `SIGLOBAL_HTTP_ADDR` to loopback or a private interface.
- [ ] Set `SIGLOBAL_TRUSTED_PROXIES` to your proxy's address, and make sure the proxy overwrites any client-supplied `X-Forwarded-For`.
- [ ] Don't expose `/metrics` publicly. It needs `metrics.read`, but scrape it over a private network anyway.

### Secrets

- [ ] Generate `SIGLOBAL_ENCRYPTION_KEY` with `openssl rand -base64 32`, keep it in a secret manager and back it up separately from the database.
- [ ] Create administrative keys from the master key, then disable the socket (`SIGLOBAL_MASTER_KEY_SOCKET=-`) or restrict it with filesystem permissions.
- [ ] Keep gateway credentials and REST API keys in your secret manager, never in source control. Gateway IDs are not secrets.
- [ ] Rotate keys by creating a new one, switching the consumer over, then revoking the old one.

### Host

- [ ] Run as a dedicated unprivileged user that owns the data directory (`0700`).
- [ ] Keep `SIGLOBAL_ENV=production`, which is the default.
- [ ] Keep the database on a local disk, not a network filesystem.
- [ ] Take backups and test them. See [Operations](operations.md#backup-and-restore).

### Discord

- [ ] Grant bots only **View Channel**, **Read Message History** and **Manage Webhooks** in connected channels. Never Administrator.
- [ ] Don't log gateway `webhook_register` and `webhook_update` packets in your own bots, because they contain webhook tokens.

## Reporting a vulnerability

Please report security issues privately to the repository owner, not in a public issue.
