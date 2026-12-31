# Architecture

SiGlobal is one Go process with an embedded SQLite database. Bots feed it messages over WebSocket, and its own workers deliver them through Discord webhooks.

```mermaid
flowchart TB
  subgraph Clients
    BOT1["Bot (gateway 1)"]
    BOT2["Bot (gateway 2)"]
    OPS["Operator tooling"]
  end
  subgraph Process["SiGlobal process"]
    API["REST API<br/>auth, permissions, rate limits"]
    GW["WebSocket gateway<br/>sessions, heartbeats, ownership"]
    MSG["Message processor<br/>validate, filter, dedupe, ban checks"]
    ROUTE["Router<br/>destination snapshot"]
    WH["Webhook manager<br/>pools, health, repair"]
    DEL["Delivery workers"]
    MAINT["Maintenance<br/>retention, backups, probes"]
    DB[("SQLite<br/>writer + reader pools")]
  end
  DISCORD["Discord webhooks"]
  BOT1 & BOT2 --> GW
  OPS --> API
  GW --> MSG --> ROUTE --> DB
  API --> DB
  GW --> WH
  WH --> DB
  DB --> DEL --> DISCORD
  MAINT --> DB
```

## Contents

- [Packages](#packages)
- [Storage](#storage)
- [Sharding and gateway identity](#sharding-and-gateway-identity)
- [Channel ownership](#channel-ownership)
- [Message pipeline](#message-pipeline)
- [Routing](#routing)
- [Webhooks](#webhooks)
- [Delivery guarantees](#delivery-guarantees)
- [Design decisions](#design-decisions)
- [Limits and scaling](#limits-and-scaling)

## Packages

| Package                            | Responsibility                                                                                                  |
| ---------------------------------- | --------------------------------------------------------------------------------------------------------------- |
| `cmd/siglobal`                     | Entry point and the `master-key` command.                                                                       |
| `internal/app`                     | Wires everything together and owns startup, readiness and graceful shutdown.                                    |
| `internal/config`                  | Environment configuration with fail-closed validation.                                                          |
| `internal/api`                     | HTTP router, middleware (request IDs, panic recovery, body limits, security headers, rate limits) and handlers. |
| `internal/auth`                    | API keys, logical gateways, the runtime master key, permissions and guild scoping.                              |
| `internal/gateway`                 | WebSocket protocol, sessions, heartbeats and channel ownership.                                                 |
| `internal/registry`                | Guilds, channels and gateway associations.                                                                      |
| `internal/webhook`                 | Encrypted webhook storage, Discord verification, rotation, health and repair.                                   |
| `internal/message`                 | Validation and filtering, deduplication, bans, policy checks and message storage.                               |
| `internal/routing`                 | Destination resolution, the routing cache and network exclusions.                                               |
| `internal/delivery`                | Delivery queue, workers, retry policy and message formatting.                                                   |
| `internal/moderation`              | Global bans and guild and channel restrictions.                                                                 |
| `internal/audit`                   | Append-only audit records.                                                                                      |
| `internal/maintenance`             | Retention and cleanup.                                                                                          |
| `internal/backup`                  | Scheduled, verified online backups.                                                                             |
| `internal/systemevents`            | Durable event dispatch with bounded retries and dead-letter quarantine.                                         |
| `internal/metrics`                 | Prometheus counters, gauges and histograms.                                                                     |
| `internal/database`                | SQLite pools, transactions and embedded migrations.                                                             |
| `clients/go`, `clients/typescript` | The Go and TypeScript SDKs.                                                                                     |

## Storage

SQLite runs in WAL mode with two pools:

- The **writer** pool has a single connection and uses `BEGIN IMMEDIATE`, so writes are serialized and never fail with `SQLITE_BUSY` on a lock upgrade.
- The **reader** pool is `query_only`.

> [!CAUTION]
> Never query the writer pool from inside a write transaction.

Other things worth knowing:

- Migrations are embedded and run at startup. A dirty or out-of-date schema makes `/health/ready` fail.
- `messages.id` is the global message ID, a UUIDv7 generated by the server. Other tables use integer row IDs.
- There are no foreign keys from `messages` or `message_deliveries` to guilds or channels, so removing a registration never silently drops stored messages. Registry tables (channels, webhooks, ownership, associations) cascade from guilds.
- `audit_logs` and `moderation_logs` reject `UPDATE` through triggers. Retention may still `DELETE`.
- Partial unique indexes enforce one active ban per user, one CREATE job per delivery, and one active job per delivery and operation.
- `UNIQUE(global_message_id, destination_channel_id)` makes a duplicate logical delivery impossible, even if routing ran twice.

Everything durable lives in SQLite. In-memory state (caches, rate limiters, webhook failure streaks and cooldowns) is rebuilt after a restart and is bounded by `SIGLOBAL_CACHE_MAX_ENTRIES`.

## Sharding and gateway identity

One logical bot installation uses one gateway ID (`gwid_...`, public identifier) and one permanent gateway credential (`sg_gateway_...`). Several OS processes can connect directly to the same gateway. Each has a server-generated process ID and claims a non-overlapping subset of the Discord shard IDs.

By default the server:

- validates shard assignments
- limits each gateway to 100 active processes
- limits each server instance to 1000 active gateway process connections
- routes guild configuration and gateway operations to the process assigned that guild's Discord shard

Inside a process, Discord shards can feed one `SiGlobal` instance through `attachShard()`, or call Go's `Session.Relay`. Across processes or machines, every process uses the same gateway credential and its own shard assignment. No application-level gateway owner or relay broker is needed. REST administration uses separate `sg_rest_` keys; gateway credentials are accepted only by the WebSocket gateway. The [sharding guide](sharding.md) has the process configuration and SDK examples.

## Channel ownership

Each registered channel has at most one **owning gateway**. It holds a lease renewed by the live process assigned to that channel's Discord shard. A process heartbeat renews only its own shard leases, so siblings can't keep a failed process's leases alive. When ownership changes, the channel's `ownership_generation` goes up as a fencing token, and the former owner can no longer submit new events.

- **A disconnect doesn't revoke ownership immediately.** The lease runs out (`SIGLOBAL_OWNERSHIP_LEASE`, default 90 s) and the channel then moves to the least-loaded connected, associated gateway. A bot that reconnects before then keeps its channels and generations unchanged.
- **Planned restarts can hand channels over at once** with the `gateway_status` operation and `release_ownership`.
- **Suspending a guild or channel expires its leases immediately.** Generations are kept so stale events can still be rejected. Ownership needs both the guild and the channel to be `ACTIVE`.
- **Resume keeps the session ID and sequence numbers but doesn't replay dispatch events.** The server resends `config_sync` as an authoritative configuration snapshot, and it doesn't recover events missed while disconnected. See [protocol reconnect behavior](protocol.md#resume).

## Message pipeline

`message_create` goes through these stages. A failure returns an error under the event ID and leaves the connection open.

1. Decode and validate the payload, repairing what can be repaired ([Messages](messages.md)).
2. Check that the gateway owns the channel at the quoted generation.
3. Check that the guild and channel are registered, consistent and not suspended.
4. Deduplicate on `(source_guild_id, source_message_id)`.
5. Refuse webhook-authored messages, including this network's own.
6. Check global bans and guild and channel restrictions.
7. Apply rate limits and the blocked-terms policy.
8. Assign a global message ID and update the author's profile.
9. In **one transaction**: store the message, resolve destinations, and write a delivery row and a CREATE job for each destination.
10. Acknowledge, then wake the delivery workers.

A message is never acknowledged without its deliveries, and the acknowledgement is sent only after the commit.

## Routing

The router resolves destinations _inside_ the acceptance transaction and writes one delivery row per destination, so the decision is a stable snapshot.

Eligible destinations and exclusions sit in a memory cache. Every registry change, every channel entering or leaving `NEEDS_REPAIR` and every exclusion change invalidates it immediately, and a 30-second TTL acts as a safety net. Delivery IDs are assigned under the single write lock, so for any destination, ordering by delivery ID reproduces acceptance order.

## Webhooks

Each channel keeps a pool of webhooks (`SIGLOBAL_WEBHOOK_POOL_SIZE`, default 3, maximum 15). The owning bot creates them, and they're verified against Discord on registration. Tokens are encrypted with AES-256-GCM in a versioned format, with a random nonce and the webhook ID bound in as authenticated data, so a ciphertext copied onto another row won't decrypt.

Rotation hands out the next healthy webhook round-robin and skips any that are cooling down after a `429`. The health rules:

| Discord response                          | Effect                                                      |
| ----------------------------------------- | ----------------------------------------------------------- |
| `404`                                     | Webhook marked `DELETED`.                                   |
| `401`, `403`                              | Marked `INACCESSIBLE`. A `403` is never treated as deleted. |
| `429`                                     | Cooldown taken from `Retry-After`.                          |
| Three consecutive `5xx` or network errors | Marked `UNAVAILABLE`.                                       |
| Other `4xx`                               | Recorded only.                                              |

A background probe checks stored webhooks every `SIGLOBAL_WEBHOOK_PROBE_INTERVAL`, so deletions get noticed even on idle channels, and a webhook that probes healthy goes back into rotation.

### When a channel needs repair

A channel with no healthy webhook becomes `NEEDS_REPAIR`. New messages aren't routed to it, queued messages stay queued, and its owner receives `webhook_create` or `webhook_repair`. A channel with fewer healthy webhooks than the pool size is topped up.

- Requests are limited to one per channel per minute and wait for a connected owner.
- Once a replacement registers, the channel returns to `ACTIVE` and dead records are purged.
- Each reconciliation pass continues across all channels and returns and logs aggregated channel failures.
- An unowned channel stays flagged for repair and is retried on later passes.
- When an owner is known, a full or closed gateway send queue is reported as unavailable. No cooldown starts, so the next monitor pass retries it.

## Delivery guarantees

- A message is durable before it's acknowledged.
- Delivery is at-least-once for retryable failures.
- Ambiguous outcomes (a network error after a request was sent, or a success without a message ID) are stored as `UNKNOWN` and never retried automatically, so Discord isn't asked to create a duplicate.
- Per-channel ordering holds: an earlier unfinished delivery to a destination blocks later ones.
- A job's `PROCESSING` lease is reclaimed after a crash, so work isn't lost.
- Source messages can hold 4000 characters but webhooks accept 2000, so the formatter truncates to Discord's limit at send time.

## Design decisions

- **Registration is an explicit REST action.** Bots can't register guilds or channels, or change status, over the WebSocket. A guild administrator who wants self-service can be given a key limited to their guild, which can register that guild and its channels.
- **Authors come from the authenticated gateway event**, never from administrative input.
- **Channels are granted only to associated gateways.** Associating a gateway is an operator action, because an owning gateway can submit messages as the guild.
- **Revoking a gateway** disconnects all its live process sessions and hands its channels to others.
- **Revocation is immediate.** API-key status and revocation are checked against SQLite on every request, and only permission grants use a bounded cache.
- **Delivery doesn't require the destination bot to be online.** It uses webhooks that the server calls itself.
- **The runtime master key is never written to disk.** It's exposed only through a permission-restricted local Unix socket.

## Limits and scaling

SiGlobal is designed as a **single server instance** per SQLite database.

- One logical bot installation can connect through multiple bot processes and machines.
- Each bot process keeps its own direct WebSocket connection to the SiGlobal server.
- Processes for the same logical gateway share the same gateway ID and persistent gateway credential.
- Shard assignments must not overlap.
- One SiGlobal server process per SQLite database is supported.
- Server clustering and shared multi-process server state are **not supported**.

SQLite's single writer, process-local rate limiters, and in-memory ownership/session state all assume exactly one server process per database.

> [!IMPORTANT]
> Don't run two instances against the same database file, and don't put the database on a network filesystem.

Scale within one process with `SIGLOBAL_DELIVERY_WORKERS`. Throughput is bounded by the single writer, Discord's per-webhook rate limits and your webhook pool size.

High availability applies to the **bots** (several gateways per channel with automatic failover), not to the server. Run the server under a supervisor that restarts it, keep verified backups, and follow the recovery procedure in [Operations](operations.md).
