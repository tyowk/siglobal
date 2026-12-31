# Sharding and bot deployment

How to run one bot across many shards, processes and machines, and how that differs from failover between separate bots.

## One bot installation, many direct process sessions

A SiGlobal gateway stands for one logical bot _installation_, not one Discord shard. You create the installation once and hand its permanent gateway credential (`sg_gateway_...`) to every OS process. The server works out the logical gateway from that credential, so SDK users never configure a gateway ID. Each process opens its own WebSocket with the shared credential and claims a non-overlapping slice of the bot's Discord shards.

```mermaid
flowchart LR
    S0["Discord shard 0"] --> P0["Process 0"] --> W0["SiGlobal WebSocket 0"]
    S1["Discord shard 1"] --> P1["Process 1"] --> W1["SiGlobal WebSocket 1"]
    SN["Discord shard N"] --> PN["Process N"] --> WN["SiGlobal WebSocket N"]
    W0 --> G(["One logical gateway"])
    W1 --> G
    WN --> G
```

Give every process the same permanent gateway `credential` and the same total `shardCount`, and set `shardIDs` to the shards assigned to _that_ process:

```ts
import { SiGlobal } from "@siglobal/client";

const siglobal = new SiGlobal({
	baseURL: process.env.SIGLOBAL_URL!,
	credential: process.env.SIGLOBAL_GATEWAY_CREDENTIAL!,
	shardCount: Number(process.env.DISCORD_SHARD_COUNT),
	shardIDs: process.env.DISCORD_SHARD_IDS!.split(",").map(Number),
	webhooks,
});
await siglobal.login();
```

[`examples/src/multi-process-worker.ts`](../examples/src/multi-process-worker.ts) is a runnable discord.js worker that opens its own direct SiGlobal WebSocket. Run one copy per process with the same `SIGLOBAL_GATEWAY_CREDENTIAL` and `DISCORD_SHARD_COUNT`, and give each its own `DISCORD_SHARD_IDS`.

The same settings exist in Go as the `Credential`, `ShardCount`, and `ShardIDs` fields of `SessionConfig` (plus optional `RESTToken` for REST/setup calls).

> [!TIP]
> The key must carry the global `gateway.connect` permission, and REST setup calls need their own matching permissions. If the bot only needs gateway access at runtime, keep its key limited to that and register guilds and channels with an administrative key outside the bot process.

### Inside each process

Adapt that process's shard events to `ShardMessageSource` / `attachShard()`, or call Go's `Session.Relay` from your event handler. The adapter should normalize IDs, timestamps, authors, replies, attachments, embeds and stickers into a `RelayMessage`, and it should ignore bot and webhook messages to avoid loops. Calling `destroy()` detaches the TypeScript sources.

### What the server enforces

- Shard assignments are validated, and overlap is rejected.
- A logical gateway is limited to **100 connected processes** by default.
- A server instance is limited to **1000 active gateway process connections** by default.
- Guild-specific configuration and operations go to the process that owns that guild's Discord shard.
- Each SDK instance generates and keeps its own process ID for resume.
- Accepted source messages are deduplicated by guild and source message ID. Don't rely on that as a durable delivery guarantee.

## Separate installations and failover

Different bot installations use different gateway IDs (`gwid_...`) and gateway credentials (`sg_gateway_...`). Gateway IDs are public identifiers, not secrets. You can associate several gateways with one channel so a second bot can take over, and only one of them owns the channel at a time.

This is separate from Discord sharding. All the shard processes of one installation share its gateway identity, while independent bots have their own identities and connections.

| You want                        | You create                                                         |
| ------------------------------- | ------------------------------------------------------------------ |
| More capacity for one bot       | More processes under **one** gateway                               |
| A backup bot that can take over | A **second, independent** gateway associated with the same channel |

## Multi-process and multi-machine workers

Every worker connects straight to the SiGlobal server. You don't need a gateway-owner relay or an application-level message broker. Deploy each worker with the same gateway credential (`sg_gateway_...`), the same shard count, and a unique shard assignment. Keep the credential in a secret manager and use TLS for remote connections. If you choose to broker Discord events anyway, that's an application-level alternative and not something SiGlobal requires.

### Ownership across processes

Channel ownership is stored against the logical gateway. Lease renewal and eligibility, though, belong to the process that owns the channel's Discord shard, and a process heartbeat renews only the leases for its own shards.

If that process disappears, its siblings can't keep those leases alive or take those channels. After the lease expires, another eligible gateway with a live process for that shard can take ownership. The ownership generation goes up on transfer, which fences off events from the former owner.

`release_ownership` is intentionally gateway-wide. It drains every process of that gateway before handing channels over.

Configure webhook create and delete callbacks in every worker, so the process that receives a guild's configuration can service that guild's webhook requests.

> [!IMPORTANT]
> Run one SiGlobal server process per SQLite database as well. The server's ownership state, rate limits and connection sessions are process-local.

## Reconnect behavior

The TypeScript `SiGlobal` wrapper reconnects on its own with bounded exponential backoff and jitter, resumes the same process session when it can, and rebuilds ownership from `config_sync`. The Go `Session` keeps its process and resume identity when callers reconnect with `Connect`.

The server doesn't replay dispatch history, so messages or webhook requests that happened while you were disconnected can't be recovered from an event log. Treat a network failure during message submission as _ambiguous_, and don't retry blindly.

See the [gateway protocol](protocol.md#resume) and the [delivery guarantees](architecture.md#delivery-guarantees).
