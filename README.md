<div align="center">

# SiGlobal

**Connect Discord channels across servers, with one small Go binary.**

_Bots send messages to one SiGlobal server over WebSocket. The server checks and stores each one, then delivers it through Discord webhooks._

</div>

<br>

SiGlobal is a Go server with an embedded SQLite database. Its protocol is plain JSON, and the Go and TypeScript SDKs don't depend on any Discord library, so you can bring whichever one you like.

> [!IMPORTANT]
> Before deploying, read the [security](docs/security.md), [operations](docs/operations.md), and [configuration](docs/configuration.md) docs. SiGlobal currently supports one server process per SQLite database, and database schema upgrades are only supported through the documented migration path for a release.

## What it does

- **Relays what people actually post.** Messages, replies, attachments, embeds and stickers, plus message edits and deletes.
- **Looks tidy and stays quiet.** Relays are formatted as Discord Components V2 cards, and mentions are suppressed so nothing pings.
- **Saves first, acknowledges second.** Messages and delivery jobs are stored before the source bot gets its acknowledgement.
- **Retries the right things.** Known temporary delivery failures are retried. If Discord's answer is ambiguous, the job is marked `UNKNOWN` and is _not_ retried automatically.
- **Keeps track of who's in charge.** Channel ownership uses leases and generation fencing, and you can associate several gateways with a channel so a second bot can take over.
- **Takes care of the boring safety work.** Webhook tokens are encrypted at rest, and you get moderation, permissions, metrics, backups and recovery tools.

For filtering rules see [Messages](docs/messages.md), and for delivery guarantees see [Architecture](docs/architecture.md).

## Sharding and supported deployments

Use one gateway credential (`sg_gateway_...`) for each logical bot installation. Every OS process connects directly to SiGlobal with its own internally managed process identity and a non-overlapping shard assignment. Discord shards that live inside one OS process share one SiGlobal session. Use separate `sg_rest_` keys for REST administration.

The server tracks each process separately, rejects overlapping shard ownership, and sends events only to the process assigned to the relevant shard. A process can resume its session for up to six hours by default. That grace period is separate from the heartbeat liveness timeout.

> [!IMPORTANT]
> SiGlobal is designed to run as **one server process per SQLite database**. Never run several server instances against the same SQLite file.

The [sharding guide](docs/sharding.md) has the exact patterns and boundaries.

## Quick start (local development)

You need Go 1.27.3 or newer. SQLite is embedded, so no C toolchain is required.

```sh
git clone https://github.com/tyowk/siglobal.git
cd siglobal
make build

# Local development only (no encryption key required in development mode).
export SIGLOBAL_ENV=development
./bin/siglobal
```

From another terminal, check that it's ready:

```sh
curl -s http://localhost:8080/health/ready
```

Production is the default environment, and it requires `SIGLOBAL_ENCRYPTION_KEY`. Generate one with `openssl rand -base64 32` and store it separately from your database backup. The [getting-started guide](docs/getting-started.md) goes on to API keys, gateway registration and bot setup.

## SDKs

The TypeScript SDK has a high-level client and `attachShard()` for feeding several shards into one process:

```ts
import { SiGlobal, type ShardMessageSource } from "@siglobal/client";

const siglobal = new SiGlobal({
	baseURL,
	credential: gatewayCredential,
	webhooks: { create, delete: remove },
});

await siglobal.login();
await siglobal.setup({ guild, channel });

declare const shardSources: ShardMessageSource[];
const detachSources = shardSources.map(source => siglobal.attachShard(source));
```

Adapt each Discord shard to a `ShardMessageSource` before you attach it. The [sharding guide](docs/sharding.md) explains that contract and links to a complete discord.js example.

The Go SDK offers `Session` for relaying messages and tracking ownership. It resumes when the server still has the session. After a server restart it connects with a fresh one. `Session.Connect(ctx)` makes a single attempt, and `Session.Run(ctx)` manages reconnects for you.

> [!NOTE]
> Neither SDK automatically replays message submissions whose outcome was ambiguous.

| SDK        | Package or path                                 | Requirements                                                       |
| ---------- | ----------------------------------------------- | ------------------------------------------------------------------ |
| TypeScript | `clients/typescript` (not published to npm yet) | Node.js 18+ for REST, Node.js 22+ for the native WebSocket adapter |
| Go         | `github.com/tyowk/siglobal/clients/go`          | Go 1.27.3+                                                         |

Next, read the [TypeScript SDK guide](clients/typescript/README.md) or the [Go SDK guide](clients/go/README.md). The [examples](examples) folder has a two-bot discord.js setup that shows bot failover.

## REST API

Administrative routes live under `/v1` and need `Authorization: Bearer <key>`. Health probes are public, and `/metrics` needs the `metrics.read` permission.

| Area       | Routes                                                    |
| ---------- | --------------------------------------------------------- |
| API keys   | `/v1/apikeys`                                             |
| Gateways   | `/v1/gateways`                                            |
| Guilds     | `/v1/guilds`                                              |
| Channels   | `/v1/channels`                                            |
| Webhooks   | `/v1/webhooks`                                            |
| Messages   | `/v1/messages`                                            |
| Moderation | `/v1/users`, guild and channel restrictions               |
| Routing    | `/v1/routing/exclusions`                                  |
| Deliveries | `/v1/deliveries/unknown`, `/v1/deliveries/{id}/reconcile` |
| Gateway    | `GET /v1/gateway` (WebSocket)                             |
| Probes     | `/health`, `/health/live`, `/health/ready`, `/metrics`    |

The [API reference](docs/api.md) covers request bodies, permissions and error codes.

### What a request looks like

Create a logical gateway once, store the returned gateway credential (`credential`) and share that same gateway credential with all of the gateway's worker processes. Use a separate `sg_rest_` key for REST administration.

```http
POST /v1/gateways
Authorization: Bearer <admin-api-key>
Content-Type: application/json

{"name":"production-bot"}
```

The success envelope contains `data.gateway_id` and the one-time gateway credential. That credential carries only `gateway.connect` and cannot authenticate REST. **It is shown once.**

```json
{
	"success": true,
	"data": { "gateway_id": "gwid_...", "credential": "sg_gateway_..." },
	"request_id": "req_..."
}
```

Errors look like this:

```json
{ "success": false, "error": { "code": "...", "message": "..." }, "request_id": "..." }
```

### The WebSocket protocol in one minute

Connect to `wss://<server>/v1/gateway`. The server sends `hello`, your process identifies itself with the gateway credential (`sg_gateway_...`) and a unique process ID, and then `ready` and the authoritative `config_sync` arrive. Every frame is one JSON text packet:

```json
{"op":"identify","id":"identify-1","data":{"credential":"sg_gateway_REDACTED","process_id":"proc_...","shard_count":4,"shard_ids":[0],"protocol_version":1}}
{"op":"ready","id":"identify-1","sequence":1,"data":{"session_id":"sess_...","gateway_id":"gwid_...","process_id":"proc_...","shard_count":4,"shard_ids":[0],"heartbeat_interval":30000,"server_time":1790000000,"protocol_version":1,"resumed":false}}
{"op":"config_sync","id":"evt-1","sequence":2,"data":{"guilds":[],"settings":{"heartbeat_interval":30000,"webhook_pool_size":3}}}
```

To submit a message from a channel you own, send it with the current ownership generation. The `message_ack` confirms _durable acceptance_, not delivery to Discord:

```json
{"op":"message_create","id":"message-1","data":{"ownership_generation":5,"message":{"message_id":"123456789012345678","guild_id":"100","channel_id":"1001","author":{"id":"42","username":"alice"},"content":"Hello","timestamp":1790000000}}}
{"op":"message_ack","id":"message-1","data":{"accepted":true,"global_message_id":"0191...","status":"QUEUED","duplicate":false}}
```

Server dispatch events carry steadily increasing sequence numbers. A client can resume a process session, but SiGlobal doesn't replay missed dispatch history, so after a reconnect you should replace your local ownership state from the full `config_sync`. The [protocol reference](docs/protocol.md) specifies every operation, JSON field, close code, sequence rule and delivery outcome.

### Delivery and operational guarantees

The source message and its destination jobs commit before the gateway receives its acceptance acknowledgement. Delivery to Discord is asynchronous, and known temporary failures are retried.

If a connection fails after Discord may have accepted a webhook request, the job is marked `UNKNOWN`. It isn't retried automatically, and it blocks later messages for that destination until an operator reconciles it. That way SiGlobal never claims exactly-once delivery and never silently duplicates a broadcast. More in [message handling](docs/messages.md) and [delivery operations](docs/operations.md#ambiguous-delivery-outcomes).

By default a logical gateway accepts 100 WebSocket processes, and a server instance allows 1,000 active gateway process connections. Both limits are configurable, and neither is shared across multiple SiGlobal servers, because SiGlobal is supported as one server process per database file.

## Documentation

| Guide                                      | What's in it                                        |
| ------------------------------------------ | --------------------------------------------------- |
| [Getting started](docs/getting-started.md) | Run the server and connect a bot                    |
| [Sharding](docs/sharding.md)               | One connection across shards, and deployment limits |
| [Configuration](docs/configuration.md)     | Environment variables and defaults                  |
| [API](docs/api.md)                         | Routes, permissions and errors                      |
| [Gateway protocol](docs/protocol.md)       | WebSocket packets and reconnect behavior            |
| [Messages](docs/messages.md)               | Filtering, routing and delivery semantics           |
| [Architecture](docs/architecture.md)       | Components, storage and ownership                   |
| [Security](docs/security.md)               | Credentials, permissions and hardening              |
| [Operations](docs/operations.md)           | Deployment, monitoring, backups and recovery        |

## Development

```sh
make fmt
make vet
make test
make build
```

TypeScript package checks and the example build:

```sh
cd clients/typescript && npm ci && npm run check && npm test
cd examples && npm ci && npm run build
```

`make test` runs the Go tests with the race detector and the TypeScript test suite. The race detector needs cgo and a C compiler.

## License

SiGlobal is distributed under the [MIT License](LICENSE).
