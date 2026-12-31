# SiGlobal gateway protocol (v1)

The WebSocket protocol bots use to talk to SiGlobal.

**Endpoint:** `GET /v1/gateway`, upgraded to WebSocket (use `wss://` in production).

All frames are JSON text frames. Binary frames close the connection. The maximum packet size defaults to 256 KiB (`SIGLOBAL_WEBSOCKET_MAX_PACKET_BYTES`).

## Contents

- [Envelope](#envelope)
- [Connection flow](#connection-flow)
- [Resume](#resume)
- [Ownership and fencing](#ownership-and-fencing)
- [Server to client events](#server-to-client-events)
- [Client to server operations](#client-to-server-operations)
- [Packet examples](#packet-examples)
- [Close codes](#close-codes)
- [Reconnecting](#reconnecting)
- [message_create](#message_create)
- [Delivery behavior](#delivery-behavior)

## Envelope

Every packet, in both directions, looks like this:

```json
{
	"op": "name",
	"id": "unique-id",
	"sequence": 12,
	"timestamp": 1790000000,
	"data": {}
}
```

- `op` is the operation name (max 64 chars). `id` is 1 to 128 chars of `A-Za-z0-9._:-`. **Both are required on client packets.**
- Client packets may carry `sequence` (>= 0) and `timestamp`. Unknown envelope fields are rejected.
- A client `timestamp`, when present, is a non-negative Unix-seconds value. The server puts its own current Unix-seconds timestamp on every packet.
- Server replies reuse the `id` of the packet they answer. Server-initiated packets get ids like `evt-3`.
- `sequence` appears on server **dispatch events** (`ready`, `config_sync`, `ownership_*`, `webhook_create`, `webhook_repair`, `gateway_shutdown`). It counts up per session and carries on across a resume. `ready` and `config_sync` have a sequence even when they answer a client request. Correlated replies such as `heartbeat_ack`, `message_ack` and `error` don't.

> [!NOTE]
> The JSON examples in [`clients/protocol-fixtures/`](../clients/protocol-fixtures/) are shared regression fixtures. Both SDK test suites read them to catch Go/TypeScript wire-format drift.

## Connection flow

```mermaid
sequenceDiagram
    participant C as Client process
    participant S as SiGlobal server

    S->>C: hello (heartbeat_interval, protocol_version)
    C->>S: identify (within 10 s)
    S->>C: ready
    S->>C: config_sync (authoritative)
    loop every heartbeat_interval
        C->>S: heartbeat
        S->>C: heartbeat_ack
    end
```

1. The server sends `hello` with `{heartbeat_interval (ms), protocol_version}`.
2. Within 10 seconds, the client sends `identify` with its gateway-associated permanent gateway credential, an internally generated stable `process_id`, and this process's shard assignment:

    ```json
    {
    	"credential": "sg_gateway_...",
    	"process_id": "proc_...",
    	"shard_count": 4,
    	"shard_ids": [0],
    	"protocol_version": 1,
    	"resume": { "session_id": "...", "process_id": "proc_...", "sequence": 7 }
    }
    ```

    `resume` is optional. The permanent gateway credential is the one returned by `POST /v1/gateways` (field `credential`), and it must carry the global `gateway.connect` permission. REST keys (`sg_rest_`) and master keys (`sg_master_`) are not accepted.

3. The server sends `ready` with `session_id`, `gateway_id`, the accepted `process_id`, `shard_count` and `shard_ids`, the heartbeat interval, server time, protocol version and resume status. Then it sends `config_sync`.
4. The client sends `heartbeat` every `heartbeat_interval` ms and receives `heartbeat_ack` `{server_time}`. No heartbeat within the timeout (default 90 s) closes the session. The server also sends WebSocket pings and measures latency from the pongs.

### Limits worth knowing

One gateway can have several live process sessions. Each process must use the same shard count and a non-overlapping shard assignment.

- The server rejects overlapping shard assignments.
- A gateway is limited to **100 connected processes** by default.
- Each server instance is limited to **1000 active gateway process connections** by default.
- The server bounds each session's outbound packet queue at **128 packets**. A slow consumer is closed with code `4008` instead of letting queued memory grow without limit.
- Each SDK also applies its own bounded inbound and pending-work limits.

## Resume

An `identify` may include a `resume` object with the previous `session_id`, the same internally managed `process_id`, and the highest dispatch sequence received.

The session has to belong to the authenticated gateway and process, be inside the configured resume window, and have a non-negative, monotonic sequence. A valid resume reopens the session.

> [!IMPORTANT]
> Replay of server-dispatched event history is **not implemented**. The resume window only prevents stale session reuse. `config_sync` stays authoritative after every resume or fresh identify, and it must replace the client's ownership snapshot atomically.

Invalid, expired, unknown or cross-gateway resumes require a fresh identify. A replacement session closes the old one, and the old session can't unregister or change the replacement. Correlated replies don't consume dispatch sequence numbers.

Resume state is held in the running server process. After a server restart, a previous session can't resume and the client gets a fresh session. The server doesn't persist dispatch sequence history or replay events across reconnects _or_ restarts.

## Ownership and fencing

Each registered channel has at most one owning gateway, held by a lease (default 90 s). Only the live process assigned to the channel's Discord shard renews that lease, and sibling processes can't keep it alive.

Every ownership transfer increments `ownership_generation`. A gateway must submit events only for channels it owns, quoting the current generation. Stale generations, other gateways and expired leases are rejected (`GATEWAY_NOT_OWNER`, `OWNERSHIP_EXPIRED`).

A reconnecting gateway never assumes it still owns anything. `config_sync` lists what it owns.

- If it reconnects **before** its lease expires, it keeps its channels and generations.
- If the lease **expired**, the channel is granted again with a new generation.

When a gateway disconnects, its leases run out and the channel moves to the least-loaded connected, associated gateway. Standby gateways are told with `ownership_granted`. A gateway that lost a channel while still connected receives `ownership_revoked`.

## Server to client events

| op                  | data                                                                                                                                                                                                               |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `hello`             | `heartbeat_interval`, `protocol_version`                                                                                                                                                                           |
| `ready`             | See [Connection flow](#connection-flow)                                                                                                                                                                            |
| `heartbeat_ack`     | `server_time`                                                                                                                                                                                                      |
| `config_sync`       | `guilds[] {guild_id, name, status, channels[] {channel_id, name, status, owned, ownership_generation, lease_expires_at, active_webhooks}}`, `settings {heartbeat_interval, webhook_pool_size}`, optional `session` |
| `ownership_granted` | `channel_id`, `guild_id`, `ownership_generation`, `lease_expires_at`                                                                                                                                               |
| `ownership_revoked` | `channel_id`, `guild_id`, `ownership_generation` (the one lost), `reason`: `ownership_expired`, `released`, `channel_suspended`, `guild_suspended`, `channel_removed`, `guild_removed` or `association_removed`    |
| `webhook_create`    | `request_id`, `channel_id`, `guild_id`, `ownership_generation`, `count`, `broken_webhooks` (empty when creating a pool)                                                                                            |
| `webhook_repair`    | Same fields as `webhook_create`. `broken_webhooks` identifies webhooks found unusable                                                                                                                              |
| `gateway_shutdown`  | `reason`, `reconnect: true`. The server then closes with 1001                                                                                                                                                      |
| `error`             | `code`, `message` (codes as in the REST API)                                                                                                                                                                       |

`message_ack` `{accepted, global_message_id, status, duplicate}` answers `message_create`, `message_edit` and `message_delete`. `duplicate` is meaningful for `message_create`, and edits and deletes return `false`.

### About `config_sync`

The payload is authoritative and contains the resources currently associated with the gateway.

- `ownership_generation` and `lease_expires_at` are `null` on channels the gateway doesn't own. Owned channels have integer values for both.
- `active_webhooks` is a count, not a list. Webhook tokens are never sent to the gateway.
- `session` appears only in a `gateway_status` reply. It has `session_id`, `connected_at` (Unix seconds), `latency_ms`, `missed_heartbeats` and `draining`.

An example for one owned channel and one standby channel:

```json
{
	"op": "config_sync",
	"id": "evt-2",
	"sequence": 2,
	"timestamp": 1790000000,
	"data": {
		"guilds": [
			{
				"guild_id": "100",
				"name": "Community",
				"status": "ACTIVE",
				"channels": [
					{
						"channel_id": "1001",
						"name": "global-chat",
						"status": "ACTIVE",
						"owned": true,
						"ownership_generation": 5,
						"lease_expires_at": 1790000090,
						"active_webhooks": 2
					},
					{
						"channel_id": "1002",
						"name": "announcements",
						"status": "ACTIVE",
						"owned": false,
						"ownership_generation": null,
						"lease_expires_at": null,
						"active_webhooks": 0
					}
				]
			}
		],
		"settings": { "heartbeat_interval": 30000, "webhook_pool_size": 3 }
	}
}
```

### Webhook requests

`webhook_create` and `webhook_repair` go only to the gateway that currently owns the channel:

```json
{
	"op": "webhook_repair",
	"id": "evt-4",
	"sequence": 9,
	"data": {
		"request_id": "wreq_8f3a...",
		"channel_id": "1001",
		"guild_id": "100",
		"ownership_generation": 3,
		"count": 2,
		"broken_webhooks": ["112", "113"]
	}
}
```

`webhook_create` means the pool is short and `count` webhooks are needed. `webhook_repair` also lists the webhooks the backend found deleted or inaccessible. The gateway creates `count` webhooks on Discord and registers each with `webhook_register`.

> [!TIP]
> Requests repeat at most once a minute per channel, and only while the pool is short. Create exactly as many webhooks as asked, and register them promptly.

## Client to server operations

| op                                                     | Purpose                                                                           |
| ------------------------------------------------------ | --------------------------------------------------------------------------------- |
| `identify`                                             | Authenticate and claim a shard assignment                                         |
| `heartbeat`                                            | Stay alive                                                                        |
| `gateway_status`                                       | Get a fresh `config_sync` with a `session` object, optionally releasing ownership |
| `guild_update`, `channel_update`                       | Sync a display name                                                               |
| `webhook_register`, `webhook_update`, `webhook_remove` | Manage webhooks the gateway created                                               |
| `message_create`                                       | Submit a message from an owned channel                                            |
| `message_edit`                                         | Edit an accepted source message                                                   |
| `message_delete`                                       | Delete an accepted source message                                                 |

### Details

- **`identify`, `heartbeat`** work as described in [Connection flow](#connection-flow).
- **`gateway_status`** replies with a fresh `config_sync` that includes a `session` object. `{"release_ownership": true}` releases every owned channel and keeps this session from receiving new ones. Other connected gateways may take the released channels, so use it before a planned restart.
- **`guild_update`** `{"guild_id", "name"}` and **`channel_update`** `{"channel_id", "name"}` sync the display name of a guild or channel the gateway is associated with. The reply is a `config_sync` carrying the request `id`, and other associated gateways receive an unsolicited `config_sync`. Gateways can't register guilds or channels, change status, or touch resources they aren't associated with (`FORBIDDEN`).
- **`webhook_register`** `{channel_id, ownership_generation, webhook_id, token}` stores a webhook the gateway created. The backend checks with Discord that it exists and belongs to that channel and guild, then encrypts the token. **`webhook_update`** (same payload) replaces the token of a stored webhook, and **`webhook_remove`** `{channel_id, ownership_generation, webhook_id}` (no token) reports a webhook gone. All three need the channel's current `ownership_generation` (`GATEWAY_NOT_OWNER` otherwise) and are answered with a `config_sync` under the request id. If Discord is unreachable you get `WEBHOOK_UNAVAILABLE`, so retry shortly.
- **`message_create`** submits a message from a channel the gateway owns (see [below](#message_create)).
- **`message_edit`** `{"ownership_generation": 5, "guild_id": "100", "channel_id": "1001", "message_id": "1234567890123456789", "content": "corrected text"}` updates the accepted source message and queues edits for mapped destinations.
- **`message_delete`** `{"ownership_generation": 5, "guild_id": "100", "channel_id": "1001", "message_id": "1234567890123456789"}` marks the message deleted and queues removal from mapped destinations.

> [!CAUTION]
> Never log `webhook_register` or `webhook_update` packets. They contain webhook tokens.

`message_edit` and `message_delete` both need current ownership and a matching guild/channel registration. Their `message_ack` is sent only after the database change and any delivery jobs commit. A request for an unknown source message returns `RESOURCE_NOT_FOUND`, and a stale owner is rejected just as for `message_create`.

## Packet examples

These are complete packets. The client must generate a new unique `id` for each request and match the reply by that `id`. Client `sequence` and `timestamp` are optional, and server timestamps are Unix seconds.

### Identify

The first client packet after `hello`:

```json
{
	"op": "identify",
	"id": "identify-1",
	"data": {
		"credential": "sg_gateway_REDACTED",
		"process_id": "proc_0123456789abcdef0123456789abcdef",
		"shard_count": 8,
		"shard_ids": [0, 4],
		"protocol_version": 1
	}
}
```

The successful `ready` reuses `identify-1`. The first full `config_sync` is an unsolicited server dispatch with an event id and sequence.

### Identify with resume

```json
{
	"op": "identify",
	"id": "identify-2",
	"data": {
		"credential": "sg_gateway_REDACTED",
		"process_id": "proc_0123456789abcdef0123456789abcdef",
		"shard_count": 8,
		"shard_ids": [0, 4],
		"protocol_version": 1,
		"resume": {
			"session_id": "sess_0123456789abcdef0123456789abcdef",
			"process_id": "proc_0123456789abcdef0123456789abcdef",
			"sequence": 12
		}
	}
}
```

### Heartbeat

Request and correlated acknowledgement:

```json
{ "op": "heartbeat", "id": "hb-1", "data": {} }
```

```json
{ "op": "heartbeat_ack", "id": "hb-1", "data": { "server_time": 1790000000 } }
```

### Gateway status

`gateway_status` accepts an empty `data` object or the request below.

```json
{ "op": "gateway_status", "id": "status-1", "data": { "release_ownership": true } }
```

> [!WARNING]
> Releasing ownership is irreversible for this session. It enters draining mode, releases owned channels for reassignment where possible, and stops the gateway receiving new ownership until it reconnects.

The correlated `config_sync` includes the `session` object described above. A status query without `release_ownership` (or with it set to `false`) leaves ownership unchanged.

### Renaming a guild or channel

These use strict payloads and need an existing association:

```json
{ "op": "guild_update", "id": "guild-name-1", "data": { "guild_id": "100", "name": "Community" } }
```

```json
{ "op": "channel_update", "id": "channel-name-1", "data": { "channel_id": "1001", "name": "global-chat" } }
```

Each successful update is answered by a correlated `config_sync`, and other associated gateways get an unsolicited sync. These operations only rename registered resources. They don't create resources or change status.

### Webhook mutations

These packets use the current channel ownership generation. Register and update have the same shape. The token is secret material, so the client must not log it or persist it:

```json
{
	"op": "webhook_register",
	"id": "webhook-1",
	"data": {
		"channel_id": "1001",
		"ownership_generation": 5,
		"webhook_id": "2001",
		"token": "DISCORD_WEBHOOK_TOKEN"
	}
}
```

Use `"op":"webhook_update"` with the same data to replace a stored token. To report a removed webhook, send `webhook_remove` without a token:

```json
{
	"op": "webhook_remove",
	"id": "webhook-2",
	"data": { "channel_id": "1001", "ownership_generation": 5, "webhook_id": "2001" }
}
```

Each successful webhook operation is answered by a `config_sync` correlated to the request id, and that `config_sync` updates the active webhook count. A stale generation returns `GATEWAY_NOT_OWNER`, and a failed Discord verification may return `WEBHOOK_UNAVAILABLE`.

### Edit and delete

```json
{
	"op": "message_edit",
	"id": "edit-1",
	"data": {
		"ownership_generation": 5,
		"guild_id": "100",
		"channel_id": "1001",
		"message_id": "1234567890123456789",
		"content": "corrected text"
	}
}
```

```json
{
	"op": "message_delete",
	"id": "delete-1",
	"data": {
		"ownership_generation": 5,
		"guild_id": "100",
		"channel_id": "1001",
		"message_id": "1234567890123456789"
	}
}
```

Successful message operations return `message_ack` with the same request id. Its `status` is `EDIT_QUEUED` or `DELETE_REQUESTED` for these two operations.

Unknown or invalid operations return an `error` packet with the request id and leave the connection open. Malformed envelopes and invalid text frames close it.

## Close codes

| Code        | Meaning                                               |
| ----------- | ----------------------------------------------------- |
| 1000 / 1001 | Normal / server going away                            |
| 1003 / 1009 | Binary frame / packet too large                       |
| 4001        | Malformed or invalid packet                           |
| 4002        | First packet wasn't `identify`, or identify timed out |
| 4003        | Authentication failed                                 |
| 4004        | `identify` sent twice                                 |
| 4005        | Heartbeat timeout                                     |
| 4006        | Previous connection for this process was replaced     |
| 4007        | Gateway API key revoked                               |
| 4008        | Outgoing queue overflow (client too slow)             |
| 4009        | Too many failed authentication attempts               |
| 4010        | Unsupported `protocol_version`                        |

## Reconnecting

Use exponential backoff with random jitter. To resume, send `identify` with `resume` `{session_id, process_id, sequence}` (the last sequence received) within the configured resume window, which defaults to six hours (`SIGLOBAL_RESUME_WINDOW`).

Disconnected database records have a separately configured six-hour cleanup grace (`SIGLOBAL_SESSION_RETENTION`), and both are independent of the heartbeat timeout.

- A resumed session keeps its id and sequence numbering.
- Missed events are **not** replayed. The server resends the full state in `config_sync`, which is authoritative.
- If resume is refused, `ready.resumed` is false and a new session id is issued.
- After a `gateway_shutdown` or any close, reconnect and wait for `config_sync` before sending events.

## message_create

```json
{
	"op": "message_create",
	"id": "event-001",
	"data": {
		"ownership_generation": 5,
		"message": {
			"message_id": "1234567890123456789",
			"guild_id": "100",
			"channel_id": "1001",
			"author": {
				"id": "42",
				"username": "alice",
				"global_name": "Alice",
				"avatar_url": "https://cdn.discordapp.com/avatars/42/a.png",
				"bot": false
			},
			"content": "Hello global chat!",
			"attachments": [
				{
					"id": "7",
					"filename": "cat.png",
					"content_type": "image/png",
					"size": 1234,
					"width": 640,
					"height": 480,
					"url": "https://cdn.discordapp.com/attachments/1/2/cat.png?ex=..",
					"proxy_url": "https://media.discordapp.net/..."
				}
			],
			"embeds": [{ "title": "..." }],
			"stickers": [
				{
					"id": "9",
					"name": "party",
					"format_type": 4,
					"url": "https://media.discordapp.net/stickers/9.gif"
				}
			],
			"components": [],
			"reference": { "message_id": "1234567890123456000", "author_id": "77" },
			"timestamp": 1790000000
		}
	}
}
```

The reply on success, under the same `id`:

```json
{
	"op": "message_ack",
	"id": "event-001",
	"data": {
		"accepted": true,
		"global_message_id": "0191...",
		"status": "ACCEPTED",
		"duplicate": false
	}
}
```

The ack is sent only after the message is committed to the database. It does **not** mean the message was delivered anywhere.

| `status`   | Meaning                                                                        |
| ---------- | ------------------------------------------------------------------------------ |
| `QUEUED`   | Deliveries were created: the message was queued for at least one other channel |
| `ACCEPTED` | No channel was eligible to receive it                                          |

Resending an event that was already accepted (for example after a lost ack, or by the new owner after a failover) returns the original ack with `duplicate: true` and creates nothing.

### Rules

A violation returns `error` under the event `id`, and the connection stays open.

- Only the channel's current owner, quoting the current `ownership_generation`, may send (`GATEWAY_NOT_OWNER`, `OWNERSHIP_EXPIRED`).
- `guild_id` and `channel_id` must be registered and match. Suspended guilds and channels are refused (`GUILD_SUSPENDED`, `CHANNEL_SUSPENDED`), and so are globally banned authors (`USER_BANNED`).
- Unknown fields in `message` are ignored. The packet _envelope_ is strict, though: unknown envelope fields close the connection.
- All IDs are numeric Discord IDs. `timestamp` (Unix seconds) must be within the last 24 hours and no more than 5 minutes ahead, and within 2 minutes of the time encoded in `message_id`.
- Messages sent by webhooks are never accepted. Don't forward a message that has a `webhook_id`. The backend also refuses any author that is one of its own webhooks, so deliveries can't loop back into the network.
- The message must have something to forward after filtering: `content`, a usable attachment, an embed or a sticker (`INVALID_REQUEST` otherwise).
- Recoverable problems are repaired rather than rejected, so a message with one bad attachment still arrives:
    - over-long text is truncated (content to 4000 characters)
    - attachments of unsupported types, with bad IDs or sizes, or with URLs outside `https://cdn.discordapp.com/` and `https://media.discordapp.net/` are dropped
    - counts are capped at 10 attachments, 10 embeds and 3 stickers
    - malformed embed and avatar URLs are removed, bad reply references are ignored, and `components` are discarded

    The full rules are in [Messages](messages.md#filtering-instead-of-rejecting), and the official SDKs apply the same filters before sending.

- `reference.message_id` carries the ID of the replied-to message in the source channel. It can identify either a user's original message or a SiGlobal relay webhook message. The server resolves either form to the global message and then selects the matching webhook message ID in each destination channel.

## Delivery behavior

The server acknowledges `message_create` only after the message and its destination jobs are committed together. `QUEUED` means at least one persistent delivery job was created. It doesn't mean Discord has received the message.

Delivery workers run webhook requests asynchronously and store the destination webhook message ID after Discord confirms success. Jobs for the same destination channel are processed in acceptance order. `429` responses honor the full `Retry-After` delay, and temporary failures are retried with exponential backoff and jitter, up to `SIGLOBAL_DELIVERY_MAX_ATTEMPTS`.

A transport failure after sending a webhook request is **ambiguous**, because Discord may already have accepted it. Such a delivery is stored as `UNKNOWN` and isn't retried automatically, which prevents duplicate broadcasts. `UNKNOWN` jobs block later jobs for that destination until an operator reconciles the result. A normal success response without a message ID is handled the same way.

Other outcomes:

- Permanent Discord `4xx` validation responses become `FAILED`.
- Exhausted retryable jobs become `DEAD_LETTER`.
- Missing destinations are cancelled, and suspended destinations are paused.
- Pending jobs remain in SQLite across restarts, and expired worker leases are reclaimed.

EDIT and DELETE jobs target the stored webhook and message mapping, never a newly rotated webhook. A DELETE of a message whose CREATE hasn't started cancels that CREATE instead, and if the CREATE is already in flight, the DELETE runs after it. A Discord `404` for a DELETE counts as already removed.

Every delivered message is a Components V2 card with the author's name and avatar, galleries, emoji and sticker thumbnails, and a single link button labelled with the source server's name that opens the original message in its source server. Replies use a custom `Replying to` quote preview and never Discord's native `message_reference`. Mentions are never parsed. The rendering rules are in [Messages](messages.md#rendering).
