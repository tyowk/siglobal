# REST API reference

The REST API manages keys, gateways, guilds, channels, webhooks, messages, moderation and routing policy. Administrative endpoints live under `/v1`, and the public health probes and the protected Prometheus metrics are served at the root. Bots use the [gateway protocol](protocol.md) for real-time traffic.

- **Base path:** `/v1`
- **Bodies:** JSON (`Content-Type: application/json`). `/metrics` returns Prometheus text.
- **Limits:** request bodies are capped at 1 MiB, and unknown fields in request bodies are rejected.
- **Optional routes:** feature-specific routes are registered only when their backing component is enabled. A disabled route returns the standard `404` error envelope.

## Contents

- [Authentication](#authentication)
- [Conventions](#conventions)
- [Permissions](#permissions)
- [API keys](#api-keys)
- [Gateways](#gateways)
- [Guilds and channels](#guilds-and-channels)
- [Webhooks](#webhooks)
- [Messages](#messages)
- [Users and moderation](#users-and-moderation)
- [Routing policy](#routing-policy)
- [Deliveries](#deliveries)
- [Probes and metrics](#probes-and-metrics)
- [WebSocket gateway](#websocket-gateway)

## Authentication

Send a bearer credential on every request:

```http
Authorization: Bearer sg_rest_...
```

| Credential         | Prefix        | Use                                                                                                                                                                                      |
| ------------------ | ------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| REST API key       | `sg_rest_`    | REST API authentication only. REST permissions and guild scopes are enforced on each request.                                                                                            |
| Gateway credential | `sg_gateway_` | WebSocket gateway authentication only. Must be associated with an active gateway and carries `gateway.connect`. It never authenticates REST.                                             |
| Master key         | `sg_master_`  | Bootstrap only. Runtime-generated, held in memory and regenerated at every start. Holds all permissions for REST administration. It does not authenticate gateway WebSocket connections. |
| Gateway ID         | `gwid_`       | Public gateway identifier used in REST paths and records. It is not a secret and is never accepted as an authentication credential.                                                      |

Gateway IDs and gateway credentials are independent random values. Every process of the same logical gateway installation uses the same `sg_gateway_` credential, so don't create a separate credential per process or Discord shard.

Credentials in the query string are ignored. Every authentication failure returns the same generic `401`. Failed attempts are throttled to 10 per minute per client IP, then answered with `429` and `Retry-After`.

## Conventions

### Response envelope

Success:

```json
{ "success": true, "data": {}, "request_id": "..." }
```

Failure:

```json
{
	"success": false,
	"error": { "code": "RESOURCE_NOT_FOUND", "message": "the requested resource does not exist" },
	"request_id": "..."
}
```

`request_id` also appears in the server log, so quote it when you report a problem.

### Pagination

Paginated list endpoints return `{"items": [...], "next_cursor": "..." }`. Pass `next_cursor` back as `cursor` to get the next page. It's `null` on the last page. The guild-gateway association list is the exception: it returns `{"items": [...]}` without pagination.

| Query parameter | Description                                  |
| --------------- | -------------------------------------------- |
| `limit`         | Page size, 1 to 100. Default 50.             |
| `cursor`        | Opaque cursor from the previous page.        |
| `order`         | `asc` (default) or `desc`.                   |
| `status`        | Filter by status where the resource has one. |

### Rate limits

Authenticated requests are limited to 120 per minute per client IP and, for API keys, 60 per minute per key. Exceeding either returns `429 RATE_LIMITED` with a `Retry-After` header in seconds.

### Requests and status codes

Send JSON bodies with `Content-Type: application/json`. A body must contain exactly one JSON value, and unknown fields and trailing data are rejected. An omitted or empty body is valid only for endpoints that don't define a request body. The responses below show the value _inside_ the common `data` envelope.

| Status         | When                                                                                                |
| -------------- | --------------------------------------------------------------------------------------------------- |
| `200 OK`       | Most successful requests. Also a repeated creation of an existing gateway association (idempotent). |
| `201 Created`  | Resource creation, including a new gateway association.                                             |
| `202 Accepted` | Message edits and deletes, because destination delivery continues asynchronously.                   |
| `503`          | Health probes when readiness checks fail.                                                           |

### Guild scoping

A grant can be limited to one guild. A guild-scoped key:

- sees only that guild in lists
- gets `404` instead of `403` for other guilds' resources, so their existence isn't revealed
- can register only its own guild ID

A guild-scoped grant never satisfies a global check. Only guild, channel, message, webhook and moderation permissions can be guild-scoped.

### Errors

| Code                  | HTTP | Meaning                                                             |
| --------------------- | ---- | ------------------------------------------------------------------- |
| `INVALID_REQUEST`     | 400  | Malformed or invalid input.                                         |
| `UNAUTHORIZED`        | 401  | Missing, invalid, expired or revoked credential.                    |
| `FORBIDDEN`           | 403  | The credential lacks the permission or scope.                       |
| `USER_BANNED`         | 403  | The author is globally banned.                                      |
| `USER_RESTRICTED`     | 403  | The author is restricted in this guild or channel.                  |
| `GUILD_SUSPENDED`     | 403  | The guild is suspended.                                             |
| `CHANNEL_SUSPENDED`   | 403  | The channel is suspended.                                           |
| `RESOURCE_NOT_FOUND`  | 404  | The resource doesn't exist, or is outside the key's scope.          |
| `METHOD_NOT_ALLOWED`  | 405  | The method isn't supported on this path.                            |
| `RESOURCE_CONFLICT`   | 409  | The resource already exists, or the state doesn't allow the change. |
| `DUPLICATE_EVENT`     | 409  | The event was already processed.                                    |
| `GATEWAY_NOT_OWNER`   | 409  | The gateway doesn't own the channel at that generation.             |
| `OWNERSHIP_EXPIRED`   | 409  | The ownership lease expired.                                        |
| `PAYLOAD_TOO_LARGE`   | 413  | The request body exceeds the limit.                                 |
| `MESSAGE_FILTERED`    | 422  | The message was refused by the content policy.                      |
| `RATE_LIMITED`        | 429  | A rate limit was exceeded. See `Retry-After`.                       |
| `WEBHOOK_UNAVAILABLE` | 503  | Discord couldn't be reached or refused the webhook. Retry shortly.  |
| `SERVICE_UNAVAILABLE` | 503  | The service or a dependency is unavailable.                         |
| `DATABASE_ERROR`      | 500  | A storage error. Details are in the server log.                     |
| `INTERNAL_ERROR`      | 500  | An unexpected error. Details are in the server log.                 |

## Permissions

Permissions are deny-by-default. An API key can only grant permissions it holds itself, in the same or a narrower scope, so privileges can't be escalated.

| Permission                                         | Allows                                                                                                                                                |
| -------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `apikey.read`, `apikey.create`, `apikey.revoke`    | List and read keys; create and update keys; revoke keys                                                                                               |
| `gateway.read`, `gateway.manage`, `gateway.revoke` | Read gateways; create and rename them; revoke them                                                                                                    |
| `guild.read`, `guild.manage`, `guild.delete`       | Read, register and update guilds; delete them                                                                                                         |
| `channel.read`, `channel.manage`, `channel.delete` | Read, register and update channels; delete them                                                                                                       |
| `webhook.read`, `webhook.manage`                   | Read webhooks; register, delete and repair them                                                                                                       |
| `message.read`, `message.edit`, `message.delete`   | Read, edit and delete messages                                                                                                                        |
| `user.read`, `user.ban`, `user.unban`              | Read user profiles and ban history; ban; unban                                                                                                        |
| `moderation.manage`                                | Manage guild and channel restrictions                                                                                                                 |
| `moderation.read`, `audit.read`                    | Reserved permissions. They are currently not required by any functional REST/gateway endpoint and do not grant access to audit or moderation history. |
| `metrics.read`                                     | Read `/metrics`                                                                                                                                       |
| `system.read`, `system.manage`                     | Read and manage routing exclusions and ambiguous deliveries                                                                                           |

A permission grant looks like this. Omit `guild_scope`, or send `null`, for a global grant:

```json
{ "permission": "guild.manage", "guild_scope": "123456789012345678" }
```

## API keys

| Method | Path               | Permission      | Notes                                                       |
| ------ | ------------------ | --------------- | ----------------------------------------------------------- |
| GET    | `/v1/apikeys`      | `apikey.read`   |                                                             |
| POST   | `/v1/apikeys`      | `apikey.create` | Returns the key once in `data.key`.                         |
| GET    | `/v1/apikeys/{id}` | `apikey.read`   |                                                             |
| PATCH  | `/v1/apikeys/{id}` | `apikey.create` | Update `name` and/or `permissions`. Checked for escalation. |
| DELETE | `/v1/apikeys/{id}` | `apikey.revoke` | Revokes the key immediately.                                |

Create body:

```json
{
	"name": "moderation bot",
	"permissions": [
		{ "permission": "user.ban" },
		{ "permission": "message.delete", "guild_scope": "123456789012345678" }
	],
	"expires_at": 1893456000
}
```

`expires_at` is optional Unix seconds. Keys are stored as SHA-256 hashes and can't be recovered. Revocation and expiry are checked against the database on every request, so they take effect immediately.

Key responses (list items, get, update and revoke) have this shape, with nullable timestamps as JSON `null` when unset. The create response adds the one-time `key` field:

```json
{
	"id": 12,
	"name": "moderation bot",
	"owner_id": "master",
	"status": "ACTIVE",
	"created_at": 1790000000,
	"expires_at": 1893456000,
	"last_used_at": null,
	"revoked_at": null,
	"permissions": [{ "permission": "user.ban", "guild_scope": null }]
}
```

`PATCH /v1/apikeys/{id}` accepts either field or both:

```json
{ "name": "moderation bot (rotated)", "permissions": [{ "permission": "user.ban" }] }
```

- Omitted fields are unchanged.
- An explicit empty `permissions` array removes all grants. This doesn't reveal or rotate the secret.
- `DELETE /v1/apikeys/{id}` returns the updated key metadata, not a `deleted` flag.
- Lists are paginated and accept `status=ACTIVE|REVOKED`.

## Gateways

A gateway is one bot connection identity.

| Method | Path                | Permission       | Notes                                                                                                     |
| ------ | ------------------- | ---------------- | --------------------------------------------------------------------------------------------------------- |
| GET    | `/v1/gateways`      | `gateway.read`   | Includes `online` and live session details.                                                               |
| POST   | `/v1/gateways`      | `gateway.manage` | Creates the logical installation and returns its permanent gateway `credential` once.                     |
| GET    | `/v1/gateways/{id}` | `gateway.read`   |                                                                                                           |
| PATCH  | `/v1/gateways/{id}` | `gateway.manage` | Rename. Body `{"name": "..."}`.                                                                           |
| DELETE | `/v1/gateways/{id}` | `gateway.revoke` | Revokes the associated gateway credential, disconnects all process sessions and hands off owned channels. |

Create a gateway:

```json
{ "name": "bot-1" }
```

The response has the gateway metadata and the one-time permanent gateway credential under `credential`. The credential receives only the global `gateway.connect` grant and is valid only for gateway WebSocket authentication. It does not receive REST permissions and cannot authenticate REST requests. Use separate `sg_rest_` keys for REST administration. Every process of this logical installation uses the same gateway credential, so don't create one gateway per process or shard.

An example create response (`201 Created`):

```json
{
	"success": true,
	"data": {
		"gateway_id": "gwid_0123456789abcdef01234567",
		"name": "bot-1",
		"status": "ACTIVE",
		"created_at": 1790000000,
		"last_seen_at": null,
		"revoked_at": null,
		"online": false,
		"session": null,
		"sessions": [],
		"credential": "sg_gateway_REDACTED"
	},
	"request_id": "req_..."
}
```

Get, list, update and revoke responses contain the metadata below. Only the create response includes `credential` (once):

```json
{
	"gateway_id": "gwid_0123456789abcdef01234567",
	"name": "bot-1",
	"status": "ACTIVE",
	"created_at": 1790000000,
	"last_seen_at": 1790000010,
	"revoked_at": null,
	"online": true,
	"session": {
		"session_id": "sess_0123456789abcdef0123456789abcdef",
		"process_id": "proc_0123456789abcdef0123456789abcdef",
		"shard_count": 8,
		"shard_ids": [0, 4],
		"connected_at": 1790000000,
		"last_heartbeat_at": 1790000010,
		"latency_ms": 8,
		"missed_heartbeats": 0
	},
	"sessions": [
		{
			"session_id": "sess_0123456789abcdef0123456789abcdef",
			"process_id": "proc_0123456789abcdef0123456789abcdef",
			"shard_count": 8,
			"shard_ids": [0, 4],
			"connected_at": 1790000000,
			"last_heartbeat_at": 1790000010,
			"latency_ms": 8,
			"missed_heartbeats": 0
		}
	]
}
```

- When no process is connected, `session` is `null`, `sessions` is an empty array and `online` is `false`.
- `session` is the first live process session, kept for compatibility. `sessions` lists every active process.
- The create response's `credential` is returned once and can't be retrieved again.
- `PATCH /v1/gateways/{id}` requires `{"name":"new-name"}`.
- Lists accept `status=ACTIVE|REVOKED`.

## Guilds and channels

Registration is explicit. Bots can't register guilds or channels over the WebSocket.

| Method             | Path                                                        | Permission                                           |
| ------------------ | ----------------------------------------------------------- | ---------------------------------------------------- |
| GET, POST          | `/v1/guilds`                                                | `guild.read`, `guild.manage`                         |
| GET, PATCH, DELETE | `/v1/guilds/{guild_id}`                                     | `guild.read`, `guild.manage`, `guild.delete`         |
| PUT                | `/v1/guilds/{guild_id}/channels/{channel_id}`               | `guild.manage` + `channel.manage` + `gateway.manage` |
| GET, POST          | `/v1/guilds/{guild_id}/gateways`                            | `guild.read`; `guild.manage` + `gateway.manage`      |
| DELETE             | `/v1/guilds/{guild_id}/gateways/{gateway_id}[?channel_id=]` | `guild.manage` + `gateway.manage`                    |
| GET, POST          | `/v1/channels`                                              | `channel.read`, `channel.manage`                     |
| GET, PATCH, DELETE | `/v1/channels/{channel_id}`                                 | `channel.read`, `channel.manage`, `channel.delete`   |

### Atomic setup

`PUT /v1/guilds/{guild_id}/channels/{channel_id}` creates a guild, its first channel and the gateway associations in one transaction:

```json
{
	"guild_name": "My server",
	"channel_name": "global-chat",
	"gateway_ids": ["gwid_..."]
}
```

It accepts 1 to 16 gateway IDs and returns `409 RESOURCE_CONFLICT` if the guild or channel already exists.

### Request bodies

- `POST /v1/guilds`: `{"guild_id", "name", "gateway_ids"?}`
- `PATCH /v1/guilds/{id}`: `{"name"?, "status"?}`
- `POST /v1/channels`: `{"channel_id", "guild_id", "name"}`
- `PATCH /v1/channels/{id}`: `{"name"?, "status"?, "receive_enabled"?, "accept_attachments"?, "accept_embeds"?, "accept_stickers"?}`
- `POST /v1/guilds/{id}/gateways`: `{"gateway_id", "channel_id"?}`

With examples:

```json
{ "guild_id": "123456789012345678", "name": "My server", "gateway_ids": ["gwid_..."] }
```

```json
{ "name": "Renamed server", "status": "SUSPENDED" }
```

```json
{ "channel_id": "123456789012345679", "guild_id": "123456789012345678", "name": "global-chat" }
```

For `PATCH /v1/channels/{channel_id}`, each field is independently optional:

```json
{
	"name": "announcements",
	"status": "ACTIVE",
	"receive_enabled": true,
	"accept_attachments": false,
	"accept_embeds": true,
	"accept_stickers": true
}
```

And for `POST /v1/guilds/{guild_id}/gateways`:

```json
{ "gateway_id": "gwid_0123456789abcdef01234567", "channel_id": "123456789012345679" }
```

### Status

Guilds and channels are `ACTIVE` or `SUSPENDED`, and you change it with `PATCH`. Suspension expires ownership leases immediately, the owner receives `ownership_revoked`, and nothing is granted again until the resource is reinstated.

A channel also becomes `NEEDS_REPAIR` when it has no healthy webhook. The system manages that status, so you can't set or clear it through the API.

### Channel participation

- `receive_enabled: false` makes a channel send-only.
- `accept_attachments`, `accept_embeds` and `accept_stickers` set to `false` mean a message containing that kind of content isn't delivered to the channel at all. It isn't stripped.
- A guild administrator with a guild-scoped key can control their own channel.

### Associations and deletion

A gateway can submit messages as a guild once it owns a channel, so associating gateways is an operator action. Associations are deleted outright when removed, and the audit log keeps the history.

**Deleting** a guild or channel cascades to its webhooks, ownership and associations. Accepted messages and deliveries are kept.

### Responses

- **Guild:** `guild_id`, `name`, `status`, `created_at`, `updated_at`.
- **Channel:** `channel_id`, `guild_id`, `name`, `status`, `registered_at`, `updated_at`, `receive_enabled`, `accept_attachments`, `accept_embeds`, `accept_stickers`.

```json
{
	"channel_id": "123456789012345679",
	"guild_id": "123456789012345678",
	"name": "global-chat",
	"status": "ACTIVE",
	"registered_at": 1790000000,
	"updated_at": 1790000000,
	"receive_enabled": true,
	"accept_attachments": true,
	"accept_embeds": true,
	"accept_stickers": true
}
```

`GET /v1/guilds` and `GET /v1/channels` return paginated `items` and `next_cursor`, and channels also accept `guild_id`. Guild and channel list statuses are `ACTIVE|SUSPENDED`, and channels additionally support `NEEDS_REPAIR` (system-managed).

`GET /v1/guilds/{id}/gateways` returns only `{"items":[...]}`. Its association items have `gateway_id`, `guild_id`, a nullable `channel_id` and `created_at`.

Deletion returns, inside `data`:

- guild: `{"deleted":true,"guild_id":"..."}`
- channel: `{"deleted":true,"channel_id":"..."}`
- association: `{"deleted":true}`. Supply the optional `channel_id` query parameter to remove a channel-specific association, or omit it to remove the guild-wide one.

## Webhooks

Webhooks need the encryption key. Webhook tokens never appear in any response.

| Method | Path                               | Permission       | Notes                                                                |
| ------ | ---------------------------------- | ---------------- | -------------------------------------------------------------------- |
| GET    | `/v1/webhooks`                     | `webhook.read`   | Filters: `channel_id`, `guild_id`, `status`.                         |
| GET    | `/v1/webhooks/{webhook_id}`        | `webhook.read`   |                                                                      |
| POST   | `/v1/webhooks/register`            | `webhook.manage` | Body `{"channel_id", "webhook_id", "token"}`. Verified with Discord. |
| DELETE | `/v1/webhooks/{webhook_id}`        | `webhook.manage` | Removes the backend's record only. The webhook stays on Discord.     |
| POST   | `/v1/webhooks/{webhook_id}/repair` | `webhook.manage` | Probe now and ask the channel's owner for replacements.              |

Registration checks with Discord that the webhook exists, is an incoming webhook, and belongs to the claimed channel and guild. If Discord can't be reached, the request fails with `WEBHOOK_UNAVAILABLE` and nothing is stored. Webhook statuses are `ACTIVE`, `DELETED`, `INACCESSIBLE` and `UNAVAILABLE`.

List, get, register and repair data looks like this, and token values are never returned:

```json
{
	"webhook_id": "123456789012345680",
	"guild_id": "123456789012345678",
	"channel_id": "123456789012345679",
	"status": "ACTIVE",
	"created_at": 1790000000,
	"last_used_at": null,
	"last_error_at": null,
	"last_error": null,
	"rate_limited_until": null
}
```

- `POST /v1/webhooks/register` requires `{"channel_id":"...","webhook_id":"...","token":"..."}` and returns `201 Created`.
- `DELETE /v1/webhooks/{webhook_id}` returns `{"deleted":true,"webhook_id":"..."}`.
- `POST /v1/webhooks/{webhook_id}/repair` returns the updated webhook metadata after the immediate probe, and no token.

## Messages

| Method | Path                        | Permission                                                                |
| ------ | --------------------------- | ------------------------------------------------------------------------- |
| GET    | `/v1/messages`              | `message.read`. Filters: `guild_id`, `channel_id`, `author_id`, `status`. |
| GET    | `/v1/messages/{message_id}` | `message.read`                                                            |
| PATCH  | `/v1/messages/{message_id}` | `message.edit` for the source guild                                       |
| DELETE | `/v1/messages/{message_id}` | `message.delete` for the source guild                                     |

`message_id` is the global message ID (a UUIDv7).

- `PATCH` takes `{"content", "reason"?}`, updates the stored content and queues edits for every mapped destination.
- `DELETE` takes an optional `?reason=` query parameter, cancels unsent CREATE jobs and queues removal from mapped destinations.
- Both are recorded in the moderation and audit logs.

> [!NOTE]
> Messages are created over the gateway, not through this API.

List and get data has `id` (global UUIDv7), `source_message_id`, `guild_id`, `channel_id`, `author`, `content`, a nullable `reference_message_id`, `attachments`, `embeds`, `stickers`, `created_at`, `updated_at`, `expires_at` and `deletion_status`.

- The nested **author** has `id`, `username`, nullable `global_name`, nullable `avatar_url` and `bot`.
- **Attachments** contain `id`, `filename`, `content_type`, `size`, nullable `width` and `height`, `url` and optional `proxy_url`.
- **Stickers** contain `id`, `name`, `format_type` and optional `url`.
- **Embeds** are canonical JSON objects.

```json
{
	"id": "0191a2b3-c4d5-7e8f-9012-3456789abcde",
	"source_message_id": "123456789012345681",
	"guild_id": "123456789012345678",
	"channel_id": "123456789012345679",
	"author": {
		"id": "42",
		"username": "alice",
		"global_name": "Alice",
		"avatar_url": null,
		"bot": false
	},
	"content": "Hello global chat!",
	"reference_message_id": null,
	"attachments": [],
	"embeds": [],
	"stickers": [],
	"created_at": 1790000000,
	"updated_at": 1790000000,
	"expires_at": 1790600000,
	"deletion_status": "NONE"
}
```

- Lists accept `status=NONE|REQUESTED|DELETED`, and `author_id` filters the source author.
- `PATCH` requires a `content` string, accepts an optional `reason`, and returns `202` with `{"message_id":"...","status":"EDIT_QUEUED"}`.
- `DELETE` has no JSON body. It accepts an optional URL-encoded `reason` query parameter and returns `202` with `{"message_id":"...","status":"DELETE_REQUESTED"}`.

## Users and moderation

| Method       | Path                                                    | Permission                                 |
| ------------ | ------------------------------------------------------- | ------------------------------------------ |
| GET          | `/v1/users/{user_id}`                                   | `user.read`                                |
| GET          | `/v1/users/{user_id}/bans`                              | `user.read`                                |
| POST         | `/v1/users/{user_id}/ban`                               | `user.ban`                                 |
| DELETE       | `/v1/users/{user_id}/ban`                               | `user.unban`                               |
| POST, DELETE | `/v1/guilds/{guild_id}/users/{user_id}/restriction`     | `moderation.manage` in that guild          |
| POST, DELETE | `/v1/channels/{channel_id}/users/{user_id}/restriction` | `moderation.manage` in the channel's guild |

- **Ban body:** `{"reason", "internal_notes", "expires_at"?}`. A user has at most one active ban. `internal_notes` are for moderators and are never shown to users.
- **Restriction body:** `{"reason", "expires_at"?}`. Restrictions are checked before a message is stored.
- Expired bans and restrictions are removed by the retention worker.

Timestamps are Unix seconds. For a permanent ban or restriction, omit `expires_at` or set it to `null`. Example bodies:

```json
{
	"reason": "Repeated abuse",
	"internal_notes": "Reviewed by the moderation team",
	"expires_at": null
}
```

```json
{ "reason": "Spam in this community", "expires_at": 1893456000 }
```

### Response shapes

- **User** (`GET /v1/users/{user_id}`): `id`, `username`, nullable `global_name`, nullable `avatar_url`, `bot`, `first_seen_at`, `last_seen_at`. A profile is created from observed messages, and an unknown user returns `404`.
- **Ban record:** `id`, `user_id`, `reason`, `moderator_id`, `created_at`, nullable `expires_at`, nullable `revoked_at` and `status`. `internal_notes` is present only when set. Ban list status filters are `ACTIVE|REVOKED|EXPIRED`. A successful unban returns `{"user_id":"...","status":"UNBANNED"}`.
- **Restriction record:** `id`, `user_id`, `guild_id`, optional `channel_id`, `actor_id`, `reason`, `created_at`, nullable `expires_at`, nullable `revoked_at` and `status`. Creating one returns the record with `201`, and deleting one returns `{"user_id":"...","status":"UNRESTRICTED"}` with `200`.

## Routing policy

Directional network exclusions: messages from `source_guild_id` are never delivered to `destination_guild_id`. Exclusions have no foreign keys, so they outlive a guild's registration.

| Method | Path                          | Permission                                                                      |
| ------ | ----------------------------- | ------------------------------------------------------------------------------- |
| GET    | `/v1/routing/exclusions`      | `system.read`. Filters: `source_guild_id`, `destination_guild_id`.              |
| POST   | `/v1/routing/exclusions`      | `system.manage`. Body `{"source_guild_id", "destination_guild_id", "reason"?}`. |
| DELETE | `/v1/routing/exclusions/{id}` | `system.manage`                                                                 |

`POST /v1/routing/exclusions` accepts:

```json
{
	"source_guild_id": "123456789012345678",
	"destination_guild_id": "123456789012345679",
	"reason": "Separate communities"
}
```

- List and create responses contain `id`, `source_guild_id`, `destination_guild_id`, nullable `reason`, `created_by` and `created_at`. The list is paginated.
- A successful delete returns `{"deleted":true,"id":1}`.
- Source and destination IDs must be different numeric Discord IDs, and duplicate pairs return `409 RESOURCE_CONFLICT`.

## Deliveries

Some Discord outcomes are ambiguous, for example a network failure after a webhook request was sent. These deliveries are stored as `UNKNOWN`, never retried automatically, and they block later messages for the same destination until an operator resolves them.

| Method | Path                                  | Permission      |
| ------ | ------------------------------------- | --------------- |
| GET    | `/v1/deliveries/unknown`              | `system.read`   |
| POST   | `/v1/deliveries/{queue_id}/reconcile` | `system.manage` |

The reconcile body takes one of three forms:

- `{"outcome": "DELIVERED", "discord_message_id": "..."}` for a confirmed CREATE.
- `{"outcome": "DELIVERED"}` for a confirmed EDIT or DELETE.
- `{"outcome": "RETRY"}` only after verifying that Discord did not apply the operation. Retrying an ambiguous CREATE can produce a duplicate message.

Every decision is written to the audit log. See [Operations](operations.md#ambiguous-delivery-outcomes).

The unknown-delivery list is paginated. Each item contains `queue_id`, `global_message_id`, `destination_guild_id`, `destination_channel_id`, `operation` (`CREATE`, `EDIT` or `DELETE`), `attempts`, `last_error`, optional `webhook_id` and `webhook_message_id`, and `created_at`.

A successful reconciliation returns `{"queue_id":1,"outcome":"DELIVERED","status":"RECONCILED"}`, or `"RETRY"` as the outcome.

## Probes and metrics

| Path                           | Auth                   | Description                                                                      |
| ------------------------------ | ---------------------- | -------------------------------------------------------------------------------- |
| `GET /health`, `/health/ready` | none                   | Readiness: database, migrations, configuration, encryption and delivery workers. |
| `GET /health/live`             | none                   | Liveness only.                                                                   |
| `GET /metrics`                 | bearer, `metrics.read` | Prometheus text format. See [Operations](operations.md#metrics).                 |

The probes are also served under `/v1`. They return only whether the service is ready, not why.

- `GET /health/live` returns `{"status":"alive"}`.
- `GET /health` and `/health/ready` return `{"status":"ready"}` when ready, and otherwise `503` with the standard error envelope.
- Metrics aren't JSON.

## WebSocket gateway

`GET /v1/gateway` upgrades to the bot WebSocket. See the [gateway protocol](protocol.md).
