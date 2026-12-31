# Messages

How a message travels through SiGlobal: what gets accepted, repaired or refused, where it's delivered, how it's rendered and how long it's kept.

## Contents

- [Lifecycle](#lifecycle)
- [Filtering instead of rejecting](#filtering-instead-of-rejecting)
- [Deduplication](#deduplication)
- [Routing](#routing)
- [Delivery](#delivery)
- [Rendering](#rendering)
- [Retention](#retention)

## Lifecycle

1. A bot sends `message_create` over the gateway ([protocol](protocol.md#message_create)).
2. The server validates and filters the message, and checks ownership, registration, bans and limits.
3. In one transaction it stores the message plus one delivery row and queue job for each destination channel.
4. It acknowledges the bot. The acknowledgement means the message is **durable**, not that it was delivered.
5. Delivery workers send it through each destination's webhook pool, in order per channel, and record the resulting Discord message ID so later edits and deletes can find it.

## Filtering instead of rejecting

When only _part_ of a message is a problem, SiGlobal repairs it instead of refusing the whole thing. Someone who attaches an unsupported file next to some text still gets their text delivered.

### What gets repaired

| Input                                                          | Result                                                                                 |
| -------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| `content` longer than 4000 characters                          | Truncated to 4000 characters.                                                          |
| Invalid UTF-8 in text                                          | Replaced with U+FFFD.                                                                  |
| Control and bidirectional-override characters                  | Removed from content and names.                                                        |
| Empty or over-long `username`                                  | Falls back to `global_name`, then `Unknown user`. Truncated to 100 characters.         |
| `global_name` over 100 characters                              | Truncated.                                                                             |
| `avatar_url` that isn't an https Discord media URL             | Removed. Discord's default avatar is used.                                             |
| More than 10 attachments                                       | The first 10 valid ones are kept.                                                      |
| Attachment with an unsupported type, bad ID, size or URL       | That attachment is dropped. The rest of the message is kept.                           |
| Attachment filename with `/` or `\`, or empty                  | Separators replaced with `_`. An empty name becomes `attachment`.                      |
| Attachment dimensions missing or out of range                  | Dimensions removed. The attachment is kept.                                            |
| Attachment `proxy_url` not on Discord media hosts              | Removed.                                                                               |
| Duplicate attachment or sticker IDs                            | Duplicates dropped.                                                                    |
| More than 3 stickers                                           | The first 3 valid ones are kept.                                                       |
| Sticker with an unknown format or bad ID                       | Dropped.                                                                               |
| Sticker `url` not on Discord media hosts                       | Removed. The sticker is shown by name.                                                 |
| More than 10 embeds                                            | The first 10 are kept.                                                                 |
| Embed that isn't an object, is over 32 KiB, or is empty        | Dropped.                                                                               |
| Embed field over its limit                                     | Truncated: title 256, description 4096, footer 2048, field name 256, field value 1024. |
| Embed with more than 25 fields, or invalid fields              | Extra and empty fields dropped.                                                        |
| Embed whose total text exceeds 6000 characters                 | Trailing fields dropped, then the description truncated.                               |
| Embed link or media URL that isn't http(s), or has credentials | That URL is removed. Media with no URL is dropped.                                     |
| Unknown embed `type`, bad `timestamp` or `color`               | That property is removed.                                                              |
| Unknown properties on embeds                                   | Dropped. Embeds are rebuilt from a whitelist of known fields.                          |
| Malformed `reference`                                          | The reply link is dropped. The message is still delivered.                             |
| `components`                                                   | Ignored. Buttons and menus can't work in another server.                               |
| Unknown JSON fields anywhere in the message                    | Ignored.                                                                               |

### URL and attachment rules

Attachment, avatar and sticker URLs must be `https://cdn.discordapp.com/...` or `https://media.discordapp.net/...`. That means exact hosts, no credentials, no port, no fragment, and at most 2048 characters.

Supported attachment types are common image, video, audio, PDF and plain-text types:

| Kind      | Types                                                                                                                     |
| --------- | ------------------------------------------------------------------------------------------------------------------------- |
| Image     | `image/png`, `image/jpeg`, `image/gif`, `image/webp`, `image/avif`, `image/apng`                                          |
| Video     | `video/mp4`, `video/webm`, `video/quicktime`, `video/ogg`                                                                 |
| Audio     | `audio/mpeg`, `audio/ogg`, `audio/wav`, `audio/x-wav`, `audio/webm`, `audio/flac`, `audio/mp4`, `audio/aac`, `audio/opus` |
| Documents | `application/pdf`, `text/plain`                                                                                           |

If `content_type` is missing, it's inferred from the file extension. The official SDKs apply these same filters before sending, so a message they send is already clean.

### What gets rejected

A message is refused only when it can't be attributed or trusted, or when nothing is left to forward:

| Reason                                                                                                                                    | Error code                             |
| ----------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------- |
| `message_id`, `guild_id`, `channel_id` or `author.id` isn't a numeric Discord ID                                                          | `INVALID_REQUEST`                      |
| The message was sent by a webhook (this also prevents loops)                                                                              | `INVALID_REQUEST`                      |
| `timestamp` is missing, older than 24 hours, more than 5 minutes ahead, or more than 2 minutes away from the time encoded in `message_id` | `INVALID_REQUEST`                      |
| No content, attachment, embed or sticker remains after filtering                                                                          | `INVALID_REQUEST`                      |
| `guild_id` doesn't match the channel's registered guild                                                                                   | `INVALID_REQUEST`                      |
| The gateway doesn't own the channel at that generation                                                                                    | `GATEWAY_NOT_OWNER`                    |
| The ownership lease expired                                                                                                               | `OWNERSHIP_EXPIRED`                    |
| The channel isn't registered                                                                                                              | `RESOURCE_NOT_FOUND`                   |
| The guild or channel is suspended                                                                                                         | `GUILD_SUSPENDED`, `CHANNEL_SUSPENDED` |
| The author is banned or restricted                                                                                                        | `USER_BANNED`, `USER_RESTRICTED`       |
| A per-user, per-guild or per-channel rate limit is exceeded                                                                               | `RATE_LIMITED`                         |
| The content matches `SIGLOBAL_MESSAGE_BLOCKED_TERMS`                                                                                      | `MESSAGE_FILTERED`                     |

Rejections come back as `error` packets under the event ID, and the connection stays open. Edits sent with `message_edit` get the same treatment, so content over 4000 characters is truncated.

## Deduplication

An event's key is `(source_guild_id, source_message_id)`. Sending the same event again, for example after a lost acknowledgement or from a new owner after failover, returns the original result with `duplicate: true` and creates nothing. Concurrent duplicates are serialized by the single SQLite writer and backed by a unique constraint.

## Routing

A message goes to every registered channel _except_:

- its own source channel (other channels of the source guild do receive it)
- suspended channels, and channels of suspended guilds
- channels that can't currently receive because they have no healthy webhook (`NEEDS_REPAIR`)
- send-only channels (`receive_enabled: false`)
- channels that opted out of a kind of content the message contains (`accept_attachments`, `accept_embeds`, `accept_stickers`). Such a message isn't delivered to that channel at all. It isn't stripped.
- guilds excluded by network policy (`/v1/routing/exclusions`)

The destination set is a **snapshot** taken when the message is accepted. Channels registered later get no history, and later suspensions, settings or exclusions never rewrite what was already decided. The workers do re-check at send time that a destination is still eligible.

Delivery doesn't depend on the destination's bot being online, because it uses webhooks that the server calls directly. A channel waiting for webhook repair is left out of new messages, so messages sent while it has no webhook aren't delivered to it later. Messages already queued for it are kept and delivered after repair.

## Delivery

Delivery workers claim jobs from the SQLite queue with a lease, and jobs for one destination channel run in acceptance order. A job picks the next healthy webhook from the channel's pool round-robin, sends with `wait=true` so Discord returns the message ID, and stores that ID. Redirects are never followed, and request and response sizes are bounded.

| Outcome                                                          | Behavior                                                                                                                   |
| ---------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| Success                                                          | Marked `DELIVERED`, webhook and message ID stored.                                                                         |
| `429`                                                            | Retried after the full `Retry-After`, capped at one hour.                                                                  |
| `5xx`, inaccessible webhook, empty pool                          | Retried with exponential backoff and jitter.                                                                               |
| Permanent `4xx` validation error                                 | `FAILED`.                                                                                                                  |
| Retries exhausted (`SIGLOBAL_DELIVERY_MAX_ATTEMPTS`)             | `DEAD_LETTER`.                                                                                                             |
| Network failure after sending, or a success without a message ID | `UNKNOWN`. Never retried automatically, and it blocks later messages for that destination until an operator reconciles it. |
| Destination removed                                              | Cancelled.                                                                                                                 |
| Destination suspended                                            | Paused.                                                                                                                    |

Delivery is at-least-once for retryable failures and never silently duplicates ambiguous ones. Jobs stay in SQLite across restarts, and expired leases are reclaimed.

### Edits and deletes

Edits and deletes target the **stored** webhook and Discord message ID, never a newly rotated webhook.

- A delete whose CREATE hasn't started cancels that CREATE.
- If the CREATE is in flight, the delete runs after it.
- A Discord `404` on delete counts as already removed.

## Rendering

Every delivered message is a Components V2 card sent through the webhook, so no bot is needed in the destination server.

- **Author:** the webhook username and avatar are the author's display name and avatar.
- **Text:** shown as a text display. Text over 2000 characters is cut with an ellipsis.
- **Media:** image and video attachments, and image and video links in the text, appear in media galleries. Other attachments are shown as links. SiGlobal never downloads or stores media.
- **Stickers:** small thumbnails with their name. A sticker without a URL is shown as `[Sticker: name]`.
- **Single custom emoji:** a message that's only one custom emoji shows the emoji image.
- **Embeds:** rendered as text with their title, description, fields and footer, plus thumbnail and media.
- **Foreign emoji:** custom emoji from servers the destination doesn't share fall back to `:name:` text.
- **Replies:** a replied-to message shows as a `Replying to` quote preview of up to 100 characters, linked to the matching relayed message in the destination channel when there is one. Discord's native reply reference is never sent.
- **Source link:** a single link button, labelled with the source server's name (or `Global chat`), opens the original message in its source server. Only members of that server can open it.

> [!NOTE]
> Mentions are never parsed. `allowed_mentions.parse` is always empty, so `@everyone`, `@here`, roles and users don't ping anyone in any destination.

## Retention

Message content and attachment, embed and sticker data are purged once a message passes `SIGLOBAL_MESSAGE_RETENTION` and no delivery or moderation job is still active. Delivery mappings and message metadata live for `SIGLOBAL_DELIVERY_RETENTION`. Audit, moderation, metrics and session records have their own retention settings. Pending and ambiguous deliveries are never removed by cleanup. See [Configuration](configuration.md#retention-and-maintenance).

Discord attachment links are signed and expire, and only references are stored, never media.
