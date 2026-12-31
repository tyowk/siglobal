# SiGlobal TypeScript client

A typed REST and gateway client for SiGlobal that doesn't depend on any Discord library. discord.js, Eris, Oceanic and custom clients can all use it.

It comes in two layers:

| Layer                                        | Use it when                                                                                      |
| -------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| **`SiGlobal`**                               | You want the SDK to run the connection: gateway, webhooks, ownership and reconnects. Start here. |
| **`SiGlobalClient`** and `GatewayConnection` | You want direct control over REST calls, gateway packets or lifecycle state.                     |

## Contents

- [Install](#install)
- [Quick start](#quick-start)
- [Reconnects and shards](#reconnects-and-shards)
- [Low-level API](#low-level-api)
- [Gateway clients and Discord wrappers](#gateway-clients-and-discord-wrappers)
- [Connection lifecycle](#connection-lifecycle)
- [Resource limits and cleanup](#resource-limits-and-cleanup)
- [Shard adapters](#shard-adapters)
- [Webhook provisioning and crashes](#webhook-provisioning-and-crashes)
- [Build](#build)

## Install

The package isn't published to the npm registry yet, so install it from a local checkout:

```sh
npm install /path/to/siglobal/clients/typescript
```

```ts
import { SiGlobal, SiGlobalClient } from "@siglobal/client";
```

The `examples/` workspace uses the same local package directory. To ship a release, pack it with `npm pack` and install from the resulting tarball.

### Single-file bundles

Two bundles are also built, so you can use the client without installing the package:

| File                         | Format | Use                          |
| ---------------------------- | ------ | ---------------------------- |
| `clients/typescript/bin.js`  | ESM    | `import ... from "./bin.js"` |
| `clients/typescript/bin.cjs` | CJS    | `require("./bin.cjs")`       |

The package is distributed under the [MIT License](LICENSE).

## Quick start

`SiGlobal` is the high-level entry point. It connects the gateway, provisions the relay webhooks, tracks channel ownership and fills in ownership generations for you.

`credential` is the permanent gateway credential (`sg_gateway_...`) for this gateway. It authenticates the WebSocket gateway only. Use `restToken` with a separate `sg_rest_` key for REST administration (for example `setup()`).

```ts
import { SiGlobal } from "@siglobal/client";

const siglobal = new SiGlobal({
	baseURL,
	credential: gatewayCredential, // sg_gateway_...
	restToken: restApiKey, // sg_rest_... (needed for setup/REST admin calls)
	webhooks: {
		create: async (channelID, index) => {
			const channel = await discord.channels.fetch(channelID);
			const webhook = await channel.createWebhook({
				name: `SiGlobal Relay ${index}`,
			});
			return { id: webhook.id, token: webhook.token };
		},
		delete: async (channelID, webhookID) => {
			const webhook = await discord.fetchWebhook(webhookID);
			await webhook.delete();
		},
	},
});

siglobal.on("error", console.error);
await siglobal.login();
await siglobal.setup({
	guild: { id: guild.id, name: guild.name },
	channel: { id: channel.id, name: channel.name },
});

discord.on("messageCreate", message => {
	if (message.author.bot || message.webhookId) return;
	void siglobal.relay({
		id: message.id,
		guildID: message.guildId,
		channelID: message.channelId,
		author: {
			id: message.author.id,
			username: message.author.username,
			globalName: message.author.globalName,
			avatarURL: message.author.displayAvatarURL(),
		},
		content: message.content,
		replyTo: message.reference?.messageId,
		createdAt: message.createdTimestamp,
	});
});
```

### How it behaves

| Piece       | Behavior                                                                                  |
| ----------- | ----------------------------------------------------------------------------------------- |
| `login`     | Resolves after the first `config_sync`.                                                   |
| `restToken` | Optional REST API key (`sg_rest_...`) used by `siglobal.rest` for setup/admin REST calls. |

| `relay` | Resolves with the acknowledgement, or `null` when this gateway doesn't own the message's channel or guild, or when nothing forwardable is left after filtering. Unsupported attachments are dropped and text is truncated, as on the server. |
| Events | `ready`, `configSync`, `error` and `close`. |
| `siglobal.rest` | The full REST client. |
| `siglobal.gateway` | The low-level connection. |

## Reconnects and shards

`SiGlobal` owns one process connection and reconnects automatically, using bounded exponential backoff, jitter and session resume.

- Set `reconnect: { enabled: false }` to turn reconnecting off, or tune it with `minRetryDelayMs` and `maxRetryDelayMs`.
- The `close` event reports a dropped socket. It doesn't mean retries have stopped.
- `destroy()` cancels retries.
- Reconnect doesn't replay message submissions whose delivery was ambiguous.
- The low-level `ManagedGatewayConnection` is still available when you need direct control over gateway packets and lifecycle state.

**Many shards in one process:** feed normalized events into one `SiGlobal` instance with `attachShard(source)`.

**Many processes or machines:** connect each process directly, using the same gateway credential (`credential`), the same total `shardCount` and a unique, non-overlapping `shardIDs` assignment. The server routes each guild's configuration and operations to its assigned process. See the [sharding guide](../../docs/sharding.md).

## Low-level API

Use the REST client to provision a guild and channel pair, then connect a gateway with automatic heartbeats. Map your Discord library's message object once and submit it with `createMessage`. You never handle protocol envelopes yourself.

```ts
import { SiGlobalClient } from "@siglobal/client";

const client = new SiGlobalClient({ baseURL, token: restToken }); // REST token for admin calls
const gateway = await client.connectGatewayCredential(gatewayCredential, {
	shardCount: 1,
	shardIDs: [0],
});

gateway.handleWebhookRequests({
	prepare: async request => {
		const channel = await discord.channels.fetch(request.channel_id);
		if (!channel || !channel.isTextBased() || !("createWebhook" in channel)) {
			throw new Error("The requested Discord channel cannot create webhooks.");
		}

		const created = new Map();
		return {
			createWebhook: async index => {
				const webhook = await channel.createWebhook({
					name: `SiGlobal Relay ${index}`,
				});
				if (!webhook.token) {
					await webhook.delete("SiGlobal could not register a webhook without a token");
					throw new Error("Discord did not return a webhook token.");
				}
				created.set(webhook.id, webhook);
				return { webhook_id: webhook.id, token: webhook.token };
			},
			deleteWebhook: async webhookID => {
				const webhook = created.get(webhookID);
				if (!webhook) throw new Error(`Unknown webhook ${webhookID}`);
				await webhook.delete("SiGlobal rejected webhook registration");
				created.delete(webhookID);
			},
		};
	},
	onError: (error, request) => {
		console.error("SiGlobal webhook provisioning failed", request?.channel_id, error);
	},
});

const { channel, activeWebhooks } = await client.setupGuildChannel({
	guildID: discordGuild.id,
	guildName: discordGuild.name,
	channelID: discordChannel.id,
	channelName: discordChannel.name,
	gatewayIDs: [gatewayID],
	gateway,
});
console.log(`Connected ${channel.name}; ${activeWebhooks} relay webhooks are ready.`);

for await (const packet of gateway) {
	if (packet.op === "config_sync") {
		applyConfigSync(packet.data);
	}
}
```

Heartbeats run automatically, and the loop at the end consumes gateway packets for chat and ownership updates. `applyConfigSync` stands for your own function. When a `config_sync` arrives, keep the `ownership_generation` for every channel where this gateway owns the lease.

### What `setupGuildChannel` does

It sends one atomic API request that creates the guild, its first channel and all the listed gateway associations. Then it waits for `config_sync` to confirm the complete webhook pool.

- An already-registered guild returns `RESOURCE_CONFLICT` without retrying.
- If webhook readiness times out, the registration is still complete and the owner keeps provisioning, so **don't repeat setup**.
- The SDK manages the webhook request and registration protocol. The only platform-specific code is the callback that creates and deletes Discord webhooks.
- Install that callback on each connected gateway _before_ consuming its events, and include the setup gateway in `gatewayIDs`.

### Errors and escape hatches

REST methods throw `APIError` instances carrying the HTTP status, the server error code and the request ID. For endpoints or response fields that aren't modeled yet, `client.request<T>()` is available.

### REST helpers

| Resource area         | Available operations                                                                                           |
| --------------------- | -------------------------------------------------------------------------------------------------------------- |
| API keys and gateways | List, create, read, update and revoke keys and logical gateways.                                               |
| Guilds and channels   | List, create, read, update and delete. Atomically register a guild, first channel and gateway associations.    |
| Webhooks              | List, register, read, delete and request repair, without returning stored tokens.                              |
| Messages              | List and read stored messages. Queue content edits and deletes.                                                |
| Users and moderation  | Read profiles and ban history. Ban and unban users, and create or remove guild or channel restrictions.        |
| Operations            | List and reconcile ambiguous deliveries, manage routing exclusions, query health and fetch Prometheus metrics. |

List methods accept typed page and filter options and return `items` plus `next_cursor`. All REST methods use the configured bearer token and the normalized base URL. See the [REST reference](../../docs/api.md) for wire fields, permissions, status codes and pagination behavior.

## Gateway clients and Discord wrappers

The gateway API speaks only SiGlobal's documented JSON envelope. `GatewayConnection` uses the native WebSocket API where it's available. To use any other WebSocket transport or a Discord wrapper, supply a `GatewaySocketFactory`:

```ts
import { SiGlobalClient } from "@siglobal/client";
import type { GatewaySocketFactory, MessageCreateData } from "@siglobal/client";

const socketFactory: GatewaySocketFactory = url => {
	const socket = new WebSocket(url);
	return {
		open: () =>
			new Promise((resolve, reject) => {
				socket.addEventListener("open", () => resolve(), { once: true });
				socket.addEventListener("error", () => reject(new Error("WebSocket failed")), { once: true });
			}),
		send: text => socket.send(text),
		close: () => socket.close(),
		onMessage: listener => {
			const handler = (event: MessageEvent) => listener(event.data);
			socket.addEventListener("message", handler);
			return () => socket.removeEventListener("message", handler);
		},
		onClose: listener => {
			const handler = (event: CloseEvent) => listener(event.code, event.reason);
			socket.addEventListener("close", handler);
			return () => socket.removeEventListener("close", handler);
		},
		onError: listener => {
			const handler = () => listener(new Error("WebSocket transport failed"));
			socket.addEventListener("error", handler);
			return () => socket.removeEventListener("error", handler);
		},
	};
};

const client = new SiGlobalClient({ baseURL });
const gateway = await client.connectGatewayCredential(gatewayCredential, {
	socketFactory,
});

function toSiGlobalMessage(message: YourDiscordLibraryMessage): MessageCreateData {
	return {
		ownership_generation: currentGeneration,
		message: {
			message_id: message.id,
			guild_id: message.guildId,
			channel_id: message.channelId,
			author: {
				id: message.author.id,
				username: message.author.username,
				global_name: message.author.globalName,
				avatar_url: message.author.displayAvatarURL(),
				bot: message.author.bot,
			},
			content: message.content,
			timestamp: Math.floor(message.createdTimestamp / 1000),
			attachments: message.attachments.map(file => ({
				id: file.id,
				filename: file.name,
				content_type: file.contentType ?? "application/octet-stream",
				size: file.size,
				url: file.url,
			})),
		},
	};
}

const ack = await gateway.createMessage(toSiGlobalMessage(discordMessage));
console.log("accepted:", ack.accepted, "global ID:", ack.global_message_id);
```

`toSiGlobalMessage` maps fields from discord.js, Eris or Oceanic to the documented wire model. `YourDiscordLibraryMessage` is intentionally an application type, because no concrete Discord wrapper types are imported or required.

### How the gateway connection behaves

- Incoming gateway events come back as `GatewayPacket`, with `data` left as `unknown`, so a wrapper can decode only the operations it uses.
- `for await...of` reads packets until the connection closes.
- Heartbeats are automatic by default. `autoHeartbeat: false` turns them off.
- `createMessage` waits for the matching `message_ack`.
- `registerWebhook` waits for SiGlobal's validation reply.
- Use `sendMessageCreate` and `sendOperation` when you deliberately want fire-and-forget transport.

## Connection lifecycle

`GatewayConnection` is a low-level, one-socket primitive. `ManagedGatewayConnection` is the optional reconnecting wrapper:

```ts
import { ManagedGatewayConnection } from "@siglobal/client";

const managed = new ManagedGatewayConnection({
	baseURL,
	credential: gatewayCredential,
	onStateChange: state => console.log("gateway:", state),
	onError: console.error,
});
await managed.start(async packet => {
	if (packet.op === "config_sync") {
		replaceOwnershipSnapshot(packet.data);
	}
});
await managed.close();
```

`replaceOwnershipSnapshot` stands for your own function. It should replace the local ownership and config snapshot from the full `config_sync`. Call `managed.close()` when you shut down. It cancels an in-progress connect or retry delay.

The manager:

- reports `ready` only after a complete `config_sync`
- bounds retry delay with exponential backoff and jitter
- stops retrying on authentication or protocol errors
- resumes with the previous session ID and the highest observed sequence, and when the server rejects that resume, falls back to the server's fresh `ready` session
- lets you bound the wait for the authoritative snapshot with `configSyncTimeoutMs`

> [!IMPORTANT]
> The protocol doesn't replay missed dispatch history. A reconnect restores configuration, but it doesn't guarantee delivery of events missed while you were disconnected.

The SDK doesn't silently replay non-idempotent message submissions after a network ambiguity. Each logical gateway supports multiple active process WebSockets with validated, non-overlapping shard assignments. `SiGlobal.attachShard()` accepts normalized per-shard message sources within one process, and other processes connect directly with the same gateway credential (`sg_gateway_...`) and their own shard assignments.

## Resource limits and cleanup

The low-level connection bounds each of these to **128 entries**:

- its inbound event queue
- pending requests
- webhook requests in flight
- config-sync listeners
- webhook-pool waiters

A full inbound queue fails the connection rather than holding unbounded packets. Exceeding any other limit throws or rejects the new operation. The client also rejects frames larger than 1 MiB.

Close the connection or the managed wrapper during shutdown, and call listener and source disposers when their owner stops before the connection does.

## Shard adapters

The adapter contract is deliberately small and library-neutral. In your adapter:

1. Normalize library message objects to `RelayMessage`.
2. Ignore bot and webhook echoes.
3. Fetch partial messages or any required channel metadata _before_ forwarding.

```ts
const detach = siglobal.attachShard({
	onMessageCreate(listener) {
		const onCreate = (message: LibraryMessage) => {
			if (message.isBot || message.webhookID) return;
			listener({
				id: message.id,
				guildID: message.guildID,
				channelID: message.channelID,
				author: { id: message.authorID, username: message.authorName },
				content: message.content,
				createdAt: message.createdAt,
			});
		};
		discordShard.on("messageCreate", onCreate);
		return () => discordShard.off("messageCreate", onCreate);
	},
});
```

Attach one source per shard, all to the same `SiGlobal` instance. `destroy()` detaches attached sources, and you can call `detach()` earlier when a shard stops on its own.

> [!NOTE]
> The current gateway event contract relays message _creation_ only. Edit and delete events, and routing normalized events to remote shard workers, are outside this adapter API.

## Webhook provisioning and crashes

The high-level `SiGlobal` client keeps a newly created webhook in memory until the server confirms registration. If the socket drops during registration, a later repair request reuses that webhook instead of creating another.

- A process crash can still lose this in-memory candidate. If the bot exits during provisioning, check Discord for an orphaned webhook.
- The SDK doesn't delete a webhook after an ambiguous transport failure, because the server may already have stored it.

## Build

```sh
npm install
npm run build
npm test
```

`npm run build` emits:

- `dist/`: the typed ESM/CJS package output (`dist/esm`, `dist/cjs`, `dist/types`)
- `bin.js`: the single-file ESM bundle
- `bin.cjs`: the single-file CJS bundle

The REST client works in browsers and Node.js 18+. The native gateway WebSocket needs a runtime with a global WebSocket (Node.js 22+). For other runtimes, provide a `GatewaySocketFactory` adapter.
