<div align="center">

# SiGlobal

### The start-to-finish guide

_One server, a few Discord bots, and a lot of channels talking to each other._

</div>

<br>

This guide takes you from an empty machine to a working global-chat network, then shows you how to run it for real: sharding, failover, backups, the lot. Everything here matches what the repository does today. When a topic needs more depth than a guide should carry, I point you to the reference docs instead of copying them here.

> [!NOTE]
> SiGlobal is a Go server with an embedded SQLite database, a JSON-over-WebSocket gateway and a REST API. The Go and TypeScript SDKs don't care which Discord library you use. The bot examples here use TypeScript, Node.js and discord.js.

> [!IMPORTANT]
> Before public or production deployment, review [security](docs/security.md), [operations](docs/operations.md), and [configuration](docs/configuration.md). SiGlobal supports one server process per SQLite database. Database schema changes are only supported through the documented migration path for a release; do not assume an existing development database can be upgraded automatically.

<br>

## The five-minute version (local development)

Already comfortable with Go, Node and Discord bots? This is the whole path in one place. Every step is explained properly later on.

```sh
git clone https://github.com/tyowk/siglobal.git && cd siglobal
make build

# Local development quickstart. For production, use SIGLOBAL_ENV=production
# and configure SIGLOBAL_ENCRYPTION_KEY from a secret store.
export SIGLOBAL_ENV=development
export SIGLOBAL_DATABASE_PATH=./data/siglobal.db
export SIGLOBAL_ENCRYPTION_KEY="$(openssl rand -base64 32)"
./bin/siglobal
```

In a second terminal:

```sh
MASTER="$(./bin/siglobal master-key)"

curl -sS -X POST http://127.0.0.1:8080/v1/apikeys \
  -H "Authorization: Bearer $MASTER" \
  -H "Content-Type: application/json" \
  -d '{"name":"SiGlobal provisioner","permissions":[{"permission":"gateway.manage"},{"permission":"guild.manage"},{"permission":"channel.manage"}]}'
```

Then create a gateway, register a channel, give the gateway credential to your bot and start it. Sections 6 to 8 cover each of those steps.

<br>

## How to read this guide

| If you want to...              | Read               |
| ------------------------------ | ------------------ |
| Understand the design first    | Sections 1 and 2   |
| Get something running today    | Sections 3 to 9    |
| Know what happens to a message | Section 10         |
| Scale or add redundancy        | Sections 11 and 12 |
| Put it on a server             | Sections 13 to 17  |
| Fix something that broke       | Section 16         |

<br>

## Contents

1. [What SiGlobal does](#1-what-siglobal-does)
2. [How the pieces fit together](#2-how-the-pieces-fit-together)
3. [Before you start](#3-before-you-start)
4. [Build and run the server locally](#4-build-and-run-the-server-locally)
5. [Bootstrap your admin credentials](#5-bootstrap-your-admin-credentials)
6. [Create a logical gateway](#6-create-a-logical-gateway)
7. [Register a guild and a channel](#7-register-a-guild-and-a-channel)
8. [Build a discord.js bot with the TypeScript SDK](#8-build-a-discordjs-bot-with-the-typescript-sdk)
9. [Try the two-bot example](#9-try-the-two-bot-example)
10. [What happens to a message](#10-what-happens-to-a-message)
11. [One bot, many shards, many processes](#11-one-bot-many-shards-many-processes)
12. [Ownership and failover](#12-ownership-and-failover)
13. [Deploy the server on a VPS](#13-deploy-the-server-on-a-vps)
14. [Work with the REST API](#14-work-with-the-rest-api)
15. [Backups, retention and maintenance](#15-backups-retention-and-maintenance)
16. [Monitoring and troubleshooting](#16-monitoring-and-troubleshooting)
17. [Production checklist](#17-production-checklist)
18. [FAQ](#18-faq)
19. [Further reading](#19-further-reading)

<br>

---

## 1. What SiGlobal does

SiGlobal links Discord channels from different servers into one shared conversation.

Your bot sits in each server as usual and watches its channels. When someone posts in a registered channel, the bot hands the message to the SiGlobal server. The server checks it, stores it, and queues a delivery for every other registered channel. Delivery workers then post it there through Discord webhooks.

Here's the picture with two servers:

1. Server A and Server B each have a registered `#global-chat`.
2. Someone writes a message in Server A.
3. The bot process that handles Server A's Discord shard submits it to SiGlobal.
4. SiGlobal stores it and queues a delivery to Server B.
5. A delivery worker posts it using one of Server B's webhooks.

Notice what the receiving side doesn't do: Server B's bot never downloads and reposts anything. The server's own workers do the posting.

**What gets relayed:** new messages, edits, deletes, replies, attachments, embeds and stickers. Messages go out formatted with Discord Components V2, and mentions are suppressed, so forwarded text can never ping a user, a role or `@everyone`.

**What SiGlobal is not:** it isn't a Discord bot framework, and it doesn't hold your bot token. It also doesn't scale out as a cluster. The server is a single process, and the sections below explain why that matters.

<br>

## 2. How the pieces fit together

### 2.1 The big picture

```mermaid
flowchart TB
    subgraph A["Bot host A"]
        DA["discord.js bot"]
        SA["TypeScript SDK"]
        DA <--> SA
    end

    subgraph B["Bot host B"]
        DB["discord.js bot"]
        SB["TypeScript SDK"]
        DB <--> SB
    end

    SA <-->|WSS / JSON| GW
    SB <-->|WSS / JSON| GW

    subgraph SERVER["One SiGlobal server instance"]
        GW["WebSocket gateway"]
        REST["REST API"]
        WORKERS["Delivery workers"]
        SQLITE[("SQLite")]
        GW <--> SQLITE
        REST <--> SQLITE
        WORKERS <--> SQLITE
    end

    DA -. Discord API .-> DISCORD["Discord"]
    DB -. Discord API .-> DISCORD
    WORKERS -->|Webhook HTTPS| DISCORD
    DASH["Admin dashboard / operator"] -->|HTTPS| REST
```

The REST API and the gateway share one HTTP listener. They're two interfaces on the same port, not two servers you configure separately.

### 2.2 Who does what

| Component                  | Job                                                                                                   |
| -------------------------- | ----------------------------------------------------------------------------------------------------- |
| **SiGlobal server**        | Authentication, registration, ownership, message storage, moderation, routing, delivery orchestration |
| **REST API**               | Provisioning and administration                                                                       |
| **WebSocket gateway**      | Live sessions with bot processes, speaking a JSON protocol                                            |
| **SQLite**                 | Everything that persists: resources, messages, delivery jobs and related state                        |
| **Delivery workers**       | Send queued webhook operations to Discord and record what happened                                    |
| **TypeScript / Go SDK**    | Handle the gateway protocol and help relay messages                                                   |
| **Your Discord bot**       | Talks to Discord, adapts events for the SDK and creates webhooks when asked                           |
| **Dashboard** _(optional)_ | An operator UI that calls the REST API                                                                |

### 2.3 Three identities you must not mix up

This is the part people trip over most, so it gets its own section.

| Identity            | What it is                                                                                                                                                                                | How many you have       |
| ------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------- |
| **API key**         | REST key (`sg_rest_...`) for REST API, or gateway credential (`sg_gateway_...`) for gateway WebSocket only. Master key (`sg_master_...`) is bootstrap-only for REST.                      | As many as you need     |
| **Logical gateway** | One bot _installation_. It has a gateway ID (`gwid_...`) and one permanent gateway credential (`sg_gateway_...`); every OS process of that installation uses the same gateway credential. | One per installation    |
| **Process session** | One running OS process connected to the gateway, with its own process identity, WebSocket session and shard assignment. The SDK manages the process and resume identity for you.          | One per running process |

A gateway is not a shard, and it is not a process.

### 2.4 REST or WebSocket?

| You want to...                                     | Use                              |
| -------------------------------------------------- | -------------------------------- |
| Create or revoke API keys                          | REST                             |
| Create, rename or revoke logical gateways          | REST                             |
| Register guilds and channels                       | REST                             |
| Inspect webhooks and messages                      | REST                             |
| Manage bans and restrictions                       | REST                             |
| Submit source messages                             | WebSocket, through the SDK       |
| Receive gateway configuration and webhook requests | WebSocket, through the SDK       |
| Deliver messages to destination channels           | The server, via Discord webhooks |

### 2.5 The one rule about deployment

> [!IMPORTANT]
> Run **one SiGlobal server process per SQLite database**. Never start two servers against the same database file.

Your _bots_ can spread across as many processes and machines as you like. The _server_ is not a replicated cluster.

<br>

---

## 3. Before you start

### 3.1 For the server

- Go **1.27.3 or newer**, which is what the repository currently requires.
- Git.
- Linux, macOS or Windows. The server is a single Go binary.
- Nothing else for the database. SQLite is embedded, and the driver is pure Go, so a normal build needs no C toolchain.

### 3.2 For the Discord bot

- A Discord application with a bot user.
- **Message Content Intent** switched on in the Developer Portal.
- The bot invited with the `bot` scope, plus `applications.commands` if you want the example slash command.
- In every channel you connect, the bot needs **View Channel**, **Read Message History** and **Manage Webhooks**.

> [!TIP]
> Don't hand the bot Administrator to make things work. Those three channel permissions are all SiGlobal needs.

### 3.3 For the TypeScript SDK and examples

- Node.js 22 or newer, for the discord.js example and the native WebSocket runtime.
- npm.
- The SDK lives in `clients/typescript` and **isn't on the npm registry yet**. You install it from your repository checkout.

Check what you have:

```sh
go version
node --version
npm --version
git --version
```

### 3.4 Pre-flight checklist

| Ready? | Item                                                                |
| :----: | ------------------------------------------------------------------- |
|   ☐    | Go 1.27.3+ installed                                                |
|   ☐    | Node.js 22+ installed                                               |
|   ☐    | A Discord bot token and Message Content Intent enabled              |
|   ☐    | The bot invited to a test server with the three channel permissions |
|   ☐    | A test text channel to use as `#global-chat`                        |
|   ☐    | `openssl` available (to generate the encryption key)                |

<br>

---

## 4. Build and run the server locally

### 4.1 Clone and build

```sh
git clone https://github.com/tyowk/siglobal.git
cd siglobal
make build
```

You'll find the binary at `bin/siglobal`.

### 4.2 Configure it with environment variables

SiGlobal reads its configuration from environment variables. On startup it also loads a `.env` file from the current working directory when present (existing environment variables take precedence). There is no server YAML file. Export the variables in your shell, use a `.env` file, or hand them over through your process manager.

For local development:

```sh
export SIGLOBAL_ENV=development
export SIGLOBAL_HTTP_ADDR=127.0.0.1:8080
export SIGLOBAL_DATABASE_PATH=./data/siglobal.db
export SIGLOBAL_ENCRYPTION_KEY="$(openssl rand -base64 32)"
```

The encryption key has to be standard Base64 that decodes to exactly 32 random bytes. The server uses it to encrypt Discord webhook tokens at rest.

> [!CAUTION]
> Don't generate a fresh key every time you start the server. If you lose the key, the webhook tokens already in your database can no longer be decrypted. For anything longer-lived than a quick experiment, generate the key once and store it somewhere safe.

Stick to the documented `SIGLOBAL_*` names from [Configuration](docs/configuration.md). Variable names copied from old examples may not mean anything anymore.

### 4.3 Start it

```sh
./bin/siglobal
```

By default it listens on `127.0.0.1:8080`, and REST and WebSocket share that address.

| Purpose           | URL                                                    |
| ----------------- | ------------------------------------------------------ |
| Liveness          | `http://127.0.0.1:8080/health/live`                    |
| Readiness         | `http://127.0.0.1:8080/health/ready`                   |
| General health    | `http://127.0.0.1:8080/health`                         |
| REST base         | `http://127.0.0.1:8080/v1`                             |
| WebSocket gateway | `ws://127.0.0.1:8080/v1/gateway`                       |
| Metrics           | `http://127.0.0.1:8080/metrics` (needs `metrics.read`) |

### 4.4 Check that it's alive

From another terminal:

```sh
curl -i http://127.0.0.1:8080/health/ready
```

You want HTTP 200. Anything else means the server isn't ready, and the logs will usually say why: a database, migration, configuration, encryption or worker problem all show up through this check.

<br>

---

## 5. Bootstrap your admin credentials

Every time the server starts, it generates a **runtime master key**. The key lives in memory and you fetch it over a local Unix socket. It isn't permanent, and the gateway won't accept it.

Think of it as the key you use once to let yourself in and cut a proper set of keys. Then you stop using it.

### 5.1 Get the master key

Run this on the server host, from the same working directory, with access to the configured master-key socket:

```sh
MASTER="$(./bin/siglobal master-key)"
```

If you installed the binary system-wide:

```sh
MASTER="$(/usr/local/bin/siglobal master-key)"
```

The command uses `SIGLOBAL_MASTER_KEY_SOCKET` by default, and you can pass a socket path as an argument instead.

> [!WARNING]
> The master key changes on every restart. Keep it out of your bot's environment and never expose it through a public API.

### 5.2 Create a real admin key

Use the master key to mint a normal, persistent API key:

```sh
curl -sS -X POST http://127.0.0.1:8080/v1/apikeys \
  -H "Authorization: Bearer $MASTER" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "SiGlobal provisioner",
    "permissions": [
      {"permission": "apikey.create"},
      {"permission": "apikey.read"},
      {"permission": "apikey.revoke"},
      {"permission": "gateway.manage"},
      {"permission": "gateway.read"},
      {"permission": "gateway.revoke"},
      {"permission": "guild.manage"},
      {"permission": "guild.read"},
      {"permission": "channel.manage"},
      {"permission": "channel.read"},
      {"permission": "webhook.read"},
      {"permission": "webhook.manage"}
    ]
  }'
```

The new key comes back in `data.key`, and **you only see it once**. The database stores a SHA-256 hash, so there's no way to recover it later. If you have `jq`, you can capture it straight away by piping the response through `jq -r .data.key`.

Put it in a secret manager or a protected environment file:

```sh
export SIGLOBAL_ADMIN_API_KEY='sg_rest_REPLACE_WITH_RETURNED_KEY'
```

That key is deliberately broad, which is fine for getting started. In a real deployment, give each service only the permissions it needs. Permissions are deny-by-default, some can be scoped to a single guild, and a key can't create another key with more power than it has.

### 5.3 Turn off master-key retrieval (optional)

Once your admin credentials are created and safely stored, you can close the local socket on the next start:

```sh
SIGLOBAL_MASTER_KEY_SOCKET=-
```

Do this only after you've confirmed that the admin key actually works. If you lose every admin key while the socket is disabled, getting back in takes a deliberate recovery procedure.

<br>

---

## 6. Create a logical gateway

A gateway stands for one bot installation. Create it **once**, not once per shard and not once per process.

### 6.1 Create it

```sh
curl -sS -X POST http://127.0.0.1:8080/v1/gateways \
  -H "Authorization: Bearer $SIGLOBAL_ADMIN_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "production-discord-bot"
  }'
```

The response contains:

- `data.gateway_id`, the logical gateway identifier
- `data.credential`, the permanent gateway credential, **shown once**
- metadata such as status and creation time

Gateway credentials are created with `gateway.connect` only. They cannot be given REST permissions and cannot authenticate REST endpoints.

Save both values:

```sh
export SIGLOBAL_GATEWAY_ID='gwid_REPLACE_WITH_RETURNED_ID'
export SIGLOBAL_GATEWAY_CREDENTIAL='sg_gateway_REPLACE_WITH_GATEWAY_KEY'
```

### 6.2 What can the gateway credential do?

A gateway credential is **not** a REST key. It is accepted only by the WebSocket gateway and carries only `gateway.connect`. Use separate `sg_rest_` keys for REST administration and provisioning.

For production, though, splitting the roles is safer:

| Key              | Permissions                                       | Used by                |
| ---------------- | ------------------------------------------------- | ---------------------- |
| Provisioning key | Guild and channel management                      | You, or an admin tool  |
| Gateway key      | Only `gateway.connect`                            | The bot processes      |
| Dashboard key    | Just what the dashboard's server-side routes need | Your dashboard backend |
| Monitoring key   | `metrics.read` plus any explicit reads            | Prometheus or similar  |

### 6.3 Handling the key

- Every process of the same installation shares this one key.
- Never create one gateway per process or per shard.
- Keep it out of Git and out of logs.
- If it leaks, revoke it and create a replacement gateway and key. Revoking a gateway disconnects its sessions and hands off the channels it owned.

<br>

---

## 7. Register a guild and a channel

Having a bot in a server doesn't put its channels into global chat. Registration is an explicit step, done through REST.

### 7.1 Register a channel

Swap in real Discord IDs and the gateway ID from the last section:

```sh
curl -i -X PUT \
  "http://127.0.0.1:8080/v1/guilds/GUILD_ID/channels/CHANNEL_ID" \
  -H "Authorization: Bearer $SIGLOBAL_ADMIN_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "guild_name": "My Discord Server",
    "channel_name": "global-chat",
    "gateway_ids": ["GATEWAY_ID"]
  }'
```

One call creates the guild, its first channel and the gateway association together, atomically. You don't need to make those three records separately.

The key needs `guild.manage` and `channel.manage`. If the guild or channel already exists you can get `409 RESOURCE_CONFLICT`. Read the existing resource and update it through the documented route instead of repeating setup.

### 7.2 What happens next

Registration kicks off a short chain of events:

1. The server records the guild, channel and gateway association.
2. It sends a webhook provisioning request to the connected process that handles that guild's Discord shard.
3. The SDK calls your bot's webhook `create` callback.
4. Your callback asks Discord to create a webhook in the channel.
5. The SDK registers the webhook ID and token with SiGlobal.
6. SiGlobal checks the webhook against Discord and stores its token encrypted.
7. Once the channel's webhook pool is complete, the channel is ready.

Each channel gets **three webhooks by default**. You can change that with `SIGLOBAL_WEBHOOK_POOL_SIZE` (1 to 15).

The server can't create webhooks on its own, because it never sees your Discord bot token. That's why your bot needs **Manage Webhooks** in the channel.

### 7.3 Setting up from the SDK instead

The high-level TypeScript SDK can do the registration for you:

```ts
await siglobal.setup({
	guild: { id: guild.id, name: guild.name },
	channel: { id: channel.id, name: channel.name },
});
```

Provision with a REST API key (`sg_rest_...`). The gateway credential cannot authenticate REST endpoints.

The demo's `/siglobal setup` command works like this, and it can attach several gateway IDs for failover.

> [!TIP]
> If webhook readiness times out, registration may already have succeeded and provisioning could still be going. Look at the resource and webhook state before you run setup again.

For production, I'd keep registration with a separate provisioning key so the runtime bot keys stay connection-only.

<br>

---

## 8. Build a discord.js bot with the TypeScript SDK

This is the core integration, trimmed to the essentials. Compare it with `examples/src/bot.ts` in the repo for the full, maintained version.

### 8.1 Set up the project

```sh
npm init -y
npm install discord.js dotenv
npm install /absolute/path/to/siglobal/clients/typescript
npm install --save-dev typescript @types/node
```

The path in the third line must point at the `clients/typescript` folder of your checkout. The package name is `@siglobal/client`, but it isn't published to npm yet. If you want the `dev` script below, also install `tsx` as a dev dependency.

A simple layout:

```text
my-discord-bot/
├── src/
│   └── index.ts
├── .env
├── .gitignore
├── package.json
└── tsconfig.json
```

### 8.2 Environment

Create `.env`:

```dotenv
DISCORD_BOT_TOKEN=your_discord_bot_token
SIGLOBAL_URL=http://127.0.0.1:8080
SIGLOBAL_GATEWAY_CREDENTIAL=sg_gateway_your_gateway_credential
```

For a remote server, use an HTTPS base URL such as `https://global.example.com`. The SDK works out the secure WebSocket URL from it.

And in `.gitignore`:

```gitignore
node_modules/
dist/
.env
```

Your Discord token, gateway credential, REST keys, and encryption key never belong in Git.

### 8.3 TypeScript config

`tsconfig.json`:

```json
{
	"compilerOptions": {
		"target": "ES2022",
		"module": "NodeNext",
		"moduleResolution": "NodeNext",
		"rootDir": "src",
		"outDir": "dist",
		"strict": true,
		"skipLibCheck": true,
		"types": ["node"]
	},
	"include": ["src/**/*.ts"]
}
```

And in `package.json`:

```json
{
	"type": "module",
	"scripts": {
		"build": "tsc",
		"start": "node dist/index.js",
		"dev": "node --import tsx src/index.ts"
	}
}
```

### 8.4 The bot

`src/index.ts`:

```ts
import "dotenv/config";

import { ChannelType, Client, GatewayIntentBits, PermissionFlagsBits, type Message } from "discord.js";

import { SiGlobal, type RelayMessage } from "@siglobal/client";

function required(name: string): string {
	const value = process.env[name]?.trim();
	if (!value) throw new Error(`Missing environment variable: ${name}`);
	return value;
}

const discord = new Client({
	intents: [GatewayIntentBits.Guilds, GatewayIntentBits.GuildMessages, GatewayIntentBits.MessageContent],
});

const siglobal = new SiGlobal({
	baseURL: required("SIGLOBAL_URL"),
	credential: required("SIGLOBAL_GATEWAY_CREDENTIAL"),

	webhooks: {
		create: async (channelID, index) => {
			const channel = await discord.channels.fetch(channelID);

			if (
				!channel ||
				(channel.type !== ChannelType.GuildText && channel.type !== ChannelType.GuildAnnouncement)
			) {
				throw new Error(`Unsupported or missing channel: ${channelID}`);
			}

			const me = channel.guild.members.me ?? (await channel.guild.members.fetchMe());

			if (!channel.permissionsFor(me)?.has(PermissionFlagsBits.ManageWebhooks)) {
				throw new Error(`Missing Manage Webhooks permission in channel ${channelID}`);
			}

			const webhook = await channel.createWebhook({
				name: `SiGlobal Relay ${index}`,
			});

			if (!webhook.token) {
				await webhook.delete("SiGlobal could not register this webhook");
				throw new Error("Discord did not return a webhook token.");
			}

			return {
				id: webhook.id,
				token: webhook.token,
			};
		},

		delete: async (_channelID, webhookID) => {
			const webhook = await discord.fetchWebhook(webhookID);
			await webhook.delete();
		},
	},
});

function toRelayMessage(message: Message): RelayMessage {
	return {
		id: message.id,
		guildID: message.guildId ?? "",
		channelID: message.channelId,

		author: {
			id: message.author.id,
			username: message.author.username,
			globalName: message.author.globalName,
			avatarURL: message.author.displayAvatarURL(),
			bot: message.author.bot,
		},

		content: message.content,

		attachments: [...message.attachments.values()].map(file => ({
			id: file.id,
			filename: file.name,
			content_type: file.contentType ?? "",
			size: file.size,
			width: file.width,
			height: file.height,
			url: file.url,
			proxy_url: file.proxyURL,
		})),

		embeds: message.embeds.map(embed => embed.toJSON()),

		stickers: [...message.stickers.values()].map(sticker => ({
			id: sticker.id,
			name: sticker.name,
			format_type: sticker.format,
			url: sticker.url,
		})),

		components: message.components.map(component => component.toJSON()),

		createdAt: message.createdTimestamp,

		...(message.reference?.messageId ? { replyTo: message.reference.messageId } : {}),
	};
}

let stopping = false;

async function main(): Promise<void> {
	siglobal.on("error", error => {
		console.error("[SiGlobal]", error);
	});

	siglobal.on("close", error => {
		if (!stopping) {
			console.warn("[SiGlobal] Connection closed; SDK will reconnect:", error);
		}
	});

	siglobal.on("configSync", () => {
		console.info("[SiGlobal] Configuration synchronized");
	});

	await discord.login(required("DISCORD_BOT_TOKEN"));
	await siglobal.login();

	discord.on("messageCreate", message => {
		if (stopping || message.author.bot || message.webhookId || !message.guildId) {
			return;
		}

		if (!siglobal.owns(message.channelId, message.guildId)) return;

		void siglobal
			.relay(toRelayMessage(message))
			.then(ack => {
				if (ack) {
					console.info(`Accepted ${message.id}: ${ack.global_message_id}`);
				}
			})
			.catch(error => {
				console.error("[SiGlobal] Message submission failed:", error);
			});
	});

	console.info(`Connected to SiGlobal gateway ${siglobal.gateway.ready.gateway_id}`);
}

async function shutdown(): Promise<void> {
	if (stopping) return;
	stopping = true;
	siglobal.destroy();
	await discord.destroy();
}

process.once("SIGINT", () => void shutdown());
process.once("SIGTERM", () => void shutdown());

void main().catch(async error => {
	console.error("Bot startup failed:", error);
	await shutdown();
	process.exitCode = 1;
});
```

This is a minimal integration, not a replacement for the repo's full example. The full one adds the setup slash command, extra validation, startup coordination and more careful shutdown and error handling.

### 8.5 Reading the code

The file has four jobs.

**Webhook callbacks.** The SDK doesn't depend on any Discord library, so it can't call discord.js itself. You supply two callbacks: `create(channelID, index)` makes a Discord webhook and returns its ID and token, and `delete(channelID, webhookID)` removes one when SiGlobal asks for cleanup. The SDK handles the protocol around them, and your callback does the actual Discord work.

> [!CAUTION]
> Webhook tokens are credentials. Don't log them or the packets that register them.

**The message adapter.** `toRelayMessage` converts a discord.js `Message` into SiGlobal's `RelayMessage`. The SDK then filters unsupported content according to the server's rules. SiGlobal never stores uploaded media files, only permitted references and metadata.

**The `messageCreate` handler.** It skips three kinds of message on purpose:

| Skipped                 | Why                                                                             |
| ----------------------- | ------------------------------------------------------------------------------- |
| Bot messages            | Keeps bots from relaying each other                                             |
| Webhook messages        | Stops relay loops, because SiGlobal's own deliveries arrive as webhook messages |
| Messages outside guilds | Global chat only makes sense in servers                                         |

After that it calls `siglobal.owns(channelID, guildID)`. Only the process that currently owns a channel should relay its messages, and this check stops a process from submitting for channels it doesn't hold. Failures from `relay()` are caught, so one bad submission doesn't become an unhandled rejection.

**Shutdown.** The `stopping` flag and the `shutdown` function close the SDK and the Discord client cleanly on `SIGINT` and `SIGTERM`.

### 8.6 Build and run

```sh
npm run build
npm start
```

The bot should log in to Discord, open its SiGlobal gateway session and receive a full configuration sync. It only relays messages from registered channels it owns.

<br>

---

## 9. Try the two-bot example

Before you wire up your own bot, run this one. It's the quickest honest end-to-end test, because the runner starts a local SiGlobal server and provisions two logical gateways for you. It also shows the failover setup from section 12 in action.

### 9.1 Create two bots

Make two bot applications in the Discord Developer Portal. For each one:

1. Enable Message Content Intent.
2. Invite it with the `bot` and `applications.commands` scopes.
3. Grant View Channel, Read Message History and Manage Webhooks in your test channels.
4. Make sure both bots can reach the channels you'll run setup in.

### 9.2 Configure the example

```sh
cd examples
cp .env.example .env
```

Edit `.env`:

```dotenv
DISCORD_BOT_TOKEN_1=YOUR_FIRST_BOT_TOKEN
DISCORD_BOT_TOKEN_2=YOUR_SECOND_BOT_TOKEN

SIGLOBAL_URL=http://127.0.0.1:8080
SIGLOBAL_HTTP_ADDR=127.0.0.1:8080
```

You don't need `SIGLOBAL_GATEWAY_CREDENTIAL` here. This runner creates its own local credentials.

### 9.3 Install and start

```sh
npm ci
npm start
```

The runner does a lot for you:

1. Checks both Discord tokens.
2. Builds the TypeScript SDK.
3. Installs and builds the example app if needed.
4. Builds the Go server.
5. Creates the local data directory.
6. Generates and keeps a local encryption key if you haven't set one.
7. Starts SiGlobal and waits until it's ready.
8. Fetches the current master key through the local socket.
9. Creates or reuses a local provisioning API key.
10. Creates or reuses two logical gateways and saves their credentials.
11. Starts both bot processes.

> [!CAUTION]
> Everything lives in `examples/.data/`: credentials, the local database, the encryption key and the server binary. It's full of secrets. Don't commit it or publish it.

This runner is a demo. It isn't a way to manage services in production.

### 9.4 Register a channel

When both bots are online, run this in a Discord server:

```text
/siglobal setup channel:#global-chat
```

You need the Manage Server permission to use it. The channel must be a text or announcement channel, and both bots need Manage Webhooks there.

The first bot registers the guild and channel and associates both example gateways. The two SDKs coordinate webhook provisioning, and once the pool is verified the command tells you the channel is ready. Run the same command in a second server to connect another channel.

### 9.5 Test it

Post a normal message in one registered channel. It should show up in the other through a SiGlobal-managed webhook. Then try a reply, an attachment and an embed.

### 9.6 Stop it

Press Ctrl+C in the runner terminal. It signals the bots and the server and waits for a graceful shutdown, with a bounded forced stop as a fallback.

<br>

---

## 10. What happens to a message

Knowing this lifecycle makes debugging far easier.

```mermaid
sequenceDiagram
    autonumber
    participant U as User
    participant D as Discord
    participant B as Bot A + SDK
    participant S as SiGlobal server
    participant DB as SQLite
    participant W as Delivery worker

    U->>D: Posts in Server A
    D->>B: messageCreate
    B->>B: Eligible? Owns the channel?
    B->>S: message create (WebSocket)
    S->>S: Validate session, ownership, filters, limits
    S->>DB: Store message + delivery jobs (one transaction)
    S-->>B: Ack (accepted and queued)
    W->>DB: Pick up a delivery job
    W->>D: POST via Server B's webhook
    W->>DB: Record the outcome
```

### 10.1 The source event

Discord sends a message-create event to the bot process connected to the relevant shard. Your application decides whether the message is eligible and whether this process owns the channel.

### 10.2 SDK submission

`relay()` sends a JSON message-create operation over the process's WebSocket session. You never build protocol envelopes by hand with the high-level SDK.

### 10.3 Server validation

The server checks the authenticated session, process identity, ownership generation, message shape, moderation restrictions, content filters and rate limits. A rejection comes back as a structured error, for example:

`USER_BANNED` · `USER_RESTRICTED` · `GUILD_SUSPENDED` · `CHANNEL_SUSPENDED` · `MESSAGE_FILTERED` · `RATE_LIMITED` · `GATEWAY_NOT_OWNER` · `OWNERSHIP_EXPIRED`

### 10.4 Durable acceptance

The server writes the source message and all destination delivery jobs in one SQLite transaction _before_ it acknowledges the message.

> [!IMPORTANT]
> The acknowledgement means "accepted and queued". It does **not** mean every destination already has the message.

### 10.5 Asynchronous delivery

Workers pick up jobs, choose an available webhook from the destination's pool, format the relay and call Discord's webhook API. SiGlobal records the state of each job and retries known temporary failures up to the configured attempt limit.

### 10.6 Outcomes

| Outcome           | What it means                                                            |
| ----------------- | ------------------------------------------------------------------------ |
| `DELIVERED`       | Discord confirmed the operation                                          |
| Retryable failure | A known temporary problem, so it can be tried again                      |
| `DEAD_LETTER`     | A retryable job used up all its attempts                                 |
| `UNKNOWN`         | Discord may have applied the request, but the server couldn't confirm it |

`UNKNOWN` deserves special care. It is **never retried automatically**, and it blocks later operations for that destination until an operator reconciles it. That's on purpose: retrying blindly could post a duplicate of something Discord already accepted. Section 16.4 shows how to resolve one.

SiGlobal doesn't promise exactly-once delivery. For the precise guarantees, read [Architecture](docs/architecture.md) and [Operations](docs/operations.md).

### 10.7 Edits and deletes

The server supports edits and deletes through the documented REST and gateway functionality. The adapter in section 8 only demonstrates message _creation_. To forward edits and deletes from your bot, implement those operations from the current SDK and protocol reference instead of assuming the create adapter covers them.

<br>

---

## 11. One bot, many shards, many processes

Scaling is a core part of SiGlobal's design, and you don't need any glue code to do it.

### 11.1 Many shards in one process

If a single OS process runs several Discord shards, use **one** SiGlobal instance for that process and attach each shard's normalized message source with `attachShard()`:

```text
One Node.js process
  ├── Discord shard 0 ─┐
  ├── Discord shard 1 ─┼── one SiGlobal SDK instance
  ├── Discord shard 2 ─┤       └── one WebSocket
  └── Discord shard 3 ─┘
```

`attachShard(source)` takes a `ShardMessageSource`. The SDK README and the [sharding guide](docs/sharding.md) describe the exact adapter contract.

### 11.2 Shards split across processes

If you split shards across OS processes, each process gets its own SDK instance and its own WebSocket. With four shards and four workers:

| Worker   | `shardCount` | `shardIDs` |
| -------- | -----------: | ---------- |
| Worker 0 |            4 | `[0]`      |
| Worker 1 |            4 | `[1]`      |
| Worker 2 |            4 | `[2]`      |
| Worker 3 |            4 | `[3]`      |

All workers share the same `SIGLOBAL_URL`, the same permanent gateway credential (`SIGLOBAL_GATEWAY_CREDENTIAL`) and the same total `DISCORD_SHARD_COUNT`. Each one gets its own non-overlapping `DISCORD_SHARD_IDS`.

Worker 0:

```dotenv
SIGLOBAL_URL=https://global.example.com
SIGLOBAL_GATEWAY_CREDENTIAL=sg_gateway_same_gateway_credential_for_all_workers
DISCORD_BOT_TOKEN=your_discord_bot_token
DISCORD_SHARD_COUNT=4
DISCORD_SHARD_IDS=0
```

Workers 1, 2 and 3 change only the last line, to `DISCORD_SHARD_IDS=1`, `2` and `3`.

The repo has a runnable worker at `examples/src/multi-process-worker.ts` that shows this direct-connection pattern with discord.js and the TypeScript SDK.

### 11.3 The two places the shard config goes

The SDK needs to know its shards:

```ts
const siglobal = new SiGlobal({
	baseURL: process.env.SIGLOBAL_URL!,
	credential: process.env.SIGLOBAL_GATEWAY_CREDENTIAL!,
	shardCount,
	shardIDs,
	webhooks,
});

await siglobal.login();
```

and so does the discord.js client, with the _same_ assignment:

```ts
const discord = new Client({
	shards: shardIDs,
	shardCount,
	intents: [GatewayIntentBits.Guilds, GatewayIntentBits.GuildMessages, GatewayIntentBits.MessageContent],
});
```

Use the same total shard count everywhere and give each shard ID to exactly one process. The server validates assignments and rejects overlap.

### 11.4 No coordinator needed

Every process connects straight to SiGlobal. You don't have to build:

- a local HTTP server that forwards messages between processes
- a local WebSocket coordinator
- a custom IPC layer
- leader election
- a process that relays its siblings' traffic

Your bot can still use IPC for its own reasons. SiGlobal just doesn't need it.

### 11.5 Multiple machines

Workers can live on different VPS machines. They still connect directly to the one SiGlobal server, with the same gateway credential and non-overlapping shard assignments. Use TLS/WSS for remote connections, keep the shared credential in a secret manager, and never expose the server's plain HTTP listener directly to the internet.

### 11.6 Limits

| Limit                                                  | Value                                                  |
| ------------------------------------------------------ | ------------------------------------------------------ |
| Connected OS processes per logical gateway             | 100                                                    |
| Active gateway process connections per server instance | 1,000                                                  |
| Global connection cap                                  | Configurable with `SIGLOBAL_WEBSOCKET_MAX_CONNECTIONS` |

These cap _connections_. They aren't Discord shard limits.

<br>

---

## 12. Ownership and failover

Sharding and failover sound similar, but they solve different problems. Keep them apart in your head.

### 12.1 Who owns a channel

The server routes guild configuration and operations to the process assigned to that guild's Discord shard. Channel ownership belongs to a logical gateway, while lease renewal and eligibility are scoped to the process responsible for the shard. A process heartbeat renews only the leases for the shards it was assigned.

### 12.2 Leases and generations

An owner holds a time-limited lease, **90 seconds by default**. Whenever ownership transfers, the ownership _generation_ goes up by one. A process that still holds an old generation can't keep submitting messages, because the server rejects them. This is called generation fencing, and it's what prevents two processes from writing as the owner at the same time.

### 12.3 The distinction that matters

Sibling processes of the same logical gateway do **not** automatically take over a channel from a process that vanished, unless they also own that channel's Discord shard.

After the process lease expires, a different, **independent gateway installation** with a live process for that shard can take ownership.

### 12.4 Setting up real failover

For failover, create separate logical gateways for independent bot installations and associate more than one with the channel.

```mermaid
flowchart LR
    CH(["Channel: global-chat"])
    GA["Gateway A<br/>Bot A installation"]
    GB["Gateway B<br/>Bot B installation"]
    CH --- GA
    CH --- GB
    GA -. "owns now" .-> OWN{{"Current owner"}}
    GB -. "standby" .-> OWN
```

Only one gateway owns the channel at a time. The two-bot example from section 9 is set up exactly like this: different gateway IDs, different permanent keys.

What happens when the owner dies:

```mermaid
flowchart TD
    A["Gateway A's process stops heartbeating"] --> B["Lease runs out (90s default)"]
    B --> C["Gateway B has a live process for that shard"]
    C --> D["B takes ownership, generation +1"]
    D --> E["A's stale submissions are rejected<br/>GATEWAY_NOT_OWNER / OWNERSHIP_EXPIRED"]
```

> [!TIP]
> Easy way to remember it: more workers of _one_ gateway give you **scale**. More _independent_ gateways on a channel give you **failover**.

### 12.5 Reconnecting

The TypeScript SDK reconnects with bounded exponential backoff and jitter and tries to resume the process session. The default resume window is six hours, and it's separate from the heartbeat liveness timeout. After a reconnect the client gets a full `config_sync`, and it should replace its local ownership and configuration snapshot with that authoritative state.

> [!WARNING]
> SiGlobal does **not** replay missed gateway dispatch history. A process that's offline can miss events and webhook requests, and the SDK won't automatically resubmit messages whose outcome was ambiguous.

<br>

---

## 13. Deploy the server on a VPS

This is a production-minded Ubuntu setup. Change paths and user names to fit your environment.

### 13.1 Prerequisites

```sh
sudo apt update
sudo apt install -y git curl ca-certificates
```

Install Go 1.27.3 or newer from the official instructions, then check it:

```sh
go version
```

### 13.2 Service account and directories

```sh
sudo useradd --system --home-dir /opt/siglobal --shell /usr/sbin/nologin siglobal
sudo install -d -o siglobal -g siglobal -m 0750 /opt/siglobal
sudo install -d -o siglobal -g siglobal -m 0700 /var/lib/siglobal
sudo install -d -o root -g root -m 0750 /etc/siglobal
```

### 13.3 Build and install

On your build machine:

```sh
git clone https://github.com/tyowk/siglobal.git
cd siglobal
make build
```

Copy the binary to the VPS and install it:

```sh
sudo install -o root -g root -m 0755 bin/siglobal /usr/local/bin/siglobal
```

You can also build directly on the VPS if you'd rather.

### 13.4 Generate the encryption key

```sh
openssl rand -base64 32
```

Store the output in a protected secret store or the root-owned environment file, and back it up **separately** from the database. Losing or changing it means the stored webhook tokens can't be decrypted anymore.

### 13.5 Environment file

Create `/etc/siglobal/siglobal.env`:

```dotenv
SIGLOBAL_ENV=production
SIGLOBAL_HTTP_ADDR=127.0.0.1:8080
SIGLOBAL_DATABASE_PATH=/var/lib/siglobal/siglobal.db
SIGLOBAL_BACKUP_DIR=/var/lib/siglobal/backups
SIGLOBAL_MASTER_KEY_SOCKET=/run/siglobal/master.sock
SIGLOBAL_TRUSTED_PROXIES=127.0.0.1
SIGLOBAL_ENCRYPTION_KEY=REPLACE_WITH_GENERATED_BASE64_KEY
SIGLOBAL_LOG_LEVEL=info
```

Lock it down:

```sh
sudo chown root:root /etc/siglobal/siglobal.env
sudo chmod 0600 /etc/siglobal/siglobal.env
```

Configuration is environment-only. A YAML file won't be picked up.

### 13.6 systemd service

Create `/etc/systemd/system/siglobal.service`:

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

Keep `TimeoutStopSec` longer than the server's configured graceful shutdown timeout, otherwise systemd may kill it mid-shutdown.

Start it, check it and follow the logs:

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now siglobal
sudo systemctl status siglobal
sudo journalctl -u siglobal -f
```

Then confirm readiness:

```sh
curl -i http://127.0.0.1:8080/health/ready
```

### 13.7 Put a TLS reverse proxy in front

SiGlobal speaks plain HTTP and WebSocket. For anyone outside the machine, terminate TLS at a reverse proxy and use HTTPS and WSS. A working Nginx example:

```nginx
map $http_upgrade $connection_upgrade {
    default upgrade;
    '' close;
}

server {
    listen 443 ssl;
    server_name global.example.com;

    ssl_certificate     /path/to/fullchain.pem;
    ssl_certificate_key /path/to/privkey.pem;

    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_http_version 1.1;

        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection $connection_upgrade;

        proxy_read_timeout 3600s;
    }
}
```

Three things to get right here:

- **Real certificates and a sound TLS setup.** The paths above are placeholders.
- **Forwarded IPs.** The proxy has to overwrite or safely append client IP headers, and `SIGLOBAL_TRUSTED_PROXIES` should list only proxy addresses that clients can't bypass. Get this wrong and every client may end up sharing one rate limit.
- **The read timeout.** WebSocket sessions are long-lived, so the proxy timeout has to be generous enough for them and their heartbeats.

Your bots then use:

```dotenv
SIGLOBAL_URL=https://global.example.com
```

and the SDK switches to secure WebSocket for gateway sessions.

> [!WARNING]
> Don't expose `/metrics` publicly. Scrape it over a private network with a key that holds `metrics.read`.

<br>

---

## 14. Work with the REST API

REST handles provisioning, administration and inspection. It is not how bots send messages.

Everything is under `/v1` and takes:

```http
Authorization: Bearer sg_rest_...
Content-Type: application/json
```

Successful responses use one envelope:

```json
{
	"success": true,
	"data": {},
	"request_id": "req_..."
}
```

and errors use another:

```json
{
	"success": false,
	"error": {
		"code": "RESOURCE_NOT_FOUND",
		"message": "the requested resource does not exist"
	},
	"request_id": "req_..."
}
```

Keep the `request_id` handy. It's how you match a client error to the server logs.

### 14.1 Resource map

| Resource   | Example route            | Typical use                                   |
| ---------- | ------------------------ | --------------------------------------------- |
| API keys   | `/v1/apikeys`            | Create, inspect and revoke credentials        |
| Gateways   | `/v1/gateways`           | Manage logical bot installations              |
| Guilds     | `/v1/guilds`             | Register and inspect Discord guilds           |
| Channels   | `/v1/channels`           | Manage registered channels                    |
| Webhooks   | `/v1/webhooks`           | Inspect, register, delete and repair webhooks |
| Messages   | `/v1/messages`           | Read, edit and delete stored messages         |
| Users      | `/v1/users`              | Read profiles and moderation state            |
| Routing    | `/v1/routing/exclusions` | Manage directional guild exclusions           |
| Deliveries | `/v1/deliveries/unknown` | Inspect ambiguous delivery outcomes           |

[docs/api.md](docs/api.md) has the exact methods, request bodies, response fields, permissions and error codes. Trust it over any dashboard mock-up when you're guessing at a payload.

### 14.2 Permissions at a glance

These are the permissions this guide uses.

| Permission                             | Lets you                                         |
| -------------------------------------- | ------------------------------------------------ |
| `apikey.create` / `.read` / `.revoke`  | Manage API keys                                  |
| `gateway.manage` / `.read` / `.revoke` | Manage logical gateways                          |
| `gateway.connect`                      | Open gateway sessions (the bot key's permission) |
| `guild.manage` / `.read`               | Register and inspect guilds                      |
| `channel.manage` / `.read`             | Register and inspect channels                    |
| `webhook.manage` / `.read`             | Manage and inspect webhooks                      |
| `message.read`                         | Read stored messages                             |
| `user.ban`                             | Ban users                                        |
| `metrics.read`                         | Read Prometheus metrics                          |
| `system.read`                          | Inspect unknown deliveries                       |
| `system.manage`                        | Reconcile unknown deliveries                     |

### 14.3 Handy examples

List gateways:

```sh
curl -sS "https://global.example.com/v1/gateways" \
  -H "Authorization: Bearer $SIGLOBAL_ADMIN_API_KEY"
```

Inspect webhooks (tokens never appear in normal responses):

```sh
curl -sS "https://global.example.com/v1/webhooks" \
  -H "Authorization: Bearer $SIGLOBAL_ADMIN_API_KEY"
```

Read recent messages (needs `message.read`):

```sh
curl -sS "https://global.example.com/v1/messages?limit=20" \
  -H "Authorization: Bearer $SIGLOBAL_ADMIN_API_KEY"
```

Ban a user (needs `user.ban`):

```sh
curl -i -X POST \
  "https://global.example.com/v1/users/USER_ID/ban" \
  -H "Authorization: Bearer $SIGLOBAL_ADMIN_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"reason":"Repeated global chat spam"}'
```

List unknown deliveries (needs `system.read`; reconciling needs `system.manage`, so read the operations guide first):

```sh
curl -sS "https://global.example.com/v1/deliveries/unknown" \
  -H "Authorization: Bearer $SIGLOBAL_ADMIN_API_KEY"
```

### 14.4 Building a dashboard safely

Put a backend between the browser and SiGlobal:

```mermaid
flowchart LR
    BR["Browser"] -->|"Dashboard login / session"| DBK["Dashboard backend"]
    DBK -->|"HTTPS + server-side bearer key"| API["SiGlobal REST API"]
    API --> SQ[("SQLite")]
```

> [!CAUTION]
> Never put an unrestricted admin key in frontend JavaScript, local storage or a publicly downloadable config file. The browser logs in to _your_ backend, and the backend enforces what that operator may do before making the SiGlobal calls.

<br>

---

## 15. Backups, retention and maintenance

### 15.1 How long messages are kept

`SIGLOBAL_MESSAGE_RETENTION` defaults to `168h`, which is seven days. After a message expires, its content and its attachment, embed and sticker data are purged, as long as no delivery or moderation job is still active for it. Other record types have their own retention settings, listed in [Configuration](docs/configuration.md).

### 15.2 Automatic backups

SiGlobal uses SQLite's online backup API. It takes a backup at startup and then on a schedule. Each backup is integrity-checked and written with restrictive permissions.

| Setting                     | Default          |
| --------------------------- | ---------------- |
| `SIGLOBAL_BACKUP_INTERVAL`  | `24h`            |
| `SIGLOBAL_BACKUP_RETENTION` | `720h`           |
| `SIGLOBAL_BACKUP_DIR`       | `./data/backups` |

> [!WARNING]
> Never back up by copying the live database file. Committed data can still be sitting in SQLite's WAL, so a plain file copy can miss it. Use the built-in online backup.

Also copy the backups **off the VPS**. A backup on the same disk won't help you if the disk dies.

### 15.3 Restoring

1. Stop SiGlobal. Keep the current database and logs so you can work out what went wrong.
2. Pick a verified backup and restore it to the configured database path.
3. Set restrictive permissions on the files and directories.
4. Put back the **exact encryption key** that was active when that backup was made.
5. Start SiGlobal and wait for readiness.
6. Fetch the new runtime master key if you need admin bootstrap access.
7. Check webhook state, pending deliveries, moderation data and gateway reconnections.

The master key is regenerated on every start and the encryption key is not. They do different jobs, so don't confuse them.

The precise procedure is in [Operations: backup and restore](docs/operations.md#backup-and-restore).

### 15.4 Cleanup and VACUUM

Retention deletes rows, but SQLite normally keeps the freed pages for reuse, so the file doesn't shrink right away. SiGlobal schedules cleanup and VACUUM maintenance for you.

| Setting                            | Default | What it does                          |
| ---------------------------------- | ------- | ------------------------------------- |
| `SIGLOBAL_CLEANUP_INTERVAL`        | `1h`    | How often retention cleanup runs      |
| `SIGLOBAL_VACUUM_INTERVAL`         | `24h`   | How often it checks whether to VACUUM |
| `SIGLOBAL_VACUUM_MIN_FREE_PAGES`   | `1000`  | Minimum reusable free pages           |
| `SIGLOBAL_VACUUM_MIN_FREE_PERCENT` | `20`    | Minimum free-page percentage          |

VACUUM can eat a lot of I/O and temporary disk space. On a large database, pick conservative thresholds and let it run when things are quiet. Setting the interval to `0s` turns scheduled VACUUM off.

### 15.5 Guard the encryption key

Your database backup and your encryption key must be recoverable _together_. Keep the key separate from the backup, with equally strict access controls. A restored database paired with the wrong key can't decrypt its stored webhook tokens.

<br>

---

## 16. Monitoring and troubleshooting

### 16.1 Health endpoints

| Endpoint        | Tells you                                 |
| --------------- | ----------------------------------------- |
| `/health/live`  | The process is alive                      |
| `/health/ready` | It's ready to serve traffic               |
| `/health`       | General health                            |
| `/metrics`      | Prometheus metrics (needs `metrics.read`) |

### 16.2 Everyday commands

```sh
sudo systemctl status siglobal
sudo journalctl -u siglobal -f
curl -i http://127.0.0.1:8080/health/ready
```

Gateways (needs `gateway.read`):

```sh
curl -sS http://127.0.0.1:8080/v1/gateways \
  -H "Authorization: Bearer $SIGLOBAL_ADMIN_API_KEY"
```

Webhooks (needs `webhook.read`):

```sh
curl -sS http://127.0.0.1:8080/v1/webhooks \
  -H "Authorization: Bearer $SIGLOBAL_ADMIN_API_KEY"
```

Unknown deliveries (needs `system.read`):

```sh
curl -sS http://127.0.0.1:8080/v1/deliveries/unknown \
  -H "Authorization: Bearer $SIGLOBAL_ADMIN_API_KEY"
```

### 16.3 Where to look first

When something's off, work down this list. It usually finds the problem quickly.

1. **Is the server ready?** `curl` the readiness endpoint, then read the logs if it isn't.
2. **Is the bot connected?** Look for the `Connected to SiGlobal gateway` log line and a `configSync` event.
3. **Is the channel registered and ready?** Check the channel and its webhooks through the API.
4. **Does the right process own it?** Check the shard assignment and ownership.
5. **Is delivery stuck?** Look at pending and dead-letter counts, then unknown deliveries.

### 16.4 Common problems

| Symptom                                             | Likely cause and next step                                                                                                  |
| --------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| Server exits and mentions `SIGLOBAL_ENCRYPTION_KEY` | Production needs a valid standard-Base64 key that decodes to exactly 32 bytes                                               |
| `/health/ready` fails                               | Read the logs for database, migration, encryption, configuration or worker failures                                         |
| Webhook management is disabled                      | The encryption key is missing. Configure it and restart                                                                     |
| Gateway authentication fails                        | Check that the key is active, tied to the right gateway and has global `gateway.connect`                                    |
| Bot connects but receives no channels               | Confirm channel registration, gateway association and shard/process assignment                                              |
| Channel shows `NEEDS_REPAIR`                        | No healthy webhook is available. Check bot connectivity and Manage Webhooks, then inspect or request repair through the API |
| Messages accepted but not delivered                 | Check pending delivery metrics, webhook health and unknown deliveries                                                       |
| `GATEWAY_NOT_OWNER` or `OWNERSHIP_EXPIRED`          | The process submitted with stale ownership. Wait for the authoritative `config_sync`, and the SDK will update its state     |
| WebSocket keeps dropping                            | Check the proxy's upgrade headers and read timeout. It must allow long sessions and heartbeats                              |
| All clients share one rate limit                    | Check `SIGLOBAL_TRUSTED_PROXIES`. Trust the proxy address only if clients can't bypass it                                   |
| Discord webhook unavailable                         | Check outbound connectivity to Discord, webhook validity and channel permissions                                            |
| Restored database can't use old webhooks            | The restored server has a different encryption key from the one used for that backup                                        |
| An unknown delivery blocks a destination            | An operator has to check Discord and reconcile it. Don't blindly retry                                                      |

### 16.5 Resolving an ambiguous delivery

An `UNKNOWN` job means the server can't tell whether Discord applied the request. It isn't a normal retry queue, so treat it carefully.

1. List them with `GET /v1/deliveries/unknown` (`system.read`).
2. Go and look at the destination Discord channel to see whether the operation actually happened.
3. Reconcile with `POST /v1/deliveries/{queue_id}/reconcile` (`system.manage`).

If a CREATE was posted, mark it delivered and supply the Discord message ID. If it wasn't posted, use the documented `RETRY` outcome.

> [!CAUTION]
> Only choose `RETRY` once you've confirmed Discord did _not_ apply the operation. Otherwise you'll create a duplicate.

More in [Operations: ambiguous delivery outcomes](docs/operations.md#ambiguous-delivery-outcomes).

<br>

---

## 17. Production checklist

### Server

- [ ] One SiGlobal process per SQLite database
- [ ] Runs as a dedicated unprivileged OS user
- [ ] Database on a local disk, not a network filesystem
- [ ] HTTP listener bound to loopback or a private interface
- [ ] A TLS-terminating reverse proxy in front of remote traffic
- [ ] Trusted proxy addresses configured correctly
- [ ] Server and Go toolchain kept up to date

### Secrets and permissions

- [ ] Random 32-byte Base64 encryption key generated
- [ ] Encryption key backed up separately from the database
- [ ] Environment files and data directories protected
- [ ] Master-key retrieval kept local, and disabled after bootstrap if that suits you
- [ ] Separate least-privilege keys for provisioning, bot gateways, dashboards and monitoring
- [ ] No Discord tokens, API keys, webhook tokens or encryption keys in Git
- [ ] Exposed keys rotated and unused credentials revoked

### Discord

- [ ] Message Content Intent enabled
- [ ] Bots invited with only the scopes and permissions they need
- [ ] View Channel, Read Message History and Manage Webhooks granted in connected channels
- [ ] No Administrator permission granted just for SiGlobal
- [ ] Every process has the right Discord shard assignment
- [ ] Bot and webhook echoes ignored in custom adapters

### Operations

- [ ] Readiness and Prometheus metrics monitored
- [ ] Pending and dead-letter delivery counts monitored
- [ ] Every unknown delivery investigated
- [ ] Backups copied off-host
- [ ] Database restore and encryption-key recovery tested
- [ ] Retention and VACUUM settings reviewed for your workload
- [ ] Graceful shutdown and reconnect behavior tested

<br>

---

## 18. FAQ

**Do I need one gateway per shard or per process?**
No. One gateway per bot _installation_. Its processes all share the same key.

**Can I run two SiGlobal servers for redundancy?**
Not against the same database. It's one server process per SQLite database. Redundancy for the _bots_ comes from independent gateways (section 12).

**Does SiGlobal store the files people upload?**
No. It stores permitted references and metadata, not the media files themselves.

**Can forwarded messages ping people?**
No. Relays suppress mentions, so users, roles and `@everyone` stay quiet.

**Is delivery exactly-once?**
No. That's not promised. Ambiguous cases become `UNKNOWN` and wait for an operator, so you don't get silent duplicates.

**What if my bot is offline for a while?**
Missed events aren't replayed. When it reconnects it receives a fresh `config_sync`, and the SDK tries to resume the session within the resume window.

**Can I use a library other than discord.js?**
Yes. The SDKs don't care about the Discord library. You supply the webhook `create` and `delete` callbacks and an adapter that turns your library's messages into relay messages.

**Should the bot ever see the master key?**
Never. It's a bootstrap secret for administrators, and the gateway doesn't accept it anyway.

**I lost my admin key. Now what?**
If master-key retrieval is still enabled, fetch the current master key on the server host and create a new admin key. If you disabled it, you'll need the deliberate recovery procedure.

**I lost the encryption key.**
The webhook tokens already stored can't be decrypted. This is why the key is backed up separately and tested during restore drills.

**Where's the config file?**
There isn't one. Configuration is environment variables only.

<br>

---

## 19. Further reading

This guide is the long walk-through. The documents below are the authority on each subsystem.

| Document                                       | Read it for                                                  |
| ---------------------------------------------- | ------------------------------------------------------------ |
| [Getting started](docs/getting-started.md)     | A short first-server and first-bot walkthrough               |
| [Architecture](docs/architecture.md)           | Components, storage, ownership and delivery guarantees       |
| [Sharding](docs/sharding.md)                   | Multi-shard, multi-process and multi-machine setups          |
| [Configuration](docs/configuration.md)         | Every environment variable and its default                   |
| [REST API](docs/api.md)                        | Exact routes, bodies, permissions, pagination and errors     |
| [Gateway protocol](docs/protocol.md)           | JSON packets, handshake, heartbeats, ownership and reconnect |
| [Messages](docs/messages.md)                   | Message fields, filtering, routing and delivery semantics    |
| [Security](docs/security.md)                   | Credential handling, permission scopes and hardening         |
| [Operations](docs/operations.md)               | Monitoring, backups, restore, retention and reconciliation   |
| [TypeScript SDK](clients/typescript/README.md) | SDK methods, adapters, reconnect and lifecycle               |
| [Go SDK](clients/go/README.md)                 | Go session and relay integration                             |
| [discord.js examples](examples/)               | Complete two-bot and multi-process examples                  |

<br>

---

## The mental model, in five lines

1. **Run one SiGlobal server** with its SQLite database and its encryption key.
2. **Use the master key once**, to create normal admin API keys.
3. **Create one logical gateway per bot installation** and share its key across that installation's processes.
4. **Register guilds and channels**, and let the SDK's webhook callbacks create and register the Discord webhooks.
5. **Let the SDK submit and the server deliver.** REST is for administration, WebSocket is for live gateway traffic, and the ownership rules decide sharding and failover.

Keep those boundaries clear and the rest of SiGlobal gets much easier to reason about.
