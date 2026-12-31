# Getting started

This guide takes you from a fresh checkout to a bot relaying messages between two Discord channels. Set aside about twenty minutes.

## Requirements

- **Go 1.27.3 or newer** to build. The SQLite driver is pure Go, so you don't need a C toolchain.
- **A Discord application with a bot user** for each server group you want to connect. Enable the **Message Content Intent**, invite the bot with the `bot` and `applications.commands` scopes, and grant it **View Channel**, **Read Message History** and **Manage Webhooks** in the channels you connect.
- **Node.js 18 or newer** if you use the TypeScript client.

## 1. Build and start the server

```sh
git clone https://github.com/tyowk/siglobal.git
cd siglobal
make build
```

Generate an encryption key. SiGlobal uses it to encrypt webhook tokens, and webhook management is switched off without it:

```sh
export SIGLOBAL_ENCRYPTION_KEY=$(openssl rand -base64 32)
export SIGLOBAL_ENV=development
./bin/siglobal
```

> [!CAUTION]
> Back this key up separately from the database. Without it, the stored webhook tokens can't be decrypted.

Check that the server is healthy:

```sh
curl -s localhost:8080/health/ready
```

`SIGLOBAL_ENV` defaults to `production`. Production refuses to start without an encryption key, and its HTTP listener should sit behind a TLS-terminating reverse proxy. See [Configuration](configuration.md) and [Operations](operations.md).

## 2. Create an administrative API key

Every start, SiGlobal generates a runtime **master key**. It lives in memory and you read it through a local Unix socket, never from a file or over the network:

```sh
MASTER=$(./bin/siglobal master-key)
```

Use it once to create a normal API key that has only the permissions you need:

```sh
curl -s -X POST localhost:8080/v1/apikeys \
  -H "Authorization: Bearer $MASTER" -H 'Content-Type: application/json' \
  -d '{
    "name": "admin",
    "permissions": [
      {"permission": "gateway.manage"}, {"permission": "gateway.read"},
      {"permission": "guild.manage"},   {"permission": "guild.read"},
      {"permission": "channel.manage"}, {"permission": "channel.read"},
      {"permission": "webhook.read"},   {"permission": "webhook.manage"}
    ]
  }'
```

The new key comes back in `data.key` and looks like `sg_rest_...`. **You'll only see it once.** Put it in your secret manager as a provisioning/admin key:

```sh
export SIGLOBAL_ADMIN_API_KEY=sg_rest_...
```

The master key changes on every restart, so think of it as a bootstrap tool, not a long-lived credential.

## 3. Create a gateway

A gateway is one logical bot _installation_. It isn't a Discord shard. Create one gateway and use its permanent gateway credential from every process of that installation, so don't make one per shard. Only create two or more gateways for a guild when you want failover across independent bot installations.

```sh
curl -s -X POST localhost:8080/v1/gateways \
  -H "Authorization: Bearer $SIGLOBAL_ADMIN_API_KEY" -H 'Content-Type: application/json' \
  -d '{ "name": "bot-1" }'
```

The response includes a `gateway_id` (`gwid_...`) and a one-time `credential` (`sg_gateway_...`). That credential is permanently tied to this gateway and carries only `gateway.connect`. It cannot authenticate REST requests. Keep it in your secret manager and share the same credential with every bot process:

```sh
export SIGLOBAL_GATEWAY_CREDENTIAL=sg_gateway_...
```

A typical response:

```json
{
	"success": true,
	"data": {
		"gateway_id": "gwid_...",
		"name": "bot-1",
		"status": "ACTIVE",
		"created_at": 1767225600,
		"last_seen_at": null,
		"revoked_at": null,
		"online": false,
		"session": null,
		"credential": "sg_gateway_..."
	},
	"request_id": "..."
}
```

## 4. Register a guild and channel

Registration is an explicit, authenticated REST call. Bots can't register themselves over the WebSocket. One request creates the guild, its first channel and the gateway associations atomically:

```sh
curl -s -X PUT localhost:8080/v1/guilds/GUILD_ID/channels/CHANNEL_ID \
  -H "Authorization: Bearer $SIGLOBAL_ADMIN_API_KEY" -H 'Content-Type: application/json' \
  -d '{"guild_name": "My server", "channel_name": "global-chat", "gateway_ids": ["GATEWAY_ID"]}'
```

Registering a guild or channel that already exists returns `409 RESOURCE_CONFLICT`.

The channel is granted to a connected gateway, which then receives a `webhook_create` request and creates the relay webhooks. The channel starts receiving messages once its webhook pool is complete (`SIGLOBAL_WEBHOOK_POOL_SIZE`, default 3).

> [!TIP]
> Use a separate REST API key for registration and administration. Gateway credentials are for gateway WebSocket connections only and do not authenticate REST.

For a multi-shard bot, use the same gateway credential from every process and give each process its own non-overlapping shard IDs. The server routes each guild's configuration and operations to the process assigned to that guild's Discord shard. The [sharding guide](sharding.md) describes the direct-connection pattern and the TypeScript adapter contract.

## 5. Connect a bot

The TypeScript SDK handles the gateway handshake, webhook creation, ownership and failover. This example uses discord.js:

```ts
import { ChannelType, Client, GatewayIntentBits } from "discord.js";
import { SiGlobal } from "@siglobal/client";

const discord = new Client({
	intents: [GatewayIntentBits.Guilds, GatewayIntentBits.GuildMessages, GatewayIntentBits.MessageContent],
});

const siglobal = new SiGlobal({
	baseURL: "http://localhost:8080",
	credential: process.env.SIGLOBAL_GATEWAY_CREDENTIAL!,
	webhooks: {
		create: async (channelID, index) => {
			const channel = await discord.channels.fetch(channelID);
			if (channel?.type !== ChannelType.GuildText) throw new Error("not a text channel");
			const webhook = await channel.createWebhook({
				name: `SiGlobal Relay ${index}`,
			});
			if (!webhook.token) throw new Error("Discord returned no webhook token");
			return { id: webhook.id, token: webhook.token };
		},
		delete: async (_channelID, webhookID) => {
			await (await discord.fetchWebhook(webhookID)).delete();
		},
	},
});

siglobal.on("error", console.error);
siglobal.on("close", error => {
	console.warn("SiGlobal disconnected; reconnecting:", error);
});

await discord.login(process.env.DISCORD_BOT_TOKEN);
await siglobal.login();

discord.on("messageCreate", message => {
	if (message.author.bot || message.webhookId || !message.guildId) return;
	void siglobal
		.relay({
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
			...(message.reference?.messageId ? { replyTo: message.reference.messageId } : {}),
			createdAt: message.createdTimestamp,
		})
		.catch(console.error);
});
```

Every process of this bot uses the same gateway credential. With four Discord shards, for example, you'd start four workers with `shardCount: 4` and `shardIDs` of `[0]`, `[1]`, `[2]` and `[3]`. A worker may own several shard IDs, but assignments must never overlap. A gateway accepts up to 100 connected processes by default, and each server instance caps all active gateway process connections at 1000.

`relay` resolves to `null` when this gateway doesn't own the message's channel, or when nothing forwardable is left after filtering. The complete bot in [`examples/src/bot.ts`](../examples/src/bot.ts) also forwards attachments, embeds and stickers, and registers a `/siglobal setup` slash command.

Working in another language? See the [Go client](../clients/go/README.md), or implement the [gateway protocol](protocol.md) directly.

## 6. Verify

Send a message in the registered channel, then check the pipeline:

```sh
curl -s "localhost:8080/v1/messages?limit=5" -H "Authorization: Bearer $SIGLOBAL_ADMIN_API_KEY"
curl -s localhost:8080/v1/webhooks -H "Authorization: Bearer $SIGLOBAL_ADMIN_API_KEY"
```

The first call needs `message.read`, so add it to your key or create another one. Then register a second channel, ideally in another guild, and the message will appear there.

## Try the complete example

[`examples`](../examples) starts a local server and two discord.js bots with one command, including key and gateway provisioning:

```sh
cd examples
cp .env.example .env
npm ci
npm start
```

Before `npm ci`, edit `.env` and set `DISCORD_BOT_TOKEN_1` and `DISCORD_BOT_TOKEN_2`.

In each Discord server, run `/siglobal setup channel:#your-channel` as a member with Manage Server permission. Both bots need **Manage Webhooks** in that channel. Then try stopping one bot: ownership of the channel moves to the other.

## Next steps

- [Configuration](configuration.md): retention, rate limits, timeouts, proxies and more.
- [Security](security.md): lock down keys and run behind TLS.
- [Operations](operations.md): systemd, reverse proxy, metrics, backups and recovery.
