import {
	ChannelType,
	Client as DiscordClient,
	GatewayIntentBits,
	PermissionFlagsBits,
	type Channel,
	type Message,
} from "discord.js";
import { SiGlobal, type RelayMessage } from "@siglobal/client";

function canCreateWebhooks(
	channel: Channel,
): channel is Extract<Channel, { type: ChannelType.GuildText | ChannelType.GuildAnnouncement }> {
	return channel.type === ChannelType.GuildText || channel.type === ChannelType.GuildAnnouncement;
}

const required = (name: string): string => {
	const value = process.env[name]?.trim();
	if (!value) throw new Error(`Missing required environment variable ${name}`);
	return value;
};

const shardCount = Number(required("DISCORD_SHARD_COUNT"));
const shardIDs = required("DISCORD_SHARD_IDS")
	.split(",")
	.map(value => Number(value.trim()));
if (
	!Number.isSafeInteger(shardCount) ||
	shardCount < 1 ||
	shardIDs.length === 0 ||
	shardIDs.some(id => !Number.isSafeInteger(id) || id < 0 || id >= shardCount) ||
	new Set(shardIDs).size !== shardIDs.length
) {
	throw new Error("This worker needs a valid shard count and unique shard IDs within that count.");
}

const discord = new DiscordClient({
	shards: shardIDs,
	shardCount,
	intents: [GatewayIntentBits.Guilds, GatewayIntentBits.GuildMessages, GatewayIntentBits.MessageContent],
});

const siglobal = new SiGlobal({
	baseURL: required("SIGLOBAL_URL"),
	credential: required("SIGLOBAL_GATEWAY_CREDENTIAL"),
	shardCount,
	shardIDs,
	webhooks: {
		create: async (channelID, index) => {
			const channel = await discord.channels.fetch(channelID);
			if (!channel || !canCreateWebhooks(channel)) {
				throw new Error(`Channel ${channelID} cannot create relay webhooks.`);
			}
			const member = channel.guild.members.me ?? (await channel.guild.members.fetchMe());
			if (!channel.permissionsFor(member)?.has(PermissionFlagsBits.ManageWebhooks)) {
				throw new Error(`Grant Manage Webhooks to the bot in channel ${channelID}.`);
			}
			const webhook = await channel.createWebhook({ name: `SiGlobal Relay ${index}` });
			if (!webhook.token) {
				await webhook.delete("SiGlobal could not register a webhook without a token");
				throw new Error("Discord returned a webhook without a token.");
			}
			return { id: webhook.id, token: webhook.token };
		},
		delete: async (_channelID, webhookID) => {
			await (await discord.fetchWebhook(webhookID)).delete();
		},
	},
});

function toRelayMessage(message: Message): RelayMessage {
	return {
		id: message.id,
		guildID: message.guildId!,
		channelID: message.channelId,
		author: {
			id: message.author.id,
			username: message.author.username,
			globalName: message.author.globalName,
			avatarURL: message.author.displayAvatarURL(),
			bot: message.author.bot,
		},
		content: message.content,
		...(message.reference?.messageId ? { replyTo: message.reference.messageId } : {}),
		createdAt: message.createdTimestamp,
	};
}

siglobal.on("error", console.error);
siglobal.on("close", error => console.warn("SiGlobal disconnected; reconnecting:", error));

await Promise.all([discord.login(required("DISCORD_BOT_TOKEN")), siglobal.login()]);
const detachShard = siglobal.attachShard({
	onMessageCreate(listener) {
		const onCreate = (message: Message) => {
			if (message.author.bot || message.webhookId || !message.guildId) return;
			listener(toRelayMessage(message));
		};
		discord.on("messageCreate", onCreate);
		return () => discord.off("messageCreate", onCreate);
	},
});

console.info(`Connected process ${siglobal.gateway.ready.process_id} for Discord shards ${shardIDs.join(",")}`);

let stopping = false;
const shutdown = () => {
	if (stopping) return;
	stopping = true;
	detachShard();
	siglobal.destroy();
	discord.destroy();
};
process.once("SIGINT", shutdown);
process.once("SIGTERM", shutdown);
