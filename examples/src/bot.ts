import {
	ChannelType,
	Client as DiscordClient,
	GatewayIntentBits,
	PermissionFlagsBits,
	SlashCommandBuilder,
	type Channel,
	type Guild,
	type ChatInputCommandInteraction,
	type Message,
} from "discord.js";
import { SiGlobal, WebhookPoolTimeoutError, type RelayMessage } from "@siglobal/client";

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

const botName = required("SIGLOBAL_BOT_NAME");
const discordToken = required("DISCORD_BOT_TOKEN");
const credential = process.env.SIGLOBAL_GATEWAY_CREDENTIAL?.trim();
if (!credential) throw new Error("Missing required environment variable SIGLOBAL_GATEWAY_CREDENTIAL");
const restToken = process.env.SIGLOBAL_REST_TOKEN?.trim();
const setupBot = botName === "example-bot-1";
const gatewayIDs = setupBot
	? required("SIGLOBAL_GATEWAY_IDS")
			.split(",")
			.map(id => id.trim())
			.filter(Boolean)
	: [];
if (setupBot && (gatewayIDs.length !== 2 || new Set(gatewayIDs).size !== 2)) {
	throw new Error("SIGLOBAL_GATEWAY_IDS must contain both example gateway IDs.");
}

const discord = new DiscordClient({
	intents: [GatewayIntentBits.Guilds, GatewayIntentBits.GuildMessages, GatewayIntentBits.MessageContent],
});

const createdWebhooks = new Map<string, { delete(reason?: string): Promise<void> }>();

const siglobal = new SiGlobal({
	baseURL: required("SIGLOBAL_BASE_URL"),
	credential,
	...(restToken ? { restToken } : {}),
	webhooks: {
		create: async (channelID, index) => {
			const channel = await discord.channels.fetch(channelID);
			if (!channel || !canCreateWebhooks(channel)) {
				throw new Error("Discord channel is missing, unsupported, or not a server text channel.");
			}
			const me = channel.guild.members.me ?? (await channel.guild.members.fetchMe());
			if (!channel.permissionsFor(me)?.has(PermissionFlagsBits.ManageWebhooks)) {
				throw new Error(`Grant Manage Webhooks to ${botName} in channel ${channelID}.`);
			}
			const webhook = await channel.createWebhook({
				name: `SiGlobal Relay ${index}`,
				reason: `SiGlobal webhook pool for channel ${channelID}`,
			});
			if (!webhook.token) {
				await webhook.delete("SiGlobal could not register a webhook without a token");
				throw new Error("Discord created a webhook without returning its token.");
			}
			createdWebhooks.set(webhook.id, webhook);
			return { id: webhook.id, token: webhook.token };
		},
		delete: async (_channelID, webhookID) => {
			const webhook = createdWebhooks.get(webhookID);
			if (!webhook) throw new Error(`Cannot clean up unknown webhook ${webhookID}.`);
			await webhook.delete("SiGlobal rejected webhook registration");
			createdWebhooks.delete(webhookID);
		},
	},
});

let stopping = false;
const commandRegistrations = new Map<string, Promise<void>>();

siglobal.on("configSync", () => {
	console.info(`[${botName}] received config_sync`);
});
siglobal.on("error", error => {
	console.warn(`[${botName}] ${error.message}`);
});
siglobal.on("close", error => {
	if (stopping) return;
	console.warn(`[${botName}] SiGlobal gateway disconnected; reconnecting: ${error.message}`);
});

function toRelayMessage(message: Message): RelayMessage {
	const attachments = [...message.attachments.values()].map(attachment => ({
		id: attachment.id,
		filename: attachment.name,
		content_type: attachment.contentType ?? "",
		size: attachment.size,
		width: attachment.width,
		height: attachment.height,
		url: attachment.url,
		...(attachment.proxyURL ? { proxy_url: attachment.proxyURL } : {}),
	}));
	const stickers = [...message.stickers.values()].map(sticker => ({
		id: sticker.id,
		name: sticker.name,
		format_type: sticker.format,
		url: sticker.url,
	}));
	const reference = message.reference?.messageId;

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
		attachments,
		embeds: message.embeds.map(embed => embed.toJSON()),
		stickers,
		components: message.components.map(component => component.toJSON()),
		createdAt: message.createdTimestamp,
		...(reference ? { replyTo: reference } : {}),
	};
}

async function shutdown(): Promise<void> {
	if (stopping) return;
	stopping = true;
	siglobal.destroy();
	await discord.destroy();
}

async function main(): Promise<void> {
	await siglobal.login();
	if (stopping) {
		siglobal.destroy();
		return;
	}

	discord.on("messageCreate", message => {
		if (
			stopping ||
			message.author.bot ||
			message.webhookId ||
			!message.guildId ||
			!siglobal.owns(message.channelId, message.guildId)
		) {
			return;
		}
		const payload = toRelayMessage(message);
		void siglobal
			.relay(payload)
			.then(ack => {
				if (!ack) return;
				console.info(
					`[${botName}] message ${message.id} accepted=${ack.accepted} global_id=${ack.global_message_id}`,
				);
			})
			.catch((error: unknown) => {
				console.error(
					`[${botName}] could not submit message: ${error instanceof Error ? error.message : "unknown error"}`,
				);
			});
	});

	discord.once("ready", () => {
		console.info(
			`[${botName}] logged into Discord and connected to SiGlobal as ${siglobal.gateway.ready.gateway_id}`,
		);
		if (setupBot) {
			for (const guild of discord.guilds.cache.values()) {
				void registerSetupCommand(guild).catch((error: unknown) => {
					console.error(
						`[${botName}] could not register /siglobal in guild ${guild.id}: ${
							error instanceof Error ? error.message : "unknown error"
						}`,
					);
					process.exitCode = 1;
					void shutdown();
				});
			}
		}
	});

	if (setupBot) {
		discord.on("guildCreate", guild => {
			void registerSetupCommand(guild).catch((error: unknown) => {
				console.error(
					`[${botName}] could not register /siglobal in guild ${guild.id}: ${
						error instanceof Error ? error.message : "unknown error"
					}`,
				);
				process.exitCode = 1;
				void shutdown();
			});
		});
		discord.on("interactionCreate", interaction => {
			if (!interaction.isChatInputCommand() || interaction.commandName !== "siglobal") return;
			if (interaction.options.getSubcommand() !== "setup") return;
			void handleSetup(interaction).catch(async (error: unknown) => {
				console.error(
					`[${botName}] /siglobal setup failed: ${error instanceof Error ? error.message : "unknown error"}`,
				);
				const reply =
					error instanceof Error
						? `Setup failed: ${error.message}`
						: "Setup failed with an unknown error. Check the bot logs.";
				try {
					if (interaction.deferred || interaction.replied) {
						await interaction.editReply(reply);
					} else {
						await interaction.reply({ content: reply, ephemeral: true });
					}
				} catch (replyError) {
					console.error(
						`[${botName}] could not report /siglobal setup failure: ${
							replyError instanceof Error ? replyError.message : "unknown error"
						}`,
					);
				}
			});
		});
	}
	await discord.login(discordToken);
}

const setupCommand = new SlashCommandBuilder()
	.setName("siglobal")
	.setDescription("Manage this server's SiGlobal connection")
	.setDefaultMemberPermissions(PermissionFlagsBits.ManageGuild)
	.addSubcommand(subcommand =>
		subcommand
			.setName("setup")
			.setDescription("Connect a text channel to the global chat")
			.addChannelOption(option =>
				option
					.setName("channel")
					.setDescription("Choose the channel to connect")
					.addChannelTypes(ChannelType.GuildText, ChannelType.GuildAnnouncement)
					.setRequired(true),
			),
	);

async function registerSetupCommand(guild: Guild): Promise<void> {
	const application = discord.application;
	if (!setupBot || !application) return;
	const pending = commandRegistrations.get(guild.id);
	if (pending) return pending;
	const registration = (async () => {
		const commands = await application.commands.fetch({ guildId: guild.id });
		const legacyCommand = commands.find(command => command.name === "siglobal-setup");
		if (legacyCommand) {
			await application.commands.delete(legacyCommand.id, guild.id);
		}
		const existing = commands.find(command => command.name === setupCommand.name);
		if (existing) {
			await application.commands.edit(existing.id, setupCommand, guild.id);
		} else {
			await application.commands.create(setupCommand, guild.id);
		}
	})();
	commandRegistrations.set(guild.id, registration);
	try {
		await registration;
	} finally {
		commandRegistrations.delete(guild.id);
	}
}

async function handleSetup(interaction: ChatInputCommandInteraction): Promise<void> {
	if (!setupBot) throw new Error("Guild setup is only available on the configured setup bot.");
	if (!interaction.guildId || !interaction.guild) {
		await interaction.reply({
			content: "Run /siglobal setup inside a Discord server.",
			ephemeral: true,
		});
		return;
	}
	const guildID = interaction.guildId;
	const guildName = interaction.guild.name;
	if (!interaction.memberPermissions?.has(PermissionFlagsBits.ManageGuild)) {
		await interaction.reply({
			content: "You need Manage Server permission to run /siglobal setup.",
			ephemeral: true,
		});
		return;
	}

	const channel = interaction.options.getChannel("channel", true);
	if (
		(channel.type !== ChannelType.GuildText && channel.type !== ChannelType.GuildAnnouncement) ||
		!("guildId" in channel) ||
		channel.guildId !== guildID
	) {
		await interaction.reply({
			content: "Choose a text channel from this server.",
			ephemeral: true,
		});
		return;
	}
	const botMember = interaction.guild.members.me ?? (await interaction.guild.members.fetchMe());
	if (!channel.permissionsFor(botMember)?.has(PermissionFlagsBits.ManageWebhooks)) {
		await interaction.reply({
			content: `I need **Manage Webhooks** permission in ${channel}. Grant it to both SiGlobal bots, then try again.`,
			ephemeral: true,
		});
		return;
	}
	await interaction.deferReply({ ephemeral: true });

	let result: Awaited<ReturnType<SiGlobal["setup"]>>;
	try {
		result = await siglobal.setup({
			guild: { id: guildID, name: guildName },
			channel: { id: channel.id, name: channel.name },
			gatewayIDs,
		});
	} catch (error) {
		if (!(error instanceof WebhookPoolTimeoutError)) throw error;
		await interaction.editReply(
			`## ${channel.name} registered\n` +
				`Guild setup succeeded, but webhook verification is still pending. ${error.message}`,
		);
		return;
	}
	await interaction.editReply(
		`## ${channel.name} connected\n` +
			`Both relay bots are assigned to **${guildName}**, and ${result.activeWebhooks} relay webhook${
				result.activeWebhooks === 1 ? " is" : "s are"
			} verified. Chat is ready. ` +
			"Keep **Manage Webhooks** enabled for both bots so failover and automatic repair work.",
	);
}

process.once("SIGINT", () => void shutdown());
process.once("SIGTERM", () => void shutdown());

void main().catch((error: unknown) => {
	if (stopping) return;
	console.error(`[${botName}] startup failed: ${error instanceof Error ? error.message : "unknown error"}`);
	process.exitCode = 1;
	void shutdown();
});
