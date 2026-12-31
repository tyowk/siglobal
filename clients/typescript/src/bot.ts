import { SiGlobalClient } from "./client.js";
import { filterAttachments, filterEmbeds, filterStickers, truncateContent } from "./filter.js";
import type { SetupGuildChannelResult } from "./client.js";
import { GatewayError, type GatewayConnection, type GatewayConnectOptions } from "./gateway.js";
import type { Attachment, GatewayConfigSync, GatewayMessageAck, GatewayPacket, Sticker } from "./types.js";
import type { GatewayResume } from "./types.js";

export interface WebhookHandler {
	create(channelID: string, index: number): Promise<{ id: string; token: string }>;
	delete(channelID: string, webhookID: string): Promise<void>;
}

export interface SiGlobalOptions {
	baseURL: string;
	/** Gateway credential (sg_gateway_...) used for WebSocket gateway auth. */
	credential: string;
	/** Optional REST API key (sg_rest_...) used for REST/admin calls such as setup(). */
	restToken?: string;
	shardCount?: number;
	shardIDs?: number[];
	webhooks: WebhookHandler;
	fetcher?: typeof fetch;
	gateway?: GatewayConnectOptions;
	/** Reconnects by default; set enabled false to leave reconnect control to the caller. */
	reconnect?: {
		enabled?: boolean;
		minRetryDelayMs?: number;
		maxRetryDelayMs?: number;
	};
	syncTimeoutMs?: number;
}

export interface RelayAuthor {
	id: string;
	username: string;
	globalName?: string | null;
	avatarURL?: string | null;
	bot?: boolean;
}

export interface RelayMessage {
	id: string;
	guildID: string;
	channelID: string;
	author: RelayAuthor;
	content?: string;
	attachments?: Attachment[];
	embeds?: unknown[];
	stickers?: Sticker[];
	components?: unknown[];
	replyTo?: string;
	createdAt?: number | Date;
}

export interface ShardMessageSource {
	onMessageCreate(listener: (message: RelayMessage) => void): () => void;
}

export interface SetupOptions {
	guild: { id: string; name: string };
	channel: { id: string; name: string };
	gatewayIDs?: string[];
	webhookTimeoutMs?: number;
}

export interface SiGlobalEvents {
	ready: [];
	configSync: [GatewayConfigSync];
	error: [Error];
	close: [Error];
}

type Listener<K extends keyof SiGlobalEvents> = (...args: SiGlobalEvents[K]) => void;

interface ChannelState {
	guildID: string;
	generation: number | null;
}

interface OwnershipEvent {
	channel_id: string;
	guild_id: string;
	ownership_generation: number;
}

const ACTIVE_CHANNEL_STATUSES = new Set(["ACTIVE", "NEEDS_REPAIR"]);
const MAX_PENDING_WEBHOOK_CANDIDATES = 1024;

export class SiGlobal {
	readonly rest: SiGlobalClient;

	private readonly options: SiGlobalOptions;
	private readonly channels = new Map<string, ChannelState>();
	private readonly listeners: {
		[K in keyof SiGlobalEvents]: Set<Listener<K>>;
	} = {
		ready: new Set(),
		configSync: new Set(),
		error: new Set(),
		close: new Set(),
	};
	private connection: GatewayConnection | undefined;
	private closing = false;
	private configSequence = -1;
	private processID: string | undefined;
	private resume: GatewayResume | undefined;
	private loginPromise: Promise<this> | undefined;
	private loginController: AbortController | undefined;
	private reconnectController: AbortController | undefined;
	private reconnectPromise: Promise<void> | undefined;
	private readonly relaysInFlight = new Map<string, Promise<GatewayMessageAck | null>>();
	private readonly relayedMessages = new Set<string>();
	private readonly relayedMessageOrder: string[] = [];
	private readonly shardUnsubscribers = new Set<() => void>();
	private readonly pendingWebhooks = new Map<string, Array<{ id: string; token: string }>>();
	private pendingWebhookCount = 0;

	constructor(options: SiGlobalOptions) {
		if (!options.baseURL || !options.credential) {
			throw new TypeError("baseURL and credential are required");
		}
		const minRetryDelayMs = options.reconnect?.minRetryDelayMs ?? 500;
		const maxRetryDelayMs = options.reconnect?.maxRetryDelayMs ?? 30_000;
		if (!Number.isSafeInteger(minRetryDelayMs) || minRetryDelayMs < 1) {
			throw new TypeError("reconnect.minRetryDelayMs must be a positive integer");
		}
		if (!Number.isSafeInteger(maxRetryDelayMs) || maxRetryDelayMs < minRetryDelayMs) {
			throw new TypeError("reconnect.maxRetryDelayMs must be an integer >= minRetryDelayMs");
		}
		this.options = options;
		this.rest = new SiGlobalClient({
			baseURL: options.baseURL,
			token: options.restToken ?? "",
			...(options.fetcher ? { fetcher: options.fetcher } : {}),
		});
	}

	get gateway(): GatewayConnection {
		if (!this.connection) throw new Error("SiGlobal is not logged in");
		return this.connection;
	}

	on<K extends keyof SiGlobalEvents>(event: K, listener: Listener<K>): this {
		this.listeners[event].add(listener);
		return this;
	}

	off<K extends keyof SiGlobalEvents>(event: K, listener: Listener<K>): this {
		this.listeners[event].delete(listener);
		return this;
	}

	async login(): Promise<this> {
		if (this.connection) return this;
		if (this.loginPromise) return this.loginPromise;
		this.loginPromise = this.loginInternal();
		try {
			return await this.loginPromise;
		} finally {
			this.loginPromise = undefined;
		}
	}

	private async loginInternal(): Promise<this> {
		this.closing = false;
		const controller = new AbortController();
		this.loginController = controller;
		const externalSignal = this.options.gateway?.signal;
		const abortFromExternal = () => controller.abort();
		const reconnectSignal = this.reconnectController?.signal;
		const abortFromReconnect = () => controller.abort();
		if (externalSignal?.aborted) controller.abort();
		else externalSignal?.addEventListener("abort", abortFromExternal, { once: true });
		if (reconnectSignal?.aborted) controller.abort();
		else reconnectSignal?.addEventListener("abort", abortFromReconnect, { once: true });
		let connection: GatewayConnection;
		try {
			const gatewayOptions: GatewayConnectOptions = {
				...this.options.gateway,
				...(this.options.shardCount === undefined ? {} : { shardCount: this.options.shardCount }),
				...(this.options.shardIDs === undefined ? {} : { shardIDs: this.options.shardIDs }),
				...(this.processID ? { processID: this.processID } : {}),
				...(this.resume ? { resume: this.resume } : {}),
				signal: controller.signal,
			};
			connection = await this.rest.connectGatewayCredential(this.options.credential, gatewayOptions);
		} finally {
			externalSignal?.removeEventListener("abort", abortFromExternal);
			reconnectSignal?.removeEventListener("abort", abortFromReconnect);
			if (this.loginController === controller) this.loginController = undefined;
		}
		if (this.closing) {
			connection.close();
			throw new Error("SiGlobal login was cancelled");
		}
		this.connection = connection;
		this.processID = connection.ready.process_id;
		if (!connection.ready.resumed) {
			this.configSequence = -1;
			this.resume = {
				session_id: connection.ready.session_id,
				process_id: connection.ready.process_id,
				sequence: connection.lastSequence,
			};
		}

		let resolveSync!: () => void;
		const synced = new Promise<void>(resolve => (resolveSync = resolve));
		connection.onConfigSync((config, sequence) => {
			this.applyConfig(config, sequence);
			resolveSync();
		});
		connection.handleWebhookRequests({
			prepare: async request => {
				this.assertOwned(request.channel_id, request.guild_id, request.ownership_generation);
				return {
					createWebhook: async index => {
						this.assertOwned(request.channel_id, request.guild_id, request.ownership_generation);
						let webhook = this.pendingWebhooks.get(request.channel_id)?.[0];
						if (!webhook) {
							if (this.pendingWebhookCount >= MAX_PENDING_WEBHOOK_CANDIDATES) {
								throw new Error(
									"Too many unconfirmed Discord webhooks; resolve pending provisioning first.",
								);
							}
							const created = await this.options.webhooks.create(request.channel_id, index);
							if (!created?.id || !created.token) {
								if (created?.id) await this.options.webhooks.delete(request.channel_id, created.id);
								throw new Error("Discord returned a webhook without an ID or token.");
							}
							try {
								this.rememberPendingWebhook(request.channel_id, created);
							} catch (error) {
								try {
									await this.options.webhooks.delete(request.channel_id, created.id);
								} catch (cleanupError) {
									throw new AggregateError(
										[
											error instanceof Error
												? error
												: new Error("Could not retain webhook candidate"),
											cleanupError instanceof Error
												? cleanupError
												: new Error("Webhook cleanup failed"),
										],
										"Could not retain or clean up the new Discord webhook",
									);
								}
								throw error;
							}
							if (this.channels.get(request.channel_id)?.generation !== request.ownership_generation) {
								try {
									await this.options.webhooks.delete(request.channel_id, created.id);
									this.forgetPendingWebhook(request.channel_id, created.id);
								} catch (cleanupError) {
									throw new AggregateError(
										[
											new Error("Channel ownership changed while creating webhooks."),
											cleanupError instanceof Error
												? cleanupError
												: new Error("Webhook cleanup failed"),
										],
										"Could not clean up a webhook created after ownership changed",
									);
								}
								throw new Error("Channel ownership changed while creating webhooks.");
							}
							webhook = created;
						}
						return { webhook_id: webhook.id, token: webhook.token };
					},
					deleteWebhook: async webhookID => {
						await this.options.webhooks.delete(request.channel_id, webhookID);
						this.forgetPendingWebhook(request.channel_id, webhookID);
					},
					webhookRegistered: webhookID => this.forgetPendingWebhook(request.channel_id, webhookID),
				};
			},
			onError: error => this.emit("error", error),
		});
		const ended = this.pump(connection, resolveSync);

		const timeoutMs = this.options.syncTimeoutMs ?? 15_000;
		let timer: ReturnType<typeof setTimeout> | undefined;
		try {
			await Promise.race([
				synced,
				ended.then(() => {
					throw new Error("Gateway closed before SiGlobal sent config_sync");
				}),
				new Promise<never>((_, reject) => {
					timer = setTimeout(
						() => reject(new Error("Timed out waiting for SiGlobal config_sync")),
						timeoutMs,
					);
				}),
			]);
		} catch (error) {
			connection.close();
			if (this.connection === connection) {
				this.connection = undefined;
				this.channels.clear();
			}
			this.closing = false;
			throw error;
		} finally {
			clearTimeout(timer);
		}
		this.emit("ready");
		return this;
	}

	async setup(options: SetupOptions): Promise<SetupGuildChannelResult> {
		return this.rest.setupGuildChannel({
			guildID: options.guild.id,
			guildName: options.guild.name,
			channelID: options.channel.id,
			channelName: options.channel.name,
			gatewayIDs: options.gatewayIDs ?? [this.gateway.ready.gateway_id],
			gateway: this.gateway,
			...(options.webhookTimeoutMs === undefined ? {} : { webhookTimeoutMs: options.webhookTimeoutMs }),
		});
	}

	owns(channelID: string, guildID?: string): boolean {
		const channel = this.channels.get(channelID);
		if (!channel || channel.generation === null) return false;
		return guildID === undefined || channel.guildID === guildID;
	}

	async relay(message: RelayMessage): Promise<GatewayMessageAck | null> {
		const channel = this.channels.get(message.channelID);
		if (!channel || channel.generation === null || channel.guildID !== message.guildID) {
			return null;
		}
		const content = message.content === undefined ? undefined : truncateContent(message.content);
		const attachments = filterAttachments(message.attachments ?? []);
		const embeds = filterEmbeds(message.embeds ?? []);
		const stickers = filterStickers(message.stickers ?? []);
		if ((content ?? "").trim() === "" && attachments.length === 0 && embeds.length === 0 && stickers.length === 0) {
			return null;
		}
		const createdAt = message.createdAt ?? Date.now();
		const milliseconds = createdAt instanceof Date ? createdAt.getTime() : createdAt;
		return this.gateway.createMessage(
			{
				ownership_generation: channel.generation,
				message: {
					message_id: message.id,
					guild_id: message.guildID,
					channel_id: message.channelID,
					author: {
						id: message.author.id,
						username: message.author.username,
						global_name: message.author.globalName ?? null,
						avatar_url: message.author.avatarURL ?? null,
						bot: message.author.bot ?? false,
					},
					...(content === undefined ? {} : { content }),
					...(attachments.length > 0 ? { attachments } : {}),
					...(embeds.length > 0 ? { embeds } : {}),
					...(stickers.length > 0 ? { stickers } : {}),
					...(message.components ? { components: message.components } : {}),
					...(message.replyTo ? { reference: { message_id: message.replyTo } } : {}),
					timestamp: Math.floor(milliseconds / 1000),
				},
			},
			{ id: `relay-${message.id}` },
		);
	}

	/**
	 * Adds one Discord shard's normalized message stream to this shared gateway client.
	 * The source adapter filters bot/webhook echoes and fetches partial messages as needed.
	 *
	 * Attach each local Discord shard source to this process's SiGlobal instance.
	 * Multi-process workers each use their own instance and direct server connection,
	 * with the same API key and a unique shard assignment.
	 */
	attachShard(source: ShardMessageSource): () => void {
		const unsubscribeSource = source.onMessageCreate(message => {
			const key = `${message.guildID}:${message.channelID}:${message.id}`;
			if (this.relayedMessages.has(key)) return;
			const existing = this.relaysInFlight.get(key);
			if (existing) return;
			const pending = this.relay(message)
				.then(ack => {
					if (ack) {
						this.relayedMessages.add(key);
						this.relayedMessageOrder.push(key);
						if (this.relayedMessageOrder.length > 10_000) {
							const oldest = this.relayedMessageOrder.shift();
							if (oldest) this.relayedMessages.delete(oldest);
						}
					}
					return ack;
				})
				.catch(error => {
					this.emit("error", error instanceof Error ? error : new Error("Shard message relay failed"));
					return null;
				})
				.finally(() => this.relaysInFlight.delete(key));
			this.relaysInFlight.set(key, pending);
		});
		let attached = true;
		const unsubscribe = () => {
			if (!attached) return;
			attached = false;
			this.shardUnsubscribers.delete(unsubscribe);
			unsubscribeSource();
		};
		this.shardUnsubscribers.add(unsubscribe);
		return unsubscribe;
	}

	destroy(): void {
		this.closing = true;
		this.loginController?.abort();
		this.reconnectController?.abort();
		this.reconnectController = undefined;
		for (const unsubscribe of this.shardUnsubscribers) unsubscribe();
		this.shardUnsubscribers.clear();
		this.connection?.close();
		this.connection = undefined;
		this.channels.clear();
		this.pendingWebhooks.clear();
		this.pendingWebhookCount = 0;
		this.relayedMessages.clear();
		this.relayedMessageOrder.length = 0;
		this.relaysInFlight.clear();
	}

	private assertOwned(channelID: string, guildID: string, generation: number): void {
		const channel = this.channels.get(channelID);
		if (!channel || channel.guildID !== guildID || channel.generation !== generation) {
			throw new Error("Channel ownership changed; wait for ownership to stabilize.");
		}
	}

	private rememberPendingWebhook(channelID: string, webhook: { id: string; token: string }): void {
		const candidates = this.pendingWebhooks.get(channelID) ?? [];
		if (candidates.some(candidate => candidate.id === webhook.id)) return;
		if (this.pendingWebhookCount >= MAX_PENDING_WEBHOOK_CANDIDATES) {
			throw new Error("Too many unconfirmed Discord webhooks; resolve pending provisioning first.");
		}
		candidates.push(webhook);
		this.pendingWebhooks.set(channelID, candidates);
		this.pendingWebhookCount++;
	}

	private forgetPendingWebhook(channelID: string, webhookID: string): void {
		const candidates = this.pendingWebhooks.get(channelID);
		if (!candidates) return;
		const remaining = candidates.filter(candidate => candidate.id !== webhookID);
		this.pendingWebhookCount -= candidates.length - remaining.length;
		if (remaining.length === 0) this.pendingWebhooks.delete(channelID);
		else this.pendingWebhooks.set(channelID, remaining);
	}

	private applyConfig(config: GatewayConfigSync, sequence?: number): void {
		if (sequence !== undefined && sequence <= this.configSequence) return;
		if (sequence !== undefined) this.configSequence = sequence;
		this.channels.clear();
		for (const guild of config.guilds ?? []) {
			if (guild.status !== "ACTIVE") continue;
			for (const channel of guild.channels ?? []) {
				if (!ACTIVE_CHANNEL_STATUSES.has(channel.status)) continue;
				this.channels.set(channel.channel_id, {
					guildID: guild.guild_id,
					generation:
						channel.owned && typeof channel.ownership_generation === "number"
							? channel.ownership_generation
							: null,
				});
			}
		}
		this.emit("configSync", config);
	}

	private observe(packet: GatewayPacket): void {
		if (packet.op === "ownership_granted") {
			if (packet.sequence !== undefined && packet.sequence <= this.configSequence) return;
			const event = packet.data as OwnershipEvent;
			this.channels.set(event.channel_id, {
				guildID: event.guild_id,
				generation: event.ownership_generation,
			});
		} else if (packet.op === "ownership_revoked") {
			if (packet.sequence !== undefined && packet.sequence <= this.configSequence) return;
			const event = packet.data as OwnershipEvent;
			const channel = this.channels.get(event.channel_id);
			if (channel && channel.generation === event.ownership_generation) {
				channel.generation = null;
			}
		} else if (packet.op === "error") {
			const data = packet.data as { code?: string; message?: string };
			this.emit("error", new Error(`SiGlobal ${data?.code ?? "ERROR"}: ${data?.message ?? ""}`));
		}
	}

	private async pump(connection: GatewayConnection, onConfigSync: () => void): Promise<void> {
		let failure: Error | undefined;
		try {
			for await (const packet of connection) {
				if (packet.sequence !== undefined && this.resume?.session_id === connection.ready.session_id) {
					this.resume.sequence = Math.max(this.resume.sequence, packet.sequence);
				}
				if (packet.op === "config_sync") onConfigSync();
				this.observe(packet);
			}
		} catch (error) {
			failure = error instanceof Error ? error : new Error("Gateway closed");
		}
		if (this.connection === connection) {
			this.connection = undefined;
			this.channels.clear();
		}
		if (!this.closing) {
			const error = failure ?? new Error("Gateway closed");
			this.emit("close", error);
			this.startReconnect();
		}
	}

	private startReconnect(): void {
		if (this.closing || this.connection || this.options.reconnect?.enabled === false || this.reconnectPromise) {
			return;
		}
		const controller = new AbortController();
		this.reconnectController = controller;
		this.reconnectPromise = this.reconnectLoop(controller.signal).finally(() => {
			if (this.reconnectController === controller) this.reconnectController = undefined;
			this.reconnectPromise = undefined;
		});
	}

	private async reconnectLoop(signal: AbortSignal): Promise<void> {
		let attempt = 0;
		const minimum = this.options.reconnect?.minRetryDelayMs ?? 500;
		const maximum = this.options.reconnect?.maxRetryDelayMs ?? 30_000;
		while (!this.closing && !signal.aborted && !this.options.gateway?.signal?.aborted) {
			const backoff = Math.min(maximum, minimum * 2 ** Math.min(attempt, 30));
			const delay = Math.floor(backoff * (0.5 + Math.random() * 0.5));
			await this.waitForReconnect(delay, signal);
			if (this.closing || signal.aborted || this.options.gateway?.signal?.aborted) return;
			try {
				await this.login();
				return;
			} catch (error) {
				const normalized = error instanceof Error ? error : new Error("Gateway reconnect failed");
				this.emit("error", normalized);
				if (normalized instanceof GatewayError) {
					if (normalized.code === "INVALID_REQUEST") {
						if (this.resume) {
							this.resume = undefined;
							continue;
						}
						return;
					}
					if (normalized.code === "UNAUTHORIZED" || normalized.code === "FORBIDDEN") return;
				}
				attempt++;
			}
		}
	}

	private async waitForReconnect(delay: number, signal: AbortSignal): Promise<void> {
		if (signal.aborted) return;
		await new Promise<void>(resolve => {
			const finish = () => {
				clearTimeout(timer);
				signal.removeEventListener("abort", finish);
				resolve();
			};
			const timer = setTimeout(finish, delay);
			signal.addEventListener("abort", finish, { once: true });
		});
	}

	private emit<K extends keyof SiGlobalEvents>(event: K, ...args: SiGlobalEvents[K]): void {
		const set = this.listeners[event];
		if (set.size === 0) {
			if (event === "error") console.error(args[0]);
			return;
		}
		for (const listener of set) {
			try {
				listener(...args);
			} catch (listenerError) {
				if (event !== "error")
					console.error(
						listenerError instanceof Error ? listenerError : new Error("SiGlobal event listener failed"),
					);
			}
		}
	}
}
