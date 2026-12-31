import type {
	GatewayConfigSync,
	GatewayHello,
	GatewayMessageAck,
	GatewayPacket,
	GatewayReady,
	GatewayResume,
	MessageCreateData,
	GatewayWebhookRequest,
} from "./types.js";

const MAX_INBOUND_PACKETS = 128;
const MAX_PENDING_REQUESTS = 128;
const MAX_INFLIGHT_WEBHOOK_REQUESTS = 128;
const MAX_CONFIG_SYNC_LISTENERS = 128;
const MAX_WAITERS = 128;
const MAX_FRAME_BYTES = 1 << 20;
let processIDFallbackCounter = 0;

export interface GatewaySocketAdapter {
	open(): Promise<void>;
	send(text: string): void;
	close(): void;
	onMessage(listener: (data: unknown) => void): () => void;
	onClose(listener: (code: number, reason: string) => void): () => void;
	onError(listener: (error: Error) => void): () => void;
}

export type GatewaySocketFactory = (url: string) => GatewaySocketAdapter;

export interface GatewayConnectOptions {
	socketFactory?: GatewaySocketFactory;
	resume?: GatewayResume;
	shardCount?: number;
	shardIDs?: number[];
	/** @internal Stable process identity retained by managed reconnects. */
	processID?: string;
	protocolVersion?: number;
	autoHeartbeat?: boolean;
	openTimeoutMs?: number;
	signal?: AbortSignal;
	onStateChange?: (state: GatewayConnectionState) => void;
}

export type GatewayConnectionState = "connecting" | "identifying" | "ready";

export type ManagedGatewayState =
	"idle" | "connecting" | "identifying" | "ready" | "reconnecting" | "closing" | "closed";

export interface ManagedGatewayOptions {
	baseURL: string;
	credential: string;
	shardCount?: number;
	shardIDs?: number[];
	connection?: GatewayConnectOptions;
	configSyncTimeoutMs?: number;
	minRetryDelayMs?: number;
	maxRetryDelayMs?: number;
	random?: () => number;
	onStateChange?: (state: ManagedGatewayState) => void;
	onError?: (error: Error) => void;
}

export interface GatewayRequestOptions {
	id?: string;
	responseOp?: string;
	timeoutMs?: number;
}

export interface GatewayWebhookProvisionRequest {
	request_id: string;
	channel_id: string;
	guild_id: string;
	ownership_generation: number;
	count: number;
	broken_webhooks?: string[];
}

export interface ProvisionedWebhook {
	webhook_id: string;
	token: string;
}

export interface GatewayWebhookProvisioner {
	prepare(request: GatewayWebhookProvisionRequest): Promise<{
		createWebhook(index: number): Promise<ProvisionedWebhook>;
		deleteWebhook(webhookID: string): Promise<void>;
		webhookRegistered?(webhookID: string): void;
	}>;
	onError(error: Error, request?: GatewayWebhookProvisionRequest): void;
}

interface PendingRequest {
	responseOp?: string;
	resolve: (packet: GatewayPacket) => void;
	reject: (error: Error) => void;
	timer: ReturnType<typeof setTimeout>;
}

interface WebhookPoolWaiter {
	channelID: string;
	resolve: (count: number) => void;
	reject: (error: Error) => void;
	timer: ReturnType<typeof setTimeout>;
}

export class GatewayError extends Error {
	readonly code: string;

	constructor(code: string, message: string) {
		super(`SiGlobal gateway ${code}: ${message}`);
		this.name = "GatewayError";
		this.code = code;
	}
}

export class WebhookPoolTimeoutError extends Error {
	readonly channelID: string;

	constructor(channelID: string) {
		super(
			`Guild and channel are registered, but the webhook pool for channel ${channelID} ` +
				"is still pending. The owning gateway will continue provisioning; do not repeat setup.",
		);
		this.name = "WebhookPoolTimeoutError";
		this.channelID = channelID;
	}
}

function createProcessID(): string {
	if (globalThis.crypto?.getRandomValues) {
		const bytes = new Uint8Array(16);
		globalThis.crypto.getRandomValues(bytes);
		return `proc_${Array.from(bytes, byte => byte.toString(16).padStart(2, "0")).join("")}`;
	}

	// Node 18 may not expose Web Crypto globally; this identifier is not an authentication secret.
	processIDFallbackCounter += 1;
	const random = Math.random().toString(36).slice(2).padEnd(10, "0");
	return `proc_${Date.now().toString(36)}_${processIDFallbackCounter.toString(36)}_${random}`;
}

function nativeSocketFactory(url: string): GatewaySocketAdapter {
	if (typeof globalThis.WebSocket === "undefined") {
		throw new Error("No global WebSocket is available; provide a socketFactory adapter");
	}
	const socket = new globalThis.WebSocket(url);
	return {
		open: () =>
			new Promise<void>((resolve, reject) => {
				if (socket.readyState === WebSocket.OPEN) {
					resolve();
					return;
				}
				const onOpen = () => {
					cleanup();
					resolve();
				};
				const onError = () => {
					cleanup();
					reject(new Error("WebSocket connection failed"));
				};
				const onClose = () => {
					cleanup();
					reject(new Error("WebSocket closed before opening"));
				};
				const cleanup = () => {
					socket.removeEventListener("open", onOpen);
					socket.removeEventListener("error", onError);
					socket.removeEventListener("close", onClose);
				};
				socket.addEventListener("open", onOpen);
				socket.addEventListener("error", onError);
				socket.addEventListener("close", onClose);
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
			const handler = () => listener(new Error("WebSocket transport error"));
			socket.addEventListener("error", handler);
			return () => socket.removeEventListener("error", handler);
		},
	};
}

function isJSONRecord(value: unknown): value is Record<string, unknown> {
	return typeof value === "object" && value !== null && !Array.isArray(value);
}

export class GatewayConnection {
	hello!: GatewayHello;
	ready!: GatewayReady;

	private readonly socket: GatewaySocketAdapter;
	private readonly queue: GatewayPacket[] = [];
	private readonly waiters: Array<{
		resolve: (packet: GatewayPacket) => void;
		reject: (error: Error) => void;
	}> = [];
	private readonly unsubscribe: Array<() => void> = [];
	private disposed = false;
	private readonly pendingRequests = new Map<string, PendingRequest>();
	private readonly webhookPoolWaiters = new Set<WebhookPoolWaiter>();
	private readonly webhookRequestsInFlight = new Set<string>();
	private readonly completedRequestIDs = new Set<string>();
	private readonly configListeners = new Set<(config: GatewayConfigSync, sequence?: number) => void>();
	private failure: Error | undefined;
	private requestID = 0;
	private sequence = 0;
	private heartbeatTimer: ReturnType<typeof setInterval> | undefined;
	private latestConfigSync: GatewayConfigSync | undefined;
	private latestConfigSequence: number | undefined;
	private webhookProvisioner: GatewayWebhookProvisioner | undefined;

	private constructor(socket: GatewaySocketAdapter) {
		this.socket = socket;
		this.addUnsubscribe(socket.onMessage(data => this.receive(data)));
		this.addUnsubscribe(
			socket.onClose((code, reason) =>
				this.fail(new Error(`Gateway socket closed (${code}${reason ? `: ${reason}` : ""})`)),
			),
		);
		this.addUnsubscribe(socket.onError(error => this.fail(error)));
	}

	private addUnsubscribe(unsubscribe: () => void): void {
		if (this.failure) unsubscribe();
		else this.unsubscribe.push(unsubscribe);
	}

	static async connectWithCredential(
		baseURL: string,
		credential: string,
		options: GatewayConnectOptions = {},
	): Promise<GatewayConnection> {
		if (!credential) throw new TypeError("credential is required");
		return this.connectIdentity(baseURL, credential, options);
	}

	private static async connectIdentity(
		baseURL: string,
		credential: string,
		options: GatewayConnectOptions,
	): Promise<GatewayConnection> {
		const protocolVersion = options.protocolVersion ?? 1;
		const shardCount = options.shardCount ?? 1;
		const shardIDs = options.shardIDs ?? [0];
		if (!Number.isSafeInteger(shardCount) || shardCount < 1 || shardCount > 10_000) {
			throw new TypeError("shardCount must be an integer between 1 and 10000");
		}
		if (
			!Array.isArray(shardIDs) ||
			shardIDs.length < 1 ||
			shardIDs.length > shardCount ||
			shardIDs.some(id => !Number.isSafeInteger(id) || id < 0 || id >= shardCount) ||
			new Set(shardIDs).size !== shardIDs.length
		) {
			throw new TypeError("shardIDs must be unique integers within shardCount");
		}
		if (options.signal?.aborted) throw new Error("Gateway connect was cancelled");
		const processID = options.processID ?? options.resume?.process_id ?? createProcessID();
		if (options.resume?.process_id && options.resume.process_id !== processID) {
			throw new TypeError("resume process ID does not match the SDK process identity");
		}
		options.onStateChange?.("connecting");
		const socket = (options.socketFactory ?? nativeSocketFactory)(gatewayURL(baseURL));
		const connection = new GatewayConnection(socket);
		if (options.resume) {
			if (
				!options.resume.session_id ||
				(options.resume.process_id !== undefined && !options.resume.process_id) ||
				!Number.isSafeInteger(options.resume.sequence) ||
				options.resume.sequence < 0
			) {
				connection.close();
				throw new TypeError("resume requires a session ID and non-negative safe sequence");
			}
			connection.sequence = options.resume.sequence;
		}
		let openTimer: ReturnType<typeof setTimeout> | undefined;
		let rejectAbort: (() => void) | undefined;
		const abortPromise = options.signal
			? new Promise<never>((_, reject) => {
					rejectAbort = () => reject(new Error("Gateway connect was cancelled"));
				})
			: undefined;
		const onAbort = () => {
			connection.fail(new Error("Gateway connect was cancelled"));
			rejectAbort?.();
		};
		options.signal?.addEventListener("abort", onAbort, { once: true });
		try {
			const openTimeoutMs = options.openTimeoutMs ?? 15_000;
			if (!Number.isInteger(openTimeoutMs) || openTimeoutMs <= 0) {
				throw new TypeError("openTimeoutMs must be a positive integer");
			}
			await Promise.race([
				socket.open(),
				new Promise<never>((_, reject) => {
					openTimer = setTimeout(
						() => reject(new Error("Timed out opening the gateway socket")),
						openTimeoutMs,
					);
				}),
				...(abortPromise ? [abortPromise] : []),
			]);
			if (openTimer) clearTimeout(openTimer);
			const helloPacket = await connection.nextPacket();
			if (helloPacket.op !== "hello") {
				throw new Error(`Expected gateway hello, received ${helloPacket.op}`);
			}
			const hello = helloPacket.data as GatewayHello;
			if (
				!hello ||
				hello.protocol_version !== protocolVersion ||
				!Number.isInteger(hello.heartbeat_interval) ||
				hello.heartbeat_interval <= 0 ||
				hello.heartbeat_interval > 300_000
			) {
				throw new Error(`Unsupported gateway protocol version ${hello?.protocol_version}`);
			}
			connection.hello = hello;
			options.onStateChange?.("identifying");
			connection.sendOperation(
				"identify",
				{
					credential,
					process_id: processID,
					shard_count: shardCount,
					shard_ids: shardIDs,
					protocol_version: protocolVersion,
					...(options.resume ? { resume: options.resume } : {}),
				},
				"identify-1",
			);
			for (;;) {
				const packet = await connection.nextPacket();
				if (packet.op === "error") {
					const data = packet.data as { code?: string; message?: string };
					throw new GatewayError(data?.code ?? "INTERNAL_ERROR", data?.message ?? "identify failed");
				}
				if (packet.op === "ready") {
					const ready = packet.data as GatewayReady;
					if (
						!ready ||
						ready.protocol_version !== protocolVersion ||
						typeof ready.session_id !== "string" ||
						!ready.session_id ||
						typeof ready.gateway_id !== "string" ||
						!ready.gateway_id ||
						!Number.isInteger(ready.heartbeat_interval) ||
						ready.heartbeat_interval <= 0 ||
						ready.heartbeat_interval > 300_000
					) {
						throw new Error("Gateway sent an invalid ready packet");
					}
					if (
						ready.process_id !== processID ||
						ready.shard_count !== shardCount ||
						!Array.isArray(ready.shard_ids) ||
						ready.shard_ids.length !== shardIDs.length ||
						ready.shard_ids.some((id, index) => id !== shardIDs[index])
					) {
						throw new Error("Gateway sent an invalid process assignment");
					}
					connection.ready = ready;
					if (options.autoHeartbeat !== false) connection.startHeartbeat();
					options.onStateChange?.("ready");
					return connection;
				}
			}
		} catch (error) {
			if (openTimer) clearTimeout(openTimer);
			connection.close();
			throw error;
		} finally {
			options.signal?.removeEventListener("abort", onAbort);
		}
	}

	private receive(data: unknown): void {
		if (this.failure) return;
		if (typeof data === "string") {
			if (data.length > MAX_FRAME_BYTES || new TextEncoder().encode(data).byteLength > MAX_FRAME_BYTES) {
				this.fail(new Error("Gateway packet exceeded 1 MiB"));
				return;
			}
			this.receiveText(data);
			return;
		}
		if (data instanceof ArrayBuffer) {
			if (data.byteLength > MAX_FRAME_BYTES) {
				this.fail(new Error("Gateway packet exceeded 1 MiB"));
				return;
			}
			this.receiveText(new TextDecoder().decode(data));
			return;
		}
		if (ArrayBuffer.isView(data)) {
			if (data.byteLength > MAX_FRAME_BYTES) {
				this.fail(new Error("Gateway packet exceeded 1 MiB"));
				return;
			}
			this.receiveText(new TextDecoder().decode(data as Uint8Array));
			return;
		}
		if (typeof Blob !== "undefined" && data instanceof Blob) {
			if (data.size > MAX_FRAME_BYTES) {
				this.fail(new Error("Gateway packet exceeded 1 MiB"));
				return;
			}
			void data
				.text()
				.then(text => this.receiveText(text))
				.catch(error =>
					this.fail(error instanceof Error ? error : new Error("Could not decode WebSocket Blob")),
				);
			return;
		}
		this.fail(new Error("Gateway sent a non-text WebSocket frame"));
	}

	private receiveText(data: string): void {
		if (this.failure) return;
		let packet: GatewayPacket;
		try {
			packet = JSON.parse(data) as GatewayPacket;
		} catch (error) {
			this.fail(new Error("Gateway sent invalid JSON", { cause: error }));
			return;
		}
		if (!packet || typeof packet.op !== "string" || packet.op.length === 0 || !isJSONRecord(packet.data)) {
			this.fail(new Error("Gateway packet has an invalid operation or data payload"));
			return;
		}
		if (packet.id !== undefined && (typeof packet.id !== "string" || packet.id.length > 128)) {
			this.fail(new Error("Gateway packet has an invalid request ID"));
			return;
		}
		if (packet.sequence !== undefined) {
			if (!Number.isSafeInteger(packet.sequence) || packet.sequence < 0) {
				this.fail(new Error("Gateway packet has an invalid sequence"));
				return;
			}
			const resumed = packet.op === "ready" && packet.data.resumed === true;
			const validSequence = resumed
				? packet.sequence > this.sequence
				: packet.sequence === (packet.op === "ready" ? 1 : this.sequence + 1);
			// A resumed session does not replay missed dispatches. Its ready packet
			// may therefore jump forward; config_sync supplies the authoritative
			// state snapshot. Packets after ready must remain contiguous.
			if (!validSequence) {
				let expected: string | number = this.sequence + 1;
				if (packet.op === "ready") {
					expected = resumed ? `greater than ${this.sequence}` : 1;
				}
				this.fail(new Error(`Gateway packet sequence gap: expected ${expected}, received ${packet.sequence}`));
				return;
			}
			this.sequence = packet.sequence;
		}
		this.observeConfigSync(packet);
		if (this.failure) return;
		if (this.dispatchWebhookRequest(packet)) return;
		if (packet.id) {
			const pending = this.pendingRequests.get(packet.id);
			if (pending) {
				clearTimeout(pending.timer);
				this.pendingRequests.delete(packet.id);
				this.rememberCompletedRequestID(packet.id);
				if (packet.op === "error") {
					const data = packet.data as { code?: string; message?: string };
					pending.reject(new GatewayError(data?.code ?? "INTERNAL_ERROR", data?.message ?? "request failed"));
				} else if (pending.responseOp && packet.op !== pending.responseOp) {
					pending.reject(new Error(`Expected ${pending.responseOp}, received ${packet.op}`));
				} else {
					pending.resolve(packet);
				}
				return;
			}
		}
		if (packet.id && this.completedRequestIDs.has(packet.id)) return;
		if (packet.op === "heartbeat_ack") return;
		const waiter = this.waiters.shift();
		if (waiter) waiter.resolve(packet);
		else if (this.queue.length >= MAX_INBOUND_PACKETS) {
			this.fail(new Error("Gateway inbound packet queue exceeded 128 packets"));
		} else {
			this.queue.push(packet);
		}
	}

	private fail(error: Error): void {
		if (this.failure) return;
		this.failure = error;
		this.stopHeartbeat();
		try {
			this.socket.close();
		} catch (closeError) {
			this.failure = new AggregateError(
				[error, closeError instanceof Error ? closeError : new Error("Gateway socket close failed")],
				"Gateway failure and socket cleanup both failed",
			);
		}
		const failure = this.failure;
		for (const waiter of this.waiters.splice(0)) waiter.reject(failure);
		for (const pending of this.pendingRequests.values()) {
			clearTimeout(pending.timer);
			pending.reject(failure);
		}
		this.pendingRequests.clear();
		for (const waiter of this.webhookPoolWaiters) {
			clearTimeout(waiter.timer);
			waiter.reject(failure);
		}
		this.webhookPoolWaiters.clear();
		this.dispose();
	}

	private observeConfigSync(packet: GatewayPacket): boolean {
		if (packet.op !== "config_sync") return true;
		if (!packet.data) {
			this.fail(new Error("Gateway sent an empty config_sync"));
			return false;
		}
		const config = JSON.parse(JSON.stringify(packet.data)) as GatewayConfigSync;
		if (
			!config.settings ||
			!Number.isInteger(config.settings.webhook_pool_size) ||
			config.settings.webhook_pool_size < 0 ||
			!Array.isArray(config.guilds) ||
			config.guilds.some(guild => !guild || !Array.isArray(guild.channels))
		) {
			this.fail(new Error("Gateway sent an invalid config_sync"));
			return false;
		}
		this.latestConfigSync = config;
		this.latestConfigSequence = packet.sequence;
		for (const listener of this.configListeners) {
			try {
				listener(config, packet.sequence);
			} catch (listenerError) {
				console.error(
					"SiGlobal config sync listener failed:",
					listenerError instanceof Error ? listenerError.message : "unknown listener error",
				);
			}
		}
		for (const waiter of this.webhookPoolWaiters) {
			const channel = config.guilds
				.flatMap(guild => guild.channels)
				.find(entry => entry.channel_id === waiter.channelID);
			if (
				channel?.status === "ACTIVE" &&
				Number.isInteger(channel.active_webhooks) &&
				config.settings.webhook_pool_size > 0 &&
				channel.active_webhooks >= config.settings.webhook_pool_size
			) {
				clearTimeout(waiter.timer);
				this.webhookPoolWaiters.delete(waiter);
				waiter.resolve(channel.active_webhooks);
			}
		}
		return true;
	}

	private dispatchWebhookRequest(packet: GatewayPacket): boolean {
		if (!this.webhookProvisioner || (packet.op !== "webhook_create" && packet.op !== "webhook_repair")) {
			return false;
		}
		const data = packet.data as Partial<GatewayWebhookProvisionRequest> | undefined;
		if (
			!data ||
			typeof data.request_id !== "string" ||
			!data.request_id ||
			typeof data.guild_id !== "string" ||
			typeof data.channel_id !== "string" ||
			!Number.isInteger(data.ownership_generation) ||
			!Number.isInteger(data.count) ||
			data.count! < 1 ||
			data.count! > 15
		) {
			this.reportWebhookError(this.webhookProvisioner, new Error("SiGlobal sent an invalid webhook request"));
			return true;
		}
		if (this.webhookRequestsInFlight.has(data.request_id)) return true;
		const request = data as GatewayWebhookProvisionRequest;
		if (this.webhookRequestsInFlight.size >= MAX_INFLIGHT_WEBHOOK_REQUESTS) {
			this.reportWebhookError(this.webhookProvisioner, new Error("Webhook provisioning queue is full"), request);
			return true;
		}
		this.webhookRequestsInFlight.add(data.request_id);
		const provisioner = this.webhookProvisioner;
		void this.provisionWebhooks(provisioner, request)
			.catch((error: unknown) =>
				this.reportWebhookError(
					provisioner,
					error instanceof Error ? error : new Error("Webhook provisioning failed"),
					request,
				),
			)
			.finally(() => this.webhookRequestsInFlight.delete(request.request_id));
		return true;
	}

	private reportWebhookError(
		provisioner: GatewayWebhookProvisioner,
		error: Error,
		request?: GatewayWebhookProvisionRequest,
	): void {
		try {
			provisioner.onError(error, request);
		} catch (reportError) {
			this.fail(reportError instanceof Error ? reportError : new Error("Webhook error handler failed"));
		}
	}

	private async provisionWebhooks(
		provisioner: GatewayWebhookProvisioner,
		request: GatewayWebhookProvisionRequest,
	): Promise<void> {
		if (this.failure) throw this.failure;
		const adapter = await provisioner.prepare(request);
		for (let index = 1; index <= request.count; index++) {
			if (this.failure) throw this.failure;
			const webhook = await adapter.createWebhook(index);
			if (!webhook?.webhook_id || !webhook.token) {
				if (webhook?.webhook_id) await adapter.deleteWebhook(webhook.webhook_id);
				throw new Error("Discord returned a webhook without an ID or token");
			}
			if (this.failure) {
				try {
					await adapter.deleteWebhook(webhook.webhook_id);
				} catch (cleanupError) {
					throw new AggregateError(
						[
							this.failure,
							cleanupError instanceof Error ? cleanupError : new Error("Webhook cleanup failed"),
						],
						`Could not clean unregistered webhook ${webhook.webhook_id} after disconnect`,
					);
				}
				throw this.failure;
			}
			try {
				await this.registerWebhook({
					channel_id: request.channel_id,
					ownership_generation: request.ownership_generation,
					webhook_id: webhook.webhook_id,
					token: webhook.token,
				});
				adapter.webhookRegistered?.(webhook.webhook_id);
			} catch (error) {
				if (error instanceof GatewayError) {
					try {
						await adapter.deleteWebhook(webhook.webhook_id);
					} catch (cleanupError) {
						throw new AggregateError(
							[error, cleanupError],
							`SiGlobal rejected webhook ${webhook.webhook_id} and Discord cleanup failed`,
						);
					}
				}
				throw error;
			}
		}
	}

	private nextPacket(): Promise<GatewayPacket> {
		if (this.failure) return Promise.reject(this.failure);
		const packet = this.queue.shift();
		if (packet) return Promise.resolve(packet);
		if (this.waiters.length >= MAX_WAITERS) {
			return Promise.reject(new Error("Gateway packet waiter queue is full"));
		}

		return new Promise((resolve, reject) => this.waiters.push({ resolve, reject }));
	}

	private rememberCompletedRequestID(id: string): void {
		this.completedRequestIDs.add(id);
		if (this.completedRequestIDs.size > 1024) {
			const oldest = this.completedRequestIDs.values().next().value;
			if (typeof oldest === "string") this.completedRequestIDs.delete(oldest);
		}
	}

	/** Reads the next server event or response packet. */
	read(): Promise<GatewayPacket> {
		return this.nextPacket();
	}

	/** Sends a protocol operation; payloads are ordinary JSON and wrapper-neutral. */
	sendOperation(op: string, data: unknown = {}, id?: string): void {
		if (this.failure) throw this.failure;
		if (!op.trim()) throw new TypeError("operation is required");
		const requestID = id ?? `client-${++this.requestID}`;
		if (!/^[A-Za-z0-9._:-]{1,128}$/.test(requestID)) {
			throw new TypeError(
				"request ID must be 1-128 characters: letters, digits, dot, underscore, colon or hyphen",
			);
		}
		this.socket.send(JSON.stringify({ op, id: requestID, data }));
	}

	/** Sends an operation and resolves with its correlated server reply. */
	request<T = unknown>(
		op: string,
		data: unknown = {},
		options: GatewayRequestOptions = {},
	): Promise<GatewayPacket<T>> {
		if (this.failure) return Promise.reject(this.failure);
		const id = options.id ?? `client-${++this.requestID}`;
		const timeoutMs = options.timeoutMs ?? 15_000;
		if (!Number.isInteger(timeoutMs) || timeoutMs <= 0) {
			return Promise.reject(new TypeError("timeoutMs must be a positive integer"));
		}
		if (this.pendingRequests.has(id)) {
			return Promise.reject(new Error(`A gateway request with ID ${id} is already pending`));
		}
		if (this.completedRequestIDs.has(id)) {
			return Promise.reject(new Error(`A gateway request with ID ${id} was already completed or timed out`));
		}
		if (this.pendingRequests.size >= MAX_PENDING_REQUESTS) {
			return Promise.reject(new Error("Gateway pending request queue is full"));
		}
		return new Promise((resolve, reject) => {
			const timer = setTimeout(() => {
				this.pendingRequests.delete(id);
				this.rememberCompletedRequestID(id);
				reject(new Error(`Timed out waiting for the ${op} response`));
			}, timeoutMs);
			this.pendingRequests.set(id, {
				...(options.responseOp ? { responseOp: options.responseOp } : {}),
				resolve: packet => resolve(packet as GatewayPacket<T>),
				reject,
				timer,
			});
			try {
				this.sendOperation(op, data, id);
			} catch (error) {
				clearTimeout(timer);
				this.pendingRequests.delete(id);
				this.rememberCompletedRequestID(id);
				reject(error instanceof Error ? error : new Error("Could not send gateway request"));
			}
		});
	}

	sendMessageCreate(data: MessageCreateData, id?: string): void {
		this.sendOperation("message_create", data, id);
	}

	async createMessage(data: MessageCreateData, options: GatewayRequestOptions = {}): Promise<GatewayMessageAck> {
		const packet = await this.request<GatewayMessageAck>("message_create", data, {
			...options,
			responseOp: "message_ack",
		});
		if (!packet.data) throw new Error("SiGlobal returned an empty message acknowledgement");
		return packet.data;
	}

	/** Registers a webhook and returns the server's updated config snapshot. */
	async registerWebhook(
		data: GatewayWebhookRequest,
		options: GatewayRequestOptions = {},
	): Promise<GatewayConfigSync> {
		const packet = await this.request<GatewayConfigSync>("webhook_register", data, {
			...options,
			responseOp: "config_sync",
		});
		if (!packet.data) throw new Error("SiGlobal returned an empty webhook registration confirmation");
		return packet.data;
	}

	/** Installs a wrapper adapter; the SDK then creates and registers requested webhooks. */
	handleWebhookRequests(provisioner: GatewayWebhookProvisioner): () => void {
		if (this.webhookProvisioner) {
			throw new Error("A webhook provisioner is already installed on this gateway");
		}
		this.webhookProvisioner = provisioner;
		for (let index = 0; index < this.queue.length;) {
			const packet = this.queue[index];
			if (packet?.op === "webhook_create" || packet?.op === "webhook_repair") {
				this.queue.splice(index, 1);
				this.dispatchWebhookRequest(packet);
			} else {
				index++;
			}
		}
		return () => {
			if (this.webhookProvisioner === provisioner) this.webhookProvisioner = undefined;
		};
	}

	/** Calls listener for every valid config_sync, including correlated replies. */
	onConfigSync(listener: (config: GatewayConfigSync, sequence?: number) => void): () => void {
		if (!this.configListeners.has(listener) && this.configListeners.size >= MAX_CONFIG_SYNC_LISTENERS) {
			throw new RangeError("Gateway config_sync listener limit exceeded");
		}
		this.configListeners.add(listener);
		if (this.latestConfigSync) {
			try {
				listener(
					JSON.parse(JSON.stringify(this.latestConfigSync)) as GatewayConfigSync,
					this.latestConfigSequence,
				);
			} catch (listenerError) {
				console.error(
					"SiGlobal config sync listener failed:",
					listenerError instanceof Error ? listenerError.message : "unknown listener error",
				);
			}
		}
		return () => this.configListeners.delete(listener);
	}

	/** Resolves once config_sync confirms the complete active webhook pool. */
	waitForWebhookPool(channelID: string, timeoutMs = 60_000): Promise<number> {
		if (!channelID.trim()) return Promise.reject(new TypeError("channelID is required"));
		if (!Number.isInteger(timeoutMs) || timeoutMs <= 0) {
			return Promise.reject(new TypeError("timeoutMs must be a positive integer"));
		}
		if (this.failure) return Promise.reject(this.failure);
		const existing = this.latestConfigSync;
		if (existing) {
			const channel = existing.guilds
				.flatMap(guild => guild.channels)
				.find(entry => entry.channel_id === channelID);
			if (
				channel?.status === "ACTIVE" &&
				Number.isInteger(channel.active_webhooks) &&
				existing.settings.webhook_pool_size > 0 &&
				channel.active_webhooks >= existing.settings.webhook_pool_size
			) {
				return Promise.resolve(channel.active_webhooks);
			}
		}
		return new Promise((resolve, reject) => {
			const waiter: WebhookPoolWaiter = {
				channelID,
				resolve,
				reject,
				timer: setTimeout(() => {
					this.webhookPoolWaiters.delete(waiter);
					reject(new WebhookPoolTimeoutError(channelID));
				}, timeoutMs),
			};
			this.webhookPoolWaiters.add(waiter);
		});
	}

	heartbeat(): void {
		this.sendOperation("heartbeat");
	}

	/** Starts automatic heartbeats; enabled by default by connect(). */
	startHeartbeat(): void {
		if (this.heartbeatTimer) return;
		if (!this.ready || this.ready.heartbeat_interval <= 0) {
			throw new Error("Cannot start heartbeats before gateway ready");
		}
		if (this.ready.heartbeat_interval < 100 || this.ready.heartbeat_interval > 300_000) {
			throw new Error(`Gateway heartbeat interval ${this.ready.heartbeat_interval}ms is outside 100-300000ms`);
		}
		this.heartbeatTimer = setInterval(() => {
			try {
				this.heartbeat();
			} catch (error) {
				this.fail(error instanceof Error ? error : new Error("Gateway heartbeat failed"));
			}
		}, this.ready.heartbeat_interval);
	}

	stopHeartbeat(): void {
		if (!this.heartbeatTimer) return;
		clearInterval(this.heartbeatTimer);
		this.heartbeatTimer = undefined;
	}

	async *[Symbol.asyncIterator](): AsyncGenerator<GatewayPacket> {
		while (!this.failure) yield await this.read();
	}

	close(): void {
		if (this.failure) {
			this.dispose();
			return;
		}
		this.fail(new Error("Gateway connection closed by client"));
	}

	get lastSequence(): number {
		return this.sequence;
	}

	private dispose(): void {
		if (this.disposed) return;
		this.disposed = true;
		for (const unsubscribe of this.unsubscribe) unsubscribe();
		this.configListeners.clear();
	}
}

/**
 * Optional reconnect manager. A single GatewayConnection remains one socket;
 * this wrapper owns reconnection, bounded exponential backoff and cancellation.
 */
export class ManagedGatewayConnection {
	private stateValue: ManagedGatewayState = "idle";
	private connection: GatewayConnection | undefined;
	private readonly stopController = new AbortController();
	private loopPromise: Promise<void> | undefined;
	private started = false;
	private lastSessionID: string | undefined;
	private lastProcessID: string | undefined;
	private lastSequence = 0;
	private readonly processID = createProcessID();
	private readyResolve: (() => void) | undefined;
	private readyReject: ((error: Error) => void) | undefined;
	private readySettled = false;

	constructor(private readonly options: ManagedGatewayOptions) {}

	get state(): ManagedGatewayState {
		return this.stateValue;
	}

	get current(): GatewayConnection | undefined {
		return this.connection;
	}

	/** Starts connecting and resolves after the first complete config_sync. */
	start(onPacket: (packet: GatewayPacket) => void | Promise<void>): Promise<void> {
		if (this.started) return Promise.reject(new Error("Managed gateway has already been started"));
		if (!this.options.baseURL || !this.options.credential) {
			return Promise.reject(new TypeError("baseURL and credential are required"));
		}
		const configSyncTimeout = this.options.configSyncTimeoutMs ?? 15_000;
		const minimumDelay = this.options.minRetryDelayMs ?? 500;
		const maximumDelay = this.options.maxRetryDelayMs ?? 30_000;
		if (!Number.isSafeInteger(configSyncTimeout) || configSyncTimeout <= 0) {
			return Promise.reject(new TypeError("configSyncTimeoutMs must be a positive integer"));
		}
		if (
			!Number.isSafeInteger(minimumDelay) ||
			minimumDelay < 1 ||
			!Number.isSafeInteger(maximumDelay) ||
			maximumDelay < minimumDelay
		) {
			return Promise.reject(
				new TypeError("Retry delays must be positive integers and maxRetryDelayMs >= minRetryDelayMs"),
			);
		}
		this.started = true;
		const ready = new Promise<void>((resolve, reject) => {
			this.readyResolve = resolve;
			this.readyReject = reject;
		});
		this.loopPromise = this.run(onPacket).catch(error => {
			const normalized = error instanceof Error ? error : new Error("Managed gateway loop failed");
			this.rejectInitial(normalized);
			this.report(normalized);
			this.setState("closed");
		});
		return ready;
	}

	async close(): Promise<void> {
		if (!this.started || this.stateValue === "closed") return;
		this.setState("closing");
		this.stopController.abort();
		this.connection?.close();
		await this.loopPromise;
	}

	private async run(onPacket: (packet: GatewayPacket) => void | Promise<void>): Promise<void> {
		let attempt = 0;
		try {
			while (!this.stopController.signal.aborted) {
				this.setState(attempt === 0 ? "connecting" : "reconnecting");
				try {
					const resume =
						this.lastSessionID === undefined || this.lastProcessID === undefined
							? undefined
							: {
									session_id: this.lastSessionID,
									process_id: this.lastProcessID,
									sequence: this.lastSequence,
								};
					const connectionOptions: GatewayConnectOptions = {
						...this.options.connection,
						...(this.options.shardCount === undefined ? {} : { shardCount: this.options.shardCount }),
						...(this.options.shardIDs === undefined ? {} : { shardIDs: this.options.shardIDs }),
						processID: this.processID,
						signal: this.stopController.signal,
						onStateChange: state => {
							this.setState(state === "ready" ? "identifying" : state);
							try {
								this.options.connection?.onStateChange?.(state);
							} catch (error) {
								this.report(
									error instanceof Error ? error : new Error("Gateway state listener failed"),
								);
							}
						},
						...(resume ? { resume } : {}),
					};
					const connection = await GatewayConnection.connectWithCredential(
						this.options.baseURL,
						this.options.credential,
						connectionOptions,
					);
					this.connection = connection;
					const configSyncTimeout = this.options.configSyncTimeoutMs ?? 15_000;
					let configSyncTimer: ReturnType<typeof setTimeout> | undefined = setTimeout(
						() => connection.close(),
						configSyncTimeout,
					);
					if (!connection.ready.resumed) {
						this.lastSessionID = connection.ready.session_id;
						this.lastProcessID = connection.ready.process_id;
						this.lastSequence = connection.lastSequence;
					}
					try {
						for await (const packet of connection) {
							if (packet.sequence !== undefined) {
								this.lastSequence = Math.max(this.lastSequence, packet.sequence);
							}
							if (packet.op === "config_sync") {
								if (configSyncTimer) clearTimeout(configSyncTimer);
								configSyncTimer = undefined;
								this.lastSessionID = connection.ready.session_id;
								this.lastProcessID = connection.ready.process_id;
								this.setState("ready");
								if (!this.readySettled) {
									this.readySettled = true;
									this.readyResolve?.();
								}
							}
							try {
								await onPacket(packet);
							} catch (error) {
								this.report(
									error instanceof Error ? error : new Error("Gateway packet handler failed"),
								);
							}
						}
					} finally {
						if (configSyncTimer) clearTimeout(configSyncTimer);
					}
					this.connection = undefined;
					if (this.stopController.signal.aborted) break;
					attempt++;
				} catch (error) {
					this.connection = undefined;
					if (this.stopController.signal.aborted) break;
					const normalized = error instanceof Error ? error : new Error("Gateway connection failed");
					if (this.isPermanent(normalized)) {
						this.rejectInitial(normalized);
						this.report(normalized);
						break;
					}
					this.report(normalized);
					attempt++;
				}
				if (this.stopController.signal.aborted) break;
				this.setState("reconnecting");
				const base = this.options.minRetryDelayMs ?? 500;
				const maximum = this.options.maxRetryDelayMs ?? 30_000;
				const delay = Math.min(maximum, base * 2 ** Math.min(attempt - 1, 30));
				const random = Math.min(1, Math.max(0, (this.options.random ?? Math.random)()));
				await this.sleep(Math.floor(delay * (0.5 + random * 0.5)));
			}
		} finally {
			this.connection?.close();
			this.connection = undefined;
			this.setState("closed");
			this.rejectInitial(new Error("Managed gateway closed before initial config_sync"));
		}
	}

	private async sleep(ms: number): Promise<void> {
		const signal = this.stopController.signal;
		if (signal.aborted) return;
		await new Promise<void>(resolve => {
			const finish = () => {
				clearTimeout(timer);
				signal.removeEventListener("abort", finish);
				resolve();
			};
			const timer = setTimeout(finish, ms);
			signal.addEventListener("abort", finish, { once: true });
		});
	}

	private isPermanent(error: Error): boolean {
		if (error instanceof GatewayError) {
			return error.code === "UNAUTHORIZED" || error.code === "FORBIDDEN" || error.code === "INVALID_REQUEST";
		}
		return /unsupported gateway protocol|unsupported protocol version/i.test(error.message);
	}

	private rejectInitial(error: Error): void {
		if (this.readySettled) return;
		this.readySettled = true;
		this.readyReject?.(error);
	}

	private report(error: Error): void {
		try {
			this.options.onError?.(error);
		} catch (reportError) {
			console.error("Managed gateway error handler failed:", reportError);
		}
	}

	private setState(state: ManagedGatewayState): void {
		if (this.stateValue === state) return;
		this.stateValue = state;
		try {
			this.options.onStateChange?.(state);
		} catch (error) {
			this.report(error instanceof Error ? error : new Error("Gateway state listener failed"));
		}
	}
}

/** Builds the WebSocket endpoint for use by a custom socket adapter. */
export function gatewayURL(baseURL: string): string {
	const endpoint = new URL(baseURL);
	if (endpoint.protocol !== "http:" && endpoint.protocol !== "https:") {
		throw new TypeError("baseURL must use http or https");
	}
	if (endpoint.search || endpoint.hash || endpoint.username || endpoint.password) {
		throw new TypeError("baseURL must not contain credentials, a query, or a fragment");
	}
	endpoint.pathname = `${endpoint.pathname.replace(/\/+$/, "")}/v1/gateway`;
	endpoint.protocol = endpoint.protocol === "https:" ? "wss:" : "ws:";
	return endpoint.toString();
}
