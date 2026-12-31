import { GatewayConnection } from "./gateway.js";
import type { GatewayConnectOptions, GatewayConnection as GatewayConnectionType } from "./gateway.js";
import type {
	ActionResult,
	AddGatewayRequest,
	Association,
	APIKey,
	Ban,
	BanUserRequest,
	Channel,
	CreateAPIKeyRequest,
	CreateChannelRequest,
	CreateExclusionRequest,
	CreatedAPIKey,
	CreatedGateway,
	CreateGatewayRequest,
	CreateGuildRequest,
	Exclusion,
	Gateway,
	Guild,
	MessageFilters,
	Page,
	PageOptions,
	RegisterWebhookRequest,
	ReconcileRequest,
	RestrictUserRequest,
	Restriction,
	StoredMessage,
	UnknownDelivery,
	UpdateAPIKeyRequest,
	UpdateChannelRequest,
	UpdateGuildRequest,
	User,
	Webhook,
} from "./types.js";

const MAX_RESPONSE_BYTES = 16 * 1024 * 1024;

export interface ClientOptions {
	baseURL: string;
	token?: string;
	fetcher?: typeof fetch;
}

export interface RegisterGuildChannelOptions {
	guildID: string;
	guildName: string;
	channelID: string;
	channelName: string;
	gatewayIDs: string[];
}

export interface SetupGuildChannelOptions extends RegisterGuildChannelOptions {
	gateway: GatewayConnectionType;
	webhookTimeoutMs?: number;
}

export interface SetupGuildChannelResult {
	channel: Channel;
	activeWebhooks: number;
}

export interface APIErrorBody {
	code: string;
	message: string;
}

export class APIError extends Error {
	readonly statusCode: number;
	readonly code: string;
	readonly requestID: string;

	constructor(statusCode: number, body: APIErrorBody, requestID = "") {
		super(`SiGlobal API ${body.code} (HTTP ${statusCode}): ${body.message}`);
		this.name = "APIError";
		this.statusCode = statusCode;
		this.code = body.code;
		this.requestID = requestID;
	}
}

interface SuccessEnvelope<T> {
	success: true;
	data: T;
	request_id: string;
}

interface ErrorEnvelope {
	success: false;
	error: APIErrorBody;
	request_id: string;
}

async function readLimited(response: Response): Promise<string> {
	if (!response.body) return "";
	const reader = response.body.getReader();
	const chunks: Uint8Array[] = [];
	let total = 0;
	for (;;) {
		const { done, value } = await reader.read();
		if (done) break;
		total += value.byteLength;
		if (total > MAX_RESPONSE_BYTES) {
			await reader.cancel();
			throw new Error("SiGlobal response exceeds the 16 MiB limit");
		}
		chunks.push(value);
	}
	const combined = new Uint8Array(total);
	let offset = 0;
	for (const chunk of chunks) {
		combined.set(chunk, offset);
		offset += chunk.byteLength;
	}
	return new TextDecoder().decode(combined);
}

function encodeQuery(options: PageOptions = {}, filters: Record<string, string | undefined> = {}): string {
	const query = new URLSearchParams();
	if (options.limit !== undefined) query.set("limit", String(options.limit));
	if (options.cursor !== undefined) query.set("cursor", options.cursor);
	if (options.order !== undefined) query.set("order", options.order);
	if (options.status !== undefined) query.set("status", options.status);
	for (const [key, value] of Object.entries(filters)) {
		if (value !== undefined && value !== "") query.set(key, value);
	}
	const encoded = query.toString();
	return encoded ? `?${encoded}` : "";
}

export class SiGlobalClient {
	private readonly baseURL: URL;
	private readonly token: string;
	private readonly fetcher: typeof fetch;

	constructor(options: ClientOptions) {
		const baseURL = new URL(options.baseURL);
		if (baseURL.protocol !== "http:" && baseURL.protocol !== "https:") {
			throw new TypeError("baseURL must use http or https");
		}
		if (baseURL.search || baseURL.hash || baseURL.username || baseURL.password) {
			throw new TypeError("baseURL must not contain credentials, a query, or a fragment");
		}
		baseURL.pathname = `${baseURL.pathname.replace(/\/+$/, "")}/`;
		this.baseURL = baseURL;
		this.token = (options.token ?? "").trim();
		this.fetcher = options.fetcher ?? globalThis.fetch;
	}

	private makeURL(path: string): URL {
		if (!path.startsWith("/") || path.startsWith("//") || path.includes("\\")) {
			throw new TypeError("API path must be an absolute path on the configured server");
		}
		const url = new URL(path.slice(1), this.baseURL);
		if (url.origin !== this.baseURL.origin || !url.pathname.startsWith(this.baseURL.pathname) || url.hash) {
			throw new TypeError("API path must stay within the configured server base URL");
		}
		return url;
	}

	/** Sends an authenticated request and unwraps the standard API envelope. */
	async request<T>(path: string, init: RequestInit = {}): Promise<T> {
		const headers = new Headers(init.headers);
		headers.set("Accept", "application/json");
		if (this.token) headers.set("Authorization", `Bearer ${this.token}`);
		if (init.body !== undefined && !headers.has("Content-Type")) {
			headers.set("Content-Type", "application/json");
		}
		const response = await this.fetcher(this.makeURL(path), {
			...init,
			headers,
		});
		const text = await readLimited(response);
		let envelope: SuccessEnvelope<T> | ErrorEnvelope;
		try {
			envelope = JSON.parse(text) as SuccessEnvelope<T> | ErrorEnvelope;
		} catch (error) {
			throw new Error(`Could not decode SiGlobal response (HTTP ${response.status})`, {
				cause: error,
			});
		}
		if (!response.ok || !envelope.success) {
			const body = "error" in envelope ? envelope.error : { code: "INTERNAL_ERROR", message: "request failed" };
			throw new APIError(response.status, body, envelope.request_id);
		}
		return envelope.data;
	}

	private json<T>(path: string, method: string, body?: unknown): Promise<T> {
		return this.request<T>(path, {
			method,
			...(body === undefined ? {} : { body: JSON.stringify(body) }),
		});
	}

	private async list<T>(
		path: string,
		options: PageOptions = {},
		filters: Record<string, string | undefined> = {},
	): Promise<Page<T>> {
		return this.request<Page<T>>(path + encodeQuery(options, filters));
	}

	async getMetrics(): Promise<string> {
		const response = await this.fetcher(this.makeURL("/metrics"), {
			headers: {
				...(this.token ? { Authorization: `Bearer ${this.token}` } : {}),
				Accept: "text/plain",
			},
		});
		const text = await readLimited(response);
		if (!response.ok) {
			let envelope: ErrorEnvelope | undefined;
			try {
				envelope = JSON.parse(text) as ErrorEnvelope;
			} catch {
				// Non-JSON errors have no API error envelope.
			}
			if (envelope?.error) {
				throw new APIError(response.status, envelope.error, envelope.request_id);
			}
			throw new Error(`Metrics request failed (HTTP ${response.status})`);
		}
		return text;
	}

	health(probe: "health" | "ready" | "live" = "ready"): Promise<{ status: string }> {
		const path = probe === "health" ? "/health" : `/health/${probe}`;
		return this.request(path);
	}

	listAPIKeys(options?: PageOptions): Promise<Page<APIKey>> {
		return this.list("/v1/apikeys", options);
	}
	createAPIKey(body: CreateAPIKeyRequest): Promise<CreatedAPIKey> {
		return this.json("/v1/apikeys", "POST", body);
	}
	getAPIKey(id: number): Promise<APIKey> {
		return this.request(`/v1/apikeys/${id}`);
	}
	updateAPIKey(id: number, body: UpdateAPIKeyRequest): Promise<APIKey> {
		return this.json(`/v1/apikeys/${id}`, "PATCH", body);
	}
	revokeAPIKey(id: number): Promise<APIKey> {
		return this.json(`/v1/apikeys/${id}`, "DELETE");
	}

	listGateways(options?: PageOptions): Promise<Page<Gateway>> {
		return this.list("/v1/gateways", options);
	}
	createGateway(body: CreateGatewayRequest): Promise<CreatedGateway> {
		return this.json("/v1/gateways", "POST", body);
	}
	getGateway(id: string): Promise<Gateway> {
		return this.request(`/v1/gateways/${encodeURIComponent(id)}`);
	}
	updateGateway(id: string, body: CreateGatewayRequest): Promise<Gateway> {
		return this.json(`/v1/gateways/${encodeURIComponent(id)}`, "PATCH", body);
	}
	revokeGateway(id: string): Promise<Gateway> {
		return this.json(`/v1/gateways/${encodeURIComponent(id)}`, "DELETE");
	}

	listGuilds(options?: PageOptions): Promise<Page<Guild>> {
		return this.list("/v1/guilds", options);
	}
	createGuild(body: CreateGuildRequest): Promise<Guild> {
		return this.json("/v1/guilds", "POST", body);
	}
	getGuild(id: string): Promise<Guild> {
		return this.request(`/v1/guilds/${encodeURIComponent(id)}`);
	}
	updateGuild(id: string, body: UpdateGuildRequest): Promise<Guild> {
		return this.json(`/v1/guilds/${encodeURIComponent(id)}`, "PATCH", body);
	}
	deleteGuild(id: string): Promise<ActionResult> {
		return this.json(`/v1/guilds/${encodeURIComponent(id)}`, "DELETE");
	}
	async listGuildGateways(guildID: string): Promise<Association[]> {
		const result = await this.request<{ items: Association[] }>(
			`/v1/guilds/${encodeURIComponent(guildID)}/gateways`,
		);
		return result.items;
	}
	addGuildGateway(guildID: string, body: AddGatewayRequest): Promise<Association> {
		return this.json(`/v1/guilds/${encodeURIComponent(guildID)}/gateways`, "POST", body);
	}

	/** Atomically registers a new guild, its first channel and its gateways. */
	async registerGuildChannel(options: RegisterGuildChannelOptions): Promise<Channel> {
		const guildID = options.guildID.trim();
		const guildName = options.guildName.trim();
		const channelID = options.channelID.trim();
		const channelName = options.channelName.trim();
		const gatewayIDs = [...new Set(options.gatewayIDs.map(id => id.trim()))];
		if (
			!guildID ||
			!guildName ||
			!channelID ||
			!channelName ||
			gatewayIDs.length === 0 ||
			gatewayIDs.length > 16 ||
			gatewayIDs.some(id => !id)
		) {
			throw new TypeError("guild/channel IDs and names, and 1-16 gateway IDs are required");
		}

		return this.json(`/v1/guilds/${encodeURIComponent(guildID)}/channels/${encodeURIComponent(channelID)}`, "PUT", {
			guild_name: guildName,
			channel_name: channelName,
			gateway_ids: gatewayIDs,
		});
	}

	/** Registers a new channel and waits for its owner to provision the webhook pool. */
	async setupGuildChannel(options: SetupGuildChannelOptions): Promise<SetupGuildChannelResult> {
		const connectedGatewayID = options.gateway.ready?.gateway_id;
		if (!connectedGatewayID || !options.gatewayIDs.some(gatewayID => gatewayID.trim() === connectedGatewayID)) {
			throw new TypeError("gateway must be connected and included in gatewayIDs");
		}
		const channel = await this.registerGuildChannel(options);
		const activeWebhooks = await options.gateway.waitForWebhookPool(channel.channel_id, options.webhookTimeoutMs);
		return { channel, activeWebhooks };
	}

	/** Connects a process directly using its permanent gateway credential. */
	connectGatewayCredential(credential: string, options?: GatewayConnectOptions): Promise<GatewayConnectionType> {
		return GatewayConnection.connectWithCredential(this.baseURL.toString(), credential, options);
	}

	removeGuildGateway(guildID: string, gatewayID: string, channelID?: string): Promise<ActionResult> {
		const suffix = channelID === undefined ? "" : `?${new URLSearchParams({ channel_id: channelID })}`;
		return this.json(
			`/v1/guilds/${encodeURIComponent(guildID)}/gateways/${encodeURIComponent(gatewayID)}${suffix}`,
			"DELETE",
		);
	}

	listChannels(options?: PageOptions, guildID?: string): Promise<Page<Channel>> {
		return this.list("/v1/channels", options, { guild_id: guildID });
	}
	createChannel(body: CreateChannelRequest): Promise<Channel> {
		return this.json("/v1/channels", "POST", body);
	}
	getChannel(id: string): Promise<Channel> {
		return this.request(`/v1/channels/${encodeURIComponent(id)}`);
	}
	updateChannel(id: string, body: UpdateChannelRequest): Promise<Channel> {
		return this.json(`/v1/channels/${encodeURIComponent(id)}`, "PATCH", body);
	}
	deleteChannel(id: string): Promise<ActionResult> {
		return this.json(`/v1/channels/${encodeURIComponent(id)}`, "DELETE");
	}

	listWebhooks(
		options?: PageOptions,
		filters: { guild_id?: string; channel_id?: string } = {},
	): Promise<Page<Webhook>> {
		return this.list("/v1/webhooks", options, filters);
	}
	registerWebhook(body: RegisterWebhookRequest): Promise<Webhook> {
		return this.json("/v1/webhooks/register", "POST", body);
	}
	getWebhook(id: string): Promise<Webhook> {
		return this.request(`/v1/webhooks/${encodeURIComponent(id)}`);
	}
	deleteWebhook(id: string): Promise<ActionResult> {
		return this.json(`/v1/webhooks/${encodeURIComponent(id)}`, "DELETE");
	}
	repairWebhook(id: string): Promise<Webhook> {
		return this.json(`/v1/webhooks/${encodeURIComponent(id)}/repair`, "POST");
	}

	listMessages(options?: PageOptions, filters: MessageFilters = {}): Promise<Page<StoredMessage>> {
		return this.list("/v1/messages", options, {
			guild_id: filters.guild_id,
			channel_id: filters.channel_id,
			author_id: filters.author_id,
		});
	}
	getMessage(id: string): Promise<StoredMessage> {
		return this.request(`/v1/messages/${encodeURIComponent(id)}`);
	}
	editMessage(id: string, content: string, reason = ""): Promise<ActionResult> {
		return this.json(`/v1/messages/${encodeURIComponent(id)}`, "PATCH", {
			content,
			reason,
		});
	}
	deleteMessage(id: string, reason?: string): Promise<ActionResult> {
		const suffix = reason === undefined ? "" : `?${new URLSearchParams({ reason })}`;
		return this.json(`/v1/messages/${encodeURIComponent(id)}${suffix}`, "DELETE");
	}

	getUser(id: string): Promise<User> {
		return this.request(`/v1/users/${encodeURIComponent(id)}`);
	}
	listUserBans(id: string, options?: PageOptions): Promise<Page<Ban>> {
		return this.list(`/v1/users/${encodeURIComponent(id)}/bans`, options);
	}
	banUser(id: string, body: BanUserRequest): Promise<Ban> {
		return this.json(`/v1/users/${encodeURIComponent(id)}/ban`, "POST", body);
	}
	unbanUser(id: string): Promise<ActionResult> {
		return this.json(`/v1/users/${encodeURIComponent(id)}/ban`, "DELETE");
	}
	restrictGuildUser(guildID: string, userID: string, body: RestrictUserRequest): Promise<Restriction> {
		return this.json(
			`/v1/guilds/${encodeURIComponent(guildID)}/users/${encodeURIComponent(userID)}/restriction`,
			"POST",
			body,
		);
	}
	unrestrictGuildUser(guildID: string, userID: string): Promise<ActionResult> {
		return this.json(
			`/v1/guilds/${encodeURIComponent(guildID)}/users/${encodeURIComponent(userID)}/restriction`,
			"DELETE",
		);
	}
	restrictChannelUser(channelID: string, userID: string, body: RestrictUserRequest): Promise<Restriction> {
		return this.json(
			`/v1/channels/${encodeURIComponent(channelID)}/users/${encodeURIComponent(userID)}/restriction`,
			"POST",
			body,
		);
	}
	unrestrictChannelUser(channelID: string, userID: string): Promise<ActionResult> {
		return this.json(
			`/v1/channels/${encodeURIComponent(channelID)}/users/${encodeURIComponent(userID)}/restriction`,
			"DELETE",
		);
	}

	listUnknownDeliveries(options?: PageOptions): Promise<Page<UnknownDelivery>> {
		return this.list("/v1/deliveries/unknown", options);
	}
	reconcileDelivery(id: number, body: ReconcileRequest): Promise<ActionResult> {
		return this.json(`/v1/deliveries/${id}/reconcile`, "POST", body);
	}

	listExclusions(
		options?: PageOptions,
		filters: { source_guild_id?: string; destination_guild_id?: string } = {},
	): Promise<Page<Exclusion>> {
		return this.list("/v1/routing/exclusions", options, filters);
	}
	createExclusion(body: CreateExclusionRequest): Promise<Exclusion> {
		return this.json("/v1/routing/exclusions", "POST", body);
	}
	deleteExclusion(id: number): Promise<ActionResult> {
		return this.json(`/v1/routing/exclusions/${id}`, "DELETE");
	}
}
