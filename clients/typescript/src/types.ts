export interface PageOptions {
	limit?: number;
	cursor?: string;
	order?: "asc" | "desc";
	status?: string;
}

export interface Page<T> {
	items: T[];
	next_cursor: string | null;
}

export interface MessageFilters {
	guild_id?: string;
	channel_id?: string;
	author_id?: string;
}

export interface APIKeyGrant {
	permission: string;
	guild_scope: string | null;
}

export interface APIKey {
	id: number;
	name: string;
	owner_id: string;
	status: string;
	created_at: number;
	expires_at: number | null;
	last_used_at: number | null;
	revoked_at: number | null;
	permissions: APIKeyGrant[];
}

export interface CreatedAPIKey extends APIKey {
	key: string;
}

export interface CreateAPIKeyRequest {
	name: string;
	permissions: APIKeyGrant[];
	expires_at?: number | null;
}

export interface UpdateAPIKeyRequest {
	name?: string;
	permissions?: APIKeyGrant[];
}

export interface CreateGatewayRequest {
	name: string;
}

export interface CreateGuildRequest {
	guild_id: string;
	name: string;
	gateway_ids?: string[];
}

export interface UpdateGuildRequest {
	name?: string;
	status?: string;
}

export interface CreateChannelRequest {
	channel_id: string;
	guild_id: string;
	name: string;
}

export interface UpdateChannelRequest {
	name?: string;
	status?: string;
	receive_enabled?: boolean;
	accept_attachments?: boolean;
	accept_embeds?: boolean;
	accept_stickers?: boolean;
}

export interface AddGatewayRequest {
	gateway_id: string;
	channel_id?: string | null;
}

export interface RegisterWebhookRequest {
	channel_id: string;
	webhook_id: string;
	token: string;
}

export interface BanUserRequest {
	reason: string;
	internal_notes?: string;
	expires_at?: number | null;
}

export interface RestrictUserRequest {
	reason: string;
	expires_at?: number | null;
}

export interface ReconcileRequest {
	outcome: "DELIVERED" | "RETRY";
	discord_message_id?: string;
}

export interface CreateExclusionRequest {
	source_guild_id: string;
	destination_guild_id: string;
	reason?: string;
}

export interface GatewayState {
	session_id: string;
	process_id: string;
	shard_count: number;
	shard_ids: number[];
	connected_at: number;
	last_heartbeat_at: number;
	latency_ms: number;
	missed_heartbeats: number;
}

export interface Gateway {
	gateway_id: string;
	name: string;
	status: string;
	created_at: number;
	last_seen_at: number | null;
	revoked_at: number | null;
	online: boolean;
	session: GatewayState | null;
	sessions: GatewayState[];
}

export interface CreatedGateway extends Gateway {
	credential: string;
}

export interface Guild {
	guild_id: string;
	name: string;
	status: string;
	created_at: number;
	updated_at: number;
}

export interface Channel {
	channel_id: string;
	guild_id: string;
	name: string;
	status: string;
	registered_at: number;
	updated_at: number;
	receive_enabled: boolean;
	accept_attachments: boolean;
	accept_embeds: boolean;
	accept_stickers: boolean;
}

export interface Association {
	gateway_id: string;
	guild_id: string;
	channel_id: string | null;
	created_at: number;
}

export interface Webhook {
	webhook_id: string;
	guild_id: string;
	channel_id: string;
	status: string;
	created_at: number;
	last_used_at: number | null;
	last_error_at: number | null;
	last_error: string | null;
	rate_limited_until: number | null;
}

export interface MessageAuthor {
	id: string;
	username: string;
	global_name: string | null;
	avatar_url: string | null;
	bot: boolean;
}

export interface Attachment {
	id: string;
	filename: string;
	content_type: string;
	size: number;
	width: number | null;
	height: number | null;
	url: string;
	proxy_url?: string;
}

export interface Sticker {
	id: string;
	name: string;
	format_type: number;
	url?: string;
}

export interface StoredMessage {
	id: string;
	source_message_id: string;
	guild_id: string;
	channel_id: string;
	author: MessageAuthor;
	content: string;
	reference_message_id: string | null;
	attachments: Attachment[];
	embeds: unknown[];
	stickers: Sticker[];
	created_at: number;
	updated_at: number;
	expires_at: number;
	deletion_status: string;
}

export interface User {
	id: string;
	username: string;
	global_name: string | null;
	avatar_url: string | null;
	bot: boolean;
	first_seen_at: number;
	last_seen_at: number;
}

export interface Ban {
	id: number;
	user_id: string;
	reason: string;
	moderator_id: string;
	internal_notes?: string | null;
	created_at: number;
	expires_at: number | null;
	revoked_at: number | null;
	status: string;
}

export interface Restriction {
	id: number;
	user_id: string;
	guild_id: string;
	channel_id?: string;
	actor_id: string;
	reason: string;
	created_at: number;
	expires_at: number | null;
	revoked_at: number | null;
	status: string;
}

export interface UnknownDelivery {
	queue_id: number;
	global_message_id: string;
	destination_guild_id: string;
	destination_channel_id: string;
	operation: string;
	attempts: number;
	last_error: string;
	webhook_id?: string;
	webhook_message_id?: string;
	created_at: number;
}

export interface Exclusion {
	id: number;
	source_guild_id: string;
	destination_guild_id: string;
	reason: string | null;
	created_by: string;
	created_at: number;
}

export interface ActionResult {
	deleted?: boolean;
	status?: string;
	guild_id?: string;
	channel_id?: string;
	message_id?: string;
	user_id?: string;
	queue_id?: number;
	outcome?: string;
	id?: number;
}

export interface GatewayPacket<T = unknown> {
	op: string;
	id?: string;
	sequence?: number;
	timestamp?: number;
	data?: T;
}

export interface GatewayResume {
	session_id: string;
	/** @internal Stable SDK-owned process identity. */
	process_id: string;
	sequence: number;
}

export interface GatewayHello {
	heartbeat_interval: number;
	protocol_version: number;
}

export interface GatewayReady {
	session_id: string;
	gateway_id: string;
	process_id: string;
	shard_count: number;
	shard_ids: number[];
	heartbeat_interval: number;
	server_time: number;
	protocol_version: number;
	resumed: boolean;
}

export interface GatewayAuthor {
	id: string;
	username: string;
	global_name?: string | null;
	avatar_url?: string | null;
	bot?: boolean;
}

export interface GatewayIncomingMessage {
	message_id: string;
	guild_id: string;
	channel_id: string;
	author: GatewayAuthor;
	content?: string;
	attachments?: Attachment[];
	embeds?: unknown[];
	stickers?: Sticker[];
	components?: unknown[];
	reference?: { message_id: string; author_id?: string };
	timestamp: number;
}

export interface MessageCreateData {
	ownership_generation: number;
	message: GatewayIncomingMessage;
}

export interface GatewayMessageAck {
	accepted: boolean;
	global_message_id: string;
	status: string;
	duplicate: boolean;
}

export interface GatewayWebhookRequest {
	channel_id: string;
	ownership_generation: number;
	webhook_id: string;
	token: string;
}

export interface GatewayConfigSync {
	guilds: Array<{
		guild_id: string;
		name: string;
		status: string;
		channels: Array<{
			channel_id: string;
			name: string;
			status: string;
			owned: boolean;
			ownership_generation: number | null;
			lease_expires_at: number | null;
			active_webhooks: number;
		}>;
	}>;
	settings: {
		heartbeat_interval: number;
		webhook_pool_size: number;
	};
	session?: {
		session_id: string;
		connected_at: number;
		latency_ms: number;
		missed_heartbeats: number;
		draining: boolean;
	};
}
