export { APIError, SiGlobalClient } from "./client.js";
export type {
	APIErrorBody,
	ClientOptions,
	RegisterGuildChannelOptions,
	SetupGuildChannelOptions,
	SetupGuildChannelResult,
} from "./client.js";
export {
	GatewayConnection,
	GatewayError,
	ManagedGatewayConnection,
	WebhookPoolTimeoutError,
	gatewayURL,
} from "./gateway.js";
export type {
	GatewayWebhookProvisionRequest,
	GatewayWebhookProvisioner,
	GatewayConnectOptions,
	GatewayConnectionState,
	GatewayRequestOptions,
	GatewaySocketAdapter,
	GatewaySocketFactory,
	ManagedGatewayOptions,
	ManagedGatewayState,
	ProvisionedWebhook,
} from "./gateway.js";
export type * from "./types.js";
export { SiGlobal } from "./bot.js";
export type {
	RelayAuthor,
	RelayMessage,
	ShardMessageSource,
	SetupOptions,
	SiGlobalEvents,
	SiGlobalOptions,
	WebhookHandler,
} from "./bot.js";
export {
	MAX_ATTACHMENTS,
	MAX_CONTENT_LENGTH,
	MAX_EMBEDS,
	MAX_STICKERS,
	filterAttachments,
	filterEmbeds,
	filterStickers,
	isDiscordMediaURL,
	truncateContent,
} from "./filter.js";
