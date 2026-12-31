package client

import "encoding/json"

// PageOptions controls cursor-based REST list calls.
type PageOptions struct {
	Limit  int
	Cursor string
	Order  string
	Status string
}

// Page is a paginated REST response.
type Page[T any] struct {
	Items      []T     `json:"items"`
	NextCursor *string `json:"next_cursor"`
}

type APIKeyGrant struct {
	Permission string  `json:"permission"`
	GuildScope *string `json:"guild_scope"`
}

type APIKey struct {
	ID          int64         `json:"id"`
	Name        string        `json:"name"`
	OwnerID     string        `json:"owner_id"`
	Status      string        `json:"status"`
	CreatedAt   int64         `json:"created_at"`
	ExpiresAt   *int64        `json:"expires_at"`
	LastUsedAt  *int64        `json:"last_used_at"`
	RevokedAt   *int64        `json:"revoked_at"`
	Permissions []APIKeyGrant `json:"permissions"`
}

type CreatedAPIKey struct {
	APIKey
	Key string `json:"key"`
}

type CreateAPIKeyRequest struct {
	Name        string        `json:"name"`
	Permissions []APIKeyGrant `json:"permissions"`
	ExpiresAt   *int64        `json:"expires_at"`
}

type UpdateAPIKeyRequest struct {
	Name        *string        `json:"name,omitempty"`
	Permissions *[]APIKeyGrant `json:"permissions,omitempty"`
}

type Gateway struct {
	GatewayID  string         `json:"gateway_id"`
	Name       string         `json:"name"`
	Status     string         `json:"status"`
	CreatedAt  int64          `json:"created_at"`
	LastSeenAt *int64         `json:"last_seen_at"`
	RevokedAt  *int64         `json:"revoked_at"`
	Online     bool           `json:"online"`
	Session    *GatewayState  `json:"session"`
	Sessions   []GatewayState `json:"sessions"`
}

type GatewayState struct {
	SessionID        string `json:"session_id"`
	ProcessID        string `json:"process_id"`
	ShardCount       int    `json:"shard_count"`
	ShardIDs         []int  `json:"shard_ids"`
	ConnectedAt      int64  `json:"connected_at"`
	LastHeartbeatAt  int64  `json:"last_heartbeat_at"`
	LatencyMillis    int64  `json:"latency_ms"`
	MissedHeartbeats int    `json:"missed_heartbeats"`
}

type CreatedGateway struct {
	Gateway
	Credential string `json:"credential"`
}

type CreateGatewayRequest struct {
	Name string `json:"name"`
}

type UpdateGatewayRequest struct {
	Name string `json:"name"`
}

type Guild struct {
	GuildID   string `json:"guild_id"`
	Name      string `json:"name"`
	Status    string `json:"status"`
	CreatedAt int64  `json:"created_at"`
	UpdatedAt int64  `json:"updated_at"`
}

type CreateGuildRequest struct {
	GuildID    string   `json:"guild_id"`
	Name       string   `json:"name"`
	GatewayIDs []string `json:"gateway_ids,omitempty"`
}

type UpdateGuildRequest struct {
	Name   *string `json:"name,omitempty"`
	Status *string `json:"status,omitempty"`
}

type Channel struct {
	ChannelID         string `json:"channel_id"`
	GuildID           string `json:"guild_id"`
	Name              string `json:"name"`
	Status            string `json:"status"`
	RegisteredAt      int64  `json:"registered_at"`
	UpdatedAt         int64  `json:"updated_at"`
	ReceiveEnabled    bool   `json:"receive_enabled"`
	AcceptAttachments bool   `json:"accept_attachments"`
	AcceptEmbeds      bool   `json:"accept_embeds"`
	AcceptStickers    bool   `json:"accept_stickers"`
}

type CreateChannelRequest struct {
	ChannelID string `json:"channel_id"`
	GuildID   string `json:"guild_id"`
	Name      string `json:"name"`
}

// RegisterGuildChannelRequest creates a new guild, its first channel and its
// gateway associations atomically. An already-registered guild is a conflict.
type RegisterGuildChannelRequest struct {
	GuildID     string
	GuildName   string
	ChannelID   string
	ChannelName string
	GatewayIDs  []string
}

type UpdateChannelRequest struct {
	Name              *string `json:"name,omitempty"`
	Status            *string `json:"status,omitempty"`
	ReceiveEnabled    *bool   `json:"receive_enabled,omitempty"`
	AcceptAttachments *bool   `json:"accept_attachments,omitempty"`
	AcceptEmbeds      *bool   `json:"accept_embeds,omitempty"`
	AcceptStickers    *bool   `json:"accept_stickers,omitempty"`
}

type Association struct {
	GatewayID string  `json:"gateway_id"`
	GuildID   string  `json:"guild_id"`
	ChannelID *string `json:"channel_id"`
	CreatedAt int64   `json:"created_at"`
}

type AddGatewayRequest struct {
	GatewayID string  `json:"gateway_id"`
	ChannelID *string `json:"channel_id,omitempty"`
}

type Webhook struct {
	WebhookID        string  `json:"webhook_id"`
	GuildID          string  `json:"guild_id"`
	ChannelID        string  `json:"channel_id"`
	Status           string  `json:"status"`
	CreatedAt        int64   `json:"created_at"`
	LastUsedAt       *int64  `json:"last_used_at"`
	LastErrorAt      *int64  `json:"last_error_at"`
	LastError        *string `json:"last_error"`
	RateLimitedUntil *int64  `json:"rate_limited_until"`
}

type RegisterWebhookRequest struct {
	ChannelID string `json:"channel_id"`
	WebhookID string `json:"webhook_id"`
	Token     string `json:"token"`
}

type WebhookFilters struct {
	PageOptions
	GuildID   string
	ChannelID string
}

type MessageAuthor struct {
	ID         string  `json:"id"`
	Username   string  `json:"username"`
	GlobalName *string `json:"global_name"`
	AvatarURL  *string `json:"avatar_url"`
	Bot        bool    `json:"bot"`
}

type Attachment struct {
	ID          string `json:"id"`
	Filename    string `json:"filename"`
	ContentType string `json:"content_type"`
	Size        int64  `json:"size"`
	Width       *int   `json:"width"`
	Height      *int   `json:"height"`
	URL         string `json:"url"`
	ProxyURL    string `json:"proxy_url,omitempty"`
}

type Sticker struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	FormatType int    `json:"format_type"`
	URL        string `json:"url,omitempty"`
}

type Message struct {
	ID                 string            `json:"id"`
	SourceMessageID    string            `json:"source_message_id"`
	GuildID            string            `json:"guild_id"`
	ChannelID          string            `json:"channel_id"`
	Author             MessageAuthor     `json:"author"`
	Content            string            `json:"content"`
	ReferenceMessageID *string           `json:"reference_message_id"`
	Attachments        []Attachment      `json:"attachments"`
	Embeds             []json.RawMessage `json:"embeds"`
	Stickers           []Sticker         `json:"stickers"`
	CreatedAt          int64             `json:"created_at"`
	UpdatedAt          int64             `json:"updated_at"`
	ExpiresAt          int64             `json:"expires_at"`
	DeletionStatus     string            `json:"deletion_status"`
}

// GatewayMessageAuthor is the author portion of a gateway message_create.
type GatewayMessageAuthor struct {
	ID         string  `json:"id"`
	Username   string  `json:"username"`
	GlobalName *string `json:"global_name,omitempty"`
	AvatarURL  *string `json:"avatar_url,omitempty"`
	Bot        bool    `json:"bot,omitempty"`
}

type GatewayMessageReference struct {
	MessageID string `json:"message_id"`
	AuthorID  string `json:"author_id,omitempty"`
}

// GatewayIncomingMessage is a Discord-wrapper-neutral source message.
type GatewayIncomingMessage struct {
	MessageID   string                   `json:"message_id"`
	GuildID     string                   `json:"guild_id"`
	ChannelID   string                   `json:"channel_id"`
	Author      GatewayMessageAuthor     `json:"author"`
	Content     string                   `json:"content,omitempty"`
	Attachments []Attachment             `json:"attachments,omitempty"`
	Embeds      []json.RawMessage        `json:"embeds,omitempty"`
	Stickers    []Sticker                `json:"stickers,omitempty"`
	Components  []json.RawMessage        `json:"components,omitempty"`
	Reference   *GatewayMessageReference `json:"reference,omitempty"`
	Timestamp   int64                    `json:"timestamp"`
}

// MessageCreateData fences a gateway message with its current ownership lease.
type MessageCreateData struct {
	OwnershipGeneration int64                  `json:"ownership_generation"`
	Message             GatewayIncomingMessage `json:"message"`
}

type MessageFilters struct {
	PageOptions
	GuildID   string
	ChannelID string
	AuthorID  string
}

type User struct {
	ID          string  `json:"id"`
	Username    string  `json:"username"`
	GlobalName  *string `json:"global_name"`
	AvatarURL   *string `json:"avatar_url"`
	Bot         bool    `json:"bot"`
	FirstSeenAt int64   `json:"first_seen_at"`
	LastSeenAt  int64   `json:"last_seen_at"`
}

type Ban struct {
	ID            int64   `json:"id"`
	UserID        string  `json:"user_id"`
	Reason        string  `json:"reason"`
	ModeratorID   string  `json:"moderator_id"`
	InternalNotes *string `json:"internal_notes,omitempty"`
	CreatedAt     int64   `json:"created_at"`
	ExpiresAt     *int64  `json:"expires_at"`
	RevokedAt     *int64  `json:"revoked_at"`
	Status        string  `json:"status"`
}

type BanUserRequest struct {
	Reason        string `json:"reason"`
	InternalNotes string `json:"internal_notes"`
	ExpiresAt     *int64 `json:"expires_at"`
}

type Restriction struct {
	ID        int64  `json:"id"`
	UserID    string `json:"user_id"`
	GuildID   string `json:"guild_id"`
	ChannelID string `json:"channel_id,omitempty"`
	ActorID   string `json:"actor_id"`
	Reason    string `json:"reason"`
	CreatedAt int64  `json:"created_at"`
	ExpiresAt *int64 `json:"expires_at"`
	RevokedAt *int64 `json:"revoked_at"`
	Status    string `json:"status"`
}

type RestrictUserRequest struct {
	Reason    string `json:"reason"`
	ExpiresAt *int64 `json:"expires_at"`
}

type UnknownDelivery struct {
	QueueID              int64  `json:"queue_id"`
	GlobalMessageID      string `json:"global_message_id"`
	DestinationGuildID   string `json:"destination_guild_id"`
	DestinationChannelID string `json:"destination_channel_id"`
	Operation            string `json:"operation"`
	Attempts             int    `json:"attempts"`
	LastError            string `json:"last_error"`
	WebhookID            string `json:"webhook_id,omitempty"`
	WebhookMessageID     string `json:"webhook_message_id,omitempty"`
	CreatedAt            int64  `json:"created_at"`
}

type ReconcileRequest struct {
	Outcome          string `json:"outcome"`
	DiscordMessageID string `json:"discord_message_id,omitempty"`
}

type Exclusion struct {
	ID                 int64   `json:"id"`
	SourceGuildID      string  `json:"source_guild_id"`
	DestinationGuildID string  `json:"destination_guild_id"`
	Reason             *string `json:"reason"`
	CreatedBy          string  `json:"created_by"`
	CreatedAt          int64   `json:"created_at"`
}

type CreateExclusionRequest struct {
	SourceGuildID      string `json:"source_guild_id"`
	DestinationGuildID string `json:"destination_guild_id"`
	Reason             string `json:"reason"`
}

type ExclusionFilters struct {
	PageOptions
	SourceGuildID      string
	DestinationGuildID string
}

type ActionResult struct {
	Deleted   bool   `json:"deleted,omitempty"`
	Status    string `json:"status,omitempty"`
	GuildID   string `json:"guild_id,omitempty"`
	ChannelID string `json:"channel_id,omitempty"`
	MessageID string `json:"message_id,omitempty"`
	UserID    string `json:"user_id,omitempty"`
	QueueID   int64  `json:"queue_id,omitempty"`
	Outcome   string `json:"outcome,omitempty"`
	ID        int64  `json:"id,omitempty"`
}

type HealthStatus struct {
	Status string `json:"status"`
}
