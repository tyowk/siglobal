-- SiGlobal baseline schema.
-- All timestamps are UTC Unix seconds. Discord snowflakes and UUIDs are TEXT.
-- Tables are STRICT so SQLite enforces declared column types.

-- 26.1 guilds
CREATE TABLE guilds (
    id         INTEGER PRIMARY KEY,
    guild_id   TEXT    NOT NULL UNIQUE,
    name       TEXT    NOT NULL,
    status     TEXT    NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'SUSPENDED')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
) STRICT;

-- 26.2 channels
CREATE TABLE channels (
    id            INTEGER PRIMARY KEY,
    channel_id    TEXT    NOT NULL UNIQUE,
    guild_id      TEXT    NOT NULL REFERENCES guilds (guild_id) ON DELETE CASCADE,
    name          TEXT    NOT NULL,
    status        TEXT    NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'SUSPENDED', 'NEEDS_REPAIR')),
    receive_enabled    INTEGER NOT NULL DEFAULT 1 CHECK (receive_enabled IN (0, 1)),
    accept_attachments INTEGER NOT NULL DEFAULT 1 CHECK (accept_attachments IN (0, 1)),
    accept_embeds      INTEGER NOT NULL DEFAULT 1 CHECK (accept_embeds IN (0, 1)),
    accept_stickers    INTEGER NOT NULL DEFAULT 1 CHECK (accept_stickers IN (0, 1)),
    registered_at INTEGER NOT NULL,
    updated_at    INTEGER NOT NULL
) STRICT;
CREATE INDEX idx_channels_guild_id ON channels (guild_id);

-- Directional exclusions survive guild deregistration and re-registration.
CREATE TABLE routing_exclusions (
    id                   INTEGER PRIMARY KEY,
    source_guild_id      TEXT    NOT NULL,
    destination_guild_id TEXT    NOT NULL,
    reason               TEXT,
    created_by           TEXT    NOT NULL,
    created_at           INTEGER NOT NULL,
    UNIQUE (source_guild_id, destination_guild_id),
    CHECK (source_guild_id <> destination_guild_id)
) STRICT;
CREATE INDEX idx_routing_exclusions_destination ON routing_exclusions (destination_guild_id);

-- 26.3 gateways
CREATE TABLE gateways (
    id           INTEGER PRIMARY KEY,
    gateway_id   TEXT    NOT NULL UNIQUE,
    name         TEXT    NOT NULL,
    status       TEXT    NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'REVOKED')),
    created_at   INTEGER NOT NULL,
    last_seen_at INTEGER,
    revoked_at   INTEGER,
    CHECK ((status = 'REVOKED') = (revoked_at IS NOT NULL))
) STRICT;

-- 26.4 gateway_sessions
CREATE TABLE gateway_sessions (
    id                INTEGER PRIMARY KEY,
    session_id        TEXT    NOT NULL UNIQUE,
    gateway_id        TEXT    NOT NULL REFERENCES gateways (gateway_id),
    process_id        TEXT    NOT NULL CHECK (length(process_id) BETWEEN 1 AND 64),
    shard_count       INTEGER NOT NULL CHECK (shard_count BETWEEN 1 AND 10000),
    shard_ids         TEXT    NOT NULL CHECK (json_valid(shard_ids)),
    connected_at      INTEGER NOT NULL,
    last_heartbeat_at INTEGER,
    disconnected_at   INTEGER,
    status            TEXT    NOT NULL DEFAULT 'CONNECTED' CHECK (status IN ('CONNECTED', 'DISCONNECTED'))
) STRICT;
CREATE INDEX idx_gateway_sessions_gateway_status ON gateway_sessions (gateway_id, status);
CREATE INDEX idx_gateway_sessions_gateway_process_status
    ON gateway_sessions (gateway_id, process_id, status);

-- 26.5 gateway_associations
-- channel_id NULL means the gateway is associated with the whole guild.
-- NULLs are distinct in UNIQUE constraints, so uniqueness is enforced with
-- two partial unique indexes.
CREATE TABLE gateway_associations (
    id                 INTEGER PRIMARY KEY,
    gateway_id         TEXT    NOT NULL REFERENCES gateways (gateway_id) ON DELETE CASCADE,
    guild_id           TEXT    NOT NULL REFERENCES guilds (guild_id) ON DELETE CASCADE,
    channel_id         TEXT    REFERENCES channels (channel_id) ON DELETE CASCADE,
    association_status TEXT    NOT NULL DEFAULT 'ACTIVE' CHECK (association_status IN ('ACTIVE', 'REMOVED')),
    created_at         INTEGER NOT NULL
) STRICT;
CREATE UNIQUE INDEX uq_gateway_assoc_guild
    ON gateway_associations (gateway_id, guild_id) WHERE channel_id IS NULL;
CREATE UNIQUE INDEX uq_gateway_assoc_channel
    ON gateway_associations (gateway_id, guild_id, channel_id) WHERE channel_id IS NOT NULL;
CREATE INDEX idx_gateway_assoc_guild ON gateway_associations (guild_id);

-- 26.6 channel_ownership (7.2: lease, generation, last heartbeat, failover status)
-- The row is kept after a lease expires so the generation stays monotonic.
CREATE TABLE channel_ownership (
    channel_id           TEXT    PRIMARY KEY NOT NULL REFERENCES channels (channel_id) ON DELETE CASCADE,
    gateway_id           TEXT    NOT NULL REFERENCES gateways (gateway_id),
    ownership_generation INTEGER NOT NULL CHECK (ownership_generation >= 1),
    lease_expires_at     INTEGER NOT NULL,
    last_heartbeat_at    INTEGER,
    failover_status      TEXT    NOT NULL DEFAULT 'NONE' CHECK (failover_status IN ('NONE', 'PENDING', 'IN_PROGRESS')),
    updated_at           INTEGER NOT NULL
) STRICT;
CREATE INDEX idx_channel_ownership_lease ON channel_ownership (lease_expires_at);
CREATE INDEX idx_channel_ownership_gateway ON channel_ownership (gateway_id);

-- 26.7 webhooks (12.2). encrypted_token holds AES-256-GCM ciphertext.
CREATE TABLE webhooks (
    id                 INTEGER PRIMARY KEY,
    webhook_id         TEXT    NOT NULL UNIQUE,
    guild_id           TEXT    NOT NULL REFERENCES guilds (guild_id) ON DELETE CASCADE,
    channel_id         TEXT    NOT NULL REFERENCES channels (channel_id) ON DELETE CASCADE,
    encrypted_token    BLOB    NOT NULL,
    status             TEXT    NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'UNAVAILABLE', 'INACCESSIBLE', 'DELETED')),
    created_at         INTEGER NOT NULL,
    last_used_at       INTEGER,
    last_error_at      INTEGER,
    last_error         TEXT,
    rate_limited_until INTEGER,
    last_probed_at     INTEGER
) STRICT;
CREATE INDEX idx_webhooks_channel_status ON webhooks (channel_id, status);

-- 26.8 users
CREATE TABLE users (
    id              INTEGER PRIMARY KEY,
    discord_user_id TEXT    NOT NULL UNIQUE,
    username        TEXT    NOT NULL,
    global_name     TEXT,
    avatar_url      TEXT,
    bot             INTEGER NOT NULL DEFAULT 0 CHECK (bot IN (0, 1)),
    first_seen_at   INTEGER NOT NULL,
    last_seen_at    INTEGER NOT NULL
) STRICT;

-- 26.9 messages. id is the global message ID (generated by the backend).
-- source_* columns are historical snapshots and intentionally have no foreign
-- keys, so deregistering a guild or channel never silently drops messages.
CREATE TABLE messages (
    id                   TEXT    PRIMARY KEY NOT NULL,
    source_message_id    TEXT    NOT NULL,
    source_guild_id      TEXT    NOT NULL,
    source_channel_id    TEXT    NOT NULL,
    author_id            TEXT    NOT NULL REFERENCES users (discord_user_id),
    content              TEXT    NOT NULL DEFAULT '',
    reference_message_id TEXT,
    created_at           INTEGER NOT NULL,
    updated_at           INTEGER NOT NULL,
    expires_at           INTEGER NOT NULL,
    deletion_status      TEXT    NOT NULL DEFAULT 'NONE' CHECK (deletion_status IN ('NONE', 'REQUESTED', 'DELETED')),
    content_purged_at    INTEGER,
    UNIQUE (source_guild_id, source_message_id)
) STRICT;
CREATE INDEX idx_messages_expires_at ON messages (expires_at);
CREATE INDEX idx_messages_author_id ON messages (author_id);
CREATE INDEX idx_messages_source_channel ON messages (source_channel_id, created_at);

-- 26.10 message_attachments
CREATE TABLE message_attachments (
    id            INTEGER PRIMARY KEY,
    message_id    TEXT    NOT NULL REFERENCES messages (id) ON DELETE CASCADE,
    attachment_id TEXT    NOT NULL,
    filename      TEXT    NOT NULL,
    content_type  TEXT,
    size          INTEGER NOT NULL DEFAULT 0 CHECK (size >= 0),
    width         INTEGER,
    height        INTEGER,
    original_url  TEXT    NOT NULL,
    proxy_url     TEXT,
    UNIQUE (message_id, attachment_id)
) STRICT;

-- 26.11 message_embeds
CREATE TABLE message_embeds (
    id          INTEGER PRIMARY KEY,
    message_id  TEXT    NOT NULL REFERENCES messages (id) ON DELETE CASCADE,
    embed_index INTEGER NOT NULL CHECK (embed_index >= 0),
    embed_json  TEXT    NOT NULL CHECK (json_valid(embed_json)),
    UNIQUE (message_id, embed_index)
) STRICT;

-- 26.12 message_stickers
CREATE TABLE message_stickers (
    id            INTEGER PRIMARY KEY,
    message_id    TEXT    NOT NULL REFERENCES messages (id) ON DELETE CASCADE,
    sticker_id    TEXT    NOT NULL,
    name          TEXT    NOT NULL,
    format_type   INTEGER NOT NULL,
    metadata_json TEXT    CHECK (json_valid(metadata_json)),
    UNIQUE (message_id, sticker_id)
) STRICT;

-- 26.13 message_deliveries (13.2 states plus UNKNOWN from 13.7).
-- One logical delivery per (message, destination channel).
CREATE TABLE message_deliveries (
    id                     INTEGER PRIMARY KEY,
    global_message_id      TEXT    NOT NULL REFERENCES messages (id) ON DELETE CASCADE,
    destination_guild_id   TEXT    NOT NULL,
    destination_channel_id TEXT    NOT NULL,
    webhook_id             TEXT,
    webhook_message_id     TEXT,
    status                 TEXT    NOT NULL DEFAULT 'PENDING' CHECK (status IN
        ('PENDING', 'PROCESSING', 'DELIVERED', 'RETRY', 'FAILED', 'CANCELLED', 'DEAD_LETTER', 'UNKNOWN')),
    attempts               INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error             TEXT,
    created_at             INTEGER NOT NULL,
    updated_at             INTEGER NOT NULL,
    UNIQUE (global_message_id, destination_channel_id),
    -- A delivered message must keep the destination mapping needed to edit or
    -- delete it later; destination IDs are never reconstructed.
    CHECK (status <> 'DELIVERED' OR (webhook_id IS NOT NULL AND webhook_message_id IS NOT NULL))
) STRICT;
CREATE INDEX idx_deliveries_status ON message_deliveries (status);
CREATE INDEX idx_deliveries_destination ON message_deliveries (destination_channel_id, status);
CREATE INDEX idx_deliveries_dest_order ON message_deliveries (destination_channel_id, id);

-- 26.14 delivery_queue (28: explicit CREATE / EDIT / DELETE operations)
CREATE TABLE delivery_queue (
    id               INTEGER PRIMARY KEY,
    delivery_id      INTEGER NOT NULL REFERENCES message_deliveries (id) ON DELETE CASCADE,
    operation        TEXT    NOT NULL CHECK (operation IN ('CREATE', 'EDIT', 'DELETE')),
    status           TEXT    NOT NULL DEFAULT 'PENDING' CHECK (status IN
        ('PENDING', 'PROCESSING', 'DELIVERED', 'RETRY', 'FAILED', 'CANCELLED', 'DEAD_LETTER', 'UNKNOWN')),
    attempts         INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at  INTEGER NOT NULL,
    lease_expires_at INTEGER,
    created_at       INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL,
    CHECK (status <> 'PROCESSING' OR lease_expires_at IS NOT NULL)
) STRICT;
CREATE INDEX idx_queue_status_next ON delivery_queue (status, next_attempt_at);
CREATE INDEX idx_queue_lease ON delivery_queue (lease_expires_at) WHERE status = 'PROCESSING';
CREATE INDEX idx_queue_delivery ON delivery_queue (delivery_id);
-- Exactly one CREATE job per delivery, ever.
CREATE UNIQUE INDEX uq_queue_create_per_delivery ON delivery_queue (delivery_id) WHERE operation = 'CREATE';
-- At most one active job per delivery and operation.
CREATE UNIQUE INDEX uq_queue_active_job ON delivery_queue (delivery_id, operation)
    WHERE status IN ('PENDING', 'PROCESSING', 'RETRY');

-- 26.15 user_bans (18.1 also requires internal notes)
CREATE TABLE user_bans (
    id              INTEGER PRIMARY KEY,
    discord_user_id TEXT    NOT NULL,
    reason          TEXT    NOT NULL,
    moderator_id    TEXT    NOT NULL,
    internal_notes  TEXT,
    created_at      INTEGER NOT NULL,
    expires_at      INTEGER,
    revoked_at      INTEGER,
    status          TEXT    NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'REVOKED', 'EXPIRED'))
) STRICT;
CREATE UNIQUE INDEX uq_user_bans_active ON user_bans (discord_user_id) WHERE status = 'ACTIVE';
CREATE INDEX idx_user_bans_user ON user_bans (discord_user_id, status);
CREATE INDEX idx_user_bans_expiry ON user_bans (expires_at) WHERE status = 'ACTIVE' AND expires_at IS NOT NULL;

-- Guild- and channel-scoped user restrictions.
CREATE TABLE guild_user_restrictions (
    id              INTEGER PRIMARY KEY,
    discord_user_id TEXT    NOT NULL,
    guild_id        TEXT    NOT NULL,
    actor_id        TEXT    NOT NULL,
    reason          TEXT    NOT NULL,
    created_at      INTEGER NOT NULL,
    expires_at      INTEGER,
    revoked_at      INTEGER,
    status          TEXT    NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'REVOKED', 'EXPIRED'))
) STRICT;
CREATE UNIQUE INDEX uq_guild_user_restrictions_active
    ON guild_user_restrictions (discord_user_id, guild_id) WHERE status = 'ACTIVE';
CREATE INDEX idx_guild_user_restrictions_lookup
    ON guild_user_restrictions (discord_user_id, guild_id, status);
CREATE INDEX idx_guild_user_restrictions_expiry
    ON guild_user_restrictions (expires_at) WHERE status = 'ACTIVE' AND expires_at IS NOT NULL;

CREATE TABLE channel_user_restrictions (
    id              INTEGER PRIMARY KEY,
    discord_user_id TEXT    NOT NULL,
    guild_id        TEXT    NOT NULL REFERENCES guilds (guild_id) ON DELETE CASCADE,
    channel_id      TEXT    NOT NULL REFERENCES channels (channel_id) ON DELETE CASCADE,
    actor_id        TEXT    NOT NULL,
    reason          TEXT    NOT NULL,
    created_at      INTEGER NOT NULL,
    expires_at      INTEGER,
    revoked_at      INTEGER,
    status          TEXT    NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'REVOKED', 'EXPIRED'))
) STRICT;
CREATE UNIQUE INDEX uq_channel_user_restrictions_active
    ON channel_user_restrictions (discord_user_id, channel_id) WHERE status = 'ACTIVE';
CREATE INDEX idx_channel_user_restrictions_lookup
    ON channel_user_restrictions (discord_user_id, channel_id, status);
CREATE INDEX idx_channel_user_restrictions_expiry
    ON channel_user_restrictions (expires_at) WHERE status = 'ACTIVE' AND expires_at IS NOT NULL;

-- 26.16 api_keys (key_hash is a hash of the key; plaintext is never stored)
CREATE TABLE api_keys (
    id           INTEGER PRIMARY KEY,
    key_hash     TEXT    NOT NULL UNIQUE,
    name         TEXT    NOT NULL,
    owner_id     TEXT    NOT NULL,
    status       TEXT    NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'REVOKED')),
    created_at   INTEGER NOT NULL,
    expires_at   INTEGER,
    last_used_at INTEGER,
    revoked_at   INTEGER,
    CHECK ((status = 'REVOKED') = (revoked_at IS NOT NULL))
) STRICT;
CREATE INDEX idx_api_keys_owner ON api_keys (owner_id);

-- 26.17 api_key_permissions. guild_scope NULL means the permission is global.
CREATE TABLE api_key_permissions (
    id          INTEGER PRIMARY KEY,
    api_key_id  INTEGER NOT NULL REFERENCES api_keys (id) ON DELETE CASCADE,
    permission  TEXT    NOT NULL,
    guild_scope TEXT
) STRICT;
CREATE UNIQUE INDEX uq_api_key_perm_global
    ON api_key_permissions (api_key_id, permission) WHERE guild_scope IS NULL;
CREATE UNIQUE INDEX uq_api_key_perm_scoped
    ON api_key_permissions (api_key_id, permission, guild_scope) WHERE guild_scope IS NOT NULL;

-- A logical gateway uses one permanent, permission-scoped API key across all
-- of its directly connected process sessions.
CREATE TABLE gateway_api_keys (
    gateway_id TEXT    NOT NULL PRIMARY KEY REFERENCES gateways (gateway_id) ON DELETE CASCADE,
    api_key_id INTEGER NOT NULL UNIQUE REFERENCES api_keys (id) ON DELETE CASCADE
) STRICT;

-- 26.18 moderation_logs (append-only: updates are rejected)
CREATE TABLE moderation_logs (
    id            INTEGER PRIMARY KEY,
    actor_id      TEXT    NOT NULL,
    action        TEXT    NOT NULL,
    target_type   TEXT    NOT NULL,
    target_id     TEXT    NOT NULL,
    reason        TEXT,
    created_at    INTEGER NOT NULL,
    metadata_json TEXT    CHECK (json_valid(metadata_json))
) STRICT;
CREATE INDEX idx_moderation_logs_target ON moderation_logs (target_type, target_id);
CREATE INDEX idx_moderation_logs_created ON moderation_logs (created_at);
CREATE TRIGGER moderation_logs_no_update BEFORE UPDATE ON moderation_logs
BEGIN
    SELECT RAISE(ABORT, 'moderation_logs rows are immutable');
END;

-- 26.19 audit_logs (append-only: updates are rejected; retention may delete)
CREATE TABLE audit_logs (
    id            INTEGER PRIMARY KEY,
    actor_id      TEXT    NOT NULL,
    action        TEXT    NOT NULL,
    resource_type TEXT    NOT NULL,
    resource_id   TEXT,
    request_id    TEXT,
    result        TEXT    NOT NULL CHECK (result IN ('SUCCESS', 'FAILURE')),
    metadata_json TEXT    CHECK (json_valid(metadata_json)),
    created_at    INTEGER NOT NULL
) STRICT;
CREATE INDEX idx_audit_logs_created ON audit_logs (created_at);
CREATE INDEX idx_audit_logs_resource ON audit_logs (resource_type, resource_id);
CREATE TRIGGER audit_logs_no_update BEFORE UPDATE ON audit_logs
BEGIN
    SELECT RAISE(ABORT, 'audit_logs rows are immutable');
END;

-- 26.20 system_events
CREATE TABLE system_events (
    id           INTEGER PRIMARY KEY,
    event_type   TEXT    NOT NULL,
    resource_id  TEXT,
    payload_json TEXT    NOT NULL DEFAULT '{}' CHECK (json_valid(payload_json)),
    created_at   INTEGER NOT NULL,
    processed_at INTEGER,
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    last_error    TEXT,
    dead_lettered_at INTEGER
) STRICT;
CREATE INDEX idx_system_events_unprocessed
    ON system_events (created_at)
    WHERE processed_at IS NULL AND dead_lettered_at IS NULL;

-- 26.21 metrics_snapshots (optional historical snapshots)
CREATE TABLE metrics_snapshots (
    id           INTEGER PRIMARY KEY,
    metric_name  TEXT    NOT NULL,
    metric_value REAL    NOT NULL,
    recorded_at  INTEGER NOT NULL
) STRICT;
CREATE INDEX idx_metrics_snapshots_name_time ON metrics_snapshots (metric_name, recorded_at);
