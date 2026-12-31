package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

type configChannel struct {
	ChannelID      string `json:"channel_id"`
	Name           string `json:"name"`
	Status         string `json:"status"`
	Owned          bool   `json:"owned"`
	Generation     *int64 `json:"ownership_generation"`
	LeaseExpiresAt *int64 `json:"lease_expires_at"`
	ActiveWebhooks int    `json:"active_webhooks"`
}

type configGuild struct {
	GuildID  string          `json:"guild_id"`
	Name     string          `json:"name"`
	Status   string          `json:"status"`
	Channels []configChannel `json:"channels"`
}

type configSettings struct {
	HeartbeatInterval int64 `json:"heartbeat_interval"` // milliseconds
	WebhookPoolSize   int   `json:"webhook_pool_size"`
}

type configSyncData struct {
	Guilds   []configGuild  `json:"guilds"`
	Settings configSettings `json:"settings"`
	// Session is set only on gateway_status replies.
	Session *sessionStatus `json:"session,omitempty"`
}

func configForSession(config *configSyncData, session *Session) *configSyncData {
	filtered := &configSyncData{
		Guilds:   make([]configGuild, 0, len(config.Guilds)),
		Settings: config.Settings,
		Session:  config.Session,
	}
	for _, guild := range config.Guilds {
		if !session.ownsShard(shardForGuild(guild.GuildID, session.ShardCount)) {
			continue
		}
		filtered.Guilds = append(filtered.Guilds, guild)
	}
	return filtered
}

// buildConfig returns the guilds and channels the gateway is associated with
// and which of those channels it currently owns. It reflects only what the
// backend has recorded: a gateway must trust this, never its own memory, about
// what it owns.
func (h *Hub) buildConfig(ctx context.Context, gatewayID string) (*configSyncData, error) {
	out := &configSyncData{
		Guilds: []configGuild{},
		Settings: configSettings{
			HeartbeatInterval: h.cfg.HeartbeatInterval.Milliseconds(),
			WebhookPoolSize:   h.cfg.WebhookPoolSize,
		},
	}

	guildRows, err := h.db.Reader.QueryContext(ctx, `
		SELECT DISTINCT g.guild_id, g.name, g.status
		FROM gateway_associations a JOIN guilds g ON g.guild_id = a.guild_id
		WHERE a.gateway_id = ? AND a.association_status = 'ACTIVE'
		ORDER BY g.guild_id`, gatewayID)
	if err != nil {
		return nil, fmt.Errorf("load guilds: %w", err)
	}
	index := map[string]int{}
	for guildRows.Next() {
		var g configGuild
		if err := guildRows.Scan(&g.GuildID, &g.Name, &g.Status); err != nil {
			guildRows.Close()
			return nil, err
		}
		g.Channels = []configChannel{}
		index[g.GuildID] = len(out.Guilds)
		out.Guilds = append(out.Guilds, g)
	}
	if err := guildRows.Err(); err != nil {
		guildRows.Close()
		return nil, err
	}
	guildRows.Close()

	owned, err := h.own.OwnedBy(ctx, gatewayID)
	if err != nil {
		return nil, err
	}
	ownedBy := make(map[string]OwnedChannel, len(owned))
	for _, oc := range owned {
		ownedBy[oc.ChannelID] = oc
	}

	activeWebhooks := map[string]int{}
	whRows, err := h.db.Reader.QueryContext(ctx, `
		SELECT w.channel_id, count(*) FROM webhooks w
		JOIN gateway_associations a ON a.guild_id = w.guild_id AND (a.channel_id IS NULL OR a.channel_id = w.channel_id)
		WHERE a.gateway_id = ? AND a.association_status = 'ACTIVE' AND w.status = 'ACTIVE'
		GROUP BY w.channel_id`, gatewayID)
	if err != nil {
		return nil, fmt.Errorf("count webhooks: %w", err)
	}
	for whRows.Next() {
		var id string
		var n int
		if err := whRows.Scan(&id, &n); err != nil {
			whRows.Close()
			return nil, err
		}
		activeWebhooks[id] = n
	}
	if err := whRows.Err(); err != nil {
		whRows.Close()
		return nil, fmt.Errorf("read webhook counts: %w", err)
	}
	whRows.Close()

	chRows, err := h.db.Reader.QueryContext(ctx, `
		SELECT DISTINCT c.channel_id, c.guild_id, c.name, c.status
		FROM channels c
		JOIN gateway_associations a ON a.guild_id = c.guild_id AND (a.channel_id IS NULL OR a.channel_id = c.channel_id)
		WHERE a.gateway_id = ? AND a.association_status = 'ACTIVE'
		ORDER BY c.guild_id, c.channel_id`, gatewayID)
	if err != nil {
		return nil, fmt.Errorf("load channels: %w", err)
	}
	defer chRows.Close()
	for chRows.Next() {
		var (
			c       configChannel
			guildID string
		)
		if err := chRows.Scan(&c.ChannelID, &guildID, &c.Name, &c.Status); err != nil {
			return nil, err
		}
		c.ActiveWebhooks = activeWebhooks[c.ChannelID]
		if oc, ok := ownedBy[c.ChannelID]; ok {
			gen, lease := oc.Generation, oc.LeaseExpiresAt
			c.Owned, c.Generation, c.LeaseExpiresAt = true, &gen, &lease
		}
		if i, ok := index[guildID]; ok {
			out.Guilds[i].Channels = append(out.Guilds[i].Channels, c)
		}
	}
	if err := chRows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

type sessionStatus struct {
	SessionID        string `json:"session_id"`
	ConnectedAt      int64  `json:"connected_at"`
	LatencyMillis    int64  `json:"latency_ms"`
	MissedHeartbeats int    `json:"missed_heartbeats"`
	Draining         bool   `json:"draining"`
}

// decodeLenient decodes one JSON value, ignoring unknown fields but still
// rejecting trailing data. Message events use it so that a newer client sending
// extra fields is not refused.
func decodeLenient(b []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("trailing data")
	}
	return nil
}

// decodeStrict decodes one JSON value, rejecting unknown fields and trailing
// data.
func decodeStrict(b []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("trailing data")
	}
	return nil
}
