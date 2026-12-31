package registry

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/tyowk/siglobal/internal/auth"
)

// RegisterGuildChannelInput creates one guild/channel pair and associates its
// gateways in the same transaction. A guild that already exists is a conflict.
type RegisterGuildChannelInput struct {
	GuildID     string
	GuildName   string
	ChannelID   string
	ChannelName string
	GatewayIDs  []string
}

// RegisterGuildChannel atomically registers a new guild, its first channel,
// and all gateways that will serve it.
func (s *Service) RegisterGuildChannel(ctx context.Context, actorID string, in RegisterGuildChannelInput, requestID string) (*Channel, Effects, error) {
	if !auth.ValidGuildID(in.GuildID) || !auth.ValidGuildID(in.ChannelID) {
		return nil, Effects{}, invalid("guild_id and channel_id must be numeric Discord IDs")
	}
	guildName, err := auth.ValidateName(in.GuildName)
	if err != nil {
		return nil, Effects{}, err
	}
	channelName, err := auth.ValidateName(in.ChannelName)
	if err != nil {
		return nil, Effects{}, err
	}
	if len(in.GatewayIDs) == 0 || len(in.GatewayIDs) > 16 {
		return nil, Effects{}, invalid("between 1 and 16 gateway IDs are required")
	}
	gatewayIDs := make([]string, 0, len(in.GatewayIDs))
	seen := make(map[string]struct{}, len(in.GatewayIDs))
	for _, id := range in.GatewayIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			return nil, Effects{}, invalid("gateway IDs must not be empty")
		}
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			gatewayIDs = append(gatewayIDs, id)
		}
	}

	var (
		channel Channel
		effects Effects
	)
	err = s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		effects = Effects{}
		now := s.now().Unix()

		var existing string
		err := tx.QueryRowContext(ctx, `SELECT status FROM guilds WHERE guild_id = ?`, in.GuildID).Scan(&existing)
		switch {
		case err == nil:
			return conflict("guild is already registered")
		case !errors.Is(err, sql.ErrNoRows):
			return fmt.Errorf("check guild registration: %w", err)
		}

		if _, err := tx.ExecContext(ctx,
			`INSERT INTO guilds (guild_id, name, status, created_at, updated_at) VALUES (?, ?, 'ACTIVE', ?, ?)`,
			in.GuildID, guildName, now, now); err != nil {
			return fmt.Errorf("insert guild: %w", err)
		}
		if err := systemEvent(ctx, tx, "GuildRegistered", in.GuildID, map[string]any{"guild_id": in.GuildID}, now); err != nil {
			return err
		}
		if err := s.audit(ctx, tx, actorID, "guild.create", "guild", in.GuildID, requestID,
			map[string]any{"name": guildName, "gateways": len(gatewayIDs)}); err != nil {
			return err
		}

		for _, gatewayID := range gatewayIDs {
			if _, _, err := s.associateTx(ctx, tx, actorID, gatewayID, in.GuildID, nil, requestID, now); err != nil {
				return err
			}
			effects.addGateways(gatewayID)
		}

		var channels int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM channels WHERE channel_id = ?`, in.ChannelID).Scan(&channels); err != nil {
			return fmt.Errorf("check channel registration: %w", err)
		}
		if channels != 0 {
			return conflict("channel is already registered")
		}

		channel = Channel{
			ChannelID: in.ChannelID, GuildID: in.GuildID, Name: channelName,
			Status: StatusActive, RegisteredAt: now, UpdatedAt: now,
			ReceiveEnabled: true, AcceptAttachments: true, AcceptEmbeds: true, AcceptStickers: true,
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO channels (channel_id, guild_id, name, status, registered_at, updated_at)
			 VALUES (?, ?, ?, 'ACTIVE', ?, ?)`,
			channel.ChannelID, channel.GuildID, channel.Name, now, now); err != nil {
			return fmt.Errorf("insert channel: %w", err)
		}
		if err := systemEvent(ctx, tx, "ChannelRegistered", channel.ChannelID,
			map[string]any{"channel_id": channel.ChannelID, "guild_id": channel.GuildID}, now); err != nil {
			return err
		}
		if err := s.audit(ctx, tx, actorID, "channel.create", "channel", channel.ChannelID, requestID,
			map[string]any{"guild_id": channel.GuildID, "name": channel.Name}); err != nil {
			return err
		}
		gateways, err := channelGateways(ctx, tx, channel.GuildID, channel.ChannelID)
		if err != nil {
			return err
		}
		effects.addGateways(gateways...)
		return nil
	})
	if err != nil {
		return nil, Effects{}, err
	}
	s.changed()
	return &channel, effects, nil
}
