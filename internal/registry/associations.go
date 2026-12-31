package registry

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/tyowk/siglobal/internal/auth"
)

// Association links a gateway to a guild (ChannelID nil) or to one channel.
type Association struct {
	GatewayID string
	GuildID   string
	ChannelID *string
	CreatedAt int64
}

// AddAssociation links a gateway to a guild or channel. Associating twice is
// idempotent: created is false and the existing link is returned. Several
// gateways can serve the same guild; they all point at the one canonical
// guild record.
func (s *Service) AddAssociation(ctx context.Context, actorID, gatewayID, guildID string, channelID *string, requestID string) (*Association, bool, Effects, error) {
	if !auth.ValidGuildID(guildID) {
		return nil, false, Effects{}, invalid("guild_id must be a numeric Discord ID")
	}
	if channelID != nil && !auth.ValidGuildID(*channelID) {
		return nil, false, Effects{}, invalid("channel_id must be a numeric Discord ID")
	}
	var (
		a       Association
		created bool
		eff     Effects
	)
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		eff = Effects{}
		var n int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM guilds WHERE guild_id = ?`, guildID).Scan(&n); err != nil {
			return fmt.Errorf("check guild: %w", err)
		}
		if n == 0 {
			return auth.ErrNotFound
		}
		var err error
		a, created, err = s.associateTx(ctx, tx, actorID, gatewayID, guildID, channelID, requestID, s.now().Unix())
		eff.addGateways(gatewayID)
		return err
	})
	if err != nil {
		return nil, false, Effects{}, err
	}
	return &a, created, eff, nil
}

// associateTx validates and inserts an association inside a transaction.
func (s *Service) associateTx(ctx context.Context, tx *sql.Tx, actorID, gatewayID, guildID string, channelID *string, requestID string, now int64) (Association, bool, error) {
	var status string
	err := tx.QueryRowContext(ctx, `SELECT status FROM gateways WHERE gateway_id = ?`, gatewayID).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && status != "ACTIVE") {
		return Association{}, false, invalid("unknown or revoked gateway")
	}
	if err != nil {
		return Association{}, false, fmt.Errorf("check gateway: %w", err)
	}
	if channelID != nil {
		var n int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM channels WHERE channel_id = ? AND guild_id = ?`, *channelID, guildID).Scan(&n); err != nil {
			return Association{}, false, fmt.Errorf("check channel: %w", err)
		}
		if n == 0 {
			return Association{}, false, invalid("channel is not registered in this guild")
		}
	}
	res, err := tx.ExecContext(ctx,
		`INSERT INTO gateway_associations (gateway_id, guild_id, channel_id, association_status, created_at)
		 VALUES (?, ?, ?, 'ACTIVE', ?) ON CONFLICT DO NOTHING`, gatewayID, guildID, channelID, now)
	if err != nil {
		return Association{}, false, fmt.Errorf("insert association: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return Association{}, false, err
	}
	a := Association{GatewayID: gatewayID, GuildID: guildID, ChannelID: channelID, CreatedAt: now}
	if n == 0 {
		// Already linked: return the stored record.
		var created int64
		if err := tx.QueryRowContext(ctx,
			`SELECT created_at FROM gateway_associations WHERE gateway_id = ? AND guild_id = ? AND channel_id IS ?`,
			gatewayID, guildID, channelID).Scan(&created); err != nil {
			return Association{}, false, fmt.Errorf("load association: %w", err)
		}
		a.CreatedAt = created
		return a, false, nil
	}
	meta := map[string]any{"gateway_id": gatewayID, "guild_id": guildID}
	if channelID != nil {
		meta["channel_id"] = *channelID
	}
	if err := s.audit(ctx, tx, actorID, "association.create", "guild", guildID, requestID, meta); err != nil {
		return Association{}, false, err
	}
	return a, true, nil
}

// ListAssociations returns every association of the guild.
func (s *Service) ListAssociations(ctx context.Context, guildID string) ([]Association, error) {
	rows, err := s.db.Reader.QueryContext(ctx,
		`SELECT gateway_id, guild_id, channel_id, created_at FROM gateway_associations
		 WHERE guild_id = ? AND association_status = 'ACTIVE' ORDER BY id`, guildID)
	if err != nil {
		return nil, fmt.Errorf("list associations: %w", err)
	}
	defer rows.Close()
	out := []Association{}
	for rows.Next() {
		var (
			a  Association
			ch sql.NullString
		)
		if err := rows.Scan(&a.GatewayID, &a.GuildID, &ch, &a.CreatedAt); err != nil {
			return nil, err
		}
		if ch.Valid {
			v := ch.String
			a.ChannelID = &v
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// RemoveAssociation unlinks a gateway from a guild (channelID nil) or one
// channel. Channels the gateway owned and no longer covers lose their lease
// immediately so another gateway can take over.
func (s *Service) RemoveAssociation(ctx context.Context, actorID, gatewayID, guildID string, channelID *string, requestID string) (Effects, error) {
	var eff Effects
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		eff = Effects{}
		now := s.now().Unix()
		res, err := tx.ExecContext(ctx,
			`DELETE FROM gateway_associations WHERE gateway_id = ? AND guild_id = ? AND channel_id IS ?`,
			gatewayID, guildID, channelID)
		if err != nil {
			return fmt.Errorf("delete association: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return auth.ErrNotFound
		}
		eff.addGateways(gatewayID)

		revoked, err := liveOwners(ctx, tx, `o.gateway_id = ? AND c.guild_id = ? AND NOT EXISTS (
			SELECT 1 FROM gateway_associations a
			WHERE a.gateway_id = o.gateway_id AND a.association_status = 'ACTIVE' AND a.guild_id = c.guild_id
			  AND (a.channel_id IS NULL OR a.channel_id = c.channel_id))`, now, gatewayID, guildID)
		if err != nil {
			return err
		}
		for i := range revoked {
			revoked[i].Reason = "association_removed"
		}
		if err := expireLeases(ctx, tx, revoked, now); err != nil {
			return err
		}
		eff.Revoked = revoked

		meta := map[string]any{"gateway_id": gatewayID, "guild_id": guildID}
		if channelID != nil {
			meta["channel_id"] = *channelID
		}
		return s.audit(ctx, tx, actorID, "association.delete", "guild", guildID, requestID, meta)
	})
	if err != nil {
		return Effects{}, err
	}
	return eff, nil
}

// GatewayCovers reports whether the gateway has an association that covers
// the guild (any association in it) or, when channelID is non-empty, that
// channel specifically.
func (s *Service) GatewayCovers(ctx context.Context, gatewayID, guildID, channelID string) (bool, error) {
	var n int
	err := s.db.Reader.QueryRowContext(ctx, `
		SELECT count(*) FROM gateway_associations
		WHERE gateway_id = ? AND guild_id = ? AND association_status = 'ACTIVE'
		  AND (? = '' OR channel_id IS NULL OR channel_id = ?)`, gatewayID, guildID, channelID, channelID).Scan(&n)
	if err != nil {
		return false, fmt.Errorf("check association: %w", err)
	}
	return n > 0, nil
}

// GatewayRenameGuild lets an associated gateway sync a guild's display name.
func (s *Service) GatewayRenameGuild(ctx context.Context, gatewayID, guildID, name, requestID string) (Effects, error) {
	ok, err := s.GatewayCovers(ctx, gatewayID, guildID, "")
	if err != nil {
		return Effects{}, err
	}
	if !ok {
		return Effects{}, auth.ErrForbidden
	}
	_, eff, err := s.UpdateGuild(ctx, "gateway:"+gatewayID, guildID, UpdateGuildInput{Name: &name}, requestID)
	return eff, err
}

// GatewayRenameChannel lets a gateway covering the channel sync its name.
func (s *Service) GatewayRenameChannel(ctx context.Context, gatewayID, channelID, name, requestID string) (Effects, error) {
	ch, err := s.GetChannel(ctx, channelID)
	if err != nil {
		return Effects{}, auth.ErrForbidden // do not reveal unknown channels
	}
	ok, err := s.GatewayCovers(ctx, gatewayID, ch.GuildID, channelID)
	if err != nil {
		return Effects{}, err
	}
	if !ok {
		return Effects{}, auth.ErrForbidden
	}
	_, eff, err := s.UpdateChannel(ctx, "gateway:"+gatewayID, channelID, UpdateChannelInput{Name: &name}, requestID)
	return eff, err
}
