package registry

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"

	"github.com/tyowk/siglobal/internal/auth"
)

// Channel is a registered Discord channel.
type Channel struct {
	ChannelID    string
	GuildID      string
	Name         string
	Status       string
	RegisteredAt int64
	UpdatedAt    int64

	// Participation controls. A channel with ReceiveEnabled
	// false can send but receives nothing; a channel that does not accept
	// attachments, embeds or stickers receives no message containing them.
	ReceiveEnabled    bool
	AcceptAttachments bool
	AcceptEmbeds      bool
	AcceptStickers    bool
}

const channelCols = `channel_id, guild_id, name, status, registered_at, updated_at,
	receive_enabled, accept_attachments, accept_embeds, accept_stickers`

func scanChannel(r interface{ Scan(...any) error }) (Channel, error) {
	var c Channel
	var recv, att, emb, stk int
	err := r.Scan(&c.ChannelID, &c.GuildID, &c.Name, &c.Status, &c.RegisteredAt, &c.UpdatedAt, &recv, &att, &emb, &stk)
	c.ReceiveEnabled, c.AcceptAttachments, c.AcceptEmbeds, c.AcceptStickers = recv == 1, att == 1, emb == 1, stk == 1
	return c, err
}

// CreateChannelInput registers a channel inside an already registered guild.
type CreateChannelInput struct {
	ChannelID string
	GuildID   string
	Name      string
}

// CreateChannel registers a channel. A channel ID is globally unique: it can
// be registered once, in one guild.
func (s *Service) CreateChannel(ctx context.Context, actorID string, in CreateChannelInput, requestID string) (*Channel, Effects, error) {
	if !auth.ValidGuildID(in.ChannelID) {
		return nil, Effects{}, invalid("channel_id must be a numeric Discord ID")
	}
	if !auth.ValidGuildID(in.GuildID) {
		return nil, Effects{}, invalid("guild_id must be a numeric Discord ID")
	}
	name, err := auth.ValidateName(in.Name)
	if err != nil {
		return nil, Effects{}, err
	}

	now := s.now().Unix()
	ch := &Channel{ChannelID: in.ChannelID, GuildID: in.GuildID, Name: name, Status: StatusActive, RegisteredAt: now, UpdatedAt: now,
		ReceiveEnabled: true, AcceptAttachments: true, AcceptEmbeds: true, AcceptStickers: true}
	var eff Effects
	err = s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		eff = Effects{}
		var n int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM guilds WHERE guild_id = ?`, ch.GuildID).Scan(&n); err != nil {
			return fmt.Errorf("check guild: %w", err)
		}
		if n == 0 {
			return invalid("guild is not registered")
		}
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM channels WHERE channel_id = ?`, ch.ChannelID).Scan(&n); err != nil {
			return fmt.Errorf("check channel: %w", err)
		}
		if n > 0 {
			return conflict("channel is already registered")
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO channels (channel_id, guild_id, name, status, registered_at, updated_at) VALUES (?, ?, ?, 'ACTIVE', ?, ?)`,
			ch.ChannelID, ch.GuildID, ch.Name, now, now); err != nil {
			return fmt.Errorf("insert channel: %w", err)
		}
		gws, err := channelGateways(ctx, tx, ch.GuildID, ch.ChannelID)
		if err != nil {
			return err
		}
		eff.addGateways(gws...)
		if err := systemEvent(ctx, tx, "ChannelRegistered", ch.ChannelID, map[string]any{"channel_id": ch.ChannelID, "guild_id": ch.GuildID}, now); err != nil {
			return err
		}
		return s.audit(ctx, tx, actorID, "channel.create", "channel", ch.ChannelID, requestID,
			map[string]any{"guild_id": ch.GuildID, "name": ch.Name})
	})
	if err != nil {
		return nil, Effects{}, err
	}
	s.changed()
	return ch, eff, nil
}

// GetChannel returns one channel.
func (s *Service) GetChannel(ctx context.Context, channelID string) (*Channel, error) {
	c, err := scanChannel(s.db.Reader.QueryRowContext(ctx, `SELECT `+channelCols+` FROM channels WHERE channel_id = ?`, channelID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, auth.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get channel: %w", err)
	}
	return &c, nil
}

// ListChannels returns one page, optionally limited to one guild.
func (s *Service) ListChannels(ctx context.Context, opts auth.ListOptions, scope Scope, guildID string) ([]Channel, int64, error) {
	filter, fargs := scope.guildFilter("guild_id")
	const cols = `SELECT id, ` + channelCols + ` FROM channels `
	q := cols + `WHERE id > ? AND (? = '' OR status = ?) AND (? = '' OR guild_id = ?)` + filter + ` ORDER BY id ASC LIMIT ?`
	after := opts.AfterID
	if opts.Desc {
		q = cols + `WHERE id < ? AND (? = '' OR status = ?) AND (? = '' OR guild_id = ?)` + filter + ` ORDER BY id DESC LIMIT ?`
		if after == 0 {
			after = math.MaxInt64
		}
	}
	args := append([]any{after, opts.Status, opts.Status, guildID, guildID}, fargs...)
	args = append(args, opts.Limit+1)
	rows, err := s.db.Reader.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list channels: %w", err)
	}
	defer rows.Close()
	var (
		out []Channel
		ids []int64
	)
	for rows.Next() {
		var (
			id                 int64
			recv, att, emb, st int
			c                  Channel
		)
		if err := rows.Scan(&id, &c.ChannelID, &c.GuildID, &c.Name, &c.Status, &c.RegisteredAt, &c.UpdatedAt, &recv, &att, &emb, &st); err != nil {
			return nil, 0, err
		}
		c.ReceiveEnabled, c.AcceptAttachments, c.AcceptEmbeds, c.AcceptStickers = recv == 1, att == 1, emb == 1, st == 1
		out, ids = append(out, c), append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	var next int64
	if len(out) > opts.Limit {
		out, ids = out[:opts.Limit], ids[:opts.Limit]
		next = ids[len(ids)-1]
	}
	return out, next, nil
}

// UpdateChannelInput changes a channel. Nil fields are left alone.
type UpdateChannelInput struct {
	Name   *string
	Status *string

	ReceiveEnabled    *bool
	AcceptAttachments *bool
	AcceptEmbeds      *bool
	AcceptStickers    *bool
}

func (in UpdateChannelInput) hasSettings() bool {
	return in.ReceiveEnabled != nil || in.AcceptAttachments != nil || in.AcceptEmbeds != nil || in.AcceptStickers != nil
}

// UpdateChannel renames, suspends or reinstates a channel. Suspending expires
// its ownership lease immediately. NEEDS_REPAIR is managed by the system and
// cannot be set or cleared here.
func (s *Service) UpdateChannel(ctx context.Context, actorID, channelID string, in UpdateChannelInput, requestID string) (*Channel, Effects, error) {
	if in.Name == nil && in.Status == nil && !in.hasSettings() {
		return nil, Effects{}, invalid("nothing to update")
	}
	var name string
	if in.Name != nil {
		var err error
		if name, err = auth.ValidateName(*in.Name); err != nil {
			return nil, Effects{}, err
		}
	}
	if in.Status != nil && !validStatus(*in.Status) {
		return nil, Effects{}, invalid("status must be ACTIVE or SUSPENDED")
	}

	var (
		out Channel
		eff Effects
	)
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		eff = Effects{}
		now := s.now().Unix()
		var err error
		out, err = scanChannel(tx.QueryRowContext(ctx, `SELECT `+channelCols+` FROM channels WHERE channel_id = ?`, channelID))
		if errors.Is(err, sql.ErrNoRows) {
			return auth.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("load channel: %w", err)
		}
		oldName, oldStatus, oldSettings := out.Name, out.Status, out
		if in.ReceiveEnabled != nil {
			out.ReceiveEnabled = *in.ReceiveEnabled
		}
		if in.AcceptAttachments != nil {
			out.AcceptAttachments = *in.AcceptAttachments
		}
		if in.AcceptEmbeds != nil {
			out.AcceptEmbeds = *in.AcceptEmbeds
		}
		if in.AcceptStickers != nil {
			out.AcceptStickers = *in.AcceptStickers
		}
		if in.Status != nil && *in.Status == StatusActive && oldStatus == StatusNeedsRepair {
			return invalid("channel needs repair and cannot be activated manually")
		}
		if in.Name != nil {
			out.Name = name
		}
		if in.Status != nil && !(oldStatus == StatusNeedsRepair && *in.Status == StatusActive) {
			out.Status = *in.Status
		}
		out.UpdatedAt = now
		if _, err := tx.ExecContext(ctx, `
			UPDATE channels SET name = ?, status = ?, receive_enabled = ?, accept_attachments = ?, accept_embeds = ?,
			       accept_stickers = ?, updated_at = ? WHERE channel_id = ?`,
			out.Name, out.Status, boolInt(out.ReceiveEnabled), boolInt(out.AcceptAttachments), boolInt(out.AcceptEmbeds),
			boolInt(out.AcceptStickers), now, channelID); err != nil {
			return fmt.Errorf("update channel: %w", err)
		}
		if out.ReceiveEnabled != oldSettings.ReceiveEnabled || out.AcceptAttachments != oldSettings.AcceptAttachments ||
			out.AcceptEmbeds != oldSettings.AcceptEmbeds || out.AcceptStickers != oldSettings.AcceptStickers {
			if err := s.audit(ctx, tx, actorID, "channel.settings", "channel", channelID, requestID, map[string]any{
				"receive_enabled": out.ReceiveEnabled, "accept_attachments": out.AcceptAttachments,
				"accept_embeds": out.AcceptEmbeds, "accept_stickers": out.AcceptStickers,
			}); err != nil {
				return err
			}
		}
		gws, err := channelGateways(ctx, tx, out.GuildID, channelID)
		if err != nil {
			return err
		}
		eff.addGateways(gws...)

		if out.Name != oldName {
			if err := s.audit(ctx, tx, actorID, "channel.update", "channel", channelID, requestID,
				map[string]any{"name_from": oldName, "name_to": out.Name}); err != nil {
				return err
			}
		}
		if out.Status != oldStatus {
			action, event := "channel.unsuspend", "ChannelReinstated"
			if out.Status == StatusSuspended {
				action, event = "channel.suspend", "ChannelSuspended"
				revoked, err := liveOwners(ctx, tx, `c.channel_id = ?`, now, channelID)
				if err != nil {
					return err
				}
				for i := range revoked {
					revoked[i].Reason = "channel_suspended"
				}
				if err := expireLeases(ctx, tx, revoked, now); err != nil {
					return err
				}
				eff.Revoked = revoked
			}
			if err := systemEvent(ctx, tx, event, channelID, map[string]any{"channel_id": channelID, "guild_id": out.GuildID}, now); err != nil {
				return err
			}
			if err := s.audit(ctx, tx, actorID, action, "channel", channelID, requestID, nil); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, Effects{}, err
	}
	s.changed()
	return &out, eff, nil
}

// DeleteChannel removes a channel with its webhooks, ownership and
// per-channel associations.
func (s *Service) DeleteChannel(ctx context.Context, actorID, channelID, requestID string) (Effects, error) {
	var eff Effects
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		eff = Effects{}
		now := s.now().Unix()
		var guildID string
		err := tx.QueryRowContext(ctx, `SELECT guild_id FROM channels WHERE channel_id = ?`, channelID).Scan(&guildID)
		if errors.Is(err, sql.ErrNoRows) {
			return auth.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("load channel: %w", err)
		}
		gws, err := channelGateways(ctx, tx, guildID, channelID)
		if err != nil {
			return err
		}
		eff.addGateways(gws...)
		revoked, err := liveOwners(ctx, tx, `c.channel_id = ?`, now, channelID)
		if err != nil {
			return err
		}
		for i := range revoked {
			revoked[i].Reason = "channel_removed"
		}
		eff.Revoked = revoked
		if _, err := tx.ExecContext(ctx, `DELETE FROM channels WHERE channel_id = ?`, channelID); err != nil {
			return fmt.Errorf("delete channel: %w", err)
		}
		return s.audit(ctx, tx, actorID, "channel.delete", "channel", channelID, requestID, map[string]any{"guild_id": guildID})
	})
	if err != nil {
		return Effects{}, err
	}
	s.changed()
	return eff, nil
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
