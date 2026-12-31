package registry

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"

	"github.com/tyowk/siglobal/internal/auth"
)

// Guild is a registered Discord server.
type Guild struct {
	GuildID   string
	Name      string
	Status    string
	CreatedAt int64
	UpdatedAt int64
}

// CreateGuildInput registers a guild. GatewayIDs optionally associates
// gateways in the same step.
type CreateGuildInput struct {
	GuildID    string
	Name       string
	GatewayIDs []string
}

// CreateGuild registers a guild. Registering an ID that already exists is a
// conflict, never a second record.
func (s *Service) CreateGuild(ctx context.Context, actorID string, in CreateGuildInput, requestID string) (*Guild, Effects, error) {
	if !auth.ValidGuildID(in.GuildID) {
		return nil, Effects{}, invalid("guild_id must be a numeric Discord ID")
	}
	name, err := auth.ValidateName(in.Name)
	if err != nil {
		return nil, Effects{}, err
	}
	if len(in.GatewayIDs) > 16 {
		return nil, Effects{}, invalid("at most 16 gateways can be associated at registration")
	}

	now := s.now().Unix()
	g := &Guild{GuildID: in.GuildID, Name: name, Status: StatusActive, CreatedAt: now, UpdatedAt: now}
	var eff Effects
	err = s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		eff = Effects{}
		var exists int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM guilds WHERE guild_id = ?`, g.GuildID).Scan(&exists); err != nil {
			return fmt.Errorf("check guild: %w", err)
		}
		if exists > 0 {
			return conflict("guild is already registered")
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO guilds (guild_id, name, status, created_at, updated_at) VALUES (?, ?, 'ACTIVE', ?, ?)`,
			g.GuildID, g.Name, now, now); err != nil {
			return fmt.Errorf("insert guild: %w", err)
		}
		for _, gw := range in.GatewayIDs {
			if _, _, err := s.associateTx(ctx, tx, actorID, gw, g.GuildID, nil, requestID, now); err != nil {
				return err
			}
			eff.addGateways(gw)
		}
		if err := systemEvent(ctx, tx, "GuildRegistered", g.GuildID, map[string]any{"guild_id": g.GuildID}, now); err != nil {
			return err
		}
		return s.audit(ctx, tx, actorID, "guild.create", "guild", g.GuildID, requestID,
			map[string]any{"name": g.Name, "gateways": len(in.GatewayIDs)})
	})
	if err != nil {
		return nil, Effects{}, err
	}
	s.changed()
	return g, eff, nil
}

// GetGuild returns one guild.
func (s *Service) GetGuild(ctx context.Context, guildID string) (*Guild, error) {
	var g Guild
	err := s.db.Reader.QueryRowContext(ctx,
		`SELECT guild_id, name, status, created_at, updated_at FROM guilds WHERE guild_id = ?`, guildID).
		Scan(&g.GuildID, &g.Name, &g.Status, &g.CreatedAt, &g.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, auth.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get guild: %w", err)
	}
	return &g, nil
}

// ListGuilds returns one page. The cursor is the internal row ID, returned as
// next (0 when there is no further page).
func (s *Service) ListGuilds(ctx context.Context, opts auth.ListOptions, scope Scope) ([]Guild, int64, error) {
	filter, fargs := scope.guildFilter("guild_id")
	q := `SELECT id, guild_id, name, status, created_at, updated_at FROM guilds WHERE id > ? AND (? = '' OR status = ?)` +
		filter + ` ORDER BY id ASC LIMIT ?`
	after := opts.AfterID
	if opts.Desc {
		q = `SELECT id, guild_id, name, status, created_at, updated_at FROM guilds WHERE id < ? AND (? = '' OR status = ?)` +
			filter + ` ORDER BY id DESC LIMIT ?`
		if after == 0 {
			after = math.MaxInt64
		}
	}
	args := append([]any{after, opts.Status, opts.Status}, fargs...)
	args = append(args, opts.Limit+1)
	rows, err := s.db.Reader.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list guilds: %w", err)
	}
	defer rows.Close()
	var (
		out []Guild
		ids []int64
	)
	for rows.Next() {
		var g Guild
		var id int64
		if err := rows.Scan(&id, &g.GuildID, &g.Name, &g.Status, &g.CreatedAt, &g.UpdatedAt); err != nil {
			return nil, 0, err
		}
		out, ids = append(out, g), append(ids, id)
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

// UpdateGuildInput changes a guild. Nil fields are left alone.
type UpdateGuildInput struct {
	Name   *string
	Status *string
}

// UpdateGuild renames a guild or suspends/reinstates it. Suspending expires
// the ownership leases of every channel in the guild immediately.
func (s *Service) UpdateGuild(ctx context.Context, actorID, guildID string, in UpdateGuildInput, requestID string) (*Guild, Effects, error) {
	if in.Name == nil && in.Status == nil {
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
		out Guild
		eff Effects
	)
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		eff = Effects{}
		now := s.now().Unix()
		err := tx.QueryRowContext(ctx,
			`SELECT guild_id, name, status, created_at, updated_at FROM guilds WHERE guild_id = ?`, guildID).
			Scan(&out.GuildID, &out.Name, &out.Status, &out.CreatedAt, &out.UpdatedAt)
		if errors.Is(err, sql.ErrNoRows) {
			return auth.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("load guild: %w", err)
		}
		oldName, oldStatus := out.Name, out.Status
		if in.Name != nil {
			out.Name = name
		}
		if in.Status != nil {
			out.Status = *in.Status
		}
		out.UpdatedAt = now
		if _, err := tx.ExecContext(ctx, `UPDATE guilds SET name = ?, status = ?, updated_at = ? WHERE guild_id = ?`,
			out.Name, out.Status, now, guildID); err != nil {
			return fmt.Errorf("update guild: %w", err)
		}

		gws, err := guildGateways(ctx, tx, guildID)
		if err != nil {
			return err
		}
		eff.addGateways(gws...)

		if out.Name != oldName {
			if err := s.audit(ctx, tx, actorID, "guild.update", "guild", guildID, requestID,
				map[string]any{"name_from": oldName, "name_to": out.Name}); err != nil {
				return err
			}
		}
		if out.Status != oldStatus {
			action, event := "guild.unsuspend", "GuildReinstated"
			if out.Status == StatusSuspended {
				action, event = "guild.suspend", "GuildSuspended"
				revoked, err := liveOwners(ctx, tx, `c.guild_id = ?`, now, guildID)
				if err != nil {
					return err
				}
				for i := range revoked {
					revoked[i].Reason = "guild_suspended"
				}
				if err := expireLeases(ctx, tx, revoked, now); err != nil {
					return err
				}
				eff.Revoked = revoked
			}
			if err := systemEvent(ctx, tx, event, guildID, map[string]any{"guild_id": guildID}, now); err != nil {
				return err
			}
			if err := s.audit(ctx, tx, actorID, action, "guild", guildID, requestID, nil); err != nil {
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

// DeleteGuild removes the guild with its channels, webhooks, ownership and
// associations. Already accepted messages and deliveries are kept; delivery
// workers skip destinations that are no longer registered.
func (s *Service) DeleteGuild(ctx context.Context, actorID, guildID, requestID string) (Effects, error) {
	var eff Effects
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		eff = Effects{}
		now := s.now().Unix()
		var n int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM guilds WHERE guild_id = ?`, guildID).Scan(&n); err != nil {
			return fmt.Errorf("check guild: %w", err)
		}
		if n == 0 {
			return auth.ErrNotFound
		}
		gws, err := guildGateways(ctx, tx, guildID)
		if err != nil {
			return err
		}
		eff.addGateways(gws...)
		revoked, err := liveOwners(ctx, tx, `c.guild_id = ?`, now, guildID)
		if err != nil {
			return err
		}
		for i := range revoked {
			revoked[i].Reason = "guild_removed"
		}
		eff.Revoked = revoked
		if _, err := tx.ExecContext(ctx, `DELETE FROM guilds WHERE guild_id = ?`, guildID); err != nil {
			return fmt.Errorf("delete guild: %w", err)
		}
		return s.audit(ctx, tx, actorID, "guild.delete", "guild", guildID, requestID, nil)
	})
	if err != nil {
		return Effects{}, err
	}
	s.changed()
	return eff, nil
}
