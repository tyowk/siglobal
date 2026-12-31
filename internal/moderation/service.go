// Package moderation owns global bans, guild restrictions and their audit
// history.
package moderation

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/tyowk/siglobal/internal/audit"
	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
)

const maxExpiry = 10 * 365 * 24 * time.Hour
const (
	defaultProfileCacheTTL   = 30 * time.Second
	defaultProfileCacheLimit = 10000
)

// Ban is one global user-ban record.
type Ban struct {
	ID            int64
	UserID        string
	Reason        string
	ModeratorID   string
	InternalNotes *string
	CreatedAt     int64
	ExpiresAt     *int64
	RevokedAt     *int64
	Status        string
}

// User is the globally stored profile for a Discord user.
type User struct {
	ID         string
	Username   string
	GlobalName *string
	AvatarURL  *string
	Bot        bool
	FirstSeen  int64
	LastSeen   int64
}

// Restriction is a guild-specific participation restriction.
type Restriction struct {
	ID        int64
	UserID    string
	GuildID   string
	ChannelID string
	ActorID   string
	Reason    string
	CreatedAt int64
	ExpiresAt *int64
	RevokedAt *int64
	Status    string
}

// Service manages moderation state and append-only history.
type Service struct {
	db          *database.DB
	now         func() time.Time
	onBanChange func(string)
	cacheMu     sync.Mutex
	profileTTL  time.Duration
	profileMax  int
	profiles    map[string]cachedProfile
}

// New creates a moderation service.
func New(db *database.DB) *Service {
	return &Service{db: db, now: time.Now, profileTTL: defaultProfileCacheTTL,
		profileMax: defaultProfileCacheLimit, profiles: make(map[string]cachedProfile)}
}

type cachedProfile struct {
	user      User
	expiresAt time.Time
}

// SetProfileCacheMaxEntries bounds cached user profiles.
func (s *Service) SetProfileCacheMaxEntries(n int) {
	if n < 1 {
		return
	}
	s.cacheMu.Lock()
	s.profileMax = n
	clear(s.profiles)
	s.cacheMu.Unlock()
}

// InvalidateUser removes a cached profile after an accepted message updates it.
func (s *Service) InvalidateUser(userID string) {
	s.cacheMu.Lock()
	delete(s.profiles, userID)
	s.cacheMu.Unlock()
}

// SetClock replaces the clock for deterministic tests.
func (s *Service) SetClock(now func() time.Time) { s.now = now }

// SetOnBanChange registers the cache invalidation callback for ban mutations.
func (s *Service) SetOnBanChange(fn func(string)) { s.onBanChange = fn }

// GuildForChannel resolves the authorization scope for a registered channel.
func (s *Service) GuildForChannel(ctx context.Context, channelID string) (string, error) {
	if !auth.ValidGuildID(channelID) {
		return "", invalid("channel_id must be a numeric Discord ID")
	}
	var guildID string
	err := s.db.Reader.QueryRowContext(ctx, `SELECT guild_id FROM channels WHERE channel_id = ?`, channelID).Scan(&guildID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", auth.ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("load channel guild: %w", err)
	}
	return guildID, nil
}

// BanUser creates a global ban atomically with moderation and audit records.
func (s *Service) BanUser(ctx context.Context, actor, userID, reason, notes string, expiresAt *int64, requestID string) (*Ban, error) {
	now := s.now().UTC()
	if !auth.ValidGuildID(userID) {
		return nil, invalid("user_id must be a numeric Discord ID")
	}
	reason = strings.TrimSpace(reason)
	notes = strings.TrimSpace(notes)
	if reason == "" || utf8.RuneCountInString(reason) > 500 {
		return nil, invalid("reason must be 1-500 characters")
	}
	if utf8.RuneCountInString(notes) > 1000 {
		return nil, invalid("internal_notes must be at most 1000 characters")
	}
	if expiresAt != nil && (*expiresAt <= now.Unix() || time.Unix(*expiresAt, 0).After(now.Add(maxExpiry))) {
		return nil, invalid("expires_at must be in the future and within 10 years")
	}

	ban := &Ban{
		UserID: userID, Reason: reason, ModeratorID: actor, CreatedAt: now.Unix(),
		Status: "ACTIVE", ExpiresAt: expiresAt,
	}
	if notes != "" {
		ban.InternalNotes = &notes
	}
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `
			UPDATE user_bans SET status = 'EXPIRED'
			WHERE discord_user_id = ? AND status = 'ACTIVE' AND expires_at IS NOT NULL AND expires_at <= ?`,
			userID, now.Unix()); err != nil {
			return fmt.Errorf("expire previous user bans: %w", err)
		}
		res, err := tx.ExecContext(ctx, `
			INSERT INTO user_bans (discord_user_id, reason, moderator_id, internal_notes, created_at, expires_at, status)
			VALUES (?, ?, ?, NULLIF(?, ''), ?, ?, 'ACTIVE')`,
			userID, reason, actor, notes, now.Unix(), nullableInt(expiresAt))
		if err != nil {
			if strings.Contains(strings.ToLower(err.Error()), "unique") {
				return &auth.ConflictError{Message: "user already has an active global ban"}
			}
			return fmt.Errorf("insert global ban: %w", err)
		}
		ban.ID, err = res.LastInsertId()
		if err != nil {
			return fmt.Errorf("read global ban id: %w", err)
		}
		if err := moderationLog(ctx, tx, actor, "USER_BAN", "user", userID, reason, now.Unix()); err != nil {
			return err
		}
		if err := audit.Write(ctx, tx, audit.Entry{
			ActorID: actor, Action: "user.ban", ResourceType: "user", ResourceID: userID,
			RequestID: requestID, Result: audit.ResultSuccess, At: now,
			Metadata: map[string]any{"ban_id": ban.ID, "expires_at": expiresAt},
		}); err != nil {
			return fmt.Errorf("audit global ban: %w", err)
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO system_events (event_type, resource_id, payload_json, created_at) VALUES ('UserBanned', ?, '{}', ?)`, userID, now.Unix())
		return err
	})
	if err != nil {
		return nil, err
	}
	if s.onBanChange != nil {
		s.onBanChange(userID)
	}
	return ban, nil
}

// UnbanUser revokes the active global ban and records the administrative
// action in the same transaction.
func (s *Service) UnbanUser(ctx context.Context, actor, userID, requestID string) error {
	if !auth.ValidGuildID(userID) {
		return invalid("user_id must be a numeric Discord ID")
	}
	now := s.now().UTC()
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `
			UPDATE user_bans SET status = 'REVOKED', revoked_at = ?
			WHERE discord_user_id = ? AND status = 'ACTIVE' AND (expires_at IS NULL OR expires_at > ?)`,
			now.Unix(), userID, now.Unix())
		if err != nil {
			return fmt.Errorf("revoke global ban: %w", err)
		}
		count, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if count == 0 {
			return auth.ErrNotFound
		}
		if err := moderationLog(ctx, tx, actor, "USER_UNBAN", "user", userID, "", now.Unix()); err != nil {
			return err
		}
		if err := audit.Write(ctx, tx, audit.Entry{
			ActorID: actor, Action: "user.unban", ResourceType: "user", ResourceID: userID,
			RequestID: requestID, Result: audit.ResultSuccess, At: now,
		}); err != nil {
			return fmt.Errorf("audit global unban: %w", err)
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO system_events (event_type, resource_id, payload_json, created_at) VALUES ('UserUnbanned', ?, '{}', ?)`, userID, now.Unix())
		return err
	})
	if err != nil {
		return err
	}
	if s.onBanChange != nil {
		s.onBanChange(userID)
	}
	return nil
}

// GetUser returns a stored profile or not-found when the user has not
// participated in the network.
func (s *Service) GetUser(ctx context.Context, userID string) (*User, error) {
	if !auth.ValidGuildID(userID) {
		return nil, invalid("user_id must be a numeric Discord ID")
	}
	now := s.now()
	s.cacheMu.Lock()
	if entry, ok := s.profiles[userID]; ok {
		if now.Before(entry.expiresAt) {
			user := cloneUser(entry.user)
			s.cacheMu.Unlock()
			return &user, nil
		}
		delete(s.profiles, userID)
	}
	s.cacheMu.Unlock()
	var (
		u       User
		name    sql.NullString
		avatar  sql.NullString
		botFlag int
	)
	err := s.db.Reader.QueryRowContext(ctx, `
		SELECT discord_user_id, username, global_name, avatar_url, bot, first_seen_at, last_seen_at
		FROM users WHERE discord_user_id = ?`, userID).
		Scan(&u.ID, &u.Username, &name, &avatar, &botFlag, &u.FirstSeen, &u.LastSeen)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, auth.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get user: %w", err)
	}
	if name.Valid {
		u.GlobalName = &name.String
	}
	if avatar.Valid {
		u.AvatarURL = &avatar.String
	}
	u.Bot = botFlag == 1
	s.cacheMu.Lock()
	if len(s.profiles) >= s.profileMax {
		clear(s.profiles)
	}
	s.profiles[userID] = cachedProfile{user: cloneUser(u), expiresAt: now.Add(s.profileTTL)}
	s.cacheMu.Unlock()
	return &u, nil
}

func cloneUser(u User) User {
	if u.GlobalName != nil {
		value := *u.GlobalName
		u.GlobalName = &value
	}
	if u.AvatarURL != nil {
		value := *u.AvatarURL
		u.AvatarURL = &value
	}
	return u
}

// ListBans returns one cursor-paginated page for a user.
func (s *Service) ListBans(ctx context.Context, userID string, opts auth.ListOptions) ([]Ban, int64, error) {
	if !auth.ValidGuildID(userID) {
		return nil, 0, invalid("user_id must be a numeric Discord ID")
	}
	if opts.Limit < 1 || opts.Limit > 100 || opts.AfterID < 0 {
		return nil, 0, invalid("invalid pagination options")
	}
	op, direction := ">", "ASC"
	cursor := opts.AfterID
	if opts.Desc {
		op, direction = "<", "DESC"
		if cursor == 0 {
			cursor = int64(^uint64(0) >> 1)
		}
	}
	rows, err := s.db.Reader.QueryContext(ctx, `
		SELECT id, discord_user_id, reason, moderator_id, internal_notes, created_at, expires_at, revoked_at, status
		FROM user_bans
		WHERE id `+op+` ? AND discord_user_id = ? AND (? = '' OR status = ?)
		ORDER BY id `+direction+` LIMIT ?`, cursor, userID, opts.Status, opts.Status, opts.Limit+1)
	if err != nil {
		return nil, 0, fmt.Errorf("list user bans: %w", err)
	}
	defer rows.Close()
	var out []Ban
	var next int64
	for rows.Next() {
		var b Ban
		var notes sql.NullString
		var expires, revoked sql.NullInt64
		if err := rows.Scan(&b.ID, &b.UserID, &b.Reason, &b.ModeratorID, &notes, &b.CreatedAt, &expires, &revoked, &b.Status); err != nil {
			return nil, 0, err
		}
		if notes.Valid {
			b.InternalNotes = &notes.String
		}
		if expires.Valid {
			b.ExpiresAt = &expires.Int64
		}
		if revoked.Valid {
			b.RevokedAt = &revoked.Int64
		}
		out = append(out, b)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	if len(out) > opts.Limit {
		out = out[:opts.Limit]
		next = out[len(out)-1].ID
	}
	return out, next, nil
}

// RestrictUser limits a user's participation to a single guild.
func (s *Service) RestrictUser(ctx context.Context, actor, userID, guildID, reason string, expiresAt *int64, requestID string) (*Restriction, error) {
	now := s.now().UTC()
	if !auth.ValidGuildID(userID) || !auth.ValidGuildID(guildID) {
		return nil, invalid("user_id and guild_id must be numeric Discord IDs")
	}
	reason = strings.TrimSpace(reason)
	if reason == "" || utf8.RuneCountInString(reason) > 500 {
		return nil, invalid("reason must be 1-500 characters")
	}
	if expiresAt != nil && (*expiresAt <= now.Unix() || time.Unix(*expiresAt, 0).After(now.Add(maxExpiry))) {
		return nil, invalid("expires_at must be in the future and within 10 years")
	}
	r := &Restriction{UserID: userID, GuildID: guildID, ActorID: actor, Reason: reason, CreatedAt: now.Unix(), ExpiresAt: expiresAt, Status: "ACTIVE"}
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `
			INSERT INTO guild_user_restrictions (discord_user_id, guild_id, actor_id, reason, created_at, expires_at, status)
			VALUES (?, ?, ?, ?, ?, ?, 'ACTIVE')`, userID, guildID, actor, reason, now.Unix(), nullableInt(expiresAt))
		if err != nil {
			if strings.Contains(strings.ToLower(err.Error()), "unique") {
				return &auth.ConflictError{Message: "user already has an active guild restriction"}
			}
			return fmt.Errorf("insert guild restriction: %w", err)
		}
		r.ID, err = res.LastInsertId()
		if err != nil {
			return err
		}
		if err := moderationLog(ctx, tx, actor, "USER_RESTRICT", "guild_user", userID, reason, now.Unix()); err != nil {
			return err
		}
		return audit.Write(ctx, tx, audit.Entry{
			ActorID: actor, Action: "user.restrict", ResourceType: "guild_user", ResourceID: userID,
			RequestID: requestID, Result: audit.ResultSuccess, At: now, Metadata: map[string]any{"guild_id": guildID, "expires_at": expiresAt},
		})
	})
	if err != nil {
		return nil, err
	}
	return r, nil
}

// UnrestrictUser revokes one active guild-specific restriction.
func (s *Service) UnrestrictUser(ctx context.Context, actor, userID, guildID, requestID string) error {
	if !auth.ValidGuildID(userID) || !auth.ValidGuildID(guildID) {
		return invalid("user_id and guild_id must be numeric Discord IDs")
	}
	now := s.now().UTC()
	return s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `
			UPDATE guild_user_restrictions SET status = 'REVOKED', revoked_at = ?
			WHERE discord_user_id = ? AND guild_id = ? AND status = 'ACTIVE'`, now.Unix(), userID, guildID)
		if err != nil {
			return fmt.Errorf("revoke guild restriction: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return auth.ErrNotFound
		}
		if err := moderationLog(ctx, tx, actor, "USER_UNRESTRICT", "guild_user", userID, "", now.Unix()); err != nil {
			return err
		}
		return audit.Write(ctx, tx, audit.Entry{
			ActorID: actor, Action: "user.unrestrict", ResourceType: "guild_user", ResourceID: userID,
			RequestID: requestID, Result: audit.ResultSuccess, At: now, Metadata: map[string]any{"guild_id": guildID},
		})
	})
}

// RestrictChannelUser limits a user's participation to one channel.
func (s *Service) RestrictChannelUser(ctx context.Context, actor, userID, channelID, reason string, expiresAt *int64, requestID string) (*Restriction, error) {
	now := s.now().UTC()
	if !auth.ValidGuildID(userID) || !auth.ValidGuildID(channelID) {
		return nil, invalid("user_id and channel_id must be numeric Discord IDs")
	}
	reason = strings.TrimSpace(reason)
	if reason == "" || utf8.RuneCountInString(reason) > 500 {
		return nil, invalid("reason must be 1-500 characters")
	}
	if expiresAt != nil && (*expiresAt <= now.Unix() || time.Unix(*expiresAt, 0).After(now.Add(maxExpiry))) {
		return nil, invalid("expires_at must be in the future and within 10 years")
	}
	var guildID string
	err := s.db.Reader.QueryRowContext(ctx, `SELECT guild_id FROM channels WHERE channel_id = ?`, channelID).Scan(&guildID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, auth.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("load restriction channel: %w", err)
	}
	r := &Restriction{
		UserID: userID, GuildID: guildID, ChannelID: channelID, ActorID: actor,
		Reason: reason, CreatedAt: now.Unix(), ExpiresAt: expiresAt, Status: "ACTIVE",
	}
	err = s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `
			INSERT INTO channel_user_restrictions (discord_user_id, guild_id, channel_id, actor_id, reason, created_at, expires_at, status)
			VALUES (?, ?, ?, ?, ?, ?, ?, 'ACTIVE')`,
			userID, guildID, channelID, actor, reason, now.Unix(), nullableInt(expiresAt))
		if err != nil {
			if strings.Contains(strings.ToLower(err.Error()), "unique") {
				return &auth.ConflictError{Message: "user already has an active channel restriction"}
			}
			return fmt.Errorf("insert channel restriction: %w", err)
		}
		r.ID, err = res.LastInsertId()
		if err != nil {
			return err
		}
		if err := moderationLog(ctx, tx, actor, "USER_RESTRICT_CHANNEL", "channel_user", userID, reason, now.Unix()); err != nil {
			return err
		}
		return audit.Write(ctx, tx, audit.Entry{
			ActorID: actor, Action: "user.restrict_channel", ResourceType: "channel_user", ResourceID: userID,
			RequestID: requestID, Result: audit.ResultSuccess, At: now,
			Metadata: map[string]any{"guild_id": guildID, "channel_id": channelID, "expires_at": expiresAt},
		})
	})
	if err != nil {
		return nil, err
	}
	return r, nil
}

// UnrestrictChannelUser revokes one active channel-specific restriction.
func (s *Service) UnrestrictChannelUser(ctx context.Context, actor, userID, channelID, requestID string) error {
	if !auth.ValidGuildID(userID) || !auth.ValidGuildID(channelID) {
		return invalid("user_id and channel_id must be numeric Discord IDs")
	}
	now := s.now().UTC()
	return s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `
			UPDATE channel_user_restrictions SET status = 'REVOKED', revoked_at = ?
			WHERE discord_user_id = ? AND channel_id = ? AND status = 'ACTIVE'`, now.Unix(), userID, channelID)
		if err != nil {
			return fmt.Errorf("revoke channel restriction: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return auth.ErrNotFound
		}
		if err := moderationLog(ctx, tx, actor, "USER_UNRESTRICT_CHANNEL", "channel_user", userID, "", now.Unix()); err != nil {
			return err
		}
		return audit.Write(ctx, tx, audit.Entry{
			ActorID: actor, Action: "user.unrestrict_channel", ResourceType: "channel_user", ResourceID: userID,
			RequestID: requestID, Result: audit.ResultSuccess, At: now, Metadata: map[string]any{"channel_id": channelID},
		})
	})
}

func invalid(message string) error { return &auth.InvalidInputError{Message: message} }

func nullableInt(v *int64) any {
	if v == nil {
		return nil
	}
	return *v
}

func moderationLog(ctx context.Context, tx *sql.Tx, actor, action, targetType, targetID, reason string, now int64) error {
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO moderation_logs (actor_id, action, target_type, target_id, reason, created_at)
		VALUES (?, ?, ?, ?, NULLIF(?, ''), ?)`, actor, action, targetType, targetID, reason, now); err != nil {
		return fmt.Errorf("write moderation history: %w", err)
	}
	return nil
}
