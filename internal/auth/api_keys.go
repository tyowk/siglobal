package auth

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/tyowk/siglobal/internal/audit"
)

const (
	maxGrantsPerKey = 64
	maxKeyLifetime  = 10 * 365 * 24 * 3600 // seconds
)

// APIKey is key metadata. It never includes the key itself.
type APIKey struct {
	ID          int64
	Name        string
	OwnerID     string
	Status      string
	CreatedAt   int64
	ExpiresAt   *int64
	LastUsedAt  *int64
	RevokedAt   *int64
	Permissions []Grant
}

// CreateAPIKeyInput describes a new key.
type CreateAPIKeyInput struct {
	Name      string
	Grants    []Grant
	ExpiresAt *int64 // Unix seconds, optional
}

// UpdateAPIKeyInput contains the API-key fields that can be changed in place.
type UpdateAPIKeyInput struct {
	Name   *string
	Grants *[]Grant
}

// CreateAPIKey creates a permanent API key and returns its plaintext exactly
// once; only a hash is stored. The actor can only grant permissions they hold
// themselves, in the same or a narrower scope.
func (s *Service) CreateAPIKey(ctx context.Context, actor *Principal, in CreateAPIKeyInput, requestID string) (*APIKey, string, error) {
	name, err := ValidateName(in.Name)
	if err != nil {
		return nil, "", err
	}
	grants, err := normalizeGrants(in.Grants)
	if err != nil {
		return nil, "", err
	}
	now := s.now().Unix()
	if in.ExpiresAt != nil && (*in.ExpiresAt <= now || *in.ExpiresAt > now+maxKeyLifetime) {
		return nil, "", invalid("expires_at must be in the future and within 10 years")
	}

	for _, g := range grants {
		scope := ""
		if g.GuildScope != nil {
			scope = *g.GuildScope
		}
		if !actor.Can(g.Permission, scope) {
			s.auditFailure(ctx, actor, "apikey.create", "apikey", "", requestID, "escalation_denied")
			return nil, "", ErrForbidden
		}
	}

	token, err := randomToken(RESTAPIKeyPrefix)
	if err != nil {
		return nil, "", err
	}
	key := &APIKey{
		Name:        name,
		OwnerID:     actor.OwnerID,
		Status:      "ACTIVE",
		CreatedAt:   now,
		ExpiresAt:   in.ExpiresAt,
		Permissions: grants,
	}

	err = s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx,
			`INSERT INTO api_keys (key_hash, name, owner_id, status, created_at, expires_at) VALUES (?, ?, ?, 'ACTIVE', ?, ?)`,
			HashToken(token), key.Name, key.OwnerID, now, in.ExpiresAt)
		if err != nil {
			return fmt.Errorf("insert api key: %w", err)
		}
		if key.ID, err = res.LastInsertId(); err != nil {
			return fmt.Errorf("read api key id: %w", err)
		}
		for _, g := range grants {
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO api_key_permissions (api_key_id, permission, guild_scope) VALUES (?, ?, ?)`,
				key.ID, string(g.Permission), g.GuildScope); err != nil {
				return fmt.Errorf("insert api key permission: %w", err)
			}
		}
		perms := make([]string, len(grants))
		for i, g := range grants {
			perms[i] = string(g.Permission)
			if g.GuildScope != nil {
				perms[i] += "@" + *g.GuildScope
			}
		}
		return audit.Write(ctx, tx, audit.Entry{
			ActorID: actor.ActorID(), Action: "apikey.create", ResourceType: "apikey",
			ResourceID: fmt.Sprint(key.ID), RequestID: requestID, Result: audit.ResultSuccess, At: s.now(),
			Metadata: map[string]any{"name": key.Name, "permissions": perms, "expires_at": in.ExpiresAt},
		})
	})
	if err != nil {
		return nil, "", err
	}
	return key, token, nil
}

// normalizeGrants validates, scope-checks and de-duplicates grants.
func normalizeGrants(in []Grant) ([]Grant, error) {
	if len(in) == 0 {
		return nil, invalid("at least one permission is required")
	}
	if len(in) > maxGrantsPerKey {
		return nil, invalid("at most %d permissions are allowed", maxGrantsPerKey)
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]Grant, 0, len(in))
	for _, g := range in {
		p, ok := ParsePermission(string(g.Permission))
		if !ok {
			return nil, invalid("unknown permission %q", clipString(string(g.Permission)))
		}
		id := string(p)
		if g.GuildScope != nil {
			if !p.Scopable() {
				return nil, invalid("permission %q cannot be limited to a guild", string(p))
			}
			if !ValidGuildID(*g.GuildScope) {
				return nil, invalid("guild_scope must be a numeric Discord ID")
			}
			id += "@" + *g.GuildScope
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		ng := Grant{Permission: p}
		if g.GuildScope != nil {
			sc := *g.GuildScope
			ng.GuildScope = &sc
		}
		out = append(out, ng)
	}
	return out, nil
}

func clipString(s string) string {
	if len(s) > 40 {
		return s[:40] + "..."
	}
	return s
}

// ListOptions controls cursor pagination over integer IDs.
type ListOptions struct {
	Limit   int   // page size; the caller bounds it
	AfterID int64 // exclusive cursor; 0 starts from the beginning
	Desc    bool
	Status  string // optional filter
}

// ListAPIKeys returns one page of keys and the cursor for the next page (0 when
// there is none).
func (s *Service) ListAPIKeys(ctx context.Context, opts ListOptions) ([]APIKey, int64, error) {
	const cols = `SELECT id, name, owner_id, status, created_at, expires_at, last_used_at, revoked_at FROM api_keys `
	q := cols + `WHERE id > ? AND (? = '' OR status = ?) ORDER BY id ASC LIMIT ?`
	after := opts.AfterID
	if opts.Desc {
		q = cols + `WHERE id < ? AND (? = '' OR status = ?) ORDER BY id DESC LIMIT ?`
		if after == 0 {
			after = math.MaxInt64
		}
	}
	rows, err := s.db.Reader.QueryContext(ctx, q, after, opts.Status, opts.Status, opts.Limit+1)
	if err != nil {
		return nil, 0, fmt.Errorf("list api keys: %w", err)
	}
	defer rows.Close()

	var keys []APIKey
	for rows.Next() {
		k, err := scanAPIKey(rows)
		if err != nil {
			return nil, 0, err
		}
		keys = append(keys, k)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("list api keys: %w", err)
	}

	var next int64
	if len(keys) > opts.Limit {
		keys = keys[:opts.Limit]
		next = keys[len(keys)-1].ID
	}
	return s.attachGrants(ctx, keys, next)
}

func (s *Service) attachGrants(ctx context.Context, keys []APIKey, next int64) ([]APIKey, int64, error) {
	ids := make([]int64, len(keys))
	for i := range keys {
		ids[i] = keys[i].ID
	}
	grants, err := s.grantsFor(ctx, ids...)
	if err != nil {
		return nil, 0, err
	}
	for i := range keys {
		keys[i].Permissions = grants[keys[i].ID]
		if keys[i].Permissions == nil {
			keys[i].Permissions = []Grant{}
		}
	}
	return keys, next, nil
}

type rowScanner interface{ Scan(dest ...any) error }

func scanAPIKey(r rowScanner) (APIKey, error) {
	var (
		k                  APIKey
		expires, used, rev sql.NullInt64
	)
	if err := r.Scan(&k.ID, &k.Name, &k.OwnerID, &k.Status, &k.CreatedAt, &expires, &used, &rev); err != nil {
		return APIKey{}, err
	}
	k.ExpiresAt, k.LastUsedAt, k.RevokedAt = nullInt(expires), nullInt(used), nullInt(rev)
	return k, nil
}

func nullInt(n sql.NullInt64) *int64 {
	if !n.Valid {
		return nil
	}
	v := n.Int64
	return &v
}

// GetAPIKey returns one key's metadata.
func (s *Service) GetAPIKey(ctx context.Context, id int64) (*APIKey, error) {
	row := s.db.Reader.QueryRowContext(ctx,
		`SELECT id, name, owner_id, status, created_at, expires_at, last_used_at, revoked_at FROM api_keys WHERE id = ?`, id)
	k, err := scanAPIKey(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get api key: %w", err)
	}
	keys, _, err := s.attachGrants(ctx, []APIKey{k}, 0)
	if err != nil {
		return nil, err
	}
	return &keys[0], nil
}

// UpdateAPIKey changes a key's name and/or grants. New grants are checked
// against the actor just like grants on key creation.
func (s *Service) UpdateAPIKey(ctx context.Context, actor *Principal, id int64, in UpdateAPIKeyInput, requestID string) (*APIKey, error) {
	if in.Name == nil && in.Grants == nil {
		return nil, invalid("at least one field must be provided")
	}
	name := ""
	var err error
	if in.Name != nil {
		name, err = ValidateName(*in.Name)
		if err != nil {
			return nil, err
		}
	}
	var grants []Grant
	if in.Grants != nil {
		grants, err = normalizeGrants(*in.Grants)
		if err != nil {
			return nil, err
		}
		for _, grant := range grants {
			scope := ""
			if grant.GuildScope != nil {
				scope = *grant.GuildScope
			}
			if !actor.Can(grant.Permission, scope) {
				s.auditFailure(ctx, actor, "apikey.update", "apikey", fmt.Sprint(id), requestID, "escalation_denied")
				return nil, ErrForbidden
			}
		}
	}

	err = s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var status string
		if err := tx.QueryRowContext(ctx, `SELECT status FROM api_keys WHERE id = ?`, id).Scan(&status); errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		} else if err != nil {
			return fmt.Errorf("load api key for update: %w", err)
		}
		if status != "ACTIVE" {
			return &ConflictError{Message: "revoked API keys cannot be updated"}
		}
		if in.Name != nil {
			if _, err := tx.ExecContext(ctx, `UPDATE api_keys SET name = ? WHERE id = ?`, name, id); err != nil {
				return fmt.Errorf("update api key name: %w", err)
			}
		}
		if in.Grants != nil {
			if _, err := tx.ExecContext(ctx, `DELETE FROM api_key_permissions WHERE api_key_id = ?`, id); err != nil {
				return fmt.Errorf("replace api key permissions: %w", err)
			}
			for _, grant := range grants {
				if _, err := tx.ExecContext(ctx,
					`INSERT INTO api_key_permissions (api_key_id, permission, guild_scope) VALUES (?, ?, ?)`,
					id, string(grant.Permission), grant.GuildScope); err != nil {
					return fmt.Errorf("insert updated api key permission: %w", err)
				}
			}
		}
		metadata := map[string]any{"name_changed": in.Name != nil, "permissions_changed": in.Grants != nil}
		return audit.Write(ctx, tx, audit.Entry{
			ActorID: actor.ActorID(), Action: "apikey.update", ResourceType: "apikey",
			ResourceID: fmt.Sprint(id), RequestID: requestID, Result: audit.ResultSuccess, At: s.now(),
			Metadata: metadata,
		})
	})
	if err != nil {
		return nil, err
	}
	if in.Grants != nil {
		s.cacheMu.Lock()
		delete(s.grants, id)
		s.cacheMu.Unlock()
	}
	return s.GetAPIKey(ctx, id)
}

// RevokeAPIKey revokes a key immediately. Revoking an already revoked key is a
// no-op that returns the key.
func (s *Service) RevokeAPIKey(ctx context.Context, actor *Principal, id int64, requestID string) (*APIKey, error) {
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx,
			`UPDATE api_keys SET status = 'REVOKED', revoked_at = ? WHERE id = ? AND status = 'ACTIVE'`, s.now().Unix(), id)
		if err != nil {
			return fmt.Errorf("revoke api key: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return nil // missing or already revoked; checked below
		}
		return audit.Write(ctx, tx, audit.Entry{
			ActorID: actor.ActorID(), Action: "apikey.revoke", ResourceType: "apikey",
			ResourceID: fmt.Sprint(id), RequestID: requestID, Result: audit.ResultSuccess, At: s.now(),
		})
	})
	if err != nil {
		return nil, err
	}
	s.touchMu.Lock()
	delete(s.lastTouch, id)
	s.touchMu.Unlock()
	return s.GetAPIKey(ctx, id)
}

// auditFailure records a denied operation. It is best effort: an audit write
// failure is logged but never changes the caller's result.
func (s *Service) auditFailure(ctx context.Context, actor *Principal, action, resourceType, resourceID, requestID, reason string) {
	err := audit.Write(ctx, s.db.Writer, audit.Entry{
		ActorID: actor.ActorID(), Action: action, ResourceType: resourceType, ResourceID: resourceID,
		RequestID: requestID, Result: audit.ResultFailure, At: s.now(),
		Metadata: map[string]any{"reason": strings.TrimSpace(reason)},
	})
	if err != nil {
		s.log.Warn().Str("component", "auth").Str("operation", "audit_failure").Err(err).Msg("could not write audit record")
	}
}
