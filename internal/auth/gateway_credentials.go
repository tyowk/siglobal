package auth

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/tyowk/siglobal/internal/audit"
)

// Gateway is a registered bot gateway. It never includes its API key.
type Gateway struct {
	ID         string
	Name       string
	Status     string
	APIKeyID   int64 `json:"-"`
	CreatedAt  int64
	LastSeenAt *int64
	RevokedAt  *int64
}

// UpdateGateway changes mutable gateway metadata.
func (s *Service) UpdateGateway(ctx context.Context, actor *Principal, id, name, requestID string) (*Gateway, error) {
	name, err := ValidateName(name)
	if err != nil {
		return nil, err
	}
	err = s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `UPDATE gateways SET name = ? WHERE gateway_id = ?`, name, id)
		if err != nil {
			return fmt.Errorf("update gateway: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrNotFound
		}
		return audit.Write(ctx, tx, audit.Entry{
			ActorID: actor.ActorID(), Action: "gateway.update", ResourceType: "gateway",
			ResourceID: id, RequestID: requestID, Result: audit.ResultSuccess, At: s.now(),
			Metadata: map[string]any{"name": name},
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetGateway(ctx, id)
}

// dummyGatewayKeyHash keeps rejected gateway credential lookups at a similar cost.
var dummyGatewayKeyHash = HashToken(GatewayKeyPrefix + "dummy")

// IssueGateway registers a gateway and returns its permanent, gateway-scoped
// credential exactly once.
func (s *Service) IssueGateway(ctx context.Context, actor *Principal, name, requestID string) (*Gateway, string, error) {
	name, err := ValidateName(name)
	if err != nil {
		return nil, "", err
	}
	var raw [12]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, "", fmt.Errorf("generate gateway id: %w", err)
	}
	gatewayKey, err := randomToken(GatewayKeyPrefix)
	if err != nil {
		return nil, "", err
	}
	now := s.now().Unix()
	gw := &Gateway{ID: GatewayIDPrefix + hex.EncodeToString(raw[:]), Name: name, Status: "ACTIVE", CreatedAt: now}

	err = s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO gateways (gateway_id, name, status, created_at) VALUES (?, ?, 'ACTIVE', ?)`,
			gw.ID, gw.Name, now); err != nil {
			return fmt.Errorf("insert gateway: %w", err)
		}
		// The gateway credential is a dedicated auth record. It is not a REST key.
		// It is always granted only gateway.connect for WebSocket authentication.
		apiKeyResult, err := tx.ExecContext(ctx,
			`INSERT INTO api_keys (key_hash, name, owner_id, status, created_at) VALUES (?, ?, ?, 'ACTIVE', ?)`,
			HashToken(gatewayKey), gw.Name+" gateway connection", actor.OwnerID, now)
		if err != nil {
			return fmt.Errorf("insert gateway credential: %w", err)
		}
		if gw.APIKeyID, err = apiKeyResult.LastInsertId(); err != nil {
			return fmt.Errorf("read gateway credential id: %w", err)
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO api_key_permissions (api_key_id, permission, guild_scope) VALUES (?, ?, NULL)`,
			gw.APIKeyID, string(GatewayConnect)); err != nil {
			return fmt.Errorf("grant gateway credential permission: %w", err)
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO gateway_api_keys (gateway_id, api_key_id) VALUES (?, ?)`, gw.ID, gw.APIKeyID); err != nil {
			return fmt.Errorf("associate gateway credential: %w", err)
		}
		return audit.Write(ctx, tx, audit.Entry{
			ActorID: actor.ActorID(), Action: "gateway.create", ResourceType: "gateway",
			ResourceID: gw.ID, RequestID: requestID, Result: audit.ResultSuccess, At: s.now(),
			Metadata: map[string]any{"name": gw.Name},
		})
	})
	if err != nil {
		return nil, "", err
	}
	return gw, gatewayKey, nil
}

// AuthenticateGatewayAPIKey accepts only the permanent gateway credential
// explicitly associated with one active gateway and carrying the global
// gateway.connect permission.
func (s *Service) AuthenticateGatewayAPIKey(ctx context.Context, token string) (*Gateway, error) {
	if !strings.HasPrefix(token, GatewayKeyPrefix) || len(token) > maxTokenLen {
		return nil, ErrInvalidCredentials
	}
	var (
		gw        Gateway
		status    string
		expires   sql.NullInt64
		lastSeen  sql.NullInt64
		revokedAt sql.NullInt64
	)
	err := s.db.Reader.QueryRowContext(ctx, `
		SELECT g.gateway_id, g.name, g.status, g.created_at, g.last_seen_at, g.revoked_at,
		       k.id, k.status, k.expires_at
		FROM gateway_api_keys ga
		JOIN gateways g ON g.gateway_id = ga.gateway_id
		JOIN api_keys k ON k.id = ga.api_key_id
		JOIN api_key_permissions p ON p.api_key_id = k.id
		WHERE k.key_hash = ? AND p.permission = ? AND p.guild_scope IS NULL`,
		HashToken(token), string(GatewayConnect)).
		Scan(&gw.ID, &gw.Name, &gw.Status, &gw.CreatedAt, &lastSeen, &revokedAt, &gw.APIKeyID, &status, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		equalHash(dummyGatewayKeyHash, HashToken(token))
		return nil, ErrInvalidCredentials
	}
	if err != nil {
		return nil, fmt.Errorf("authenticate gateway credential: %w", err)
	}
	now := s.now().Unix()
	if gw.Status != "ACTIVE" || status != "ACTIVE" || (expires.Valid && expires.Int64 <= now) {
		return nil, ErrInvalidCredentials
	}
	gw.LastSeenAt, gw.RevokedAt = nullInt(lastSeen), nullInt(revokedAt)
	s.touchAPIKey(ctx, gw.APIKeyID, now)
	if _, err := s.db.Writer.ExecContext(ctx, `UPDATE gateways SET last_seen_at = ? WHERE gateway_id = ?`, now, gw.ID); err != nil {
		s.log.Warn().Str("component", "auth").Str("operation", "touch_gateway").Err(err).Msg("could not record gateway use")
	} else {
		gw.LastSeenAt = &now
	}
	return &gw, nil
}

// GetGateway returns one gateway.
func (s *Service) GetGateway(ctx context.Context, id string) (*Gateway, error) {
	row := s.db.Reader.QueryRowContext(ctx,
		`SELECT gateway_id, name, status, created_at, last_seen_at, revoked_at FROM gateways WHERE gateway_id = ?`, id)
	gw, err := scanGateway(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get gateway: %w", err)
	}
	return &gw, nil
}

func scanGateway(r rowScanner) (Gateway, error) {
	var (
		gw        Gateway
		seen, rev sql.NullInt64
	)
	if err := r.Scan(&gw.ID, &gw.Name, &gw.Status, &gw.CreatedAt, &seen, &rev); err != nil {
		return Gateway{}, err
	}
	gw.LastSeenAt, gw.RevokedAt = nullInt(seen), nullInt(rev)
	return gw, nil
}

// ListGateways returns one page of gateways ordered by creation. The returned
// cursor is the row ID to pass as AfterID, or 0 when there is no next page.
func (s *Service) ListGateways(ctx context.Context, opts ListOptions) ([]Gateway, int64, error) {
	const cols = `SELECT gateway_id, name, status, created_at, last_seen_at, revoked_at, id FROM gateways `
	q := cols + `WHERE id > ? AND (? = '' OR status = ?) ORDER BY id ASC LIMIT ?`
	after := opts.AfterID
	if opts.Desc {
		q = cols + `WHERE id < ? AND (? = '' OR status = ?) ORDER BY id DESC LIMIT ?`
		if after == 0 {
			after = 1<<63 - 1
		}
	}
	rows, err := s.db.Reader.QueryContext(ctx, q, after, opts.Status, opts.Status, opts.Limit+1)
	if err != nil {
		return nil, 0, fmt.Errorf("list gateways: %w", err)
	}
	defer rows.Close()

	var (
		gws    []Gateway
		rowIDs []int64
	)
	for rows.Next() {
		var (
			gw        Gateway
			seen, rev sql.NullInt64
			rowID     int64
		)
		if err := rows.Scan(&gw.ID, &gw.Name, &gw.Status, &gw.CreatedAt, &seen, &rev, &rowID); err != nil {
			return nil, 0, err
		}
		gw.LastSeenAt, gw.RevokedAt = nullInt(seen), nullInt(rev)
		gws = append(gws, gw)
		rowIDs = append(rowIDs, rowID)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("list gateways: %w", err)
	}
	var next int64
	if len(gws) > opts.Limit {
		gws, rowIDs = gws[:opts.Limit], rowIDs[:opts.Limit]
		next = rowIDs[len(rowIDs)-1]
	}
	return gws, next, nil
}

// RevokeGateway revokes a gateway and its associated gateway credential immediately. Revoking an
// already revoked gateway is a no-op. Closing a live WebSocket session and
// releasing channel ownership is the gateway subsystem's job.
func (s *Service) RevokeGateway(ctx context.Context, actor *Principal, id, requestID string) (*Gateway, error) {
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx,
			`UPDATE gateways SET status = 'REVOKED', revoked_at = ? WHERE gateway_id = ? AND status = 'ACTIVE'`, s.now().Unix(), id)
		if err != nil {
			return fmt.Errorf("revoke gateway: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE api_keys SET status = 'REVOKED', revoked_at = ?
			WHERE id = (SELECT api_key_id FROM gateway_api_keys WHERE gateway_id = ?) AND status = 'ACTIVE'`,
			s.now().Unix(), id); err != nil {
			return fmt.Errorf("revoke gateway credential: %w", err)
		}
		return audit.Write(ctx, tx, audit.Entry{
			ActorID: actor.ActorID(), Action: "gateway.revoke", ResourceType: "gateway",
			ResourceID: id, RequestID: requestID, Result: audit.ResultSuccess, At: s.now(),
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetGateway(ctx, id)
}
