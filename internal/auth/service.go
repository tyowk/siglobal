package auth

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/database"
)

// lastUsedInterval bounds how often an API key's last_used_at is written, so
// authentication does not turn every request into a database write.
const lastUsedInterval = 60 // seconds
const (
	defaultGrantCacheTTL   = 30 * time.Second
	defaultGrantCacheLimit = 10000
	lastTouchCacheLimit    = 10000
)

type grantCacheEntry struct {
	grants    []Grant
	expiresAt time.Time
}

// Service authenticates credentials and manages API keys and gateways. Every
// lookup reads the database, so revocation takes effect on
// the very next request.
type Service struct {
	db     *database.DB
	log    zerolog.Logger
	master *MasterKey
	now    func() time.Time

	touchMu   sync.Mutex
	lastTouch map[int64]int64
	touchMax  int
	cacheMu   sync.Mutex
	grantTTL  time.Duration
	grantMax  int
	grants    map[int64]grantCacheEntry
}

// NewService creates the service. master may be nil, which disables
// master-key authentication.
func NewService(db *database.DB, master *MasterKey, log zerolog.Logger) *Service {
	return &Service{
		db:        db,
		log:       log,
		master:    master,
		now:       time.Now,
		lastTouch: make(map[int64]int64),
		touchMax:  lastTouchCacheLimit,
		grantTTL:  defaultGrantCacheTTL,
		grantMax:  defaultGrantCacheLimit,
		grants:    make(map[int64]grantCacheEntry),
	}
}

// SetCacheMaxEntries bounds cached API-key permission metadata.
func (s *Service) SetCacheMaxEntries(n int) {
	if n < 1 {
		return
	}
	s.cacheMu.Lock()
	s.grantMax = n
	clear(s.grants)
	s.cacheMu.Unlock()
	s.touchMu.Lock()
	s.touchMax = n
	if len(s.lastTouch) > n {
		clear(s.lastTouch)
	}
	s.touchMu.Unlock()
}

// AuthenticateBearer resolves a bearer token presented to the REST API.
// Gateway API keys are deliberately not accepted here.
//
// Every credential failure returns ErrInvalidCredentials. Any other error is
// an internal failure.
func (s *Service) AuthenticateBearer(ctx context.Context, token string) (*Principal, error) {
	if token == "" || len(token) > maxTokenLen {
		return nil, ErrInvalidCredentials
	}
	switch {
	case strings.HasPrefix(token, MasterKeyPrefix):
		if s.master != nil && s.master.Verify(token) {
			return &Principal{Kind: KindMaster, ID: "master", Name: "runtime master key", OwnerID: "master", all: true}, nil
		}
		return nil, ErrInvalidCredentials
	case strings.HasPrefix(token, GatewayKeyPrefix):
		// Gateway credentials are only valid for WebSocket gateway authentication.
		return nil, ErrInvalidCredentials
	case strings.HasPrefix(token, RESTAPIKeyPrefix):
		return s.authenticateAPIKey(ctx, token)
	default:
		return nil, ErrInvalidCredentials
	}
}

func (s *Service) authenticateAPIKey(ctx context.Context, token string) (*Principal, error) {
	var (
		id      int64
		name    string
		owner   string
		status  string
		expires sql.NullInt64
	)
	err := s.db.Reader.QueryRowContext(ctx,
		`SELECT id, name, owner_id, status, expires_at FROM api_keys WHERE key_hash = ?`,
		HashToken(token)).Scan(&id, &name, &owner, &status, &expires)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return nil, ErrInvalidCredentials
	case err != nil:
		return nil, fmt.Errorf("look up api key: %w", err)
	}
	now := s.now().Unix()
	if status != "ACTIVE" || (expires.Valid && expires.Int64 <= now) {
		return nil, ErrInvalidCredentials
	}
	grants, err := s.cachedGrants(ctx, id)
	if err != nil {
		return nil, err
	}
	s.touchAPIKey(ctx, id, now)
	return &Principal{
		Kind:    KindAPIKey,
		ID:      fmt.Sprintf("apikey:%d", id),
		Name:    name,
		OwnerID: owner,
		grants:  grants,
	}, nil
}

func (s *Service) cachedGrants(ctx context.Context, id int64) ([]Grant, error) {
	now := s.now()
	s.cacheMu.Lock()
	if entry, ok := s.grants[id]; ok {
		if now.Before(entry.expiresAt) {
			grants := append([]Grant(nil), entry.grants...)
			s.cacheMu.Unlock()
			return grants, nil
		}
		delete(s.grants, id)
	}
	s.cacheMu.Unlock()

	loaded, err := s.grantsFor(ctx, id)
	if err != nil {
		return nil, err
	}
	grants := append([]Grant(nil), loaded[id]...)
	s.cacheMu.Lock()
	if len(s.grants) >= s.grantMax {
		clear(s.grants)
	}
	s.grants[id] = grantCacheEntry{grants: grants, expiresAt: now.Add(s.grantTTL)}
	s.cacheMu.Unlock()
	return append([]Grant(nil), grants...), nil
}

// touchAPIKey records last use at most once per lastUsedInterval per key.
// Failures are logged and never fail the request.
func (s *Service) touchAPIKey(ctx context.Context, id, now int64) {
	s.touchMu.Lock()
	if last, ok := s.lastTouch[id]; ok && now-last < lastUsedInterval {
		s.touchMu.Unlock()
		return
	}
	if _, ok := s.lastTouch[id]; !ok && len(s.lastTouch) >= s.touchMax {
		for key, last := range s.lastTouch {
			if now-last >= lastUsedInterval {
				delete(s.lastTouch, key)
			}
		}
		if len(s.lastTouch) >= s.touchMax {
			clear(s.lastTouch)
		}
	}
	s.lastTouch[id] = now
	s.touchMu.Unlock()

	if _, err := s.db.Writer.ExecContext(ctx, `UPDATE api_keys SET last_used_at = ? WHERE id = ?`, now, id); err != nil {
		s.log.Warn().Str("component", "auth").Str("operation", "touch_api_key").Str("result", "error").Err(err).Msg("could not record api key use")
	}
}

// grantsFor loads the grants of the given API keys in one query.
func (s *Service) grantsFor(ctx context.Context, ids ...int64) (map[int64][]Grant, error) {
	out := make(map[int64][]Grant, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	q := `SELECT api_key_id, permission, guild_scope FROM api_key_permissions WHERE api_key_id IN (?` +
		strings.Repeat(",?", len(ids)-1) + `) ORDER BY id`
	rows, err := s.db.Reader.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("load api key permissions: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			keyID int64
			perm  string
			scope sql.NullString
		)
		if err := rows.Scan(&keyID, &perm, &scope); err != nil {
			return nil, fmt.Errorf("scan api key permission: %w", err)
		}
		p, ok := ParsePermission(perm)
		if !ok {
			continue // unknown permission in the database: ignore it (deny)
		}
		g := Grant{Permission: p}
		if scope.Valid {
			sc := scope.String
			g.GuildScope = &sc
		}
		out[keyID] = append(out[keyID], g)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read api key permissions: %w", err)
	}
	return out, nil
}

// ValidateName trims and checks a display name (1-100 characters, no control
// characters).
func ValidateName(name string) (string, error) {
	name = strings.TrimSpace(name)
	if n := utf8.RuneCountInString(name); n < 1 || n > 100 {
		return "", invalid("name must be between 1 and 100 characters")
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			return "", invalid("name must not contain control characters")
		}
	}
	return name, nil
}
