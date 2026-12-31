// Package registry owns the canonical guild and channel registrations and the
// associations between gateways and guilds.
//
// Every guild and every channel exists exactly once, no matter how many bots
// serve it. Gateway associations are separate rows that point at the canonical
// records. All mutations run in one write transaction together with their
// audit record, and report the side effects (ownership revoked, gateways to
// resynchronize) for the gateway hub to apply.
package registry

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/audit"
	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
)

// Status values.
const (
	StatusActive      = "ACTIVE"
	StatusSuspended   = "SUSPENDED"
	StatusNeedsRepair = "NEEDS_REPAIR"
)

// Service is the registry.
type Service struct {
	db  *database.DB
	log zerolog.Logger
	now func() time.Time

	onChange func()
}

// NewService creates the registry service.
func NewService(db *database.DB, log zerolog.Logger) *Service {
	return &Service{db: db, log: log, now: time.Now}
}

// SetOnChange registers fn to run after every committed change that can affect
// routing (registrations, suspensions, removals, channel settings). The routing
// cache uses it to invalidate itself.
func (s *Service) SetOnChange(fn func()) { s.onChange = fn }

func (s *Service) changed() {
	if s.onChange != nil {
		s.onChange()
	}
}

// Revocation describes a channel a gateway lost because of a registry change.
type Revocation struct {
	GatewayID  string
	ChannelID  string
	GuildID    string
	Generation int64
	Reason     string
}

// Effects are the follow-up actions a mutation requires from the gateway hub.
type Effects struct {
	// SyncGateways should receive a fresh config_sync.
	SyncGateways []string
	// Revoked gateways lost ownership immediately (their leases were expired).
	Revoked []Revocation
}

func (e *Effects) addGateways(ids ...string) {
	for _, id := range ids {
		dup := slices.Contains(e.SyncGateways, id)
		if !dup {
			e.SyncGateways = append(e.SyncGateways, id)
		}
	}
}

// Scope restricts list results to the guilds the caller may see.
type Scope struct {
	Restricted bool
	GuildIDs   []string
}

// ScopeFor builds a Scope from the principal's grants for perm.
func ScopeFor(p *auth.Principal, perm auth.Permission) Scope {
	global, guilds := p.Scopes(perm)
	if global {
		return Scope{}
	}
	return Scope{Restricted: true, GuildIDs: guilds}
}

// guildFilter renders " AND <col> IN (?,...)" for a restricted scope.
func (s Scope) guildFilter(col string) (string, []any) {
	if !s.Restricted {
		return "", nil
	}
	if len(s.GuildIDs) == 0 {
		return " AND 1 = 0", nil
	}
	args := make([]any, len(s.GuildIDs))
	for i, g := range s.GuildIDs {
		args[i] = g
	}
	return " AND " + col + " IN (?" + strings.Repeat(",?", len(s.GuildIDs)-1) + ")", args
}

func conflict(format string, args ...any) error {
	return &auth.ConflictError{Message: fmt.Sprintf(format, args...)}
}

func invalid(format string, args ...any) error {
	return &auth.InvalidInputError{Message: fmt.Sprintf(format, args...)}
}

func validStatus(s string) bool { return s == StatusActive || s == StatusSuspended }

// systemEvent records a typed event in the same transaction.
func systemEvent(ctx context.Context, tx *sql.Tx, eventType, resourceID string, payload map[string]any, now int64) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx,
		`INSERT INTO system_events (event_type, resource_id, payload_json, created_at) VALUES (?, ?, ?, ?)`,
		eventType, resourceID, string(b), now)
	return err
}

func (s *Service) audit(ctx context.Context, tx *sql.Tx, actorID, action, resourceType, resourceID, requestID string, meta map[string]any) error {
	return audit.Write(ctx, tx, audit.Entry{
		ActorID: actorID, Action: action, ResourceType: resourceType, ResourceID: resourceID,
		RequestID: requestID, Result: audit.ResultSuccess, At: s.now(), Metadata: meta,
	})
}

// liveOwners lists live ownership leases of channels selected by the WHERE
// fragment (which must reference channels as c).
func liveOwners(ctx context.Context, tx *sql.Tx, where string, now int64, args ...any) ([]Revocation, error) {
	q := `SELECT o.gateway_id, o.channel_id, c.guild_id, o.ownership_generation
	      FROM channel_ownership o JOIN channels c ON c.channel_id = o.channel_id
	      WHERE o.lease_expires_at > ? AND ` + where
	rows, err := tx.QueryContext(ctx, q, append([]any{now}, args...)...)
	if err != nil {
		return nil, fmt.Errorf("list channel owners: %w", err)
	}
	defer rows.Close()
	var out []Revocation
	for rows.Next() {
		var r Revocation
		if err := rows.Scan(&r.GatewayID, &r.ChannelID, &r.GuildID, &r.Generation); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// expireLeases ends the leases of the listed channels but keeps their rows, so
// the generation stays monotonic and stale events remain rejectable.
func expireLeases(ctx context.Context, tx *sql.Tx, revoked []Revocation, now int64) error {
	for _, r := range revoked {
		if _, err := tx.ExecContext(ctx,
			`UPDATE channel_ownership SET lease_expires_at = ?, failover_status = 'NONE', updated_at = ? WHERE channel_id = ?`,
			now, now, r.ChannelID); err != nil {
			return fmt.Errorf("expire ownership lease: %w", err)
		}
	}
	return nil
}

// guildGateways lists gateways associated with anything in the guild.
func guildGateways(ctx context.Context, tx *sql.Tx, guildID string) ([]string, error) {
	return queryStrings(ctx, tx,
		`SELECT DISTINCT gateway_id FROM gateway_associations WHERE association_status = 'ACTIVE' AND guild_id = ?`, guildID)
}

// channelGateways lists gateways whose association covers the channel.
func channelGateways(ctx context.Context, tx *sql.Tx, guildID, channelID string) ([]string, error) {
	return queryStrings(ctx, tx,
		`SELECT DISTINCT gateway_id FROM gateway_associations
		 WHERE association_status = 'ACTIVE' AND guild_id = ? AND (channel_id IS NULL OR channel_id = ?)`, guildID, channelID)
}

func queryStrings(ctx context.Context, tx *sql.Tx, q string, args ...any) ([]string, error) {
	rows, err := tx.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("query: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
