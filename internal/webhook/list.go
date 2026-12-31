package webhook

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/registry"
)

// Get returns one webhook's metadata.
func (m *Manager) Get(ctx context.Context, webhookID string) (*Webhook, error) {
	w, err := scanWebhook(m.db.Reader.QueryRowContext(ctx, `SELECT `+webhookColumns+` FROM webhooks WHERE webhook_id = ?`, webhookID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, auth.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get webhook: %w", err)
	}
	return &w, nil
}

// Filter narrows List.
type Filter struct {
	ChannelID string
	GuildID   string
}

// List returns one page of webhook metadata, limited to the caller's scope.
func (m *Manager) List(ctx context.Context, opts auth.ListOptions, scope registry.Scope, f Filter) ([]Webhook, int64, error) {
	filter, fargs := scopeFilter(scope, "guild_id")
	const cols = `SELECT id, ` + webhookColumns + ` FROM webhooks `
	where := ` AND (? = '' OR status = ?) AND (? = '' OR channel_id = ?) AND (? = '' OR guild_id = ?)`
	q := cols + `WHERE id > ?` + where + filter + ` ORDER BY id ASC LIMIT ?`
	after := opts.AfterID
	if opts.Desc {
		q = cols + `WHERE id < ?` + where + filter + ` ORDER BY id DESC LIMIT ?`
		if after == 0 {
			after = math.MaxInt64
		}
	}
	args := []any{after, opts.Status, opts.Status, f.ChannelID, f.ChannelID, f.GuildID, f.GuildID}
	args = append(args, fargs...)
	args = append(args, opts.Limit+1)
	rows, err := m.db.Reader.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list webhooks: %w", err)
	}
	defer rows.Close()
	var (
		out []Webhook
		ids []int64
	)
	for rows.Next() {
		var (
			id                   int64
			w                    Webhook
			used, errAt, limited sql.NullInt64
			lastErr              sql.NullString
		)
		if err := rows.Scan(&id, &w.WebhookID, &w.GuildID, &w.ChannelID, &w.Status, &w.CreatedAt, &used, &errAt, &lastErr, &limited); err != nil {
			return nil, 0, err
		}
		if used.Valid {
			w.LastUsedAt = &used.Int64
		}
		if errAt.Valid {
			w.LastErrorAt = &errAt.Int64
		}
		if lastErr.Valid {
			w.LastError = &lastErr.String
		}
		if limited.Valid {
			w.RateLimitedUntil = &limited.Int64
		}
		out, ids = append(out, w), append(ids, id)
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

func scopeFilter(s registry.Scope, col string) (string, []any) {
	if !s.Restricted {
		return "", nil
	}
	if len(s.GuildIDs) == 0 {
		return " AND 1 = 0", nil
	}
	args := make([]any, len(s.GuildIDs))
	var q strings.Builder
	q.WriteString(" AND " + col + " IN (")
	for i, g := range s.GuildIDs {
		if i > 0 {
			q.WriteString(",")
		}
		q.WriteString("?")
		args[i] = g
	}
	return q.String() + ")", args
}

// RepairNow probes a webhook immediately and, if the channel's pool is short,
// asks the owning gateway for replacements without waiting for the cooldown.
// It returns the webhook's updated state.
func (m *Manager) RepairNow(ctx context.Context, webhookID string) (*Webhook, error) {
	if _, err := m.Probe(ctx, webhookID); err != nil {
		return nil, err
	}
	w, err := m.Get(ctx, webhookID)
	if err != nil {
		return nil, err
	}
	if err := m.reconcileChannel(ctx, w.ChannelID, true); err != nil {
		return nil, err
	}
	return m.Get(ctx, webhookID)
}
