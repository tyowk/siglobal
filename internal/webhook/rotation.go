package webhook

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/tyowk/siglobal/internal/auth"
)

// Selected is a webhook chosen for a delivery. The token is only valid for the
// request being made; do not store or log it.
type Selected struct {
	WebhookID string
	ChannelID string
	GuildID   string
	Token     SecretString
}

// Select picks the next usable webhook for the channel: healthy
// webhooks only, in round-robin order, skipping any still cooling down after a
// 429. If every healthy webhook is cooling down it returns *RateLimitedError;
// if none is healthy it returns ErrNoHealthyWebhook. Rotating webhooks does
// not raise Discord's limits, so callers must still honour Retry-After.
func (m *Manager) Select(ctx context.Context, channelID string) (*Selected, error) {
	now := m.now().Unix()
	candidates, err := m.poolCandidates(ctx, channelID)
	if err != nil {
		return nil, err
	}
	var (
		ready     []poolCandidate
		anyActive bool
		earliest  int64
	)
	for _, c := range candidates {
		anyActive = true
		if c.limited.Valid && c.limited.Int64 > now {
			if earliest == 0 || c.limited.Int64 < earliest {
				earliest = c.limited.Int64
			}
			continue
		}
		ready = append(ready, c)
	}
	if len(ready) == 0 {
		if anyActive {
			return nil, &RateLimitedError{Until: time.Unix(earliest, 0)}
		}
		return nil, ErrNoHealthyWebhook
	}

	start := m.cursor(channelID).Add(1) - 1
	var lastErr error
	for i := 0; i < len(ready); i++ {
		c := ready[(start+uint64(i))%uint64(len(ready))]
		pt, err := m.cipher.Open(c.id, c.blob)
		if err != nil {
			lastErr = err // a row that cannot be decrypted is skipped, not fatal
			m.logErr("decrypt_webhook", err)
			continue
		}
		return &Selected{WebhookID: c.id, ChannelID: channelID, GuildID: c.guild, Token: SecretString(pt)}, nil
	}
	return nil, lastErr
}

func (m *Manager) poolCandidates(ctx context.Context, channelID string) ([]poolCandidate, error) {
	now := m.now()
	m.mu.Lock()
	if entry, ok := m.poolCache[channelID]; ok && now.Before(entry.expiresAt) {
		m.mu.Unlock()
		return entry.candidates, nil
	}
	generation := m.poolGen
	m.mu.Unlock()

	rows, err := m.db.Reader.QueryContext(ctx, `
		SELECT webhook_id, guild_id, encrypted_token, rate_limited_until
		FROM webhooks WHERE channel_id = ? AND status = 'ACTIVE' ORDER BY id`, channelID)
	if err != nil {
		return nil, fmt.Errorf("list webhooks: %w", err)
	}
	var candidates []poolCandidate
	for rows.Next() {
		var c poolCandidate
		if err := rows.Scan(&c.id, &c.guild, &c.blob, &c.limited); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan webhook pool: %w", err)
		}
		candidates = append(candidates, c)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("read webhook pool: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close webhook pool: %w", err)
	}
	m.mu.Lock()
	if generation == m.poolGen {
		if len(m.poolCache) >= m.cfg.CacheMaxEntries {
			clear(m.poolCache)
		}
		m.poolCache[channelID] = poolCacheEntry{candidates: candidates, expiresAt: now.Add(m.cfg.PoolCacheTTL)}
	}
	m.mu.Unlock()
	return candidates, nil
}

// SelectByID loads the credentials for an existing delivery mapping. Unlike
// Select, it never rotates to another webhook: edits and deletes must target
// the webhook that created the original Discord message.
func (m *Manager) SelectByID(ctx context.Context, webhookID string) (*Selected, error) {
	var selected Selected
	var blob []byte
	err := m.db.Reader.QueryRowContext(ctx, `
		SELECT webhook_id, channel_id, guild_id, encrypted_token
		FROM webhooks WHERE webhook_id = ?`, webhookID).
		Scan(&selected.WebhookID, &selected.ChannelID, &selected.GuildID, &blob)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, auth.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("load mapped webhook: %w", err)
	}
	pt, err := m.cipher.Open(selected.WebhookID, blob)
	if err != nil {
		return nil, fmt.Errorf("decrypt mapped webhook token: %w", err)
	}
	selected.Token = SecretString(pt)
	return &selected, nil
}

func (m *Manager) cursor(channelID string) *atomic.Uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.rr[channelID]
	if !ok {
		if len(m.rr) >= m.cfg.CacheMaxEntries {
			clear(m.rr)
		}
		c = new(atomic.Uint64)
		m.rr[channelID] = c
	}
	return c
}

func (m *Manager) invalidatePool(channelID string) {
	m.mu.Lock()
	delete(m.poolCache, channelID)
	m.poolGen++
	m.mu.Unlock()
}

// InvalidatePools discards all cached pool metadata after registry-wide changes.
func (m *Manager) InvalidatePools() {
	m.mu.Lock()
	clear(m.poolCache)
	m.poolGen++
	m.mu.Unlock()
}
