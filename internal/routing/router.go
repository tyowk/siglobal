// Package routing decides which channels receive a message
// and records that decision as delivery records inside the acceptance
// transaction.
package routing

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/database"
	"github.com/tyowk/siglobal/internal/message"
)

// defaultCacheTTL is the longest a routing snapshot is trusted even if no
// invalidation arrives. Explicit invalidation makes changes visible at once;
// the TTL only bounds the damage of a missed notification.
const defaultCacheTTL = 30 * time.Second
const defaultCacheMaxEntries = 50000

// Source describes the message being routed.
type Source struct {
	GuildID        string
	ChannelID      string
	HasAttachments bool
	HasEmbeds      bool
	HasStickers    bool
}

// Destination is one channel that should receive a message.
type Destination struct {
	ChannelID string
	GuildID   string
}

type candidate struct {
	channelID, guildID                              string
	acceptAttachments, acceptEmbeds, acceptStickers bool
}

// snapshot is the cached set of channels able to receive messages right now,
// plus the network exclusions.
type snapshot struct {
	built      time.Time
	version    uint64
	candidates []candidate
	excluded   map[string]map[string]struct{} // source guild -> destination guilds
}

// Router resolves destinations. It keeps the eligible destinations in memory
// instead of querying every guild and channel for each message.
type Router struct {
	db         *database.DB
	log        zerolog.Logger
	ttl        time.Duration
	now        func() time.Time
	maxEntries int

	mu      sync.Mutex
	snap    *snapshot
	version uint64

	// builds counts snapshot rebuilds (tests).
	builds atomic.Int64

	// afterRead is a test seam that runs after a rebuild's queries and before
	// the result is stored.
	afterRead func()
}

// New creates a router.
func New(db *database.DB, log zerolog.Logger) *Router {
	return &Router{db: db, log: log, ttl: defaultCacheTTL, now: time.Now, maxEntries: defaultCacheMaxEntries}
}

// SetMaxEntries bounds how much routing state is retained between requests.
func (r *Router) SetMaxEntries(n int) {
	if n < 1 {
		return
	}
	r.mu.Lock()
	r.maxEntries = n
	r.snap = nil
	r.version++
	r.mu.Unlock()
}

// SetClock replaces the clock (tests).
func (r *Router) SetClock(now func() time.Time) { r.now = now }

// Invalidate discards the cached snapshot. Call it after anything that changes
// who can receive messages: registrations, suspensions, removals, channel
// settings, webhook pool health, exclusions.
func (r *Router) Invalidate() {
	r.mu.Lock()
	r.version++
	r.snap = nil
	r.mu.Unlock()
}

// load returns a current snapshot, rebuilding it if needed.
func (r *Router) load(ctx context.Context) (*snapshot, error) {
	r.mu.Lock()
	if s := r.snap; s != nil && s.version == r.version && r.now().Sub(s.built) < r.ttl {
		r.mu.Unlock()
		return s, nil
	}
	startVersion := r.version
	maxEntries := r.maxEntries
	r.mu.Unlock()

	s, err := r.build(ctx)
	if err != nil {
		return nil, err
	}
	s.version = startVersion
	if snapshotSize(s) > maxEntries {
		return s, nil
	}
	if r.afterRead != nil {
		r.afterRead()
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	// If an invalidation arrived while the snapshot was being built, it may
	// predate that change: use it for this call but do not keep it.
	if r.version == startVersion {
		r.snap = s
	}
	return s, nil
}

func snapshotSize(s *snapshot) int {
	n := len(s.candidates)
	for _, destinations := range s.excluded {
		n += len(destinations)
	}
	return n
}

// build reads every channel that can receive deliveries right now:
// registered, ACTIVE (not suspended, not awaiting webhook repair), in an
// ACTIVE guild, and not send-only.
func (r *Router) build(ctx context.Context) (*snapshot, error) {
	r.builds.Add(1)
	s := &snapshot{built: r.now(), excluded: map[string]map[string]struct{}{}}

	rows, err := r.db.Reader.QueryContext(ctx, `
		SELECT c.channel_id, c.guild_id, c.accept_attachments, c.accept_embeds, c.accept_stickers
		FROM channels c JOIN guilds g ON g.guild_id = c.guild_id AND g.status = 'ACTIVE'
		WHERE c.status = 'ACTIVE' AND c.receive_enabled = 1
		ORDER BY c.channel_id`)
	if err != nil {
		return nil, fmt.Errorf("load destinations: %w", err)
	}
	for rows.Next() {
		var c candidate
		var att, emb, stk int
		if err := rows.Scan(&c.channelID, &c.guildID, &att, &emb, &stk); err != nil {
			rows.Close()
			return nil, err
		}
		c.acceptAttachments, c.acceptEmbeds, c.acceptStickers = att == 1, emb == 1, stk == 1
		s.candidates = append(s.candidates, c)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	ex, err := r.db.Reader.QueryContext(ctx, `SELECT source_guild_id, destination_guild_id FROM routing_exclusions`)
	if err != nil {
		return nil, fmt.Errorf("load exclusions: %w", err)
	}
	defer ex.Close()
	for ex.Next() {
		var src, dst string
		if err := ex.Scan(&src, &dst); err != nil {
			return nil, err
		}
		if s.excluded[src] == nil {
			s.excluded[src] = map[string]struct{}{}
		}
		s.excluded[src][dst] = struct{}{}
	}
	return s, ex.Err()
}

// Resolve returns the channels that should receive a message from src: every
// eligible registered channel except
//
//   - the source channel itself (other channels of the source guild do receive it),
//   - suspended channels and channels of suspended guilds,
//   - channels that cannot currently receive deliveries (no healthy webhook),
//   - send-only channels,
//   - channels that opted out of a kind of content the message contains,
//   - guilds excluded by network policy for the source guild.
//
// Each channel appears at most once, ordered by channel ID.
func (r *Router) Resolve(ctx context.Context, src Source) ([]Destination, error) {
	snap, err := r.load(ctx)
	if err != nil {
		return nil, err
	}
	blocked := snap.excluded[src.GuildID]
	var out []Destination
	for _, c := range snap.candidates {
		switch {
		case c.channelID == src.ChannelID:
		case src.HasAttachments && !c.acceptAttachments:
		case src.HasEmbeds && !c.acceptEmbeds:
		case src.HasStickers && !c.acceptStickers:
		default:
			if _, no := blocked[c.guildID]; no {
				continue
			}
			out = append(out, Destination{ChannelID: c.channelID, GuildID: c.guildID})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ChannelID < out[j].ChannelID })
	return out, nil
}

// OnAccepted implements message.AcceptHook. Inside the acceptance transaction
// it snapshots the destinations as delivery records, each with one CREATE job
// in the persistent queue. Because it runs in the same transaction as the
// message, a message is never accepted without its deliveries.
//
// The snapshot is stable: channels registered later do not receive earlier
// messages, and later changes to settings or exclusions do not alter what was
// already decided.
//
// Delivery IDs increase in acceptance order, because they are assigned under
// the single write lock. For every destination channel, ordering deliveries by
// ID therefore reproduces the order in which its messages were accepted, which
// is the order the delivery engine must respect.
func (r *Router) OnAccepted(ctx context.Context, tx *sql.Tx, a *message.Accepted) (int, error) {
	m := a.Message
	dests, err := r.Resolve(ctx, Source{
		GuildID: m.GuildID, ChannelID: m.ChannelID,
		HasAttachments: len(m.Attachments) > 0, HasEmbeds: len(m.Embeds) > 0, HasStickers: len(m.Stickers) > 0,
	})
	if err != nil {
		return 0, err
	}
	now := r.now().Unix()
	created := 0
	for _, d := range dests {
		res, err := tx.ExecContext(ctx, `
			INSERT INTO message_deliveries (global_message_id, destination_guild_id, destination_channel_id, status, created_at, updated_at)
			VALUES (?, ?, ?, 'PENDING', ?, ?)
			ON CONFLICT (global_message_id, destination_channel_id) DO NOTHING`,
			a.GlobalID, d.GuildID, d.ChannelID, now, now)
		if err != nil {
			return 0, fmt.Errorf("create delivery: %w", err)
		}
		if n, _ := res.RowsAffected(); n == 0 {
			continue // already a logical delivery for this destination
		}
		id, err := res.LastInsertId()
		if err != nil {
			return 0, fmt.Errorf("read delivery id: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO delivery_queue (delivery_id, operation, status, next_attempt_at, created_at, updated_at)
			VALUES (?, 'CREATE', 'PENDING', ?, ?, ?)`, id, now, now, now); err != nil {
			return 0, fmt.Errorf("queue delivery: %w", err)
		}
		created++
	}
	return created, nil
}
