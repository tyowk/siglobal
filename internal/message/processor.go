package message

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/rs/zerolog"

	apierrors "github.com/tyowk/siglobal/internal/errors"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
	"github.com/tyowk/siglobal/internal/ratelimit"
)

// Errors an OwnershipChecker returns. The gateway package translates its own
// ownership errors into these.
var (
	ErrNotOwner         = errors.New("gateway does not own the channel")
	ErrOwnershipExpired = errors.New("ownership lease expired")
)

// OwnershipChecker verifies a gateway's fencing token.
type OwnershipChecker interface {
	// Validate returns nil only if gatewayID owns channelID at generation.
	Validate(ctx context.Context, gatewayID, channelID string, generation int64) error
	// ValidateTx repeats that check in the acceptance transaction.
	ValidateTx(ctx context.Context, tx *sql.Tx, gatewayID, channelID string, generation int64) error
}

// Check is an extra acceptance rule (spam protection, content policies). Checks
// run in order after the built-in ones; the first rejection wins.
type Check func(ctx context.Context, n *Normalized) *Rejection

// Accepted describes a message that is about to be committed.
type Accepted struct {
	GlobalID string
	Message  *Normalized
}

// AcceptHook runs inside the acceptance transaction, after the message is
// stored. Routing uses it to create delivery records so that the message and
// its deliveries commit atomically. It returns how many
// deliveries it created. An error rolls the whole acceptance back.
type AcceptHook func(ctx context.Context, tx *sql.Tx, a *Accepted) (deliveries int, err error)

// Metrics is the bounded counter interface used by message processing.
type Metrics interface{ Inc(string) }

const (
	banCacheTTL   = 5 * time.Second
	banCacheLimit = 10000
)

type cachedBan struct {
	validUntil int64
	expiresAt  int64
}

// Acknowledgement statuses.
const (
	// StatusAccepted means the message is stored and has nothing to deliver.
	StatusAccepted = "ACCEPTED"
	// StatusQueued means the message is stored and its deliveries are queued.
	StatusQueued = "QUEUED"
)

// Result is the outcome of accepting a message.
type Result struct {
	GlobalMessageID string
	Status          string
	// Duplicate is true when the event had already been accepted; the existing
	// result is returned and nothing new is created.
	Duplicate bool
}

// EditEvent identifies a source Discord message and its updated content.
type EditEvent struct {
	OwnershipGeneration int64  `json:"ownership_generation"`
	GuildID             string `json:"guild_id"`
	ChannelID           string `json:"channel_id"`
	MessageID           string `json:"message_id"`
	Content             string `json:"content"`
}

// DeleteEvent identifies a source Discord message to remove from the network.
type DeleteEvent struct {
	OwnershipGeneration int64  `json:"ownership_generation"`
	GuildID             string `json:"guild_id"`
	ChannelID           string `json:"channel_id"`
	MessageID           string `json:"message_id"`
}

// Processor accepts messages from gateways.
type Processor struct {
	db          *database.DB
	messages    *Store
	own         OwnershipChecker
	retention   time.Duration
	log         zerolog.Logger
	now         func() time.Time
	metrics     Metrics
	policy      Policy
	rateLimiter *ratelimit.Limiter
	banMu       sync.Mutex
	banCache    map[string]cachedBan
	banMax      int

	// Checks are extra rules run after the built-in ones.
	Checks []Check
	// OnAccepted runs inside the acceptance transaction. Optional.
	OnAccepted AcceptHook
	// Wake runs after a commit that created deliveries, to nudge delivery
	// workers. Optional.
	Wake func()
	// OnUserUpdate invalidates cached profile data after an accepted message.
	OnUserUpdate func(userID string)
}

// NewProcessor creates a processor. Stored content expires after retention.
func NewProcessor(db *database.DB, own OwnershipChecker, retention time.Duration, log zerolog.Logger) *Processor {
	return &Processor{
		db: db, messages: NewStore(db), own: own, retention: retention, log: log,
		now: time.Now, banCache: make(map[string]cachedBan), banMax: banCacheLimit,
		policy: defaultPolicy(), rateLimiter: ratelimit.New(banCacheLimit, time.Hour),
	}
}

// SetBanCacheMaxEntries bounds cached active-ban decisions.
func (p *Processor) SetBanCacheMaxEntries(n int) {
	if n < 1 {
		return
	}
	p.banMu.Lock()
	p.banMax = n
	clear(p.banCache)
	p.banMu.Unlock()
}

// InvalidateBan removes a cached active-ban decision after a moderation change.
func (p *Processor) InvalidateBan(userID string) {
	p.banMu.Lock()
	delete(p.banCache, userID)
	p.banMu.Unlock()
}

// SetClock replaces the clock (tests).
func (p *Processor) SetClock(now func() time.Time) { p.now = now }

// SetMetrics enables low-cardinality message counters.
func (p *Processor) SetMetrics(m Metrics) {
	p.metrics = m
	p.messages.SetMetrics(m)
}

func rejectCode(code apierrors.Code, message string) *Rejection {
	return &Rejection{Code: code, Message: message}
}

type channelState struct {
	guildID     string
	status      string
	guildStatus string
}

// Create runs the acceptance pipeline for a message_create event.
//
// It returns a *Rejection for anything the client did wrong, and a plain error
// for internal failures. A message is acknowledged only after it is durably
// committed.
func (p *Processor) Create(ctx context.Context, gatewayID string, ev CreateEvent) (out *Result, retErr error) {
	started := time.Now()
	if p.metrics != nil {
		p.metrics.Inc("messages_received_total")
		defer func() {
			if observer, ok := p.metrics.(interface{ Observe(string, time.Duration) }); ok {
				observer.Observe("message_processing_seconds", time.Since(started))
			}
			if _, ok := errors.AsType[*Rejection](retErr); ok {
				p.metrics.Inc("messages_rejected_total")
			} else if retErr == nil && out != nil {
				p.metrics.Inc("messages_processed_total")
			}
		}()
	}
	now := p.now()

	// Validate the packet before using any client-supplied identifiers.
	n, rj := Validate(ev, now)
	if rj != nil {
		return nil, rj
	}

	// The session is already authenticated; this fencing check confirms that
	// the gateway still owns the channel at the generation it quotes.
	if err := p.own.Validate(ctx, gatewayID, n.ChannelID, ev.OwnershipGeneration); err != nil {
		switch {
		case errors.Is(err, ErrNotOwner):
			return nil, rejectCode(apierrors.GatewayNotOwner, "this gateway does not own the channel at that generation")
		case errors.Is(err, ErrOwnershipExpired):
			return nil, rejectCode(apierrors.OwnershipExpired, "ownership lease expired")
		}
		return nil, err
	}

	// Confirm that the owned channel is registered, belongs to this guild, and
	// is not suspended before accepting the event.
	cs, err := p.channelState(ctx, n.ChannelID)
	if err != nil {
		return nil, err
	}
	switch {
	case cs == nil:
		return nil, rejectCode(apierrors.ResourceNotFound, "channel is not registered")
	case cs.guildID != n.GuildID:
		return nil, reject("guild_id does not match the channel's guild")
	case cs.guildStatus == "SUSPENDED":
		return nil, rejectCode(apierrors.GuildSuspended, "this guild is suspended from the network")
	case cs.status == "SUSPENDED":
		return nil, rejectCode(apierrors.ChannelSuspended, "this channel is suspended from the network")
	}

	// Return an existing result before applying moderation or rate limits. A
	// retry after a lost acknowledgement must not create another delivery.
	if res, ok, err := p.existing(ctx, p.db.Reader, n.GuildID, n.SourceMessageID); err != nil {
		return nil, err
	} else if ok {
		return res, nil
	}

	// Messages written by this network's own webhooks must never re-enter it.
	if isHook, err := p.isOurWebhook(ctx, n.Author.ID); err != nil {
		return nil, err
	} else if isHook {
		return nil, reject("messages sent by webhooks are not forwarded")
	}

	// Apply bans and restrictions before the configurable policies.
	if banned, err := p.isBanned(ctx, n.Author.ID, now.Unix()); err != nil {
		return nil, err
	} else if banned {
		return nil, rejectCode(apierrors.UserBanned, "this user cannot participate in global chat")
	}
	if restricted, err := p.isRestricted(ctx, n.Author.ID, n.GuildID, n.ChannelID, now.Unix()); err != nil {
		return nil, err
	} else if restricted {
		return nil, rejectCode(apierrors.UserRestricted, "this user cannot participate in this guild's global chat")
	}

	// Additional application-specific checks run in registration order.
	for _, c := range p.Checks {
		if rj := c(ctx, n); rj != nil {
			return nil, rj
		}
	}

	// Generate a candidate ID, then atomically store the message and all
	// destination deliveries. The duplicate check inside the transaction is
	// authoritative when two gateways submit the same event concurrently.
	id, err := NewGlobalID(now)
	if err != nil {
		return nil, err
	}
	var result *Result
	var policyRejection *Rejection
	err = p.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := p.validateOwnershipTx(ctx, tx, gatewayID, n.ChannelID, ev.OwnershipGeneration); err != nil {
			if rejection := ownershipRejection(err); rejection != nil {
				return rejection
			}
			return err
		}
		cs, err := p.channelStateTx(ctx, tx, n.ChannelID)
		if err != nil {
			return err
		}
		if rejection := validateChannelState(cs, n.GuildID); rejection != nil {
			return rejection
		}
		// A duplicate replay must not consume rate-limit quota or be rejected by
		// a policy that changed after its original acceptance.
		if res, ok, err := p.existing(ctx, tx, n.GuildID, n.SourceMessageID); err != nil {
			return err
		} else if ok {
			result = res
			return nil
		}
		// Enforce built-in content and frequency policies only for new events.
		if policyRejection = p.checkPolicy(n, now); policyRejection != nil {
			return policyRejection
		}
		if err := p.store(ctx, tx, id, n, now); err != nil {
			return err
		}
		deliveries := 0
		if p.OnAccepted != nil {
			// The hook writes routing and delivery rows in this transaction, so
			// a message can never commit without its accepted destination set.
			if deliveries, err = p.OnAccepted(ctx, tx, &Accepted{GlobalID: id, Message: n}); err != nil {
				return fmt.Errorf("accept hook: %w", err)
			}
		}
		result = &Result{GlobalMessageID: id, Status: StatusAccepted}
		if deliveries > 0 {
			result.Status = StatusQueued
		}
		return nil
	})
	if err != nil {
		if policyRejection != nil {
			return nil, policyRejection
		}
		return nil, err
	}
	if !result.Duplicate && p.OnUserUpdate != nil {
		p.OnUserUpdate(n.Author.ID)
	}

	// Only after commit is it safe to acknowledge the message and wake workers.
	if !result.Duplicate && result.Status == StatusQueued && p.Wake != nil {
		p.Wake()
	}
	p.log.Info().
		Str("component", "message").Str("operation", "accept").
		Str("gateway_id", gatewayID).Str("global_message_id", result.GlobalMessageID).
		Bool("duplicate", result.Duplicate).Str("status", result.Status).Str("result", "ok").
		Msg("message accepted")
	return result, nil
}

// EditSource updates an accepted message from its owning gateway.
func (p *Processor) EditSource(ctx context.Context, gatewayID string, ev EditEvent, requestID string) (*Result, error) {
	var id string
	content := clampRunes(ev.Content, maxContentRunes)
	err := p.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var rejection *Rejection
		var err error
		id, rejection, err = p.sourceMessageTx(ctx, tx, gatewayID, ev.GuildID, ev.ChannelID, ev.MessageID, ev.OwnershipGeneration)
		if err != nil || rejection != nil {
			return firstSourceError(rejection, err)
		}
		return p.messages.ModerateEditTx(ctx, tx, "gateway:"+gatewayID, id, content, "", requestID)
	})
	if err != nil {
		return nil, sourceStoreError(err)
	}
	p.messages.recordModerationSuccess()
	if p.Wake != nil {
		p.Wake()
	}
	return &Result{GlobalMessageID: id, Status: "EDIT_QUEUED"}, nil
}

// DeleteSource removes an accepted message from the network for its owner.
func (p *Processor) DeleteSource(ctx context.Context, gatewayID string, ev DeleteEvent, requestID string) (*Result, error) {
	var id string
	err := p.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var rejection *Rejection
		var err error
		id, rejection, err = p.sourceMessageTx(ctx, tx, gatewayID, ev.GuildID, ev.ChannelID, ev.MessageID, ev.OwnershipGeneration)
		if err != nil || rejection != nil {
			return firstSourceError(rejection, err)
		}
		return p.messages.ModerateDeleteTx(ctx, tx, "gateway:"+gatewayID, id, "", requestID)
	})
	if err != nil {
		return nil, sourceStoreError(err)
	}
	p.messages.recordModerationSuccess()
	if p.Wake != nil {
		p.Wake()
	}
	return &Result{GlobalMessageID: id, Status: "DELETE_REQUESTED"}, nil
}

func (p *Processor) sourceMessageTx(ctx context.Context, tx *sql.Tx, gatewayID, guildID, channelID, sourceID string, generation int64) (string, *Rejection, error) {
	if !auth.ValidGuildID(guildID) || !auth.ValidGuildID(channelID) || !auth.ValidGuildID(sourceID) {
		return "", reject("guild_id, channel_id and message_id must be numeric Discord IDs"), nil
	}
	if generation < 1 {
		return "", reject("ownership_generation must be positive"), nil
	}
	if err := p.validateOwnershipTx(ctx, tx, gatewayID, channelID, generation); err != nil {
		if rejection := ownershipRejection(err); rejection != nil {
			return "", rejection, nil
		}
		return "", nil, err
	}
	cs, err := p.channelStateTx(ctx, tx, channelID)
	if err != nil {
		return "", nil, err
	}
	if rejection := validateChannelState(cs, guildID); rejection != nil {
		return "", rejection, nil
	}
	var id string
	err = tx.QueryRowContext(ctx, `
		SELECT id FROM messages
		WHERE source_guild_id = ? AND source_channel_id = ? AND source_message_id = ?`,
		guildID, channelID, sourceID).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", rejectCode(apierrors.ResourceNotFound, "source message is not registered"), nil
	}
	if err != nil {
		return "", nil, fmt.Errorf("find source message: %w", err)
	}
	return id, nil, nil
}

func (p *Processor) validateOwnershipTx(ctx context.Context, tx *sql.Tx, gatewayID, channelID string, generation int64) error {
	return p.own.ValidateTx(ctx, tx, gatewayID, channelID, generation)
}

func ownershipRejection(err error) *Rejection {
	switch {
	case errors.Is(err, ErrNotOwner):
		return rejectCode(apierrors.GatewayNotOwner, "this gateway does not own the channel at that generation")
	case errors.Is(err, ErrOwnershipExpired):
		return rejectCode(apierrors.OwnershipExpired, "ownership lease expired")
	default:
		return nil
	}
}

func firstSourceError(rj *Rejection, err error) error {
	if rj != nil {
		return rj
	}
	return err
}

func sourceStoreError(err error) error {
	var invalid *auth.InvalidInputError
	var conflict *auth.ConflictError
	switch {
	case errors.As(err, &invalid):
		return reject("%s", invalid.Message)
	case errors.As(err, &conflict):
		return rejectCode(apierrors.ResourceConflict, conflict.Message)
	case errors.Is(err, auth.ErrNotFound):
		return rejectCode(apierrors.ResourceNotFound, "source message is not registered")
	default:
		return err
	}
}

func (p *Processor) channelState(ctx context.Context, channelID string) (*channelState, error) {
	var cs channelState
	err := p.db.Reader.QueryRowContext(ctx, `
		SELECT c.guild_id, c.status, g.status FROM channels c JOIN guilds g ON g.guild_id = c.guild_id
		WHERE c.channel_id = ?`, channelID).Scan(&cs.guildID, &cs.status, &cs.guildStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load channel: %w", err)
	}
	return &cs, nil
}

func (p *Processor) channelStateTx(ctx context.Context, tx *sql.Tx, channelID string) (*channelState, error) {
	var cs channelState
	err := tx.QueryRowContext(ctx, `
		SELECT c.guild_id, c.status, g.status FROM channels c JOIN guilds g ON g.guild_id = c.guild_id
		WHERE c.channel_id = ?`, channelID).Scan(&cs.guildID, &cs.status, &cs.guildStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load channel: %w", err)
	}
	return &cs, nil
}

func validateChannelState(cs *channelState, guildID string) *Rejection {
	switch {
	case cs == nil:
		return rejectCode(apierrors.ResourceNotFound, "channel is not registered")
	case cs.guildID != guildID:
		return reject("guild_id does not match the channel's guild")
	case cs.guildStatus == "SUSPENDED":
		return rejectCode(apierrors.GuildSuspended, "this guild is suspended from the network")
	case cs.status == "SUSPENDED":
		return rejectCode(apierrors.ChannelSuspended, "this channel is suspended from the network")
	default:
		return nil
	}
}

func (p *Processor) isOurWebhook(ctx context.Context, authorID string) (bool, error) {
	var n int
	if err := p.db.Reader.QueryRowContext(ctx, `SELECT count(*) FROM webhooks WHERE webhook_id = ?`, authorID).Scan(&n); err != nil {
		return false, fmt.Errorf("check webhook author: %w", err)
	}
	return n > 0, nil
}

func (p *Processor) isBanned(ctx context.Context, userID string, now int64) (bool, error) {
	p.banMu.Lock()
	if entry, ok := p.banCache[userID]; ok {
		if now < entry.validUntil && (entry.expiresAt == 0 || now < entry.expiresAt) {
			p.banMu.Unlock()
			return true, nil
		}
		delete(p.banCache, userID)
	}
	p.banMu.Unlock()

	var expires sql.NullInt64
	err := p.db.Reader.QueryRowContext(ctx, `
		SELECT expires_at FROM user_bans
		WHERE discord_user_id = ? AND status = 'ACTIVE' AND (expires_at IS NULL OR expires_at > ?)
		ORDER BY id DESC LIMIT 1`, userID, now).Scan(&expires)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check ban: %w", err)
	}
	validUntil := now + int64(banCacheTTL/time.Second)
	expiresAt := int64(0)
	if expires.Valid {
		expiresAt = expires.Int64
		if expiresAt < validUntil {
			validUntil = expiresAt
		}
	}
	p.banMu.Lock()
	if len(p.banCache) >= p.banMax {
		clear(p.banCache)
	}
	p.banCache[userID] = cachedBan{validUntil: validUntil, expiresAt: expiresAt}
	p.banMu.Unlock()
	return true, nil
}

func (p *Processor) isRestricted(ctx context.Context, userID, guildID, channelID string, now int64) (bool, error) {
	var n int
	err := p.db.Reader.QueryRowContext(ctx, `
		SELECT
		  (SELECT count(*) FROM guild_user_restrictions
		   WHERE discord_user_id = ? AND guild_id = ? AND status = 'ACTIVE'
		     AND (expires_at IS NULL OR expires_at > ?))
		  +
		  (SELECT count(*) FROM channel_user_restrictions
		   WHERE discord_user_id = ? AND channel_id = ? AND status = 'ACTIVE'
		     AND (expires_at IS NULL OR expires_at > ?))`,
		userID, guildID, now, userID, channelID, now).Scan(&n)
	if err != nil {
		return false, fmt.Errorf("check guild user restriction: %w", err)
	}
	return n > 0, nil
}

// store writes the message and everything attached to it.
func (p *Processor) store(ctx context.Context, tx *sql.Tx, id string, n *Normalized, now time.Time) error {
	ts := now.Unix()
	a := n.Author
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO users (discord_user_id, username, global_name, avatar_url, bot, first_seen_at, last_seen_at)
		VALUES (?, ?, NULLIF(?, ''), NULLIF(?, ''), ?, ?, ?)
		ON CONFLICT (discord_user_id) DO UPDATE SET
			username = excluded.username, global_name = excluded.global_name, avatar_url = excluded.avatar_url,
			bot = excluded.bot, last_seen_at = excluded.last_seen_at`,
		a.ID, a.Username, a.GlobalName, a.AvatarURL, boolInt(a.Bot), ts, ts); err != nil {
		return fmt.Errorf("upsert user: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO messages (id, source_message_id, source_guild_id, source_channel_id, author_id, content,
		                      reference_message_id, created_at, updated_at, expires_at)
		VALUES (?, ?, ?, ?, ?, ?, NULLIF(?, ''), ?, ?, ?)`,
		id, n.SourceMessageID, n.GuildID, n.ChannelID, a.ID, n.Content, n.ReferenceMessageID,
		n.CreatedAt, ts, now.Add(p.retention).Unix()); err != nil {
		return fmt.Errorf("insert message: %w", err)
	}
	for _, at := range n.Attachments {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO message_attachments (message_id, attachment_id, filename, content_type, size, width, height, original_url, proxy_url)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULLIF(?, ''))`,
			id, at.ID, at.Filename, at.ContentType, at.Size, at.Width, at.Height, at.URL, at.ProxyURL); err != nil {
			return fmt.Errorf("insert attachment: %w", err)
		}
	}
	for _, e := range n.Embeds {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO message_embeds (message_id, embed_index, embed_json) VALUES (?, ?, ?)`, id, e.Index, e.JSON); err != nil {
			return fmt.Errorf("insert embed: %w", err)
		}
	}
	for _, s := range n.Stickers {
		var meta any
		if s.URL != "" {
			meta = `{"url":` + jsonString(s.URL) + `}`
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO message_stickers (message_id, sticker_id, name, format_type, metadata_json) VALUES (?, ?, ?, ?, ?)`,
			id, s.ID, s.Name, s.FormatType, meta); err != nil {
			return fmt.Errorf("insert sticker: %w", err)
		}
	}
	return nil
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
