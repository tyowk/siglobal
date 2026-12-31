package message

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/tyowk/siglobal/internal/audit"
	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
	"github.com/tyowk/siglobal/internal/registry"
)

// Store reads and moderates accepted messages.
type Store struct {
	db      *database.DB
	metrics Metrics
}

// NewStore creates a reader.
func NewStore(db *database.DB) *Store { return &Store{db: db} }

// SetMetrics enables moderation action counters.
func (s *Store) SetMetrics(m Metrics) { s.metrics = m }

// ModerateEdit changes a stored message and queues edits for destinations
// that have already started or completed CREATE.
func (s *Store) ModerateEdit(ctx context.Context, actor, id, content, reason, requestID string) error {
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		return s.ModerateEditTx(ctx, tx, actor, id, content, reason, requestID)
	})
	if err == nil {
		s.recordModerationSuccess()
	}
	return err
}

// ModerateEditTx applies an edit inside the caller's transaction.
func (s *Store) ModerateEditTx(ctx context.Context, tx *sql.Tx, actor, id, content, reason, requestID string) error {
	if !ValidGlobalID(id) {
		return &auth.InvalidInputError{Message: "invalid message id"}
	}
	if !utf8.ValidString(content) || utf8.RuneCountInString(content) > maxContentRunes {
		return &auth.InvalidInputError{Message: "content must be valid text up to 4000 characters"}
	}
	reason = strings.TrimSpace(reason)
	if utf8.RuneCountInString(reason) > 500 {
		return &auth.InvalidInputError{Message: "reason must be at most 500 characters"}
	}
	content = cleanContent(content)
	now := time.Now().UTC().Unix()
	res, err := tx.ExecContext(ctx, `
			UPDATE messages SET content = ?, updated_at = ?
			WHERE id = ? AND deletion_status = 'NONE'
			  AND content_purged_at IS NULL AND expires_at > ?`, content, now, id, now)
	if err != nil {
		return fmt.Errorf("update moderated message: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		var status string
		var purged sql.NullInt64
		var expiresAt int64
		if err := tx.QueryRowContext(ctx,
			`SELECT deletion_status, content_purged_at, expires_at FROM messages WHERE id = ?`, id).
			Scan(&status, &purged, &expiresAt); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return auth.ErrNotFound
			}
			return fmt.Errorf("check moderated message state: %w", err)
		}
		if purged.Valid || expiresAt <= now {
			return &auth.ConflictError{Message: "message content has expired and cannot be edited"}
		}
		return &auth.ConflictError{Message: "message is already pending deletion or deleted"}
	}
	if _, err := tx.ExecContext(ctx, `
			INSERT INTO delivery_queue (delivery_id, operation, status, next_attempt_at, created_at, updated_at)
			SELECT d.id, 'EDIT', 'PENDING', ?, ?, ?
			FROM message_deliveries d
			WHERE d.global_message_id = ? AND d.status IN ('DELIVERED', 'PROCESSING')
			  AND NOT EXISTS (
			    SELECT 1 FROM delivery_queue q
			    WHERE q.delivery_id = d.id AND q.operation = 'EDIT'
			      AND q.status IN ('PENDING', 'PROCESSING', 'RETRY')
			  )`, now, now, now, id); err != nil {
		return fmt.Errorf("queue message edits: %w", err)
	}
	return recordModeration(ctx, tx, actor, "MESSAGE_EDIT", id, reason, requestID, now)
}

// ModerateDelete marks a message for deletion and queues deletions behind any
// in-flight CREATE jobs so a late delivery is removed as well.
func (s *Store) ModerateDelete(ctx context.Context, actor, id, reason, requestID string) error {
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		return s.ModerateDeleteTx(ctx, tx, actor, id, reason, requestID)
	})
	if err == nil {
		s.recordModerationSuccess()
	}
	return err
}

// ModerateDeleteTx applies a deletion inside the caller's transaction.
func (s *Store) ModerateDeleteTx(ctx context.Context, tx *sql.Tx, actor, id, reason, requestID string) error {
	if !ValidGlobalID(id) {
		return &auth.InvalidInputError{Message: "invalid message id"}
	}
	reason = strings.TrimSpace(reason)
	if utf8.RuneCountInString(reason) > 500 {
		return &auth.InvalidInputError{Message: "reason must be at most 500 characters"}
	}
	now := time.Now().UTC().Unix()
	res, err := tx.ExecContext(ctx, `
			UPDATE messages SET deletion_status = 'REQUESTED', updated_at = ?
			WHERE id = ? AND deletion_status = 'NONE'`, now, id)
	if err != nil {
		return fmt.Errorf("request message deletion: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		var exists int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM messages WHERE id = ?`, id).Scan(&exists); err != nil {
			return err
		}
		if exists == 0 {
			return auth.ErrNotFound
		}
		return &auth.ConflictError{Message: "message deletion is already requested"}
	}
	if _, err := tx.ExecContext(ctx, `
			UPDATE delivery_queue SET status = 'CANCELLED', lease_expires_at = NULL, updated_at = ?
			WHERE operation = 'CREATE' AND status IN ('PENDING', 'RETRY')
			  AND delivery_id IN (SELECT id FROM message_deliveries WHERE global_message_id = ?)`,
		now, id); err != nil {
		return fmt.Errorf("cancel unsent message deliveries: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
			UPDATE message_deliveries SET status = 'CANCELLED', updated_at = ?
			WHERE global_message_id = ? AND status IN ('PENDING', 'RETRY')
			  AND EXISTS (
			    SELECT 1 FROM delivery_queue q
			    WHERE q.delivery_id = message_deliveries.id AND q.operation = 'CREATE' AND q.status = 'CANCELLED'
			  )`, now, id); err != nil {
		return fmt.Errorf("cancel unsent delivery mappings: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
			INSERT INTO delivery_queue (delivery_id, operation, status, next_attempt_at, created_at, updated_at)
			SELECT d.id, 'DELETE', 'PENDING', ?, ?, ?
			FROM message_deliveries d
			WHERE d.global_message_id = ? AND d.status IN ('PROCESSING', 'DELIVERED')
			  AND NOT EXISTS (
			    SELECT 1 FROM delivery_queue q
			    WHERE q.delivery_id = d.id AND q.operation = 'DELETE'
				  AND q.status IN ('PENDING', 'PROCESSING', 'RETRY')
			  )`, now, now, now, id); err != nil {
		return fmt.Errorf("queue message deletions: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
			UPDATE messages SET deletion_status = 'DELETED'
			WHERE id = ? AND deletion_status = 'REQUESTED'
			  AND NOT EXISTS (
			    SELECT 1 FROM message_deliveries
			    WHERE global_message_id = ? AND status IN ('PENDING', 'PROCESSING', 'RETRY', 'DELIVERED')
			  )`, id, id); err != nil {
		return fmt.Errorf("complete message deletion without deliveries: %w", err)
	}
	return recordModeration(ctx, tx, actor, "MESSAGE_DELETE", id, reason, requestID, now)
}

func (s *Store) recordModerationSuccess() {
	if s.metrics != nil {
		s.metrics.Inc("moderation_actions_total")
	}
}

func recordModeration(ctx context.Context, tx *sql.Tx, actor, action, id, reason, requestID string, now int64) error {
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO moderation_logs (actor_id, action, target_type, target_id, reason, created_at)
		VALUES (?, ?, 'message', ?, NULLIF(?, ''), ?)`, actor, action, id, reason, now); err != nil {
		return fmt.Errorf("write message moderation history: %w", err)
	}
	return audit.Write(ctx, tx, audit.Entry{
		ActorID: actor, Action: strings.ToLower(strings.ReplaceAll(action, "_", ".")),
		ResourceType: "message", ResourceID: id, RequestID: requestID,
		Result: audit.ResultSuccess, At: time.Unix(now, 0).UTC(),
	})
}

// StoredAuthor is the author as currently recorded.
type StoredAuthor struct {
	ID         string
	Username   string
	GlobalName *string
	AvatarURL  *string
	Bot        bool
}

// StoredMessage is an accepted message with everything attached to it.
type StoredMessage struct {
	ID                 string
	SourceMessageID    string
	GuildID            string
	ChannelID          string
	Author             StoredAuthor
	Content            string
	ReferenceMessageID *string
	Attachments        []Attachment
	Embeds             []json.RawMessage
	Stickers           []Sticker
	CreatedAt          int64
	UpdatedAt          int64
	ExpiresAt          int64
	DeletionStatus     string
}

// Filter narrows List. The IDs refer to the message's source.
type Filter struct {
	GuildID   string
	ChannelID string
	AuthorID  string
}

const messageCols = `m.rowid, m.id, m.source_message_id, m.source_guild_id, m.source_channel_id, m.content, m.reference_message_id,
	m.created_at, m.updated_at, m.expires_at, m.deletion_status,
	u.discord_user_id, u.username, u.global_name, u.avatar_url, u.bot`

func scanMessage(r interface{ Scan(...any) error }) (int64, StoredMessage, error) {
	var (
		rowid int64
		m     StoredMessage
		ref   sql.NullString
		gn    sql.NullString
		av    sql.NullString
		bot   int
	)
	err := r.Scan(&rowid, &m.ID, &m.SourceMessageID, &m.GuildID, &m.ChannelID, &m.Content, &ref,
		&m.CreatedAt, &m.UpdatedAt, &m.ExpiresAt, &m.DeletionStatus,
		&m.Author.ID, &m.Author.Username, &gn, &av, &bot)
	if err != nil {
		return 0, m, err
	}
	if ref.Valid {
		m.ReferenceMessageID = &ref.String
	}
	if gn.Valid {
		m.Author.GlobalName = &gn.String
	}
	if av.Valid {
		m.Author.AvatarURL = &av.String
	}
	m.Author.Bot = bot == 1
	return rowid, m, nil
}

// Get returns one message by its global ID.
func (s *Store) Get(ctx context.Context, id string) (*StoredMessage, error) {
	_, m, err := scanMessage(s.db.Reader.QueryRowContext(ctx,
		`SELECT `+messageCols+` FROM messages m JOIN users u ON u.discord_user_id = m.author_id WHERE m.id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, auth.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get message: %w", err)
	}
	msgs := []StoredMessage{m}
	if err := s.attach(ctx, msgs); err != nil {
		return nil, err
	}
	return &msgs[0], nil
}

// List returns one page of messages, newest or oldest first by acceptance
// order. opts.Status filters on deletion status.
func (s *Store) List(ctx context.Context, opts auth.ListOptions, scope registry.Scope, f Filter) ([]StoredMessage, int64, error) {
	where := ` AND (? = '' OR m.deletion_status = ?) AND (? = '' OR m.source_guild_id = ?)
	           AND (? = '' OR m.source_channel_id = ?) AND (? = '' OR m.author_id = ?)`
	args := []any{opts.Status, opts.Status, f.GuildID, f.GuildID, f.ChannelID, f.ChannelID, f.AuthorID, f.AuthorID}
	if scope.Restricted {
		if len(scope.GuildIDs) == 0 {
			where += ` AND 1 = 0`
		} else {
			where += ` AND m.source_guild_id IN (?` + strings.Repeat(",?", len(scope.GuildIDs)-1) + `)`
			for _, g := range scope.GuildIDs {
				args = append(args, g)
			}
		}
	}
	cursor, dir, op := opts.AfterID, "ASC", ">"
	if opts.Desc {
		dir, op = "DESC", "<"
		if cursor == 0 {
			cursor = math.MaxInt64
		}
	}
	q := `SELECT ` + messageCols + ` FROM messages m JOIN users u ON u.discord_user_id = m.author_id
	      WHERE m.rowid ` + op + ` ?` + where + ` ORDER BY m.rowid ` + dir + ` LIMIT ?`
	rows, err := s.db.Reader.QueryContext(ctx, q, append(append([]any{cursor}, args...), opts.Limit+1)...)
	if err != nil {
		return nil, 0, fmt.Errorf("list messages: %w", err)
	}
	defer rows.Close()
	var (
		out    []StoredMessage
		rowids []int64
	)
	for rows.Next() {
		rowid, m, err := scanMessage(rows)
		if err != nil {
			return nil, 0, err
		}
		out, rowids = append(out, m), append(rowids, rowid)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	var next int64
	if len(out) > opts.Limit {
		out, rowids = out[:opts.Limit], rowids[:opts.Limit]
		next = rowids[len(rowids)-1]
	}
	if err := s.attach(ctx, out); err != nil {
		return nil, 0, err
	}
	return out, next, nil
}

// attach loads attachments, embeds and stickers for the messages in three
// queries, however many messages there are.
func (s *Store) attach(ctx context.Context, msgs []StoredMessage) error {
	if len(msgs) == 0 {
		return nil
	}
	idx := make(map[string]int, len(msgs))
	args := make([]any, len(msgs))
	for i := range msgs {
		idx[msgs[i].ID] = i
		args[i] = msgs[i].ID
		msgs[i].Attachments, msgs[i].Embeds, msgs[i].Stickers = []Attachment{}, []json.RawMessage{}, []Sticker{}
	}
	in := `(?` + strings.Repeat(",?", len(args)-1) + `)`

	rows, err := s.db.Reader.QueryContext(ctx, `
		SELECT message_id, attachment_id, filename, content_type, size, width, height, original_url, proxy_url
		FROM message_attachments WHERE message_id IN `+in+` ORDER BY id`, args...)
	if err != nil {
		return fmt.Errorf("load attachments: %w", err)
	}
	for rows.Next() {
		var (
			mid    string
			a      Attachment
			ct, pu sql.NullString
			w, h   sql.NullInt64
		)
		if err := rows.Scan(&mid, &a.ID, &a.Filename, &ct, &a.Size, &w, &h, &a.URL, &pu); err != nil {
			rows.Close()
			return err
		}
		a.ContentType, a.ProxyURL = ct.String, pu.String
		if w.Valid && h.Valid {
			wi, hi := int(w.Int64), int(h.Int64)
			a.Width, a.Height = &wi, &hi
		}
		msgs[idx[mid]].Attachments = append(msgs[idx[mid]].Attachments, a)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("read attachments: %w", err)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close attachments: %w", err)
	}

	rows, err = s.db.Reader.QueryContext(ctx,
		`SELECT message_id, embed_json FROM message_embeds WHERE message_id IN `+in+` ORDER BY message_id, embed_index`, args...)
	if err != nil {
		return fmt.Errorf("load embeds: %w", err)
	}
	for rows.Next() {
		var mid, js string
		if err := rows.Scan(&mid, &js); err != nil {
			rows.Close()
			return err
		}
		msgs[idx[mid]].Embeds = append(msgs[idx[mid]].Embeds, json.RawMessage(js))
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("read embeds: %w", err)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close embeds: %w", err)
	}

	rows, err = s.db.Reader.QueryContext(ctx,
		`SELECT message_id, sticker_id, name, format_type, metadata_json FROM message_stickers WHERE message_id IN `+in+` ORDER BY id`, args...)
	if err != nil {
		return fmt.Errorf("load stickers: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			mid  string
			st   Sticker
			meta sql.NullString
		)
		if err := rows.Scan(&mid, &st.ID, &st.Name, &st.FormatType, &meta); err != nil {
			return err
		}
		if meta.Valid {
			var m struct {
				URL string `json:"url"`
			}
			if json.Unmarshal([]byte(meta.String), &m) == nil {
				st.URL = m.URL
			}
		}
		msgs[idx[mid]].Stickers = append(msgs[idx[mid]].Stickers, st)
	}
	return rows.Err()
}
