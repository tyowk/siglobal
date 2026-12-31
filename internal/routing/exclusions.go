package routing

import (
	"context"
	"database/sql"
	"fmt"
	"math"

	"github.com/tyowk/siglobal/internal/audit"
	"github.com/tyowk/siglobal/internal/auth"
)

// Exclusion blocks delivery of one guild's messages to another guild.
type Exclusion struct {
	ID                 int64
	SourceGuildID      string
	DestinationGuildID string
	Reason             *string
	CreatedBy          string
	CreatedAt          int64
}

// AddExclusion records that messages from sourceGuildID must never be
// delivered to destinationGuildID. It takes effect for the next message.
func (r *Router) AddExclusion(ctx context.Context, actorID, sourceGuildID, destinationGuildID, reason, requestID string) (*Exclusion, error) {
	if !auth.ValidGuildID(sourceGuildID) || !auth.ValidGuildID(destinationGuildID) {
		return nil, &auth.InvalidInputError{Message: "source_guild_id and destination_guild_id must be numeric Discord IDs"}
	}
	if sourceGuildID == destinationGuildID {
		return nil, &auth.InvalidInputError{Message: "a guild cannot be excluded from itself"}
	}
	if len(reason) > 500 {
		return nil, &auth.InvalidInputError{Message: "reason is too long (maximum 500 characters)"}
	}
	now := r.now().Unix()
	ex := &Exclusion{SourceGuildID: sourceGuildID, DestinationGuildID: destinationGuildID, CreatedBy: actorID, CreatedAt: now}
	if reason != "" {
		ex.Reason = &reason
	}
	err := r.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var n int
		if err := tx.QueryRowContext(ctx,
			`SELECT count(*) FROM routing_exclusions WHERE source_guild_id = ? AND destination_guild_id = ?`,
			sourceGuildID, destinationGuildID).Scan(&n); err != nil {
			return fmt.Errorf("check exclusion: %w", err)
		}
		if n > 0 {
			return &auth.ConflictError{Message: "this exclusion already exists"}
		}
		res, err := tx.ExecContext(ctx,
			`INSERT INTO routing_exclusions (source_guild_id, destination_guild_id, reason, created_by, created_at) VALUES (?, ?, NULLIF(?, ''), ?, ?)`,
			sourceGuildID, destinationGuildID, reason, actorID, now)
		if err != nil {
			return fmt.Errorf("insert exclusion: %w", err)
		}
		if ex.ID, err = res.LastInsertId(); err != nil {
			return err
		}
		return audit.Write(ctx, tx, audit.Entry{
			ActorID: actorID, Action: "routing.exclusion.create", ResourceType: "routing_exclusion", ResourceID: fmt.Sprint(ex.ID),
			RequestID: requestID, Result: audit.ResultSuccess, At: r.now(),
			Metadata: map[string]any{"source_guild_id": sourceGuildID, "destination_guild_id": destinationGuildID},
		})
	})
	if err != nil {
		return nil, err
	}
	r.Invalidate()
	return ex, nil
}

// RemoveExclusion lifts an exclusion.
func (r *Router) RemoveExclusion(ctx context.Context, actorID string, id int64, requestID string) error {
	err := r.db.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var src, dst string
		err := tx.QueryRowContext(ctx, `SELECT source_guild_id, destination_guild_id FROM routing_exclusions WHERE id = ?`, id).Scan(&src, &dst)
		if err == sql.ErrNoRows {
			return auth.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("load exclusion: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM routing_exclusions WHERE id = ?`, id); err != nil {
			return fmt.Errorf("delete exclusion: %w", err)
		}
		return audit.Write(ctx, tx, audit.Entry{
			ActorID: actorID, Action: "routing.exclusion.delete", ResourceType: "routing_exclusion", ResourceID: fmt.Sprint(id),
			RequestID: requestID, Result: audit.ResultSuccess, At: r.now(),
			Metadata: map[string]any{"source_guild_id": src, "destination_guild_id": dst},
		})
	})
	if err != nil {
		return err
	}
	r.Invalidate()
	return nil
}

// ExclusionFilter narrows ListExclusions.
type ExclusionFilter struct {
	SourceGuildID      string
	DestinationGuildID string
}

// ListExclusions returns one page, ordered by ID.
func (r *Router) ListExclusions(ctx context.Context, opts auth.ListOptions, f ExclusionFilter) ([]Exclusion, int64, error) {
	const cols = `SELECT id, source_guild_id, destination_guild_id, reason, created_by, created_at FROM routing_exclusions `
	where := ` AND (? = '' OR source_guild_id = ?) AND (? = '' OR destination_guild_id = ?)`
	q := cols + `WHERE id > ?` + where + ` ORDER BY id ASC LIMIT ?`
	after := opts.AfterID
	if opts.Desc {
		q = cols + `WHERE id < ?` + where + ` ORDER BY id DESC LIMIT ?`
		if after == 0 {
			after = math.MaxInt64
		}
	}
	rows, err := r.db.Reader.QueryContext(ctx, q, after, f.SourceGuildID, f.SourceGuildID, f.DestinationGuildID, f.DestinationGuildID, opts.Limit+1)
	if err != nil {
		return nil, 0, fmt.Errorf("list exclusions: %w", err)
	}
	defer rows.Close()
	var out []Exclusion
	for rows.Next() {
		var (
			e      Exclusion
			reason sql.NullString
		)
		if err := rows.Scan(&e.ID, &e.SourceGuildID, &e.DestinationGuildID, &reason, &e.CreatedBy, &e.CreatedAt); err != nil {
			return nil, 0, err
		}
		if reason.Valid {
			e.Reason = &reason.String
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	var next int64
	if len(out) > opts.Limit {
		out = out[:opts.Limit]
		next = out[len(out)-1].ID
	}
	return out, next, nil
}
