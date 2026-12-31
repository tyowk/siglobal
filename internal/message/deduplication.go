package message

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

// queryer is satisfied by *sql.DB and *sql.Tx.
type queryer interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// existing looks up a message already accepted for the same source event
// (UNIQUE source_guild_id + source_message_id). When found, the
// stored result is returned instead of creating anything.
func (p *Processor) existing(ctx context.Context, q queryer, guildID, sourceMessageID string) (*Result, bool, error) {
	var (
		id         string
		deliveries int
	)
	err := q.QueryRowContext(ctx, `
		SELECT m.id, (SELECT count(*) FROM message_deliveries d WHERE d.global_message_id = m.id)
		FROM messages m WHERE m.source_guild_id = ? AND m.source_message_id = ?`, guildID, sourceMessageID).Scan(&id, &deliveries)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("look up existing message: %w", err)
	}
	res := &Result{GlobalMessageID: id, Status: StatusAccepted, Duplicate: true}
	if deliveries > 0 {
		res.Status = StatusQueued
	}
	return res, true, nil
}

func jsonString(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}
