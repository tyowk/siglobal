package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/tyowk/siglobal/internal/database"
)

// sessionStore persists sessions in gateway_sessions.
type sessionStore struct{ db *database.DB }

func (s sessionStore) create(ctx context.Context, sessionID, gatewayID, processID string, shardCount int, shardIDs []int, now int64) error {
	shards, err := json.Marshal(shardIDs)
	if err != nil {
		return fmt.Errorf("encode process shard assignment: %w", err)
	}
	_, err = s.db.Writer.ExecContext(ctx, `
		INSERT INTO gateway_sessions (session_id, gateway_id, process_id, shard_count, shard_ids, connected_at, last_heartbeat_at, status)
		VALUES (?, ?, ?, ?, ?, ?, ?, 'CONNECTED')`, sessionID, gatewayID, processID, shardCount, string(shards), now, now)
	if err != nil {
		return fmt.Errorf("create session: %w", err)
	}
	return nil
}

// reopen marks a resumed session CONNECTED again. It reports whether a row
// existed.
func (s sessionStore) reopen(ctx context.Context, sessionID, gatewayID, processID string, shardCount int, shardIDs []int, now int64) (bool, error) {
	shards, err := json.Marshal(shardIDs)
	if err != nil {
		return false, fmt.Errorf("encode process shard assignment: %w", err)
	}
	res, err := s.db.Writer.ExecContext(ctx, `
		UPDATE gateway_sessions
		SET status = 'CONNECTED', disconnected_at = NULL, last_heartbeat_at = ?,
		    process_id = ?, shard_count = ?, shard_ids = ?
		WHERE session_id = ? AND gateway_id = ? AND process_id = ?`,
		now, processID, shardCount, string(shards), sessionID, gatewayID, processID)
	if err != nil {
		return false, fmt.Errorf("reopen session: %w", err)
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

func (s sessionStore) touch(ctx context.Context, sessionID string, now int64) error {
	res, err := s.db.Writer.ExecContext(ctx,
		`UPDATE gateway_sessions SET last_heartbeat_at = ? WHERE session_id = ? AND status = 'CONNECTED'`, now, sessionID)
	if err != nil {
		return fmt.Errorf("record heartbeat: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("read heartbeat update result: %w", err)
	}
	if n == 0 {
		return errors.New("heartbeat session is no longer connected")
	}
	return nil
}

func (s sessionStore) markDisconnected(ctx context.Context, sessionID string, now int64) error {
	_, err := s.db.Writer.ExecContext(ctx,
		`UPDATE gateway_sessions SET status = 'DISCONNECTED', disconnected_at = ? WHERE session_id = ? AND status = 'CONNECTED'`,
		now, sessionID)
	if err != nil {
		return fmt.Errorf("mark session disconnected: %w", err)
	}
	return nil
}

// disconnectAll closes every session left CONNECTED by a previous process.
func (s sessionStore) disconnectAll(ctx context.Context, now int64) (int64, error) {
	res, err := s.db.Writer.ExecContext(ctx,
		`UPDATE gateway_sessions SET status = 'DISCONNECTED', disconnected_at = ? WHERE status = 'CONNECTED'`, now)
	if err != nil {
		return 0, fmt.Errorf("recover stale sessions: %w", err)
	}
	return res.RowsAffected()
}

// inactiveGateways returns those of ids that are no longer ACTIVE (revoked or
// deleted).
func (s sessionStore) inactiveGateways(ctx context.Context, ids []string) ([]string, error) {
	var out []string
	for _, id := range ids {
		var status string
		err := s.db.Reader.QueryRowContext(ctx, `SELECT status FROM gateways WHERE gateway_id = ?`, id).Scan(&status)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			out = append(out, id)
		case err != nil:
			return nil, fmt.Errorf("check gateway status: %w", err)
		case status != "ACTIVE":
			out = append(out, id)
		}
	}
	return out, nil
}

func (s sessionStore) inactiveAPIKeys(ctx context.Context, ids []int64, now int64) ([]int64, error) {
	var out []int64
	for _, id := range ids {
		var active int
		err := s.db.Reader.QueryRowContext(ctx, `
			SELECT count(*) FROM api_keys k
			JOIN api_key_permissions p ON p.api_key_id = k.id
			WHERE k.id = ? AND k.status = 'ACTIVE' AND (k.expires_at IS NULL OR k.expires_at > ?)
			  AND p.permission = 'gateway.connect' AND p.guild_scope IS NULL`, id, now).Scan(&active)
		if err != nil {
			return nil, fmt.Errorf("check gateway API-key status: %w", err)
		}
		if active == 0 {
			out = append(out, id)
		}
	}
	return out, nil
}
