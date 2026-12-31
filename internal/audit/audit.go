// Package audit writes security-relevant records to the append-only
// audit_logs table. Audit logs are separate from application logs.
package audit

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

// Result values for audit entries.
const (
	ResultSuccess = "SUCCESS"
	ResultFailure = "FAILURE"
)

// Execer is satisfied by *sql.Tx and *sql.DB. Pass the caller's transaction so
// the audit record commits atomically with the change it describes.
type Execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// Entry is one audit record. Metadata must never contain secrets.
type Entry struct {
	ActorID      string
	Action       string
	ResourceType string
	ResourceID   string
	RequestID    string
	Result       string
	Metadata     map[string]any
	At           time.Time
}

// Write inserts the entry.
func Write(ctx context.Context, ex Execer, e Entry) error {
	if e.ActorID == "" || e.Action == "" || e.ResourceType == "" {
		return errors.New("audit entry needs actor, action and resource type")
	}
	if e.Result != ResultSuccess && e.Result != ResultFailure {
		return errors.New("audit entry has invalid result")
	}
	if e.At.IsZero() {
		e.At = time.Now()
	}
	var meta any
	if len(e.Metadata) > 0 {
		b, err := json.Marshal(e.Metadata)
		if err != nil {
			return err
		}
		meta = string(b)
	}
	_, err := ex.ExecContext(ctx,
		`INSERT INTO audit_logs (actor_id, action, resource_type, resource_id, request_id, result, metadata_json, created_at)
		 VALUES (?, ?, ?, NULLIF(?, ''), NULLIF(?, ''), ?, ?, ?)`,
		e.ActorID, e.Action, e.ResourceType, e.ResourceID, e.RequestID, e.Result, meta, e.At.UTC().Unix())
	return err
}
