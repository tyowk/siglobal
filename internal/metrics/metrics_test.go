package metrics

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tyowk/siglobal/internal/database"
)

func TestRetryGaugeCountsOnlyJobsCurrentlyWaitingForRetry(t *testing.T) {
	ctx := context.Background()
	db, err := database.Open(ctx, database.Options{Path: filepath.Join(t.TempDir(), "metrics.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	_, err = db.Writer.ExecContext(ctx, `
		INSERT INTO system_events (event_type, payload_json, created_at)
		VALUES ('Pending', '{}', strftime('%s', 'now') - 60);
		INSERT INTO system_events (event_type, payload_json, created_at, dead_lettered_at, last_error)
		VALUES ('Quarantined', '{}', strftime('%s', 'now') - 90, strftime('%s', 'now'), 'unknown type');
		INSERT INTO users (discord_user_id, username, first_seen_at, last_seen_at) VALUES ('42', 'alice', 1, 1);
		INSERT INTO messages (id, source_message_id, source_guild_id, source_channel_id, author_id, content, created_at, updated_at, expires_at)
		VALUES ('m1', '5001', '100', '1000', '42', 'one', 1, 1, 9999999999),
		       ('m2', '5002', '100', '1000', '42', 'two', 1, 1, 9999999999);
		INSERT INTO message_deliveries (global_message_id, destination_guild_id, destination_channel_id, status, attempts, created_at, updated_at)
		VALUES ('m1', '200', '2000', 'RETRY', 1, 1, 1);
		INSERT INTO delivery_queue (delivery_id, operation, status, attempts, next_attempt_at, created_at, updated_at)
		VALUES (1, 'CREATE', 'RETRY', 1, 1, 1, 1);
		INSERT INTO message_deliveries (global_message_id, destination_guild_id, destination_channel_id, webhook_id, webhook_message_id, status, attempts, created_at, updated_at)
		VALUES ('m2', '200', '2000', '3000', '9000', 'DELIVERED', 3, 1, 1);
		INSERT INTO delivery_queue (delivery_id, operation, status, attempts, next_attempt_at, created_at, updated_at)
		VALUES (2, 'CREATE', 'DELIVERED', 3, 1, 1, 1);`)
	if err != nil {
		t.Fatal(err)
	}

	body, err := New(db).Render(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), "siglobal_delivery_retry_jobs 1\n") {
		t.Fatalf("retry gauge did not count the RETRY job: %s", body)
	}
	for _, metric := range []string{
		"siglobal_pending_system_events 1\n",
		"siglobal_deadletter_system_events 1\n",
	} {
		if !strings.Contains(string(body), metric) {
			t.Errorf("missing system-event gauge %q in:\n%s", metric, body)
		}
	}
}

func TestHistogramsExposeFixedLowCardinalityBuckets(t *testing.T) {
	ctx := context.Background()
	db, err := database.Open(ctx, database.Options{Path: filepath.Join(t.TempDir(), "histograms.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	registry := New(db)
	registry.Observe("message_processing_seconds", 7*time.Millisecond)
	body, err := registry.Render(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{
		"# TYPE siglobal_message_processing_seconds histogram\n",
		`siglobal_message_processing_seconds_bucket{le="0.01"} 1` + "\n",
		`siglobal_message_processing_seconds_bucket{le="+Inf"} 1` + "\n",
		"siglobal_message_processing_seconds_count 1\n",
	} {
		if !strings.Contains(string(body), line) {
			t.Errorf("missing histogram sample %q in:\n%s", line, body)
		}
	}
}
