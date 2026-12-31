package maintenance

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/database"
)

func TestRetentionPreservesActiveDeliveryAndSeparatesContentMetadata(t *testing.T) {
	ctx := context.Background()
	db, err := database.Open(ctx, database.Options{Path: filepath.Join(t.TempDir(), "test.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	now := int64(1_800_000_000)
	if _, err := db.Writer.ExecContext(ctx, `INSERT INTO users (discord_user_id, username, first_seen_at, last_seen_at) VALUES ('42', 'alice', 1, 1)`); err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct {
		id      string
		expires int64
	}{
		{"content", now - 5},
		{"metadata", now - 20},
		{"active", now - 20},
	} {
		if _, err := db.Writer.ExecContext(ctx, `
			INSERT INTO messages (id, source_message_id, source_guild_id, source_channel_id, author_id, content, created_at, updated_at, expires_at)
			VALUES (?, ?, '100', '1001', '42', 'private text', 1, 1, ?)`, row.id, row.id, row.expires); err != nil {
			t.Fatal(err)
		}
	}
	for _, row := range []struct {
		eventType string
		deadAt    int64
	}{
		{"expired", now - 20},
		{"recent", now - 5},
	} {
		if _, err := db.Writer.ExecContext(ctx, `
			INSERT INTO system_events (event_type, payload_json, created_at, dead_lettered_at)
			VALUES (?, '{}', 1, ?)`, row.eventType, row.deadAt); err != nil {
			t.Fatal(err)
		}
	}
	result, err := db.Writer.ExecContext(ctx, `
		INSERT INTO message_deliveries (global_message_id, destination_guild_id, destination_channel_id, status, created_at, updated_at)
		VALUES ('active', '200', '2001', 'PENDING', 1, 1)`)
	if err != nil {
		t.Fatal(err)
	}
	deliveryID, err := result.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Writer.ExecContext(ctx, `
		INSERT INTO delivery_queue (delivery_id, operation, status, next_attempt_at, created_at, updated_at)
		VALUES (?, 'CREATE', 'PENDING', 1, 1, 1)`, deliveryID); err != nil {
		t.Fatal(err)
	}

	cleaner := NewCleaner(db, Retention{Delivery: 10 * time.Second}, zerolog.Nop())
	cleaner.SetClock(func() time.Time { return time.Unix(now, 0).UTC() })
	if err := cleaner.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	var content string
	var purgedAt int64
	if err := db.Reader.QueryRowContext(ctx, `SELECT content, content_purged_at FROM messages WHERE id = 'content'`).Scan(&content, &purgedAt); err != nil {
		t.Fatal(err)
	}
	if content != "" || purgedAt != now {
		t.Fatalf("expired content state = %q/%d", content, purgedAt)
	}
	var count int
	if err := db.Reader.QueryRowContext(ctx, `SELECT count(*) FROM messages WHERE id = 'metadata'`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("expired metadata count = %d, err=%v", count, err)
	}
	if err := db.Reader.QueryRowContext(ctx, `SELECT content FROM messages WHERE id = 'active'`).Scan(&content); err != nil || content != "private text" {
		t.Fatalf("active message changed to %q, err=%v", content, err)
	}
	var quarantined int
	if err := db.Reader.QueryRowContext(ctx, `SELECT count(*) FROM system_events WHERE event_type = 'expired'`).Scan(&quarantined); err != nil || quarantined != 0 {
		t.Fatalf("expired quarantined event count = %d, err=%v", quarantined, err)
	}
	if err := db.Reader.QueryRowContext(ctx, `SELECT count(*) FROM system_events WHERE event_type = 'recent'`).Scan(&quarantined); err != nil || quarantined != 1 {
		t.Fatalf("recent quarantined event count = %d, err=%v", quarantined, err)
	}
}

func TestDisconnectedSessionsUseMultiHourCleanupGrace(t *testing.T) {
	ctx := context.Background()
	db, err := database.Open(ctx, database.Options{Path: filepath.Join(t.TempDir(), "sessions.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	const disconnectedAt = 1_800_000_000
	if _, err := db.Writer.ExecContext(ctx,
		`INSERT INTO gateways (gateway_id, name, created_at) VALUES ('gw', 'bot', ?)`, disconnectedAt); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Writer.ExecContext(ctx, `
		INSERT INTO gateway_sessions
			(session_id, gateway_id, connected_at, disconnected_at, status, process_id, shard_count, shard_ids)
		VALUES ('session', 'gw', ?, ?, 'DISCONNECTED', 'process', 1, '[0]')`,
		disconnectedAt-1, disconnectedAt); err != nil {
		t.Fatal(err)
	}

	now := time.Unix(disconnectedAt+int64((6*time.Hour-time.Second)/time.Second), 0).UTC()
	cleaner := NewCleaner(db, Retention{}, zerolog.Nop())
	cleaner.SetClock(func() time.Time { return now })
	if err := cleaner.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.Reader.QueryRowContext(ctx,
		`SELECT count(*) FROM gateway_sessions WHERE session_id = 'session'`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("session count before grace period = %d, err=%v", count, err)
	}

	now = now.Add(2 * time.Second)
	if err := cleaner.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Reader.QueryRowContext(ctx,
		`SELECT count(*) FROM gateway_sessions WHERE session_id = 'session'`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("session count after grace period = %d, err=%v", count, err)
	}
}

func TestCleanerStopThenStart(t *testing.T) {
	ctx := context.Background()
	db, err := database.Open(ctx, database.Options{Path: filepath.Join(t.TempDir(), "cleaner.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	cleaner := NewCleaner(db, Retention{Interval: time.Hour}, zerolog.Nop())

	cleaner.Start(ctx)
	stopCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := cleaner.Stop(stopCtx); err != nil {
		t.Fatal(err)
	}
	cleaner.Start(ctx)
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		_ = cleaner.Stop(stopCtx)
	})
	if err := cleaner.Ready(ctx); err != nil {
		t.Fatalf("cleaner did not restart: %v", err)
	}
}

func TestCleanerConcurrentStartAndStopIsIdempotent(t *testing.T) {
	ctx := context.Background()
	db, err := database.Open(ctx, database.Options{Path: filepath.Join(t.TempDir(), "cleaner-concurrent.db")})
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	cleaner := NewCleaner(db, Retention{Interval: time.Hour}, zerolog.Nop())

	start := make(chan struct{})
	var starts sync.WaitGroup
	for range 16 {
		starts.Go(func() {
			<-start
			cleaner.Start(ctx)
		})
	}
	close(start)
	starts.Wait()
	if err := cleaner.Ready(ctx); err != nil {
		t.Fatalf("concurrent Start calls failed: %v", err)
	}

	stop := make(chan struct{})
	errs := make(chan error, 16)
	var stops sync.WaitGroup
	for range 16 {
		stops.Go(func() {
			<-stop
			stopCtx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			errs <- cleaner.Stop(stopCtx)
		})
	}
	close(stop)
	stops.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("concurrent Stop failed: %v", err)
		}
	}
	if err := cleaner.Ready(ctx); err == nil {
		t.Fatal("cleaner remained ready after concurrent Stop calls")
	}

	cleaner.Start(ctx)
	stopCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := cleaner.Stop(stopCtx); err != nil {
		t.Fatalf("cleaner did not restart after concurrent stop: %v", err)
	}
}

func TestCleanerStopsWhenParentContextIsCancelled(t *testing.T) {
	ctx := context.Background()
	db, err := database.Open(ctx, database.Options{Path: filepath.Join(t.TempDir(), "cleaner-cancel.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	cleaner := NewCleaner(db, Retention{Interval: time.Hour}, zerolog.Nop())

	entered := make(chan struct{})
	cleaner.runOnce = func(ctx context.Context) error {
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	}
	runCtx, cancelRun := context.WithCancel(ctx)
	cleaner.Start(runCtx)
	<-entered
	cancelRun()
	stopCtx, cancelStop := context.WithTimeout(ctx, time.Second)
	defer cancelStop()
	if err := cleaner.Stop(stopCtx); err != nil {
		t.Fatalf("Stop after parent cancellation: %v", err)
	}
	if err := cleaner.Ready(ctx); err == nil {
		t.Fatal("cleaner remained ready after parent cancellation")
	}

	cleaner.runOnce = cleaner.RunOnce
	cleaner.Start(ctx)
	if err := cleaner.Stop(stopCtx); err != nil {
		t.Fatalf("cleaner did not restart after cancellation: %v", err)
	}
}

func TestCleanerCanBeStoppedAgainAfterStopTimeout(t *testing.T) {
	ctx := context.Background()
	db, err := database.Open(ctx, database.Options{Path: filepath.Join(t.TempDir(), "cleaner-timeout.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	cleaner := NewCleaner(db, Retention{Interval: time.Hour}, zerolog.Nop())

	entered := make(chan struct{})
	release := make(chan struct{})
	cleaner.runOnce = func(context.Context) error {
		close(entered)
		<-release
		return nil
	}
	cleaner.Start(ctx)
	<-entered

	shortStop, cancelShort := context.WithTimeout(ctx, 10*time.Millisecond)
	err = cleaner.Stop(shortStop)
	cancelShort()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first Stop error = %v, want deadline exceeded", err)
	}
	if err := cleaner.Ready(ctx); err != nil {
		t.Fatalf("cleaner reported stopped while cleanup was still running: %v", err)
	}

	close(release)
	retryCtx, cancelRetry := context.WithTimeout(ctx, time.Second)
	defer cancelRetry()
	if err := cleaner.Stop(retryCtx); err != nil {
		t.Fatalf("later Stop did not join the cleanup goroutine: %v", err)
	}
	if err := cleaner.Ready(ctx); err == nil {
		t.Fatal("cleaner remained ready after the later Stop")
	}
}
