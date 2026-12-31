package systemevents

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/database"
)

func newWorkerTest(t *testing.T) (*database.DB, *Worker) {
	t.Helper()
	ctx := context.Background()
	db, err := database.Open(ctx, database.Options{Path: filepath.Join(t.TempDir(), "events.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return db, New(db, 0, zerolog.Nop())
}

func TestProcessOnceMarksEventsOnlyAfterHandlersSucceed(t *testing.T) {
	db, worker := newWorkerTest(t)
	if _, err := db.Writer.Exec(`INSERT INTO system_events (event_type, resource_id, payload_json, created_at) VALUES ('Test', 'x', '{}', 1)`); err != nil {
		t.Fatal(err)
	}
	fail := true
	if err := worker.Register("Test", func(context.Context, Event) error {
		if fail {
			fail = false
			return errors.New("temporary")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.ProcessOnce(context.Background()); err == nil {
		t.Fatal("handler error was swallowed")
	}
	var processed any
	if err := db.Reader.QueryRow(`SELECT processed_at FROM system_events`).Scan(&processed); err != nil {
		t.Fatal(err)
	}
	if processed != nil {
		t.Fatalf("failed event marked processed: %v", processed)
	}

	if err := worker.ProcessOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := db.Reader.QueryRow(`SELECT processed_at FROM system_events`).Scan(&processed); err != nil {
		t.Fatal(err)
	}
	if processed == nil {
		t.Fatal("successful event not marked processed")
	}
}

func TestHandlerSuccessWithProcessedMarkerFailureReplaysTheEvent(t *testing.T) {
	db, worker := newWorkerTest(t)
	if _, err := db.Writer.Exec(`INSERT INTO system_events (event_type, payload_json, created_at) VALUES ('Replay', '{}', 1)`); err != nil {
		t.Fatal(err)
	}
	calls := 0
	if err := worker.Register("Replay", func(context.Context, Event) error {
		calls++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Writer.Exec(`
		CREATE TRIGGER fail_processed_marker BEFORE UPDATE OF processed_at ON system_events
		WHEN NEW.processed_at IS NOT NULL
		BEGIN SELECT RAISE(FAIL, 'injected processed marker failure'); END`); err != nil {
		t.Fatal(err)
	}
	if err := worker.ProcessOnce(context.Background()); err == nil {
		t.Fatal("processed marker failure was not surfaced")
	}
	if calls != 1 {
		t.Fatalf("handler calls after failed marker = %d, want 1", calls)
	}
	if _, err := db.Writer.Exec(`DROP TRIGGER fail_processed_marker`); err != nil {
		t.Fatal(err)
	}
	if err := worker.ProcessOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("handler calls after replay = %d, want 2", calls)
	}
	var processed any
	if err := db.Reader.QueryRow(`SELECT processed_at FROM system_events WHERE event_type = 'Replay'`).Scan(&processed); err != nil {
		t.Fatal(err)
	}
	if processed == nil {
		t.Fatal("replayed event was not marked processed")
	}
}

func TestPendingEventSurvivesWorkerRestartAndLateHandlerRegistration(t *testing.T) {
	db, first := newWorkerTest(t)
	if _, err := db.Writer.Exec(`INSERT INTO system_events (event_type, payload_json, created_at) VALUES ('Late', '{}', 1)`); err != nil {
		t.Fatal(err)
	}
	if err := first.Register("Late", func(context.Context, Event) error { return errors.New("temporarily unavailable") }); err != nil {
		t.Fatal(err)
	}
	if err := first.ProcessOnce(context.Background()); err == nil {
		t.Fatal("first worker did not report the failed handler")
	}

	second := New(db, time.Second, zerolog.Nop())
	if err := second.Register("Late", func(context.Context, Event) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := second.ProcessOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	var processed any
	if err := db.Reader.QueryRow(`SELECT processed_at FROM system_events WHERE event_type = 'Late'`).Scan(&processed); err != nil {
		t.Fatal(err)
	}
	if processed == nil {
		t.Fatal("event was not recovered after the worker restart")
	}
}

func TestMalformedSystemEventPayloadIsRetriedAndDeadLettered(t *testing.T) {
	db, worker := newWorkerTest(t)
	if _, err := db.Writer.Exec(`PRAGMA ignore_check_constraints = ON`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Writer.Exec(`
		INSERT INTO system_events (event_type, payload_json, created_at)
		VALUES ('Malformed', '{"unfinished":', 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Writer.Exec(`PRAGMA ignore_check_constraints = OFF`); err != nil {
		t.Fatal(err)
	}
	calls := 0
	if err := worker.Register("Malformed", func(context.Context, Event) error {
		calls++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for attempt := 1; attempt <= maxHandlerAttempts; attempt++ {
		if err := worker.ProcessOnce(context.Background()); err == nil {
			t.Fatalf("attempt %d did not surface malformed payload", attempt)
		}
	}
	var attempts int
	var processed, deadLettered, lastError any
	if err := db.Reader.QueryRow(`
		SELECT attempt_count, processed_at, dead_lettered_at, last_error
		FROM system_events WHERE event_type = 'Malformed'`).Scan(&attempts, &processed, &deadLettered, &lastError); err != nil {
		t.Fatal(err)
	}
	if calls != 0 || attempts != maxHandlerAttempts || processed != nil || deadLettered == nil ||
		lastError != "invalid payload JSON" {
		t.Fatalf("malformed event state calls=%d attempts=%d processed=%v dead=%v error=%v",
			calls, attempts, processed, deadLettered, lastError)
	}
}

func TestProcessOnceQuarantinesUnknownTypesWithoutStarvingLaterEvents(t *testing.T) {
	db, worker := newWorkerTest(t)
	if _, err := db.Writer.Exec(`
		INSERT INTO system_events (event_type, resource_id, payload_json, created_at)
		VALUES ('DefinitelyUnknown', 'x', '{}', 1), ('Test', 'y', '{}', 2)`); err != nil {
		t.Fatal(err)
	}
	if err := worker.Register("Test", func(context.Context, Event) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := worker.ProcessOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	var processed, deadLettered any
	if err := db.Reader.QueryRow(`SELECT processed_at, dead_lettered_at FROM system_events WHERE event_type = 'DefinitelyUnknown'`).
		Scan(&processed, &deadLettered); err != nil {
		t.Fatal(err)
	}
	if processed != nil {
		t.Fatalf("unknown event marked processed: %v", processed)
	}
	if deadLettered == nil {
		t.Fatal("unknown event was not quarantined")
	}
	if err := db.Reader.QueryRow(`SELECT processed_at FROM system_events WHERE event_type = 'Test'`).Scan(&processed); err != nil {
		t.Fatal(err)
	}
	if processed == nil {
		t.Fatal("event after unknown type was starved")
	}
}

func TestProcessOnceQuarantinesRepeatedHandlerFailure(t *testing.T) {
	db, worker := newWorkerTest(t)
	if _, err := db.Writer.Exec(`
		INSERT INTO system_events (event_type, resource_id, payload_json, created_at)
		VALUES ('Poison', 'x', '{}', 1), ('Later', 'y', '{}', 2)`); err != nil {
		t.Fatal(err)
	}
	if err := worker.Register("Poison", func(context.Context, Event) error { return errors.New("temporary") }); err != nil {
		t.Fatal(err)
	}
	if err := worker.Register("Later", func(context.Context, Event) error { return nil }); err != nil {
		t.Fatal(err)
	}
	for attempt := 1; attempt <= maxHandlerAttempts; attempt++ {
		if err := worker.ProcessOnce(context.Background()); err == nil {
			t.Fatalf("attempt %d did not surface handler failure", attempt)
		}
	}
	var attempts int
	var deadLettered, processed any
	if err := db.Reader.QueryRow(`SELECT attempt_count, dead_lettered_at, processed_at FROM system_events WHERE event_type = 'Poison'`).
		Scan(&attempts, &deadLettered, &processed); err != nil {
		t.Fatal(err)
	}
	if attempts != maxHandlerAttempts || deadLettered == nil || processed != nil {
		t.Fatalf("poison event state attempts=%d dead_lettered=%v processed=%v", attempts, deadLettered, processed)
	}
	if err := worker.ProcessOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := db.Reader.QueryRow(`SELECT processed_at FROM system_events WHERE event_type = 'Later'`).Scan(&processed); err != nil {
		t.Fatal(err)
	}
	if processed == nil {
		t.Fatal("event after poison event was starved")
	}
}

func TestProcessOnceAcknowledgesKnownHandlerlessTypes(t *testing.T) {
	for _, eventType := range []string{"GuildSuspended", "GuildReinstated", "ChannelSuspended", "ChannelReinstated"} {
		db, worker := newWorkerTest(t)
		if _, err := db.Writer.Exec(`INSERT INTO system_events (event_type, resource_id, payload_json, created_at) VALUES (?, 'x', '{}', 1)`, eventType); err != nil {
			t.Fatal(err)
		}
		if err := worker.ProcessOnce(context.Background()); err != nil {
			t.Fatalf("%s: %v", eventType, err)
		}
		var processed any
		if err := db.Reader.QueryRow(`SELECT processed_at FROM system_events`).Scan(&processed); err != nil {
			t.Fatal(err)
		}
		if processed == nil {
			t.Fatalf("%s was not acknowledged", eventType)
		}
	}
}

func TestProcessOnceRecoversFromHandlerPanic(t *testing.T) {
	db, worker := newWorkerTest(t)
	if _, err := db.Writer.Exec(`INSERT INTO system_events (event_type, payload_json, created_at) VALUES ('Panic', '{}', 1)`); err != nil {
		t.Fatal(err)
	}
	if err := worker.Register("Panic", func(context.Context, Event) error { panic("sensitive panic value") }); err != nil {
		t.Fatal(err)
	}
	for range maxHandlerAttempts {
		if err := worker.ProcessOnce(context.Background()); err == nil {
			t.Fatal("handler panic was not surfaced as a failure")
		}
	}
	var deadLettered, lastError any
	if err := db.Reader.QueryRow(`SELECT dead_lettered_at, last_error FROM system_events WHERE event_type = 'Panic'`).
		Scan(&deadLettered, &lastError); err != nil {
		t.Fatal(err)
	}
	if deadLettered == nil || lastError != "handler returned an error" {
		t.Fatalf("panic quarantine state: dead_lettered=%v last_error=%v", deadLettered, lastError)
	}
}

func TestWorkerCanRestartAfterStop(t *testing.T) {
	_, worker := newWorkerTest(t)
	for range 2 {
		ctx, cancel := context.WithCancel(context.Background())
		worker.Start(ctx)
		worker.Start(ctx)
		stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
		if err := worker.Stop(stopCtx); err != nil {
			stopCancel()
			cancel()
			t.Fatal(err)
		}
		stopCancel()
		cancel()
	}
}

func TestRegisterRejectsMissingHandler(t *testing.T) {
	_, worker := newWorkerTest(t)
	if err := worker.Register("Missing", nil); err == nil {
		t.Fatal("nil handler was accepted")
	}
	if err := worker.Register(" ", func(context.Context, Event) error { return nil }); err == nil {
		t.Fatal("empty event type was accepted")
	}
}
