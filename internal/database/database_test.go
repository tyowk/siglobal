package database

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func openDB(t *testing.T) *DB {
	t.Helper()
	d, err := Open(context.Background(), Options{Path: filepath.Join(t.TempDir(), "data", "test.db")})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d
}

func openMigrated(t *testing.T) *DB {
	t.Helper()
	d := openDB(t)
	if err := d.Migrate(context.Background()); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return d
}

func exec(t *testing.T, d *DB, q string, args ...any) error {
	t.Helper()
	_, err := d.Writer.ExecContext(context.Background(), q, args...)
	return err
}

func mustExec(t *testing.T, d *DB, q string, args ...any) {
	t.Helper()
	if err := exec(t, d, q, args...); err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
}

func TestOpenAppliesPragmasAndPermissions(t *testing.T) {
	d := openDB(t)
	ctx := context.Background()

	var mode string
	if err := d.Reader.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil || !strings.EqualFold(mode, "wal") {
		t.Fatalf("journal_mode = %q, err = %v", mode, err)
	}
	var busy int
	if err := d.Writer.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busy); err != nil || busy != 5000 {
		t.Fatalf("busy_timeout = %d, err = %v", busy, err)
	}
	if got := d.Writer.Stats().MaxOpenConnections; got != 1 {
		t.Fatalf("writer max conns = %d, want 1", got)
	}

	info, err := os.Stat(d.path)
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("db file perm = %o, want 600", perm)
	}
	dirInfo, err := os.Stat(filepath.Dir(d.path))
	if err != nil {
		t.Fatal(err)
	}
	if perm := dirInfo.Mode().Perm(); perm != 0o700 {
		t.Fatalf("data dir perm = %o, want 700", perm)
	}
}

func TestOpenRestrictsPermissionsOfExistingDatabaseFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "existing.db")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	d, err := Open(context.Background(), Options{Path: path})
	if err != nil {
		t.Fatalf("open existing database: %v", err)
	}
	defer d.Close()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("existing database permissions = %o, want 600", got)
	}
}

func TestOpenRejectsEmptyPath(t *testing.T) {
	if _, err := Open(context.Background(), Options{}); err == nil {
		t.Fatal("expected error")
	}
}

func TestOpenHandlesSpecialCharactersInPath(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "my data#1 100%")
	d, err := Open(context.Background(), Options{Path: filepath.Join(dir, "s g.db")})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer d.Close()
	if _, err := os.Stat(filepath.Join(dir, "s g.db")); err != nil {
		t.Fatalf("database not created at requested path: %v", err)
	}
}

func TestMigrateIsRepeatable(t *testing.T) {
	d := openDB(t)
	ctx := context.Background()

	if err := d.CheckMigrations(ctx); err == nil {
		t.Fatal("fresh database must not pass the migration check")
	}
	for i := range 3 {
		if err := d.Migrate(ctx); err != nil {
			t.Fatalf("migrate run %d: %v", i+1, err)
		}
	}
	latest, err := LatestVersion()
	if err != nil || latest == 0 {
		t.Fatalf("latest = %d, err = %v", latest, err)
	}
	v, dirty, err := d.MigrationState(ctx)
	if err != nil || dirty || v != latest {
		t.Fatalf("state = %d dirty=%v err=%v, want %d clean", v, dirty, err, latest)
	}
	if err := d.CheckMigrations(ctx); err != nil {
		t.Fatalf("check: %v", err)
	}

	var n int
	err = d.Reader.QueryRowContext(ctx,
		"SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name <> 'schema_migrations'").Scan(&n)
	if err != nil || n != 25 {
		t.Fatalf("tables = %d, err = %v, want 25", n, err)
	}
}

func TestDirtySchemaIsDetectedAndBlocksMigration(t *testing.T) {
	d := openMigrated(t)
	ctx := context.Background()
	mustExec(t, d, "UPDATE schema_migrations SET dirty = 1")

	if err := d.CheckMigrations(ctx); err == nil {
		t.Fatal("dirty schema must fail the check")
	}
	if err := d.Migrate(ctx); err == nil {
		t.Fatal("dirty schema must block migration")
	}
}

func TestCheckMigrationsRejectsPreviousDevelopmentSchemaVersion(t *testing.T) {
	d := openMigrated(t)
	ctx := context.Background()
	mustExec(t, d, "UPDATE schema_migrations SET version = 6")

	if err := d.CheckMigrations(ctx); err == nil || !strings.Contains(err.Error(), "schema version is 6, want 1") {
		t.Fatalf("previous schema version check = %v, want explicit version mismatch", err)
	}
}

func TestMigrateRespectsCancelledContext(t *testing.T) {
	d := openDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := d.Migrate(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
}

func TestWithTxCommitsAndRollsBack(t *testing.T) {
	d := openMigrated(t)
	ctx := context.Background()
	count := func() int {
		var n int
		if err := d.Reader.QueryRowContext(ctx, "SELECT count(*) FROM guilds").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	insert := func(tx *sql.Tx, id string) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES (?, 'g', 1, 1)", id)
		return err
	}

	if err := d.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error { return insert(tx, "1") }); err != nil {
		t.Fatal(err)
	}
	if count() != 1 {
		t.Fatalf("commit lost: %d rows", count())
	}

	boom := errors.New("boom")
	err := d.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := insert(tx, "2"); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("got %v, want boom", err)
	}
	if count() != 1 {
		t.Fatalf("rollback failed: %d rows", count())
	}

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("panic was swallowed")
			}
		}()
		_ = d.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
			if err := insert(tx, "3"); err != nil {
				return err
			}
			panic("kaboom")
		})
	}()
	if count() != 1 {
		t.Fatalf("panic did not roll back: %d rows", count())
	}

	// The writer connection must be usable again after rollback and panic.
	if err := d.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error { return insert(tx, "4") }); err != nil {
		t.Fatalf("writer unusable after panic: %v", err)
	}
}

func TestWithTxDoesNotReportSuccessWhenSQLiteRunsOutOfPages(t *testing.T) {
	d := openDB(t)
	ctx := context.Background()
	mustExec(t, d, "CREATE TABLE full_test (value BLOB)")

	var pageCount int
	if err := d.Writer.QueryRowContext(ctx, "PRAGMA page_count").Scan(&pageCount); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Writer.ExecContext(ctx, "PRAGMA max_page_count = "+strconv.Itoa(pageCount+1)); err != nil {
		t.Fatal(err)
	}

	err := d.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO full_test (value) VALUES (zeroblob(1048576))")
		return err
	})
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "full") {
		t.Fatalf("WithTx error = %v, want SQLite full-database error", err)
	}

	var count int
	if err := d.Reader.QueryRowContext(ctx, "SELECT count(*) FROM full_test").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("failed transaction left %d rows committed", count)
	}
}

func TestWriteTransactionTakesWriteLockImmediately(t *testing.T) {
	d := openMigrated(t)
	ctx := context.Background()

	other, err := sql.Open(driverName, dsn(d.path, false, 100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()

	err = d.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		// The transaction has not written anything yet. With BEGIN IMMEDIATE it
		// already holds the write lock, so a second writer must time out.
		_, werr := other.ExecContext(ctx, "INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES ('x', 'x', 1, 1)")
		if werr == nil {
			t.Error("second writer succeeded: transaction is not BEGIN IMMEDIATE")
			return nil
		}
		msg := strings.ToLower(werr.Error())
		if !strings.Contains(msg, "locked") && !strings.Contains(msg, "busy") {
			t.Errorf("unexpected error: %v", werr)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestReaderIsNotBlockedByWriteTransaction(t *testing.T) {
	d := openMigrated(t)
	ctx := context.Background()

	err := d.WithTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES ('1', 'g', 1, 1)"); err != nil {
			return err
		}
		var n int
		if err := d.Reader.QueryRowContext(ctx, "SELECT count(*) FROM guilds").Scan(&n); err != nil {
			return err
		}
		if n != 0 {
			t.Errorf("reader saw uncommitted row (n=%d)", n)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestReaderPoolIsReadOnly(t *testing.T) {
	d := openMigrated(t)
	_, err := d.Reader.ExecContext(context.Background(),
		"INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES ('1', 'g', 1, 1)")
	if err == nil {
		t.Fatal("reader pool accepted a write")
	}
}

func TestForeignKeysAreEnforced(t *testing.T) {
	d := openMigrated(t)
	err := exec(t, d, "INSERT INTO channels (channel_id, guild_id, name, registered_at, updated_at) VALUES ('c', 'missing', 'n', 1, 1)")
	if err == nil {
		t.Fatal("channel with unknown guild was accepted")
	}

	mustExec(t, d, "INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES ('g', 'g', 1, 1)")
	mustExec(t, d, "INSERT INTO channels (channel_id, guild_id, name, registered_at, updated_at) VALUES ('c', 'g', 'n', 1, 1)")
	mustExec(t, d, "DELETE FROM guilds WHERE guild_id = 'g'")
	var n int
	if err := d.Reader.QueryRowContext(context.Background(), "SELECT count(*) FROM channels").Scan(&n); err != nil || n != 0 {
		t.Fatalf("channel should cascade with guild: n=%d err=%v", n, err)
	}
}

func seedMessage(t *testing.T, d *DB) {
	t.Helper()
	mustExec(t, d, "INSERT INTO users (discord_user_id, username, first_seen_at, last_seen_at) VALUES ('u1', 'user', 1, 1)")
	mustExec(t, d, `INSERT INTO messages (id, source_message_id, source_guild_id, source_channel_id, author_id, created_at, updated_at, expires_at)
		VALUES ('m1', 's1', 'g1', 'c1', 'u1', 1, 1, 100)`)
}

func TestMessageAndDeliveryUniqueness(t *testing.T) {
	d := openMigrated(t)
	seedMessage(t, d)

	// Duplicate source event: UNIQUE(source_guild_id, source_message_id).
	err := exec(t, d, `INSERT INTO messages (id, source_message_id, source_guild_id, source_channel_id, author_id, created_at, updated_at, expires_at)
		VALUES ('m2', 's1', 'g1', 'c1', 'u1', 1, 1, 100)`)
	if err == nil {
		t.Fatal("duplicate source message accepted")
	}

	// Message authors must exist.
	err = exec(t, d, `INSERT INTO messages (id, source_message_id, source_guild_id, source_channel_id, author_id, created_at, updated_at, expires_at)
		VALUES ('m3', 's3', 'g1', 'c1', 'nobody', 1, 1, 100)`)
	if err == nil {
		t.Fatal("message with unknown author accepted")
	}

	// One logical delivery per (message, destination channel).
	ins := "INSERT INTO message_deliveries (global_message_id, destination_guild_id, destination_channel_id, created_at, updated_at) VALUES ('m1', 'g2', 'c2', 1, 1)"
	mustExec(t, d, ins)
	if err := exec(t, d, ins); err == nil {
		t.Fatal("duplicate logical delivery accepted")
	}

	// DELIVERED requires the destination mapping.
	if err := exec(t, d, "UPDATE message_deliveries SET status = 'DELIVERED'"); err == nil {
		t.Fatal("DELIVERED without webhook mapping accepted")
	}
	mustExec(t, d, "UPDATE message_deliveries SET status = 'DELIVERED', webhook_id = 'w', webhook_message_id = 'wm'")

	// Invalid states are rejected.
	if err := exec(t, d, "UPDATE message_deliveries SET status = 'BOGUS'"); err == nil {
		t.Fatal("invalid delivery status accepted")
	}
}

func TestQueueConstraints(t *testing.T) {
	d := openMigrated(t)
	seedMessage(t, d)
	mustExec(t, d, "INSERT INTO message_deliveries (global_message_id, destination_guild_id, destination_channel_id, created_at, updated_at) VALUES ('m1', 'g2', 'c2', 1, 1)")

	enqueue := func(op, status string) error {
		return exec(t, d, "INSERT INTO delivery_queue (delivery_id, operation, status, next_attempt_at, created_at, updated_at) VALUES (1, ?, ?, 1, 1, 1)", op, status)
	}
	if err := enqueue("CREATE", "PENDING"); err != nil {
		t.Fatal(err)
	}
	if err := enqueue("CREATE", "PENDING"); err == nil {
		t.Fatal("second CREATE job for one delivery accepted")
	}
	if err := enqueue("EDIT", "PENDING"); err != nil {
		t.Fatal(err)
	}
	if err := enqueue("EDIT", "RETRY"); err == nil {
		t.Fatal("two active EDIT jobs for one delivery accepted")
	}
	if err := enqueue("EDIT", "DELIVERED"); err != nil {
		t.Fatalf("finished EDIT jobs must not block history: %v", err)
	}
	if err := enqueue("DELETE", "PROCESSING"); err == nil {
		t.Fatal("PROCESSING job without lease accepted")
	}
	if err := enqueue("PURGE", "PENDING"); err == nil {
		t.Fatal("unknown operation accepted")
	}

	// Deleting the delivery removes its jobs.
	mustExec(t, d, "DELETE FROM message_deliveries")
	var n int
	if err := d.Reader.QueryRowContext(context.Background(), "SELECT count(*) FROM delivery_queue").Scan(&n); err != nil || n != 0 {
		t.Fatalf("queue rows should cascade: n=%d err=%v", n, err)
	}
}

func TestOneActiveBanPerUser(t *testing.T) {
	d := openMigrated(t)
	ban := "INSERT INTO user_bans (discord_user_id, reason, moderator_id, created_at, status) VALUES ('u1', 'r', 'm', 1, ?)"
	mustExec(t, d, ban, "ACTIVE")
	if err := exec(t, d, ban, "ACTIVE"); err == nil {
		t.Fatal("second active ban accepted")
	}
	mustExec(t, d, "UPDATE user_bans SET status = 'REVOKED'")
	mustExec(t, d, ban, "ACTIVE")
}

func TestGatewayAssociationUniqueness(t *testing.T) {
	d := openMigrated(t)
	mustExec(t, d, "INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES ('g', 'g', 1, 1)")
	mustExec(t, d, "INSERT INTO channels (channel_id, guild_id, name, registered_at, updated_at) VALUES ('c', 'g', 'n', 1, 1)")
	mustExec(t, d, "INSERT INTO gateways (gateway_id, name, created_at) VALUES ('gw', 'gw', 1)")

	guildAssoc := "INSERT INTO gateway_associations (gateway_id, guild_id, created_at) VALUES ('gw', 'g', 1)"
	mustExec(t, d, guildAssoc)
	if err := exec(t, d, guildAssoc); err == nil {
		t.Fatal("duplicate guild association accepted")
	}
	chanAssoc := "INSERT INTO gateway_associations (gateway_id, guild_id, channel_id, created_at) VALUES ('gw', 'g', 'c', 1)"
	mustExec(t, d, chanAssoc)
	if err := exec(t, d, chanAssoc); err == nil {
		t.Fatal("duplicate channel association accepted")
	}
}

func TestRevokedStatusRequiresTimestamp(t *testing.T) {
	d := openMigrated(t)
	mustExec(t, d, "INSERT INTO gateways (gateway_id, name, created_at) VALUES ('gw', 'gw', 1)")
	if err := exec(t, d, "UPDATE gateways SET status = 'REVOKED'"); err == nil {
		t.Fatal("REVOKED without revoked_at accepted")
	}
	mustExec(t, d, "UPDATE gateways SET status = 'REVOKED', revoked_at = 5")

	mustExec(t, d, "INSERT INTO api_keys (key_hash, name, owner_id, created_at) VALUES ('h', 'k', 'o', 1)")
	if err := exec(t, d, "UPDATE api_keys SET status = 'REVOKED'"); err == nil {
		t.Fatal("revoked key without revoked_at accepted")
	}
}

func TestAuditAndModerationLogsAreAppendOnly(t *testing.T) {
	d := openMigrated(t)
	mustExec(t, d, "INSERT INTO audit_logs (actor_id, action, resource_type, result, created_at) VALUES ('a', 'x', 'guild', 'SUCCESS', 1)")
	mustExec(t, d, "INSERT INTO moderation_logs (actor_id, action, target_type, target_id, created_at) VALUES ('a', 'ban', 'user', 'u', 1)")

	if err := exec(t, d, "UPDATE audit_logs SET result = 'FAILURE'"); err == nil {
		t.Fatal("audit log update accepted")
	}
	if err := exec(t, d, "UPDATE moderation_logs SET reason = 'changed'"); err == nil {
		t.Fatal("moderation log update accepted")
	}
	// Retention may still delete old rows.
	mustExec(t, d, "DELETE FROM audit_logs")
	mustExec(t, d, "DELETE FROM moderation_logs")
}

func TestJSONColumnsRejectInvalidJSON(t *testing.T) {
	d := openMigrated(t)
	seedMessage(t, d)
	if err := exec(t, d, "INSERT INTO message_embeds (message_id, embed_index, embed_json) VALUES ('m1', 0, '{not json')"); err == nil {
		t.Fatal("invalid embed JSON accepted")
	}
	mustExec(t, d, "INSERT INTO message_embeds (message_id, embed_index, embed_json) VALUES ('m1', 0, '{\"title\":\"t\"}')")
}

func TestOwnershipGenerationMustBePositive(t *testing.T) {
	d := openMigrated(t)
	mustExec(t, d, "INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES ('g', 'g', 1, 1)")
	mustExec(t, d, "INSERT INTO channels (channel_id, guild_id, name, registered_at, updated_at) VALUES ('c', 'g', 'n', 1, 1)")
	mustExec(t, d, "INSERT INTO gateways (gateway_id, name, created_at) VALUES ('gw', 'gw', 1)")
	if err := exec(t, d, "INSERT INTO channel_ownership (channel_id, gateway_id, ownership_generation, lease_expires_at, updated_at) VALUES ('c', 'gw', 0, 1, 1)"); err == nil {
		t.Fatal("generation 0 accepted")
	}
	mustExec(t, d, "INSERT INTO channel_ownership (channel_id, gateway_id, ownership_generation, lease_expires_at, updated_at) VALUES ('c', 'gw', 1, 1, 1)")
}

func TestDownMigrationRemovesEverything(t *testing.T) {
	// The down migration must fully reverse the up migration.
	d := openMigrated(t)
	down, err := migrationsFS.ReadFile("migrations/000001_init.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, d, string(down))
	var n int
	err = d.Reader.QueryRowContext(context.Background(),
		"SELECT count(*) FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' AND name <> 'schema_migrations' AND name NOT LIKE '%version_unique%'").Scan(&n)
	if err != nil || n != 0 {
		t.Fatalf("objects left after down: %d (err %v)", n, err)
	}
}

func TestOnlineBackupIsConsistentAndPrivate(t *testing.T) {
	d := openMigrated(t)
	mustExec(t, d, `INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES ('100', 'saved', 1, 1)`)
	path := filepath.Join(t.TempDir(), "backup", "snapshot.db")
	if err := d.BackupTo(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("backup permissions = %o, want 600", info.Mode().Perm())
	}
	backup, err := Open(context.Background(), Options{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	defer backup.Close()
	var name string
	if err := backup.Reader.QueryRow(`SELECT name FROM guilds WHERE guild_id = '100'`).Scan(&name); err != nil || name != "saved" {
		t.Fatalf("backup value = %q, err=%v", name, err)
	}
}

func TestOnlineBackupRejectsExistingOrSourceDestination(t *testing.T) {
	d := openMigrated(t)
	if err := d.BackupTo(context.Background(), d.path); err == nil {
		t.Fatal("backup to source database path succeeded")
	}
	path := filepath.Join(t.TempDir(), "existing.db")
	if err := os.WriteFile(path, []byte("existing"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := d.BackupTo(context.Background(), path); err == nil {
		t.Fatal("backup overwrote an existing file")
	}
}

func TestRoutingSchemaConstraints(t *testing.T) {
	d := openMigrated(t)
	if err := exec(t, d, "INSERT INTO routing_exclusions (source_guild_id, destination_guild_id, created_by, created_at) VALUES ('1', '1', 'a', 1)"); err == nil {
		t.Fatal("self exclusion accepted")
	}
	ins := "INSERT INTO routing_exclusions (source_guild_id, destination_guild_id, created_by, created_at) VALUES ('1', '2', 'a', 1)"
	mustExec(t, d, ins)
	if err := exec(t, d, ins); err == nil {
		t.Fatal("duplicate exclusion accepted")
	}
	mustExec(t, d, "INSERT INTO routing_exclusions (source_guild_id, destination_guild_id, created_by, created_at) VALUES ('2', '1', 'a', 1)") // directional
	mustExec(t, d, "INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES ('g', 'g', 1, 1)")
	mustExec(t, d, "INSERT INTO channels (channel_id, guild_id, name, registered_at, updated_at) VALUES ('c', 'g', 'n', 1, 1)")
	if err := exec(t, d, "UPDATE channels SET receive_enabled = 2"); err == nil {
		t.Fatal("receive_enabled = 2 accepted")
	}
}

func TestVacuumIfNeededRespectsThresholdsAndReclaimsPages(t *testing.T) {
	d := openMigrated(t)
	ctx := context.Background()
	mustExec(t, d, "CREATE TABLE vacuum_payload (value BLOB NOT NULL)")
	for range 300 {
		mustExec(t, d, "INSERT INTO vacuum_payload (value) VALUES (zeroblob(8192))")
	}
	mustExec(t, d, "DELETE FROM vacuum_payload")
	var freeBefore int64
	if err := d.Reader.QueryRowContext(ctx, "PRAGMA freelist_count").Scan(&freeBefore); err != nil {
		t.Fatal(err)
	}
	if freeBefore < 1 {
		t.Fatalf("expected reusable pages after delete, got %d", freeBefore)
	}
	reclaimed, err := d.VacuumIfNeeded(ctx, int(freeBefore)+1, 1)
	if err != nil || reclaimed {
		t.Fatalf("vacuum below page threshold = %v, %v", reclaimed, err)
	}
	reclaimed, err = d.VacuumIfNeeded(ctx, 1, 1)
	if err != nil || !reclaimed {
		t.Fatalf("vacuum above thresholds = %v, %v", reclaimed, err)
	}
	var freeAfter int64
	if err := d.Reader.QueryRowContext(ctx, "PRAGMA freelist_count").Scan(&freeAfter); err != nil {
		t.Fatal(err)
	}
	if freeAfter >= freeBefore {
		t.Fatalf("VACUUM did not reclaim free pages: before=%d after=%d", freeBefore, freeAfter)
	}
}

func TestVacuumIfNeededRejectsInvalidThresholds(t *testing.T) {
	d := openMigrated(t)
	for _, tc := range [][2]int{{0, 1}, {1, 0}, {1, 101}} {
		if _, err := d.VacuumIfNeeded(context.Background(), tc[0], tc[1]); err == nil {
			t.Errorf("accepted thresholds %v", tc)
		}
	}
}
