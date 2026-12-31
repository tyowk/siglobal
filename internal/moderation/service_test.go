package moderation

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
)

func testService(t *testing.T) (*database.DB, *Service) {
	t.Helper()
	db, err := database.Open(context.Background(), database.Options{Path: filepath.Join(t.TempDir(), "test.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	s := New(db)
	s.SetClock(func() time.Time { return time.Unix(1_700_000_000, 0).UTC() })
	return db, s
}

func TestBanAndUnbanAreAuditedAtomically(t *testing.T) {
	db, s := testService(t)
	ctx := context.Background()
	expires := int64(1_700_000_360)
	ban, err := s.BanUser(ctx, "master", "1234567890", "spam", "reviewed", &expires, "request-1")
	if err != nil {
		t.Fatal(err)
	}
	if ban.Status != "ACTIVE" || ban.InternalNotes == nil || *ban.InternalNotes != "reviewed" {
		t.Fatalf("unexpected ban: %+v", ban)
	}
	if _, err := s.BanUser(ctx, "master", "1234567890", "another reason", "", nil, "request-2"); err == nil {
		t.Fatal("duplicate active ban succeeded")
	}
	if err := s.UnbanUser(ctx, "master", "1234567890", "request-3"); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := db.Reader.QueryRowContext(ctx, `SELECT status FROM user_bans WHERE id = ?`, ban.ID).Scan(&status); err != nil || status != "REVOKED" {
		t.Fatalf("ban status=%q err=%v", status, err)
	}
	for _, table := range []string{"moderation_logs", "audit_logs"} {
		var count int
		if err := db.Reader.QueryRowContext(ctx, `SELECT count(*) FROM `+table).Scan(&count); err != nil || count != 2 {
			t.Fatalf("%s count=%d err=%v; want two successful actions", table, count, err)
		}
	}
}

func TestExpiredBanDoesNotPreventANewBan(t *testing.T) {
	db, s := testService(t)
	ctx := context.Background()
	expired := int64(1_699_999_999)
	if _, err := s.BanUser(ctx, "master", "1234567890", "old", "", &expired, ""); err == nil {
		t.Fatal("expired ban should be rejected at creation")
	}
	active, err := s.BanUser(ctx, "master", "1234567890", "first", "", nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Writer.ExecContext(ctx, `UPDATE user_bans SET expires_at = ? WHERE id = ?`, expired, active.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BanUser(ctx, "master", "1234567890", "replacement", "", nil, ""); err != nil {
		t.Fatalf("expired active ban was not retired before replacement: %v", err)
	}
}

func TestRestrictAndUnrestrictGuildUser(t *testing.T) {
	_, s := testService(t)
	ctx := context.Background()
	expires := int64(1_700_000_100)
	r, err := s.RestrictUser(ctx, "master", "1234567890", "9876543210", "spam", &expires, "request-1")
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "ACTIVE" || r.GuildID != "9876543210" {
		t.Fatalf("unexpected restriction: %+v", r)
	}
	if _, err := s.RestrictUser(ctx, "master", r.UserID, r.GuildID, "duplicate", nil, "request-2"); err == nil {
		t.Fatal("duplicate active restriction succeeded")
	}
	if err := s.UnrestrictUser(ctx, "master", r.UserID, r.GuildID, "request-3"); err != nil {
		t.Fatal(err)
	}
	if err := s.UnrestrictUser(ctx, "master", r.UserID, r.GuildID, "request-4"); !errors.Is(err, auth.ErrNotFound) {
		t.Fatalf("second unrestrict error = %v, want not found", err)
	}
}

func TestListBansValidatesPagination(t *testing.T) {
	_, s := testService(t)
	_, _, err := s.ListBans(context.Background(), "1234567890", auth.ListOptions{})
	if _, ok := errors.AsType[*auth.InvalidInputError](err); !ok {
		t.Fatalf("error = %v, want invalid input", err)
	}
}
