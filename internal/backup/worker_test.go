package backup

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/database"
)

func TestRunOnceCreatesVerifiedBackupsAndPrunesOldOnes(t *testing.T) {
	ctx := context.Background()
	db, err := database.Open(ctx, database.Options{Path: filepath.Join(t.TempDir(), "source.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	worker, err := NewWorker(db, Config{
		Directory: filepath.Join(t.TempDir(), "backups"), Retention: 24 * time.Hour,
	}, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	worker.SetClock(func() time.Time { return now })
	first, err := worker.RunOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(first); err != nil {
		t.Fatal(err)
	}
	old := now.Add(-48 * time.Hour)
	if err := os.Chtimes(first, old, old); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	second, err := worker.RunOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(first); !os.IsNotExist(err) {
		t.Fatalf("old backup still exists: err=%v", err)
	}
	if _, err := os.Stat(second); err != nil {
		t.Fatal(err)
	}
}
