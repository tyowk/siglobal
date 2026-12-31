package app

import (
	"context"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/config"
)

func testConfig(t *testing.T) *config.Config {
	t.Helper()
	key := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789ABCDEF"))
	env := map[string]string{
		config.EnvEnv:             config.EnvironmentTest,
		config.EnvDatabasePath:    filepath.Join(t.TempDir(), "siglobal.db"),
		config.EnvEncryptionKey:   key,
		config.EnvShutdownTimeout: "5s",
		config.EnvBackupDir:       filepath.Join(t.TempDir(), "backups"),
		config.EnvMasterKeySocket: filepath.Join(t.TempDir(), "master.sock"),
	}
	cfg, err := config.LoadFrom(func(k string) (string, bool) { v, ok := env[k]; return v, ok })
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestStartServeAndGracefulShutdown(t *testing.T) {
	cfg := testConfig(t)
	a, err := New(context.Background(), cfg, zerolog.Nop())
	if err != nil {
		t.Fatalf("new: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.serve(ctx, ln) }()

	base := "http://" + ln.Addr().String()
	deadline := time.Now().Add(5 * time.Second)
	for {
		code, body := get(t, base+"/health/ready")
		if code == 200 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("never became ready: %d %s", code, body)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if code, _ := get(t, base+"/health/live"); code != 200 {
		t.Fatalf("live = %d", code)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve returned %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("shutdown did not finish")
	}

	// The database must be closed and the port released.
	if err := a.db.Ping(context.Background()); err == nil {
		t.Fatal("database still open after shutdown")
	}
	if _, err := http.Get(base + "/health/live"); err == nil {
		t.Fatal("server still accepting connections")
	}
	if err := a.Shutdown(); err != nil {
		t.Fatalf("second Shutdown should be a no-op: %v", err)
	}
}

func TestStartupFailsCleanlyOnBadDatabasePath(t *testing.T) {
	cfg := testConfig(t)
	blocker := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.DatabasePath = filepath.Join(blocker, "sub", "siglobal.db") // parent is a file

	if _, err := New(context.Background(), cfg, zerolog.Nop()); err == nil {
		t.Fatal("expected startup error")
	}
}

func TestRunFailsWhenPortIsTaken(t *testing.T) {
	cfg := testConfig(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	cfg.HTTPAddr = ln.Addr().String()

	a, err := New(context.Background(), cfg, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	err = a.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "listen") {
		t.Fatalf("expected listen error, got %v", err)
	}
	if a.db.Ping(context.Background()) == nil {
		t.Fatal("database should be closed after failed Run")
	}
}

func TestReadinessDetectsDirtyMigrationState(t *testing.T) {
	cfg := testConfig(t)
	a, err := New(context.Background(), cfg, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	defer a.Shutdown()

	if !a.health.Ready(context.Background(), "t") {
		t.Fatal("fresh app should be ready")
	}
	if _, err := a.db.Writer.Exec("UPDATE schema_migrations SET dirty = 1"); err != nil {
		t.Fatal(err)
	}
	if a.health.Ready(context.Background(), "t") {
		t.Fatal("dirty schema must make the app not ready")
	}
}

func TestRestartKeepsDataAndMigrationsAreRepeatable(t *testing.T) {
	cfg := testConfig(t)
	ctx := context.Background()

	a, err := New(ctx, cfg, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.db.Writer.Exec("INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES ('1', 'g', 1, 1)"); err != nil {
		t.Fatal(err)
	}
	if err := a.Shutdown(); err != nil {
		t.Fatal(err)
	}

	b, err := New(ctx, cfg, zerolog.Nop())
	if err != nil {
		t.Fatalf("second start: %v", err)
	}
	defer b.Shutdown()
	var n int
	if err := b.db.Reader.QueryRow("SELECT count(*) FROM guilds").Scan(&n); err != nil || n != 1 {
		t.Fatalf("data lost across restart: n=%d err=%v", n, err)
	}
}

func TestMasterKeySocketLifecycleAndEndToEndAuth(t *testing.T) {
	cfg := testConfig(t)
	a, err := New(context.Background(), cfg, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}

	info, err := os.Lstat(cfg.MasterKeySocket)
	if err != nil || info.Mode()&os.ModeSocket == 0 || info.Mode().Perm() != 0o600 {
		t.Fatalf("master key socket: %v %v", info, err)
	}
	secret, err := auth.ReadLocalMasterKey(cfg.MasterKeySocket)
	if err != nil || !strings.HasPrefix(secret, "sg_master_") {
		t.Fatalf("local master key retrieval: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.serve(ctx, ln) }()

	base := "http://" + ln.Addr().String()
	req, _ := http.NewRequest(http.MethodGet, base+"/v1/apikeys", nil)
	if resp, err := http.DefaultClient.Do(req); err != nil || resp.StatusCode != 401 {
		t.Fatalf("unauthenticated: %v %v", resp, err)
	}
	req.Header.Set("Authorization", "Bearer "+secret)
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("authenticated with exported master key: %v %v", resp, err)
	}
	resp.Body.Close()

	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(cfg.MasterKeySocket); !os.IsNotExist(err) {
		t.Fatalf("master key socket should be removed on shutdown: %v", err)
	}
}

func TestMasterKeyIsRegeneratedOnEveryStart(t *testing.T) {
	cfg := testConfig(t)
	read := func() string {
		a, err := New(context.Background(), cfg, zerolog.Nop())
		if err != nil {
			t.Fatal(err)
		}
		raw, err := auth.ReadLocalMasterKey(cfg.MasterKeySocket)
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Shutdown(); err != nil {
			t.Fatal(err)
		}
		return raw
	}
	if first, second := read(), read(); first == second {
		t.Fatal("master key was reused across restarts")
	}
}

func TestMasterKeySocketCanBeDisabled(t *testing.T) {
	cfg := testConfig(t)
	cfg.MasterKeySocket = config.MasterKeySocketDisabled
	a, err := New(context.Background(), cfg, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	defer a.Shutdown()
	if _, err := auth.ReadLocalMasterKey("-"); err == nil {
		t.Fatal("disabled master key socket was accessible")
	}
}
