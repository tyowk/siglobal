package webhook

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
	"github.com/tyowk/siglobal/internal/registry"
	"github.com/tyowk/siglobal/internal/webhook/webhooktest"
)

const (
	tokenA = "tokenAAAAAAAAAAAAAAAAAAAAAAAA"
	tokenB = "tokenBBBBBBBBBBBBBBBBBBBBBBBB"
	tokenC = "tokenCCCCCCCCCCCCCCCCCCCCCCCC"
	tokenD = "tokenDDDDDDDDDDDDDDDDDDDDDDDD"
)

type fakeOwners struct {
	mu    sync.Mutex
	owner map[string]struct {
		gw  string
		gen int64
	}
	errs             map[string]error
	errOnce          map[string]error
	beforeTxValidate func()
}

func (f *fakeOwners) set(channel, gw string, gen int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.owner == nil {
		f.owner = map[string]struct {
			gw  string
			gen int64
		}{}
	}
	f.owner[channel] = struct {
		gw  string
		gen int64
	}{gw, gen}
}

func (f *fakeOwners) setError(channel string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.errs == nil {
		f.errs = make(map[string]error)
	}
	f.errs[channel] = err
}

func (f *fakeOwners) setErrorOnce(channel string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.errOnce == nil {
		f.errOnce = make(map[string]error)
	}
	f.errOnce[channel] = err
}

func (f *fakeOwners) OwnerOf(_ context.Context, channelID string) (string, int64, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.errOnce[channelID]; err != nil {
		delete(f.errOnce, channelID)
		return "", 0, false, err
	}
	if err := f.errs[channelID]; err != nil {
		return "", 0, false, err
	}
	o, ok := f.owner[channelID]
	return o.gw, o.gen, ok, nil
}

var errNotOwner = errors.New("not owner")

func (f *fakeOwners) Validate(_ context.Context, gw, channelID string, gen int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if o, ok := f.owner[channelID]; ok && o.gw == gw && o.gen == gen {
		return nil
	}
	return errNotOwner
}

func (f *fakeOwners) ValidateTx(ctx context.Context, _ *sql.Tx, gw, channelID string, gen int64) error {
	f.mu.Lock()
	hook := f.beforeTxValidate
	f.beforeTxValidate = nil
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	return f.Validate(ctx, gw, channelID, gen)
}

type sent struct {
	gateway, op string
	req         RepairRequest
}

type fakeNotifier struct {
	mu        sync.Mutex
	connected map[string]bool
	events    []sent
	syncs     []string
}

func (f *fakeNotifier) SendToGateway(gw, op string, data any) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.connected[gw] {
		return false
	}
	req, _ := data.(RepairRequest)
	f.events = append(f.events, sent{gw, op, req})
	return true
}

func (f *fakeNotifier) SyncGateway(_ context.Context, gw string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.connected[gw] {
		return false
	}
	f.syncs = append(f.syncs, gw)
	return true
}

func (f *fakeNotifier) take() []sent {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.events
	f.events = nil
	return out
}

type env struct {
	t       *testing.T
	db      *database.DB
	mgr     *Manager
	discord *webhooktest.Discord
	owners  *fakeOwners
	notify  *fakeNotifier
	clock   *time.Time
	logs    *bytes.Buffer
	cipher  *Cipher
}

func newEnv(t *testing.T, mutate ...func(*Config)) *env {
	t.Helper()
	db, err := database.Open(context.Background(), database.Options{Path: filepath.Join(t.TempDir(), "t.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	key := bytes.Repeat([]byte{7, 9, 3, 1}, 8)
	c, err := NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	disc := webhooktest.New(t)
	owners := &fakeOwners{}
	notify := &fakeNotifier{connected: map[string]bool{"gw1": true, "gw2": true}}
	cfg := Config{PoolSize: 3, RequestCooldown: time.Minute, ProbeInterval: time.Hour}
	for _, m := range mutate {
		m(&cfg)
	}
	var logs bytes.Buffer
	mgr := NewManager(db, c, NewDiscordClient(disc.URL(), 2*time.Second), owners, notify, cfg, zerolog.New(&logs))
	clock := time.Unix(1_800_000_000, 0)
	mgr.SetClock(func() time.Time { return clock })
	return &env{t: t, db: db, mgr: mgr, discord: disc, owners: owners, notify: notify, clock: &clock, logs: &logs, cipher: c}
}

func (e *env) exec(q string, args ...any) {
	e.t.Helper()
	if _, err := e.db.Writer.Exec(q, args...); err != nil {
		e.t.Fatalf("exec %q: %v", q, err)
	}
	e.mgr.InvalidatePools()
}

func (e *env) count(q string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.db.Reader.QueryRow(q, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func (e *env) channelStatus(id string) string {
	var s string
	if err := e.db.Reader.QueryRow(`SELECT status FROM channels WHERE channel_id = ?`, id).Scan(&s); err != nil {
		e.t.Fatal(err)
	}
	return s
}

func (e *env) webhookStatus(id string) string {
	var s string
	if err := e.db.Reader.QueryRow(`SELECT status FROM webhooks WHERE webhook_id = ?`, id).Scan(&s); err != nil {
		e.t.Fatal(err)
	}
	return s
}

func (e *env) setup() {
	e.exec(`INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES ('100', 'g', 1, 1)`)
	e.exec(`INSERT INTO channels (channel_id, guild_id, name, registered_at, updated_at) VALUES ('1001', '100', 'c', 1, 1)`)
	e.exec(`INSERT INTO channels (channel_id, guild_id, name, registered_at, updated_at) VALUES ('1002', '100', 'd', 1, 1)`)
	e.owners.set("1001", "gw1", 4)
}

// add makes the webhook exist on the fake Discord and registers it.
func (e *env) add(id, token, channel string) *Webhook {
	e.t.Helper()
	e.discord.Add(id, token, channel, "100")
	w, err := e.mgr.Register(context.Background(), "admin", RegisterInput{ChannelID: channel, WebhookID: id, Token: SecretString(token)}, "r")
	if err != nil {
		e.t.Fatalf("register %s: %v", id, err)
	}
	return w
}

func isInvalid(err error) bool  { var x *auth.InvalidInputError; return errors.As(err, &x) }
func isConflict(err error) bool { var x *auth.ConflictError; return errors.As(err, &x) }

// ---- cipher ----

func TestCipherRoundTripAndTamperDetection(t *testing.T) {
	c, err := NewCipher(bytes.Repeat([]byte{1, 2}, 16))
	if err != nil {
		t.Fatal(err)
	}
	blob, err := c.Seal("111", []byte("secret-token"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(blob, []byte("secret-token")) || blob[0] != 1 {
		t.Fatal("ciphertext leaks the plaintext or lacks a version byte")
	}
	pt, err := c.Open("111", blob)
	if err != nil || string(pt) != "secret-token" {
		t.Fatalf("round trip: %q %v", pt, err)
	}

	if _, err := c.Open("222", blob); err == nil {
		t.Fatal("ciphertext moved to another webhook ID decrypted")
	}
	for i := range blob {
		bad := append([]byte(nil), blob...)
		bad[i] ^= 0x01
		if _, err := c.Open("111", bad); err == nil {
			t.Fatalf("tampering with byte %d went unnoticed", i)
		}
	}
	for _, bad := range [][]byte{nil, {1}, blob[:10], append([]byte{9}, blob[1:]...)} {
		if _, err := c.Open("111", bad); err == nil {
			t.Fatalf("malformed blob accepted: %v", bad)
		}
	}
	other, _ := NewCipher(bytes.Repeat([]byte{3, 4}, 16))
	if _, err := other.Open("111", blob); err == nil {
		t.Fatal("decrypted with the wrong key")
	}
	blob2, _ := c.Seal("111", []byte("secret-token"))
	if bytes.Equal(blob, blob2) {
		t.Fatal("two encryptions of the same value are identical (nonce reuse)")
	}
	if _, err := NewCipher([]byte("short")); err == nil {
		t.Fatal("short key accepted")
	}
	if err := c.SelfTest(); err != nil {
		t.Fatal(err)
	}
}

func TestSecretStringNeverPrints(t *testing.T) {
	s := SecretString("super-secret-token-value")
	j, _ := json.Marshal(map[string]any{"t": s})
	for _, out := range []string{fmt.Sprint(s), fmt.Sprintf("%v %+v %#v %s", s, s, s, s), string(j)} {
		if strings.Contains(out, "super-secret") {
			t.Fatalf("secret printed: %s", out)
		}
	}
	if s.Reveal() != "super-secret-token-value" {
		t.Fatal("Reveal broken")
	}
}

// ---- discord client ----

func TestDiscordClientProbe(t *testing.T) {
	d := webhooktest.New(t)
	d.Add("111", tokenA, "1001", "100")
	c := NewDiscordClient(d.URL(), time.Second)
	ctx := context.Background()

	res, err := c.Probe(ctx, "111", tokenA)
	if err != nil || res.StatusCode != 200 || res.ChannelID != "1001" || res.GuildID != "100" || res.WebhookID != "111" || res.Type != 1 {
		t.Fatalf("ok probe: %+v %v", res, err)
	}
	if res, _ := c.Probe(ctx, "111", SecretString(tokenB)); res.StatusCode != 401 {
		t.Fatalf("wrong token: %+v", res)
	}
	if res, _ := c.Probe(ctx, "999", tokenA); res.StatusCode != 404 {
		t.Fatalf("unknown webhook: %+v", res)
	}
	d.SetStatus("111", 429, "2.5")
	if res, _ := c.Probe(ctx, "111", tokenA); res.StatusCode != 429 || res.RetryAfter != 2500*time.Millisecond {
		t.Fatalf("429: %+v", res)
	}
	d.SetStatus("111", 429, "99999")
	if res, _ := c.Probe(ctx, "111", tokenA); res.RetryAfter != 99999*time.Second {
		t.Fatalf("Retry-After was not preserved: %v", res.RetryAfter)
	}

	calls := d.Calls()
	for _, bad := range []struct {
		id    string
		token SecretString
	}{{"abc", tokenA}, {"111", "short"}, {"111", "has/slash/in/it/xxxxxxxxxxxxxx"}, {"111", "../../etc/passwd/xxxxxxxxxxxx"}, {"", tokenA}} {
		if _, err := c.Probe(ctx, bad.id, bad.token); err == nil {
			t.Errorf("accepted %q %q", bad.id, bad.token)
		}
	}
	if d.Calls() != calls {
		t.Fatal("malformed credentials reached the network")
	}
}

func TestDiscordClientHidesTokenInErrorsAndIgnoresRedirects(t *testing.T) {
	// Unreachable server: the error must not contain the URL (which holds the token).
	c := NewDiscordClient("http://127.0.0.1:1", time.Second)
	_, err := c.Probe(context.Background(), "111", tokenA)
	if err == nil || strings.Contains(err.Error(), tokenA) || strings.Contains(err.Error(), "/webhooks/") {
		t.Fatalf("error leaks the request URL: %v", err)
	}

	hit := false
	evil := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hit = true }))
	defer evil.Close()
	redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, evil.URL+"/steal", http.StatusFound)
	}))
	defer redir.Close()
	res, err := NewDiscordClient(redir.URL, time.Second).Probe(context.Background(), "111", tokenA)
	if err != nil || res.StatusCode != http.StatusFound || hit {
		t.Fatalf("redirect was followed: %+v %v hit=%v", res, err, hit)
	}
}

// ---- registration ----

func TestRegisterStoresEncryptedTokenAfterVerification(t *testing.T) {
	e := newEnv(t)
	e.setup()
	w := e.add("111", tokenA, "1001")
	if w.Status != StatusActive || w.ChannelID != "1001" || w.GuildID != "100" {
		t.Fatalf("webhook: %+v", w)
	}

	var blob []byte
	if err := e.db.Reader.QueryRow(`SELECT encrypted_token FROM webhooks WHERE webhook_id = '111'`).Scan(&blob); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(blob, []byte(tokenA)) {
		t.Fatal("token stored in plaintext")
	}
	if pt, err := e.cipher.Open("111", blob); err != nil || string(pt) != tokenA {
		t.Fatalf("stored token does not decrypt: %v", err)
	}
	if n := e.count(`SELECT count(*) FROM audit_logs WHERE metadata_json LIKE ? OR resource_id LIKE ?`, "%"+tokenA+"%", "%"+tokenA+"%"); n != 0 {
		t.Fatal("token in audit log")
	}
	if strings.Contains(e.logs.String(), tokenA) {
		t.Fatal("token in application log")
	}
	if n := e.count(`SELECT count(*) FROM audit_logs WHERE action = 'webhook.register'`); n != 1 {
		t.Fatalf("register audited %d times", n)
	}
}

func TestRegisterRejectsWebhooksThatDoNotBelongToTheChannel(t *testing.T) {
	e := newEnv(t)
	e.setup()
	ctx := context.Background()
	reg := func(id, token, channel string) error {
		_, err := e.mgr.Register(ctx, "a", RegisterInput{ChannelID: channel, WebhookID: id, Token: SecretString(token)}, "r")
		return err
	}

	// Real webhook, but for a different channel / guild than claimed.
	e.discord.Add("111", tokenA, "7777", "100")
	if err := reg("111", tokenA, "1001"); !isInvalid(err) {
		t.Errorf("webhook of another channel: %v", err)
	}
	e.discord.Add("112", tokenB, "1001", "555")
	if err := reg("112", tokenB, "1001"); !isInvalid(err) {
		t.Errorf("webhook of another guild: %v", err)
	}
	// Wrong token, unknown webhook.
	e.discord.Add("113", tokenC, "1001", "100")
	if err := reg("113", tokenD, "1001"); !isInvalid(err) {
		t.Errorf("wrong token: %v", err)
	}
	if err := reg("999", tokenA, "1001"); !isInvalid(err) {
		t.Errorf("unknown webhook: %v", err)
	}
	// Format checks happen before any network call.
	calls := e.discord.Calls()
	for name, in := range map[string]RegisterInput{
		"bad webhook id":  {ChannelID: "1001", WebhookID: "x", Token: tokenA},
		"bad channel id":  {ChannelID: "x", WebhookID: "111", Token: tokenA},
		"bad token":       {ChannelID: "1001", WebhookID: "111", Token: "short"},
		"unknown channel": {ChannelID: "4242", WebhookID: "111", Token: tokenA},
	} {
		if _, err := e.mgr.Register(ctx, "a", in, "r"); !isInvalid(err) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if e.discord.Calls() != calls {
		t.Error("invalid input reached Discord")
	}
	if n := e.count(`SELECT count(*) FROM webhooks`); n != 0 {
		t.Fatalf("%d webhooks stored from rejected registrations", n)
	}
}

func TestRegisterWhenDiscordIsUnavailable(t *testing.T) {
	e := newEnv(t)
	e.setup()
	e.discord.Add("111", tokenA, "1001", "100")
	e.discord.SetDown(true)
	_, err := e.mgr.Register(context.Background(), "a", RegisterInput{ChannelID: "1001", WebhookID: "111", Token: tokenA}, "r")
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("got %v", err)
	}
	e.discord.SetDown(false)
	e.discord.SetStatus("111", 429, "3")
	if _, err := e.mgr.Register(context.Background(), "a", RegisterInput{ChannelID: "1001", WebhookID: "111", Token: tokenA}, "r"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("429 should be retryable: %v", err)
	}
	if n := e.count(`SELECT count(*) FROM webhooks`); n != 0 {
		t.Fatal("webhook stored without verification")
	}
}

func TestRegisterDuplicatesAndLimits(t *testing.T) {
	e := newEnv(t)
	e.setup()
	ctx := context.Background()
	e.add("111", tokenA, "1001")

	// Another channel cannot claim the same webhook.
	e.discord.Add("111", tokenA, "1002", "100")
	if _, err := e.mgr.Register(ctx, "a", RegisterInput{ChannelID: "1002", WebhookID: "111", Token: tokenA}, "r"); !isConflict(err) {
		t.Fatalf("webhook shared between channels: %v", err)
	}

	// Re-registering refreshes the token and clears the error state.
	e.discord.Add("111", tokenB, "1001", "100")
	e.exec(`UPDATE webhooks SET status = 'INACCESSIBLE', last_error = 'discord 403', last_error_at = 5`)
	w, err := e.mgr.Register(ctx, "a", RegisterInput{ChannelID: "1001", WebhookID: "111", Token: tokenB}, "r")
	if err != nil || w.Status != StatusActive || w.LastError != nil {
		t.Fatalf("re-register: %+v %v", w, err)
	}
	if n := e.count(`SELECT count(*) FROM webhooks`); n != 1 {
		t.Fatalf("duplicate rows: %d", n)
	}
	sel, err := e.mgr.Select(ctx, "1001")
	if err != nil || sel.Token.Reveal() != tokenB {
		t.Fatalf("token not refreshed: %v", err)
	}

	// Discord allows at most 15 webhooks per channel.
	for i := range 14 {
		e.add(fmt.Sprintf("2%02d", i), fmt.Sprintf("%s%02d", tokenA, i), "1001")
	}
	e.discord.Add("999", tokenC, "1001", "100")
	if _, err := e.mgr.Register(ctx, "a", RegisterInput{ChannelID: "1001", WebhookID: "999", Token: tokenC}, "r"); !isInvalid(err) {
		t.Fatalf("16th webhook accepted: %v", err)
	}
}

func TestSuspendedChannelCannotRegisterWebhooks(t *testing.T) {
	e := newEnv(t)
	e.setup()
	e.exec(`UPDATE channels SET status = 'SUSPENDED' WHERE channel_id = '1001'`)
	e.discord.Add("111", tokenA, "1001", "100")
	if _, err := e.mgr.Register(context.Background(), "a", RegisterInput{ChannelID: "1001", WebhookID: "111", Token: tokenA}, "r"); !isInvalid(err) {
		t.Fatalf("got %v", err)
	}
}

func TestGatewayOperationsRequireCurrentOwnership(t *testing.T) {
	e := newEnv(t)
	e.setup() // gw1 owns 1001 at generation 4
	e.discord.Add("111", tokenA, "1001", "100")
	ctx := context.Background()

	for name, c := range map[string]struct {
		gw  string
		gen int64
	}{"stale generation": {"gw1", 3}, "future generation": {"gw1", 5}, "other gateway": {"gw2", 4}} {
		if _, err := e.mgr.GatewayRegister(ctx, c.gw, "1001", c.gen, "111", tokenA, "r"); !errors.Is(err, errNotOwner) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if n := e.count(`SELECT count(*) FROM webhooks`); n != 0 {
		t.Fatal("a non-owner registered a webhook")
	}
	w, err := e.mgr.GatewayRegister(ctx, "gw1", "1001", 4, "111", tokenA, "r")
	if err != nil || w.Status != StatusActive {
		t.Fatalf("owner register: %+v %v", w, err)
	}
	var actor string
	if err := e.db.Reader.QueryRow(`SELECT actor_id FROM audit_logs WHERE action = 'webhook.register'`).Scan(&actor); err != nil || actor != "gateway:gw1" {
		t.Fatalf("audit actor %q %v", actor, err)
	}

	// Update must target an existing webhook of that channel.
	if _, err := e.mgr.GatewayUpdate(ctx, "gw1", "1001", 4, "999", tokenA, "r"); !errors.Is(err, auth.ErrNotFound) {
		t.Errorf("update of unknown webhook: %v", err)
	}
	e.owners.set("1002", "gw1", 1)
	if _, err := e.mgr.GatewayUpdate(ctx, "gw1", "1002", 1, "111", tokenA, "r"); !errors.Is(err, auth.ErrNotFound) {
		t.Errorf("update through the wrong channel: %v", err)
	}
	e.discord.Add("111", tokenB, "1001", "100")
	if _, err := e.mgr.GatewayUpdate(ctx, "gw1", "1001", 4, "111", tokenB, "r"); err != nil {
		t.Errorf("update: %v", err)
	}
	if err := e.mgr.GatewayRemove(ctx, "gw2", "1001", 4, "111", "r"); !errors.Is(err, errNotOwner) {
		t.Errorf("remove by non-owner: %v", err)
	}
}

func TestGatewayWebhookRegistrationRechecksOwnershipInWriteTransaction(t *testing.T) {
	e := newEnv(t)
	e.setup()
	e.discord.Add("111", tokenA, "1001", "100")
	e.owners.mu.Lock()
	e.owners.beforeTxValidate = func() { e.owners.set("1001", "gw2", 5) }
	e.owners.mu.Unlock()

	_, err := e.mgr.GatewayRegister(context.Background(), "gw1", "1001", 4, "111", tokenA, "r")
	if !errors.Is(err, errNotOwner) {
		t.Fatalf("registration after ownership transfer = %v, want not-owner", err)
	}
	if got := e.count(`SELECT count(*) FROM webhooks`); got != 0 {
		t.Fatalf("stale gateway registered %d webhooks", got)
	}
}

// ---- health ----

func TestReportTransitions(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name   string
		result Result
		want   string
		err    string
	}{
		{"404 means deleted", Result{StatusCode: 404}, StatusDeleted, "discord 404"},
		{"403 is not treated as deleted", Result{StatusCode: 403}, StatusInaccessible, "discord 403"},
		{"401 takes it out of rotation", Result{StatusCode: 401}, StatusInaccessible, "discord 401"},
		{"429 keeps it active", Result{StatusCode: 429, RetryAfter: 2 * time.Second}, StatusActive, "discord 429"},
		{"a bad payload says nothing about the webhook", Result{StatusCode: 400}, StatusActive, "discord 400"},
		{"one 5xx is tolerated", Result{StatusCode: 502}, StatusActive, "discord 502"},
		{"one network error is tolerated", Result{NetworkError: true}, StatusActive, "network error"},
		{"success is healthy", Result{StatusCode: 204}, StatusActive, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			e.setup()
			e.add("111", tokenA, "1001")
			if err := e.mgr.Report(ctx, "111", c.result); err != nil {
				t.Fatal(err)
			}
			if got := e.webhookStatus("111"); got != c.want {
				t.Fatalf("status = %s, want %s", got, c.want)
			}
			var lastErr *string
			_ = e.db.Reader.QueryRow(`SELECT last_error FROM webhooks WHERE webhook_id = '111'`).Scan(&lastErr)
			if (c.err == "") != (lastErr == nil) || (lastErr != nil && *lastErr != c.err) {
				t.Fatalf("last_error = %v, want %q", lastErr, c.err)
			}
		})
	}
}

func TestDeliverySuccessRecordsUseButProbeDoesNot(t *testing.T) {
	e := newEnv(t)
	e.setup()
	e.add("111", tokenA, "1001")
	ctx := context.Background()
	_ = e.mgr.Report(ctx, "111", Result{StatusCode: 200, Probe: true})
	if n := e.count(`SELECT count(*) FROM webhooks WHERE last_used_at IS NOT NULL`); n != 0 {
		t.Fatal("a health probe counted as a use")
	}
	_ = e.mgr.Report(ctx, "111", Result{StatusCode: 200})
	if n := e.count(`SELECT count(*) FROM webhooks WHERE last_used_at = ?`, e.clock.Unix()); n != 1 {
		t.Fatal("a successful delivery was not recorded")
	}
}

func TestRepeatedTransientFailuresTakeWebhookOutOfRotation(t *testing.T) {
	e := newEnv(t)
	e.setup()
	e.add("111", tokenA, "1001")
	ctx := context.Background()
	for range 2 {
		_ = e.mgr.Report(ctx, "111", Result{StatusCode: 503})
	}
	if e.webhookStatus("111") != StatusActive {
		t.Fatal("taken out of rotation too early")
	}
	_ = e.mgr.Report(ctx, "111", Result{NetworkError: true})
	if e.webhookStatus("111") != StatusUnavailable {
		t.Fatal("three failures should make it unavailable")
	}
	// A success in between resets the streak.
	e.exec(`UPDATE webhooks SET status = 'ACTIVE'`)
	_ = e.mgr.Report(ctx, "111", Result{StatusCode: 503})
	_ = e.mgr.Report(ctx, "111", Result{StatusCode: 200})
	_ = e.mgr.Report(ctx, "111", Result{StatusCode: 503})
	_ = e.mgr.Report(ctx, "111", Result{StatusCode: 503})
	if e.webhookStatus("111") != StatusActive {
		t.Fatal("failure streak was not reset by a success")
	}
}

func TestProbeDetectsDeletedWebhooksAndRecovery(t *testing.T) {
	e := newEnv(t)
	e.setup()
	e.add("111", tokenA, "1001")
	e.add("112", tokenB, "1001")
	ctx := context.Background()

	e.discord.Delete("111")
	if _, err := e.mgr.Probe(ctx, "111"); err != nil {
		t.Fatal(err)
	}
	if e.webhookStatus("111") != StatusDeleted {
		t.Fatal("deleted webhook not detected")
	}
	if n := e.count(`SELECT count(*) FROM system_events WHERE event_type = 'WebhookDeleted'`); n != 1 {
		t.Fatalf("WebhookDeleted events: %d", n)
	}

	// Forbidden now, fine later: it comes back.
	e.discord.SetStatus("112", 403, "")
	_, _ = e.mgr.Probe(ctx, "112")
	if e.webhookStatus("112") != StatusInaccessible {
		t.Fatal("403 not recorded")
	}
	e.discord.SetStatus("112", 0, "")
	_, _ = e.mgr.Probe(ctx, "112")
	if e.webhookStatus("112") != StatusActive {
		t.Fatal("recovered webhook not reinstated")
	}
	if strings.Contains(e.logs.String(), tokenB) || strings.Contains(e.logs.String(), tokenA) {
		t.Fatal("token in logs")
	}
}

func TestProbeSchedulingIsStaggeredAndBounded(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.ProbeInterval = time.Hour; c.MaxProbesPerTick = 2 })
	e.setup()
	for i := range 5 {
		e.add(fmt.Sprintf("30%d", i), fmt.Sprintf("%s%d", tokenA, i), "1001")
	}
	ctx := context.Background()
	base := e.discord.Calls()

	e.mgr.probeDue(ctx) // first sight: randomly spread over the interval, mostly not due yet
	first := e.discord.Calls() - base
	if first > 2 {
		t.Fatalf("probed %d webhooks in one pass, limit is 2", first)
	}
	*e.clock = e.clock.Add(61 * time.Minute) // everything is due now
	before := e.discord.Calls()
	e.mgr.probeDue(ctx)
	if got := e.discord.Calls() - before; got != 2 {
		t.Fatalf("probed %d in one pass, want exactly the limit (2)", got)
	}
	e.mgr.probeDue(ctx)
	e.mgr.probeDue(ctx)
	if got := e.discord.Calls() - before; got != 5 {
		t.Fatalf("after three passes %d probes, want all 5 once", got)
	}
}

// ---- rotation ----

func TestSelectRotatesAndSkipsUnhealthyWebhooks(t *testing.T) {
	e := newEnv(t)
	e.setup()
	for i, id := range []string{"111", "112", "113"} {
		e.add(id, []string{tokenA, tokenB, tokenC}[i], "1001")
	}
	ctx := context.Background()
	pick := func() string {
		s, err := e.mgr.Select(ctx, "1001")
		if err != nil {
			t.Fatal(err)
		}
		return s.WebhookID
	}

	seen := map[string]int{}
	for range 9 {
		seen[pick()]++
	}
	if seen["111"] != 3 || seen["112"] != 3 || seen["113"] != 3 {
		t.Fatalf("round robin uneven: %v", seen)
	}

	// A deleted webhook leaves rotation; the healthy ones keep serving.
	_ = e.mgr.Report(ctx, "112", Result{StatusCode: 404})
	// A rate-limited one is skipped until its Retry-After passes.
	_ = e.mgr.Report(ctx, "113", Result{StatusCode: 429, RetryAfter: 10 * time.Second})
	for range 4 {
		if id := pick(); id != "111" {
			t.Fatalf("picked %s while 112 is deleted and 113 is cooling down", id)
		}
	}
	*e.clock = e.clock.Add(11 * time.Second)
	got := map[string]bool{}
	for range 4 {
		got[pick()] = true
	}
	if !got["111"] || !got["113"] || got["112"] {
		t.Fatalf("after cooldown: %v", got)
	}
}

func TestSelectErrors(t *testing.T) {
	e := newEnv(t)
	e.setup()
	ctx := context.Background()
	if _, err := e.mgr.Select(ctx, "1001"); !errors.Is(err, ErrNoHealthyWebhook) {
		t.Fatalf("empty pool: %v", err)
	}
	e.add("111", tokenA, "1001")
	e.add("112", tokenB, "1001")
	_ = e.mgr.Report(ctx, "111", Result{StatusCode: 429, RetryAfter: 30 * time.Second})
	_ = e.mgr.Report(ctx, "112", Result{StatusCode: 429, RetryAfter: 10 * time.Second})
	_, err := e.mgr.Select(ctx, "1001")
	var rl *RateLimitedError
	if !errors.As(err, &rl) || rl.Until.Unix() != e.clock.Unix()+10 {
		t.Fatalf("all cooling down: %v", err)
	}
	e.exec(`UPDATE webhooks SET status = 'INACCESSIBLE'`)
	if _, err := e.mgr.Select(ctx, "1001"); !errors.Is(err, ErrNoHealthyWebhook) {
		t.Fatalf("no active webhooks: %v", err)
	}
	e.exec(`UPDATE webhooks SET status = 'ACTIVE', rate_limited_until = NULL`)
	e.exec(`UPDATE webhooks SET encrypted_token = x'0102' WHERE webhook_id = '111'`)
	s, err := e.mgr.Select(ctx, "1001")
	if err != nil || s.WebhookID != "112" {
		t.Fatalf("an undecryptable row must be skipped: %v %v", s, err)
	}
	if strings.Contains(fmt.Sprint(s), tokenB) {
		t.Fatal("Selected prints its token")
	}
}

// ---- repair ----

func TestReconcileRequestsWebhooksForNewChannel(t *testing.T) {
	e := newEnv(t)
	e.setup()
	ctx := context.Background()

	if err := e.mgr.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	// 1001 has an owner and no webhooks: it pauses and its owner is asked for 3.
	if e.channelStatus("1001") != "NEEDS_REPAIR" {
		t.Fatalf("channel status %s", e.channelStatus("1001"))
	}
	ev := e.notify.take()
	if len(ev) != 1 || ev[0].gateway != "gw1" || ev[0].op != OpWebhookCreate {
		t.Fatalf("events: %+v", ev)
	}
	req := ev[0].req
	if req.ChannelID != "1001" || req.GuildID != "100" || req.Count != 3 || req.OwnershipGeneration != 4 ||
		!strings.HasPrefix(req.RequestID, "wreq_") || len(req.BrokenWebhooks) != 0 {
		t.Fatalf("request: %+v", req)
	}
	// 1002 has no owner: it is flagged but nobody can be asked yet.
	if e.channelStatus("1002") != "NEEDS_REPAIR" {
		t.Fatal("unowned channel without webhooks should be NEEDS_REPAIR")
	}
	if len(e.notify.syncs) != 1 || e.notify.syncs[0] != "gw1" {
		t.Fatalf("owner not told about the status change: %v", e.notify.syncs)
	}

	// No spam: a second pass inside the cooldown sends nothing.
	_ = e.mgr.Reconcile(ctx)
	if got := e.notify.take(); len(got) != 0 {
		t.Fatalf("repeated request inside the cooldown: %+v", got)
	}
	*e.clock = e.clock.Add(61 * time.Second)
	_ = e.mgr.Reconcile(ctx)
	if got := e.notify.take(); len(got) != 1 {
		t.Fatalf("no reminder after the cooldown: %+v", got)
	}
}

func TestReconcileReturnsPartialChannelFailure(t *testing.T) {
	e := newEnv(t)
	e.setup()
	e.owners.setError("1001", errors.New("owner lookup unavailable"))

	err := e.mgr.Reconcile(context.Background())
	if err == nil {
		t.Fatal("partial reconciliation returned success")
	}
	if !strings.Contains(err.Error(), "1001") {
		t.Fatalf("partial error omitted channel: %v", err)
	}
	if got := e.channelStatus("1001"); got != "NEEDS_REPAIR" {
		t.Fatalf("failing channel status = %s", got)
	}
	if got := e.channelStatus("1002"); got != "NEEDS_REPAIR" {
		t.Fatalf("other channel was not reconciled: %s", got)
	}
}

func TestReconcileContinuesAfterDatabaseFailure(t *testing.T) {
	e := newEnv(t)
	e.setup()
	if _, err := e.db.Writer.Exec(`
		CREATE TRIGGER fail_one_channel_status
		BEFORE UPDATE OF status ON channels
		WHEN OLD.channel_id = '1001'
		BEGIN SELECT RAISE(FAIL, 'injected channel update failure'); END`); err != nil {
		t.Fatal(err)
	}

	err := e.mgr.Reconcile(context.Background())
	if err == nil || !strings.Contains(err.Error(), "1001") {
		t.Fatalf("reconcile error = %v, want the failing channel", err)
	}
	if got := e.channelStatus("1001"); got != "ACTIVE" {
		t.Fatalf("failing channel status = %s, want unchanged", got)
	}
	if got := e.channelStatus("1002"); got != "NEEDS_REPAIR" {
		t.Fatalf("later channel was not reconciled: %s", got)
	}
}

func TestReconcileReportsTransientOwnerLookupFailure(t *testing.T) {
	e := newEnv(t)
	e.setup()
	e.owners.setErrorOnce("1001", errors.New("temporary owner lookup failure"))

	err := e.mgr.Reconcile(context.Background())
	if err == nil || !strings.Contains(err.Error(), "owner lookup") {
		t.Fatalf("reconcile error = %v, want owner lookup failure", err)
	}
	if got := e.channelStatus("1002"); got != "NEEDS_REPAIR" {
		t.Fatalf("later channel was not reconciled: %s", got)
	}
	if got := e.notify.take(); len(got) != 1 || got[0].gateway != "gw1" {
		t.Fatalf("request should still be attempted after the transient lookup error: %+v", got)
	}
}

func TestReconcileReportsNotifierFailureAndRetries(t *testing.T) {
	e := newEnv(t)
	e.setup()
	e.notify.connected["gw1"] = false

	if err := e.mgr.Reconcile(context.Background()); !errors.Is(err, ErrGatewayUnavailable) {
		t.Fatalf("reconcile error = %v, want gateway unavailable", err)
	}
	if got := e.channelStatus("1002"); got != "NEEDS_REPAIR" {
		t.Fatalf("later channel was not reconciled: %s", got)
	}
	if got := e.notify.take(); len(got) != 0 {
		t.Fatalf("request was queued for a disconnected gateway: %+v", got)
	}

	e.notify.connected["gw1"] = true
	if err := e.mgr.Reconcile(context.Background()); err != nil {
		t.Fatalf("retry after owner reconnect: %v", err)
	}
	if got := e.notify.take(); len(got) != 1 || got[0].gateway != "gw1" {
		t.Fatalf("request was not retried: %+v", got)
	}
}

func TestRegisteringWebhooksRepairsTheChannelAndFillsThePool(t *testing.T) {
	e := newEnv(t)
	e.setup()
	ctx := context.Background()
	_ = e.mgr.Reconcile(ctx)
	e.notify.take()

	e.add("111", tokenA, "1001")
	if e.channelStatus("1001") != "ACTIVE" {
		t.Fatalf("channel not reinstated after its first webhook: %s", e.channelStatus("1001"))
	}
	if n := e.count(`SELECT count(*) FROM system_events WHERE event_type = 'WebhookRepaired'`); n != 1 {
		t.Fatalf("WebhookRepaired events: %d", n)
	}
	// The pool is still short (1 of 3): the cooldown keeps requests from piling up.
	if got := e.notify.take(); len(got) != 0 {
		t.Fatalf("request storm during registration: %+v", got)
	}
	e.add("112", tokenB, "1001")
	e.add("113", tokenC, "1001")
	*e.clock = e.clock.Add(2 * time.Minute)
	_ = e.mgr.Reconcile(ctx)
	if got := e.notify.take(); len(got) != 0 {
		t.Fatalf("full pool still asks for webhooks: %+v", got)
	}
}

func TestDeletedWebhooksAreReplacedViaRepairRequests(t *testing.T) {
	e := newEnv(t)
	e.setup()
	ctx := context.Background()
	metrics := &webhookMetricCounter{values: make(map[string]int)}
	e.mgr.SetMetrics(metrics)
	e.add("111", tokenA, "1001")
	e.add("112", tokenB, "1001")
	e.add("113", tokenC, "1001")
	e.notify.take()

	// One webhook disappears: the channel keeps working and a repair is requested.
	_ = e.mgr.Report(ctx, "112", Result{StatusCode: 404})
	if e.channelStatus("1001") != "ACTIVE" {
		t.Fatal("channel with healthy webhooks left must stay ACTIVE")
	}
	ev := e.notify.take()
	if len(ev) != 1 || ev[0].op != OpWebhookRepair || ev[0].req.Count != 1 || len(ev[0].req.BrokenWebhooks) != 1 || ev[0].req.BrokenWebhooks[0] != "112" {
		t.Fatalf("repair request: %+v", ev)
	}

	// The others go too: delivery pauses until a replacement arrives.
	_ = e.mgr.Report(ctx, "111", Result{StatusCode: 404})
	_ = e.mgr.Report(ctx, "113", Result{StatusCode: 403})
	if e.channelStatus("1001") != "NEEDS_REPAIR" {
		t.Fatal("channel without any healthy webhook must be NEEDS_REPAIR")
	}
	if _, err := e.mgr.Select(ctx, "1001"); !errors.Is(err, ErrNoHealthyWebhook) {
		t.Fatalf("select on a broken pool: %v", err)
	}

	// The gateway supplies a replacement: deleted records are purged, the
	// channel resumes, and the inaccessible webhook stays recorded.
	e.discord.Add("120", tokenD, "1001", "100")
	if _, err := e.mgr.GatewayRegister(ctx, "gw1", "1001", 4, "120", tokenD, "r"); err != nil {
		t.Fatal(err)
	}
	if e.channelStatus("1001") != "ACTIVE" {
		t.Fatal("channel not resumed after repair")
	}
	if metrics.values["webhook_repairs_total"] != 1 {
		t.Fatalf("webhook repair counter = %d, want 1", metrics.values["webhook_repairs_total"])
	}
	if n := e.count(`SELECT count(*) FROM webhooks WHERE status = 'DELETED'`); n != 0 {
		t.Fatalf("%d deleted records linger", n)
	}

	if e.webhookStatus("113") != StatusInaccessible {
		t.Fatal("inaccessible webhook should be kept")
	}
	if s, err := e.mgr.Select(ctx, "1001"); err != nil || s.WebhookID != "120" {
		t.Fatalf("select after repair: %v %v", s, err)
	}
}

type webhookMetricCounter struct{ values map[string]int }

func (m *webhookMetricCounter) Inc(name string) { m.values[name]++ }

func TestRequestsWaitForAConnectedOwner(t *testing.T) {
	e := newEnv(t)
	e.setup()
	ctx := context.Background()
	e.notify.connected["gw1"] = false
	if err := e.mgr.Reconcile(ctx); !errors.Is(err, ErrGatewayUnavailable) {
		t.Fatalf("disconnected owner was reported as success: %v", err)
	}
	if got := e.notify.take(); len(got) != 0 {
		t.Fatalf("sent to a disconnected gateway: %+v", got)
	}
	// Nothing was delivered, so no cooldown applies: the next pass retries at once.
	e.notify.connected["gw1"] = true
	_ = e.mgr.Reconcile(ctx)
	if got := e.notify.take(); len(got) != 1 {
		t.Fatalf("request not retried once the owner reconnected: %+v", got)
	}
}

func TestSuspendedGuildsAndChannelsAreNotRepaired(t *testing.T) {
	e := newEnv(t)
	e.setup()
	e.exec(`UPDATE channels SET status = 'SUSPENDED' WHERE channel_id = '1001'`)
	e.exec(`UPDATE guilds SET status = 'SUSPENDED'`)
	_ = e.mgr.Reconcile(context.Background())
	if got := e.notify.take(); len(got) != 0 {
		t.Fatalf("repair requested for suspended resources: %+v", got)
	}
	if e.channelStatus("1001") != "SUSPENDED" {
		t.Fatal("suspension overwritten")
	}
}

func TestGatewayRemoveAndAdminDeleteTriggerRepair(t *testing.T) {
	e := newEnv(t)
	e.setup()
	ctx := context.Background()
	e.add("111", tokenA, "1001")
	e.notify.take()

	if err := e.mgr.GatewayRemove(ctx, "gw1", "1001", 4, "111", "r"); err != nil {
		t.Fatal(err)
	}
	if e.webhookStatus("111") != StatusDeleted || e.channelStatus("1001") != "NEEDS_REPAIR" {
		t.Fatal("gateway-reported removal not applied")
	}
	if ev := e.notify.take(); len(ev) != 1 || ev[0].op != OpWebhookRepair || ev[0].req.Count != 3 {
		t.Fatalf("events: %+v", ev)
	}

	e.add("112", tokenB, "1001")
	e.notify.take()
	if err := e.mgr.Delete(ctx, "admin", "112", "r"); err != nil {
		t.Fatal(err)
	}
	if n := e.count(`SELECT count(*) FROM webhooks WHERE webhook_id = '112'`); n != 0 {
		t.Fatal("admin delete left the record")
	}
	if ev := e.notify.take(); len(ev) != 1 {
		t.Fatalf("admin delete should trigger an immediate top-up request: %+v", ev)
	}
	if err := e.mgr.Delete(ctx, "admin", "112", "r"); !errors.Is(err, auth.ErrNotFound) {
		t.Fatalf("delete twice: %v", err)
	}
}

func TestRepairNowProbesAndBypassesTheCooldown(t *testing.T) {
	e := newEnv(t)
	e.setup()
	ctx := context.Background()
	e.add("111", tokenA, "1001")
	_ = e.mgr.Reconcile(ctx) // pool short: a request goes out and the cooldown starts
	e.notify.take()

	e.discord.Delete("111")
	w, err := e.mgr.RepairNow(ctx, "111")
	if err != nil || w.Status != StatusDeleted {
		t.Fatalf("repair: %+v %v", w, err)
	}
	if ev := e.notify.take(); len(ev) == 0 || ev[len(ev)-1].op != OpWebhookRepair {
		t.Fatalf("manual repair must ask for replacements immediately: %+v", ev)
	}
	if _, err := e.mgr.RepairNow(ctx, "999"); !errors.Is(err, auth.ErrNotFound) {
		t.Fatalf("unknown webhook: %v", err)
	}
}

func TestListFiltersScopeAndHidesTokens(t *testing.T) {
	e := newEnv(t)
	e.setup()
	e.exec(`INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES ('200', 'g2', 1, 1)`)
	e.exec(`INSERT INTO channels (channel_id, guild_id, name, registered_at, updated_at) VALUES ('2001', '200', 'x', 1, 1)`)
	e.add("111", tokenA, "1001")
	e.add("112", tokenB, "1002")
	e.discord.Add("113", tokenC, "2001", "200")
	if _, err := e.mgr.Register(context.Background(), "a", RegisterInput{ChannelID: "2001", WebhookID: "113", Token: tokenC}, "r"); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	all, _, err := e.mgr.List(ctx, auth.ListOptions{Limit: 10}, registry.Scope{}, Filter{})
	if err != nil || len(all) != 3 {
		t.Fatalf("all: %d %v", len(all), err)
	}
	scoped, _, _ := e.mgr.List(ctx, auth.ListOptions{Limit: 10}, registry.Scope{Restricted: true, GuildIDs: []string{"200"}}, Filter{})
	if len(scoped) != 1 || scoped[0].WebhookID != "113" {
		t.Fatalf("scoped: %+v", scoped)
	}
	// A filter cannot widen the scope.
	esc, _, _ := e.mgr.List(ctx, auth.ListOptions{Limit: 10}, registry.Scope{Restricted: true, GuildIDs: []string{"200"}}, Filter{GuildID: "100"})
	if len(esc) != 0 {
		t.Fatalf("guild filter escaped scope: %+v", esc)
	}
	byChannel, _, _ := e.mgr.List(ctx, auth.ListOptions{Limit: 10}, registry.Scope{}, Filter{ChannelID: "1002"})
	if len(byChannel) != 1 || byChannel[0].WebhookID != "112" {
		t.Fatalf("channel filter: %+v", byChannel)
	}
	page, next, _ := e.mgr.List(ctx, auth.ListOptions{Limit: 2}, registry.Scope{}, Filter{})
	if len(page) != 2 || next == 0 {
		t.Fatalf("pagination: %d %d", len(page), next)
	}
	if b, _ := json.Marshal(all); strings.Contains(string(b), tokenA) {
		t.Fatal("webhook metadata contains a token")
	}
}

func TestPoolChangeHookFiresWhenAChannelCanStartOrStopReceiving(t *testing.T) {
	e := newEnv(t)
	e.setup()
	calls := 0
	e.mgr.SetOnPoolChange(func() { calls++ })
	ctx := context.Background()

	_ = e.mgr.Reconcile(ctx) // 1001 and 1002 have no webhooks: both go NEEDS_REPAIR
	if calls != 2 {
		t.Fatalf("channels flagged for repair notified %d times, want 2", calls)
	}
	e.add("111", tokenA, "1001") // 1001 can receive again
	if calls != 3 {
		t.Fatalf("repair notified %d times, want 3", calls)
	}
	_ = e.mgr.Report(ctx, "111", Result{StatusCode: 404}) // and loses it again
	if calls != 4 {
		t.Fatalf("loss notified %d times, want 4", calls)
	}
	_ = e.mgr.Reconcile(ctx) // nothing changes: no notification
	if calls != 4 {
		t.Fatalf("a no-op pass notified (%d)", calls)
	}
}
