package auth

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/database"
)

type env struct {
	svc    *Service
	db     *database.DB
	master *Principal
	secret string
	clock  *time.Time
}

func newEnv(t *testing.T) *env {
	t.Helper()
	db, err := database.Open(context.Background(), database.Options{Path: filepath.Join(t.TempDir(), "t.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	mk, secret, err := NewMasterKey()
	if err != nil {
		t.Fatal(err)
	}
	svc := NewService(db, mk, zerolog.Nop())
	clock := time.Unix(1_800_000_000, 0)
	svc.now = func() time.Time { return clock }
	e := &env{svc: svc, db: db, secret: secret, clock: &clock}
	p, err := svc.AuthenticateBearer(context.Background(), secret)
	if err != nil {
		t.Fatal(err)
	}
	e.master = p
	svc.now = func() time.Time { return *e.clock }
	return e
}

func (e *env) mustCreate(t *testing.T, actor *Principal, name string, grants ...Grant) (*APIKey, string) {
	t.Helper()
	k, tok, err := e.svc.CreateAPIKey(context.Background(), actor, CreateAPIKeyInput{Name: name, Grants: grants}, "req")
	if err != nil {
		t.Fatalf("create %q: %v", name, err)
	}
	return k, tok
}

func count(t *testing.T, e *env, q string, args ...any) int {
	t.Helper()
	var n int
	if err := e.db.Reader.QueryRow(q, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestRandomTokens(t *testing.T) {
	seen := map[string]bool{}
	for range 200 {
		tok, err := randomToken(RESTAPIKeyPrefix)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(tok, "sg_rest_") || len(tok) != len("sg_rest_")+43 || seen[tok] {
			t.Fatalf("bad or duplicate token %q", tok)
		}
		seen[tok] = true
	}
	gw, err := randomToken(GatewayKeyPrefix)
	if err != nil || !strings.HasPrefix(gw, "sg_gateway_") {
		t.Fatalf("bad gateway token: %q %v", gw, err)
	}
	if HashToken("a") == HashToken("b") || len(HashToken("a")) != 64 {
		t.Fatal("hash broken")
	}
}

func TestPermissionCheck(t *testing.T) {
	p := &Principal{Kind: KindAPIKey, grants: []Grant{
		{Permission: GuildRead, GuildScope: new("111")},
		{Permission: ChannelRead},
	}}
	cases := []struct {
		perm  Permission
		guild string
		want  bool
	}{
		{GuildRead, "111", true},
		{GuildRead, "222", false}, // other guild
		{GuildRead, "", false},    // scoped grant never satisfies a global check
		{ChannelRead, "", true},
		{ChannelRead, "999", true}, // global grant covers every guild
		{GuildManage, "111", false},
		{Permission("bogus.perm"), "", false},
	}
	for _, c := range cases {
		if got := p.Can(c.perm, c.guild); got != c.want {
			t.Errorf("Can(%s, %q) = %v, want %v", c.perm, c.guild, got, c.want)
		}
	}
	if !p.HasAny(GuildRead) || p.HasAny(GuildManage) {
		t.Error("HasAny wrong")
	}
	var nilP *Principal
	if nilP.Can(GuildRead, "") || nilP.HasAny(GuildRead) {
		t.Error("nil principal must have no permissions")
	}
	master := &Principal{Kind: KindMaster, all: true}
	if !master.Can(SystemManage, "") || !master.Can(GuildRead, "5") || master.Can(Permission("bogus"), "") {
		t.Error("master should hold every known permission and nothing else")
	}
}

func TestScopablePermissions(t *testing.T) {
	for _, p := range AllPermissions() {
		want := strings.HasPrefix(string(p), "guild.") || strings.HasPrefix(string(p), "channel.") ||
			strings.HasPrefix(string(p), "message.") || strings.HasPrefix(string(p), "webhook.") || strings.HasPrefix(string(p), "moderation.")
		if p.Scopable() != want {
			t.Errorf("%s scopable = %v", p, p.Scopable())
		}
	}
	if len(AllPermissions()) != 27 {
		t.Fatalf("permission count = %d", len(AllPermissions()))
	}
}

func TestMasterKey(t *testing.T) {
	mk, secret, err := NewMasterKey()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(secret, "sg_master_") || !mk.Verify(secret) {
		t.Fatal("generated key does not verify")
	}
	_, other, _ := NewMasterKey()
	if mk.Verify(other) || mk.Verify("") || mk.Verify(secret+"x") || mk.Verify(strings.Repeat("a", 500)) {
		t.Fatal("wrong key verified")
	}
	if got := mk.String() + (*MasterKey)(nil).String(); strings.Contains(got, secret) {
		t.Fatal("secret leaked via String")
	}

	// Master key authenticates REST bootstrap path, but never the gateway socket.
	e := newEnv(t)
	p, err := e.svc.AuthenticateBearer(context.Background(), e.secret)
	if err != nil || p.Kind != KindMaster || !p.Can(APIKeyCreate, "") {
		t.Fatalf("master should authenticate REST bootstrap: %+v %v", p, err)
	}
	if _, err := e.svc.AuthenticateGatewayAPIKey(context.Background(), e.secret); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("master key must not authenticate gateway websocket: %v", err)
	}

	path := filepath.Join(t.TempDir(), "run", "master.sock")
	socket, err := mk.StartLocalMasterKeySocket(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeSocket == 0 || info.Mode().Perm() != 0o600 {
		t.Fatalf("socket mode: %v %v", info, err)
	}
	read, err := ReadLocalMasterKey(path)
	if err != nil || read != secret {
		t.Fatalf("local retrieval = %q, %v", read, err)
	}
	if err := socket.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("socket remained after close: %v", err)
	}
	var nilKey *MasterKey
	if nilKey.Verify(secret) {
		t.Fatal("nil master key verified")
	}
}

func TestAuthenticateBearerRejectsGarbage(t *testing.T) {
	e := newEnv(t)
	gw, gwCred, err := e.svc.IssueGateway(context.Background(), e.master, "gw", "r")
	if err != nil {
		t.Fatal(err)
	}
	_, restKey := e.mustCreate(t, e.master, "rest", Grant{Permission: MetricsRead})
	for _, tok := range []string{
		"", "x",
		"sg_rest_", "sg_rest_nope",
		"sg_gateway_", "sg_gateway_nope",
		"sg_master_nope",
		"sg_live_legacy", "sg_gw_legacy",
		"Bearer sg_rest_x",
		gwCred, // gateway credential must never authenticate REST
		gw.ID,  // gateway ID is not a secret and not a credential
		strings.Repeat("a", 300),
	} {
		if _, err := e.svc.AuthenticateBearer(context.Background(), tok); !errors.Is(err, ErrInvalidCredentials) {
			t.Errorf("token %.20q: got %v", tok, err)
		}
	}
	// REST keys are still accepted (control case).
	if _, err := e.svc.AuthenticateBearer(context.Background(), restKey); err != nil {
		t.Fatalf("rest key should authenticate REST: %v", err)
	}
	// A service without a master key never accepts master tokens.
	noMaster := NewService(e.db, nil, zerolog.Nop())
	if _, err := noMaster.AuthenticateBearer(context.Background(), e.secret); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("got %v", err)
	}
}

func TestAPIKeyLifecycle(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	key, tok := e.mustCreate(t, e.master, "  ci key  ",
		Grant{Permission: GuildRead, GuildScope: new("42")}, Grant{Permission: GuildRead, GuildScope: new("42")}, Grant{Permission: MetricsRead})

	if key.Name != "ci key" || len(key.Permissions) != 2 || key.OwnerID != "master" || key.Status != "ACTIVE" {
		t.Fatalf("unexpected key: %+v", key)
	}
	if !strings.HasPrefix(tok, "sg_rest_") {
		t.Fatal("bad key format")
	}

	// Only a hash is stored: the plaintext appears nowhere in the database.
	if n := count(t, e, `SELECT count(*) FROM api_keys WHERE key_hash = ?`, HashToken(tok)); n != 1 {
		t.Fatal("hash not stored")
	}
	if n := count(t, e, `SELECT count(*) FROM api_keys WHERE key_hash = ? OR name = ? OR owner_id = ?`, tok, tok, tok); n != 0 {
		t.Fatal("plaintext key stored")
	}
	if n := count(t, e, `SELECT count(*) FROM audit_logs WHERE metadata_json LIKE ?`, "%"+tok+"%"); n != 0 {
		t.Fatal("plaintext key in audit log")
	}

	p, err := e.svc.AuthenticateBearer(ctx, tok)
	if err != nil {
		t.Fatal(err)
	}
	if !p.Can(GuildRead, "42") || p.Can(GuildRead, "43") || p.Can(GuildRead, "") || !p.Can(MetricsRead, "") || p.Can(UserBan, "") {
		t.Fatal("permissions wrong")
	}
	if p.ActorID() != "apikey:1" || p.OwnerID != "master" {
		t.Fatalf("principal: %+v", p)
	}

	// Revocation takes effect on the very next request.
	if _, err := e.svc.RevokeAPIKey(ctx, e.master, key.ID, "r"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.AuthenticateBearer(ctx, tok); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("revoked key still works: %v", err)
	}
	// Idempotent; one audit record for the revoke.
	again, err := e.svc.RevokeAPIKey(ctx, e.master, key.ID, "r")
	if err != nil || again.Status != "REVOKED" || again.RevokedAt == nil {
		t.Fatalf("second revoke: %+v %v", again, err)
	}
	if n := count(t, e, `SELECT count(*) FROM audit_logs WHERE action = 'apikey.revoke'`); n != 1 {
		t.Fatalf("revoke audit rows = %d", n)
	}
	if _, err := e.svc.RevokeAPIKey(ctx, e.master, 999, "r"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("got %v", err)
	}
	if n := count(t, e, `SELECT count(*) FROM audit_logs WHERE action = 'apikey.create' AND result = 'SUCCESS'`); n != 1 {
		t.Fatal("create not audited")
	}
}

func TestAPIKeyPermissionCacheIsBoundedAndRevocationIsImmediate(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.svc.SetCacheMaxEntries(1)
	_, firstToken := e.mustCreate(t, e.master, "first", Grant{Permission: MetricsRead})
	second, secondToken := e.mustCreate(t, e.master, "second", Grant{Permission: GuildRead})
	for _, token := range []string{firstToken, secondToken} {
		if _, err := e.svc.AuthenticateBearer(ctx, token); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(e.svc.grants); got != 1 {
		t.Fatalf("cached permission entries = %d, want bounded size 1", got)
	}
	if got := len(e.svc.lastTouch); got > 1 {
		t.Fatalf("last-use cache entries = %d, want bounded size 1", got)
	}
	if _, err := e.svc.RevokeAPIKey(ctx, e.master, second.ID, "r"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.AuthenticateBearer(ctx, secondToken); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("revoked key still works with cached permissions: %v", err)
	}
	if _, err := e.svc.AuthenticateBearer(ctx, firstToken); err != nil {
		t.Fatalf("first key unexpectedly revoked: %v", err)
	}
}

func TestAPIKeyExpiry(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	exp := e.clock.Unix() + 100
	_, tok, err := e.svc.CreateAPIKey(ctx, e.master, CreateAPIKeyInput{Name: "short", Grants: []Grant{{Permission: MetricsRead}}, ExpiresAt: &exp}, "r")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.AuthenticateBearer(ctx, tok); err != nil {
		t.Fatal(err)
	}
	*e.clock = e.clock.Add(100 * time.Second)
	if _, err := e.svc.AuthenticateBearer(ctx, tok); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("expired key still works: %v", err)
	}
}

func TestCreateAPIKeyValidation(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	now := e.clock.Unix()
	past, far := now-1, now+11*365*24*3600
	ok := []Grant{{Permission: MetricsRead}}
	cases := map[string]CreateAPIKeyInput{
		"empty name":      {Name: "  ", Grants: ok},
		"control char":    {Name: "a\x00b", Grants: ok},
		"long name":       {Name: strings.Repeat("x", 101), Grants: ok},
		"no grants":       {Name: "k"},
		"unknown perm":    {Name: "k", Grants: []Grant{{Permission: "god.mode"}}},
		"scoped global":   {Name: "k", Grants: []Grant{{Permission: APIKeyRead, GuildScope: new("1")}}},
		"bad guild id":    {Name: "k", Grants: []Grant{{Permission: GuildRead, GuildScope: new("abc")}}},
		"empty guild id":  {Name: "k", Grants: []Grant{{Permission: GuildRead, GuildScope: new("")}}},
		"expired already": {Name: "k", Grants: ok, ExpiresAt: &past},
		"expires too far": {Name: "k", Grants: ok, ExpiresAt: &far},
	}
	for name, in := range cases {
		_, _, err := e.svc.CreateAPIKey(ctx, e.master, in, "r")
		if _, ok := errors.AsType[*InvalidInputError](err); !ok {
			t.Errorf("%s: got %v, want InvalidInputError", name, err)
		}
	}
	if n := count(t, e, `SELECT count(*) FROM api_keys`); n != 0 {
		t.Fatalf("%d keys created by invalid requests", n)
	}
}

func TestNoPrivilegeEscalation(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	_, tok := e.mustCreate(t, e.master, "creator",
		Grant{Permission: APIKeyCreate},
		Grant{Permission: GuildRead, GuildScope: new("1")})
	creator, err := e.svc.AuthenticateBearer(ctx, tok)
	if err != nil {
		t.Fatal(err)
	}

	try := func(g Grant) error {
		_, _, err := e.svc.CreateAPIKey(ctx, creator, CreateAPIKeyInput{Name: "child", Grants: []Grant{g}}, "r")
		return err
	}
	if err := try(Grant{Permission: GuildRead, GuildScope: new("1")}); err != nil {
		t.Fatalf("same scope should be allowed: %v", err)
	}
	for name, g := range map[string]Grant{
		"global from scoped":  {Permission: GuildRead},
		"other guild":         {Permission: GuildRead, GuildScope: new("2")},
		"permission not held": {Permission: UserBan},
		"apikey.revoke":       {Permission: APIKeyRevoke},
	} {
		if err := try(g); !errors.Is(err, ErrForbidden) {
			t.Errorf("%s: got %v, want ErrForbidden", name, err)
		}
	}
	if n := count(t, e, `SELECT count(*) FROM audit_logs WHERE action = 'apikey.create' AND result = 'FAILURE'`); n != 4 {
		t.Fatalf("denied attempts audited = %d, want 4", n)
	}
	// The child's owner is the creator's owner.
	if n := count(t, e, `SELECT count(*) FROM api_keys WHERE owner_id = 'master'`); n != 2 {
		t.Fatalf("owner propagation: %d", n)
	}
}

func TestLastUsedIsThrottled(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	_, tok := e.mustCreate(t, e.master, "k", Grant{Permission: MetricsRead})
	lastUsed := func() int64 {
		var v sql.NullInt64
		if err := e.db.Reader.QueryRow(`SELECT last_used_at FROM api_keys`).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v.Int64
	}
	if lastUsed() != 0 {
		t.Fatal("last_used_at should start empty")
	}
	t0 := e.clock.Unix()
	e.svc.AuthenticateBearer(ctx, tok)
	*e.clock = e.clock.Add(30 * time.Second)
	e.svc.AuthenticateBearer(ctx, tok)
	if lastUsed() != t0 {
		t.Fatalf("write was not throttled: %d", lastUsed())
	}
	*e.clock = e.clock.Add(31 * time.Second)
	e.svc.AuthenticateBearer(ctx, tok)
	if lastUsed() != e.clock.Unix() {
		t.Fatalf("last_used_at not refreshed: %d", lastUsed())
	}
}

func TestListAPIKeysPagination(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	var ids []int64
	for range 5 {
		k, _ := e.mustCreate(t, e.master, "k", Grant{Permission: MetricsRead})
		ids = append(ids, k.ID)
	}
	if _, err := e.svc.RevokeAPIKey(ctx, e.master, ids[1], "r"); err != nil {
		t.Fatal(err)
	}

	var got []int64
	var after int64
	for pages := 0; ; pages++ {
		keys, next, err := e.svc.ListAPIKeys(ctx, ListOptions{Limit: 2, AfterID: after})
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range keys {
			got = append(got, k.ID)
			if len(k.Permissions) != 1 {
				t.Fatalf("grants not attached: %+v", k)
			}
		}
		if next == 0 {
			if pages != 2 {
				t.Fatalf("pages = %d", pages+1)
			}
			break
		}
		after = next
	}
	if len(got) != 5 || got[0] != ids[0] || got[4] != ids[4] {
		t.Fatalf("ascending walk = %v", got)
	}

	keys, _, _ := e.svc.ListAPIKeys(ctx, ListOptions{Limit: 10, Desc: true})
	if len(keys) != 5 || keys[0].ID != ids[4] {
		t.Fatalf("desc order wrong: %v", keys)
	}
	keys, _, _ = e.svc.ListAPIKeys(ctx, ListOptions{Limit: 10, Status: "REVOKED"})
	if len(keys) != 1 || keys[0].ID != ids[1] {
		t.Fatalf("status filter wrong: %v", keys)
	}
}

func TestGatewayAPIKeyIsPermissionScopedAndRevocable(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	gw, apiKey, err := e.svc.IssueGateway(ctx, e.master, "process bot", "req")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(gw.ID, "gwid_") {
		t.Fatalf("gateway id prefix = %q", gw.ID)
	}
	if !strings.HasPrefix(apiKey, "sg_gateway_") {
		t.Fatalf("gateway credential prefix = %q", apiKey[:20])
	}
	authenticated, err := e.svc.AuthenticateGatewayAPIKey(ctx, apiKey)
	if err != nil {
		t.Fatalf("authenticate issued gateway credential: %v", err)
	}
	if authenticated.ID != gw.ID || authenticated.APIKeyID == 0 {
		t.Fatalf("authenticated gateway = %+v, want gateway %s and key ID", authenticated, gw.ID)
	}
	// Gateway credentials must never authenticate REST, even though they carry gateway.connect.
	if _, err := e.svc.AuthenticateBearer(ctx, apiKey); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("gateway credential unexpectedly authenticated REST: %v", err)
	}
	// Gateway ID is public identifier, not a credential.
	if _, err := e.svc.AuthenticateGatewayAPIKey(ctx, gw.ID); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("gateway ID accepted as credential: %v", err)
	}
	// REST key with gateway.connect permission still cannot connect gateway websocket.
	_, restKey := e.mustCreate(t, e.master, "rest connect", Grant{Permission: GatewayConnect})
	if _, err := e.svc.AuthenticateGatewayAPIKey(ctx, restKey); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("REST key authenticated as gateway credential: %v", err)
	}

	_, err = e.svc.RevokeGateway(ctx, e.master, gw.ID, "req")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.AuthenticateGatewayAPIKey(ctx, apiKey); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("revoked gateway key still works: %v", err)
	}
}

func TestThrottle(t *testing.T) {
	now := time.Unix(1000, 0)
	th := NewThrottle(3, time.Minute)
	th.now = func() time.Time { return now }

	for i := range 3 {
		if ok, _ := th.Allow("a"); !ok {
			t.Fatalf("blocked too early at %d", i)
		}
		th.Fail("a")
	}
	ok, retry := th.Allow("a")
	if ok || retry <= 0 || retry > time.Minute {
		t.Fatalf("expected block, got ok=%v retry=%v", ok, retry)
	}
	if ok, _ := th.Allow("b"); !ok {
		t.Fatal("other key must be unaffected")
	}
	now = now.Add(61 * time.Second)
	if ok, _ := th.Allow("a"); !ok {
		t.Fatal("block should lift after the window")
	}
	th.Fail("a")
	if th.entries["a"].count != 1 {
		t.Fatal("counter should restart after the window")
	}
}

func TestThrottleMemoryIsBounded(t *testing.T) {
	th := NewThrottle(3, time.Minute)
	th.maxEntries = 50
	for i := range 1000 {
		th.Fail(string(rune('a'+i%26)) + strings.Repeat("x", i))
	}
	if len(th.entries) > 50 {
		t.Fatalf("entries = %d", len(th.entries))
	}
}
