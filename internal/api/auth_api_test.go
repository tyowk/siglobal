package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
	"github.com/tyowk/siglobal/internal/health"
)

type authEnv struct {
	h      http.Handler
	svc    *auth.Service
	master string
	logs   *bytes.Buffer
}

func newAuthEnv(t *testing.T, trusted ...string) *authEnv {
	t.Helper()
	db, err := database.Open(context.Background(), database.Options{Path: filepath.Join(t.TempDir(), "t.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	mk, secret, err := auth.NewMasterKey()
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	log := zerolog.New(&logs)
	svc := auth.NewService(db, mk, log)
	var prefixes []netip.Prefix
	for _, p := range trusted {
		prefixes = append(prefixes, netip.MustParsePrefix(p))
	}
	h := NewRouter(Deps{
		Log: log, Health: health.New(log), Auth: svc,
		Throttle: auth.NewThrottle(10, 60_000_000_000), TrustedProxies: prefixes,
	})
	return &authEnv{h: h, svc: svc, master: secret, logs: &logs}
}

type reqOpts struct {
	token  string
	body   string
	remote string
	header map[string]string
	ctype  string
}

func (e *authEnv) call(t *testing.T, method, path string, o reqOpts) (*httptest.ResponseRecorder, envelope) {
	t.Helper()
	var body *strings.Reader
	if o.body != "" {
		body = strings.NewReader(o.body)
	} else {
		body = strings.NewReader("")
	}
	req := httptest.NewRequest(method, path, body)
	if o.token != "" {
		req.Header.Set("Authorization", "Bearer "+o.token)
	}
	if o.body != "" {
		ct := o.ctype
		if ct == "" {
			ct = "application/json"
		}
		req.Header.Set("Content-Type", ct)
	}
	if o.remote != "" {
		req.RemoteAddr = o.remote
	}
	for k, v := range o.header {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	e.h.ServeHTTP(rec, req)
	var env envelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("not a JSON envelope (%d): %q", rec.Code, rec.Body.String())
	}
	return rec, env
}

func (e *authEnv) createKey(t *testing.T, token, body string) (string, int64) {
	t.Helper()
	rec, env := e.call(t, http.MethodPost, "/v1/apikeys", reqOpts{token: token, body: body})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create key: %d %s", rec.Code, rec.Body.String())
	}
	var d struct {
		ID  int64  `json:"id"`
		Key string `json:"key"`
	}
	if err := json.Unmarshal(env.Data, &d); err != nil || d.Key == "" {
		t.Fatalf("bad create response: %s", rec.Body.String())
	}
	return d.Key, d.ID
}

func TestUnauthenticatedRequestsAreRejected(t *testing.T) {
	e := newAuthEnv(t)
	cases := map[string]reqOpts{
		"no header":      {},
		"wrong token":    {token: "sg_rest_wrong"},
		"garbage":        {token: "hello"},
		"basic scheme":   {header: map[string]string{"Authorization": "Basic " + e.master}},
		"bare token":     {header: map[string]string{"Authorization": e.master}},
		"token in query": {}, // handled below
	}
	var firstBody string
	for name, o := range cases {
		path := "/v1/apikeys"
		if name == "token in query" {
			path += "?api_key=" + e.master + "&token=" + e.master + "&authorization=" + e.master
		}
		rec, env := e.call(t, http.MethodGet, path, o)
		if rec.Code != 401 || env.Error == nil || env.Error.Code != "UNAUTHORIZED" {
			t.Errorf("%s: code=%d env=%+v", name, rec.Code, env)
		}
		if rec.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Errorf("%s: missing WWW-Authenticate", name)
		}
		// Every failure looks identical to the client.
		msg := env.Error.Message
		if firstBody == "" {
			firstBody = msg
		} else if msg != firstBody {
			t.Errorf("%s: failure message differs: %q vs %q", name, msg, firstBody)
		}
	}
}

func TestMasterKeyBootstrapsScopedKeys(t *testing.T) {
	e := newAuthEnv(t)

	reader, _ := e.createKey(t, e.master, `{"name":"reader","permissions":[{"permission":"apikey.read"},{"permission":"gateway.read"}]}`)

	// The new key can read keys but cannot create them or manage gateways.
	rec, _ := e.call(t, http.MethodGet, "/v1/apikeys", reqOpts{token: reader})
	if rec.Code != 200 {
		t.Fatalf("list with read key: %d", rec.Code)
	}
	rec, env := e.call(t, http.MethodPost, "/v1/apikeys", reqOpts{token: reader, body: `{"name":"x","permissions":[{"permission":"apikey.read"}]}`})
	if rec.Code != 403 || env.Error.Code != "FORBIDDEN" {
		t.Fatalf("create without permission: %d %+v", rec.Code, env)
	}
	rec, _ = e.call(t, http.MethodPost, "/v1/gateways", reqOpts{token: reader, body: `{"name":"bot"}`})
	if rec.Code != 403 {
		t.Fatalf("gateway create without permission: %d", rec.Code)
	}
	rec, _ = e.call(t, http.MethodDelete, "/v1/apikeys/1", reqOpts{token: reader})
	if rec.Code != 403 {
		t.Fatalf("revoke without permission: %d", rec.Code)
	}
}

func TestEscalationIsForbiddenOverHTTP(t *testing.T) {
	e := newAuthEnv(t)
	creator, _ := e.createKey(t, e.master, `{"name":"creator","permissions":[{"permission":"apikey.create"}]}`)
	rec, env := e.call(t, http.MethodPost, "/v1/apikeys", reqOpts{token: creator, body: `{"name":"evil","permissions":[{"permission":"system.manage"}]}`})
	if rec.Code != 403 || env.Error.Code != "FORBIDDEN" {
		t.Fatalf("got %d %+v", rec.Code, env)
	}
}

func TestRevokedKeyStopsWorkingImmediately(t *testing.T) {
	e := newAuthEnv(t)
	key, id := e.createKey(t, e.master, `{"name":"temp","permissions":[{"permission":"apikey.read"}]}`)
	if rec, _ := e.call(t, http.MethodGet, "/v1/apikeys", reqOpts{token: key}); rec.Code != 200 {
		t.Fatalf("key should work before revocation: %d", rec.Code)
	}
	rec, env := e.call(t, http.MethodDelete, "/v1/apikeys/"+itoa(id), reqOpts{token: e.master})
	if rec.Code != 200 || !strings.Contains(string(env.Data), `"REVOKED"`) {
		t.Fatalf("revoke: %d %s", rec.Code, rec.Body.String())
	}
	if rec, _ := e.call(t, http.MethodGet, "/v1/apikeys", reqOpts{token: key}); rec.Code != 401 {
		t.Fatalf("revoked key accepted: %d", rec.Code)
	}
}

func TestPatchAPIKeyEnforcesGrantScopeAndInvalidatesPermissions(t *testing.T) {
	e := newAuthEnv(t)
	key, id := e.createKey(t, e.master, `{"name":"old","permissions":[{"permission":"apikey.read"}]}`)

	rec, _ := e.call(t, http.MethodPatch, "/v1/apikeys/"+itoa(id),
		reqOpts{token: e.master, body: `{"name":"renamed","permissions":[{"permission":"metrics.read"}]}`})
	if rec.Code != http.StatusOK {
		t.Fatalf("patch API key: %d %s", rec.Code, rec.Body.String())
	}
	if rec, _ := e.call(t, http.MethodGet, "/v1/apikeys", reqOpts{token: key}); rec.Code != http.StatusForbidden {
		t.Fatalf("removed grant remained effective: %d", rec.Code)
	}
}

func TestPatchAPIKeyRejectsPrivilegeEscalation(t *testing.T) {
	e := newAuthEnv(t)
	creator, _ := e.createKey(t, e.master, `{"name":"creator","permissions":[{"permission":"apikey.create"}]}`)
	_, id := e.createKey(t, e.master, `{"name":"target","permissions":[{"permission":"apikey.read"}]}`)
	rec, env := e.call(t, http.MethodPatch, "/v1/apikeys/"+itoa(id),
		reqOpts{token: creator, body: `{"permissions":[{"permission":"system.manage"}]}`})
	if rec.Code != http.StatusForbidden || env.Error == nil || env.Error.Code != "FORBIDDEN" {
		t.Fatalf("patch escalation = %d %s", rec.Code, rec.Body.String())
	}
}

func TestPatchGatewayName(t *testing.T) {
	e := newAuthEnv(t)
	created, env := e.call(t, http.MethodPost, "/v1/gateways", reqOpts{token: e.master, body: `{"name":"before"}`})
	if created.Code != http.StatusCreated {
		t.Fatalf("create gateway: %d %s", created.Code, created.Body.String())
	}
	var data struct {
		GatewayID string `json:"gateway_id"`
	}
	if err := json.Unmarshal(env.Data, &data); err != nil || data.GatewayID == "" {
		t.Fatalf("gateway response: %s", created.Body.String())
	}
	rec, _ := e.call(t, http.MethodPatch, "/v1/gateways/"+data.GatewayID,
		reqOpts{token: e.master, body: `{"name":"after"}`})
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"name":"after"`) {
		t.Fatalf("patch gateway: %d %s", rec.Code, rec.Body.String())
	}
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

func TestKeyResponsesNeverExposeHashOrSecret(t *testing.T) {
	e := newAuthEnv(t)
	key, id := e.createKey(t, e.master, `{"name":"k","permissions":[{"permission":"guild.read","guild_scope":"123"}]}`)

	for _, path := range []string{"/v1/apikeys", "/v1/apikeys/" + itoa(id)} {
		rec, _ := e.call(t, http.MethodGet, path, reqOpts{token: e.master})
		body := rec.Body.String()
		if strings.Contains(body, key) || strings.Contains(body, "key_hash") || strings.Contains(body, auth.HashToken(key)) {
			t.Fatalf("%s leaks key material: %s", path, body)
		}
		if !strings.Contains(body, `"guild_scope":"123"`) {
			t.Fatalf("%s lacks grant: %s", path, body)
		}
	}
}

func TestCreateKeyRequestValidation(t *testing.T) {
	e := newAuthEnv(t)
	ok := `"permissions":[{"permission":"metrics.read"}]`
	cases := map[string]reqOpts{
		"not json":        {body: `nope`},
		"wrong type":      {body: `{"name":"k",` + ok + `}`, ctype: "text/plain"},
		"unknown field":   {body: `{"name":"k",` + ok + `,"admin":true}`},
		"trailing data":   {body: `{"name":"k",` + ok + `} {}`},
		"missing perms":   {body: `{"name":"k"}`},
		"unknown perm":    {body: `{"name":"k","permissions":[{"permission":"root"}]}`},
		"bad guild scope": {body: `{"name":"k","permissions":[{"permission":"guild.read","guild_scope":"x"}]}`},
		"empty name":      {body: `{"name":"",` + ok + `}`},
	}
	for name, o := range cases {
		o.token = e.master
		rec, env := e.call(t, http.MethodPost, "/v1/apikeys", o)
		if rec.Code != 400 || env.Error == nil || env.Error.Code != "INVALID_REQUEST" {
			t.Errorf("%s: %d %s", name, rec.Code, rec.Body.String())
		}
	}

	huge := `{"name":"` + strings.Repeat("a", 2<<20) + `"}`
	rec, env := e.call(t, http.MethodPost, "/v1/apikeys", reqOpts{token: e.master, body: huge})
	if rec.Code != 413 || env.Error.Code != "PAYLOAD_TOO_LARGE" {
		t.Fatalf("oversize: %d %s", rec.Code, rec.Body.String())
	}
}

func TestPaginationParameters(t *testing.T) {
	e := newAuthEnv(t)
	for range 3 {
		e.createKey(t, e.master, `{"name":"k","permissions":[{"permission":"metrics.read"}]}`)
	}
	rec, env := e.call(t, http.MethodGet, "/v1/apikeys?limit=2", reqOpts{token: e.master})
	var page struct {
		Items      []json.RawMessage `json:"items"`
		NextCursor *string           `json:"next_cursor"`
	}
	if err := json.Unmarshal(env.Data, &page); err != nil || rec.Code != 200 || len(page.Items) != 2 || page.NextCursor == nil {
		t.Fatalf("page 1: %d %s", rec.Code, rec.Body.String())
	}
	_, env = e.call(t, http.MethodGet, "/v1/apikeys?limit=2&cursor="+*page.NextCursor, reqOpts{token: e.master})
	page.NextCursor = nil
	if err := json.Unmarshal(env.Data, &page); err != nil || len(page.Items) != 1 || page.NextCursor != nil {
		t.Fatalf("page 2: %s", string(env.Data))
	}
	for _, q := range []string{"limit=0", "limit=101", "limit=x", "order=sideways", "cursor=!!!", "status=BOGUS"} {
		rec, _ := e.call(t, http.MethodGet, "/v1/apikeys?"+q, reqOpts{token: e.master})
		if rec.Code != 400 {
			t.Errorf("%s: %d", q, rec.Code)
		}
	}
	if rec, _ := e.call(t, http.MethodGet, "/v1/apikeys/abc", reqOpts{token: e.master}); rec.Code != 400 {
		t.Errorf("bad id: %d", rec.Code)
	}
	if rec, _ := e.call(t, http.MethodGet, "/v1/apikeys/999", reqOpts{token: e.master}); rec.Code != 404 {
		t.Errorf("missing key: %d", rec.Code)
	}
}

func TestMethodsAndPermissionsOnProtectedRoutes(t *testing.T) {
	e := newAuthEnv(t)
	rec, env := e.call(t, http.MethodPut, "/v1/apikeys", reqOpts{token: e.master})
	if rec.Code != 405 || env.Error.Code != "METHOD_NOT_ALLOWED" || rec.Header().Get("Allow") != "GET, POST" {
		t.Fatalf("405: %d %q", rec.Code, rec.Header().Get("Allow"))
	}
	// Health stays public.
	if rec, _ := e.call(t, http.MethodGet, "/health/live", reqOpts{}); rec.Code != 200 {
		t.Fatalf("health: %d", rec.Code)
	}
}

func TestGatewayEndpoints(t *testing.T) {
	e := newAuthEnv(t)
	rec, env := e.call(t, http.MethodPost, "/v1/gateways", reqOpts{token: e.master, body: `{"name":"bot"}`})
	var created struct {
		GatewayID  string `json:"gateway_id"`
		Credential string `json:"credential"`
		Status     string `json:"status"`
	}
	if err := json.Unmarshal(env.Data, &created); err != nil || rec.Code != 201 || created.Credential == "" || created.Status != "ACTIVE" {
		t.Fatalf("create: %d %s", rec.Code, rec.Body.String())
	}
	if !strings.HasPrefix(created.GatewayID, "gwid_") || !strings.HasPrefix(created.Credential, "sg_gateway_") {
		t.Fatalf("unexpected gateway identity/credential: %+v", created)
	}

	// Listing and reading never show the one-time credential.
	for _, path := range []string{"/v1/gateways", "/v1/gateways/" + created.GatewayID} {
		rec, _ := e.call(t, http.MethodGet, path, reqOpts{token: e.master})
		if rec.Code != 200 || strings.Contains(rec.Body.String(), created.Credential) || strings.Contains(rec.Body.String(), `"credential"`) {
			t.Fatalf("%s: %d %s", path, rec.Code, rec.Body.String())
		}
	}

	// Gateway credential works for gateway auth, but not REST.
	if _, err := e.svc.AuthenticateGatewayAPIKey(context.Background(), created.Credential); err != nil {
		t.Fatalf("gateway credential authentication: %v", err)
	}
	if rec, _ := e.call(t, http.MethodGet, "/v1/gateways", reqOpts{token: created.Credential}); rec.Code != 401 {
		t.Fatalf("gateway credential must not authenticate REST: %d", rec.Code)
	}

	rec, _ = e.call(t, http.MethodDelete, "/v1/gateways/"+created.GatewayID, reqOpts{token: e.master})
	if rec.Code != 200 {
		t.Fatalf("revoke: %d", rec.Code)
	}
	if _, err := e.svc.AuthenticateGatewayAPIKey(context.Background(), created.Credential); err == nil {
		t.Fatal("revoked gateway credential still works")
	}
	if rec, _ := e.call(t, http.MethodGet, "/v1/gateways/gwid_missing", reqOpts{token: e.master}); rec.Code != 404 {
		t.Fatalf("missing gateway: %d", rec.Code)
	}
}

func TestFailedAuthenticationIsThrottledPerClient(t *testing.T) {
	e := newAuthEnv(t)
	bad := reqOpts{token: "sg_rest_bad", remote: "192.0.2.10:5000"}
	for i := range 10 {
		if rec, _ := e.call(t, http.MethodGet, "/v1/apikeys", bad); rec.Code != 401 {
			t.Fatalf("attempt %d: %d", i, rec.Code)
		}
	}
	rec, env := e.call(t, http.MethodGet, "/v1/apikeys", bad)
	if rec.Code != 429 || env.Error.Code != "RATE_LIMITED" || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("expected throttle: %d %s", rec.Code, rec.Body.String())
	}
	// Even a valid credential is blocked from the throttled address...
	if rec, _ := e.call(t, http.MethodGet, "/v1/apikeys", reqOpts{token: e.master, remote: "192.0.2.10:5001"}); rec.Code != 429 {
		t.Fatalf("throttled client got through: %d", rec.Code)
	}
	// ...but other clients are unaffected.
	if rec, _ := e.call(t, http.MethodGet, "/v1/apikeys", reqOpts{token: e.master, remote: "192.0.2.11:5000"}); rec.Code != 200 {
		t.Fatalf("other client blocked: %d", rec.Code)
	}
	// Successful requests and missing credentials do not count as failures.
	for range 15 {
		e.call(t, http.MethodGet, "/v1/apikeys", reqOpts{token: e.master, remote: "192.0.2.12:1"})
		e.call(t, http.MethodGet, "/v1/apikeys", reqOpts{remote: "192.0.2.13:1"})
	}
	if rec, _ := e.call(t, http.MethodGet, "/v1/apikeys", reqOpts{token: e.master, remote: "192.0.2.12:1"}); rec.Code != 200 {
		t.Fatalf("successful client throttled: %d", rec.Code)
	}
}

func TestThrottleUsesForwardedAddressOnlyFromTrustedProxy(t *testing.T) {
	e := newAuthEnv(t, "10.0.0.0/8")
	attack := func(remote, xff string) {
		for range 10 {
			e.call(t, http.MethodGet, "/v1/apikeys", reqOpts{token: "sg_rest_bad", remote: remote, header: map[string]string{"X-Forwarded-For": xff}})
		}
	}
	status := func(remote, xff string) int {
		rec, _ := e.call(t, http.MethodGet, "/v1/apikeys", reqOpts{token: e.master, remote: remote, header: map[string]string{"X-Forwarded-For": xff}})
		return rec.Code
	}

	// Behind the proxy, one abusive client does not lock out the others.
	attack("10.0.0.1:1", "203.0.113.9")
	if got := status("10.0.0.1:1", "203.0.113.9"); got != 429 {
		t.Fatalf("abusive client not throttled: %d", got)
	}
	if got := status("10.0.0.1:1", "203.0.113.10"); got != 200 {
		t.Fatalf("innocent client behind same proxy blocked: %d", got)
	}
	// A client appending its own spoofed entries cannot hide: the right-most
	// untrusted hop is used.
	if got := status("10.0.0.1:1", "198.51.100.1, 203.0.113.9"); got != 429 {
		t.Fatalf("spoofed left-most entry honoured: %d", got)
	}

	// An untrusted peer's X-Forwarded-For is ignored entirely.
	attack("192.0.2.50:1", "203.0.113.77")
	if got := status("192.0.2.50:1", "203.0.113.78"); got != 429 {
		t.Fatalf("untrusted peer escaped throttling with a forged header: %d", got)
	}
}

func TestSecretsNeverReachLogs(t *testing.T) {
	e := newAuthEnv(t)
	key, id := e.createKey(t, e.master, `{"name":"k","permissions":[{"permission":"apikey.read"}]}`)
	_, env := e.call(t, http.MethodPost, "/v1/gateways", reqOpts{token: e.master, body: `{"name":"bot"}`})
	var gw struct {
		Credential string `json:"credential"`
	}
	_ = json.Unmarshal(env.Data, &gw)

	e.call(t, http.MethodGet, "/v1/apikeys", reqOpts{token: key})
	e.call(t, http.MethodGet, "/v1/apikeys", reqOpts{token: "sg_rest_attacker_guess_1234567890"})
	e.call(t, http.MethodGet, "/v1/apikeys?api_key="+key, reqOpts{})
	e.call(t, http.MethodDelete, "/v1/apikeys/"+itoa(id), reqOpts{token: e.master})

	logs := e.logs.String()
	for name, secret := range map[string]string{
		"master key":         e.master,
		"api key":            key,
		"gateway credential": gw.Credential,
		"guessed token":      "attacker_guess_1234567890",
	} {
		if secret == "" || strings.Contains(logs, secret) {
			t.Errorf("%s found in logs (or empty)", name)
		}
	}
	if !strings.Contains(logs, `"result":"invalid_credentials"`) || !strings.Contains(logs, `"client_ip"`) {
		t.Errorf("failed authentication should be logged with client IP: %s", logs)
	}
}
