package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
	"github.com/tyowk/siglobal/internal/gateway"
	"github.com/tyowk/siglobal/internal/health"
	"github.com/tyowk/siglobal/internal/registry"
	"github.com/tyowk/siglobal/internal/routing"
)

type regEnv struct {
	*authEnv
	db *database.DB
}

func newRegEnv(t *testing.T) *regEnv {
	t.Helper()
	db, err := database.Open(context.Background(), database.Options{Path: filepath.Join(t.TempDir(), "t.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	mk, secret, _ := auth.NewMasterKey()
	var logs bytes.Buffer
	log := zerolog.New(&logs)
	svc := auth.NewService(db, mk, log)
	throttle := auth.NewThrottle(1000, time.Minute)
	hub := gateway.NewHub(db, svc, throttle, gateway.Config{}, log)
	reg := registry.NewService(db, log)
	h := NewRouter(Deps{Log: log, Health: health.New(log), Auth: svc, Throttle: throttle, Gateway: hub, Registry: reg, Routing: routing.New(db, log)})
	return &regEnv{authEnv: &authEnv{h: h, svc: svc, master: secret, logs: &logs}, db: db}
}

func (e *regEnv) scopedKey(t *testing.T, perms string) string {
	t.Helper()
	k, _ := e.createKey(t, e.master, `{"name":"k","permissions":[`+perms+`]}`)
	return k
}

func (e *regEnv) do(t *testing.T, token, method, path, body string) (int, envelope) {
	t.Helper()
	rec, env := e.call(t, method, path, reqOpts{token: token, body: body})
	return rec.Code, env
}

func code(env envelope) string {
	if env.Error == nil {
		return ""
	}
	return env.Error.Code
}

func TestGuildLifecycleOverREST(t *testing.T) {
	e := newRegEnv(t)
	m := e.master

	st, env := e.do(t, m, http.MethodPost, "/v1/guilds", `{"guild_id":"100","name":"Alpha"}`)
	if st != 201 || !strings.Contains(string(env.Data), `"status":"ACTIVE"`) {
		t.Fatalf("create: %d %s", st, env.Data)
	}
	// Registering the same guild again is a conflict, not a second record.
	if st, env := e.do(t, m, http.MethodPost, "/v1/guilds", `{"guild_id":"100","name":"Other"}`); st != 409 || code(env) != "RESOURCE_CONFLICT" {
		t.Fatalf("duplicate: %d %s", st, code(env))
	}
	if st, _ := e.do(t, m, http.MethodGet, "/v1/guilds/100", ""); st != 200 {
		t.Fatalf("get: %d", st)
	}
	if st, env := e.do(t, m, http.MethodPatch, "/v1/guilds/100", `{"name":"Beta","status":"SUSPENDED"}`); st != 200 ||
		!strings.Contains(string(env.Data), `"Beta"`) || !strings.Contains(string(env.Data), `"SUSPENDED"`) {
		t.Fatalf("patch: %d %s", st, env.Data)
	}
	for name, body := range map[string]string{
		"empty":         `{}`,
		"bad status":    `{"status":"NEEDS_REPAIR"}`,
		"unknown field": `{"owner":"me"}`,
	} {
		if st, _ := e.do(t, m, http.MethodPatch, "/v1/guilds/100", body); st != 400 {
			t.Errorf("%s: %d", name, st)
		}
	}
	for name, body := range map[string]string{
		"bad id":        `{"guild_id":"abc","name":"x"}`,
		"no name":       `{"guild_id":"101"}`,
		"unknown field": `{"guild_id":"101","name":"x","admin":true}`,
	} {
		if st, _ := e.do(t, m, http.MethodPost, "/v1/guilds", body); st != 400 {
			t.Errorf("%s: %d", name, st)
		}
	}
	if st, _ := e.do(t, m, http.MethodGet, "/v1/guilds/abc", ""); st != 400 {
		t.Errorf("bad path id: %d", st)
	}
	if st, _ := e.do(t, m, http.MethodGet, "/v1/guilds/999", ""); st != 404 {
		t.Errorf("missing: %d", st)
	}
	if st, _ := e.do(t, m, http.MethodDelete, "/v1/guilds/100", ""); st != 200 {
		t.Fatalf("delete: %d", st)
	}
	if st, _ := e.do(t, m, http.MethodDelete, "/v1/guilds/100", ""); st != 404 {
		t.Fatalf("delete twice: %d", st)
	}
	if st, _ := e.do(t, m, http.MethodPut, "/v1/guilds/100", `{}`); st != 405 {
		t.Fatalf("PUT: %d", st)
	}
}

func TestRegisterGuildChannelIsAtomicAndRejectsAnExistingGuild(t *testing.T) {
	e := newRegEnv(t)
	createGateway := func(name string) string {
		t.Helper()
		st, env := e.do(t, e.master, http.MethodPost, "/v1/gateways", `{"name":"`+name+`"}`)
		if st != http.StatusCreated {
			t.Fatalf("create gateway: %d %s", st, env.Data)
		}
		var gateway struct {
			GatewayID string `json:"gateway_id"`
		}
		if err := json.Unmarshal(env.Data, &gateway); err != nil || gateway.GatewayID == "" {
			t.Fatalf("invalid gateway response: %s (%v)", env.Data, err)
		}
		return gateway.GatewayID
	}
	gateway1, gateway2 := createGateway("bot-1"), createGateway("bot-2")
	body := `{"guild_name":"Alpha","channel_name":"general","gateway_ids":["` +
		gateway1 + `","` + gateway2 + `"]}`

	st, env := e.do(t, e.master, http.MethodPut, "/v1/guilds/100/channels/200", body)
	if st != http.StatusCreated || !strings.Contains(string(env.Data), `"channel_id":"200"`) {
		t.Fatalf("register: %d %s", st, env.Data)
	}
	for query, want := range map[string]int{
		`SELECT count(*) FROM guilds WHERE guild_id = '100'`:                          1,
		`SELECT count(*) FROM channels WHERE channel_id = '200' AND guild_id = '100'`: 1,
		`SELECT count(*) FROM gateway_associations WHERE guild_id = '100'`:            2,
	} {
		var got int
		if err := e.db.Reader.QueryRow(query).Scan(&got); err != nil || got != want {
			t.Fatalf("query %q = %d, %v; want %d", query, got, err, want)
		}
	}
	if st, env = e.do(t, e.master, http.MethodPut, "/v1/guilds/100/channels/201", body); st != http.StatusConflict ||
		code(env) != "RESOURCE_CONFLICT" || !strings.Contains(env.Error.Message, "guild is already registered") {
		t.Fatalf("duplicate guild: %d %s", st, env.Error)
	}

	key := e.scopedKey(t, `{"permission":"guild.manage","guild_scope":null},{"permission":"channel.manage","guild_scope":null}`)
	if st, env = e.do(t, key, http.MethodPut, "/v1/guilds/101/channels/201",
		`{"guild_name":"Other","channel_name":"general","gateway_ids":["`+gateway1+`"]}`); st != http.StatusForbidden ||
		code(env) != "FORBIDDEN" {
		t.Fatalf("missing gateway.manage: %d %s", st, code(env))
	}
}

func TestChannelLifecycleOverREST(t *testing.T) {
	e := newRegEnv(t)
	m := e.master
	e.do(t, m, http.MethodPost, "/v1/guilds", `{"guild_id":"100","name":"A"}`)

	if st, env := e.do(t, m, http.MethodPost, "/v1/channels", `{"channel_id":"1001","guild_id":"999","name":"x"}`); st != 400 {
		t.Fatalf("channel in unknown guild: %d %s", st, code(env))
	}
	if st, _ := e.do(t, m, http.MethodPost, "/v1/channels", `{"channel_id":"1001","guild_id":"100","name":"general"}`); st != 201 {
		t.Fatalf("create: %d", st)
	}
	if st, env := e.do(t, m, http.MethodPost, "/v1/channels", `{"channel_id":"1001","guild_id":"100","name":"again"}`); st != 409 || code(env) != "RESOURCE_CONFLICT" {
		t.Fatalf("duplicate channel: %d", st)
	}
	if st, env := e.do(t, m, http.MethodPatch, "/v1/channels/1001", `{"status":"SUSPENDED"}`); st != 200 || !strings.Contains(string(env.Data), "SUSPENDED") {
		t.Fatalf("suspend: %d %s", st, env.Data)
	}
	if st, env := e.do(t, m, http.MethodGet, "/v1/channels?guild_id=100&status=SUSPENDED", ""); st != 200 || !strings.Contains(string(env.Data), `"1001"`) {
		t.Fatalf("list: %d %s", st, env.Data)
	}
	if st, _ := e.do(t, m, http.MethodGet, "/v1/channels?guild_id=bad", ""); st != 400 {
		t.Fatalf("bad guild filter: %d", st)
	}

	// A channel the system flagged for repair cannot be activated by hand.
	e.db.Writer.Exec(`UPDATE channels SET status = 'NEEDS_REPAIR'`)
	if st, _ := e.do(t, m, http.MethodPatch, "/v1/channels/1001", `{"status":"ACTIVE"}`); st != 400 {
		t.Fatalf("activate NEEDS_REPAIR: %d", st)
	}
	if st, _ := e.do(t, m, http.MethodDelete, "/v1/channels/1001", ""); st != 200 {
		t.Fatalf("delete: %d", st)
	}
	if st, _ := e.do(t, m, http.MethodGet, "/v1/channels/1001", ""); st != 404 {
		t.Fatalf("get deleted: %d", st)
	}
}

func TestGuildScopedKeysNeverTouchOtherGuilds(t *testing.T) {
	e := newRegEnv(t)
	m := e.master
	e.do(t, m, http.MethodPost, "/v1/guilds", `{"guild_id":"111","name":"Mine"}`)
	e.do(t, m, http.MethodPost, "/v1/guilds", `{"guild_id":"222","name":"Theirs"}`)
	e.do(t, m, http.MethodPost, "/v1/channels", `{"channel_id":"1111","guild_id":"111","name":"mine"}`)
	e.do(t, m, http.MethodPost, "/v1/channels", `{"channel_id":"2222","guild_id":"222","name":"theirs"}`)

	key := e.scopedKey(t,
		`{"permission":"guild.read","guild_scope":"111"},{"permission":"guild.manage","guild_scope":"111"},`+
			`{"permission":"guild.delete","guild_scope":"111"},{"permission":"channel.read","guild_scope":"111"},`+
			`{"permission":"channel.manage","guild_scope":"111"},{"permission":"channel.delete","guild_scope":"111"}`)

	// Its own guild works.
	if st, _ := e.do(t, key, http.MethodGet, "/v1/guilds/111", ""); st != 200 {
		t.Fatalf("own guild: %d", st)
	}
	if st, _ := e.do(t, key, http.MethodPatch, "/v1/guilds/111", `{"name":"Renamed"}`); st != 200 {
		t.Fatalf("own guild patch: %d", st)
	}
	if st, _ := e.do(t, key, http.MethodGet, "/v1/channels/1111", ""); st != 200 {
		t.Fatalf("own channel: %d", st)
	}
	if st, _ := e.do(t, key, http.MethodPost, "/v1/channels", `{"channel_id":"1112","guild_id":"111","name":"new"}`); st != 201 {
		t.Fatalf("create channel in own guild: %d", st)
	}

	// Other guilds look like they do not exist, for every method.
	for _, c := range []struct{ method, path, body string }{
		{http.MethodGet, "/v1/guilds/222", ""},
		{http.MethodPatch, "/v1/guilds/222", `{"name":"pwned"}`},
		{http.MethodDelete, "/v1/guilds/222", ""},
		{http.MethodGet, "/v1/channels/2222", ""},
		{http.MethodPatch, "/v1/channels/2222", `{"name":"pwned"}`},
		{http.MethodDelete, "/v1/channels/2222", ""},
		{http.MethodGet, "/v1/guilds/222/gateways", ""},
	} {
		st, env := e.do(t, key, c.method, c.path, c.body)
		if st != 404 || code(env) != "RESOURCE_NOT_FOUND" {
			t.Errorf("%s %s: %d %s", c.method, c.path, st, code(env))
		}
	}
	// Creating things in another guild, or registering one it does not hold, is forbidden.
	for _, c := range []struct{ path, body string }{
		{"/v1/guilds", `{"guild_id":"333","name":"x"}`},
		{"/v1/channels", `{"channel_id":"2223","guild_id":"222","name":"x"}`},
	} {
		if st, _ := e.do(t, key, http.MethodPost, c.path, c.body); st != 403 {
			t.Errorf("POST %s: %d", c.path, st)
		}
	}
	// A guild-limited key may register exactly the guild it is scoped to.
	scopedNew := e.scopedKey(t, `{"permission":"guild.manage","guild_scope":"444"}`)
	if st, _ := e.do(t, scopedNew, http.MethodPost, "/v1/guilds", `{"guild_id":"444","name":"Self registered"}`); st != 201 {
		t.Fatalf("self registration: %d", st)
	}

	// Lists only show what the key may see, and a guild filter cannot widen that.
	_, env := e.do(t, key, http.MethodGet, "/v1/guilds", "")
	if strings.Contains(string(env.Data), `"222"`) || !strings.Contains(string(env.Data), `"111"`) {
		t.Fatalf("guild list: %s", env.Data)
	}
	st, env := e.do(t, key, http.MethodGet, "/v1/channels?guild_id=222", "")
	if st != 200 || strings.Contains(string(env.Data), `"2222"`) {
		t.Fatalf("channel list escaped scope: %d %s", st, env.Data)
	}
	_, env = e.do(t, key, http.MethodGet, "/v1/channels", "")
	if strings.Contains(string(env.Data), `"2222"`) || !strings.Contains(string(env.Data), `"1111"`) {
		t.Fatalf("channel list: %s", env.Data)
	}

	// Attaching gateways is an operator action: a guild-limited key cannot do it.
	if st, env := e.do(t, key, http.MethodPost, "/v1/guilds/111/gateways", `{"gateway_id":"gw_x"}`); st != 403 {
		t.Fatalf("scoped key attached a gateway: %d %s", st, code(env))
	}
	// A key without any guild permission is stopped at the route.
	nope := e.scopedKey(t, `{"permission":"metrics.read"}`)
	if st, _ := e.do(t, nope, http.MethodGet, "/v1/guilds", ""); st != 403 {
		t.Fatalf("unrelated key: %d", st)
	}
	// Deleting its own guild works; the other guild is untouched.
	if st, _ := e.do(t, key, http.MethodDelete, "/v1/guilds/111", ""); st != 200 {
		t.Fatalf("delete own: %d", st)
	}
	if st, _ := e.do(t, m, http.MethodGet, "/v1/guilds/222", ""); st != 200 {
		t.Fatalf("other guild damaged: %d", st)
	}
}

func TestAssociationsOverREST(t *testing.T) {
	e := newRegEnv(t)
	m := e.master
	e.do(t, m, http.MethodPost, "/v1/guilds", `{"guild_id":"100","name":"A"}`)
	e.do(t, m, http.MethodPost, "/v1/channels", `{"channel_id":"1001","guild_id":"100","name":"c"}`)
	var gws []string
	for _, name := range []string{"one", "two"} {
		_, env := e.do(t, m, http.MethodPost, "/v1/gateways", `{"name":"`+name+`"}`)
		var g struct {
			GatewayID string `json:"gateway_id"`
		}
		_ = json.Unmarshal(env.Data, &g)
		gws = append(gws, g.GatewayID)
	}

	// Two bots, one guild record.
	for _, gw := range gws {
		if st, _ := e.do(t, m, http.MethodPost, "/v1/guilds/100/gateways", `{"gateway_id":"`+gw+`"}`); st != 201 {
			t.Fatalf("associate %s: %d", gw, st)
		}
	}
	if st, _ := e.do(t, m, http.MethodPost, "/v1/guilds/100/gateways", `{"gateway_id":"`+gws[0]+`"}`); st != 200 {
		t.Fatalf("repeat association should be idempotent: %d", st)
	}
	if st, _ := e.do(t, m, http.MethodPost, "/v1/guilds/100/gateways", `{"gateway_id":"`+gws[0]+`","channel_id":"1001"}`); st != 201 {
		t.Fatalf("channel-level association: %d", st)
	}
	st, env := e.do(t, m, http.MethodGet, "/v1/guilds/100/gateways", "")
	var list struct {
		Items []json.RawMessage `json:"items"`
	}
	if err := json.Unmarshal(env.Data, &list); err != nil || st != 200 || len(list.Items) != 3 {
		t.Fatalf("list: %d %s", st, env.Data)
	}
	var guilds struct {
		Items []json.RawMessage `json:"items"`
	}
	_, env = e.do(t, m, http.MethodGet, "/v1/guilds", "")
	_ = json.Unmarshal(env.Data, &guilds)
	if len(guilds.Items) != 1 {
		t.Fatalf("guild records = %d, want 1", len(guilds.Items))
	}

	for name, body := range map[string]string{
		"unknown gateway":   `{"gateway_id":"gw_nope"}`,
		"missing gateway":   `{}`,
		"channel elsewhere": `{"gateway_id":"` + gws[1] + `","channel_id":"9999"}`,
	} {
		if st, _ := e.do(t, m, http.MethodPost, "/v1/guilds/100/gateways", body); st != 400 {
			t.Errorf("%s: %d", name, st)
		}
	}
	if st, _ := e.do(t, m, http.MethodPost, "/v1/guilds/999/gateways", `{"gateway_id":"`+gws[0]+`"}`); st != 404 {
		t.Errorf("unknown guild: %d", st)
	}

	if st, _ := e.do(t, m, http.MethodDelete, "/v1/guilds/100/gateways/"+gws[0]+"?channel_id=1001", ""); st != 200 {
		t.Fatalf("remove channel-level: %d", st)
	}
	if st, _ := e.do(t, m, http.MethodDelete, "/v1/guilds/100/gateways/"+gws[0], ""); st != 200 {
		t.Fatalf("remove guild-level: %d", st)
	}
	if st, _ := e.do(t, m, http.MethodDelete, "/v1/guilds/100/gateways/"+gws[0], ""); st != 404 {
		t.Fatalf("remove twice: %d", st)
	}
	if st, _ := e.do(t, m, http.MethodDelete, "/v1/guilds/100/gateways/"+gws[1]+"?channel_id=bad", ""); st != 400 {
		t.Fatalf("bad channel id: %d", st)
	}
}

func TestRegisteringWithGatewaysRequiresOperatorPermission(t *testing.T) {
	e := newRegEnv(t)
	guildOnly := e.scopedKey(t, `{"permission":"guild.manage"}`) // global guild.manage, no gateway.manage
	if st, _ := e.do(t, guildOnly, http.MethodPost, "/v1/guilds", `{"guild_id":"100","name":"A","gateway_ids":["gw_x"]}`); st != 403 {
		t.Fatalf("got %d", st)
	}
	if st, _ := e.do(t, guildOnly, http.MethodPost, "/v1/guilds", `{"guild_id":"100","name":"A"}`); st != 201 {
		t.Fatalf("plain registration: %d", st)
	}
	_ = httptest.NewRecorder
}
