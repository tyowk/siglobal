package api

import (
	"net/http"
	"strings"
	"testing"
)

func TestChannelSettingsOverREST(t *testing.T) {
	e := newRegEnv(t)
	m := e.master
	e.do(t, m, http.MethodPost, "/v1/guilds", `{"guild_id":"111","name":"g"}`)
	st, env := e.do(t, m, http.MethodPost, "/v1/channels", `{"channel_id":"1111","guild_id":"111","name":"c"}`)
	if st != 201 || !strings.Contains(string(env.Data), `"receive_enabled":true`) || !strings.Contains(string(env.Data), `"accept_attachments":true`) {
		t.Fatalf("defaults: %d %s", st, env.Data)
	}
	st, env = e.do(t, m, http.MethodPatch, "/v1/channels/1111", `{"receive_enabled":false,"accept_stickers":false}`)
	if st != 200 || !strings.Contains(string(env.Data), `"receive_enabled":false`) || !strings.Contains(string(env.Data), `"accept_stickers":false`) ||
		!strings.Contains(string(env.Data), `"accept_embeds":true`) || !strings.Contains(string(env.Data), `"status":"ACTIVE"`) {
		t.Fatalf("patch: %d %s", st, env.Data)
	}
	st, env = e.do(t, m, http.MethodGet, "/v1/channels/1111", "")
	if st != 200 || !strings.Contains(string(env.Data), `"receive_enabled":false`) {
		t.Fatalf("get: %d %s", st, env.Data)
	}
	if st, _ := e.do(t, m, http.MethodPatch, "/v1/channels/1111", `{"receive_enabled":"no"}`); st != 400 {
		t.Fatalf("wrong type: %d", st)
	}

	// A guild admin (guild-limited key) controls their own channel's opt-outs.
	key := e.scopedKey(t, `{"permission":"channel.manage","guild_scope":"111"},{"permission":"channel.read","guild_scope":"111"}`)
	if st, _ := e.do(t, key, http.MethodPatch, "/v1/channels/1111", `{"accept_attachments":false}`); st != 200 {
		t.Fatalf("own channel: %d", st)
	}
	e.do(t, m, http.MethodPost, "/v1/guilds", `{"guild_id":"222","name":"g"}`)
	e.do(t, m, http.MethodPost, "/v1/channels", `{"channel_id":"2221","guild_id":"222","name":"c"}`)
	if st, _ := e.do(t, key, http.MethodPatch, "/v1/channels/2221", `{"accept_attachments":false}`); st != 404 {
		t.Fatalf("other guild's channel: %d", st)
	}
}

func TestNetworkExclusionEndpoints(t *testing.T) {
	e := newRegEnv(t)
	m := e.master

	st, env := e.do(t, m, http.MethodPost, "/v1/routing/exclusions", `{"source_guild_id":"100","destination_guild_id":"200","reason":"spam"}`)
	if st != 201 || !strings.Contains(string(env.Data), `"reason":"spam"`) || !strings.Contains(string(env.Data), `"created_by":"master"`) {
		t.Fatalf("create: %d %s", st, env.Data)
	}
	if st, env := e.do(t, m, http.MethodPost, "/v1/routing/exclusions", `{"source_guild_id":"100","destination_guild_id":"200"}`); st != 409 || code(env) != "RESOURCE_CONFLICT" {
		t.Fatalf("duplicate: %d", st)
	}
	for name, body := range map[string]string{
		"self":          `{"source_guild_id":"100","destination_guild_id":"100"}`,
		"bad id":        `{"source_guild_id":"x","destination_guild_id":"100"}`,
		"unknown field": `{"source_guild_id":"1","destination_guild_id":"2","all":true}`,
	} {
		if st, _ := e.do(t, m, http.MethodPost, "/v1/routing/exclusions", body); st != 400 {
			t.Errorf("%s: %d", name, st)
		}
	}
	e.do(t, m, http.MethodPost, "/v1/routing/exclusions", `{"source_guild_id":"200","destination_guild_id":"300"}`)
	if st, env := e.do(t, m, http.MethodGet, "/v1/routing/exclusions?source_guild_id=100", ""); st != 200 || strings.Count(string(env.Data), `"source_guild_id"`) != 1 {
		t.Fatalf("filtered list: %d %s", st, env.Data)
	}
	if st, _ := e.do(t, m, http.MethodGet, "/v1/routing/exclusions?source_guild_id=zz", ""); st != 400 {
		t.Fatalf("bad filter: %d", st)
	}

	// Network policy is for operators: guild keys cannot read or change it.
	guildKey := e.scopedKey(t, `{"permission":"guild.manage","guild_scope":"100"},{"permission":"channel.manage","guild_scope":"100"}`)
	for _, c := range []struct{ method, path, body string }{
		{http.MethodGet, "/v1/routing/exclusions", ""},
		{http.MethodPost, "/v1/routing/exclusions", `{"source_guild_id":"1","destination_guild_id":"2"}`},
		{http.MethodDelete, "/v1/routing/exclusions/1", ""},
	} {
		if st, _ := e.do(t, guildKey, c.method, c.path, c.body); st != 403 {
			t.Errorf("%s %s by a guild key: %d", c.method, c.path, st)
		}
	}
	reader := e.scopedKey(t, `{"permission":"system.read"}`)
	if st, _ := e.do(t, reader, http.MethodGet, "/v1/routing/exclusions", ""); st != 200 {
		t.Fatalf("system.read list: %d", st)
	}
	if st, _ := e.do(t, reader, http.MethodDelete, "/v1/routing/exclusions/1", ""); st != 403 {
		t.Fatalf("system.read may not delete: %d", st)
	}

	if st, _ := e.do(t, m, http.MethodDelete, "/v1/routing/exclusions/1", ""); st != 200 {
		t.Fatalf("delete: %d", st)
	}
	if st, _ := e.do(t, m, http.MethodDelete, "/v1/routing/exclusions/1", ""); st != 404 {
		t.Fatalf("delete twice: %d", st)
	}
	if st, _ := e.do(t, m, http.MethodDelete, "/v1/routing/exclusions/abc", ""); st != 400 {
		t.Fatalf("bad id: %d", st)
	}
}
