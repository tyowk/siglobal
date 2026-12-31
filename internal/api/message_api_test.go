package api

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
	"github.com/tyowk/siglobal/internal/gateway"
	"github.com/tyowk/siglobal/internal/health"
	"github.com/tyowk/siglobal/internal/message"
	"github.com/tyowk/siglobal/internal/moderation"
	"github.com/tyowk/siglobal/internal/registry"
)

type allowAll struct{}

func (allowAll) Validate(context.Context, string, string, int64) error { return nil }
func (allowAll) ValidateTx(context.Context, *sql.Tx, string, string, int64) error {
	return nil
}

func TestMessageEndpoints(t *testing.T) {
	db, err := database.Open(context.Background(), database.Options{Path: filepath.Join(t.TempDir(), "t.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	mk, master, _ := auth.NewMasterKey()
	var logs bytes.Buffer
	log := zerolog.New(&logs)
	svc := auth.NewService(db, mk, log)
	throttle := auth.NewThrottle(1000, time.Minute)
	reg := registry.NewService(db, log)
	hub := gateway.NewHub(db, svc, throttle, gateway.Config{}, log)
	store := message.NewStore(db)
	h := NewRouter(Deps{Log: log, Health: health.New(log), Auth: svc, Throttle: throttle, Gateway: hub, Registry: reg, Messages: store, Moderation: moderation.New(db)})
	e := &regEnv{authEnv: &authEnv{h: h, svc: svc, master: master, logs: &logs}, db: db}

	for _, g := range []string{"111", "222"} {
		e.do(t, master, http.MethodPost, "/v1/guilds", `{"guild_id":"`+g+`","name":"g"}`)
		e.do(t, master, http.MethodPost, "/v1/channels", `{"channel_id":"`+g+`1","guild_id":"`+g+`","name":"c"}`)
	}
	now := time.Now()
	proc := message.NewProcessor(db, allowAll{}, time.Hour, log)
	snow := func(seq uint64) string {
		return strconv.FormatUint(uint64(now.UnixMilli()-1420070400000)<<22|seq, 10)
	}
	var ids []string
	for i, g := range []string{"111", "111", "222"} {
		ev := message.CreateEvent{OwnershipGeneration: 1, Message: message.IncomingMessage{
			MessageID: snow(uint64(i + 1)), GuildID: g, ChannelID: g + "1", Content: "hello " + g,
			Author:    message.IncomingAuthor{ID: "42", Username: "alice"},
			Timestamp: now.Unix(),
			Embeds:    []json.RawMessage{json.RawMessage(`{"title":"t"}`)},
		}}
		res, err := proc.Create(context.Background(), "gw", ev)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, res.GlobalMessageID)
	}

	// Full access: list, filter, page, get.
	st, env := e.do(t, master, http.MethodGet, "/v1/messages?limit=2", "")
	var page struct {
		Items      []map[string]any `json:"items"`
		NextCursor *string          `json:"next_cursor"`
	}
	if err := json.Unmarshal(env.Data, &page); err != nil || st != 200 || len(page.Items) != 2 || page.NextCursor == nil {
		t.Fatalf("page 1: %d %s", st, env.Data)
	}
	if page.Items[0]["content"] != "hello 111" || page.Items[0]["deletion_status"] != "NONE" || len(page.Items[0]["embeds"].([]any)) != 1 {
		t.Fatalf("item: %v", page.Items[0])
	}
	st, env = e.do(t, master, http.MethodGet, "/v1/messages?limit=2&cursor="+*page.NextCursor, "")
	_ = json.Unmarshal(env.Data, &page)
	if st != 200 || len(page.Items) != 1 {
		t.Fatalf("page 2: %d %s", st, env.Data)
	}
	if st, env := e.do(t, master, http.MethodGet, "/v1/messages?guild_id=222&author_id=42&channel_id=2221", ""); st != 200 || strings.Count(string(env.Data), `"content"`) != 1 {
		t.Fatalf("filters: %d %s", st, env.Data)
	}
	if st, _ := e.do(t, master, http.MethodGet, "/v1/messages?guild_id=x", ""); st != 400 {
		t.Fatalf("bad filter: %d", st)
	}
	if st, env := e.do(t, master, http.MethodGet, "/v1/messages/"+ids[0], ""); st != 200 || !strings.Contains(string(env.Data), `"hello 111"`) {
		t.Fatalf("get: %d %s", st, env.Data)
	}
	if st, _ := e.do(t, master, http.MethodGet, "/v1/messages/not-an-id", ""); st != 400 {
		t.Fatalf("bad id: %d", st)
	}
	if st, _ := e.do(t, master, http.MethodGet, "/v1/messages/00000000-0000-7000-8000-000000000000", ""); st != 404 {
		t.Fatalf("missing: %d", st)
	}

	// A key limited to guild 111 sees only its own guild's messages.
	key := e.scopedKey(t, `{"permission":"message.read","guild_scope":"111"}`)
	st, env = e.do(t, key, http.MethodGet, "/v1/messages", "")
	if st != 200 || strings.Contains(string(env.Data), "hello 222") || strings.Count(string(env.Data), `"content"`) != 2 {
		t.Fatalf("scoped list: %d %s", st, env.Data)
	}
	if st, _ := e.do(t, key, http.MethodGet, "/v1/messages/"+ids[0], ""); st != 200 {
		t.Fatalf("own message: %d", st)
	}
	if st, env := e.do(t, key, http.MethodGet, "/v1/messages/"+ids[2], ""); st != 404 || code(env) != "RESOURCE_NOT_FOUND" {
		t.Fatalf("other guild's message: %d", st)
	}
	if st, env := e.do(t, key, http.MethodGet, "/v1/messages?guild_id=222", ""); st != 200 || strings.Contains(string(env.Data), "hello 222") {
		t.Fatalf("filter escaped scope: %d %s", st, env.Data)
	}
	if st, _ := e.do(t, e.scopedKey(t, `{"permission":"guild.read"}`), http.MethodGet, "/v1/messages", ""); st != 403 {
		t.Fatalf("no message permission: %d", st)
	}
	// Editing and deleting are scoped moderation actions and queue delivery
	// operations rather than mutating Discord synchronously.
	if st, _ := e.do(t, master, http.MethodPatch, "/v1/messages/"+ids[1], `{"content":"moderated","reason":"policy"}`); st != http.StatusAccepted {
		t.Fatalf("PATCH: %d", st)
	}
	if st, _ := e.do(t, master, http.MethodDelete, "/v1/messages/"+ids[0], ""); st != http.StatusAccepted {
		t.Fatalf("DELETE: %d", st)
	}
	editKey := e.scopedKey(t, `{"permission":"message.edit","guild_scope":"111"}`)
	if st, _ := e.do(t, editKey, http.MethodPatch, "/v1/messages/"+ids[1], `{"content":"own guild"}`); st != http.StatusAccepted {
		t.Fatalf("scoped edit: %d", st)
	}
	if st, env := e.do(t, editKey, http.MethodPatch, "/v1/messages/"+ids[2], `{"content":"forbidden"}`); st != http.StatusNotFound || code(env) != "RESOURCE_NOT_FOUND" {
		t.Fatalf("out-of-scope edit: %d %s", st, code(env))
	}

	if st, _ := e.do(t, master, http.MethodGet, "/v1/users/42", ""); st != http.StatusOK {
		t.Fatalf("user profile: %d", st)
	}
	if st, _ := e.do(t, master, http.MethodPost, "/v1/users/42/ban", `{"reason":"spam"}`); st != http.StatusCreated {
		t.Fatalf("global ban: %d", st)
	}
	if st, _ := e.do(t, master, http.MethodGet, "/v1/users/42/bans", ""); st != http.StatusOK {
		t.Fatalf("ban history: %d", st)
	}
	if st, _ := e.do(t, master, http.MethodDelete, "/v1/users/42/ban", ""); st != http.StatusOK {
		t.Fatalf("global unban: %d", st)
	}
	restrictKey := e.scopedKey(t, `{"permission":"moderation.manage","guild_scope":"111"}`)
	if st, _ := e.do(t, restrictKey, http.MethodPost, "/v1/guilds/111/users/42/restriction", `{"reason":"spam"}`); st != http.StatusCreated {
		t.Fatalf("guild restriction: %d", st)
	}
	if st, env := e.do(t, restrictKey, http.MethodPost, "/v1/guilds/222/users/42/restriction", `{"reason":"spam"}`); st != http.StatusNotFound || code(env) != "RESOURCE_NOT_FOUND" {
		t.Fatalf("out-of-scope restriction: %d %s", st, code(env))
	}
	if st, _ := e.do(t, restrictKey, http.MethodPost, "/v1/channels/1111/users/42/restriction", `{"reason":"spam"}`); st != http.StatusCreated {
		t.Fatalf("channel restriction: %d", st)
	}
	if st, _ := e.do(t, restrictKey, http.MethodDelete, "/v1/channels/1111/users/42/restriction", ""); st != http.StatusOK {
		t.Fatalf("channel unrestriction: %d", st)
	}
}
