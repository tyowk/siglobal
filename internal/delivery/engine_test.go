package delivery

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
	"github.com/tyowk/siglobal/internal/webhook"
)

const testWebhookToken = "tokenAAAAAAAAAAAAAAAAAAAAAAAA"

type testOwners struct{}

func (testOwners) OwnerOf(context.Context, string) (string, int64, bool, error) {
	return "", 0, false, nil
}
func (testOwners) Validate(context.Context, string, string, int64) error { return nil }
func (testOwners) ValidateTx(context.Context, *sql.Tx, string, string, int64) error {
	return nil
}

type testNotifier struct{}

func (testNotifier) SendToGateway(string, string, any) bool   { return false }
func (testNotifier) SyncGateway(context.Context, string) bool { return false }

type testMetrics map[string]int

func (m testMetrics) Inc(name string) { m[name]++ }

type execution struct {
	response Response
	err      error
}

type testExecutor struct {
	mu         sync.Mutex
	results    []execution
	calls      int
	payloads   []Payload
	operations []string
	messageIDs []string
}

type staleWorkerExecutor struct {
	calls         atomic.Int64
	firstStarted  chan struct{}
	releaseFirst  chan struct{}
	secondStarted chan struct{}
	releaseSecond chan struct{}
}

func (x *staleWorkerExecutor) Execute(context.Context, *webhook.Selected, Payload) (Response, error) {
	switch x.calls.Add(1) {
	case 1:
		close(x.firstStarted)
		<-x.releaseFirst
		return Response{StatusCode: http.StatusOK, MessageID: "8001"}, nil
	default:
		close(x.secondStarted)
		<-x.releaseSecond
		return Response{StatusCode: http.StatusOK, MessageID: "8002"}, nil
	}
}

func (*staleWorkerExecutor) Modify(context.Context, *webhook.Selected, string, string, Payload) (Response, error) {
	return Response{StatusCode: http.StatusNoContent}, nil
}

func (x *testExecutor) Execute(_ context.Context, _ *webhook.Selected, p Payload) (Response, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.calls++
	x.payloads = append(x.payloads, p)
	if len(x.results) == 0 {
		return Response{StatusCode: http.StatusOK, MessageID: "9001"}, nil
	}
	next := x.results[0]
	x.results = x.results[1:]
	return next.response, next.err
}

func (x *testExecutor) Modify(_ context.Context, _ *webhook.Selected, operation, messageID string, p Payload) (Response, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.calls++
	x.payloads = append(x.payloads, p)
	x.operations = append(x.operations, operation)
	x.messageIDs = append(x.messageIDs, messageID)
	if len(x.results) == 0 {
		return Response{StatusCode: http.StatusNoContent}, nil
	}
	next := x.results[0]
	x.results = x.results[1:]
	return next.response, next.err
}

func (x *testExecutor) lastPayload() Payload {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.payloads[len(x.payloads)-1]
}

type deliveryFixture struct {
	db       *database.DB
	manager  *webhook.Manager
	executor *testExecutor
	engine   *Engine
}

func newDeliveryFixture(t *testing.T, queueCount int) *deliveryFixture {
	t.Helper()
	ctx := context.Background()
	db, err := database.Open(ctx, database.Options{Path: filepath.Join(t.TempDir(), "siglobal.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "3000", "type": 1, "channel_id": "2000", "guild_id": "200",
			})
		case http.MethodPost:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"9001"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	if _, err := db.Writer.ExecContext(ctx, `
		INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES ('100', 'source', 1, 1);
		INSERT INTO channels (channel_id, guild_id, name, registered_at, updated_at) VALUES ('1000', '100', 'global-chat', 1, 1);
		INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES ('200', 'destination', 1, 1);
		INSERT INTO channels (channel_id, guild_id, name, registered_at, updated_at) VALUES ('2000', '200', 'dest', 1, 1);
		INSERT INTO users (discord_user_id, username, first_seen_at, last_seen_at) VALUES ('42', 'alice', 1, 1);
		INSERT INTO messages (id, source_message_id, source_guild_id, source_channel_id, author_id, content, created_at, updated_at, expires_at)
		VALUES ('global-1', '5000', '100', '1000', '42', 'hello @everyone', 1, 1, 9999999999);`); err != nil {
		t.Fatal(err)
	}

	key := []byte("0123456789abcdef0123456789ABCDEF")
	cipher, err := webhook.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	manager := webhook.NewManager(db, cipher, webhook.NewDiscordClient(server.URL, time.Second),
		testOwners{}, testNotifier{}, webhook.Config{PoolSize: 1}, zerolog.Nop())
	if _, err := manager.Register(ctx, "admin", webhook.RegisterInput{
		ChannelID: "2000", WebhookID: "3000", Token: webhook.SecretString(testWebhookToken),
	}, "test"); err != nil {
		t.Fatalf("register test webhook: %v", err)
	}

	for i := 1; i <= queueCount; i++ {
		messageID := "global-1"
		if i > 1 {
			messageID = "global-" + string(rune('0'+i))
			if _, err := db.Writer.ExecContext(ctx, `
				INSERT INTO messages (id, source_message_id, source_guild_id, source_channel_id, author_id, content, created_at, updated_at, expires_at)
				VALUES (?, ?, '100', '1000', '42', 'message two', 1, 1, 9999999999)`, messageID, string(rune('5'+i))); err != nil {
				t.Fatal(err)
			}
		}
		result, err := db.Writer.ExecContext(ctx, `
			INSERT INTO message_deliveries (global_message_id, destination_guild_id, destination_channel_id, status, created_at, updated_at)
			VALUES (?, '200', '2000', 'PENDING', 1, 1)`, messageID)
		if err != nil {
			t.Fatal(err)
		}
		deliveryID, err := result.LastInsertId()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Writer.ExecContext(ctx, `
			INSERT INTO delivery_queue (delivery_id, operation, status, next_attempt_at, created_at, updated_at)
			VALUES (?, 'CREATE', 'PENDING', 1, 1, 1)`, deliveryID); err != nil {
			t.Fatal(err)
		}
	}
	executor := &testExecutor{}
	engine := newEngine(db, manager, executor, Config{Workers: 1, MaxAttempts: 3}, zerolog.Nop())
	return &deliveryFixture{db: db, manager: manager, executor: executor, engine: engine}
}

func (f *deliveryFixture) state(t *testing.T, query string, args ...any) string {
	t.Helper()
	var got string
	if err := f.db.Reader.QueryRow(query, args...).Scan(&got); err != nil {
		t.Fatal(err)
	}
	return got
}

func (f *deliveryFixture) errorFor(t *testing.T, id int64) string {
	t.Helper()
	var err sql.NullString
	if e := f.db.Reader.QueryRow(`SELECT last_error FROM message_deliveries WHERE id = ?`, id).Scan(&err); e != nil {
		t.Fatal(e)
	}
	return err.String
}

func componentText(payload Payload) string {
	var texts []string
	var visit func(any)
	visit = func(value any) {
		switch node := value.(type) {
		case map[string]any:
			if text, ok := node["content"].(string); ok {
				texts = append(texts, text)
			}
			for _, child := range node {
				visit(child)
			}
		case []any:
			for _, child := range node {
				visit(child)
			}
		}
	}
	visit(payload.Components)
	return strings.Join(texts, "\n")
}

func mustFormatMessage(t *testing.T, m *outgoing) Payload {
	t.Helper()
	payload, err := formatMessage(m)
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func hasComponentMediaType(components []any, componentType int, mediaURL string) bool {
	var hasURL func(any) bool
	hasURL = func(value any) bool {
		switch node := value.(type) {
		case map[string]any:
			for key, child := range node {
				if key == "url" && child == mediaURL {
					return true
				}
				if hasURL(child) {
					return true
				}
			}
		case map[string]string:
			for key, child := range node {
				if key == "url" && child == mediaURL {
					return true
				}
			}
		case []any:
			if slices.ContainsFunc(node, hasURL) {
				return true
			}
		}
		return false
	}

	var visit func(any) bool
	visit = func(value any) bool {
		switch node := value.(type) {
		case map[string]any:
			if kind, ok := node["type"].(int); ok && kind == componentType && hasURL(node) {
				return true
			}
			for _, child := range node {
				if visit(child) {
					return true
				}
			}
		case []any:
			if slices.ContainsFunc(node, visit) {
				return true
			}
		}
		return false
	}
	return visit(components)
}

func TestProcessOneUsesGlobalChatCardAndSuppressesMentions(t *testing.T) {
	f := newDeliveryFixture(t, 1)
	worked, err := f.engine.ProcessOne(context.Background())
	if err != nil || !worked {
		t.Fatalf("ProcessOne = %v, %v", worked, err)
	}
	if got := f.state(t, `SELECT status FROM delivery_queue WHERE id = 1`); got != StatusDelivered {
		t.Fatalf("queue status = %q, last error=%q", got, f.errorFor(t, 1))
	}
	var webhookID, webhookMessageID string
	if err := f.db.Reader.QueryRow(`SELECT webhook_id, webhook_message_id FROM message_deliveries WHERE id = 1`).Scan(&webhookID, &webhookMessageID); err != nil {
		t.Fatal(err)
	}
	if webhookID != "3000" || webhookMessageID != "9001" {
		t.Fatalf("mapping = %s/%s", webhookID, webhookMessageID)
	}
	f.executor.mu.Lock()
	if f.executor.calls != 1 || len(f.executor.payloads) != 1 || len(f.executor.operations) != 0 {
		f.executor.mu.Unlock()
		t.Fatalf("create request sequence = calls %d, operations %v", f.executor.calls, f.executor.operations)
	}
	f.executor.mu.Unlock()
	if got := f.state(t, `SELECT count(*) FROM delivery_queue WHERE operation = 'EDIT'`); got != "0" {
		t.Fatalf("a delivered CREATE queued %s follow-up EDIT jobs, want none", got)
	}
	payload := f.executor.lastPayload()
	if len(payload.AllowedMentions["parse"]) != 0 {
		t.Fatalf("mentions were not suppressed: %#v", payload.AllowedMentions)
	}
	if payload.Username != "alice" || payload.Flags != 1<<15 || payload.Content != "" || len(payload.Embeds) != 0 {
		t.Fatalf("payload is not a Components V2 card: %#v", payload)
	}
	if len(payload.Components) != 2 {
		t.Fatalf("component count = %d, want message card and source link", len(payload.Components))
	}
	textDisplay, ok := payload.Components[0].(map[string]any)
	if !ok {
		t.Fatalf("message content has unexpected shape: %#v", payload.Components[0])
	}
	if textDisplay["type"] != 10 || textDisplay["content"] != "hello @everyone" {
		t.Fatalf("message text display = %#v", payload.Components[0])
	}
	row, ok := payload.Components[1].(map[string]any)
	if !ok {
		t.Fatalf("link row has unexpected shape: %#v", payload.Components[1])
	}
	buttons, ok := row["components"].([]any)
	if !ok || len(buttons) != 1 {
		t.Fatalf("link buttons = %#v", row["components"])
	}
	button, ok := buttons[0].(map[string]any)
	if !ok || button["style"] != 5 || button["url"] != "https://discord.com/channels/100/1000/5000" || button["label"] != "source" {
		t.Fatalf("source link button = %#v", buttons[0])
	}
}

func TestProcessOneDefersWebhookWhenLocalRateLimitIsReached(t *testing.T) {
	f := newDeliveryFixture(t, 2)
	f.engine = newEngine(f.db, f.manager, f.executor, Config{
		Workers: 1, MaxAttempts: 3, RateLimitBurst: 1, RateLimitWindow: time.Hour,
	}, zerolog.Nop())

	for i := range 2 {
		worked, err := f.engine.ProcessOne(context.Background())
		if err != nil || !worked {
			t.Fatalf("ProcessOne #%d = %v, %v", i+1, worked, err)
		}
	}
	if f.executor.calls != 1 {
		t.Fatalf("executor calls = %d, want only the create request before throttling", f.executor.calls)
	}
	var status string
	var attempts int
	if err := f.db.Reader.QueryRow(`
		SELECT q.status, q.attempts
		FROM delivery_queue q
		WHERE q.operation = 'CREATE' AND q.status != 'DELIVERED'`).Scan(&status, &attempts); err != nil {
		t.Fatal(err)
	}
	if status != StatusRetry || attempts != 0 {
		t.Fatalf("throttled create job status/attempts = %s/%d, want RETRY/0", status, attempts)
	}
}

func TestReplyUsesStoredSourcePreview(t *testing.T) {
	f := newDeliveryFixture(t, 1)
	ctx := context.Background()
	if _, err := f.db.Writer.ExecContext(ctx, `
		INSERT INTO messages (id, source_message_id, source_guild_id, source_channel_id, author_id, content, created_at, updated_at, expires_at)
		VALUES ('global-original', '4999', '100', '1000', '42', 'original content', 1, 1, 9999999999);
		INSERT INTO message_deliveries (global_message_id, destination_guild_id, destination_channel_id, status, webhook_id, webhook_message_id, created_at, updated_at)
		VALUES ('global-original', '200', '2000', 'DELIVERED', '3000', '7001', 1, 1);
		UPDATE messages SET reference_message_id = '4999' WHERE id = 'global-1';`); err != nil {
		t.Fatal(err)
	}
	if worked, err := f.engine.ProcessOne(ctx); err != nil || !worked {
		t.Fatalf("ProcessOne = %v, %v", worked, err)
	}
	payload := f.executor.lastPayload()
	if payload.Flags != 1<<15 || len(payload.Components) == 0 || payload.Content != "" {
		t.Fatalf("reply did not remain Components V2: %+v", payload)
	}
	if !strings.Contains(componentText(payload), "**Replying to [alice](https://discord.com/channels/200/2000/7001):**") ||
		!strings.Contains(componentText(payload), "original content") ||
		!strings.Contains(componentText(payload), "hello @everyone") {
		t.Fatalf("Components V2 reply preview missing: %s", componentText(payload))
	}
}

func TestReplyToWebhookMessageResolvesDestinationMapping(t *testing.T) {
	f := newDeliveryFixture(t, 0)
	ctx := context.Background()
	if _, err := f.db.Writer.ExecContext(ctx, `
		INSERT INTO messages (id, source_message_id, source_guild_id, source_channel_id, author_id, content, created_at, updated_at, expires_at)
		VALUES ('global-original', '4999', '100', '1000', '42', 'original webhook content', 1, 1, 9999999999);
		INSERT INTO message_deliveries (global_message_id, destination_guild_id, destination_channel_id, status, webhook_id, webhook_message_id, created_at, updated_at)
		VALUES ('global-original', '200', '2000', 'DELIVERED', '3000', '7001', 1, 1),
		       ('global-original', '300', '3000', 'DELIVERED', '3001', '8001', 1, 1);`); err != nil {
		t.Fatal(err)
	}
	out := &outgoing{sourceGuild: "200", sourceChannelID: "2000"}
	if err := f.engine.loadReply(ctx, out, "7001", "300", "3000"); err != nil {
		t.Fatalf("loadReply = %v", err)
	}
	if !strings.Contains(out.replyFallback, "https://discord.com/channels/300/3000/8001") ||
		!strings.Contains(out.replyFallback, "original webhook content") {
		t.Fatalf("reply fallback did not resolve webhook source and destination link: %q", out.replyFallback)
	}
}

func TestWebhookReplyIsRenderedAsComponentsV2(t *testing.T) {
	f := newDeliveryFixture(t, 1)
	ctx := context.Background()
	if _, err := f.db.Writer.ExecContext(ctx, `
		INSERT INTO messages (id, source_message_id, source_guild_id, source_channel_id, author_id, content, created_at, updated_at, expires_at)
		VALUES ('global-original', '4999', '100', '1000', '42', 'quoted webhook message', 1, 1, 9999999999);
		INSERT INTO message_deliveries (global_message_id, destination_guild_id, destination_channel_id, status, webhook_id, webhook_message_id, created_at, updated_at)
		VALUES ('global-original', '100', '1000', 'DELIVERED', '3000', '7001', 1, 1),
		       ('global-original', '200', '2000', 'DELIVERED', '3000', '8001', 1, 1);
		UPDATE messages SET reference_message_id = '7001' WHERE id = 'global-1';`); err != nil {
		t.Fatal(err)
	}
	if worked, err := f.engine.ProcessOne(ctx); err != nil || !worked {
		t.Fatalf("ProcessOne = %v, %v", worked, err)
	}
	payload := f.executor.lastPayload()
	if payload.Flags != 1<<15 || len(payload.Components) == 0 || payload.Content != "" {
		t.Fatalf("webhook reply did not use Components V2: %+v", payload)
	}
	got := componentText(payload)
	if !strings.Contains(got, "**Replying to [alice](https://discord.com/channels/200/2000/8001):**") ||
		!strings.Contains(got, "quoted webhook message") ||
		!strings.Contains(got, "hello @everyone") {
		t.Fatalf("webhook reply preview did not resolve through source/destination mappings: %q", got)
	}
}

func TestReplyPreviewIsCappedAtOneHundredCharacters(t *testing.T) {
	f := newDeliveryFixture(t, 1)
	ctx := context.Background()
	longContent := strings.Repeat("界", 160)
	if _, err := f.db.Writer.ExecContext(ctx, `
		INSERT INTO messages (id, source_message_id, source_guild_id, source_channel_id, author_id, content, created_at, updated_at, expires_at)
		VALUES ('global-original', '4999', '100', '1000', '42', ?, 1, 1, 9999999999);
		INSERT INTO message_deliveries (global_message_id, destination_guild_id, destination_channel_id, status, webhook_id, webhook_message_id, created_at, updated_at)
		VALUES ('global-original', '200', '2000', 'DELIVERED', '3000', '7001', 1, 1);
		UPDATE messages SET reference_message_id = '4999' WHERE id = 'global-1';`, longContent); err != nil {
		t.Fatal(err)
	}
	if worked, err := f.engine.ProcessOne(ctx); err != nil || !worked {
		t.Fatalf("ProcessOne = %v, %v", worked, err)
	}
	payload := f.executor.lastPayload()
	if payload.Flags != 1<<15 || payload.Content != "" || len(payload.Components) == 0 {
		t.Fatalf("reply is not Components V2: %+v", payload)
	}
	parts := strings.SplitN(componentText(payload), "\n>>> ", 2)
	if len(parts) != 2 {
		t.Fatalf("reply preview missing: %q", componentText(payload))
	}
	preview, _, _ := strings.Cut(parts[1], "\n")
	if len([]rune(preview)) != 103 ||
		strings.TrimSuffix(preview, "...") != strings.Repeat("界", 100) {
		t.Fatalf("reply preview length/content = %d / %q", len([]rune(preview)), preview)
	}
}

func TestReplyAndStickerUseTextFallbacks(t *testing.T) {
	f := newDeliveryFixture(t, 1)
	ctx := context.Background()
	if _, err := f.db.Writer.ExecContext(ctx, `
		INSERT INTO messages (id, source_message_id, source_guild_id, source_channel_id, author_id, content, created_at, updated_at, expires_at)
		VALUES ('global-original', '4999', '100', '1000', '42', 'original content', 1, 1, 9999999999);
		INSERT INTO message_deliveries (global_message_id, destination_guild_id, destination_channel_id, status, webhook_id, webhook_message_id, created_at, updated_at)
		VALUES ('global-original', '200', '2000', 'DELIVERED', '3000', '7001', 1, 1);
		UPDATE messages SET reference_message_id = '4999' WHERE id = 'global-1';
		INSERT INTO message_stickers (message_id, sticker_id, name, format_type, metadata_json)
		VALUES ('global-1', '9', 'party', 1, '{"url":"https://cdn.discordapp.com/stickers/9.png"}');`); err != nil {
		t.Fatal(err)
	}
	if worked, err := f.engine.ProcessOne(ctx); err != nil || !worked {
		t.Fatalf("ProcessOne = %v, %v", worked, err)
	}
	payload := f.executor.lastPayload()
	if payload.Flags != 1<<15 || len(payload.Components) == 0 || payload.Content != "" {
		t.Fatalf("reply/sticker message is not Components V2: %+v", payload)
	}
	got := componentText(payload)
	if !strings.Contains(got, "**Replying to [alice]") ||
		!strings.Contains(got, "original content") ||
		!strings.Contains(got, "hello @everyone") ||
		!strings.Contains(got, "Sticker: party") {
		t.Fatalf("Components V2 reply/sticker layout = %q", got)
	}
}

func TestUnavailableReplyOmitsPreviewAndKeepsComponentsV2Message(t *testing.T) {
	f := newDeliveryFixture(t, 1)
	if _, err := f.db.Writer.ExecContext(context.Background(),
		`UPDATE messages SET reference_message_id = '4998' WHERE id = 'global-1'`); err != nil {
		t.Fatal(err)
	}
	if worked, err := f.engine.ProcessOne(context.Background()); err != nil || !worked {
		t.Fatalf("ProcessOne = %v, %v", worked, err)
	}
	payload := f.executor.lastPayload()
	if len(payload.Components) == 0 || payload.Flags != 1<<15 || payload.Content != "" {
		t.Fatalf("unavailable reply message is not Components V2: %+v", payload)
	}
	text := componentText(payload)
	if strings.Contains(text, "unavailable message") ||
		strings.Contains(text, "**Reply**") ||
		!strings.Contains(text, "hello @everyone") {
		t.Fatalf("unavailable reply added unexpected preview text: %q", text)
	}
}

func TestCustomEmojiGetsTextAndImageFallbackInDelivery(t *testing.T) {
	payload := mustFormatMessage(t, &outgoing{
		authorName: "alice", content: "<a:dance:456>",
	})
	if got := componentText(payload); !strings.Contains(got, ":dance:") {
		t.Fatalf("emoji text fallback = %q", got)
	}
	encoded, err := json.Marshal(payload.Components)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), "https://cdn.discordapp.com/emojis/456.gif") {
		t.Fatalf("animated emoji was not shown in the media card: %s", encoded)
	}
	if !hasComponentMediaType(payload.Components, 11, "https://cdn.discordapp.com/emojis/456.gif") ||
		hasComponentMediaType(payload.Components, 12, "https://cdn.discordapp.com/emojis/456.gif") {
		t.Fatalf("emoji should use a compact thumbnail accessory: %s", encoded)
	}
}

func TestCustomEmojiFallbackForInlineEmojis(t *testing.T) {
	payload := mustFormatMessage(t, &outgoing{
		authorName: "alice", content: "Hi <:wave:123> and <a:dance:456>",
	})
	if got := componentText(payload); got != "Hi :wave: and :dance:" {
		t.Fatalf("emoji text fallback = %q", got)
	}
	encoded, err := json.Marshal(payload.Components)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "cdn.discordapp.com/emojis") {
		t.Fatalf("inline emoji should not create a cluttered image gallery: %s", encoded)
	}
}

func TestFormatMessagePresentsAttachmentsStickersAndRichEmbeds(t *testing.T) {
	card := mustFormatMessage(t, &outgoing{
		authorName: "alice",
		content:    "See these files",
		attachments: []storedAttachment{
			{Filename: "photo.png", ContentType: "image/png", URL: "https://cdn.discordapp.com/attachments/1/photo.png"},
			{Filename: "notes.pdf", ContentType: "application/pdf", URL: "https://cdn.discordapp.com/attachments/1/notes.pdf"},
		},
		stickers: []storedSticker{{Name: "party", URL: "https://cdn.discordapp.com/stickers/9.png"}},
	})
	encodedCard, err := json.Marshal(card.Components)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"https://cdn.discordapp.com/attachments/1/photo.png",
		"https://cdn.discordapp.com/stickers/9.png",
		"[notes.pdf](https://cdn.discordapp.com/attachments/1/notes.pdf)",
	} {
		if !strings.Contains(string(encodedCard), want) {
			t.Errorf("card components missing %q: %s", want, encodedCard)
		}
	}
	if !hasComponentMediaType(card.Components, 12, "https://cdn.discordapp.com/attachments/1/photo.png") ||
		!hasComponentMediaType(card.Components, 11, "https://cdn.discordapp.com/stickers/9.png") ||
		hasComponentMediaType(card.Components, 12, "https://cdn.discordapp.com/stickers/9.png") {
		t.Fatalf("attachment/sticker presentation is not using the intended gallery/thumbnail layout: %s", encodedCard)
	}

	embedded := mustFormatMessage(t, &outgoing{
		authorName: "alice",
		content:    "Link preview",
		embeds:     []json.RawMessage{json.RawMessage(`{"title":"Preview"}`)},
	})
	if embedded.Flags != 1<<15 || len(embedded.Components) == 0 || len(embedded.Embeds) != 0 ||
		!strings.Contains(componentText(embedded), "Preview") {
		t.Fatalf("rich embed was not represented in Components V2: %+v", embedded)
	}
}

func TestEditAndDeleteUseTheOriginalWebhookMapping(t *testing.T) {
	for _, operation := range []string{"EDIT", "DELETE"} {
		t.Run(operation, func(t *testing.T) {
			f := newDeliveryFixture(t, 1)
			ctx := context.Background()
			if worked, err := f.engine.ProcessOne(ctx); err != nil || !worked {
				t.Fatalf("create: worked=%v err=%v", worked, err)
			}
			if operation == "DELETE" {
				if _, err := f.db.Writer.ExecContext(ctx, `UPDATE messages SET deletion_status = 'REQUESTED' WHERE id = 'global-1'`); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := f.db.Writer.ExecContext(ctx, `
				INSERT INTO delivery_queue (delivery_id, operation, status, next_attempt_at, created_at, updated_at)
				VALUES (1, ?, 'PENDING', 1, 1, 1)`, operation); err != nil {
				t.Fatal(err)
			}
			if worked, err := f.engine.ProcessOne(ctx); err != nil || !worked {
				t.Fatalf("%s: worked=%v err=%v", operation, worked, err)
			}
			f.executor.mu.Lock()
			lastOperation := len(f.executor.operations) - 1
			gotOperation, gotMessageID := f.executor.operations[lastOperation], f.executor.messageIDs[lastOperation]
			f.executor.mu.Unlock()
			if gotOperation != operation || gotMessageID != "9001" {
				t.Fatalf("operation/message mapping = %s/%s", gotOperation, gotMessageID)
			}
			if got := f.state(t, `SELECT status FROM delivery_queue WHERE operation = ?`, operation); got != StatusDelivered {
				t.Fatalf("%s job status = %q", operation, got)
			}
			if operation == "DELETE" {
				if got := f.state(t, `SELECT status FROM message_deliveries WHERE id = 1`); got != StatusCancelled {
					t.Fatalf("deleted mapping status = %q", got)
				}
				if got := f.state(t, `SELECT deletion_status FROM messages WHERE id = 'global-1'`); got != "DELETED" {
					t.Fatalf("message deletion status = %q", got)
				}
			}
		})
	}
}

func TestDeleteTreatsDiscordNotFoundAsAlreadyDeleted(t *testing.T) {
	f := newDeliveryFixture(t, 1)
	ctx := context.Background()
	if worked, err := f.engine.ProcessOne(ctx); err != nil || !worked {
		t.Fatalf("create: worked=%v err=%v", worked, err)
	}
	if _, err := f.db.Writer.ExecContext(ctx, `UPDATE messages SET deletion_status = 'REQUESTED' WHERE id = 'global-1'`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Writer.ExecContext(ctx, `
		INSERT INTO delivery_queue (delivery_id, operation, status, next_attempt_at, created_at, updated_at)
		VALUES (1, 'DELETE', 'PENDING', 1, 1, 1)`); err != nil {
		t.Fatal(err)
	}
	f.executor.mu.Lock()
	f.executor.results = append(f.executor.results, execution{response: Response{StatusCode: http.StatusNotFound}})
	f.executor.mu.Unlock()
	if worked, err := f.engine.ProcessOne(ctx); err != nil || !worked {
		t.Fatalf("delete: worked=%v err=%v", worked, err)
	}
	if got := f.state(t, `SELECT status FROM webhooks WHERE webhook_id = '3000'`); got != webhook.StatusActive {
		t.Fatalf("message 404 incorrectly changed webhook status to %q", got)
	}
}

func TestMappedDeleteRunsWhileDestinationIsSuspended(t *testing.T) {
	f := newDeliveryFixture(t, 1)
	ctx := context.Background()
	if worked, err := f.engine.ProcessOne(ctx); err != nil || !worked {
		t.Fatalf("create: worked=%v err=%v", worked, err)
	}
	if _, err := f.db.Writer.ExecContext(ctx, `UPDATE channels SET status = 'SUSPENDED' WHERE channel_id = '2000'`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Writer.ExecContext(ctx, `UPDATE messages SET deletion_status = 'REQUESTED' WHERE id = 'global-1'`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Writer.ExecContext(ctx, `
		INSERT INTO delivery_queue (delivery_id, operation, status, next_attempt_at, created_at, updated_at)
		VALUES (1, 'DELETE', 'PENDING', 1, 1, 1)`); err != nil {
		t.Fatal(err)
	}
	if worked, err := f.engine.ProcessOne(ctx); err != nil || !worked {
		t.Fatalf("delete: worked=%v err=%v", worked, err)
	}
	if got := f.state(t, `SELECT status FROM delivery_queue WHERE operation = 'DELETE'`); got != StatusDelivered {
		t.Fatalf("delete status = %q", got)
	}
}

func TestNetworkErrorIsUnknownAndBlocksLaterChannelMessages(t *testing.T) {
	f := newDeliveryFixture(t, 2)
	f.executor.results = []execution{{err: errors.New("connection dropped")}}
	metrics := testMetrics{}
	f.engine.SetMetrics(metrics)

	if worked, err := f.engine.ProcessOne(context.Background()); err != nil || !worked {
		t.Fatalf("first ProcessOne = %v, %v", worked, err)
	}
	if got := f.state(t, `SELECT status FROM delivery_queue WHERE id = 1`); got != StatusUnknown {
		t.Fatalf("first queue status = %q", got)
	}
	if worked, err := f.engine.ProcessOne(context.Background()); err != nil || worked {
		t.Fatalf("second job should remain ordered behind unknown result: %v, %v", worked, err)
	}
	if got := f.state(t, `SELECT status FROM delivery_queue WHERE id = 2`); got != StatusPending {
		t.Fatalf("second queue status = %q", got)
	}
	unknown, next, err := f.engine.ListUnknown(context.Background(), auth.ListOptions{Limit: 10})
	if err != nil || len(unknown) != 1 || unknown[0].QueueID != 1 || next != 0 {
		t.Fatalf("unknown jobs = %+v, next=%d, err=%v", unknown, next, err)
	}
	if err := f.engine.ReconcileUnknown(context.Background(), "admin", 1, "DELIVERED", "9900", "req-1"); err != nil {
		t.Fatalf("reconcile confirmed delivery: %v", err)
	}
	if got := f.state(t, `SELECT status FROM delivery_queue WHERE id = 1`); got != StatusDelivered {
		t.Fatalf("reconciled queue status = %q", got)
	}
	if got := f.state(t, `SELECT webhook_message_id FROM message_deliveries WHERE id = 1`); got != "9900" {
		t.Fatalf("reconciled message mapping = %q", got)
	}
	if metrics["messages_delivered_total"] != 1 {
		t.Fatalf("confirmed CREATE delivery metric = %d", metrics["messages_delivered_total"])
	}
	if got := f.state(t, `SELECT status FROM delivery_queue WHERE id = 2`); got != StatusPending {
		t.Fatalf("later job status = %q", got)
	}
	if err := f.engine.ReconcileUnknown(context.Background(), "admin", 1, "RETRY", "", "req-2"); !errors.Is(err, auth.ErrNotFound) {
		t.Fatalf("reconciled job should no longer be unknown: %v", err)
	}
	if got := f.state(t, `SELECT count(*) FROM audit_logs WHERE action = 'delivery.reconcile'`); got != "1" {
		t.Fatalf("reconciliation audit count = %q", got)
	}
}

func TestUnknownCreateRetryRequiresExplicitOperatorDecision(t *testing.T) {
	f := newDeliveryFixture(t, 1)
	f.executor.results = []execution{{err: errors.New("connection dropped")}}
	metrics := testMetrics{}
	f.engine.SetMetrics(metrics)
	if worked, err := f.engine.ProcessOne(context.Background()); err != nil || !worked {
		t.Fatalf("ProcessOne = %v, %v", worked, err)
	}
	if err := f.engine.ReconcileUnknown(context.Background(), "admin", 1, "RETRY", "9900", "req-1"); err == nil {
		t.Fatal("retry accepted a Discord message ID")
	}
	if err := f.engine.ReconcileUnknown(context.Background(), "admin", 1, "RETRY", "", "req-1"); err != nil {
		t.Fatalf("explicit retry: %v", err)
	}
	if got := f.state(t, `SELECT status FROM delivery_queue WHERE id = 1`); got != StatusRetry {
		t.Fatalf("queue status after retry = %q", got)
	}
	if got := f.state(t, `SELECT status FROM message_deliveries WHERE id = 1`); got != StatusRetry {
		t.Fatalf("mapping status after retry = %q", got)
	}
	if metrics["delivery_retries_total"] != 1 {
		t.Fatalf("operator retry metric = %d", metrics["delivery_retries_total"])
	}
}

func TestRateLimitSchedulesRetryWithoutExceedingDiscordDelay(t *testing.T) {
	f := newDeliveryFixture(t, 1)
	f.executor.results = []execution{{response: Response{StatusCode: http.StatusTooManyRequests, RetryAfter: 30 * time.Second}}}
	f.engine.now = func() time.Time { return time.Unix(1_800_000_000, 0) }

	if worked, err := f.engine.ProcessOne(context.Background()); err != nil || !worked {
		t.Fatalf("ProcessOne = %v, %v", worked, err)
	}
	if got := f.state(t, `SELECT status FROM delivery_queue WHERE id = 1`); got != StatusRetry {
		t.Fatalf("queue status = %q", got)
	}
	var next int64
	if err := f.db.Reader.QueryRow(`SELECT next_attempt_at FROM delivery_queue WHERE id = 1`).Scan(&next); err != nil {
		t.Fatal(err)
	}
	if next != 1_800_000_030 {
		t.Fatalf("retry timestamp = %d, want 1800000030", next)
	}
}

func TestExpiredProcessingLeaseCanBeClaimedAgain(t *testing.T) {
	f := newDeliveryFixture(t, 1)
	if _, err := f.db.Writer.Exec(`
		UPDATE delivery_queue SET status = 'PROCESSING', lease_expires_at = 1 WHERE id = 1;
		UPDATE message_deliveries SET status = 'PROCESSING' WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	f.engine.now = func() time.Time { return time.Unix(1_800_000_000, 0) }

	worked, err := f.engine.ProcessOne(context.Background())
	if err != nil || !worked {
		t.Fatalf("ProcessOne = %v, %v", worked, err)
	}
	if got := f.state(t, `SELECT status FROM delivery_queue WHERE id = 1`); got != StatusDelivered {
		t.Fatalf("queue status = %q", got)
	}
}

func TestExpiredDeliveryWorkerCannotOverwriteReclaimedJob(t *testing.T) {
	f := newDeliveryFixture(t, 1)
	executor := &staleWorkerExecutor{
		firstStarted:  make(chan struct{}),
		releaseFirst:  make(chan struct{}),
		secondStarted: make(chan struct{}),
		releaseSecond: make(chan struct{}),
	}
	f.engine.executor = executor
	f.engine.cfg.JobLease = 10 * time.Second
	var clock atomic.Int64
	clock.Store(1_800_000_000)
	f.engine.now = func() time.Time { return time.Unix(clock.Load(), 0) }

	var releaseFirstOnce, releaseSecondOnce sync.Once
	releaseFirst := func() { releaseFirstOnce.Do(func() { close(executor.releaseFirst) }) }
	releaseSecond := func() { releaseSecondOnce.Do(func() { close(executor.releaseSecond) }) }
	defer releaseFirst()
	defer releaseSecond()

	firstDone := make(chan error, 1)
	go func() {
		_, err := f.engine.ProcessOne(context.Background())
		firstDone <- err
	}()
	<-executor.firstStarted

	clock.Add(11)
	secondDone := make(chan error, 1)
	go func() {
		_, err := f.engine.ProcessOne(context.Background())
		secondDone <- err
	}()
	<-executor.secondStarted

	releaseFirst()
	if err := <-firstDone; err == nil {
		t.Fatal("expired worker persisted after another worker reclaimed the job")
	}
	releaseSecond()
	if err := <-secondDone; err != nil {
		t.Fatalf("current lease holder could not persist its result: %v", err)
	}
	if got := f.state(t, `SELECT status FROM delivery_queue WHERE id = 1`); got != StatusDelivered {
		t.Fatalf("queue status = %q, want delivered by the current lease holder", got)
	}
	if got := f.state(t, `SELECT webhook_message_id FROM message_deliveries WHERE id = 1`); got != "8002" {
		t.Fatalf("stale worker replaced the current Discord message mapping with %q", got)
	}
	if got := executor.calls.Load(); got != 2 {
		t.Fatalf("executor calls = %d, want first attempt plus reclaimed attempt", got)
	}
}
