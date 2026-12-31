package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/message"
	"github.com/tyowk/siglobal/internal/routing"
)

func snowAt(t time.Time, seq uint64) string {
	return strconv.FormatUint(uint64(t.UnixMilli()-1420070400000)<<22|seq, 10)
}

// msgEnv adds a message processor the way the app does.
func withMessages(t *testing.T, e *env) *message.Processor {
	t.Helper()
	p := message.NewProcessor(e.db, MessageOwnership(e.hub.Ownership()), 7*24*time.Hour, e.hubLog())
	p.SetClock(e.clock.Now)
	e.hub.EnableMessageOps(p)
	return p
}

type blockingMessageOwnership struct {
	checker   message.OwnershipChecker
	validated chan struct{}
	proceed   chan struct{}
	once      sync.Once
}

func (b *blockingMessageOwnership) Validate(ctx context.Context, gatewayID, channelID string, generation int64) error {
	err := b.checker.Validate(ctx, gatewayID, channelID, generation)
	b.once.Do(func() {
		close(b.validated)
		<-b.proceed
	})
	return err
}

func (b *blockingMessageOwnership) ValidateTx(ctx context.Context, tx *sql.Tx, gatewayID, channelID string, generation int64) error {
	return b.checker.ValidateTx(ctx, tx, gatewayID, channelID, generation)
}

func (e *env) hubLog() zerolog.Logger { return e.log }

func (e *env) createPayload(gen int64, seq uint64, content string) map[string]any {
	now := e.clock.Now()
	return map[string]any{
		"ownership_generation": gen,
		"message": map[string]any{
			"message_id": snowAt(now, seq), "guild_id": "100", "channel_id": "1001",
			"author":    map[string]any{"id": "42", "username": "alice", "global_name": "Alice", "avatar_url": "https://cdn.discordapp.com/avatars/42/a.png"},
			"content":   content,
			"timestamp": now.Unix(),
		},
	}
}

func TestMessageOwnershipIsRecheckedAtCommit(t *testing.T) {
	e := newEnv(t)
	a, b := e.newGateway("a"), e.newGateway("b")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	e.associate(b.id, "100", nil)
	e.connect(a, nil)

	ownership := &blockingMessageOwnership{
		checker: MessageOwnership(e.hub.Ownership()), validated: make(chan struct{}), proceed: make(chan struct{}),
	}
	proc := message.NewProcessor(e.db, ownership, 7*24*time.Hour, e.hubLog())
	proc.SetClock(e.clock.Now)
	var event message.CreateEvent
	payload, err := json.Marshal(e.createPayload(1, 21, "fenced"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(payload, &event); err != nil {
		t.Fatal(err)
	}

	type result struct {
		message *message.Result
		err     error
	}
	done := make(chan result, 1)
	go func() {
		accepted, err := proc.Create(context.Background(), a.id, event)
		done <- result{accepted, err}
	}()
	<-ownership.validated
	e.exec(`UPDATE channel_ownership SET gateway_id = ?, ownership_generation = 2 WHERE channel_id = '1001'`, b.id)
	close(ownership.proceed)

	got := <-done
	var rejection *message.Rejection
	if !errors.As(got.err, &rejection) || rejection.Code != "GATEWAY_NOT_OWNER" {
		t.Fatalf("stale owner result = %+v, want GATEWAY_NOT_OWNER", got)
	}
	var messages int
	if err := e.db.Reader.QueryRow(`SELECT count(*) FROM messages`).Scan(&messages); err != nil || messages != 0 {
		t.Fatalf("stale owner committed %d messages: %v", messages, err)
	}
}

func TestMessageCreateIsAcknowledgedOnlyAfterStorage(t *testing.T) {
	e := newEnv(t)
	withMessages(t, e)
	a, b := e.newGateway("a"), e.newGateway("b")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	e.associate(b.id, "100", nil)
	ca, _, _ := e.connect(a, nil)
	cb, _, _ := e.connect(b, nil)

	secret := "very private chat text 8c1f"
	ca.send(OpMessageCreate, "event-001", e.createPayload(1, 1, secret))
	ack := ca.expect(OpMessageAck)
	if ack.ID != "event-001" || ack.Sequence != nil {
		t.Fatalf("ack envelope: %+v", ack)
	}
	data := decode[messageAck](t, ack)
	if !data.Accepted || data.Duplicate || data.Status != "ACCEPTED" || len(data.GlobalMessageID) != 36 {
		t.Fatalf("ack: %+v", data)
	}
	var stored string
	if err := e.db.Reader.QueryRow(`SELECT content FROM messages WHERE id = ?`, data.GlobalMessageID).Scan(&stored); err != nil || stored != secret {
		t.Fatalf("message not durable when acknowledged: %q %v", stored, err)
	}

	// A resend (retry after a lost ack) returns the same answer and stores nothing new.
	ca.send(OpMessageCreate, "event-001-retry", e.createPayload(1, 1, secret))
	again := decode[messageAck](t, ca.expect(OpMessageAck))
	if !again.Duplicate || again.GlobalMessageID != data.GlobalMessageID {
		t.Fatalf("retry: %+v", again)
	}

	// The standby gateway reporting the same Discord event is refused.
	cb.send(OpMessageCreate, "dup-from-b", e.createPayload(1, 1, secret))
	if d := decode[errorData](t, cb.expect(OpError)); d.Code != "GATEWAY_NOT_OWNER" {
		t.Fatalf("standby: %+v", d)
	}
	var n int
	if err := e.db.Reader.QueryRow(`SELECT count(*) FROM messages`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("messages = %d", n)
	}
	if strings.Contains(e.logText(), secret) {
		t.Fatal("message content reached the logs")
	}
}

func TestMessageCreateRejections(t *testing.T) {
	e := newEnv(t)
	withMessages(t, e)
	a := e.newGateway("a")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	c, _, _ := e.connect(a, nil)

	code := func(id string) string {
		p := c.expect(OpError)
		if p.ID != id {
			t.Fatalf("error id = %q, want %q", p.ID, id)
		}
		return string(decode[errorData](t, p).Code)
	}

	c.send(OpMessageCreate, "stale", e.createPayload(7, 2, "hi"))
	if got := code("stale"); got != "GATEWAY_NOT_OWNER" {
		t.Fatalf("stale generation: %s", got)
	}

	bad := e.createPayload(1, 3, "")
	bad["message"].(map[string]any)["attachments"] = []map[string]any{{"id": "1", "filename": "a.exe", "content_type": "application/x-msdownload", "url": "https://cdn.discordapp.com/a/b/a.exe"}}
	c.send(OpMessageCreate, "exe", bad)
	if got := code("exe"); got != "INVALID_REQUEST" {
		t.Fatalf("message with nothing forwardable: %s", got)
	}

	hook := e.createPayload(1, 5, "echo")
	hook["message"].(map[string]any)["webhook_id"] = "999"
	c.send(OpMessageCreate, "loop", hook)
	if got := code("loop"); got != "INVALID_REQUEST" {
		t.Fatalf("webhook message: %s", got)
	}

	e.exec(`INSERT INTO user_bans (discord_user_id, reason, moderator_id, created_at) VALUES ('42', 'r', 'm', 1)`)
	c.send(OpMessageCreate, "banned", e.createPayload(1, 6, "hi"))
	if got := code("banned"); got != "USER_BANNED" {
		t.Fatalf("banned: %s", got)
	}

	c.send(OpMessageCreate, "empty", nil)
	if got := code("empty"); got != "INVALID_REQUEST" {
		t.Fatalf("empty payload: %s", got)
	}

	// None of that closed the connection.
	c.send(OpHeartbeat, "hb", nil)
	c.expect(OpHeartbeatAck)
	var n int
	if err := e.db.Reader.QueryRow(`SELECT count(*) FROM messages`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("%d messages stored from rejected events", n)
	}
	_ = websocket.StatusNormalClosure
	_ = context.Background
}

func TestMessageCreateFiltersInsteadOfRejecting(t *testing.T) {
	e := newEnv(t)
	withMessages(t, e)
	a := e.newGateway("a")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	c, _, _ := e.connect(a, nil)

	payload := e.createPayload(1, 3, "still delivered")
	m := payload["message"].(map[string]any)
	m["attachments"] = []map[string]any{
		{"id": "1", "filename": "a.exe", "content_type": "application/x-msdownload", "url": "https://cdn.discordapp.com/a/b/a.exe"},
		{"id": "2", "filename": "a.png", "content_type": "image/png", "url": "https://evil.example/a.png"},
	}
	m["admin"] = true
	m["mentions"] = []string{"x"}
	c.send(OpMessageCreate, "filtered", payload)
	ack := decode[messageAck](t, c.expect(OpMessageAck))
	if !ack.Accepted || ack.Duplicate {
		t.Fatalf("filterable message was not accepted: %+v", ack)
	}
	var content string
	var attachments int
	if err := e.db.Reader.QueryRow(`SELECT content FROM messages WHERE id = ?`, ack.GlobalMessageID).Scan(&content); err != nil || content != "still delivered" {
		t.Fatalf("stored content = %q (%v)", content, err)
	}
	if err := e.db.Reader.QueryRow(`SELECT count(*) FROM message_attachments`).Scan(&attachments); err != nil || attachments != 0 {
		t.Fatalf("stored attachments = %d (%v)", attachments, err)
	}
}

func TestMessageEditAndDeleteEventsAreDurable(t *testing.T) {
	e := newEnv(t)
	withMessages(t, e)
	g := e.newGateway("a")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(g.id, "100", nil)
	c, _, _ := e.connect(g, nil)
	create := e.createPayload(1, 21, "before")
	c.send(OpMessageCreate, "create", create)
	created := decode[messageAck](t, c.expect(OpMessageAck))

	messageID := create["message"].(map[string]any)["message_id"].(string)
	edit := map[string]any{
		"ownership_generation": 1, "guild_id": "100", "channel_id": "1001",
		"message_id": messageID, "content": "after",
	}
	c.send(OpMessageEdit, "edit", edit)
	edited := decode[messageAck](t, c.expect(OpMessageAck))
	if edited.GlobalMessageID != created.GlobalMessageID || edited.Status != "EDIT_QUEUED" {
		t.Fatalf("edit ack: %+v", edited)
	}
	var content string
	if err := e.db.Reader.QueryRow(`SELECT content FROM messages WHERE id = ?`, created.GlobalMessageID).Scan(&content); err != nil || content != "after" {
		t.Fatalf("edited content = %q, err=%v", content, err)
	}

	deletePayload := map[string]any{
		"ownership_generation": 1, "guild_id": "100", "channel_id": "1001", "message_id": messageID,
	}
	c.send(OpMessageDelete, "delete", deletePayload)
	deleted := decode[messageAck](t, c.expect(OpMessageAck))
	if deleted.GlobalMessageID != created.GlobalMessageID || deleted.Status != "DELETE_REQUESTED" {
		t.Fatalf("delete ack: %+v", deleted)
	}
	var status string
	if err := e.db.Reader.QueryRow(`SELECT deletion_status FROM messages WHERE id = ?`, created.GlobalMessageID).Scan(&status); err != nil || status != "DELETED" {
		t.Fatalf("deletion status = %q, err=%v", status, err)
	}
}

func TestNewOwnerAfterFailoverGetsTheOriginalAck(t *testing.T) {
	e := newEnv(t)
	withMessages(t, e)
	a, b := e.newGateway("a"), e.newGateway("b")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	e.associate(b.id, "100", nil)
	ca, _, _ := e.connect(a, nil)
	cb, _, _ := e.connect(b, nil)

	ca.send(OpMessageCreate, "e1", e.createPayload(1, 1, "before failover"))
	first := decode[messageAck](t, ca.expect(OpMessageAck))

	_ = ca.conn.CloseNow()
	e.waitOffline(a.id)
	e.clock.Advance(91 * time.Second)
	cb.send(OpHeartbeat, "hb", nil)
	cb.expect(OpHeartbeatAck)
	e.hub.tick(context.Background())
	cb.skipUntil(OpOwnershipGranted)

	// b resends the event a already got accepted (the original timestamp, now
	// 91 seconds old, is still inside the accepted window).
	payload := e.createPayload(2, 1, "before failover")
	payload["message"].(map[string]any)["timestamp"] = e.clock.Now().Add(-91 * time.Second).Unix()
	payload["message"].(map[string]any)["message_id"] = snowAt(e.clock.Now().Add(-91*time.Second), 1)
	cb.send(OpMessageCreate, "e1-from-b", payload)
	got := decode[messageAck](t, cb.skipUntil(OpMessageAck))
	if !got.Duplicate || got.GlobalMessageID != first.GlobalMessageID {
		t.Fatalf("after failover: %+v (first %+v)", got, first)
	}
}

func TestAcceptedMessageIsQueuedForEligibleDestinations(t *testing.T) {
	e := newEnv(t)
	proc := withMessages(t, e)
	router := routing.New(e.db, e.hubLog())
	router.SetClock(e.clock.Now)
	e.reg.SetOnChange(router.Invalidate)
	proc.OnAccepted = router.OnAccepted

	a := e.newGateway("a")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	e.guild("200")
	e.channel("200", "2001", "ACTIVE")
	e.guild("300")
	e.channel("300", "3001", "ACTIVE")
	e.exec(`UPDATE channels SET accept_attachments = 0 WHERE channel_id = '3001'`)
	router.Invalidate()
	c, _, _ := e.connect(a, nil)

	c.send(OpMessageCreate, "m1", e.createPayload(1, 1, "to everyone"))
	ack := decode[messageAck](t, c.expect(OpMessageAck))
	if ack.Status != "QUEUED" || ack.Duplicate {
		t.Fatalf("ack: %+v", ack)
	}
	rows, err := e.db.Reader.Query(`SELECT destination_channel_id FROM message_deliveries WHERE global_message_id = ? ORDER BY 1`, ack.GlobalMessageID)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var id string
		_ = rows.Scan(&id)
		got = append(got, id)
	}
	rows.Close()
	if strings.Join(got, ",") != "2001,3001" {
		t.Fatalf("destinations: %v (the source channel must be absent)", got)
	}

	// A message with an attachment skips the channel that opted out of them.
	withFile := e.createPayload(1, 2, "look")
	withFile["message"].(map[string]any)["attachments"] = []map[string]any{{"id": "9", "filename": "a.png", "content_type": "image/png", "url": "https://cdn.discordapp.com/a/b/a.png"}}
	c.send(OpMessageCreate, "m2", withFile)
	ack2 := decode[messageAck](t, c.expect(OpMessageAck))
	var n int
	if err := e.db.Reader.QueryRow(`SELECT count(*) FROM message_deliveries WHERE global_message_id = ?`, ack2.GlobalMessageID).Scan(&n); err != nil || n != 1 {
		t.Fatalf("attachment message deliveries = %d (%v), want 1", n, err)
	}
}
