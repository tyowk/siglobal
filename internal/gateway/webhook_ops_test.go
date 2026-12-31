package gateway

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/webhook"
	"github.com/tyowk/siglobal/internal/webhook/webhooktest"
)

const (
	whTokA = "tokenAAAAAAAAAAAAAAAAAAAAAAAA"
	whTokB = "tokenBBBBBBBBBBBBBBBBBBBBBBBB"
	whTokC = "tokenCCCCCCCCCCCCCCCCCCCCCCCC"
)

type whEnv struct {
	*env
	mgr     *webhook.Manager
	discord *webhooktest.Discord
}

// withWebhooks wires a webhook manager into the hub the way the app does.
func withWebhooks(t *testing.T, e *env) *whEnv {
	t.Helper()
	c, err := webhook.NewCipher(bytes.Repeat([]byte{5, 6, 7, 8}, 8))
	if err != nil {
		t.Fatal(err)
	}
	disc := webhooktest.New(t)
	mgr := webhook.NewManager(e.db, c, webhook.NewDiscordClient(disc.URL(), 2*time.Second), e.hub.Ownership(), e.hub,
		webhook.Config{PoolSize: 3, RequestCooldown: time.Minute}, zerolog.Nop())
	mgr.SetClock(e.clock.Now)
	e.hub.EnableWebhookOps(mgr)
	e.hub.SetOwnershipHook(func(ctx context.Context) {
		if err := mgr.Reconcile(ctx); err != nil {
			t.Errorf("reconcile webhook pools after ownership change: %v", err)
		}
	})
	return &whEnv{env: e, mgr: mgr, discord: disc}
}

func (w *whEnv) hook(id, token, channel string) {
	w.discord.Add(id, token, channel, "100")
}

// register sends webhook_register and returns the reply packet.
func (c *client) register(id string, channel string, gen int64, webhookID, token string) {
	c.send(OpWebhookRegister, id, map[string]any{
		"channel_id": channel, "ownership_generation": gen, "webhook_id": webhookID, "token": token})
}

func TestOwnerIsAskedForWebhooksAndRegistersThem(t *testing.T) {
	e := newEnv(t)
	w := withWebhooks(t, e)
	a, b := e.newGateway("a"), e.newGateway("b")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	e.associate(b.id, "100", nil)

	// Connecting makes A the owner; the empty pool is noticed straight away.
	c := e.dial()
	c.expect(OpHello)
	c.send(OpIdentify, "id-1", identPayload(a, nil))
	c.expect(OpReady)
	var cfg configSyncData
	for {
		p := c.read()
		if p.Op != OpConfigSync {
			continue
		}
		cfg = decode[configSyncData](t, p)
		if cfg.Guilds[0].Channels[0].Status == "NEEDS_REPAIR" {
			break
		}
	}
	req := c.skipUntil(OpWebhookCreate)
	rd := decode[webhook.RepairRequest](t, req)
	if rd.ChannelID != "1001" || rd.GuildID != "100" || rd.Count != 3 || rd.OwnershipGeneration != 1 || req.Sequence == nil {
		t.Fatalf("request: %s", req.Data)
	}
	if cfg.Guilds[0].Channels[0].Status != "NEEDS_REPAIR" || cfg.Guilds[0].Channels[0].ActiveWebhooks != 0 {
		t.Fatalf("channel should be flagged for repair: %+v", cfg.Guilds[0].Channels[0])
	}
	standby := e.dial()
	standby.expect(OpHello)
	standby.send(OpIdentify, "id-2", identPayload(b, nil))
	standby.expect(OpReady)
	standby.skipUntil(OpConfigSync)

	// A creates a webhook on Discord and registers it.
	w.hook("111", whTokA, "1001")
	c.register("reg-1", "1001", rd.OwnershipGeneration, "111", whTokA)
	reply := c.skipUntil(OpConfigSync)
	for reply.ID != "reg-1" {
		reply = c.skipUntil(OpConfigSync)
	}
	ch := decode[configSyncData](t, reply).Guilds[0].Channels[0]
	if ch.ActiveWebhooks != 1 || ch.Status != "ACTIVE" {
		t.Fatalf("after registration: %+v", ch)
	}
	standbyConfig := decode[configSyncData](t, standby.skipUntil(OpConfigSync))
	if got := standbyConfig.Guilds[0].Channels[0].ActiveWebhooks; got != 1 {
		t.Fatalf("standby webhook count = %d, want 1", got)
	}
	if strings.Contains(e.logText(), whTokA) {
		t.Fatal("webhook token reached the logs")
	}
	if sel, err := w.mgr.Select(context.Background(), "1001"); err != nil || sel.Token.Reveal() != whTokA {
		t.Fatalf("select: %v", err)
	}
}

func TestWebhookOpsAreFencedAndValidated(t *testing.T) {
	e := newEnv(t)
	w := withWebhooks(t, e)
	a, b := e.newGateway("a"), e.newGateway("b")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	e.associate(b.id, "100", nil)
	ca, _, _ := e.connectLoose(a)
	cb, _, _ := e.connectLoose(b)
	w.hook("111", whTokA, "1001")
	w.hook("112", whTokB, "7777") // exists, but in another channel

	errCode := func(c *client, id string) string {
		return string(decode[errorData](t, c.skipUntil(OpError)).Code)
	}
	// Standby gateway b may not touch a's channel.
	cb.register("b1", "1001", 1, "111", whTokA)
	if got := errCode(cb, "b1"); got != "GATEWAY_NOT_OWNER" {
		t.Fatalf("non-owner: %s", got)
	}
	// Right gateway, stale or invented generation.
	for _, gen := range []int64{0, 2, 99} {
		ca.register("a-gen", "1001", gen, "111", whTokA)
		if got := errCode(ca, "a-gen"); got != "GATEWAY_NOT_OWNER" {
			t.Fatalf("generation %d: %s", gen, got)
		}
	}
	// A webhook that belongs to some other channel is refused.
	ca.register("a-other", "1001", 1, "112", whTokB)
	if got := errCode(ca, "a-other"); got != "INVALID_REQUEST" {
		t.Fatalf("foreign webhook: %s", got)
	}
	// Strict payloads.
	for name, data := range map[string]map[string]any{
		"missing token": {"channel_id": "1001", "ownership_generation": 1, "webhook_id": "111"},
		"unknown field": {"channel_id": "1001", "ownership_generation": 1, "webhook_id": "111", "token": whTokA, "admin": true},
		"missing ids":   {"ownership_generation": 1, "token": whTokA},
	} {
		ca.send(OpWebhookRegister, "bad", data)
		if got := errCode(ca, name); got != "INVALID_REQUEST" {
			t.Errorf("%s: %s", name, got)
		}
	}
	// Discord unreachable: retryable error, nothing stored.
	w.discord.SetDown(true)
	ca.register("a-down", "1001", 1, "111", whTokA)
	if got := errCode(ca, "a-down"); got != "WEBHOOK_UNAVAILABLE" {
		t.Fatalf("discord down: %s", got)
	}
	w.discord.SetDown(false)
	if n := e.leaseCountWebhooks(); n != 0 {
		t.Fatalf("%d webhooks stored by rejected requests", n)
	}

	// The owner succeeds, then update and remove work and remove is strict.
	ca.register("ok", "1001", 1, "111", whTokA)
	ca.skipUntilID("ok")
	w.hook("111", whTokC, "1001")
	ca.send(OpWebhookUpdate, "upd", map[string]any{"channel_id": "1001", "ownership_generation": 1, "webhook_id": "111", "token": whTokC})
	ca.skipUntilID("upd")
	if sel, err := w.mgr.Select(context.Background(), "1001"); err != nil || sel.Token.Reveal() != whTokC {
		t.Fatalf("token not updated: %v", err)
	}
	ca.send(OpWebhookRemove, "rm-bad", map[string]any{"channel_id": "1001", "ownership_generation": 1, "webhook_id": "111", "token": whTokC})
	if got := errCode(ca, "rm-bad"); got != "INVALID_REQUEST" {
		t.Fatalf("remove with a token: %s", got)
	}
	ca.send(OpWebhookRemove, "rm", map[string]any{"channel_id": "1001", "ownership_generation": 1, "webhook_id": "111"})
	reply := ca.skipUntilID("rm")
	if ch := decode[configSyncData](t, reply).Guilds[0].Channels[0]; ch.ActiveWebhooks != 0 || ch.Status != "NEEDS_REPAIR" {
		t.Fatalf("after removal: %+v", ch)
	}
	if strings.Contains(e.logText(), whTokA) || strings.Contains(e.logText(), whTokC) {
		t.Fatal("token in logs")
	}
}

func TestNewOwnerAfterFailoverIsAskedToFillThePool(t *testing.T) {
	e := newEnv(t)
	w := withWebhooks(t, e)
	a, b := e.newGateway("a"), e.newGateway("b")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	e.associate(b.id, "100", nil)
	ca, _, _ := e.connectLoose(a)
	cb, _, _ := e.connectLoose(b)

	w.hook("111", whTokA, "1001")
	ca.register("r1", "1001", 1, "111", whTokA)
	ca.skipUntilID("r1")
	cb.skipUntil(OpConfigSync)

	// a disappears; once its lease runs out b takes over and is told to top up.
	_ = ca.conn.CloseNow()
	e.waitOffline(a.id)
	e.clock.Advance(91 * time.Second)
	cb.send(OpHeartbeat, "hb", nil)
	cb.expect(OpHeartbeatAck)
	e.hub.tick(context.Background())

	rd := decode[webhook.RepairRequest](t, cb.skipUntil(OpWebhookCreate))
	if rd.ChannelID != "1001" || rd.Count != 2 || rd.OwnershipGeneration != 2 {
		t.Fatalf("request to the new owner: %+v", rd)
	}
}

func TestChannelsAreSuspendedWithoutWebhooksOnlyWhenActive(t *testing.T) {
	e := newEnv(t)
	withWebhooks(t, e)
	a := e.newGateway("a")
	e.guild("100")
	e.channel("100", "1001", "SUSPENDED")
	e.associate(a.id, "100", nil)
	_, _, cfg := e.connect(a, nil) // a suspended channel produces no repair traffic
	if ownedMap(cfg)["1001"] {
		t.Fatal("suspended channel owned")
	}
}

// connectLoose connects and drains the initial packets without assuming how
// many there are.
func (e *env) connectLoose(gw gwCreds) (*client, pkt, configSyncData) {
	e.t.Helper()
	c := e.dial()
	c.expect(OpHello)
	c.send(OpIdentify, "id-1", identPayload(gw, nil))
	ready := c.expect(OpReady)
	cfg := decode[configSyncData](e.t, c.skipUntil(OpConfigSync))
	return c, ready, cfg
}

// skipUntilID reads packets until one carries the given id.
func (c *client) skipUntilID(id string) pkt {
	c.t.Helper()
	for range 30 {
		if p := c.read(); p.ID == id {
			return p
		}
	}
	c.t.Fatalf("no packet with id %q arrived", id)
	return pkt{}
}

func (e *env) leaseCountWebhooks() int {
	var n int
	if err := e.db.Reader.QueryRow(`SELECT count(*) FROM webhooks`).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}
