package gateway

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/tyowk/siglobal/internal/registry"
)

// skipUntil reads packets until one with the op arrives.
func (c *client) skipUntil(op string) pkt {
	c.t.Helper()
	for range 20 {
		if p := c.read(); p.Op == op {
			return p
		}
	}
	c.t.Fatalf("no %s packet arrived", op)
	return pkt{}
}

func ownedMap(cfg configSyncData) map[string]bool {
	out := map[string]bool{}
	for _, g := range cfg.Guilds {
		for _, c := range g.Channels {
			out[c.ChannelID] = c.Owned
		}
	}
	return out
}

func TestNewChannelIsGrantedAndSyncedToConnectedGateways(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	a := e.newGateway("a")
	e.guild("100")
	e.associate(a.id, "100", nil)
	ca, _, _ := e.connect(a, nil)

	_, eff, err := e.reg.CreateChannel(ctx, "admin", registry.CreateChannelInput{ChannelID: "1001", GuildID: "100", Name: "general"}, "r")
	if err != nil {
		t.Fatal(err)
	}
	e.hub.ApplyRegistryEffects(ctx, eff)

	granted := decode[ownershipEvent](t, ca.skipUntil(OpOwnershipGranted))
	if granted.ChannelID != "1001" || granted.Generation != 1 {
		t.Fatalf("grant: %+v", granted)
	}
	cfg := decode[configSyncData](t, ca.skipUntil(OpConfigSync))
	if !ownedMap(cfg)["1001"] {
		t.Fatalf("config_sync does not show the new channel as owned: %+v", cfg)
	}
}

func TestSuspendingAChannelRevokesAndReinstatingRegrants(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	a := e.newGateway("a")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	ca, _, cfg := e.connect(a, nil)
	if !ownedMap(cfg)["1001"] {
		t.Fatal("setup: should own the channel")
	}

	suspended, active := registry.StatusSuspended, registry.StatusActive
	_, eff, err := e.reg.UpdateChannel(ctx, "admin", "1001", registry.UpdateChannelInput{Status: &suspended}, "r")
	if err != nil {
		t.Fatal(err)
	}
	e.hub.ApplyRegistryEffects(ctx, eff)
	rev := decode[ownershipEvent](t, ca.skipUntil(OpOwnershipRevoked))
	if rev.ChannelID != "1001" || rev.Reason != "channel_suspended" || rev.Generation != 1 {
		t.Fatalf("revoked: %+v", rev)
	}
	cfg = decode[configSyncData](t, ca.skipUntil(OpConfigSync))
	if ownedMap(cfg)["1001"] {
		t.Fatal("config_sync still shows the suspended channel as owned")
	}
	// The monitor must not hand a suspended channel back out.
	e.hub.tick(ctx)
	if n := e.leaseCount(); n != 0 {
		t.Fatalf("suspended channel was re-granted (%d live leases)", n)
	}

	_, eff, err = e.reg.UpdateChannel(ctx, "admin", "1001", registry.UpdateChannelInput{Status: &active}, "r")
	if err != nil {
		t.Fatal(err)
	}
	e.hub.ApplyRegistryEffects(ctx, eff)
	granted := decode[ownershipEvent](t, ca.skipUntil(OpOwnershipGranted))
	if granted.Generation != 2 {
		t.Fatalf("reinstated channel must get a new generation: %+v", granted)
	}
}

func (e *env) leaseCount() int {
	var n int
	if err := e.db.Reader.QueryRow(`SELECT count(*) FROM channel_ownership WHERE lease_expires_at > ?`, e.clock.Now().Unix()).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func TestSuspendedGuildChannelsAreNeverOwned(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	a := e.newGateway("a")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	suspended := registry.StatusSuspended
	if _, _, err := e.reg.UpdateGuild(ctx, "admin", "100", registry.UpdateGuildInput{Status: &suspended}, "r"); err != nil {
		t.Fatal(err)
	}
	_, _, cfg := e.connect(a, nil)
	if ownedMap(cfg)["1001"] {
		t.Fatal("a channel of a suspended guild was granted")
	}
	e.hub.tick(ctx)
	if e.leaseCount() != 0 {
		t.Fatal("monitor granted a channel of a suspended guild")
	}
}

func TestDeletingAGuildRevokesAndResyncs(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	a := e.newGateway("a")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	ca, _, _ := e.connect(a, nil)

	eff, err := e.reg.DeleteGuild(ctx, "admin", "100", "r")
	if err != nil {
		t.Fatal(err)
	}
	e.hub.ApplyRegistryEffects(ctx, eff)
	rev := decode[ownershipEvent](t, ca.skipUntil(OpOwnershipRevoked))
	if rev.ChannelID != "1001" || rev.Reason != "guild_removed" {
		t.Fatalf("revoked: %+v", rev)
	}
	cfg := decode[configSyncData](t, ca.skipUntil(OpConfigSync))
	if len(cfg.Guilds) != 0 {
		t.Fatalf("deleted guild still in config: %+v", cfg.Guilds)
	}
}

func TestRemovingAnAssociationMovesTheChannel(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	a, b := e.newGateway("a"), e.newGateway("b")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.associate(a.id, "100", nil)
	e.associate(b.id, "100", nil)
	ca, _, _ := e.connect(a, nil)
	cb, _, _ := e.connect(b, nil)
	if owner, _, _ := e.ownerOf("1001"); owner != a.id {
		t.Fatal("setup: a should own")
	}

	eff, err := e.reg.RemoveAssociation(ctx, "admin", a.id, "100", nil, "r")
	if err != nil {
		t.Fatal(err)
	}
	e.hub.ApplyRegistryEffects(ctx, eff)

	if rev := decode[ownershipEvent](t, ca.skipUntil(OpOwnershipRevoked)); rev.Reason != "association_removed" {
		t.Fatalf("revoked: %+v", rev)
	}
	if g := decode[ownershipEvent](t, cb.skipUntil(OpOwnershipGranted)); g.ChannelID != "1001" || g.Generation != 2 {
		t.Fatalf("granted: %+v", g)
	}
	cfg := decode[configSyncData](t, ca.skipUntil(OpConfigSync))
	if len(cfg.Guilds) != 0 {
		t.Fatalf("a still sees the guild: %+v", cfg.Guilds)
	}
}

func TestGuildAndChannelUpdateFromGateway(t *testing.T) {
	e := newEnv(t)
	a, b, stranger := e.newGateway("a"), e.newGateway("b"), e.newGateway("stranger")
	e.guild("100")
	e.channel("100", "1001", "ACTIVE")
	e.channel("100", "1002", "ACTIVE")
	e.associate(a.id, "100", nil)
	e.associate(b.id, "100", "1001") // channel-level only
	ca, _, _ := e.connect(a, nil)
	cb, _, _ := e.connect(b, nil)
	cs, _, _ := e.connect(stranger, nil)

	// Guild-level association: rename the guild; the requester gets the reply
	// under its request id, the other associated gateway gets a push.
	ca.send(OpGuildUpdate, "gu-1", map[string]any{"guild_id": "100", "name": "  Renamed  "})
	reply := ca.skipUntil(OpConfigSync)
	if reply.ID != "gu-1" {
		t.Fatalf("reply id = %q", reply.ID)
	}
	if cfg := decode[configSyncData](t, reply); cfg.Guilds[0].Name != "Renamed" {
		t.Fatalf("name not updated: %+v", cfg.Guilds[0])
	}
	if cfg := decode[configSyncData](t, cb.skipUntil(OpConfigSync)); cfg.Guilds[0].Name != "Renamed" {
		t.Fatal("other associated gateway not synced")
	}

	// Channel update: a covers both channels, b covers only 1001.
	ca.send(OpChannelUpdate, "cu-1", map[string]any{"channel_id": "1002", "name": "chat"})
	if cfg := decode[configSyncData](t, ca.skipUntil(OpConfigSync)); !strings.Contains(channelNames(cfg), "chat") {
		t.Fatalf("channel not renamed: %+v", cfg)
	}
	cb.send(OpChannelUpdate, "cu-2", map[string]any{"channel_id": "1002", "name": "hijack"})
	if d := decode[errorData](t, cb.skipUntil(OpError)); d.Code != "FORBIDDEN" {
		t.Fatalf("channel outside association: %+v", d)
	}
	cb.send(OpChannelUpdate, "cu-3", map[string]any{"channel_id": "1001", "name": "mine"})
	cb.skipUntil(OpConfigSync)

	// A gateway with no association cannot rename anything, and cannot tell
	// whether a channel exists.
	for i, p := range []struct {
		op   string
		data map[string]any
	}{
		{OpGuildUpdate, map[string]any{"guild_id": "100", "name": "x"}},
		{OpChannelUpdate, map[string]any{"channel_id": "1001", "name": "x"}},
		{OpChannelUpdate, map[string]any{"channel_id": "424242", "name": "x"}},
	} {
		cs.send(p.op, "s-"+string(rune('a'+i)), p.data)
		if d := decode[errorData](t, cs.skipUntil(OpError)); d.Code != "FORBIDDEN" {
			t.Errorf("%s by stranger: %+v", p.op, d)
		}
	}

	// Validation and strictness.
	for name, data := range map[string]map[string]any{
		"empty name":    {"guild_id": "100", "name": ""},
		"unknown field": {"guild_id": "100", "name": "x", "status": "SUSPENDED"},
	} {
		ca.send(OpGuildUpdate, "bad-"+name[:3], data)
		if d := decode[errorData](t, ca.skipUntil(OpError)); d.Code != "INVALID_REQUEST" {
			t.Errorf("%s: %+v", name, d)
		}
	}
	ca.send(OpGuildUpdate, "bad-nil", nil)
	if d := decode[errorData](t, ca.skipUntil(OpError)); d.Code != "INVALID_REQUEST" {
		t.Errorf("missing payload: %+v", d)
	}

	// Names changed through the gateway are audited with the gateway as actor.
	var actor string
	if err := e.db.Reader.QueryRow(`SELECT actor_id FROM audit_logs WHERE action = 'guild.update'`).Scan(&actor); err != nil || actor != "gateway:"+a.id {
		t.Fatalf("audit actor = %q (%v)", actor, err)
	}
	_ = time.Second
}

func channelNames(cfg configSyncData) string {
	var names []string
	for _, g := range cfg.Guilds {
		for _, c := range g.Channels {
			names = append(names, c.Name)
		}
	}
	return strings.Join(names, ",")
}
