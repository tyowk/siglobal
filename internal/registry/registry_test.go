package registry

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
)

type env struct {
	t   *testing.T
	db  *database.DB
	svc *Service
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
	return &env{t: t, db: db, svc: NewService(db, zerolog.Nop())}
}

func (e *env) exec(q string, args ...any) {
	e.t.Helper()
	if _, err := e.db.Writer.Exec(q, args...); err != nil {
		e.t.Fatalf("exec %q: %v", q, err)
	}
}

func (e *env) count(q string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.db.Reader.QueryRow(q, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func (e *env) gateway(id string) {
	e.exec(`INSERT INTO gateways (gateway_id, name, created_at) VALUES (?, ?, 1)`, id, id)
}

func (e *env) guild(id string) {
	e.t.Helper()
	if _, _, err := e.svc.CreateGuild(context.Background(), "t", CreateGuildInput{GuildID: id, Name: "g" + id}, "r"); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) channel(guild, id string) {
	e.t.Helper()
	if _, _, err := e.svc.CreateChannel(context.Background(), "t", CreateChannelInput{ChannelID: id, GuildID: guild, Name: "c" + id}, "r"); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) own(channel, gateway string, gen int64) {
	e.exec(`INSERT INTO channel_ownership (channel_id, gateway_id, ownership_generation, lease_expires_at, updated_at)
	        VALUES (?, ?, ?, ?, 1)`, channel, gateway, gen, time.Now().Add(time.Hour).Unix())
}

func isConflict(err error) bool { var c *auth.ConflictError; return errors.As(err, &c) }
func isInvalid(err error) bool  { var c *auth.InvalidInputError; return errors.As(err, &c) }

func TestGuildIsRegisteredOnlyOnce(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	g, _, err := e.svc.CreateGuild(ctx, "admin", CreateGuildInput{GuildID: "100", Name: "  Alpha  "}, "r")
	if err != nil || g.Name != "Alpha" || g.Status != StatusActive {
		t.Fatalf("create: %+v %v", g, err)
	}
	if _, _, err := e.svc.CreateGuild(ctx, "admin", CreateGuildInput{GuildID: "100", Name: "Again"}, "r"); !isConflict(err) {
		t.Fatalf("duplicate guild: %v", err)
	}
	if n := e.count(`SELECT count(*) FROM guilds`); n != 1 {
		t.Fatalf("guild rows = %d", n)
	}
	for name, in := range map[string]CreateGuildInput{
		"bad id":    {GuildID: "abc", Name: "x"},
		"empty id":  {GuildID: "", Name: "x"},
		"no name":   {GuildID: "101", Name: " "},
		"long name": {GuildID: "101", Name: strings.Repeat("x", 101)},
	} {
		if _, _, err := e.svc.CreateGuild(ctx, "admin", in, "r"); !isInvalid(err) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if n := e.count(`SELECT count(*) FROM audit_logs WHERE action = 'guild.create'`); n != 1 {
		t.Fatalf("audit rows = %d", n)
	}
	if n := e.count(`SELECT count(*) FROM system_events WHERE event_type = 'GuildRegistered'`); n != 1 {
		t.Fatalf("system events = %d", n)
	}
}

func TestCreateGuildWithGatewaysIsAtomic(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.gateway("gw1")
	e.gateway("gw2")

	g, eff, err := e.svc.CreateGuild(ctx, "a", CreateGuildInput{GuildID: "100", Name: "g", GatewayIDs: []string{"gw1", "gw2"}}, "r")
	if err != nil || g == nil || len(eff.SyncGateways) != 2 {
		t.Fatalf("create: %v %+v", err, eff)
	}
	if n := e.count(`SELECT count(*) FROM gateway_associations WHERE guild_id = '100'`); n != 2 {
		t.Fatalf("associations = %d", n)
	}

	// One bad gateway rolls the whole registration back.
	_, _, err = e.svc.CreateGuild(ctx, "a", CreateGuildInput{GuildID: "200", Name: "g", GatewayIDs: []string{"gw1", "nope"}}, "r")
	if !isInvalid(err) {
		t.Fatalf("got %v", err)
	}
	if n := e.count(`SELECT count(*) FROM guilds WHERE guild_id = '200'`); n != 0 {
		t.Fatal("guild survived a failed registration")
	}
	if n := e.count(`SELECT count(*) FROM gateway_associations WHERE guild_id = '200'`); n != 0 {
		t.Fatal("association survived a failed registration")
	}
}

func TestChannelRegistration(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.guild("100")
	e.guild("200")

	ch, _, err := e.svc.CreateChannel(ctx, "a", CreateChannelInput{ChannelID: "1001", GuildID: "100", Name: "general"}, "r")
	if err != nil || ch.Status != StatusActive {
		t.Fatalf("create: %+v %v", ch, err)
	}
	// A channel ID can be registered once, in one guild.
	for _, guild := range []string{"100", "200"} {
		if _, _, err := e.svc.CreateChannel(ctx, "a", CreateChannelInput{ChannelID: "1001", GuildID: guild, Name: "x"}, "r"); !isConflict(err) {
			t.Errorf("duplicate channel in guild %s: %v", guild, err)
		}
	}
	if _, _, err := e.svc.CreateChannel(ctx, "a", CreateChannelInput{ChannelID: "1002", GuildID: "999", Name: "x"}, "r"); !isInvalid(err) {
		t.Fatalf("channel in unregistered guild: %v", err)
	}
	for name, in := range map[string]CreateChannelInput{
		"bad channel id": {ChannelID: "x", GuildID: "100", Name: "n"},
		"bad guild id":   {ChannelID: "1003", GuildID: "x", Name: "n"},
		"no name":        {ChannelID: "1003", GuildID: "100", Name: ""},
	} {
		if _, _, err := e.svc.CreateChannel(ctx, "a", in, "r"); !isInvalid(err) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if n := e.count(`SELECT count(*) FROM channels`); n != 1 {
		t.Fatalf("channel rows = %d", n)
	}
}

func TestSeveralGatewaysShareOneGuildRecord(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.guild("100")
	e.channel("100", "1001")
	for _, gw := range []string{"gw1", "gw2", "gw3"} {
		e.gateway(gw)
	}

	for _, gw := range []string{"gw1", "gw2", "gw3"} {
		a, created, eff, err := e.svc.AddAssociation(ctx, "a", gw, "100", nil, "r")
		if err != nil || !created || a.ChannelID != nil || len(eff.SyncGateways) != 1 {
			t.Fatalf("%s: %+v %v %v", gw, a, created, err)
		}
	}
	// Repeating an association is idempotent and keeps the original timestamp.
	a, created, _, err := e.svc.AddAssociation(ctx, "a", "gw1", "100", nil, "r")
	if err != nil || created || a.CreatedAt == 0 {
		t.Fatalf("repeat: %+v %v %v", a, created, err)
	}
	ch := "1001"
	if _, created, _, err := e.svc.AddAssociation(ctx, "a", "gw1", "100", &ch, "r"); err != nil || !created {
		t.Fatalf("channel-level association: %v %v", created, err)
	}
	if _, created, _, err := e.svc.AddAssociation(ctx, "a", "gw1", "100", &ch, "r"); err != nil || created {
		t.Fatalf("repeat channel-level: %v %v", created, err)
	}

	if n := e.count(`SELECT count(*) FROM guilds`); n != 1 {
		t.Fatalf("guild rows = %d, want exactly one", n)
	}
	list, err := e.svc.ListAssociations(ctx, "100")
	if err != nil || len(list) != 4 {
		t.Fatalf("associations: %v %v", list, err)
	}
	if n := e.count(`SELECT count(*) FROM audit_logs WHERE action = 'association.create'`); n != 4 {
		t.Fatalf("only real creations are audited, got %d", n)
	}
}

func TestAssociationValidation(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.guild("100")
	e.guild("200")
	e.channel("200", "2001")
	e.gateway("gw1")
	e.gateway("gone")
	e.exec(`UPDATE gateways SET status = 'REVOKED', revoked_at = 1 WHERE gateway_id = 'gone'`)

	if _, _, _, err := e.svc.AddAssociation(ctx, "a", "gw1", "999", nil, "r"); !errors.Is(err, auth.ErrNotFound) {
		t.Errorf("unknown guild: %v", err)
	}
	if _, _, _, err := e.svc.AddAssociation(ctx, "a", "nope", "100", nil, "r"); !isInvalid(err) {
		t.Errorf("unknown gateway: %v", err)
	}
	if _, _, _, err := e.svc.AddAssociation(ctx, "a", "gone", "100", nil, "r"); !isInvalid(err) {
		t.Errorf("revoked gateway: %v", err)
	}
	wrong := "2001" // registered, but in another guild
	if _, _, _, err := e.svc.AddAssociation(ctx, "a", "gw1", "100", &wrong, "r"); !isInvalid(err) {
		t.Errorf("channel of another guild: %v", err)
	}
	bad := "x"
	if _, _, _, err := e.svc.AddAssociation(ctx, "a", "gw1", "100", &bad, "r"); !isInvalid(err) {
		t.Errorf("bad channel id: %v", err)
	}
}

func TestRemoveAssociationRevokesOnlyUncoveredChannels(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.guild("100")
	e.channel("100", "1001")
	e.channel("100", "1002")
	e.gateway("gw1")
	e.gateway("gw2")
	for _, gw := range []string{"gw1", "gw2"} {
		if _, _, _, err := e.svc.AddAssociation(ctx, "a", gw, "100", nil, "r"); err != nil {
			t.Fatal(err)
		}
	}
	// gw1 also has a channel-level association for 1002, so removing its
	// guild-level one must keep 1002 but drop 1001.
	ch := "1002"
	if _, _, _, err := e.svc.AddAssociation(ctx, "a", "gw1", "100", &ch, "r"); err != nil {
		t.Fatal(err)
	}
	e.own("1001", "gw1", 3)
	e.own("1002", "gw1", 5)

	eff, err := e.svc.RemoveAssociation(ctx, "a", "gw1", "100", nil, "r")
	if err != nil {
		t.Fatal(err)
	}
	if len(eff.Revoked) != 1 || eff.Revoked[0].ChannelID != "1001" || eff.Revoked[0].Reason != "association_removed" || eff.Revoked[0].Generation != 3 {
		t.Fatalf("revoked: %+v", eff.Revoked)
	}
	var gen, lease int64
	if err := e.db.Reader.QueryRow(`SELECT ownership_generation, lease_expires_at FROM channel_ownership WHERE channel_id = '1001'`).Scan(&gen, &lease); err != nil {
		t.Fatal(err)
	}
	if gen != 3 || lease > time.Now().Unix() {
		t.Fatalf("lease should be expired and generation kept: gen %d lease %d", gen, lease)
	}
	if n := e.count(`SELECT count(*) FROM channel_ownership WHERE channel_id = '1002' AND lease_expires_at > ?`, time.Now().Unix()); n != 1 {
		t.Fatal("still-covered channel lost its lease")
	}

	if _, err := e.svc.RemoveAssociation(ctx, "a", "gw1", "100", nil, "r"); !errors.Is(err, auth.ErrNotFound) {
		t.Fatalf("removing twice: %v", err)
	}
}

func TestGuildSuspensionExpiresLeasesButKeepsGenerations(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.guild("100")
	e.channel("100", "1001")
	e.channel("100", "1002")
	e.gateway("gw1")
	e.own("1001", "gw1", 4)
	e.own("1002", "gw1", 7)

	suspended := StatusSuspended
	g, eff, err := e.svc.UpdateGuild(ctx, "mod", "100", UpdateGuildInput{Status: &suspended}, "r")
	if err != nil || g.Status != StatusSuspended || len(eff.Revoked) != 2 {
		t.Fatalf("suspend: %+v %+v %v", g, eff, err)
	}
	for _, r := range eff.Revoked {
		if r.Reason != "guild_suspended" || r.GatewayID != "gw1" {
			t.Fatalf("revocation: %+v", r)
		}
	}
	if n := e.count(`SELECT count(*) FROM channel_ownership WHERE lease_expires_at > ?`, time.Now().Unix()); n != 0 {
		t.Fatal("leases still live after suspension")
	}
	if n := e.count(`SELECT count(*) FROM channel_ownership WHERE ownership_generation IN (4, 7)`); n != 2 {
		t.Fatal("generations must survive suspension")
	}
	for _, want := range []string{"guild.suspend", "GuildSuspended"} {
		if n := e.count(`SELECT (SELECT count(*) FROM audit_logs WHERE action = ?) + (SELECT count(*) FROM system_events WHERE event_type = ?)`, want, want); n != 1 {
			t.Errorf("%s recorded %d times", want, n)
		}
	}

	// Suspending again changes nothing and records nothing.
	if _, eff2, err := e.svc.UpdateGuild(ctx, "mod", "100", UpdateGuildInput{Status: &suspended}, "r"); err != nil || len(eff2.Revoked) != 0 {
		t.Fatalf("repeat suspend: %+v %v", eff2, err)
	}
	if n := e.count(`SELECT count(*) FROM audit_logs WHERE action = 'guild.suspend'`); n != 1 {
		t.Fatalf("suspend audited %d times", n)
	}

	active := StatusActive
	if g, _, err := e.svc.UpdateGuild(ctx, "mod", "100", UpdateGuildInput{Status: &active}, "r"); err != nil || g.Status != StatusActive {
		t.Fatalf("reinstate: %+v %v", g, err)
	}
}

func TestUpdateValidation(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.guild("100")
	e.channel("100", "1001")
	bad, empty, name := "NEEDS_REPAIR", "", "new name"

	if _, _, err := e.svc.UpdateGuild(ctx, "a", "100", UpdateGuildInput{}, "r"); !isInvalid(err) {
		t.Errorf("empty update: %v", err)
	}
	if _, _, err := e.svc.UpdateGuild(ctx, "a", "100", UpdateGuildInput{Status: &bad}, "r"); !isInvalid(err) {
		t.Errorf("system status accepted: %v", err)
	}
	if _, _, err := e.svc.UpdateGuild(ctx, "a", "100", UpdateGuildInput{Name: &empty}, "r"); !isInvalid(err) {
		t.Errorf("empty name: %v", err)
	}
	if _, _, err := e.svc.UpdateGuild(ctx, "a", "999", UpdateGuildInput{Name: &name}, "r"); !errors.Is(err, auth.ErrNotFound) {
		t.Errorf("missing guild: %v", err)
	}
	if _, _, err := e.svc.UpdateChannel(ctx, "a", "1001", UpdateChannelInput{Status: &bad}, "r"); !isInvalid(err) {
		t.Errorf("channel system status accepted: %v", err)
	}
	if _, _, err := e.svc.UpdateChannel(ctx, "a", "9999", UpdateChannelInput{Name: &name}, "r"); !errors.Is(err, auth.ErrNotFound) {
		t.Errorf("missing channel: %v", err)
	}

	// NEEDS_REPAIR is system-managed: it cannot be activated by hand, but can
	// be suspended.
	e.exec(`UPDATE channels SET status = 'NEEDS_REPAIR'`)
	active, suspended := StatusActive, StatusSuspended
	if _, _, err := e.svc.UpdateChannel(ctx, "a", "1001", UpdateChannelInput{Status: &active}, "r"); !isInvalid(err) {
		t.Errorf("activating a channel that needs repair: %v", err)
	}
	if c, _, err := e.svc.UpdateChannel(ctx, "a", "1001", UpdateChannelInput{Status: &suspended}, "r"); err != nil || c.Status != StatusSuspended {
		t.Errorf("suspending a channel that needs repair: %+v %v", c, err)
	}
	// Renaming a channel that needs repair keeps the status.
	e.exec(`UPDATE channels SET status = 'NEEDS_REPAIR'`)
	if c, _, err := e.svc.UpdateChannel(ctx, "a", "1001", UpdateChannelInput{Name: &name, Status: &active}, "r"); err == nil {
		t.Errorf("rename+activate must not clear NEEDS_REPAIR: %+v", c)
	}
}

func TestChannelSuspensionAndDeletion(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.guild("100")
	e.channel("100", "1001")
	e.channel("100", "1002")
	e.gateway("gw1")
	e.own("1001", "gw1", 2)
	e.own("1002", "gw1", 2)
	if _, _, _, err := e.svc.AddAssociation(ctx, "a", "gw1", "100", nil, "r"); err != nil {
		t.Fatal(err)
	}

	suspended := StatusSuspended
	_, eff, err := e.svc.UpdateChannel(ctx, "a", "1001", UpdateChannelInput{Status: &suspended}, "r")
	if err != nil || len(eff.Revoked) != 1 || eff.Revoked[0].ChannelID != "1001" || eff.Revoked[0].Reason != "channel_suspended" {
		t.Fatalf("suspend: %+v %v", eff, err)
	}
	if len(eff.SyncGateways) != 1 || eff.SyncGateways[0] != "gw1" {
		t.Fatalf("sync gateways: %v", eff.SyncGateways)
	}

	eff, err = e.svc.DeleteChannel(ctx, "a", "1002", "r")
	if err != nil || len(eff.Revoked) != 1 || eff.Revoked[0].Reason != "channel_removed" {
		t.Fatalf("delete: %+v %v", eff, err)
	}
	if n := e.count(`SELECT count(*) FROM channel_ownership WHERE channel_id = '1002'`); n != 0 {
		t.Fatal("ownership row survived channel deletion")
	}
	if _, err := e.svc.DeleteChannel(ctx, "a", "1002", "r"); !errors.Is(err, auth.ErrNotFound) {
		t.Fatalf("delete twice: %v", err)
	}
}

func TestDeleteGuildCascadesButKeepsMessages(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.guild("100")
	e.channel("100", "1001")
	e.gateway("gw1")
	if _, _, _, err := e.svc.AddAssociation(ctx, "a", "gw1", "100", nil, "r"); err != nil {
		t.Fatal(err)
	}
	e.own("1001", "gw1", 2)
	e.exec(`INSERT INTO users (discord_user_id, username, first_seen_at, last_seen_at) VALUES ('u', 'u', 1, 1)`)
	e.exec(`INSERT INTO messages (id, source_message_id, source_guild_id, source_channel_id, author_id, created_at, updated_at, expires_at)
	        VALUES ('m1', 's1', '100', '1001', 'u', 1, 1, 9999999999)`)

	eff, err := e.svc.DeleteGuild(ctx, "a", "100", "r")
	if err != nil || len(eff.Revoked) != 1 || eff.Revoked[0].Reason != "guild_removed" || len(eff.SyncGateways) != 1 {
		t.Fatalf("delete: %+v %v", eff, err)
	}
	for _, table := range []string{"guilds", "channels", "channel_ownership", "gateway_associations"} {
		if n := e.count(`SELECT count(*) FROM ` + table); n != 0 {
			t.Errorf("%s still has %d rows", table, n)
		}
	}
	if n := e.count(`SELECT count(*) FROM messages`); n != 1 {
		t.Fatal("accepted messages must outlive their guild's registration")
	}
	if n := e.count(`SELECT count(*) FROM gateways`); n != 1 {
		t.Fatal("gateway deleted with the guild")
	}
	if _, err := e.svc.DeleteGuild(ctx, "a", "100", "r"); !errors.Is(err, auth.ErrNotFound) {
		t.Fatalf("delete twice: %v", err)
	}
}

func TestListingPaginationFiltersAndScope(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	for _, id := range []string{"100", "200", "300", "400"} {
		e.guild(id)
	}
	e.channel("100", "1001")
	e.channel("100", "1002")
	e.channel("200", "2001")
	suspended := StatusSuspended
	if _, _, err := e.svc.UpdateGuild(ctx, "a", "300", UpdateGuildInput{Status: &suspended}, "r"); err != nil {
		t.Fatal(err)
	}

	var seen []string
	var after int64
	for {
		page, next, err := e.svc.ListGuilds(ctx, auth.ListOptions{Limit: 3, AfterID: after}, Scope{})
		if err != nil {
			t.Fatal(err)
		}
		for _, g := range page {
			seen = append(seen, g.GuildID)
		}
		if next == 0 {
			break
		}
		after = next
	}
	if strings.Join(seen, ",") != "100,200,300,400" {
		t.Fatalf("pagination: %v", seen)
	}
	desc, _, _ := e.svc.ListGuilds(ctx, auth.ListOptions{Limit: 2, Desc: true}, Scope{})
	if len(desc) != 2 || desc[0].GuildID != "400" {
		t.Fatalf("desc: %+v", desc)
	}
	susp, _, _ := e.svc.ListGuilds(ctx, auth.ListOptions{Limit: 10, Status: "SUSPENDED"}, Scope{})
	if len(susp) != 1 || susp[0].GuildID != "300" {
		t.Fatalf("status filter: %+v", susp)
	}

	// A guild-limited scope only ever returns its own guilds.
	scoped, _, _ := e.svc.ListGuilds(ctx, auth.ListOptions{Limit: 10}, Scope{Restricted: true, GuildIDs: []string{"200", "400"}})
	if len(scoped) != 2 || scoped[0].GuildID != "200" || scoped[1].GuildID != "400" {
		t.Fatalf("scoped guilds: %+v", scoped)
	}
	none, _, _ := e.svc.ListGuilds(ctx, auth.ListOptions{Limit: 10}, Scope{Restricted: true})
	if len(none) != 0 {
		t.Fatalf("empty scope returned %d guilds", len(none))
	}
	chans, _, _ := e.svc.ListChannels(ctx, auth.ListOptions{Limit: 10}, Scope{Restricted: true, GuildIDs: []string{"100"}}, "")
	if len(chans) != 2 {
		t.Fatalf("scoped channels: %+v", chans)
	}
	// The explicit guild filter cannot widen the scope.
	chans, _, _ = e.svc.ListChannels(ctx, auth.ListOptions{Limit: 10}, Scope{Restricted: true, GuildIDs: []string{"100"}}, "200")
	if len(chans) != 0 {
		t.Fatalf("guild filter escaped the scope: %+v", chans)
	}
	chans, _, _ = e.svc.ListChannels(ctx, auth.ListOptions{Limit: 10}, Scope{}, "200")
	if len(chans) != 1 || chans[0].ChannelID != "2001" {
		t.Fatalf("guild filter: %+v", chans)
	}
}

func TestScopeFromPrincipal(t *testing.T) {
	if s := ScopeFor(nil, auth.GuildRead); !s.Restricted || len(s.GuildIDs) != 0 {
		t.Fatalf("nil principal must see nothing: %+v", s)
	}
}

func TestChannelSettingsAreStoredAudited(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.guild("100")
	e.channel("100", "1001")

	c, err := e.svc.GetChannel(ctx, "1001")
	if err != nil || !c.ReceiveEnabled || !c.AcceptAttachments || !c.AcceptEmbeds || !c.AcceptStickers {
		t.Fatalf("defaults: %+v %v", c, err)
	}
	no, yes := false, true
	got, _, err := e.svc.UpdateChannel(ctx, "admin", "1001", UpdateChannelInput{ReceiveEnabled: &no, AcceptStickers: &no, AcceptEmbeds: &yes}, "r")
	if err != nil || got.ReceiveEnabled || got.AcceptStickers || !got.AcceptEmbeds || !got.AcceptAttachments || got.Status != StatusActive {
		t.Fatalf("update: %+v %v", got, err)
	}
	again, _ := e.svc.GetChannel(ctx, "1001")
	if again.ReceiveEnabled || again.AcceptStickers || !again.AcceptAttachments {
		t.Fatalf("not persisted: %+v", again)
	}
	if n := e.count(`SELECT count(*) FROM audit_logs WHERE action = 'channel.settings'`); n != 1 {
		t.Fatalf("settings audited %d times", n)
	}
	// Setting the same values again is not a change and is not audited.
	if _, _, err := e.svc.UpdateChannel(ctx, "admin", "1001", UpdateChannelInput{ReceiveEnabled: &no}, "r"); err != nil {
		t.Fatal(err)
	}
	if n := e.count(`SELECT count(*) FROM audit_logs WHERE action = 'channel.settings'`); n != 1 {
		t.Fatalf("no-op change audited (%d rows)", n)
	}
	list, _, _ := e.svc.ListChannels(ctx, auth.ListOptions{Limit: 5}, Scope{}, "")
	if len(list) != 1 || list[0].ReceiveEnabled || list[0].AcceptAttachments != true {
		t.Fatalf("list: %+v", list)
	}
}

func TestOnChangeFiresAfterEveryRoutingRelevantMutation(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	calls := 0
	e.svc.SetOnChange(func() { calls++ })
	expect := func(step string, want int) {
		t.Helper()
		if calls != want {
			t.Fatalf("%s: %d notifications, want %d", step, calls, want)
		}
	}
	e.guild("100")
	expect("create guild", 1)
	e.channel("100", "1001")
	expect("create channel", 2)
	no := false
	if _, _, err := e.svc.UpdateChannel(ctx, "a", "1001", UpdateChannelInput{AcceptEmbeds: &no}, "r"); err != nil {
		t.Fatal(err)
	}
	expect("channel settings", 3)
	name := "x"
	if _, _, err := e.svc.UpdateGuild(ctx, "a", "100", UpdateGuildInput{Name: &name}, "r"); err != nil {
		t.Fatal(err)
	}
	expect("guild update", 4)
	// Failed operations notify nobody.
	if _, _, err := e.svc.CreateGuild(ctx, "a", CreateGuildInput{GuildID: "100", Name: "dup"}, "r"); err == nil {
		t.Fatal("duplicate accepted")
	}
	expect("failed create", 4)
	if _, err := e.svc.DeleteChannel(ctx, "a", "1001", "r"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.DeleteGuild(ctx, "a", "100", "r"); err != nil {
		t.Fatal(err)
	}
	expect("deletes", 6)
}
