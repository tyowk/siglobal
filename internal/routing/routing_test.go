package routing

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
	"github.com/tyowk/siglobal/internal/message"
	"github.com/tyowk/siglobal/internal/registry"
)

var testNow = time.Unix(1_800_000_000, 0)

func snow(seq uint64) string {
	return strconv.FormatUint(uint64(testNow.UnixMilli()-1420070400000)<<22|seq, 10)
}

type allowAll struct{}

func (allowAll) Validate(context.Context, string, string, int64) error { return nil }
func (allowAll) ValidateTx(context.Context, *sql.Tx, string, string, int64) error {
	return nil
}

type env struct {
	t      *testing.T
	db     *database.DB
	router *Router
	proc   *message.Processor
	reg    *registry.Service
	clock  *time.Time
	woken  int
	mu     sync.Mutex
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
	clock := testNow
	e := &env{t: t, db: db, clock: &clock}
	e.router = New(db, zerolog.Nop())
	e.router.SetClock(func() time.Time { return *e.clock })
	e.reg = registry.NewService(db, zerolog.Nop())
	e.reg.SetOnChange(e.router.Invalidate)
	e.proc = message.NewProcessor(db, allowAll{}, 7*24*time.Hour, zerolog.Nop())
	e.proc.SetClock(func() time.Time { return testNow })
	e.proc.SetPolicy(message.Policy{
		UserBurst: 1000, UserWindow: time.Minute,
		GuildBurst: 10000, GuildWindow: time.Minute,
		ChannelBurst: 10000, ChannelWindow: time.Minute,
	}, 50000)
	e.proc.OnAccepted = e.router.OnAccepted
	e.proc.Wake = func() { e.mu.Lock(); e.woken++; e.mu.Unlock() }

	// Guild 100 is the source (channels 1001 and 1002); 200, 300 and 400 are
	// other guilds, one channel each.
	for _, g := range []string{"100", "200", "300", "400"} {
		e.exec(`INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES (?, ?, 1, 1)`, g, "g"+g)
	}
	for _, c := range [][2]string{{"100", "1001"}, {"100", "1002"}, {"200", "2001"}, {"300", "3001"}, {"400", "4001"}} {
		e.exec(`INSERT INTO channels (channel_id, guild_id, name, registered_at, updated_at) VALUES (?, ?, ?, 1, 1)`, c[1], c[0], "c"+c[1])
	}
	return e
}

func (e *env) exec(q string, args ...any) {
	e.t.Helper()
	if _, err := e.db.Writer.Exec(q, args...); err != nil {
		e.t.Fatalf("exec %q: %v", q, err)
	}
	e.router.Invalidate() // direct SQL bypasses the services, so tell the cache
}

func (e *env) count(q string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.db.Reader.QueryRow(q, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func (e *env) resolve(src Source) string {
	e.t.Helper()
	dests, err := e.router.Resolve(context.Background(), src)
	if err != nil {
		e.t.Fatal(err)
	}
	var ids []string
	for _, d := range dests {
		ids = append(ids, d.ChannelID)
	}
	return strings.Join(ids, ",")
}

var fromSource = Source{GuildID: "100", ChannelID: "1001"}

func TestSourceChannelNeverReceivesItsOwnBroadcast(t *testing.T) {
	e := newEnv(t)
	got := e.resolve(fromSource)
	if got != "1002,2001,3001,4001" {
		t.Fatalf("destinations = %s", got)
	}
	// Other channels of the source guild do receive it; the source never does.
	if strings.Contains(got, "1001") || !strings.Contains(got, "1002") {
		t.Fatalf("source handling wrong: %s", got)
	}
	if got := e.resolve(Source{GuildID: "200", ChannelID: "2001"}); got != "1001,1002,3001,4001" {
		t.Fatalf("from guild 200: %s", got)
	}
	// A channel that is not registered at all is simply not a destination.
	if got := e.resolve(Source{GuildID: "999", ChannelID: "9999"}); got != "1001,1002,2001,3001,4001" {
		t.Fatalf("unregistered source: %s", got)
	}
}

func TestIneligibleDestinationsAreExcluded(t *testing.T) {
	e := newEnv(t)
	e.exec(`UPDATE channels SET status = 'SUSPENDED' WHERE channel_id = '2001'`)
	e.exec(`UPDATE channels SET status = 'NEEDS_REPAIR' WHERE channel_id = '3001'`)
	e.exec(`UPDATE channels SET receive_enabled = 0 WHERE channel_id = '1002'`)
	if got := e.resolve(fromSource); got != "4001" {
		t.Fatalf("suspended, repairing and send-only channels must be skipped: %s", got)
	}
	e.exec(`UPDATE guilds SET status = 'SUSPENDED' WHERE guild_id = '400'`)
	if got := e.resolve(fromSource); got != "" {
		t.Fatalf("channels of a suspended guild must be skipped: %s", got)
	}
	// A suspended source guild is refused earlier (acceptance), but routing
	// itself never treats the source's status as a destination rule.
	e.exec(`UPDATE guilds SET status = 'ACTIVE'`)
	e.exec(`UPDATE channels SET status = 'ACTIVE', receive_enabled = 1`)
	if got := e.resolve(fromSource); got != "1002,2001,3001,4001" {
		t.Fatalf("after reinstating: %s", got)
	}
}

func TestContentOptOuts(t *testing.T) {
	e := newEnv(t)
	e.exec(`UPDATE channels SET accept_attachments = 0 WHERE channel_id = '2001'`)
	e.exec(`UPDATE channels SET accept_embeds = 0 WHERE channel_id = '3001'`)
	e.exec(`UPDATE channels SET accept_stickers = 0 WHERE channel_id = '4001'`)

	cases := map[string]struct {
		src  Source
		want string
	}{
		"text only reaches everyone": {fromSource, "1002,2001,3001,4001"},
		"attachments":                {Source{GuildID: "100", ChannelID: "1001", HasAttachments: true}, "1002,3001,4001"},
		"embeds":                     {Source{GuildID: "100", ChannelID: "1001", HasEmbeds: true}, "1002,2001,4001"},
		"stickers":                   {Source{GuildID: "100", ChannelID: "1001", HasStickers: true}, "1002,2001,3001"},
		"everything":                 {Source{GuildID: "100", ChannelID: "1001", HasAttachments: true, HasEmbeds: true, HasStickers: true}, "1002"},
	}
	for name, c := range cases {
		if got := e.resolve(c.src); got != c.want {
			t.Errorf("%s: %s, want %s", name, got, c.want)
		}
	}
}

func TestNetworkExclusionsAreDirectionalAndImmediate(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	ex, err := e.router.AddExclusion(ctx, "admin", "100", "200", "harassment", "r")
	if err != nil || ex.ID == 0 || ex.Reason == nil || *ex.Reason != "harassment" {
		t.Fatalf("add: %+v %v", ex, err)
	}
	if got := e.resolve(fromSource); got != "1002,3001,4001" {
		t.Fatalf("guild 200 must not receive guild 100's messages: %s", got)
	}
	// The other direction is unaffected, and so are other sources.
	if got := e.resolve(Source{GuildID: "200", ChannelID: "2001"}); got != "1001,1002,3001,4001" {
		t.Fatalf("reverse direction: %s", got)
	}
	if got := e.resolve(Source{GuildID: "300", ChannelID: "3001"}); !strings.Contains(got, "2001") {
		t.Fatalf("other sources: %s", got)
	}

	if _, err := e.router.AddExclusion(ctx, "admin", "100", "200", "", "r"); err == nil {
		t.Fatal("duplicate exclusion accepted")
	} else if _, ok := err.(*auth.ConflictError); !ok {
		t.Fatalf("duplicate: %v", err)
	}
	for name, c := range map[string][2]string{"self": {"100", "100"}, "bad id": {"x", "200"}, "empty": {"", ""}} {
		if _, err := e.router.AddExclusion(ctx, "a", c[0], c[1], "", "r"); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if _, err := e.router.AddExclusion(ctx, "a", "300", "400", strings.Repeat("x", 501), "r"); err == nil {
		t.Error("oversized reason accepted")
	}

	if err := e.router.RemoveExclusion(ctx, "admin", ex.ID, "r"); err != nil {
		t.Fatal(err)
	}
	if got := e.resolve(fromSource); got != "1002,2001,3001,4001" {
		t.Fatalf("after removal: %s", got)
	}
	if err := e.router.RemoveExclusion(ctx, "admin", ex.ID, "r"); !errors.Is(err, auth.ErrNotFound) {
		t.Fatalf("remove twice: %v", err)
	}
	if n := e.count(`SELECT count(*) FROM audit_logs WHERE action LIKE 'routing.exclusion.%'`); n != 2 {
		t.Fatalf("audit rows = %d", n)
	}
}

func TestListExclusions(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	for _, p := range [][2]string{{"100", "200"}, {"100", "300"}, {"200", "300"}} {
		if _, err := e.router.AddExclusion(ctx, "a", p[0], p[1], "", "r"); err != nil {
			t.Fatal(err)
		}
	}
	page, next, err := e.router.ListExclusions(ctx, auth.ListOptions{Limit: 2}, ExclusionFilter{})
	if err != nil || len(page) != 2 || next == 0 {
		t.Fatalf("page: %v %d %v", page, next, err)
	}
	rest, next2, _ := e.router.ListExclusions(ctx, auth.ListOptions{Limit: 2, AfterID: next}, ExclusionFilter{})
	if len(rest) != 1 || next2 != 0 {
		t.Fatalf("rest: %v %d", rest, next2)
	}
	bySrc, _, _ := e.router.ListExclusions(ctx, auth.ListOptions{Limit: 10}, ExclusionFilter{SourceGuildID: "100"})
	byDst, _, _ := e.router.ListExclusions(ctx, auth.ListOptions{Limit: 10}, ExclusionFilter{DestinationGuildID: "300"})
	desc, _, _ := e.router.ListExclusions(ctx, auth.ListOptions{Limit: 1, Desc: true}, ExclusionFilter{})
	if len(bySrc) != 2 || len(byDst) != 2 || len(desc) != 1 || desc[0].SourceGuildID != "200" {
		t.Fatalf("filters: %d %d %v", len(bySrc), len(byDst), desc)
	}
}

// ---- cache ----

func TestSnapshotIsCachedAndInvalidated(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.resolve(fromSource)
	built := e.router.builds.Load()
	e.resolve(fromSource)
	e.resolve(Source{GuildID: "200", ChannelID: "2001"})
	if e.router.builds.Load() != built {
		t.Fatal("snapshot rebuilt for every message")
	}

	// A change that bypasses invalidation is not seen until the TTL ends...
	if _, err := e.db.Writer.Exec(`UPDATE channels SET status = 'SUSPENDED' WHERE channel_id = '2001'`); err != nil {
		t.Fatal(err)
	}
	if got := e.resolve(fromSource); !strings.Contains(got, "2001") {
		t.Fatal("cache should still hold the old state")
	}
	*e.clock = e.clock.Add(31 * time.Second)
	if got := e.resolve(fromSource); strings.Contains(got, "2001") {
		t.Fatalf("TTL did not refresh the snapshot: %s", got)
	}

	// ...while service changes invalidate immediately.
	suspended := registry.StatusSuspended
	if _, _, err := e.reg.UpdateChannel(ctx, "a", "3001", registry.UpdateChannelInput{Status: &suspended}, "r"); err != nil {
		t.Fatal(err)
	}
	if got := e.resolve(fromSource); got != "1002,4001" {
		t.Fatalf("after suspending through the registry: %s", got)
	}
	recv := false
	if _, _, err := e.reg.UpdateChannel(ctx, "a", "4001", registry.UpdateChannelInput{ReceiveEnabled: &recv}, "r"); err != nil {
		t.Fatal(err)
	}
	if got := e.resolve(fromSource); got != "1002" {
		t.Fatalf("after a settings change: %s", got)
	}
	if _, err := e.reg.DeleteGuild(ctx, "a", "400", "r"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.reg.CreateChannel(ctx, "a", registry.CreateChannelInput{ChannelID: "1003", GuildID: "100", Name: "new"}, "r"); err != nil {
		t.Fatal(err)
	}
	if got := e.resolve(fromSource); got != "1002,1003" {
		t.Fatalf("after delete and create: %s", got)
	}
}

func TestOversizedRoutingSnapshotIsNotRetained(t *testing.T) {
	e := newEnv(t)
	e.router.SetMaxEntries(1)
	e.resolve(fromSource)
	built := e.router.builds.Load()
	e.resolve(fromSource)
	if e.router.builds.Load() != built+1 {
		t.Fatal("snapshot larger than the configured cache bound was retained")
	}
}

func TestSnapshotBuiltAcrossAnInvalidationIsNotKept(t *testing.T) {
	e := newEnv(t)
	// An invalidation arrives while the first snapshot is being built: the
	// snapshot may predate the change, so it must not be cached.
	e.router.afterRead = func() { e.router.Invalidate() }
	e.resolve(fromSource)
	e.router.afterRead = nil
	before := e.router.builds.Load()
	e.resolve(fromSource)
	if e.router.builds.Load() != before+1 {
		t.Fatal("a snapshot that raced with an invalidation was kept")
	}
	e.resolve(fromSource)
	if e.router.builds.Load() != before+1 {
		t.Fatal("clean snapshot not cached")
	}
}

// ---- snapshots in the acceptance transaction ----

func (e *env) accept(guild, channel string, seq uint64, mutate func(m *message.IncomingMessage)) *message.Result {
	e.t.Helper()
	ev := message.CreateEvent{OwnershipGeneration: 1, Message: message.IncomingMessage{
		MessageID: snow(seq), GuildID: guild, ChannelID: channel, Content: "hello",
		Author: message.IncomingAuthor{ID: "42", Username: "alice"}, Timestamp: testNow.Unix(),
	}}
	if mutate != nil {
		mutate(&ev.Message)
	}
	res, err := e.proc.Create(context.Background(), "gw", ev)
	if err != nil {
		e.t.Fatalf("accept: %v", err)
	}
	return res
}

func (e *env) deliveryChannels(globalID string) string {
	e.t.Helper()
	rows, err := e.db.Reader.Query(`SELECT destination_channel_id FROM message_deliveries WHERE global_message_id = ? ORDER BY destination_channel_id`, globalID)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		_ = rows.Scan(&id)
		ids = append(ids, id)
	}
	return strings.Join(ids, ",")
}

func TestAcceptanceSnapshotsDestinationsAsDeliveriesAndJobs(t *testing.T) {
	e := newEnv(t)
	e.exec(`UPDATE channels SET status = 'SUSPENDED' WHERE channel_id = '4001'`)
	res := e.accept("100", "1001", 1, nil)
	if res.Status != message.StatusQueued {
		t.Fatalf("status %s", res.Status)
	}
	if got := e.deliveryChannels(res.GlobalMessageID); got != "1002,2001,3001" {
		t.Fatalf("deliveries: %s", got)
	}
	if e.woken != 1 {
		t.Fatalf("workers woken %d times", e.woken)
	}
	// Every delivery is PENDING and has exactly one CREATE job, ready now.
	if n := e.count(`SELECT count(*) FROM message_deliveries WHERE status = 'PENDING' AND destination_guild_id <> ''`); n != 3 {
		t.Fatalf("pending deliveries = %d", n)
	}
	if n := e.count(`SELECT count(*) FROM delivery_queue q JOIN message_deliveries d ON d.id = q.delivery_id
		WHERE q.operation = 'CREATE' AND q.status = 'PENDING' AND q.next_attempt_at = ? AND q.attempts = 0`, testNow.Unix()); n != 3 {
		t.Fatalf("queue jobs = %d", n)
	}
	if n := e.count(`SELECT count(*) FROM delivery_queue`); n != 3 {
		t.Fatalf("queue rows = %d", n)
	}

	// Resending the source event changes nothing and does not wake workers.
	again := e.accept("100", "1001", 1, nil)
	if !again.Duplicate || again.GlobalMessageID != res.GlobalMessageID || again.Status != message.StatusQueued {
		t.Fatalf("duplicate: %+v", again)
	}
	if e.count(`SELECT count(*) FROM message_deliveries`) != 3 || e.count(`SELECT count(*) FROM delivery_queue`) != 3 || e.woken != 1 {
		t.Fatal("a duplicate event created deliveries or woke workers")
	}
}

func TestMessagesWithNoDestinationsAreStoredButNotQueued(t *testing.T) {
	e := newEnv(t)
	e.exec(`UPDATE channels SET receive_enabled = 0`)
	res := e.accept("100", "1001", 1, nil)
	if res.Status != message.StatusAccepted || res.Duplicate {
		t.Fatalf("result: %+v", res)
	}
	if e.count(`SELECT count(*) FROM messages`) != 1 || e.count(`SELECT count(*) FROM message_deliveries`) != 0 || e.woken != 0 {
		t.Fatal("unexpected rows or wake-ups")
	}
}

func TestContentOptOutsApplyToAcceptedMessages(t *testing.T) {
	e := newEnv(t)
	e.exec(`UPDATE channels SET accept_attachments = 0 WHERE channel_id = '2001'`)
	withFile := e.accept("100", "1001", 1, func(m *message.IncomingMessage) {
		m.Attachments = []message.IncomingAttachment{{ID: "7", Filename: "a.png", ContentType: "image/png", URL: "https://cdn.discordapp.com/a/b/a.png"}}
	})
	textOnly := e.accept("100", "1001", 2, nil)
	if got := e.deliveryChannels(withFile.GlobalMessageID); got != "1002,3001,4001" {
		t.Fatalf("with attachment: %s", got)
	}
	if got := e.deliveryChannels(textOnly.GlobalMessageID); got != "1002,2001,3001,4001" {
		t.Fatalf("text only: %s", got)
	}
}

func TestSnapshotIsStableAndNewChannelsGetNoHistory(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	res := e.accept("100", "1001", 1, nil)
	before := e.deliveryChannels(res.GlobalMessageID)

	// Later changes never rewrite an accepted message's destinations.
	suspended := registry.StatusSuspended
	if _, _, err := e.reg.UpdateChannel(ctx, "a", "2001", registry.UpdateChannelInput{Status: &suspended}, "r"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.router.AddExclusion(ctx, "a", "100", "300", "", "r"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.reg.CreateChannel(ctx, "a", registry.CreateChannelInput{ChannelID: "5001", GuildID: "200", Name: "late"}, "r"); err != nil {
		t.Fatal(err)
	}
	if after := e.deliveryChannels(res.GlobalMessageID); after != before {
		t.Fatalf("snapshot changed: %s -> %s", before, after)
	}
	if n := e.count(`SELECT count(*) FROM message_deliveries WHERE destination_channel_id = '5001'`); n != 0 {
		t.Fatal("a channel registered later received history")
	}
	// New messages do use the new state.
	next := e.accept("100", "1001", 2, nil)
	if got := e.deliveryChannels(next.GlobalMessageID); got != "1002,4001,5001" {
		t.Fatalf("new message: %s", got)
	}
}

func TestDuplicateLogicalDeliveriesAreImpossible(t *testing.T) {
	e := newEnv(t)
	res := e.accept("100", "1001", 1, nil)
	// Even a buggy second routing pass cannot create a second delivery.
	tx, err := e.db.Writer.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	n, err := e.router.OnAccepted(context.Background(), tx, &message.Accepted{
		GlobalID: res.GlobalMessageID,
		Message:  &message.Normalized{GuildID: "100", ChannelID: "1001"},
	})
	if err != nil || n != 0 {
		t.Fatalf("second pass created %d deliveries (%v)", n, err)
	}
	_ = tx.Commit()
	if e.count(`SELECT count(*) FROM message_deliveries`) != 4 || e.count(`SELECT count(*) FROM delivery_queue`) != 4 {
		t.Fatal("duplicate delivery rows exist")
	}
	if _, err := e.db.Writer.Exec(`INSERT INTO message_deliveries (global_message_id, destination_guild_id, destination_channel_id, created_at, updated_at) VALUES (?, '200', '2001', 1, 1)`, res.GlobalMessageID); err == nil {
		t.Fatal("the schema accepted a second delivery for the same destination")
	}
}

func TestDeliveriesKeepAcceptanceOrderPerChannel(t *testing.T) {
	e := newEnv(t)
	const workers, perWorker = 6, 8
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := range perWorker {
				seq := uint64(w*perWorker + i + 1)
				ev := message.CreateEvent{OwnershipGeneration: 1, Message: message.IncomingMessage{
					MessageID: snow(seq), GuildID: "100", ChannelID: "1001", Content: fmt.Sprint("m", seq),
					Author: message.IncomingAuthor{ID: "42", Username: "alice"}, Timestamp: testNow.Unix(),
				}}
				if _, err := e.proc.Create(context.Background(), "gw", ev); err != nil {
					t.Error(err)
				}
			}
		}(w)
	}
	wg.Wait()

	// For every destination, deliveries ordered by ID must list messages in the
	// same order as they were accepted (message rowid).
	for _, ch := range []string{"1002", "2001", "3001", "4001"} {
		rows, err := e.db.Reader.Query(`
			SELECT m.rowid FROM message_deliveries d JOIN messages m ON m.id = d.global_message_id
			WHERE d.destination_channel_id = ? ORDER BY d.id`, ch)
		if err != nil {
			t.Fatal(err)
		}
		var rowids []int
		for rows.Next() {
			var r int
			_ = rows.Scan(&r)
			rowids = append(rowids, r)
		}
		rows.Close()
		if len(rowids) != workers*perWorker || !sort.IntsAreSorted(rowids) {
			t.Fatalf("channel %s: %d deliveries, ordered=%v", ch, len(rowids), sort.IntsAreSorted(rowids))
		}
	}
}
