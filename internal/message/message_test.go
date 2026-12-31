package message

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/database"
	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/registry"
)

var testNow = time.Unix(1_800_000_000, 0)

// snow builds a Discord ID whose embedded time is t.
func snow(t time.Time, seq uint64) string {
	return strconv.FormatUint(uint64(t.UnixMilli()-discordEpochMillis)<<22|seq, 10)
}

func cdn(path string) string {
	return "https://cdn.discordapp.com/attachments/1/2/" + path + "?ex=1&is=2&hm=3"
}

func baseEvent() CreateEvent {
	return CreateEvent{
		OwnershipGeneration: 1,
		Message: IncomingMessage{
			MessageID: snow(testNow, 1), GuildID: "100", ChannelID: "1001",
			Author:    IncomingAuthor{ID: "42", Username: "alice", GlobalName: "Alice A", AvatarURL: "https://cdn.discordapp.com/avatars/42/abc.png"},
			Content:   "Hello global chat!",
			Timestamp: testNow.Unix(),
		},
	}
}

func rejected(t *testing.T, ev CreateEvent, want string) {
	t.Helper()
	_, rj := Validate(ev, testNow)
	if rj == nil {
		t.Fatalf("accepted, want rejection containing %q", want)
	}
	if rj.Code != apierrors.InvalidRequest || !strings.Contains(rj.Message, want) {
		t.Fatalf("rejection = %+v, want %q", rj, want)
	}
}

// ---- ids, emoji ----

func TestGlobalIDsAreTimeOrderedUUIDv7(t *testing.T) {
	seen := map[string]bool{}
	prev := ""
	for i := range 500 {
		id, err := NewGlobalID(testNow.Add(time.Duration(i) * time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		if !ValidGlobalID(id) || id[14] != '7' || !strings.ContainsRune("89ab", rune(id[19])) || seen[id] {
			t.Fatalf("bad id %q", id)
		}
		if prev != "" && id <= prev {
			t.Fatalf("ids are not time ordered: %s then %s", prev, id)
		}
		seen[id], prev = true, id
	}
	for _, bad := range []string{"", "x", strings.ToUpper(prev), prev[:35], strings.Replace(prev, "-", "_", 1)} {
		if ValidGlobalID(bad) {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestSnowflakes(t *testing.T) {
	id := snow(testNow, 5)
	got, ok := SnowflakeTime(id)
	if !ok || !got.Equal(testNow) {
		t.Fatalf("time = %v %v", got, ok)
	}
	for _, bad := range []string{"", "0", "abc", "-1", "123456789012345678901", "99999999999999999999", " 1"} {
		if _, ok := ParseSnowflake(bad); ok {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestCustomEmoji(t *testing.T) {
	c := "hi <:wave:123> and <a:party_1:456> but not <:x:1> or <:bad name:7> or <:ok:abc>"
	got := ExtractCustomEmojis(c)
	want := []CustomEmoji{{ID: "123", Name: "wave"}, {ID: "456", Name: "party_1", Animated: true}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("extract = %v, want %v", got, want)
	}
	if fb := EmojiFallback(c); fb != "hi :wave: and :party_1: but not <:x:1> or <:bad name:7> or <:ok:abc>" {
		t.Fatalf("fallback = %q", fb)
	}
	if EmojiURL(want[0]) != "https://cdn.discordapp.com/emojis/123.png" || EmojiURL(want[1]) != "https://cdn.discordapp.com/emojis/456.gif" {
		t.Fatal("emoji url wrong")
	}
	if !HasCustomEmoji(c) || HasCustomEmoji("plain :wave: text <b>") {
		t.Fatal("HasCustomEmoji wrong")
	}
	// Unicode emoji pass through untouched.
	if EmojiFallback("😀 ok") != "😀 ok" {
		t.Fatal("unicode emoji altered")
	}
}

// ---- validation ----

func TestValidMessageIsPreserved(t *testing.T) {
	ev := baseEvent()
	w, h := 640, 480
	ev.Message.Content = "Look <:wave:123>\n\ttabbed line"
	ev.Message.Attachments = []IncomingAttachment{
		{ID: "7", Filename: "cat.PNG", ContentType: "image/png; charset=binary", Size: 1234, Width: &w, Height: &h, URL: cdn("cat.png"), ProxyURL: "https://media.discordapp.net/attachments/1/2/cat.png"},
		{ID: "8", Filename: "clip.mp4", Size: 99, URL: cdn("clip.mp4")}, // type inferred from the extension
	}
	ev.Message.Embeds = []json.RawMessage{json.RawMessage(`{"title":"T","description":"D","url":"https://example.com/a","color":255,
		"fields":[{"name":"n","value":"v","inline":true}],"footer":{"text":"f"},"unknown_field":"dropped","image":{"url":"https://example.com/i.png","width":10,"height":20}}`)}
	ev.Message.Stickers = []IncomingSticker{{ID: "9", Name: "party", FormatType: 4, URL: "https://media.discordapp.net/stickers/9.gif"}}
	ev.Message.Components = []json.RawMessage{json.RawMessage(`{"type":1}`)}
	ev.Message.Reference = &IncomingReference{MessageID: snow(testNow.Add(-time.Minute), 3), AuthorID: "77"}

	n, rj := Validate(ev, testNow)
	if rj != nil {
		t.Fatal(rj)
	}
	if n.Content != "Look <:wave:123>\n\ttabbed line" || n.Author.Username != "alice" || n.Author.GlobalName != "Alice A" || n.CreatedAt != testNow.Unix() {
		t.Fatalf("normalized: %+v", n)
	}
	if len(n.Attachments) != 2 || n.Attachments[0].ContentType != "image/png" || n.Attachments[1].ContentType != "video/mp4" || *n.Attachments[0].Width != 640 {
		t.Fatalf("attachments: %+v", n.Attachments)
	}
	if len(n.Embeds) != 1 || strings.Contains(n.Embeds[0].JSON, "unknown_field") || !strings.Contains(n.Embeds[0].JSON, `"title":"T"`) {
		t.Fatalf("embeds: %+v", n.Embeds)
	}
	if len(n.Stickers) != 1 || n.Stickers[0].FormatType != 4 || n.ReferenceMessageID != ev.Message.Reference.MessageID {
		t.Fatalf("stickers/reference: %+v", n)
	}
}

func TestValidationRejectsUnusableMessages(t *testing.T) {
	mut := func(f func(m *IncomingMessage)) CreateEvent {
		ev := baseEvent()
		f(&ev.Message)
		return ev
	}
	cases := map[string]struct {
		ev   CreateEvent
		want string
	}{
		"bad message id":   {mut(func(m *IncomingMessage) { m.MessageID = "abc" }), "message_id"},
		"empty guild id":   {mut(func(m *IncomingMessage) { m.GuildID = "" }), "guild_id"},
		"bad channel id":   {mut(func(m *IncomingMessage) { m.ChannelID = "1;DROP" }), "channel_id"},
		"bad author id":    {mut(func(m *IncomingMessage) { m.Author.ID = "x" }), "author.id"},
		"webhook message":  {mut(func(m *IncomingMessage) { m.WebhookID = "555" }), "webhooks"},
		"no timestamp":     {mut(func(m *IncomingMessage) { m.Timestamp = 0 }), "timestamp"},
		"too old":          {mut(func(m *IncomingMessage) { m.Timestamp = testNow.Add(-25 * time.Hour).Unix() }), "window"},
		"from the future":  {mut(func(m *IncomingMessage) { m.Timestamp = testNow.Add(10 * time.Minute).Unix() }), "window"},
		"timestamp vs id":  {mut(func(m *IncomingMessage) { m.Timestamp = testNow.Add(-10 * time.Minute).Unix() }), "does not match"},
		"nothing to send":  {mut(func(m *IncomingMessage) { m.Content = " \n\t " }), "no content"},
		"control-only":     {mut(func(m *IncomingMessage) { m.Content = "\x00\x01\x07" }), "no content"},
		"only a bad embed": {mut(func(m *IncomingMessage) { m.Content = ""; m.Embeds = []json.RawMessage{json.RawMessage(`"text"`)} }), "no content"},
		"only an executable": {mut(func(m *IncomingMessage) {
			m.Content = ""
			m.Attachments = []IncomingAttachment{{ID: "1", Filename: "a.exe", ContentType: "application/x-msdownload", URL: cdn("a.exe")}}
		}), "no content"},
		"only a foreign-host attachment": {mut(func(m *IncomingMessage) {
			m.Content = ""
			m.Attachments = []IncomingAttachment{{ID: "1", Filename: "a.png", ContentType: "image/png", URL: "https://evil.example/a.png"}}
		}), "no content"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) { rejected(t, c.ev, c.want) })
	}
}

func TestValidationRepairsRecoverableProblems(t *testing.T) {
	mut := func(f func(m *IncomingMessage)) CreateEvent {
		ev := baseEvent()
		f(&ev.Message)
		return ev
	}
	cases := map[string]struct {
		ev    CreateEvent
		check func(t *testing.T, n *Normalized)
	}{
		"empty username falls back to the global name": {
			mut(func(m *IncomingMessage) { m.Author.Username = " \u202e " }),
			func(t *testing.T, n *Normalized) {
				if n.Author.Username != "Alice A" {
					t.Fatalf("username = %q", n.Author.Username)
				}
			},
		},
		"no names at all gets a placeholder": {
			mut(func(m *IncomingMessage) { m.Author.Username, m.Author.GlobalName = "", "" }),
			func(t *testing.T, n *Normalized) {
				if n.Author.Username != "Unknown user" {
					t.Fatalf("username = %q", n.Author.Username)
				}
			},
		},
		"long names are truncated": {
			mut(func(m *IncomingMessage) {
				m.Author.Username, m.Author.GlobalName = strings.Repeat("a", 101), strings.Repeat("b", 101)
			}),
			func(t *testing.T, n *Normalized) {
				if len([]rune(n.Author.Username)) != 100 || len([]rune(n.Author.GlobalName)) != 100 {
					t.Fatalf("names = %d/%d runes", len([]rune(n.Author.Username)), len([]rune(n.Author.GlobalName)))
				}
			},
		},
		"foreign avatar is dropped": {
			mut(func(m *IncomingMessage) { m.Author.AvatarURL = "https://evil.example/a.png" }),
			func(t *testing.T, n *Normalized) {
				if n.Author.AvatarURL != "" {
					t.Fatalf("avatar = %q", n.Author.AvatarURL)
				}
			},
		},
		"http avatar is dropped": {
			mut(func(m *IncomingMessage) { m.Author.AvatarURL = "http://cdn.discordapp.com/a.png" }),
			func(t *testing.T, n *Normalized) {
				if n.Author.AvatarURL != "" {
					t.Fatalf("avatar = %q", n.Author.AvatarURL)
				}
			},
		},
		"long content is truncated": {
			mut(func(m *IncomingMessage) { m.Content = strings.Repeat("é", 4001) }),
			func(t *testing.T, n *Normalized) {
				if len([]rune(n.Content)) != maxContentRunes {
					t.Fatalf("content = %d runes", len([]rune(n.Content)))
				}
			},
		},
		"invalid UTF-8 is replaced": {
			mut(func(m *IncomingMessage) { m.Content = "bad \xff bytes" }),
			func(t *testing.T, n *Normalized) {
				if n.Content != "bad \uFFFD bytes" {
					t.Fatalf("content = %q", n.Content)
				}
			},
		},
		"extra stickers are dropped": {
			mut(func(m *IncomingMessage) { m.Stickers = stickers(4) }),
			func(t *testing.T, n *Normalized) {
				if len(n.Stickers) != maxStickers {
					t.Fatalf("stickers = %d", len(n.Stickers))
				}
			},
		},
		"unknown sticker formats and duplicates are dropped": {
			mut(func(m *IncomingMessage) {
				m.Stickers = []IncomingSticker{
					{ID: "1", Name: "ab", FormatType: 9},
					{ID: "2", Name: "cd", FormatType: 1},
					{ID: "2", Name: "ef", FormatType: 1},
				}
			}),
			func(t *testing.T, n *Normalized) {
				if len(n.Stickers) != 1 || n.Stickers[0].ID != "2" || n.Stickers[0].Name != "cd" {
					t.Fatalf("stickers = %+v", n.Stickers)
				}
			},
		},
		"a bad sticker URL is removed but the sticker stays": {
			mut(func(m *IncomingMessage) {
				m.Stickers = []IncomingSticker{{ID: "1", Name: "ab", FormatType: 1, URL: "https://evil.example/s.png"}}
			}),
			func(t *testing.T, n *Normalized) {
				if len(n.Stickers) != 1 || n.Stickers[0].URL != "" {
					t.Fatalf("stickers = %+v", n.Stickers)
				}
			},
		},
		"components are ignored": {
			mut(func(m *IncomingMessage) { m.Components = make([]json.RawMessage, 500) }),
			func(t *testing.T, n *Normalized) {},
		},
		"a malformed reply reference is dropped": {
			mut(func(m *IncomingMessage) { m.Reference = &IncomingReference{MessageID: "x"} }),
			func(t *testing.T, n *Normalized) {
				if n.ReferenceMessageID != "" {
					t.Fatalf("reference = %q", n.ReferenceMessageID)
				}
			},
		},
		"a malformed reply author does not matter": {
			mut(func(m *IncomingMessage) { m.Reference = &IncomingReference{MessageID: "5", AuthorID: "x"} }),
			func(t *testing.T, n *Normalized) {
				if n.ReferenceMessageID != "5" {
					t.Fatalf("reference = %q", n.ReferenceMessageID)
				}
			},
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			n, rj := Validate(c.ev, testNow)
			if rj != nil {
				t.Fatalf("rejected: %v", rj)
			}
			c.check(t, n)
		})
	}
}

func stickers(n int) []IncomingSticker {
	var out []IncomingSticker
	for i := range n {
		out = append(out, IncomingSticker{ID: strconv.Itoa(i + 1), Name: "stick", FormatType: 1})
	}
	return out
}

func TestTextIsCleaned(t *testing.T) {
	ev := baseEvent()
	ev.Message.Author.Username = "  ali\u202Ece\x00\u2066  "
	ev.Message.Author.GlobalName = "\u202eAdmin"
	ev.Message.Content = "a\x00b\x07c\r\nline\ttab"
	n, rj := Validate(ev, testNow)
	if rj != nil {
		t.Fatal(rj)
	}
	if n.Author.Username != "alice" || n.Author.GlobalName != "Admin" {
		t.Fatalf("names not cleaned: %q %q", n.Author.Username, n.Author.GlobalName)
	}
	if n.Content != "abc\r\nline\ttab" {
		t.Fatalf("content = %q", n.Content)
	}
}

func TestMessagesWithOnlyAttachmentsEmbedsOrStickersAreValid(t *testing.T) {
	for name, f := range map[string]func(m *IncomingMessage){
		"attachment": func(m *IncomingMessage) {
			m.Attachments = []IncomingAttachment{{ID: "1", Filename: "a.png", ContentType: "image/png", URL: cdn("a.png")}}
		},
		"embed":   func(m *IncomingMessage) { m.Embeds = []json.RawMessage{json.RawMessage(`{"title":"x"}`)} },
		"sticker": func(m *IncomingMessage) { m.Stickers = stickers(1) },
	} {
		ev := baseEvent()
		ev.Message.Content = ""
		f(&ev.Message)
		if _, rj := Validate(ev, testNow); rj != nil {
			t.Errorf("%s only: %v", name, rj)
		}
	}
}

func TestAttachmentFiltering(t *testing.T) {
	ok := IncomingAttachment{ID: "1", Filename: "a.png", ContentType: "image/png", Size: 10, URL: cdn("a.png")}
	filtered := func(f func(a *IncomingAttachment)) []Attachment {
		a := ok
		f(&a)
		ev := baseEvent()
		ev.Message.Attachments = []IncomingAttachment{a}
		n, rj := Validate(ev, testNow)
		if rj != nil {
			t.Fatalf("message with a filterable attachment was rejected: %v", rj)
		}
		return n.Attachments
	}
	zero, big, one := 0, 30000, 5

	dropped := map[string]func(a *IncomingAttachment){
		"bad id":            func(a *IncomingAttachment) { a.ID = "x" },
		"executable":        func(a *IncomingAttachment) { a.Filename, a.ContentType = "a.exe", "application/x-msdownload" },
		"html":              func(a *IncomingAttachment) { a.Filename, a.ContentType = "a.html", "text/html" },
		"unknown extension": func(a *IncomingAttachment) { a.Filename, a.ContentType = "a.bin", "" },
		"negative size":     func(a *IncomingAttachment) { a.Size = -1 },
		"huge size":         func(a *IncomingAttachment) { a.Size = 1 << 40 },
		"other host":        func(a *IncomingAttachment) { a.URL = "https://evil.example/a.png" },
		"lookalike host":    func(a *IncomingAttachment) { a.URL = "https://cdn.discordapp.com.evil.example/a.png" },
		"userinfo trick":    func(a *IncomingAttachment) { a.URL = "https://cdn.discordapp.com@evil.example/a.png" },
		"http":              func(a *IncomingAttachment) { a.URL = "http://cdn.discordapp.com/a.png" },
		"custom port":       func(a *IncomingAttachment) { a.URL = "https://cdn.discordapp.com:8443/a.png" },
		"no path":           func(a *IncomingAttachment) { a.URL = "https://cdn.discordapp.com/" },
		"file scheme":       func(a *IncomingAttachment) { a.URL = "file:///etc/passwd" },
		"javascript scheme": func(a *IncomingAttachment) { a.URL = "javascript:alert(1)" },
		"private ip":        func(a *IncomingAttachment) { a.URL = "https://127.0.0.1/a.png" },
		"long url":          func(a *IncomingAttachment) { a.URL = cdn(strings.Repeat("a", 2100)) },
	}
	for name, f := range dropped {
		t.Run("dropped/"+name, func(t *testing.T) {
			if got := filtered(f); len(got) != 0 {
				t.Fatalf("attachment kept: %+v", got)
			}
		})
	}

	kept := map[string]struct {
		f     func(a *IncomingAttachment)
		check func(t *testing.T, a Attachment)
	}{
		"path separators are replaced": {
			func(a *IncomingAttachment) { a.Filename = "../a.png" },
			func(t *testing.T, a Attachment) {
				if a.Filename != ".._a.png" {
					t.Fatalf("filename = %q", a.Filename)
				}
			},
		},
		"backslashes are replaced": {
			func(a *IncomingAttachment) { a.Filename = `a\b.png` },
			func(t *testing.T, a Attachment) {
				if a.Filename != "a_b.png" {
					t.Fatalf("filename = %q", a.Filename)
				}
			},
		},
		"an empty filename gets a placeholder": {
			func(a *IncomingAttachment) { a.Filename = "\x00" },
			func(t *testing.T, a Attachment) {
				if a.Filename != "attachment" {
					t.Fatalf("filename = %q", a.Filename)
				}
			},
		},
		"width without height is ignored": {
			func(a *IncomingAttachment) { a.Width = &one },
			func(t *testing.T, a Attachment) {
				if a.Width != nil || a.Height != nil {
					t.Fatalf("dimensions = %v x %v", a.Width, a.Height)
				}
			},
		},
		"zero dimensions are ignored": {
			func(a *IncomingAttachment) { a.Width, a.Height = &zero, &zero },
			func(t *testing.T, a Attachment) {
				if a.Width != nil || a.Height != nil {
					t.Fatalf("dimensions = %v x %v", a.Width, a.Height)
				}
			},
		},
		"giant dimensions are ignored": {
			func(a *IncomingAttachment) { a.Width, a.Height = &big, &big },
			func(t *testing.T, a Attachment) {
				if a.Width != nil || a.Height != nil {
					t.Fatalf("dimensions = %v x %v", a.Width, a.Height)
				}
			},
		},
		"a foreign proxy URL is removed": {
			func(a *IncomingAttachment) { a.ProxyURL = "https://evil.example/p.png" },
			func(t *testing.T, a Attachment) {
				if a.ProxyURL != "" {
					t.Fatalf("proxy = %q", a.ProxyURL)
				}
			},
		},
	}
	for name, c := range kept {
		t.Run("kept/"+name, func(t *testing.T) {
			got := filtered(c.f)
			if len(got) != 1 {
				t.Fatalf("attachment dropped: %+v", got)
			}
			c.check(t, got[0])
		})
	}

	ev := baseEvent()
	for i := range 11 {
		a := ok
		a.ID = strconv.Itoa(i + 1)
		ev.Message.Attachments = append(ev.Message.Attachments, a)
	}
	n, rj := Validate(ev, testNow)
	if rj != nil || len(n.Attachments) != maxAttachments {
		t.Fatalf("eleven attachments: %v, kept %d", rj, len(n.Attachments))
	}
	ev.Message.Attachments = ev.Message.Attachments[:3]
	ev.Message.Attachments[1].ID = "1"
	n, rj = Validate(ev, testNow)
	if rj != nil || len(n.Attachments) != 2 {
		t.Fatalf("duplicate attachment ids: %v, kept %d", rj, len(n.Attachments))
	}

	mixed := baseEvent()
	mixed.Message.Attachments = []IncomingAttachment{
		{ID: "1", Filename: "a.exe", ContentType: "application/x-msdownload", URL: cdn("a.exe")},
		ok,
	}
	mixed.Message.Attachments[1].ID = "2"
	n, rj = Validate(mixed, testNow)
	if rj != nil || len(n.Attachments) != 1 || n.Attachments[0].ID != "2" {
		t.Fatalf("the supported attachment must survive an unsupported one: %v %+v", rj, n)
	}

	for ct := range supportedMediaTypes {
		ev := baseEvent()
		a := ok
		a.ContentType, a.Filename = ct, "file"
		ev.Message.Attachments = []IncomingAttachment{a}
		if n, rj := Validate(ev, testNow); rj != nil || len(n.Attachments) != 1 {
			t.Errorf("%s was not kept: %v", ct, rj)
		}
	}
}

func TestEmbedFiltering(t *testing.T) {
	embedEv := func(raw ...string) CreateEvent {
		ev := baseEvent()
		for _, r := range raw {
			ev.Message.Embeds = append(ev.Message.Embeds, json.RawMessage(r))
		}
		return ev
	}
	long := func(n int) string { return strings.Repeat("a", n) }
	embedsOf := func(t *testing.T, raw ...string) []Embed {
		t.Helper()
		n, rj := Validate(embedEv(raw...), testNow)
		if rj != nil {
			t.Fatalf("message with a filterable embed was rejected: %v", rj)
		}
		return n.Embeds
	}
	decode := func(t *testing.T, e Embed) map[string]any {
		t.Helper()
		var m map[string]any
		if err := json.Unmarshal([]byte(e.JSON), &m); err != nil {
			t.Fatal(err)
		}
		return m
	}

	for name, raw := range map[string]string{
		"not an object":     `"text"`,
		"no content":        `{"type":"rich"}`,
		"only a bad image":  `{"image":{"url":"data:text/html;base64,AAAA"}}`,
		"only a bad footer": `{"footer":{"text":""}}`,
		"embed too large":   `{"description":"` + long(40000) + `"}`,
	} {
		t.Run("dropped/"+name, func(t *testing.T) {
			if got := embedsOf(t, raw); len(got) != 0 {
				t.Fatalf("embed kept: %+v", got)
			}
		})
	}

	t.Run("text is truncated", func(t *testing.T) {
		got := embedsOf(t, `{"title":"`+long(300)+`","description":"`+long(5000)+`"}`)
		m := decode(t, got[0])
		if len(m["title"].(string)) != 256 || len(m["description"].(string)) != 4096 {
			t.Fatalf("title/description lengths = %d/%d", len(m["title"].(string)), len(m["description"].(string)))
		}
	})
	t.Run("total text is kept within the limit", func(t *testing.T) {
		got := embedsOf(t, `{"title":"`+long(256)+`","description":"`+long(4096)+`","footer":{"text":"`+long(2048)+`"}}`)
		var e embedDoc
		if err := json.Unmarshal([]byte(got[0].JSON), &e); err != nil {
			t.Fatal(err)
		}
		if total := embedTextRunes(&e); total > maxEmbedTotalRunes {
			t.Fatalf("embed text = %d runes", total)
		}
	})
	t.Run("bad URLs are removed from an otherwise valid embed", func(t *testing.T) {
		got := embedsOf(t, `{"title":"t","url":"javascript:alert(1)","author":{"name":"a","icon_url":"gopher://x"},
			"thumbnail":{"url":"file:///etc/passwd"},"video":{"url":"ftp://x/y"},"image":{"url":"https://x.example/i.png","width":99999}}`)
		if len(got) != 1 {
			t.Fatalf("embeds = %+v", got)
		}
		m := decode(t, got[0])
		for _, key := range []string{"url", "thumbnail", "video"} {
			if _, present := m[key]; present {
				t.Errorf("%s was kept: %s", key, got[0].JSON)
			}
		}
		if image, ok := m["image"].(map[string]any); !ok || image["width"] != nil {
			t.Errorf("image = %v", m["image"])
		}
		if author := m["author"].(map[string]any); author["icon_url"] != nil {
			t.Errorf("author icon was kept: %v", author)
		}
	})
	t.Run("unusual values are normalized", func(t *testing.T) {
		got := embedsOf(t, `{"type":"exploit","title":"t","timestamp":"yesterday","color":16777216}`)
		m := decode(t, got[0])
		for _, key := range []string{"type", "timestamp", "color"} {
			if _, present := m[key]; present {
				t.Errorf("%s was kept: %s", key, got[0].JSON)
			}
		}
	})
	t.Run("fields", func(t *testing.T) {
		var f []string
		for range 30 {
			f = append(f, `{"name":"n","value":"v"}`)
		}
		f = append(f, `{"name":"","value":"v"}`)
		got := embedsOf(t, `{"fields":[`+strings.Join(f, ",")+`]}`)
		if fields := decode(t, got[0])["fields"].([]any); len(fields) != maxEmbedFields {
			t.Fatalf("fields = %d", len(fields))
		}
		got = embedsOf(t, `{"title":"t","fields":[{"name":"","value":"v"},{"name":"n","value":"`+long(1025)+`"}]}`)
		fields := decode(t, got[0])["fields"].([]any)
		if len(fields) != 1 || len(fields[0].(map[string]any)["value"].(string)) != 1024 {
			t.Fatalf("fields = %v", fields)
		}
	})
	t.Run("only ten embeds are kept", func(t *testing.T) {
		var raws []string
		for range 11 {
			raws = append(raws, `{"title":"t"}`)
		}
		if got := embedsOf(t, raws...); len(got) != maxEmbeds {
			t.Fatalf("embeds = %d", len(got))
		}
	})

	n, rj := Validate(embedEv(`{"type":"rich","title":"t","timestamp":"2024-01-02T03:04:05.123456+00:00","color":0,
		"author":{"name":"\u202ebad","url":"https://example.com","extra":1},"provider":{"name":"p"},
		"video":{"url":"https://v.example/x.mp4","width":1,"height":2},"fields":[{"name":"a","value":"b"}],
		"flags":2,"content_scan_version":0,"onload":"alert(1)"}`), testNow)
	if rj != nil {
		t.Fatal(rj)
	}
	js := n.Embeds[0].JSON
	for _, banned := range []string{"onload", "flags", "content_scan", "extra", "\u202e"} {
		if strings.Contains(js, banned) {
			t.Errorf("embed still contains %q: %s", banned, js)
		}
	}
	var back map[string]any
	if err := json.Unmarshal([]byte(js), &back); err != nil || back["title"] != "t" || back["type"] != "rich" {
		t.Fatalf("canonical embed: %s %v", js, err)
	}
}

// ---- processor ----

type fakeOwnership struct {
	mu    sync.Mutex
	owner map[string]struct {
		gw  string
		gen int64
	}
	expired map[string]bool
}

func (f *fakeOwnership) Validate(_ context.Context, gw, channel string, gen int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.owner[channel]
	switch {
	case !ok || o.gw != gw || o.gen != gen:
		return ErrNotOwner
	case f.expired[channel]:
		return ErrOwnershipExpired
	}
	return nil
}

func (f *fakeOwnership) ValidateTx(ctx context.Context, _ *sql.Tx, gw, channel string, gen int64) error {
	return f.Validate(ctx, gw, channel, gen)
}

type env struct {
	t     *testing.T
	db    *database.DB
	proc  *Processor
	store *Store
	own   *fakeOwnership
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
	own := &fakeOwnership{owner: map[string]struct {
		gw  string
		gen int64
	}{"1001": {"gw1", 1}}, expired: map[string]bool{}}
	p := NewProcessor(db, own, 7*24*time.Hour, zerolog.Nop())
	p.SetClock(func() time.Time { return testNow })
	e := &env{t: t, db: db, proc: p, store: NewStore(db), own: own}
	e.exec(`INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES ('100', 'g', 1, 1)`)
	e.exec(`INSERT INTO channels (channel_id, guild_id, name, registered_at, updated_at) VALUES ('1001', '100', 'c', 1, 1)`)
	return e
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

func (e *env) create(ev CreateEvent) (*Result, error) {
	return e.proc.Create(context.Background(), "gw1", ev)
}

func (e *env) mustCreate(ev CreateEvent) *Result {
	e.t.Helper()
	res, err := e.create(ev)
	if err != nil {
		e.t.Fatalf("create: %v", err)
	}
	return res
}

func wantRejection(t *testing.T, err error, code apierrors.Code) {
	t.Helper()
	var rj *Rejection
	if !errors.As(err, &rj) || rj.Code != code {
		t.Fatalf("got %v, want rejection %s", err, code)
	}
}

func TestActiveBanCacheHonorsInvalidationExpiryAndBound(t *testing.T) {
	e := newEnv(t)
	now := testNow.Unix()
	e.exec(`INSERT INTO user_bans (discord_user_id, reason, moderator_id, created_at, expires_at, status)
		VALUES ('42', 'test', 'admin', ?, NULL, 'ACTIVE')`, now)
	banned, err := e.proc.isBanned(context.Background(), "42", now)
	if err != nil || !banned {
		t.Fatalf("active ban = %v, %v", banned, err)
	}
	e.exec(`UPDATE user_bans SET status = 'REVOKED' WHERE discord_user_id = '42'`)
	e.proc.InvalidateBan("42")
	banned, err = e.proc.isBanned(context.Background(), "42", now)
	if err != nil || banned {
		t.Fatalf("revoked ban = %v, %v", banned, err)
	}

	e.exec(`INSERT INTO user_bans (discord_user_id, reason, moderator_id, created_at, expires_at, status)
		VALUES ('43', 'test', 'admin', ?, ?, 'ACTIVE')`, now, now+1)
	banned, err = e.proc.isBanned(context.Background(), "43", now)
	if err != nil || !banned {
		t.Fatalf("temporary ban = %v, %v", banned, err)
	}
	banned, err = e.proc.isBanned(context.Background(), "43", now+1)
	if err != nil || banned {
		t.Fatalf("expired ban = %v, %v", banned, err)
	}

	e.proc.SetBanCacheMaxEntries(1)
	e.exec(`INSERT INTO user_bans (discord_user_id, reason, moderator_id, created_at, expires_at, status)
		VALUES ('44', 'test', 'admin', ?, NULL, 'ACTIVE')`, now)
	e.exec(`INSERT INTO user_bans (discord_user_id, reason, moderator_id, created_at, expires_at, status)
		VALUES ('45', 'test', 'admin', ?, NULL, 'ACTIVE')`, now)
	if _, err := e.proc.isBanned(context.Background(), "44", now); err != nil {
		t.Fatal(err)
	}
	if _, err := e.proc.isBanned(context.Background(), "45", now); err != nil {
		t.Fatal(err)
	}
	if got := len(e.proc.banCache); got != 1 {
		t.Fatalf("ban cache size = %d, want 1", got)
	}
}

func TestAcceptedMessageIsStoredWithEverythingAttached(t *testing.T) {
	e := newEnv(t)
	ev := baseEvent()
	w, h := 10, 20
	ev.Message.Attachments = []IncomingAttachment{{ID: "7", Filename: "a.png", ContentType: "image/png", Size: 5, Width: &w, Height: &h, URL: cdn("a.png"), ProxyURL: "https://media.discordapp.net/attachments/1/2/a.png"}}
	ev.Message.Embeds = []json.RawMessage{json.RawMessage(`{"title":"T"}`), json.RawMessage(`{"description":"D"}`)}
	ev.Message.Stickers = []IncomingSticker{{ID: "9", Name: "party", FormatType: 4, URL: "https://media.discordapp.net/stickers/9.gif"}, {ID: "10", Name: "plain", FormatType: 1}}
	ev.Message.Reference = &IncomingReference{MessageID: snow(testNow.Add(-time.Minute), 1), AuthorID: "77"}

	res := e.mustCreate(ev)
	if res.Duplicate || res.Status != StatusAccepted || !ValidGlobalID(res.GlobalMessageID) {
		t.Fatalf("result: %+v", res)
	}

	m, err := e.store.Get(context.Background(), res.GlobalMessageID)
	if err != nil {
		t.Fatal(err)
	}
	if m.Content != "Hello global chat!" || m.GuildID != "100" || m.ChannelID != "1001" || m.SourceMessageID != ev.Message.MessageID ||
		m.Author.ID != "42" || m.Author.Username != "alice" || *m.Author.GlobalName != "Alice A" || m.Author.Bot ||
		m.CreatedAt != testNow.Unix() || m.ExpiresAt != testNow.Add(7*24*time.Hour).Unix() || m.DeletionStatus != "NONE" ||
		m.ReferenceMessageID == nil || *m.ReferenceMessageID != ev.Message.Reference.MessageID {
		t.Fatalf("stored: %+v", m)
	}
	if len(m.Attachments) != 1 || m.Attachments[0].URL != cdn("a.png") || *m.Attachments[0].Width != 10 || m.Attachments[0].ProxyURL == "" {
		t.Fatalf("attachments: %+v", m.Attachments)
	}
	if len(m.Embeds) != 2 || !strings.Contains(string(m.Embeds[0]), `"T"`) || !strings.Contains(string(m.Embeds[1]), `"D"`) {
		t.Fatalf("embeds: %s", m.Embeds)
	}
	if len(m.Stickers) != 2 || m.Stickers[0].URL == "" || m.Stickers[1].URL != "" || m.Stickers[0].FormatType != 4 {
		t.Fatalf("stickers: %+v", m.Stickers)
	}
}

func TestDuplicateEventsDoNotCreateSecondMessages(t *testing.T) {
	e := newEnv(t)
	ev := baseEvent()
	first := e.mustCreate(ev)
	again := e.mustCreate(ev)
	if !again.Duplicate || again.GlobalMessageID != first.GlobalMessageID || first.Duplicate {
		t.Fatalf("first %+v again %+v", first, again)
	}
	if n := e.count(`SELECT count(*) FROM messages`); n != 1 {
		t.Fatalf("%d messages", n)
	}

	// After failover the new owner resends the same event: same answer.
	e.own.owner["1001"] = struct {
		gw  string
		gen int64
	}{"gw2", 2}
	res, err := e.proc.Create(context.Background(), "gw2", withGen(ev, 2))
	if err != nil || !res.Duplicate || res.GlobalMessageID != first.GlobalMessageID {
		t.Fatalf("new owner: %+v %v", res, err)
	}
	// ...but the old owner is fenced out even for duplicates.
	_, err = e.proc.Create(context.Background(), "gw1", ev)
	wantRejection(t, err, apierrors.GatewayNotOwner)

	// The same Discord message ID in another guild is a different message.
	e.exec(`INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES ('200', 'g2', 1, 1)`)
	e.exec(`INSERT INTO channels (channel_id, guild_id, name, registered_at, updated_at) VALUES ('2001', '200', 'c2', 1, 1)`)
	e.own.owner["2001"] = struct {
		gw  string
		gen int64
	}{"gw2", 1}
	other := baseEvent()
	other.Message.GuildID, other.Message.ChannelID, other.OwnershipGeneration = "200", "2001", 1
	if res, err := e.proc.Create(context.Background(), "gw2", other); err != nil || res.Duplicate {
		t.Fatalf("other guild: %+v %v", res, err)
	}
}

func TestBuiltInMessageRateLimitAndContentFilter(t *testing.T) {
	e := newEnv(t)
	e.proc.SetPolicy(Policy{
		UserBurst: 1, UserWindow: time.Minute,
		GuildBurst: 10, GuildWindow: time.Minute,
		ChannelBurst: 10, ChannelWindow: time.Minute,
		BlockedTerms: []string{"blocked phrase"},
	}, 8)

	first := baseEvent()
	e.mustCreate(first)
	second := baseEvent()
	second.Message.MessageID = snow(testNow, 2)
	_, err := e.create(second)
	wantRejection(t, err, apierrors.RateLimited)

	filtered := baseEvent()
	filtered.Message.MessageID = snow(testNow, 3)
	filtered.Message.Author.ID = "43"
	filtered.Message.Content = "This has a BLOCKED PHRASE in it"
	_, err = e.create(filtered)
	wantRejection(t, err, apierrors.MessageFiltered)
	if got := e.count(`SELECT count(*) FROM messages`); got != 1 {
		t.Fatalf("stored messages = %d, want only the accepted message", got)
	}
}

func withGen(ev CreateEvent, gen int64) CreateEvent { ev.OwnershipGeneration = gen; return ev }

func TestConcurrentDuplicatesCreateOneMessage(t *testing.T) {
	e := newEnv(t)
	ev := baseEvent()
	var wg sync.WaitGroup
	ids := make(chan string, 16)
	var dups atomic.Int32
	for range 16 {
		wg.Go(func() {
			res, err := e.create(ev)
			if err != nil {
				t.Error(err)
				return
			}
			if res.Duplicate {
				dups.Add(1)
			}
			ids <- res.GlobalMessageID
		})
	}
	wg.Wait()
	close(ids)
	first := ""
	for id := range ids {
		if first == "" {
			first = id
		} else if id != first {
			t.Fatalf("different global IDs for one event: %s %s", first, id)
		}
	}
	if n := e.count(`SELECT count(*) FROM messages`); n != 1 {
		t.Fatalf("%d messages created by concurrent duplicates", n)
	}
	if dups.Load() != 15 {
		t.Fatalf("duplicates = %d, want 15", dups.Load())
	}
}

func TestOwnershipIsEnforced(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	for name, c := range map[string]struct {
		gw  string
		gen int64
	}{"other gateway": {"gw2", 1}, "stale generation": {"gw1", 0}, "invented generation": {"gw1", 9}} {
		_, err := e.proc.Create(ctx, c.gw, withGen(baseEvent(), c.gen))
		if err == nil {
			t.Errorf("%s accepted", name)
			continue
		}
		wantRejection(t, err, apierrors.GatewayNotOwner)
	}
	e.own.expired["1001"] = true
	_, err := e.create(baseEvent())
	wantRejection(t, err, apierrors.OwnershipExpired)
	if n := e.count(`SELECT count(*) FROM messages`); n != 0 {
		t.Fatalf("%d messages stored for fenced-out gateways", n)
	}
}

func TestRegistrationAndSuspensionAreEnforced(t *testing.T) {
	e := newEnv(t)
	ev := baseEvent()

	mismatch := ev
	mismatch.Message.GuildID = "999"
	_, err := e.create(mismatch)
	wantRejection(t, err, apierrors.InvalidRequest)

	e.own.owner["7777"] = struct {
		gw  string
		gen int64
	}{"gw1", 1}
	unreg := ev
	unreg.Message.ChannelID = "7777"
	_, err = e.create(unreg)
	wantRejection(t, err, apierrors.ResourceNotFound)

	e.exec(`UPDATE channels SET status = 'SUSPENDED'`)
	_, err = e.create(ev)
	wantRejection(t, err, apierrors.ChannelSuspended)
	e.exec(`UPDATE channels SET status = 'ACTIVE'`)
	e.exec(`UPDATE guilds SET status = 'SUSPENDED'`)
	_, err = e.create(ev)
	wantRejection(t, err, apierrors.GuildSuspended)
	e.exec(`UPDATE guilds SET status = 'ACTIVE'`)

	// A channel awaiting webhook repair can still send.
	e.exec(`UPDATE channels SET status = 'NEEDS_REPAIR'`)
	if _, err := e.create(ev); err != nil {
		t.Fatalf("NEEDS_REPAIR channel cannot send: %v", err)
	}
}

func TestBannedUsersCannotPublish(t *testing.T) {
	e := newEnv(t)
	past, future := testNow.Add(-time.Hour).Unix(), testNow.Add(time.Hour).Unix()
	ban := func(status string, expires any) {
		e.exec(`DELETE FROM user_bans`)
		revoked := any(nil)
		if status == "REVOKED" {
			revoked = 5
		}
		e.exec(`INSERT INTO user_bans (discord_user_id, reason, moderator_id, created_at, expires_at, revoked_at, status) VALUES ('42', 'r', 'm', 1, ?, ?, ?)`, expires, revoked, status)
		e.proc.InvalidateBan("42")
	}
	next := func() CreateEvent {
		ev := baseEvent()
		ev.Message.MessageID = snow(testNow, uint64(e.count(`SELECT count(*) FROM messages`))+100)
		return ev
	}

	ban("ACTIVE", nil)
	_, err := e.create(next())
	wantRejection(t, err, apierrors.UserBanned)
	ban("ACTIVE", future)
	_, err = e.create(next())
	wantRejection(t, err, apierrors.UserBanned)
	if n := e.count(`SELECT count(*) FROM messages`) + e.count(`SELECT count(*) FROM users`); n != 0 {
		t.Fatal("a banned user's message or profile was stored")
	}
	ban("ACTIVE", past) // expired
	if _, err := e.create(next()); err != nil {
		t.Fatalf("expired ban still blocks: %v", err)
	}
	ban("REVOKED", nil)
	if _, err := e.create(next()); err != nil {
		t.Fatalf("revoked ban still blocks: %v", err)
	}
}

func TestGuildRestrictedUsersCannotPublish(t *testing.T) {
	e := newEnv(t)
	future := testNow.Add(time.Hour).Unix()
	e.exec(`INSERT INTO guild_user_restrictions (discord_user_id, guild_id, actor_id, reason, created_at, expires_at, status)
		VALUES ('42', '100', 'moderator', 'spam', ?, ?, 'ACTIVE')`, testNow.Unix(), future)
	_, err := e.create(baseEvent())
	wantRejection(t, err, apierrors.UserRestricted)

	e.exec(`UPDATE guild_user_restrictions SET expires_at = ?`, testNow.Add(-time.Hour).Unix())
	if _, err := e.create(baseEvent()); err != nil {
		t.Fatalf("expired guild restriction still blocks: %v", err)
	}
}

func TestChannelRestrictedUsersCannotPublish(t *testing.T) {
	e := newEnv(t)
	future := testNow.Add(time.Hour).Unix()
	e.exec(`INSERT INTO channel_user_restrictions (discord_user_id, guild_id, channel_id, actor_id, reason, created_at, expires_at, status)
		VALUES ('42', '100', '1001', 'moderator', 'spam', ?, ?, 'ACTIVE')`, testNow.Unix(), future)
	_, err := e.create(baseEvent())
	wantRejection(t, err, apierrors.UserRestricted)
}

func TestModeratedMessageChangesQueueMappedOperationsAndAudit(t *testing.T) {
	e := newEnv(t)
	res := e.mustCreate(baseEvent())
	e.exec(`
		INSERT INTO message_deliveries (
			global_message_id, destination_guild_id, destination_channel_id, webhook_id,
			webhook_message_id, status, created_at, updated_at
		) VALUES (?, '200', '2001', '3001', '9001', 'DELIVERED', ?, ?)`,
		res.GlobalMessageID, testNow.Unix(), testNow.Unix())

	if err := e.store.ModerateEdit(context.Background(), "moderator", res.GlobalMessageID, "updated", "correction", "req-edit"); err != nil {
		t.Fatal(err)
	}
	if got := e.count(`SELECT count(*) FROM delivery_queue WHERE operation = 'EDIT' AND status = 'PENDING'`); got != 1 {
		t.Fatalf("queued edits = %d, want 1", got)
	}
	if err := e.store.ModerateDelete(context.Background(), "moderator", res.GlobalMessageID, "policy", "req-delete"); err != nil {
		t.Fatal(err)
	}
	if got := e.count(`SELECT count(*) FROM delivery_queue WHERE operation = 'DELETE' AND status = 'PENDING'`); got != 1 {
		t.Fatalf("queued deletes = %d, want 1", got)
	}
	var status, content string
	if err := e.db.Reader.QueryRow(`SELECT deletion_status, content FROM messages WHERE id = ?`, res.GlobalMessageID).Scan(&status, &content); err != nil {
		t.Fatal(err)
	}
	if status != "REQUESTED" || content != "updated" {
		t.Fatalf("message state = %s/%q", status, content)
	}
	if got := e.count(`SELECT count(*) FROM audit_logs WHERE request_id IN ('req-edit', 'req-delete')`); got != 2 {
		t.Fatalf("audit entries = %d, want 2", got)
	}
}

func TestModeratedEditCannotRestoreExpiredContent(t *testing.T) {
	e := newEnv(t)
	res := e.mustCreate(baseEvent())
	e.exec(`UPDATE messages SET content = '', expires_at = ?, content_purged_at = ? WHERE id = ?`,
		testNow.Add(-time.Hour).Unix(), testNow.Unix(), res.GlobalMessageID)

	if err := e.store.ModerateEdit(context.Background(), "moderator", res.GlobalMessageID, "restored private text", "late edit", "req-expired-edit"); err == nil {
		t.Fatal("expected an expired message edit to be rejected")
	}
	var content string
	if err := e.db.Reader.QueryRow(`SELECT content FROM messages WHERE id = ?`, res.GlobalMessageID).Scan(&content); err != nil {
		t.Fatal(err)
	}
	if content != "" {
		t.Fatalf("expired content was restored: %q", content)
	}
	if got := e.count(`SELECT count(*) FROM delivery_queue WHERE operation = 'EDIT'`); got != 0 {
		t.Fatalf("expired message queued %d edit jobs", got)
	}
}

func TestDeleteCancelsAnUnsentCreate(t *testing.T) {
	e := newEnv(t)
	res := e.mustCreate(baseEvent())
	e.exec(`
		INSERT INTO message_deliveries (global_message_id, destination_guild_id, destination_channel_id, status, created_at, updated_at)
		VALUES (?, '200', '2001', 'PENDING', ?, ?)`, res.GlobalMessageID, testNow.Unix(), testNow.Unix())
	e.exec(`
		INSERT INTO delivery_queue (delivery_id, operation, status, next_attempt_at, created_at, updated_at)
		VALUES (1, 'CREATE', 'PENDING', ?, ?, ?)`, testNow.Unix(), testNow.Unix(), testNow.Unix())
	if err := e.store.ModerateDelete(context.Background(), "moderator", res.GlobalMessageID, "", "req-delete"); err != nil {
		t.Fatal(err)
	}
	if got := e.count(`SELECT count(*) FROM delivery_queue WHERE operation = 'CREATE' AND status = 'CANCELLED'`); got != 1 {
		t.Fatalf("cancelled creates = %d, want 1", got)
	}
	if got := e.count(`SELECT count(*) FROM delivery_queue WHERE operation = 'DELETE'`); got != 0 {
		t.Fatalf("delete jobs = %d, want none for an unsent message", got)
	}
	var status string
	if err := e.db.Reader.QueryRow(`SELECT deletion_status FROM messages WHERE id = ?`, res.GlobalMessageID).Scan(&status); err != nil || status != "DELETED" {
		t.Fatalf("message deletion status = %q, err=%v", status, err)
	}
}

func TestOurOwnWebhookMessagesAreNeverForwarded(t *testing.T) {
	e := newEnv(t)
	e.exec(`INSERT INTO webhooks (webhook_id, guild_id, channel_id, encrypted_token, created_at) VALUES ('555', '100', '1001', x'00', 1)`)
	ev := baseEvent()
	ev.Message.Author.ID = "555" // a webhook's messages are authored by the webhook's ID
	ev.Message.Author.Bot = true
	_, err := e.create(ev)
	wantRejection(t, err, apierrors.InvalidRequest)

	ev = baseEvent()
	ev.Message.WebhookID = "123"
	_, err = e.create(ev)
	wantRejection(t, err, apierrors.InvalidRequest)
	if n := e.count(`SELECT count(*) FROM messages`); n != 0 {
		t.Fatal("webhook message stored")
	}
}

func TestAuthorProfileIsKeptCurrent(t *testing.T) {
	e := newEnv(t)
	e.mustCreate(baseEvent())
	second := baseEvent()
	second.Message.MessageID = snow(testNow, 2)
	second.Message.Author.Username = "alice2"
	second.Message.Author.GlobalName = ""
	second.Message.Author.Bot = true
	e.mustCreate(second)

	if n := e.count(`SELECT count(*) FROM users`); n != 1 {
		t.Fatalf("one identity per Discord user, got %d rows", n)
	}
	var name string
	var global, avatar *string
	var bot int
	if err := e.db.Reader.QueryRow(`SELECT username, global_name, avatar_url, bot FROM users WHERE discord_user_id = '42'`).Scan(&name, &global, &avatar, &bot); err != nil {
		t.Fatal(err)
	}
	if name != "alice2" || global != nil || bot != 1 {
		t.Fatalf("profile: %q %v %d", name, global, bot)
	}
}

func TestHooksChecksAndAtomicity(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()

	// Checks run after the built-in rules; the first rejection wins.
	var order []string
	e.proc.Checks = []Check{
		func(context.Context, *Normalized) *Rejection { order = append(order, "a"); return nil },
		func(_ context.Context, n *Normalized) *Rejection {
			order = append(order, "b")
			if strings.Contains(n.Content, "forbidden") {
				return rejectCode(apierrors.Forbidden, "blocked by policy")
			}
			return nil
		},
		func(context.Context, *Normalized) *Rejection { order = append(order, "c"); return nil },
	}
	bad := baseEvent()
	bad.Message.Content = "forbidden words"
	_, err := e.proc.Create(ctx, "gw1", bad)
	wantRejection(t, err, apierrors.Forbidden)
	if strings.Join(order, "") != "ab" {
		t.Fatalf("checks ran %v", order)
	}
	e.proc.Checks = nil

	// A hook failure rolls back the message, its children and the user.
	e.proc.OnAccepted = func(ctx context.Context, tx *sql.Tx, a *Accepted) (int, error) {
		return 0, errors.New("routing failed")
	}
	ev := baseEvent()
	ev.Message.Stickers = stickers(1)
	if _, err := e.proc.Create(ctx, "gw1", ev); err == nil {
		t.Fatal("hook error was swallowed")
	}
	for _, table := range []string{"messages", "message_stickers", "users"} {
		if n := e.count(`SELECT count(*) FROM ` + table); n != 0 {
			t.Fatalf("%s has %d rows after a failed acceptance", table, n)
		}
	}

	// A hook that creates deliveries makes the status QUEUED and wakes workers,
	// and the deliveries commit with the message.
	woken := 0
	e.proc.Wake = func() { woken++ }
	e.proc.OnAccepted = func(ctx context.Context, tx *sql.Tx, a *Accepted) (int, error) {
		_, err := tx.ExecContext(ctx, `INSERT INTO message_deliveries (global_message_id, destination_guild_id, destination_channel_id, created_at, updated_at) VALUES (?, '200', '2001', 1, 1)`, a.GlobalID)
		return 1, err
	}
	res := e.mustCreate(ev)
	if res.Status != StatusQueued || woken != 1 {
		t.Fatalf("result %+v woken %d", res, woken)
	}
	again := e.mustCreate(ev)
	if again.Status != StatusQueued || !again.Duplicate || woken != 1 {
		t.Fatalf("duplicate: %+v woken %d", again, woken)
	}
	if n := e.count(`SELECT count(*) FROM message_deliveries`); n != 1 {
		t.Fatalf("deliveries = %d", n)
	}
}

func TestStoreListFiltersScopeAndPagination(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.exec(`INSERT INTO guilds (guild_id, name, created_at, updated_at) VALUES ('200', 'g2', 1, 1)`)
	e.exec(`INSERT INTO channels (channel_id, guild_id, name, registered_at, updated_at) VALUES ('2001', '200', 'c2', 1, 1)`)
	e.own.owner["2001"] = struct {
		gw  string
		gen int64
	}{"gw1", 1}

	for i := range 4 {
		ev := baseEvent()
		ev.Message.MessageID = snow(testNow, uint64(10+i))
		e.mustCreate(ev)
	}
	for i := range 2 {
		ev := baseEvent()
		ev.Message.GuildID, ev.Message.ChannelID = "200", "2001"
		ev.Message.MessageID = snow(testNow, uint64(50+i))
		ev.Message.Author.ID = "43"
		ev.Message.Embeds = []json.RawMessage{json.RawMessage(`{"title":"x"}`)}
		e.mustCreate(ev)
	}

	all, next, err := e.store.List(ctx, auth.ListOptions{Limit: 4}, registry.Scope{}, Filter{})
	if err != nil || len(all) != 4 || next == 0 {
		t.Fatalf("page 1: %d %d %v", len(all), next, err)
	}
	rest, next2, _ := e.store.List(ctx, auth.ListOptions{Limit: 4, AfterID: next}, registry.Scope{}, Filter{})
	if len(rest) != 2 || next2 != 0 || len(rest[0].Embeds) != 1 || rest[0].GuildID != "200" {
		t.Fatalf("page 2: %+v %d", rest, next2)
	}
	desc, _, _ := e.store.List(ctx, auth.ListOptions{Limit: 1, Desc: true}, registry.Scope{}, Filter{})
	if len(desc) != 1 || desc[0].GuildID != "200" {
		t.Fatalf("desc: %+v", desc)
	}
	g200, _, _ := e.store.List(ctx, auth.ListOptions{Limit: 10}, registry.Scope{}, Filter{GuildID: "200"})
	byAuthor, _, _ := e.store.List(ctx, auth.ListOptions{Limit: 10}, registry.Scope{}, Filter{AuthorID: "42"})
	if len(g200) != 2 || len(byAuthor) != 4 {
		t.Fatalf("filters: %d %d", len(g200), len(byAuthor))
	}
	scoped, _, _ := e.store.List(ctx, auth.ListOptions{Limit: 10}, registry.Scope{Restricted: true, GuildIDs: []string{"100"}}, Filter{GuildID: "200"})
	if len(scoped) != 0 {
		t.Fatal("filter escaped the scope")
	}
	none, _, _ := e.store.List(ctx, auth.ListOptions{Limit: 10}, registry.Scope{Restricted: true}, Filter{})
	if len(none) != 0 {
		t.Fatal("empty scope returned messages")
	}
	if _, err := e.store.Get(ctx, "00000000-0000-7000-8000-000000000000"); !errors.Is(err, auth.ErrNotFound) {
		t.Fatalf("missing message: %v", err)
	}
}
