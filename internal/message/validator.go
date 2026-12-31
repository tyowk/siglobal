package message

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode"

	apierrors "github.com/tyowk/siglobal/internal/errors"
)

const (
	maxContentRunes = 4000
	maxStickers     = 3
	maxNameRunes    = 100

	// maxEventAge and maxEventSkew bound the accepted message timestamp.
	maxEventAge  = 24 * time.Hour
	maxEventSkew = 5 * time.Minute
	// snowflakeTolerance is how far a message's timestamp may differ from the
	// time encoded in its own Discord ID.
	snowflakeTolerance = 2 * time.Minute
)

// Rejection is a message refused with a client-safe code and message.
type Rejection struct {
	Code    apierrors.Code
	Message string
}

func (r *Rejection) Error() string { return r.Message }

func reject(format string, args ...any) *Rejection {
	return &Rejection{Code: apierrors.InvalidRequest, Message: fmt.Sprintf(format, args...)}
}

// CreateEvent is the data of a message_create packet.
type CreateEvent struct {
	OwnershipGeneration int64           `json:"ownership_generation"`
	Message             IncomingMessage `json:"message"`
}

// IncomingMessage is a message as sent by a gateway. Unknown fields are
// ignored.
type IncomingMessage struct {
	MessageID   string               `json:"message_id"`
	GuildID     string               `json:"guild_id"`
	ChannelID   string               `json:"channel_id"`
	WebhookID   string               `json:"webhook_id"`
	Author      IncomingAuthor       `json:"author"`
	Content     string               `json:"content"`
	Attachments []IncomingAttachment `json:"attachments"`
	Embeds      []json.RawMessage    `json:"embeds"`
	Stickers    []IncomingSticker    `json:"stickers"`
	Components  []json.RawMessage    `json:"components"`
	Reference   *IncomingReference   `json:"reference"`
	Timestamp   int64                `json:"timestamp"`
}

// IncomingAuthor is the author as reported by the gateway from the Discord
// event.
type IncomingAuthor struct {
	ID         string `json:"id"`
	Username   string `json:"username"`
	GlobalName string `json:"global_name"`
	AvatarURL  string `json:"avatar_url"`
	Bot        bool   `json:"bot"`
}

// IncomingSticker is a sticker as sent by a gateway.
type IncomingSticker struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	FormatType int    `json:"format_type"`
	URL        string `json:"url"`
}

// Author is a validated author identity.
type Author struct {
	ID         string
	Username   string
	GlobalName string
	AvatarURL  string
	Bot        bool
}

// Sticker is a validated sticker.
type Sticker struct {
	ID         string
	Name       string
	FormatType int
	URL        string
}

// Normalized is a validated message in canonical form.
type Normalized struct {
	SourceMessageID    string
	GuildID            string
	ChannelID          string
	Author             Author
	Content            string
	Attachments        []Attachment
	Embeds             []Embed
	Stickers           []Sticker
	ReferenceMessageID string
	CreatedAt          int64
}

// cleanText removes control characters and bidirectional overrides, which can
// be used to disguise names and file names, and trims the result.
func cleanText(s string) string {
	return strings.TrimSpace(strings.Map(func(r rune) rune {
		switch {
		case unicode.IsControl(r):
			return -1
		case r >= 0x202A && r <= 0x202E, r >= 0x2066 && r <= 0x2069:
			return -1
		}
		return r
	}, s))
}

// cleanContent keeps line breaks and tabs but drops other control characters.
func cleanContent(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' || r == '\t' {
			return r
		}
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, s)
}

// Validate normalizes a message_create event without touching the database.
// Problems that only affect part of a message are repaired: unsupported or
// malformed attachments, embeds and stickers are dropped, over-long text is
// truncated and bad URLs are removed. A message is rejected only when it cannot
// be attributed or trusted (invalid IDs, webhook authors, an implausible
// timestamp) or when nothing forwardable remains. Ownership, registration and
// bans are checked by the processor.
func Validate(ev CreateEvent, now time.Time) (*Normalized, *Rejection) {
	m := ev.Message
	for _, f := range []struct{ name, v string }{
		{"message_id", m.MessageID}, {"guild_id", m.GuildID}, {"channel_id", m.ChannelID}, {"author.id", m.Author.ID},
	} {
		if _, ok := ParseSnowflake(f.v); !ok {
			return nil, reject("%s must be a numeric Discord ID", f.name)
		}
	}
	// Messages posted by webhooks, including this network's own deliveries,
	// are never forwarded. Without this a delivered message would be sent
	// straight back into the network.
	if m.WebhookID != "" {
		return nil, reject("messages sent by webhooks are not forwarded")
	}

	if m.Timestamp <= 0 {
		return nil, reject("timestamp is required")
	}
	ts := time.Unix(m.Timestamp, 0)
	if now.Sub(ts) > maxEventAge || ts.Sub(now) > maxEventSkew {
		return nil, reject("timestamp is outside the accepted window")
	}
	if st, _ := SnowflakeTime(m.MessageID); ts.Sub(st) > snowflakeTolerance || st.Sub(ts) > snowflakeTolerance {
		return nil, reject("timestamp does not match message_id")
	}

	content := clampRunes(cleanContent(m.Content), maxContentRunes)
	attachments := sanitizeAttachments(m.Attachments)
	embeds := sanitizeEmbeds(m.Embeds)
	stickers := sanitizeStickers(m.Stickers)

	if strings.TrimSpace(content) == "" && len(attachments) == 0 && len(embeds) == 0 && len(stickers) == 0 {
		return nil, reject("message has no content that can be forwarded")
	}
	return &Normalized{
		SourceMessageID: m.MessageID, GuildID: m.GuildID, ChannelID: m.ChannelID, Author: sanitizeAuthor(m.Author),
		Content: content, Attachments: attachments, Embeds: embeds, Stickers: stickers,
		ReferenceMessageID: sanitizeReference(m.Reference), CreatedAt: m.Timestamp,
	}, nil
}

func sanitizeAuthor(a IncomingAuthor) Author {
	global := clampRunes(cleanText(a.GlobalName), maxNameRunes)
	name := clampRunes(cleanText(a.Username), maxNameRunes)
	if name == "" {
		name = global
	}
	if name == "" {
		name = "Unknown user"
	}
	avatar := a.AvatarURL
	if avatar != "" && !validDiscordURL(avatar) {
		avatar = ""
	}
	return Author{ID: a.ID, Username: name, GlobalName: global, AvatarURL: avatar, Bot: a.Bot}
}

// stickerFormats are Discord's sticker format types: PNG, APNG, Lottie, GIF.
var stickerFormats = map[int]struct{}{1: {}, 2: {}, 3: {}, 4: {}}

func sanitizeStickers(in []IncomingSticker) []Sticker {
	out := make([]Sticker, 0, min(len(in), maxStickers))
	seen := map[string]struct{}{}
	for _, s := range in {
		if len(out) >= maxStickers {
			break
		}
		if _, ok := ParseSnowflake(s.ID); !ok {
			continue
		}
		if _, dup := seen[s.ID]; dup {
			continue
		}
		seen[s.ID] = struct{}{}
		name := clampRunes(cleanText(s.Name), 30)
		if name == "" {
			name = "sticker"
		}
		if _, ok := stickerFormats[s.FormatType]; !ok {
			continue
		}
		url := s.URL
		if url != "" && !validDiscordURL(url) {
			url = ""
		}
		out = append(out, Sticker{ID: s.ID, Name: name, FormatType: s.FormatType, URL: url})
	}
	return out
}
