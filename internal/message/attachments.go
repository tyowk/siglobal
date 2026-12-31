package message

import (
	"net/url"
	"path"
	"strings"
)

const (
	maxAttachments     = 10
	maxAttachmentBytes = 512 << 20
	maxURLLength       = 2048
)

// IncomingAttachment is an attachment as sent by a gateway.
type IncomingAttachment struct {
	ID          string `json:"id"`
	Filename    string `json:"filename"`
	ContentType string `json:"content_type"`
	Size        int64  `json:"size"`
	Width       *int   `json:"width"`
	Height      *int   `json:"height"`
	URL         string `json:"url"`
	ProxyURL    string `json:"proxy_url"`
}

// Attachment is a validated attachment. Only Discord references are stored,
// never media bytes, and Discord links may expire.
type Attachment struct {
	ID          string
	Filename    string
	ContentType string
	Size        int64
	Width       *int
	Height      *int
	URL         string
	ProxyURL    string
}

// discordMediaHosts are the only hosts attachment, avatar, sticker and emoji
// URLs may point to. Exact match: no subdomains.
var discordMediaHosts = map[string]struct{}{
	"cdn.discordapp.com":   {},
	"media.discordapp.net": {},
}

// supportedMediaTypes lists the attachment content types that are forwarded.
var supportedMediaTypes = map[string]struct{}{
	"image/png": {}, "image/jpeg": {}, "image/gif": {}, "image/webp": {}, "image/avif": {}, "image/apng": {},
	"video/mp4": {}, "video/webm": {}, "video/quicktime": {}, "video/ogg": {},
	"audio/mpeg": {}, "audio/ogg": {}, "audio/wav": {}, "audio/x-wav": {}, "audio/webm": {}, "audio/flac": {},
	"audio/mp4": {}, "audio/aac": {}, "audio/opus": {},
	"application/pdf": {}, "text/plain": {},
}

// extensionTypes infers a content type when the gateway did not send one.
var extensionTypes = map[string]string{
	".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".gif": "image/gif", ".webp": "image/webp",
	".avif": "image/avif", ".apng": "image/apng", ".mp4": "video/mp4", ".webm": "video/webm", ".mov": "video/quicktime",
	".mp3": "audio/mpeg", ".ogg": "audio/ogg", ".wav": "audio/wav", ".flac": "audio/flac", ".m4a": "audio/mp4",
	".aac": "audio/aac", ".opus": "audio/opus", ".pdf": "application/pdf", ".txt": "text/plain",
}

// validDiscordURL checks that raw is an https URL on a Discord media host,
// without credentials or a custom port. The query is kept: Discord signs
// attachment URLs with it.
func validDiscordURL(raw string) bool {
	if raw == "" || len(raw) > maxURLLength {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Port() != "" || u.Path == "" || u.Path == "/" || u.Fragment != "" {
		return false
	}
	_, ok := discordMediaHosts[strings.ToLower(u.Hostname())]
	return ok && u.Hostname() == strings.ToLower(u.Hostname())
}

// validWebURL checks that raw is a plain http(s) URL. It is used for links
// inside embeds, which Discord (not this backend) fetches.
func validWebURL(raw string) bool {
	if raw == "" || len(raw) > maxURLLength {
		return false
	}
	u, err := url.Parse(raw)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" && u.User == nil
}

func sanitizeAttachments(in []IncomingAttachment) []Attachment {
	out := make([]Attachment, 0, min(len(in), maxAttachments))
	seen := map[string]struct{}{}
	for _, a := range in {
		if len(out) >= maxAttachments {
			break
		}
		if _, ok := ParseSnowflake(a.ID); !ok {
			continue
		}
		if _, dup := seen[a.ID]; dup {
			continue
		}
		seen[a.ID] = struct{}{}

		name := clampRunes(strings.NewReplacer("/", "_", `\`, "_").Replace(cleanText(a.Filename)), 255)
		if name == "" {
			name = "attachment"
		}
		ct := strings.ToLower(strings.TrimSpace(a.ContentType))
		if i := strings.IndexByte(ct, ';'); i >= 0 {
			ct = strings.TrimSpace(ct[:i])
		}
		if ct == "" {
			ct = extensionTypes[strings.ToLower(path.Ext(name))]
		}
		if _, ok := supportedMediaTypes[ct]; !ok {
			continue
		}
		if a.Size < 0 || a.Size > maxAttachmentBytes || !validDiscordURL(a.URL) {
			continue
		}
		width, height := a.Width, a.Height
		if width == nil || height == nil || *width < 1 || *width > 20000 || *height < 1 || *height > 20000 {
			width, height = nil, nil
		}
		proxy := a.ProxyURL
		if proxy != "" && !validDiscordURL(proxy) {
			proxy = ""
		}
		out = append(out, Attachment{
			ID: a.ID, Filename: name, ContentType: ct, Size: a.Size, Width: width, Height: height,
			URL: a.URL, ProxyURL: proxy,
		})
	}
	return out
}
