package client

import (
	"encoding/json"
	"net/url"
	"path"
	"strings"
	"unicode/utf8"
)

const (
	MaxContentLength = 4000
	MaxAttachments   = 10
	MaxEmbeds        = 10
	MaxStickers      = 3

	maxURLLength        = 2048
	maxAttachmentBytes  = 512 << 20
	maxAttachmentExtent = 20000
)

var mediaHosts = map[string]struct{}{
	"cdn.discordapp.com":   {},
	"media.discordapp.net": {},
}

var supportedMediaTypes = map[string]struct{}{
	"image/png": {}, "image/jpeg": {}, "image/gif": {}, "image/webp": {}, "image/avif": {}, "image/apng": {},
	"video/mp4": {}, "video/webm": {}, "video/quicktime": {}, "video/ogg": {},
	"audio/mpeg": {}, "audio/ogg": {}, "audio/wav": {}, "audio/x-wav": {}, "audio/webm": {}, "audio/flac": {},
	"audio/mp4": {}, "audio/aac": {}, "audio/opus": {},
	"application/pdf": {}, "text/plain": {},
}

var extensionMediaTypes = map[string]string{
	".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".gif": "image/gif", ".webp": "image/webp",
	".avif": "image/avif", ".apng": "image/apng", ".mp4": "video/mp4", ".webm": "video/webm", ".mov": "video/quicktime",
	".mp3": "audio/mpeg", ".ogg": "audio/ogg", ".wav": "audio/wav", ".flac": "audio/flac", ".m4a": "audio/mp4",
	".aac": "audio/aac", ".opus": "audio/opus", ".pdf": "application/pdf", ".txt": "text/plain",
}

func IsDiscordMediaURL(raw string) bool {
	if raw == "" || len(raw) > maxURLLength {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Port() != "" || u.Fragment != "" || u.Path == "" || u.Path == "/" {
		return false
	}
	_, ok := mediaHosts[strings.ToLower(u.Hostname())]
	return ok
}

func isSnowflake(s string) bool {
	if s == "" || len(s) > 20 {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func TruncateContent(content string) string {
	if !utf8.ValidString(content) {
		content = strings.ToValidUTF8(content, "\uFFFD")
	}
	if utf8.RuneCountInString(content) <= MaxContentLength {
		return content
	}
	return string([]rune(content)[:MaxContentLength])
}

func FilterAttachments(attachments []Attachment) []Attachment {
	kept := make([]Attachment, 0, min(len(attachments), MaxAttachments))
	seen := map[string]struct{}{}
	for _, attachment := range attachments {
		if len(kept) >= MaxAttachments {
			break
		}
		if _, duplicate := seen[attachment.ID]; duplicate || !isSnowflake(attachment.ID) {
			continue
		}
		contentType := strings.ToLower(strings.TrimSpace(strings.SplitN(attachment.ContentType, ";", 2)[0]))
		if contentType == "" {
			contentType = extensionMediaTypes[strings.ToLower(path.Ext(attachment.Filename))]
		}
		if _, ok := supportedMediaTypes[contentType]; !ok {
			continue
		}
		if attachment.Size < 0 || attachment.Size > maxAttachmentBytes || !IsDiscordMediaURL(attachment.URL) {
			continue
		}
		seen[attachment.ID] = struct{}{}
		attachment.ContentType = contentType
		attachment.Filename = strings.TrimSpace(strings.NewReplacer("/", "_", `\`, "_").Replace(attachment.Filename))
		if attachment.Filename == "" {
			attachment.Filename = "attachment"
		}
		if attachment.Width == nil || attachment.Height == nil ||
			*attachment.Width < 1 || *attachment.Width > maxAttachmentExtent ||
			*attachment.Height < 1 || *attachment.Height > maxAttachmentExtent {
			attachment.Width, attachment.Height = nil, nil
		}
		if attachment.ProxyURL != "" && !IsDiscordMediaURL(attachment.ProxyURL) {
			attachment.ProxyURL = ""
		}
		kept = append(kept, attachment)
	}
	return kept
}

func FilterStickers(stickers []Sticker) []Sticker {
	kept := make([]Sticker, 0, min(len(stickers), MaxStickers))
	seen := map[string]struct{}{}
	for _, sticker := range stickers {
		if len(kept) >= MaxStickers {
			break
		}
		if _, duplicate := seen[sticker.ID]; duplicate || !isSnowflake(sticker.ID) {
			continue
		}
		if sticker.FormatType < 1 || sticker.FormatType > 4 {
			continue
		}
		seen[sticker.ID] = struct{}{}
		if sticker.URL != "" && !IsDiscordMediaURL(sticker.URL) {
			sticker.URL = ""
		}
		kept = append(kept, sticker)
	}
	return kept
}

func FilterEmbeds(embeds []json.RawMessage) []json.RawMessage {
	kept := make([]json.RawMessage, 0, min(len(embeds), MaxEmbeds))
	for _, embed := range embeds {
		if len(kept) >= MaxEmbeds {
			break
		}
		trimmed := strings.TrimSpace(string(embed))
		if strings.HasPrefix(trimmed, "{") && json.Valid(embed) {
			kept = append(kept, embed)
		}
	}
	return kept
}
