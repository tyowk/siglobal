package message

import (
	"regexp"
	"strings"
)

// CustomEmoji is a Discord custom emoji referenced in message text.
type CustomEmoji struct {
	ID       string
	Name     string
	Animated bool
}

var emojiPattern = regexp.MustCompile(`<(a?):([A-Za-z0-9_]{2,32}):([0-9]{1,20})>`)

// ExtractCustomEmojis lists the custom emoji in content, in order. The
// identifier, name and animation flag are kept so the original representation
// (`<:name:id>`) can be used wherever the destination can render it.
func ExtractCustomEmojis(content string) []CustomEmoji {
	var out []CustomEmoji
	for _, m := range emojiPattern.FindAllStringSubmatch(content, -1) {
		out = append(out, CustomEmoji{ID: m[3], Name: m[2], Animated: m[1] == "a"})
	}
	return out
}

// EmojiFallback replaces every custom emoji with its plain-text name
// (`:name:`). Use it for destinations that may not have access to the emoji:
// a custom emoji is never assumed to be available in every guild.
func EmojiFallback(content string) string {
	return emojiPattern.ReplaceAllString(content, ":$2:")
}

// EmojiURL is the Discord CDN image of the emoji.
func EmojiURL(e CustomEmoji) string {
	ext := "png"
	if e.Animated {
		ext = "gif"
	}
	return "https://cdn.discordapp.com/emojis/" + e.ID + "." + ext
}

// HasCustomEmoji reports whether content contains any custom emoji.
func HasCustomEmoji(content string) bool {
	return strings.Contains(content, "<") && emojiPattern.MatchString(content)
}
