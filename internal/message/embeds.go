package message

import (
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	maxEmbeds          = 10
	maxEmbedFields     = 25
	maxEmbedTotalRunes = 6000
	maxEmbedColor      = 0xFFFFFF
	maxEmbedDimension  = 20000
	maxEmbedBytes      = 32 << 10
)

type embedMedia struct {
	URL      string `json:"url,omitempty"`
	ProxyURL string `json:"proxy_url,omitempty"`
	Width    int    `json:"width,omitempty"`
	Height   int    `json:"height,omitempty"`
}

type embedFooter struct {
	Text         string `json:"text"`
	IconURL      string `json:"icon_url,omitempty"`
	ProxyIconURL string `json:"proxy_icon_url,omitempty"`
}

type embedAuthor struct {
	Name         string `json:"name"`
	URL          string `json:"url,omitempty"`
	IconURL      string `json:"icon_url,omitempty"`
	ProxyIconURL string `json:"proxy_icon_url,omitempty"`
}

type embedField struct {
	Name   string `json:"name"`
	Value  string `json:"value"`
	Inline bool   `json:"inline,omitempty"`
}

type embedProvider struct {
	Name string `json:"name,omitempty"`
	URL  string `json:"url,omitempty"`
}

// embedDoc lists every embed field that is kept. Decoding into it drops all
// other fields, so only known, validated data is stored and forwarded.
type embedDoc struct {
	Type        string         `json:"type,omitempty"`
	Title       string         `json:"title,omitempty"`
	Description string         `json:"description,omitempty"`
	URL         string         `json:"url,omitempty"`
	Timestamp   string         `json:"timestamp,omitempty"`
	Color       *int           `json:"color,omitempty"`
	Footer      *embedFooter   `json:"footer,omitempty"`
	Image       *embedMedia    `json:"image,omitempty"`
	Thumbnail   *embedMedia    `json:"thumbnail,omitempty"`
	Video       *embedMedia    `json:"video,omitempty"`
	Provider    *embedProvider `json:"provider,omitempty"`
	Author      *embedAuthor   `json:"author,omitempty"`
	Fields      []embedField   `json:"fields,omitempty"`
}

// Embed is a validated, canonical embed ready to store.
type Embed struct {
	Index int
	JSON  string
}

var embedTypes = map[string]struct{}{"rich": {}, "image": {}, "video": {}, "gifv": {}, "article": {}, "link": {}}

func sanitizeEmbeds(raw []json.RawMessage) []Embed {
	out := make([]Embed, 0, min(len(raw), maxEmbeds))
	for _, r := range raw {
		if len(out) >= maxEmbeds {
			break
		}
		if len(r) > maxEmbedBytes {
			continue
		}
		var e embedDoc
		if err := json.Unmarshal(r, &e); err != nil {
			continue
		}
		cleanEmbed(&e)
		if !embedHasContent(&e) {
			continue
		}
		b, err := json.Marshal(e)
		if err != nil {
			continue
		}
		out = append(out, Embed{Index: len(out), JSON: string(b)})
	}
	return out
}

func clampRunes(s string, limit int) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
	}
	if utf8.RuneCountInString(s) <= limit {
		return s
	}
	return string([]rune(s)[:limit])
}

func webURLOrEmpty(raw string) string {
	if validWebURL(raw) {
		return raw
	}
	return ""
}

func cleanMedia(m *embedMedia) *embedMedia {
	if m == nil {
		return nil
	}
	m.URL = webURLOrEmpty(m.URL)
	if m.URL == "" {
		return nil
	}
	m.ProxyURL = webURLOrEmpty(m.ProxyURL)
	if m.Width < 0 || m.Height < 0 || m.Width > maxEmbedDimension || m.Height > maxEmbedDimension {
		m.Width, m.Height = 0, 0
	}
	return m
}

func cleanEmbed(e *embedDoc) {
	if _, ok := embedTypes[e.Type]; !ok {
		e.Type = ""
	}
	e.Title = clampRunes(e.Title, 256)
	e.Description = clampRunes(e.Description, 4096)
	e.URL = webURLOrEmpty(e.URL)
	if e.Timestamp != "" {
		if _, err := time.Parse(time.RFC3339Nano, e.Timestamp); err != nil {
			e.Timestamp = ""
		}
	}
	if e.Color != nil && (*e.Color < 0 || *e.Color > maxEmbedColor) {
		e.Color = nil
	}
	if e.Footer != nil {
		e.Footer.Text = clampRunes(e.Footer.Text, 2048)
		e.Footer.IconURL = webURLOrEmpty(e.Footer.IconURL)
		e.Footer.ProxyIconURL = webURLOrEmpty(e.Footer.ProxyIconURL)
		if e.Footer.Text == "" {
			e.Footer = nil
		}
	}
	if e.Author != nil {
		e.Author.Name = clampRunes(cleanText(e.Author.Name), 256)
		e.Author.URL = webURLOrEmpty(e.Author.URL)
		e.Author.IconURL = webURLOrEmpty(e.Author.IconURL)
		e.Author.ProxyIconURL = webURLOrEmpty(e.Author.ProxyIconURL)
		if e.Author.Name == "" {
			e.Author = nil
		}
	}
	if e.Provider != nil {
		e.Provider.Name = clampRunes(e.Provider.Name, 256)
		e.Provider.URL = webURLOrEmpty(e.Provider.URL)
		if e.Provider.Name == "" && e.Provider.URL == "" {
			e.Provider = nil
		}
	}
	e.Image = cleanMedia(e.Image)
	e.Thumbnail = cleanMedia(e.Thumbnail)
	e.Video = cleanMedia(e.Video)

	fields := make([]embedField, 0, min(len(e.Fields), maxEmbedFields))
	for _, f := range e.Fields {
		if len(fields) >= maxEmbedFields {
			break
		}
		f.Name = clampRunes(f.Name, 256)
		f.Value = clampRunes(f.Value, 1024)
		if f.Name == "" || f.Value == "" {
			continue
		}
		fields = append(fields, f)
	}
	e.Fields = fields

	total := embedTextRunes(e)
	for total > maxEmbedTotalRunes && len(e.Fields) > 0 {
		last := e.Fields[len(e.Fields)-1]
		total -= utf8.RuneCountInString(last.Name) + utf8.RuneCountInString(last.Value)
		e.Fields = e.Fields[:len(e.Fields)-1]
	}
	if excess := total - maxEmbedTotalRunes; excess > 0 {
		keep := utf8.RuneCountInString(e.Description) - excess
		if keep <= 0 {
			e.Description = ""
		} else {
			e.Description = clampRunes(e.Description, keep)
		}
	}
}

func embedTextRunes(e *embedDoc) int {
	total := utf8.RuneCountInString(e.Title) + utf8.RuneCountInString(e.Description)
	if e.Footer != nil {
		total += utf8.RuneCountInString(e.Footer.Text)
	}
	if e.Author != nil {
		total += utf8.RuneCountInString(e.Author.Name)
	}
	if e.Provider != nil {
		total += utf8.RuneCountInString(e.Provider.Name)
	}
	for _, f := range e.Fields {
		total += utf8.RuneCountInString(f.Name) + utf8.RuneCountInString(f.Value)
	}
	return total
}

func embedHasContent(e *embedDoc) bool {
	return e.Title != "" || e.Description != "" || len(e.Fields) > 0 || e.Footer != nil ||
		e.Author != nil || e.Image != nil || e.Thumbnail != nil || e.Video != nil
}
