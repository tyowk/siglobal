package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"time"
)

var (
	snowflakePattern    = regexp.MustCompile(`^[0-9]{1,20}$`)
	webhookTokenPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{20,128}$`)
)

// ValidWebhookID reports whether s looks like a Discord snowflake.
func ValidWebhookID(s string) bool { return snowflakePattern.MatchString(s) }

// ValidToken reports whether s has the shape of a Discord webhook token. The
// strict alphabet also guarantees a token can never alter the request path.
func ValidToken(s string) bool { return webhookTokenPattern.MatchString(s) }

// ProbeResult is what Discord said about a webhook. Only the fields the
// backend needs are kept.
type ProbeResult struct {
	StatusCode int
	RetryAfter time.Duration
	// The fields below are set only for a 200 response.
	WebhookID string
	ChannelID string
	GuildID   string
	Type      int
}

// DiscordClient talks to Discord's webhook REST API. URLs contain tokens, so
// they are never logged and never appear in returned errors.
type DiscordClient struct {
	base string
	http *http.Client
}

// NewDiscordClient creates a client. base is e.g. https://discord.com/api/v10.
func NewDiscordClient(base string, timeout time.Duration) *DiscordClient {
	return &DiscordClient{
		base: base,
		http: &http.Client{
			Timeout: timeout,
			// Never follow redirects: they could carry the token elsewhere.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

const maxProbeBody = 64 << 10

// Probe asks Discord for the webhook (GET /webhooks/{id}/{token}). A non-nil
// error means Discord could not be reached; HTTP error statuses are returned in
// the result.
func (c *DiscordClient) Probe(ctx context.Context, webhookID string, token SecretString) (ProbeResult, error) {
	if !ValidWebhookID(webhookID) || !ValidToken(token.Reveal()) {
		return ProbeResult{}, errors.New("invalid webhook credentials")
	}
	u := c.base + "/webhooks/" + webhookID + "/" + token.Reveal()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return ProbeResult{}, errors.New("build discord request")
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "SiGlobal (webhook health check)")

	resp, err := c.http.Do(req)
	if err != nil {
		// *url.Error embeds the URL (and the token): keep only the cause.
		if ue, ok := errors.AsType[*url.Error](err); ok {
			err = ue.Err
		}
		return ProbeResult{}, fmt.Errorf("discord request failed: %w", err)
	}
	defer resp.Body.Close()

	res := ProbeResult{StatusCode: resp.StatusCode}
	if resp.StatusCode == http.StatusTooManyRequests {
		res.RetryAfter = parseRetryAfter(resp.Header.Get("Retry-After"))
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxProbeBody))
	if resp.StatusCode == http.StatusOK {
		var w struct {
			ID        string `json:"id"`
			ChannelID string `json:"channel_id"`
			GuildID   string `json:"guild_id"`
			Type      int    `json:"type"`
		}
		if err := json.Unmarshal(body, &w); err != nil {
			return ProbeResult{}, errors.New("discord returned an unreadable webhook")
		}
		res.WebhookID, res.ChannelID, res.GuildID, res.Type = w.ID, w.ChannelID, w.GuildID, w.Type
	}
	return res, nil
}

// maxRetryAfter is the largest delay representable by time.Duration.
const maxRetryAfter = time.Duration(1<<63 - 1)

func parseRetryAfter(h string) time.Duration {
	f, err := strconv.ParseFloat(h, 64)
	if err != nil || f <= 0 {
		return 0
	}
	if f >= float64(maxRetryAfter)/float64(time.Second) {
		return maxRetryAfter
	}
	return time.Duration(math.Ceil(f * float64(time.Second)))
}
