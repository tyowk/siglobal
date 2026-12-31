package delivery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/tyowk/siglobal/internal/webhook"
)

const maxDiscordResponse = 1 << 20

// Response is a safely parsed Discord webhook execution result.
type Response struct {
	StatusCode int
	MessageID  string
	RetryAfter time.Duration
}

// Payload is a Discord webhook message. AllowedMentions is always empty for
// network broadcasts to prevent mentions from pinging unrelated guilds.
type Payload struct {
	Username        string            `json:"username,omitempty"`
	AvatarURL       string            `json:"avatar_url,omitempty"`
	Content         string            `json:"content,omitempty"`
	Embeds          []json.RawMessage `json:"embeds,omitempty"`
	Components      []any             `json:"components,omitempty"`
	Flags           int               `json:"flags,omitempty"`
	AllowedMentions map[string][]any  `json:"allowed_mentions"`
}

// Executor performs a single webhook execution. Network errors are ambiguous:
// Discord may have accepted the request before the connection failed.
type Executor interface {
	Execute(context.Context, *webhook.Selected, Payload) (Response, error)
	Modify(context.Context, *webhook.Selected, string, string, Payload) (Response, error)
}

// HTTPExecutor sends JSON messages to Discord's webhook endpoint.
type HTTPExecutor struct {
	base string
	http *http.Client
}

// NewHTTPExecutor creates an executor that never follows redirects, because
// webhook tokens are included in request paths.
func NewHTTPExecutor(base string, timeout time.Duration) *HTTPExecutor {
	return &HTTPExecutor{
		base: strings.TrimRight(base, "/"),
		http: &http.Client{
			Timeout: timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

func (e *HTTPExecutor) Execute(ctx context.Context, selected *webhook.Selected, msg Payload) (Response, error) {
	return e.request(ctx, selected, http.MethodPost, "", msg, true)
}

// Modify edits or deletes a message through the webhook that originally
// created it. The operation must be EDIT or DELETE.
func (e *HTTPExecutor) Modify(ctx context.Context, selected *webhook.Selected, operation, messageID string, msg Payload) (Response, error) {
	method := ""
	switch operation {
	case "EDIT":
		method = http.MethodPatch
	case "DELETE":
		method = http.MethodDelete
	default:
		return Response{}, errors.New("invalid webhook message operation")
	}
	if !webhook.ValidWebhookID(messageID) {
		return Response{}, errors.New("invalid webhook message ID")
	}
	return e.request(ctx, selected, method, messageID, msg, false)
}

func (e *HTTPExecutor) request(ctx context.Context, selected *webhook.Selected, method, messageID string, msg Payload, wait bool) (Response, error) {
	if selected == nil || !webhook.ValidWebhookID(selected.WebhookID) || !webhook.ValidToken(selected.Token.Reveal()) {
		return Response{}, errors.New("invalid webhook selection")
	}
	endpoint := e.base + "/webhooks/" + selected.WebhookID + "/" + selected.Token.Reveal()
	if messageID != "" {
		endpoint += "/messages/" + messageID
	} else if wait {
		endpoint += "?wait=true"
	}
	var body io.Reader
	if method != http.MethodDelete {
		data, err := json.Marshal(msg)
		if err != nil {
			return Response{}, fmt.Errorf("encode discord message: %w", err)
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return Response{}, errors.New("build discord webhook message request")
	}
	req.Header.Set("Accept", "application/json")
	if method != http.MethodDelete {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("User-Agent", "SiGlobal (global chat delivery)")
	resp, err := e.http.Do(req)
	if err != nil {
		if ue, ok := errors.AsType[*url.Error](err); ok {
			err = ue.Err
		}
		return Response{}, fmt.Errorf("discord delivery request failed: %w", err)
	}
	defer resp.Body.Close()
	out := Response{StatusCode: resp.StatusCode}
	if resp.StatusCode == http.StatusTooManyRequests {
		out.RetryAfter = parseRetryAfter(resp.Header.Get("Retry-After"))
	}
	if method == http.MethodDelete {
		return out, nil
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxDiscordResponse+1))
	if err != nil {
		return Response{}, fmt.Errorf("read discord response: %w", err)
	}
	if len(data) > maxDiscordResponse {
		return Response{}, errors.New("discord response exceeded size limit")
	}
	if method == http.MethodPost && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		var result struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(data, &result); err != nil {
			return Response{}, errors.New("discord returned an unreadable delivery response")
		}
		out.MessageID = result.ID
	}
	return out, nil
}

func parseRetryAfter(raw string) time.Duration {
	seconds, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || seconds <= 0 {
		return 0
	}
	if seconds >= float64(time.Duration(1<<63-1))/float64(time.Second) {
		return time.Duration(1<<63 - 1)
	}
	return time.Duration(math.Ceil(seconds * float64(time.Second)))
}
