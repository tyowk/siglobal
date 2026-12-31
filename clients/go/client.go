// Package client provides an HTTP and WebSocket client for the SiGlobal API.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

const maxResponseBytes = 16 << 20

// Config configures a SiGlobal API client.
type Config struct {
	BaseURL    string
	Token      string
	HTTPClient *http.Client
}

// Client calls the SiGlobal REST API.
type Client struct {
	baseURL    *url.URL
	token      string
	httpClient *http.Client
}

// APIError is an error returned in the server's standard error envelope.
type APIError struct {
	StatusCode int
	Code       string
	Message    string
	RequestID  string
}

func (e *APIError) Error() string {
	if e.Code == "" {
		return fmt.Sprintf("siglobal API returned HTTP %d", e.StatusCode)
	}
	return fmt.Sprintf("siglobal API %s (HTTP %d): %s", e.Code, e.StatusCode, e.Message)
}

// New creates a client using the default HTTP client.
func New(baseURL, token string) (*Client, error) {
	return NewWithConfig(Config{BaseURL: baseURL, Token: token})
}

// NewWithConfig creates a client with custom transport settings.
func NewWithConfig(cfg Config) (*Client, error) {
	base, err := url.Parse(strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/"))
	if err != nil || base == nil || base.Host == "" || base.User != nil || (base.Scheme != "http" && base.Scheme != "https") {
		return nil, errors.New("siglobal client: BaseURL must be an absolute http or https URL")
	}
	if base.RawQuery != "" || base.Fragment != "" {
		return nil, errors.New("siglobal client: BaseURL must not contain a query or fragment")
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = http.DefaultClient
	}
	return &Client{baseURL: base, token: strings.TrimSpace(cfg.Token), httpClient: cfg.HTTPClient}, nil
}

type responseEnvelope struct {
	Success bool            `json:"success"`
	Data    json.RawMessage `json:"data"`
	Error   *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
	RequestID string `json:"request_id"`
}

func parseAPIError(status int, data []byte) *APIError {
	apiErr := &APIError{StatusCode: status}
	var envelope responseEnvelope
	if json.Unmarshal(data, &envelope) == nil {
		apiErr.RequestID = envelope.RequestID
		if envelope.Error != nil {
			apiErr.Code = envelope.Error.Code
			apiErr.Message = envelope.Error.Message
		}
	}
	return apiErr
}

// Do sends one authenticated JSON API request and decodes its data envelope
// into out. Pass nil for body or out when the request or response has no data.
func (c *Client) Do(ctx context.Context, method, path string, body, out any) error {
	if !strings.HasPrefix(path, "/") || strings.HasPrefix(path, "//") {
		return errors.New("siglobal client: API path must be an absolute path on the configured server")
	}
	relative, err := url.ParseRequestURI(path)
	if err != nil || relative.IsAbs() || relative.Host != "" || relative.Fragment != "" {
		return errors.New("siglobal client: invalid API path")
	}
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encode request: %w", err)
		}
		reader = bytes.NewReader(payload)
	}
	target := *c.baseURL
	escapedBasePath := strings.TrimRight(target.EscapedPath(), "/")
	target.Path = strings.TrimRight(target.Path, "/") + relative.Path
	target.RawPath = ""
	if relative.RawPath != "" {
		target.RawPath = escapedBasePath + relative.EscapedPath()
	}
	target.RawQuery = relative.RawQuery
	req, err := http.NewRequestWithContext(ctx, method, target.String(), reader)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("send request: %w", err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	if len(data) > maxResponseBytes {
		return errors.New("siglobal client: response exceeds the 16 MiB limit")
	}
	var envelope responseEnvelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		return fmt.Errorf("decode response envelope (HTTP %d): %w", resp.StatusCode, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || !envelope.Success {
		return parseAPIError(resp.StatusCode, data)
	}
	if out == nil || len(envelope.Data) == 0 || string(envelope.Data) == "null" {
		return nil
	}
	if err := json.Unmarshal(envelope.Data, out); err != nil {
		return fmt.Errorf("decode response data: %w", err)
	}
	return nil
}

// GetMetrics retrieves the protected Prometheus exposition at /metrics.
// Unlike the REST endpoints, this endpoint is not wrapped in a JSON envelope.
func (c *Client) GetMetrics(ctx context.Context) ([]byte, error) {
	target := *c.baseURL
	target.Path = strings.TrimRight(target.Path, "/") + "/metrics"
	target.RawPath = ""
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("create metrics request: %w", err)
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	req.Header.Set("Accept", "text/plain")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("send metrics request: %w", err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read metrics response: %w", err)
	}
	if len(data) > maxResponseBytes {
		return nil, errors.New("siglobal client: metrics response exceeds the 16 MiB limit")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, parseAPIError(resp.StatusCode, data)
	}
	return data, nil
}
