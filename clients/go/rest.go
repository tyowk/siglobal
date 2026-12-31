package client

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

func pathID(value string) string { return url.PathEscape(value) }

func addPageQuery(values url.Values, opts PageOptions) {
	if opts.Limit > 0 {
		values.Set("limit", strconv.Itoa(opts.Limit))
	}
	if opts.Cursor != "" {
		values.Set("cursor", opts.Cursor)
	}
	if opts.Order != "" {
		values.Set("order", opts.Order)
	}
	if opts.Status != "" {
		values.Set("status", opts.Status)
	}
}

func queryPath(path string, values url.Values) string {
	if encoded := values.Encode(); encoded != "" {
		return path + "?" + encoded
	}
	return path
}

func listPath(path string, opts PageOptions, filters map[string]string) string {
	values := make(url.Values)
	addPageQuery(values, opts)
	for key, value := range filters {
		if value != "" {
			values.Set(key, value)
		}
	}
	return queryPath(path, values)
}

func get[T any](c *Client, ctx context.Context, path string) (T, error) {
	var out T
	err := c.Do(ctx, http.MethodGet, path, nil, &out)
	return out, err
}

func list[T any](c *Client, ctx context.Context, path string) (Page[T], error) {
	return get[Page[T]](c, ctx, path)
}

func send[T any](c *Client, ctx context.Context, method, path string, body any) (T, error) {
	var out T
	err := c.Do(ctx, method, path, body, &out)
	return out, err
}

// API keys

func (c *Client) ListAPIKeys(ctx context.Context, opts PageOptions) (Page[APIKey], error) {
	return list[APIKey](c, ctx, listPath("/v1/apikeys", opts, nil))
}

func (c *Client) CreateAPIKey(ctx context.Context, request CreateAPIKeyRequest) (CreatedAPIKey, error) {
	return send[CreatedAPIKey](c, ctx, http.MethodPost, "/v1/apikeys", request)
}

func (c *Client) GetAPIKey(ctx context.Context, id int64) (APIKey, error) {
	return get[APIKey](c, ctx, fmt.Sprintf("/v1/apikeys/%d", id))
}

func (c *Client) UpdateAPIKey(ctx context.Context, id int64, request UpdateAPIKeyRequest) (APIKey, error) {
	return send[APIKey](c, ctx, http.MethodPatch, fmt.Sprintf("/v1/apikeys/%d", id), request)
}

func (c *Client) RevokeAPIKey(ctx context.Context, id int64) (APIKey, error) {
	return send[APIKey](c, ctx, http.MethodDelete, fmt.Sprintf("/v1/apikeys/%d", id), nil)
}

// Gateways

func (c *Client) ListGateways(ctx context.Context, opts PageOptions) (Page[Gateway], error) {
	return list[Gateway](c, ctx, listPath("/v1/gateways", opts, nil))
}

func (c *Client) CreateGateway(ctx context.Context, request CreateGatewayRequest) (CreatedGateway, error) {
	return send[CreatedGateway](c, ctx, http.MethodPost, "/v1/gateways", request)
}

func (c *Client) GetGateway(ctx context.Context, id string) (Gateway, error) {
	return get[Gateway](c, ctx, "/v1/gateways/"+pathID(id))
}

func (c *Client) UpdateGateway(ctx context.Context, id string, request UpdateGatewayRequest) (Gateway, error) {
	return send[Gateway](c, ctx, http.MethodPatch, "/v1/gateways/"+pathID(id), request)
}

func (c *Client) RevokeGateway(ctx context.Context, id string) (Gateway, error) {
	return send[Gateway](c, ctx, http.MethodDelete, "/v1/gateways/"+pathID(id), nil)
}

// Guilds and gateway associations

func (c *Client) ListGuilds(ctx context.Context, opts PageOptions) (Page[Guild], error) {
	return list[Guild](c, ctx, listPath("/v1/guilds", opts, nil))
}

func (c *Client) CreateGuild(ctx context.Context, request CreateGuildRequest) (Guild, error) {
	return send[Guild](c, ctx, http.MethodPost, "/v1/guilds", request)
}

func (c *Client) GetGuild(ctx context.Context, id string) (Guild, error) {
	return get[Guild](c, ctx, "/v1/guilds/"+pathID(id))
}

func (c *Client) UpdateGuild(ctx context.Context, id string, request UpdateGuildRequest) (Guild, error) {
	return send[Guild](c, ctx, http.MethodPatch, "/v1/guilds/"+pathID(id), request)
}

func (c *Client) DeleteGuild(ctx context.Context, id string) (ActionResult, error) {
	return send[ActionResult](c, ctx, http.MethodDelete, "/v1/guilds/"+pathID(id), nil)
}

func (c *Client) ListGuildGateways(ctx context.Context, guildID string) ([]Association, error) {
	result, err := get[struct {
		Items []Association `json:"items"`
	}](c, ctx, "/v1/guilds/"+pathID(guildID)+"/gateways")
	return result.Items, err
}

func (c *Client) AddGuildGateway(ctx context.Context, guildID string, request AddGatewayRequest) (Association, error) {
	return send[Association](c, ctx, http.MethodPost, "/v1/guilds/"+pathID(guildID)+"/gateways", request)
}

func (c *Client) RemoveGuildGateway(ctx context.Context, guildID, gatewayID, channelID string) (ActionResult, error) {
	path := "/v1/guilds/" + pathID(guildID) + "/gateways/" + pathID(gatewayID)
	if channelID != "" {
		query := url.Values{"channel_id": []string{channelID}}
		path = queryPath(path, query)
	}
	return send[ActionResult](c, ctx, http.MethodDelete, path, nil)
}

// Channels

func (c *Client) ListChannels(ctx context.Context, opts PageOptions, guildID string) (Page[Channel], error) {
	return list[Channel](c, ctx, listPath("/v1/channels", opts, map[string]string{"guild_id": guildID}))
}

func (c *Client) CreateChannel(ctx context.Context, request CreateChannelRequest) (Channel, error) {
	return send[Channel](c, ctx, http.MethodPost, "/v1/channels", request)
}

func (c *Client) GetChannel(ctx context.Context, id string) (Channel, error) {
	return get[Channel](c, ctx, "/v1/channels/"+pathID(id))
}

func (c *Client) UpdateChannel(ctx context.Context, id string, request UpdateChannelRequest) (Channel, error) {
	return send[Channel](c, ctx, http.MethodPatch, "/v1/channels/"+pathID(id), request)
}

func (c *Client) DeleteChannel(ctx context.Context, id string) (ActionResult, error) {
	return send[ActionResult](c, ctx, http.MethodDelete, "/v1/channels/"+pathID(id), nil)
}

// RegisterGuildChannel atomically registers a new guild, its first channel and
// all gateways with one request. An already-registered guild returns an APIError.
func (c *Client) RegisterGuildChannel(ctx context.Context, request RegisterGuildChannelRequest) (Channel, error) {
	request.GuildID = strings.TrimSpace(request.GuildID)
	request.ChannelID = strings.TrimSpace(request.ChannelID)
	request.GuildName = strings.TrimSpace(request.GuildName)
	request.ChannelName = strings.TrimSpace(request.ChannelName)
	if request.GuildID == "" || request.ChannelID == "" || request.GuildName == "" ||
		request.ChannelName == "" || len(request.GatewayIDs) == 0 || len(request.GatewayIDs) > 16 {
		return Channel{}, errors.New("siglobal client: guild/channel IDs and names, and 1-16 gateway IDs are required")
	}

	gatewayIDs := make([]string, 0, len(request.GatewayIDs))
	seen := make(map[string]struct{}, len(request.GatewayIDs))
	for _, id := range request.GatewayIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			return Channel{}, errors.New("siglobal client: gateway IDs must not be empty")
		}
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			gatewayIDs = append(gatewayIDs, id)
		}
	}

	if len(gatewayIDs) == 0 {
		return Channel{}, errors.New("siglobal client: at least one non-empty gateway ID is required")
	}
	return send[Channel](c, ctx, http.MethodPut,
		"/v1/guilds/"+pathID(request.GuildID)+"/channels/"+pathID(request.ChannelID),
		struct {
			GuildName   string   `json:"guild_name"`
			ChannelName string   `json:"channel_name"`
			GatewayIDs  []string `json:"gateway_ids"`
		}{
			GuildName: request.GuildName, ChannelName: request.ChannelName, GatewayIDs: gatewayIDs,
		})
}

// Webhooks

func (c *Client) ListWebhooks(ctx context.Context, filters WebhookFilters) (Page[Webhook], error) {
	return list[Webhook](c, ctx, listPath("/v1/webhooks", filters.PageOptions, map[string]string{
		"guild_id": filters.GuildID, "channel_id": filters.ChannelID,
	}))
}

func (c *Client) RegisterWebhook(ctx context.Context, request RegisterWebhookRequest) (Webhook, error) {
	return send[Webhook](c, ctx, http.MethodPost, "/v1/webhooks/register", request)
}

func (c *Client) GetWebhook(ctx context.Context, id string) (Webhook, error) {
	return get[Webhook](c, ctx, "/v1/webhooks/"+pathID(id))
}

func (c *Client) DeleteWebhook(ctx context.Context, id string) (ActionResult, error) {
	return send[ActionResult](c, ctx, http.MethodDelete, "/v1/webhooks/"+pathID(id), nil)
}

func (c *Client) RepairWebhook(ctx context.Context, id string) (Webhook, error) {
	return send[Webhook](c, ctx, http.MethodPost, "/v1/webhooks/"+pathID(id)+"/repair", nil)
}

// Messages

func (c *Client) ListMessages(ctx context.Context, filters MessageFilters) (Page[Message], error) {
	return list[Message](c, ctx, listPath("/v1/messages", filters.PageOptions, map[string]string{
		"guild_id": filters.GuildID, "channel_id": filters.ChannelID, "author_id": filters.AuthorID,
	}))
}

func (c *Client) GetMessage(ctx context.Context, id string) (Message, error) {
	return get[Message](c, ctx, "/v1/messages/"+pathID(id))
}

func (c *Client) EditMessage(ctx context.Context, id, content, reason string) (ActionResult, error) {
	return send[ActionResult](c, ctx, http.MethodPatch, "/v1/messages/"+pathID(id), struct {
		Content string `json:"content"`
		Reason  string `json:"reason"`
	}{Content: content, Reason: reason})
}

func (c *Client) DeleteMessage(ctx context.Context, id, reason string) (ActionResult, error) {
	path := "/v1/messages/" + pathID(id)
	if reason != "" {
		path = queryPath(path, url.Values{"reason": []string{reason}})
	}
	return send[ActionResult](c, ctx, http.MethodDelete, path, nil)
}

// Users and moderation

func (c *Client) GetUser(ctx context.Context, id string) (User, error) {
	return get[User](c, ctx, "/v1/users/"+pathID(id))
}

func (c *Client) ListUserBans(ctx context.Context, userID string, opts PageOptions) (Page[Ban], error) {
	return list[Ban](c, ctx, listPath("/v1/users/"+pathID(userID)+"/bans", opts, nil))
}

func (c *Client) BanUser(ctx context.Context, userID string, request BanUserRequest) (Ban, error) {
	return send[Ban](c, ctx, http.MethodPost, "/v1/users/"+pathID(userID)+"/ban", request)
}

func (c *Client) UnbanUser(ctx context.Context, userID string) (ActionResult, error) {
	return send[ActionResult](c, ctx, http.MethodDelete, "/v1/users/"+pathID(userID)+"/ban", nil)
}

func (c *Client) RestrictGuildUser(ctx context.Context, guildID, userID string, request RestrictUserRequest) (Restriction, error) {
	path := "/v1/guilds/" + pathID(guildID) + "/users/" + pathID(userID) + "/restriction"
	return send[Restriction](c, ctx, http.MethodPost, path, request)
}

func (c *Client) UnrestrictGuildUser(ctx context.Context, guildID, userID string) (ActionResult, error) {
	path := "/v1/guilds/" + pathID(guildID) + "/users/" + pathID(userID) + "/restriction"
	return send[ActionResult](c, ctx, http.MethodDelete, path, nil)
}

func (c *Client) RestrictChannelUser(ctx context.Context, channelID, userID string, request RestrictUserRequest) (Restriction, error) {
	path := "/v1/channels/" + pathID(channelID) + "/users/" + pathID(userID) + "/restriction"
	return send[Restriction](c, ctx, http.MethodPost, path, request)
}

func (c *Client) UnrestrictChannelUser(ctx context.Context, channelID, userID string) (ActionResult, error) {
	path := "/v1/channels/" + pathID(channelID) + "/users/" + pathID(userID) + "/restriction"
	return send[ActionResult](c, ctx, http.MethodDelete, path, nil)
}

// Delivery reconciliation

func (c *Client) ListUnknownDeliveries(ctx context.Context, opts PageOptions) (Page[UnknownDelivery], error) {
	return list[UnknownDelivery](c, ctx, listPath("/v1/deliveries/unknown", opts, nil))
}

func (c *Client) ReconcileDelivery(ctx context.Context, queueID int64, request ReconcileRequest) (ActionResult, error) {
	path := fmt.Sprintf("/v1/deliveries/%d/reconcile", queueID)
	return send[ActionResult](c, ctx, http.MethodPost, path, request)
}

// Routing exclusions

func (c *Client) ListExclusions(ctx context.Context, filters ExclusionFilters) (Page[Exclusion], error) {
	return list[Exclusion](c, ctx, listPath("/v1/routing/exclusions", filters.PageOptions, map[string]string{
		"source_guild_id": filters.SourceGuildID, "destination_guild_id": filters.DestinationGuildID,
	}))
}

func (c *Client) CreateExclusion(ctx context.Context, request CreateExclusionRequest) (Exclusion, error) {
	return send[Exclusion](c, ctx, http.MethodPost, "/v1/routing/exclusions", request)
}

func (c *Client) DeleteExclusion(ctx context.Context, id int64) (ActionResult, error) {
	return send[ActionResult](c, ctx, http.MethodDelete, fmt.Sprintf("/v1/routing/exclusions/%d", id), nil)
}

// Health retrieves one public readiness probe.
func (c *Client) Health(ctx context.Context, probe string) (HealthStatus, error) {
	switch probe {
	case "", "ready":
		probe = "/health/ready"
	case "live":
		probe = "/health/live"
	case "health":
		probe = "/health"
	default:
		return HealthStatus{}, fmt.Errorf("unknown health probe %q", probe)
	}
	return get[HealthStatus](c, ctx, probe)
}
