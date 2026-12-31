# SiGlobal Go client

The Go SDK for SiGlobal. It has no Discord-library dependency, so you can use it with discordgo, disgo or anything else.

It comes in two layers:

| Layer                          | Use it when                                                                                              |
| ------------------------------ | -------------------------------------------------------------------------------------------------------- |
| **`client.Session`**           | You want the SDK to run the connection for you: gateway, webhooks, ownership and reconnects. Start here. |
| **Low-level REST and gateway** | You need full control over routes, packets or your own retry strategy.                                   |

```sh
go get github.com/tyowk/siglobal/clients/go
```

## Contents

- [Quick start](#quick-start)
- [Staying connected](#staying-connected)
- [Low-level REST API](#low-level-rest-api)
- [Low-level gateway](#low-level-gateway)
- [Multi-process deployments](#multi-process-deployments)

## Quick start

`client.Session` is the high-level entry point. It connects the gateway, provisions the relay webhooks, tracks channel ownership and fills in ownership generations for you.

```go
import (
	"errors"
	"log"

	"github.com/tyowk/siglobal/clients/go"
)

session, err := client.NewSession(client.SessionConfig{
	BaseURL:    baseURL,
	Credential: gatewayCredential, // sg_gateway_...
	RESTToken:  restToken,         // sg_rest_... (optional; needed for Setup/admin REST calls)
	ShardCount: shardCount,
	ShardIDs:   shardIDs,
	Webhooks:   relayWebhooks{},
})
if err != nil {
	log.Fatal(err)
}
session.OnError(func(err error) { log.Println(err) })

if err := session.Connect(ctx); err != nil {
	log.Fatal(err)
}
defer session.Close()

if _, err := session.Setup(ctx, client.SetupOptions{
	GuildID: guild.ID, GuildName: guild.Name,
	ChannelID: channel.ID, ChannelName: channel.Name,
}); err != nil {
	log.Fatal(err)
}

ack, err := session.Relay(ctx, client.RelayMessage{
	ID: message.ID, GuildID: message.GuildID, ChannelID: message.ChannelID,
	Author:  client.RelayAuthor{ID: message.Author.ID, Username: message.Author.Username},
	Content: message.Content,
})
if errors.Is(err, client.ErrNotOwned) {
	return
}
if err != nil {
	log.Fatal(err)
}
log.Printf("accepted global message %s", ack.GlobalMessageID)
```

### What each piece does

| Piece            | Behavior                                                                                                                                                                               |
| ---------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Connect`        | Returns after the first `config_sync`.                                                                                                                                                 |
| `Credential`     | Gateway credential (`sg_gateway_...`) used for the WebSocket gateway only.                                                                                                             |
| `RESTToken`      | Optional REST API key (`sg_rest_...`) used by `session.Client` for setup/admin REST calls.                                                                                             |
| `Webhooks`       | Implements `client.WebhookHandler`. `CreateWebhook` creates a Discord webhook and returns its ID and token, and `DeleteWebhook` removes one.                                           |
| `Relay`          | Filters the message the same way the server does. Returns `ErrNotOwned` when this gateway doesn't own the message's channel, and `ErrNothingToRelay` when nothing forwardable is left. |
| `session.Done()` | Closes when the connection ends.                                                                                                                                                       |
| `session.Err()`  | Reports why it ended.                                                                                                                                                                  |
| `session.Client` | Exposes the full REST client.                                                                                                                                                          |

> [!TIP]
> Treat `ErrNotOwned` as a normal outcome, not a failure. In a failover setup, only one gateway owns a channel at a time, so the others will see it constantly.

## Staying connected

Use `Session.Run(ctx)` when you want the SDK to own reconnects. It retries with bounded exponential backoff and jitter, resumes the previous process session when it can, and returns when the context is cancelled or `Close` is called.

`Session.Connect` stays a one-attempt API. You can call it again after `Done()` closes, and it keeps the process identity and the highest observed sequence.

A few rules to keep in mind:

- A second simultaneous `Connect` is rejected.
- `Close` cancels a handshake that's in progress.
- Neither API replays message submissions.
- The gateway doesn't replay missed dispatch history, so treat `config_sync` as _configuration_ recovery, not event-delivery recovery.

> [!WARNING]
> Don't retry non-idempotent message submissions after an ambiguous socket loss.

## Low-level REST API

The REST client has typed helpers for API keys, gateways, guilds and channels, webhooks, messages, users and moderation, delivery reconciliation, routing exclusions, health checks and metrics. The complete route and JSON contract is in the [REST reference](../../docs/api.md).

```go
ctx := context.Background()
api, err := client.New("https://siglobal.example", os.Getenv("SIGLOBAL_REST_TOKEN"))
if err != nil {
	log.Fatal(err)
}

guilds, err := api.ListGuilds(ctx, client.PageOptions{Limit: 50, Order: "desc"})
if err != nil {
	var apiErr *client.APIError
	if errors.As(err, &apiErr) {
		log.Printf("SiGlobal error %s (request %s)", apiErr.Code, apiErr.RequestID)
	}
	return
}
fmt.Println(guilds.Items)
```

### Registering a guild and channel

One atomic request registers a new guild, its first channel and every relay gateway. A guild that's already registered returns `RESOURCE_CONFLICT`:

```go
channel, err := api.RegisterGuildChannel(ctx, client.RegisterGuildChannelRequest{
	GuildID: discordGuild.ID, GuildName: discordGuild.Name,
	ChannelID: discordChannel.ID, ChannelName: discordChannel.Name,
	GatewayIDs: []string{gatewayID},
})
```

### Good to know

- List calls return a typed `Page[T]` with an opaque `NextCursor`. Pass that cursor as `PageOptions.Cursor` to continue.
- Errors that contain an API response can be inspected with `errors.As(err, &apiErr)`, as shown above.
- Use `client.NewWithConfig` to set `HTTPClient` for custom TLS, proxies or timeouts.
- The token can be empty for the public health probes.

## Low-level gateway

`Client.DialGateway` performs the SiGlobal hello, identify and ready handshake. `GatewayConnection.SendOperation` and `Read` use plain JSON packets, so models from a Discord library such as discordgo or disgo are adapted by mapping their fields into the SiGlobal protocol. This package imports no Discord library.

```go
gateway, err := api.DialGatewayCredential(ctx, gatewayCredential, nil, client.GatewayProcessConfig{
	ShardCount: 1,
	ShardIDs:   []int{0},
})
if err != nil {
	log.Fatal(err)
}
defer gateway.Close()

err = gateway.SendMessageCreate(ctx, client.MessageCreateData{
	OwnershipGeneration: currentGeneration,
	Message: client.GatewayIncomingMessage{
		MessageID: discordMessage.ID,
		GuildID:   discordMessage.GuildID,
		ChannelID: discordMessage.ChannelID,
		Author: client.GatewayMessageAuthor{
			ID: discordMessage.Author.ID, Username: discordMessage.Author.Username,
		},
		Content:   discordMessage.Content,
		Timestamp: discordMessage.Timestamp.Unix(),
	},
}, "")
if err != nil {
	log.Fatal(err)
}

err = gateway.RunWithContext(ctx, func(ctx context.Context, packet client.GatewayPacket) error {
	if packet.Op == "config_sync" {
		return nil
	}
	return nil
})
```

In your own handler, use the `config_sync` packet to refresh channel ownership generations before you accept new messages.

### Reading and running

- `Read` returns `json.RawMessage` in `GatewayPacket.Data`, which you can decode into wrapper-specific types.
- `Run` reads packets and sends heartbeats for you. Cancel its context to stop it. Its older callback must return promptly.
- `RunWithContext` is for handlers that do blocking work, so they can stop that work when the run context is cancelled.

See [`docs/protocol.md`](../../docs/protocol.md) for payload validation, ownership generations, supported operations and reconnect behavior.

### One connection, one socket

The low-level `GatewayConnection` represents exactly **one** process socket session, and it does not retry automatically. For a managed lifecycle, use `Session.Run(ctx)`. To write your own retry strategy instead, keep the session ID and sequence and resume from them.

## Multi-process deployments

For a gateway that spans several processes, every process connects with the same gateway `Credential` and `ShardCount`, and its own unique, non-overlapping `ShardIDs`. Use `RESTToken` separately for REST/admin calls. The server routes guild configuration and operations to the process assigned that guild's Discord shard. The [sharding guide](../../docs/sharding.md) covers the full pattern.
