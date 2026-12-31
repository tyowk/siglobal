// Package gateway implements the bot-facing WebSocket protocol: sessions,
// heartbeats, authentication, channel ownership with fencing generations, and
// configuration synchronization.
package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"

	apierrors "github.com/tyowk/siglobal/internal/errors"
)

// ProtocolVersion is the only supported gateway protocol version.
const ProtocolVersion = 1

// Client to server operations.
const (
	OpIdentify        = "identify"
	OpHeartbeat       = "heartbeat"
	OpMessageCreate   = "message_create"
	OpMessageEdit     = "message_edit"
	OpMessageDelete   = "message_delete"
	OpGuildUpdate     = "guild_update"
	OpChannelUpdate   = "channel_update"
	OpWebhookRegister = "webhook_register"
	OpWebhookUpdate   = "webhook_update"
	OpWebhookRemove   = "webhook_remove"
	OpGatewayStatus   = "gateway_status"
)

// Server to client operations.
const (
	OpHello            = "hello"
	OpReady            = "ready"
	OpHeartbeatAck     = "heartbeat_ack"
	OpMessageAck       = "message_ack"
	OpConfigSync       = "config_sync"
	OpWebhookCreate    = "webhook_create"
	OpWebhookRepair    = "webhook_repair"
	OpOwnershipGranted = "ownership_granted"
	OpOwnershipRevoked = "ownership_revoked"
	OpGatewayShutdown  = "gateway_shutdown"
	OpError            = "error"
)

// WebSocket close codes in the application range.
const (
	CloseInvalidPacket     = 4001 // malformed or oversized packet
	CloseNotIdentified     = 4002 // first packet was not identify, or identify timed out
	CloseAuthFailed        = 4003 // bad gateway ID or credential
	CloseAlreadyIdentified = 4004 // identify sent twice
	CloseHeartbeatTimeout  = 4005 // no heartbeat within the timeout
	CloseSessionReplaced   = 4006 // the same gateway identified on another connection
	CloseGatewayRevoked    = 4007 // credential revoked
	CloseSlowConsumer      = 4008 // outgoing queue overflowed
	CloseRateLimited       = 4009 // too many failed authentication attempts
	CloseUnsupportedProto  = 4010 // unsupported protocol_version
	CloseInternalError     = 4011 // required persistence or lease renewal failed
)

// Packet is the common envelope.
type Packet struct {
	Op        string          `json:"op"`
	ID        string          `json:"id"`
	Sequence  *int64          `json:"sequence,omitempty"`
	Timestamp int64           `json:"timestamp,omitempty"`
	Data      json.RawMessage `json:"data,omitempty"`
}

// outPacket is a server to client packet.
type outPacket struct {
	Op        string `json:"op"`
	ID        string `json:"id"`
	Sequence  *int64 `json:"sequence,omitempty"`
	Timestamp int64  `json:"timestamp"`
	Data      any    `json:"data"`
}

var packetIDPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

// ErrInvalidPacket marks a malformed envelope.
var ErrInvalidPacket = errors.New("invalid packet")

// decodePacket strictly parses a client packet. It rejects unknown envelope
// fields, trailing data, a missing or unsafe op or id, and negative numbers.
func decodePacket(b []byte) (Packet, error) {
	var p Packet
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return Packet{}, fmt.Errorf("%w: not a valid envelope", ErrInvalidPacket)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return Packet{}, fmt.Errorf("%w: trailing data", ErrInvalidPacket)
	}
	if p.Op == "" || len(p.Op) > 64 {
		return Packet{}, fmt.Errorf("%w: missing or oversized op", ErrInvalidPacket)
	}
	if !packetIDPattern.MatchString(p.ID) {
		return Packet{}, fmt.Errorf("%w: missing or invalid id", ErrInvalidPacket)
	}
	if p.Sequence != nil && *p.Sequence < 0 {
		return Packet{}, fmt.Errorf("%w: negative sequence", ErrInvalidPacket)
	}
	if p.Timestamp < 0 {
		return Packet{}, fmt.Errorf("%w: negative timestamp", ErrInvalidPacket)
	}
	return p, nil
}

// HandlerError lets a handler choose the error code sent to the client.
type HandlerError struct {
	Code    apierrors.Code
	Message string
}

func (e *HandlerError) Error() string { return e.Message }

// Payloads.

type helloData struct {
	HeartbeatInterval int64 `json:"heartbeat_interval"` // milliseconds
	ProtocolVersion   int   `json:"protocol_version"`
}

type readyData struct {
	SessionID         string `json:"session_id"`
	GatewayID         string `json:"gateway_id"`
	ProcessID         string `json:"process_id"`
	ShardCount        int    `json:"shard_count"`
	ShardIDs          []int  `json:"shard_ids"`
	HeartbeatInterval int64  `json:"heartbeat_interval"` // milliseconds
	ServerTime        int64  `json:"server_time"`
	ProtocolVersion   int    `json:"protocol_version"`
	Resumed           bool   `json:"resumed"`
}

type errorData struct {
	Code    apierrors.Code `json:"code"`
	Message string         `json:"message"`
}

type ownershipEvent struct {
	ChannelID      string `json:"channel_id"`
	GuildID        string `json:"guild_id,omitempty"`
	Generation     int64  `json:"ownership_generation"`
	LeaseExpiresAt int64  `json:"lease_expires_at,omitempty"`
	Reason         string `json:"reason,omitempty"`
}

type shutdownData struct {
	Reason    string `json:"reason"`
	Reconnect bool   `json:"reconnect"`
}
