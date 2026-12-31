package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"

	"github.com/coder/websocket"

	"github.com/tyowk/siglobal/internal/auth"
	apierrors "github.com/tyowk/siglobal/internal/errors"
)

type resumeData struct {
	SessionID string `json:"session_id"`
	ProcessID string `json:"process_id"`
	Sequence  int64  `json:"sequence"`
}

type identifyData struct {
	Credential      string      `json:"credential"`
	ProcessID       string      `json:"process_id"`
	ShardCount      int         `json:"shard_count,omitempty"`
	ShardIDs        []int       `json:"shard_ids,omitempty"`
	ProtocolVersion int         `json:"protocol_version"`
	Resume          *resumeData `json:"resume"`
}

// identify authenticates the connection. The API key is never logged. On
// failure it sends an error, closes the session and returns false.
func (h *Hub) identify(ctx context.Context, s *Session, p Packet) bool {
	fail := func(code apierrors.Code, msg string, closeCode int, reason string) bool {
		s.sendError(p.ID, code, msg)
		s.close(closeCode, reason)
		return false
	}

	if ok, _ := h.connectLimiter.Allow("gateway-ip:"+s.ClientIP, h.cfg.ConnectBurst, h.cfg.ConnectWindow, h.now()); !ok {
		return fail(apierrors.RateLimited, "gateway connection rate limit exceeded", CloseRateLimited, "rate limited")
	}

	if h.throttle != nil {
		if ok, _ := h.throttle.Allow(s.ClientIP); !ok {
			return fail(apierrors.RateLimited, "too many failed authentication attempts", CloseRateLimited, "rate limited")
		}
	}

	var d identifyData
	dec := json.NewDecoder(bytes.NewReader(p.Data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d); err != nil || !errors.Is(tokenErr(dec), io.EOF) {
		return fail(apierrors.InvalidRequest, "identify payload is invalid", CloseInvalidPacket, "invalid identify")
	}
	if d.ProtocolVersion != ProtocolVersion {
		return fail(apierrors.InvalidRequest, "unsupported protocol_version", CloseUnsupportedProto, "unsupported protocol version")
	}
	if d.Credential == "" {
		return fail(apierrors.InvalidRequest, "credential is required", CloseInvalidPacket, "invalid identify")
	}
	if d.ShardCount == 0 && len(d.ShardIDs) == 0 {
		d.ShardCount, d.ShardIDs = 1, []int{0}
	}
	if err := validateProcessAssignment(&d); err != nil {
		return fail(apierrors.InvalidRequest, err.Error(), CloseInvalidPacket, "invalid process assignment")
	}
	if len(d.ProcessID) > 64 || !packetIDPattern.MatchString(d.ProcessID) {
		return fail(apierrors.InvalidRequest, "process_id is invalid", CloseInvalidPacket, "invalid process")
	}
	if d.Resume != nil && (d.Resume.SessionID == "" || d.Resume.ProcessID != d.ProcessID || d.Resume.Sequence < 0) {
		return fail(apierrors.InvalidRequest, "resume data is invalid", CloseInvalidPacket, "invalid resume")
	}

	gw, err := h.auth.AuthenticateGatewayAPIKey(ctx, d.Credential)
	switch {
	case errors.Is(err, auth.ErrInvalidCredentials):
		if h.throttle != nil {
			h.throttle.Fail(s.ClientIP)
		}
		h.log.Warn().
			Str("component", "gateway").Str("operation", "identify").
			Str("request_id", s.RequestID).Str("client_ip", s.ClientIP).
			Str("result", "invalid_credentials").Str("error_code", string(apierrors.Unauthorized)).
			Msg("gateway authentication failed")
		return fail(apierrors.Unauthorized, "authentication failed", CloseAuthFailed, "authentication failed")
	case err != nil:
		h.logErr("identify", s, err)
		return fail(apierrors.InternalError, "internal server error", int(websocket.StatusInternalError), "internal error")
	}

	s.GatewayID, s.GatewayName, s.APIKeyID = gw.ID, gw.Name, gw.APIKeyID
	s.ShardCount, s.ShardIDs = d.ShardCount, append([]int(nil), d.ShardIDs...)
	return h.startSession(ctx, s, p, &d)
}

func validateProcessAssignment(d *identifyData) error {
	if d.ShardCount < 1 || d.ShardCount > 10000 {
		return errors.New("shard_count must be between 1 and 10000")
	}
	if len(d.ShardIDs) == 0 || len(d.ShardIDs) > d.ShardCount {
		return errors.New("shard_ids must contain between 1 and shard_count entries")
	}
	seen := make(map[int]struct{}, len(d.ShardIDs))
	for _, id := range d.ShardIDs {
		if id < 0 || id >= d.ShardCount {
			return errors.New("shard_ids must be within shard_count")
		}
		if _, ok := seen[id]; ok {
			return errors.New("shard_ids must not contain duplicates")
		}
		seen[id] = struct{}{}
	}
	return nil
}

func tokenErr(dec *json.Decoder) error {
	_, err := dec.Token()
	return err
}
