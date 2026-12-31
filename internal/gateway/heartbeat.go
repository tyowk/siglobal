package gateway

import (
	"context"
	"time"
)

// dbHeartbeatInterval bounds how often a session's heartbeat reaches the
// database, so a client heartbeating aggressively cannot cause a write per
// packet. Acknowledgements are never delayed.
const dbHeartbeatInterval = time.Second

// handleHeartbeat records the heartbeat, renews this process's shard leases
// and acknowledges.
func (h *Hub) handleHeartbeat(ctx context.Context, s *Session, p Packet) error {
	now := h.now()
	s.lastHeartbeat.Store(now.UnixNano())

	if now.UnixNano()-s.lastDBBeat.Load() >= int64(dbHeartbeatInterval) {
		s.lastDBBeat.Store(now.UnixNano())
		if err := h.store.touch(ctx, s.ID, now.Unix()); err != nil {
			h.logErr("heartbeat", s, err)
			if h.metrics != nil {
				h.metrics.Inc("gateway_heartbeat_failure_total")
			}
			s.close(CloseInternalError, "heartbeat persistence failed")
			return err
		}
		if _, err := h.own.RenewProcess(ctx, s.GatewayID, s.ShardCount, s.ShardIDs); err != nil {
			h.logErr("renew_ownership", s, err)
			if h.metrics != nil {
				h.metrics.Inc("gateway_heartbeat_failure_total")
			}
			s.close(CloseInternalError, "ownership renewal failed")
			return err
		}
	}
	s.send(OpHeartbeatAck, p.ID, map[string]any{"server_time": now.Unix()}, false)
	return nil
}

// checkHeartbeats closes sessions that stopped heartbeating.
func (h *Hub) checkHeartbeats(now time.Time) {
	for _, s := range h.snapshotSessions() {
		age := now.Sub(time.Unix(0, s.lastHeartbeat.Load()))
		if age > h.cfg.HeartbeatTimeout {
			h.log.Warn().
				Str("component", "gateway").Str("operation", "heartbeat_timeout").
				Str("gateway_id", s.GatewayID).Str("session_id", s.ID).
				Dur("silent_for", age).Str("result", "closed").
				Msg("closing unhealthy gateway session")
			s.close(CloseHeartbeatTimeout, "heartbeat timeout")
		}
	}
}
