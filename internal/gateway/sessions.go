package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	apierrors "github.com/tyowk/siglobal/internal/errors"
)

// SessionInfo is a read-only view of a live session.
type SessionInfo struct {
	SessionID       string
	ProcessID       string
	ShardCount      int
	ShardIDs        []int
	ConnectedAt     time.Time
	LastHeartbeatAt time.Time
	LatencyMillis   int64
	Missed          int
}

// Session is one authenticated WebSocket connection.
type Session struct {
	ID          string
	GatewayID   string
	GatewayName string
	APIKeyID    int64
	ProcessID   string
	ShardCount  int
	ShardIDs    []int
	ClientIP    string
	RequestID   string
	ConnectedAt time.Time

	hub  *Hub
	conn *websocket.Conn

	out        chan []byte
	done       chan struct{}
	writerDone chan struct{}

	closeOnce   sync.Once
	closeCode   websocket.StatusCode
	closeReason string

	sendMu  sync.Mutex
	seq     int64 // last dispatch sequence number sent, guarded by sendMu
	eventID int64 // server-generated packet IDs, guarded by sendMu

	lastHeartbeat atomic.Int64 // unix nanos on the hub clock
	lastDBBeat    atomic.Int64
	latency       atomic.Int64 // last websocket ping round trip, nanos
	clientSeq     atomic.Int64
	draining      atomic.Bool // released ownership voluntarily; ineligible for new channels
	resumable     atomic.Bool
}

const sendQueueSize = 128

func newSession(h *Hub, conn *websocket.Conn) *Session {
	s := &Session{
		hub:        h,
		conn:       conn,
		out:        make(chan []byte, sendQueueSize),
		done:       make(chan struct{}),
		writerDone: make(chan struct{}),
	}
	s.resumable.Store(true)
	return s
}

func newSessionID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate session id: %w", err)
	}
	return "sess_" + hex.EncodeToString(b[:]), nil
}

func (s *Session) ownsShard(shardID int) bool {
	if s.ShardCount < 1 {
		return false
	}
	return slices.Contains(s.ShardIDs, shardID)
}

// send queues a packet. Dispatch packets carry the next session sequence
// number; replies to a client packet reuse that packet's id. Sending to a
// closed session is a no-op. A client that cannot keep up is disconnected.
func (s *Session) send(op, id string, data any, dispatch bool) bool {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	select {
	case <-s.done:
		return false
	default:
	}
	if data == nil {
		data = struct{}{}
	}
	pkt := outPacket{Op: op, ID: id, Timestamp: s.hub.now().Unix(), Data: data}
	if pkt.ID == "" {
		s.eventID++
		pkt.ID = fmt.Sprintf("evt-%d", s.eventID)
	}
	if dispatch {
		s.seq++
		v := s.seq
		pkt.Sequence = &v
	}
	b, err := json.Marshal(pkt)
	if err != nil {
		s.hub.log.Error().Str("component", "gateway").Str("operation", "marshal").Str("op", op).Err(err).Msg("could not encode packet")
		return false
	}
	select {
	case s.out <- b:
		return true
	default:
		s.close(CloseSlowConsumer, "send queue full")
		return false
	}
}

func (s *Session) sendError(id string, code apierrors.Code, message string) {
	s.send(OpError, id, errorData{Code: code, Message: message}, false)
}

// lastSequence returns the last dispatch sequence number sent.
func (s *Session) lastSequence() int64 {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	return s.seq
}

// close ends the session. The first call wins. The writer goroutine flushes
// queued packets, then performs the WebSocket close handshake.
func (s *Session) close(code int, reason string) {
	s.closeOnce.Do(func() {
		s.closeCode = websocket.StatusCode(code)
		s.closeReason = reason
		close(s.done)
	})
}

func (s *Session) isClosed() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

func (s *Session) write(ctx context.Context, b []byte) error {
	wctx, cancel := context.WithTimeout(ctx, s.hub.cfg.WriteTimeout)
	defer cancel()
	return s.conn.Write(wctx, websocket.MessageText, b)
}

// writeLoop is the only goroutine that writes data frames.
func (s *Session) writeLoop(ctx context.Context) {
	defer close(s.writerDone)
	for {
		select {
		case b := <-s.out:
			if err := s.write(ctx, b); err != nil {
				s.close(int(websocket.StatusInternalError), "write failed")
			}
		case <-s.done:
			s.flush(ctx)
			_ = s.conn.Close(s.closeCode, s.closeReason)
			return
		}
	}
}

// flush writes whatever is still queued so the client sees final packets
// (errors, shutdown notices) before the close frame.
func (s *Session) flush(ctx context.Context) {
	fctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for {
		select {
		case b := <-s.out:
			if err := s.conn.Write(fctx, websocket.MessageText, b); err != nil {
				return
			}
		default:
			return
		}
	}
}

// pingLoop measures latency with WebSocket pings and drops dead connections.
func (s *Session) pingLoop(ctx context.Context) {
	t := time.NewTicker(s.hub.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-ctx.Done():
			return
		case <-t.C:
			pctx, cancel := context.WithTimeout(ctx, s.hub.cfg.HeartbeatTimeout)
			start := time.Now()
			err := s.conn.Ping(pctx)
			cancel()
			if err != nil {
				if observer, ok := s.hub.metrics.(interface{ Observe(string, time.Duration) }); ok {
					observer.Observe("websocket_latency_seconds", time.Since(start))
				}
				if ctx.Err() == nil {
					s.close(CloseHeartbeatTimeout, "ping timeout")
				}
				return
			}
			latency := time.Since(start)
			s.latency.Store(int64(latency))
			if observer, ok := s.hub.metrics.(interface{ Observe(string, time.Duration) }); ok {
				observer.Observe("websocket_latency_seconds", latency)
			}
		}
	}
}

func (s *Session) info(now time.Time, interval time.Duration) SessionInfo {
	last := time.Unix(0, s.lastHeartbeat.Load())
	missed := 0
	if interval > 0 && now.After(last) {
		missed = int(now.Sub(last) / interval)
	}
	return SessionInfo{
		SessionID:       s.ID,
		ProcessID:       s.ProcessID,
		ShardCount:      s.ShardCount,
		ShardIDs:        append([]int(nil), s.ShardIDs...),
		ConnectedAt:     s.ConnectedAt,
		LastHeartbeatAt: last,
		LatencyMillis:   s.latency.Load() / int64(time.Millisecond),
		Missed:          missed,
	}
}
