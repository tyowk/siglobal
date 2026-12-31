// Package health implements the liveness and readiness probes.
//
// Responses never include check details: failing checks are logged, and
// clients only learn whether the service is ready.
package health

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/api/responses"
	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/requestctx"
)

// CheckFunc reports nil when its subsystem is healthy.
type CheckFunc func(ctx context.Context) error

const checkTimeout = 3 * time.Second

type namedCheck struct {
	name string
	fn   CheckFunc
}

// Registry holds readiness checks.
type Registry struct {
	log          zerolog.Logger
	mu           sync.RWMutex
	checks       []namedCheck
	shuttingDown atomic.Bool
}

// New creates an empty registry.
func New(log zerolog.Logger) *Registry {
	return &Registry{log: log}
}

// Register adds a readiness check. Components register their own check when
// they are initialized, so a missing component is never reported as healthy.
func (r *Registry) Register(name string, fn CheckFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checks = append(r.checks, namedCheck{name: name, fn: fn})
}

// SetShuttingDown makes readiness fail so load balancers stop routing traffic
// while the process drains. Liveness is unaffected.
func (r *Registry) SetShuttingDown() { r.shuttingDown.Store(true) }

// Ready runs every check and reports whether all passed.
func (r *Registry) Ready(ctx context.Context, requestID string) bool {
	if r.shuttingDown.Load() {
		return false
	}
	r.mu.RLock()
	checks := append([]namedCheck(nil), r.checks...)
	r.mu.RUnlock()

	ok := true
	for _, c := range checks {
		cctx, cancel := context.WithTimeout(ctx, checkTimeout)
		err := c.fn(cctx)
		cancel()
		if err != nil {
			ok = false
			r.log.Warn().
				Str("component", "health").
				Str("operation", "readiness_check").
				Str("request_id", requestID).
				Str("check", c.name).
				Str("result", "failing").
				Err(err).
				Msg("readiness check failed")
		}
	}
	return ok
}

// Live handles GET /health/live: the process is running.
func (r *Registry) Live(w http.ResponseWriter, req *http.Request) {
	responses.JSON(w, req, http.StatusOK, map[string]string{"status": "alive"})
}

// ReadyHandler handles GET /health/ready and GET /health.
func (r *Registry) ReadyHandler(w http.ResponseWriter, req *http.Request) {
	if !r.Ready(req.Context(), requestctx.RequestID(req.Context())) {
		responses.Error(w, req, apierrors.ServiceUnavailable, "service is not ready")
		return
	}
	responses.JSON(w, req, http.StatusOK, map[string]string{"status": "ready"})
}
