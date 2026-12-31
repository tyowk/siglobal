// Package metrics exposes low-cardinality Prometheus-compatible metrics.
package metrics

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tyowk/siglobal/internal/database"
)

// Registry combines process counters with authoritative SQLite gauges.
type Registry struct {
	db            *database.DB
	counters      map[string]*atomic.Uint64
	activeWorkers atomic.Int64
	histMu        sync.Mutex
	histograms    map[string]*histogram
}

var histogramNames = []string{
	"message_processing_seconds",
	"delivery_latency_seconds",
	"websocket_latency_seconds",
	"database_operation_seconds",
}

var histogramBounds = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

type histogram struct {
	count   uint64
	sum     float64
	buckets []uint64
}

var counterNames = []string{
	"api_requests_total",
	"messages_received_total",
	"messages_processed_total",
	"messages_rejected_total",
	"messages_delivered_total",
	"messages_failed_total",
	"gateway_connections_total",
	"gateway_disconnections_total",
	"gateway_failovers_total",
	"gateway_resume_success_total",
	"gateway_resume_failure_total",
	"gateway_heartbeat_failure_total",
	"webhook_requests_total",
	"webhook_errors_total",
	"webhook_rotations_total",
	"webhook_repairs_total",
	"delivery_retries_total",
	"delivery_deadletter_total",
	"moderation_actions_total",
}

// New creates a registry backed by the authoritative database.
func New(db *database.DB) *Registry {
	counters := make(map[string]*atomic.Uint64, len(counterNames))
	for _, name := range counterNames {
		counters[name] = new(atomic.Uint64)
	}
	histograms := make(map[string]*histogram, len(histogramNames))
	for _, name := range histogramNames {
		histograms[name] = &histogram{buckets: make([]uint64, len(histogramBounds))}
	}
	return &Registry{db: db, counters: counters, histograms: histograms}
}

// Inc records a process counter. Names are fixed to prevent unbounded labels.
func (m *Registry) Inc(name string) {
	if counter := m.counters[name]; counter != nil {
		counter.Add(1)
	}
}

// Observe records a duration in seconds in a fixed-bound, low-cardinality histogram.
func (m *Registry) Observe(name string, duration time.Duration) {
	h := m.histograms[name]
	if h == nil {
		return
	}
	value := duration.Seconds()
	if value < 0 {
		value = 0
	}
	m.histMu.Lock()
	h.count++
	h.sum += value
	for i, bound := range histogramBounds {
		if value <= bound {
			h.buckets[i]++
			break
		}
	}
	m.histMu.Unlock()
}

// SetActiveWorkers records the configured delivery worker count.
func (m *Registry) SetActiveWorkers(n int) { m.activeWorkers.Store(int64(n)) }

// Middleware counts HTTP requests without storing request-specific labels.
func (m *Registry) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.Inc("api_requests_total")
		next.ServeHTTP(w, r)
	})
}

// ServeHTTP emits Prometheus text format. Access is controlled by the router.
func (m *Registry) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := m.Render(r.Context())
	if err != nil {
		http.Error(w, "metrics unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

// Render returns one metrics snapshot in Prometheus text exposition format.
func (m *Registry) Render(ctx context.Context) ([]byte, error) {
	type sample struct {
		name, kind string
		value      int64
	}
	var samples []sample
	add := func(name, kind string, value int64) {
		samples = append(samples, sample{name: name, kind: kind, value: value})
	}
	for _, name := range counterNames {
		add("siglobal_"+name, "counter", int64(m.counters[name].Load()))
	}
	add("siglobal_active_workers", "gauge", m.activeWorkers.Load())

	queries := []struct {
		name  string
		query string
	}{
		{"siglobal_active_gateways", `SELECT count(*) FROM gateway_sessions WHERE status = 'CONNECTED'`},
		{"siglobal_registered_guilds", `SELECT count(*) FROM guilds`},
		{"siglobal_registered_channels", `SELECT count(*) FROM channels`},
		{"siglobal_active_webhooks", `SELECT count(*) FROM webhooks WHERE status = 'ACTIVE'`},
		{"siglobal_pending_deliveries", `SELECT count(*) FROM delivery_queue WHERE status IN ('PENDING', 'RETRY')`},
		{"siglobal_processing_deliveries", `SELECT count(*) FROM delivery_queue WHERE status = 'PROCESSING'`},
		{"siglobal_delivery_retry_jobs", `SELECT count(*) FROM delivery_queue WHERE status = 'RETRY'`},
		{"siglobal_delivery_deadletter_jobs", `SELECT count(*) FROM delivery_queue WHERE status = 'DEAD_LETTER'`},
		{"siglobal_pending_system_events", `SELECT count(*) FROM system_events WHERE processed_at IS NULL AND dead_lettered_at IS NULL`},
		{"siglobal_deadletter_system_events", `SELECT count(*) FROM system_events WHERE dead_lettered_at IS NOT NULL`},
		{"siglobal_oldest_pending_system_event_age_seconds", `SELECT COALESCE(MAX(CASE WHEN created_at < strftime('%s', 'now') THEN strftime('%s', 'now') - created_at ELSE 0 END), 0) FROM system_events WHERE processed_at IS NULL AND dead_lettered_at IS NULL`},
		{"siglobal_moderation_actions_retained", `SELECT count(*) FROM moderation_logs`},
	}
	for _, q := range queries {
		var value int64
		if err := m.db.Reader.QueryRowContext(ctx, q.query).Scan(&value); err != nil {
			return nil, fmt.Errorf("collect %s: %w", q.name, err)
		}
		add(q.name, "gauge", value)
	}
	stats := m.db.Writer.Stats()
	readStats := m.db.Reader.Stats()
	add("siglobal_database_connections", "gauge", int64(stats.OpenConnections+readStats.OpenConnections))

	var out []byte
	for _, s := range samples {
		out = append(out, []byte(fmt.Sprintf("# TYPE %s %s\n%s %d\n", s.name, s.kind, s.name, s.value))...)
	}
	m.histMu.Lock()
	for _, name := range histogramNames {
		h := m.histograms[name]
		out = append(out, []byte(fmt.Sprintf("# TYPE siglobal_%s histogram\n", name))...)
		var cumulative uint64
		for i, bound := range histogramBounds {
			cumulative += h.buckets[i]
			out = append(out, []byte(fmt.Sprintf("siglobal_%s_bucket{le=%q} %d\n", name, strconv.FormatFloat(bound, 'g', -1, 64), cumulative))...)
		}
		out = append(out, []byte(fmt.Sprintf("siglobal_%s_bucket{le=\"+Inf\"} %d\nsiglobal_%s_sum %s\nsiglobal_%s_count %d\n",
			name, h.count, name, strconv.FormatFloat(h.sum, 'g', -1, 64), name, h.count))...)
	}
	m.histMu.Unlock()
	return out, nil
}
