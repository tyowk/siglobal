// Package ratelimit provides bounded in-memory token buckets.
package ratelimit

import (
	"math"
	"sync"
	"time"
)

type bucket struct {
	tokens   float64
	last     time.Time
	touched  time.Time
	capacity float64
	window   time.Duration
}

// Limiter stores at most maxEntries token buckets and evicts idle buckets
// before evicting the least recently touched active bucket.
type Limiter struct {
	mu         sync.Mutex
	buckets    map[string]bucket
	maxEntries int
	idleTTL    time.Duration
}

// New creates a bounded limiter.
func New(maxEntries int, idleTTL time.Duration) *Limiter {
	if maxEntries < 1 {
		maxEntries = 50000
	}
	if idleTTL <= 0 {
		idleTTL = time.Hour
	}
	return &Limiter{buckets: make(map[string]bucket), maxEntries: maxEntries, idleTTL: idleTTL}
}

// Allow consumes one token. retryAfter is non-zero when the request is denied.
func (l *Limiter) Allow(key string, capacity int, window time.Duration, now time.Time) (allowed bool, retryAfter time.Duration) {
	if capacity < 1 || window <= 0 || key == "" {
		return true, 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	b, exists := l.buckets[key]
	if !exists {
		l.makeRoom(now)
		b = bucket{tokens: float64(capacity), last: now, touched: now, capacity: float64(capacity), window: window}
	} else if b.capacity != float64(capacity) || b.window != window {
		b = bucket{tokens: float64(capacity), last: now, touched: now, capacity: float64(capacity), window: window}
	} else {
		elapsed := now.Sub(b.last).Seconds()
		if elapsed > 0 {
			b.tokens = math.Min(b.capacity, b.tokens+elapsed*b.capacity/window.Seconds())
			b.last = now
		}
		b.touched = now
	}
	if b.tokens >= 1 {
		b.tokens--
		l.buckets[key] = b
		return true, 0
	}
	l.buckets[key] = b
	return false, time.Duration((1-b.tokens)/b.capacity*float64(b.window)) + time.Nanosecond
}

func (l *Limiter) makeRoom(now time.Time) {
	if len(l.buckets) < l.maxEntries {
		return
	}
	var oldestKey string
	var oldest time.Time
	for key, b := range l.buckets {
		if now.Sub(b.touched) >= l.idleTTL {
			delete(l.buckets, key)
			if len(l.buckets) < l.maxEntries {
				return
			}
		}
		if oldestKey == "" || b.touched.Before(oldest) {
			oldestKey, oldest = key, b.touched
		}
	}
	if oldestKey != "" {
		delete(l.buckets, oldestKey)
	}
}

// Len reports the current number of cached buckets.
func (l *Limiter) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.buckets)
}
