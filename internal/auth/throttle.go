package auth

import (
	"sync"
	"time"
)

// Throttle limits repeated failed authentication attempts per key (normally
// the client IP) using a fixed window. Memory is bounded.
type Throttle struct {
	mu         sync.Mutex
	entries    map[string]*throttleEntry
	limit      int
	window     time.Duration
	maxEntries int
	now        func() time.Time
}

type throttleEntry struct {
	count int
	start time.Time
}

// NewThrottle allows limit failures per window before blocking the key until
// the window ends.
func NewThrottle(limit int, window time.Duration) *Throttle {
	return &Throttle{
		entries:    make(map[string]*throttleEntry),
		limit:      limit,
		window:     window,
		maxEntries: 10000,
		now:        time.Now,
	}
}

// Allow reports whether key may attempt authentication, and if not, how long
// until it may retry.
func (t *Throttle) Allow(key string) (bool, time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	e, ok := t.entries[key]
	if !ok {
		return true, 0
	}
	elapsed := t.now().Sub(e.start)
	if elapsed >= t.window {
		delete(t.entries, key)
		return true, 0
	}
	if e.count >= t.limit {
		return false, t.window - elapsed
	}
	return true, 0
}

// Fail records a failed attempt for key.
func (t *Throttle) Fail(key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	e, ok := t.entries[key]
	if ok && now.Sub(e.start) >= t.window {
		ok = false
	}
	if !ok {
		if len(t.entries) >= t.maxEntries {
			t.purgeLocked(now)
			if len(t.entries) >= t.maxEntries {
				// Still full of live entries (a flood from many addresses):
				// drop everything rather than grow without bound.
				t.entries = make(map[string]*throttleEntry)
			}
		}
		e = &throttleEntry{start: now}
		t.entries[key] = e
	}
	e.count++
}

func (t *Throttle) purgeLocked(now time.Time) {
	for k, e := range t.entries {
		if now.Sub(e.start) >= t.window {
			delete(t.entries, k)
		}
	}
}
