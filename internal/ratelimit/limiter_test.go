package ratelimit

import (
	"testing"
	"time"
)

func TestTokenBucketRefillsAndBoundsMemory(t *testing.T) {
	now := time.Unix(100, 0)
	l := New(2, time.Minute)
	if ok, _ := l.Allow("a", 1, time.Second, now); !ok {
		t.Fatal("first token denied")
	}
	if ok, retry := l.Allow("a", 1, time.Second, now); ok || retry <= 0 {
		t.Fatalf("empty bucket result = %v, %v", ok, retry)
	}
	if ok, _ := l.Allow("a", 1, time.Second, now.Add(time.Second)); !ok {
		t.Fatal("refilled token denied")
	}
	l.Allow("b", 1, time.Second, now)
	l.Allow("c", 1, time.Second, now)
	if got := l.Len(); got > 2 {
		t.Fatalf("bucket count = %d, want at most 2", got)
	}
}
