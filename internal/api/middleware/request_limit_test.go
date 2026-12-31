package middleware

import (
	"testing"
	"time"

	"github.com/tyowk/siglobal/internal/auth"
)

func TestRequestLimiterAppliesPerIPAndPerKeyBuckets(t *testing.T) {
	limiter := NewRequestLimiter(4)
	principal := &auth.Principal{Kind: auth.KindAPIKey, ID: "apikey:1"}
	now := time.Unix(100, 0)
	for i := range 60 {
		if retry := limiter.allow(principal, "192.0.2.1", now); retry != 0 {
			t.Fatalf("request %d was unexpectedly denied: %v", i, retry)
		}
	}
	if retry := limiter.allow(principal, "192.0.2.1", now); retry <= 0 {
		t.Fatal("per-key limit did not reject request 61")
	}
	otherKey := &auth.Principal{Kind: auth.KindAPIKey, ID: "apikey:2"}
	if retry := limiter.allow(otherKey, "192.0.2.2", now); retry != 0 {
		t.Fatalf("new IP should have an independent bucket: %v", retry)
	}
}
