package middleware

import (
	"net/http"
	"strconv"
	"time"

	"github.com/tyowk/siglobal/internal/api/responses"
	"github.com/tyowk/siglobal/internal/auth"
	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/ratelimit"
	"github.com/tyowk/siglobal/internal/requestctx"
)

// RequestLimiter applies independent per-IP and per-API-key token buckets.
type RequestLimiter struct {
	buckets *ratelimit.Limiter
}

// NewRequestLimiter creates a bounded API request limiter.
func NewRequestLimiter(maxEntries int) *RequestLimiter {
	return &RequestLimiter{buckets: ratelimit.New(maxEntries, time.Hour)}
}

func (l *RequestLimiter) allow(p *auth.Principal, ip string, now time.Time) time.Duration {
	ok, retry := l.buckets.Allow("api-ip:"+ip, 120, time.Minute, now)
	if !ok {
		return retry
	}
	if p.Kind == auth.KindAPIKey {
		ok, retry = l.buckets.Allow("api-key:"+p.ID, 60, time.Minute, now)
		if !ok {
			return retry
		}
	}
	return 0
}

// Limit rejects an authenticated request when either API bucket is exhausted.
func (l *RequestLimiter) Limit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal := auth.PrincipalFrom(r.Context())
		if principal != nil {
			if retry := l.allow(principal, requestctx.ClientIP(r.Context()), time.Now()); retry > 0 {
				w.Header().Set("Retry-After", strconv.Itoa(int(retry/time.Second)+1))
				responses.Error(w, r, apierrors.RateLimited, "API request rate limit exceeded")
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}
