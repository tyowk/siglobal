package middleware

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/api/responses"
	"github.com/tyowk/siglobal/internal/auth"
	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/requestctx"
)

// Authenticator resolves a bearer token to a principal.
type Authenticator interface {
	AuthenticateBearer(ctx context.Context, token string) (*auth.Principal, error)
}

// ClientIP resolves the client address and stores it in the request context.
// X-Forwarded-For is believed only when the direct peer is a trusted proxy,
// and then the right-most address that is not itself a trusted proxy wins, so
// a client cannot spoof its address by sending its own header.
func ClientIP(trusted []netip.Prefix) Middleware {
	isTrusted := func(a netip.Addr) bool {
		for _, p := range trusted {
			if p.Contains(a) {
				return true
			}
		}
		return false
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ip := remoteIP(r.RemoteAddr)
			if peer, err := netip.ParseAddr(ip); err == nil && isTrusted(peer) {
				ip = forwardedClient(r.Header.Values("X-Forwarded-For"), isTrusted, ip)
			}
			next.ServeHTTP(w, r.WithContext(requestctx.WithClientIP(r.Context(), ip)))
		})
	}
}

func remoteIP(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	if a, err := netip.ParseAddr(host); err == nil {
		return a.Unmap().String()
	}
	return host
}

func forwardedClient(values []string, isTrusted func(netip.Addr) bool, fallback string) string {
	var hops []string
	for _, v := range values {
		hops = append(hops, strings.Split(v, ",")...)
	}
	for _, hop := range slices.Backward(hops) {
		a, err := netip.ParseAddr(strings.TrimSpace(hop))
		if err != nil {
			return fallback // garbage in the chain: do not guess
		}
		a = a.Unmap()
		if !isTrusted(a) {
			return a.String()
		}
	}
	return fallback
}

// bearerToken extracts the token from "Authorization: Bearer <token>".
// Credentials in the query string are never read.
func bearerToken(r *http.Request) (string, bool) {
	scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	token = strings.TrimSpace(token)
	if token == "" || strings.ContainsAny(token, " \t") {
		return "", false
	}
	return token, true
}

// Authenticate requires a valid bearer credential. Failed attempts are counted
// per client IP and blocked once the throttle limit is hit. All credential
// failures return the same generic 401 so they reveal nothing about why.
func Authenticate(a Authenticator, th *auth.Throttle, log zerolog.Logger) Middleware {
	return AuthenticateWithLimiter(a, th, nil, log)
}

// AuthenticateWithLimiter authenticates a bearer credential and optionally
// applies authenticated API request limits.
func AuthenticateWithLimiter(a Authenticator, th *auth.Throttle, limiter *RequestLimiter, log zerolog.Logger) Middleware {
	return func(next http.Handler) http.Handler {
		limitedNext := next
		if limiter != nil {
			limitedNext = limiter.Limit(next)
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx := r.Context()
			ip := requestctx.ClientIP(ctx)

			if ok, retry := th.Allow(ip); !ok {
				w.Header().Set("Retry-After", strconv.Itoa(int(retry/time.Second)+1))
				responses.Error(w, r, apierrors.RateLimited, "too many failed authentication attempts")
				return
			}

			token, ok := bearerToken(r)
			if !ok {
				unauthorized(w, r)
				return
			}
			p, err := a.AuthenticateBearer(ctx, token)
			switch {
			case errors.Is(err, auth.ErrInvalidCredentials):
				th.Fail(ip)
				log.Warn().
					Str("component", "auth").
					Str("operation", "authenticate").
					Str("request_id", requestctx.RequestID(ctx)).
					Str("client_ip", ip).
					Str("result", "invalid_credentials").
					Str("error_code", string(apierrors.Unauthorized)).
					Msg("authentication failed")
				unauthorized(w, r)
				return
			case err != nil:
				log.Error().
					Str("component", "auth").
					Str("operation", "authenticate").
					Str("request_id", requestctx.RequestID(ctx)).
					Str("error_code", string(apierrors.InternalError)).
					Err(err).
					Msg("authentication error")
				responses.Error(w, r, apierrors.InternalError, "internal server error")
				return
			}
			authenticated := r.WithContext(auth.WithPrincipal(ctx, p))
			limitedNext.ServeHTTP(w, authenticated)
		})
	}
}

func unauthorized(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	responses.Error(w, r, apierrors.Unauthorized, "invalid or missing credentials")
}

// Require refuses requests whose principal lacks perm as a global (not
// guild-limited) permission. It must run after Authenticate.
func Require(perm auth.Permission) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p := auth.PrincipalFrom(r.Context())
			if !p.Can(perm, "") {
				responses.Error(w, r, apierrors.Forbidden, "missing required permission")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// RequireAny refuses requests whose principal does not hold perm in any scope
// (global or limited to some guild). Handlers then check the specific guild.
func RequireAny(perm auth.Permission) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !auth.PrincipalFrom(r.Context()).HasAny(perm) {
				responses.Error(w, r, apierrors.Forbidden, "missing required permission")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
