// Package middleware provides the HTTP middleware shared by all endpoints.
package middleware

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net"
	"net/http"
	"regexp"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/api/responses"
	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/requestctx"
)

// Middleware wraps an http.Handler.
type Middleware func(http.Handler) http.Handler

// Chain applies middlewares so the first one listed is the outermost.
func Chain(h http.Handler, mws ...Middleware) http.Handler {
	for _, mw := range slices.Backward(mws) {
		h = mw(h)
	}
	return h
}

// statusRecorder records the response status and size. It implements Flush
// and Hijack (via http.ResponseController) so WebSocket upgrades keep working.
type statusRecorder struct {
	http.ResponseWriter
	status int
	bytes  int
	wrote  bool
}

func (s *statusRecorder) WriteHeader(code int) {
	if !s.wrote {
		s.status = code
		s.wrote = true
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if !s.wrote {
		s.WriteHeader(http.StatusOK)
	}
	n, err := s.ResponseWriter.Write(b)
	s.bytes += n
	return n, err
}

func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }

func (s *statusRecorder) Flush() {
	_ = http.NewResponseController(s.ResponseWriter).Flush()
}

func (s *statusRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(s.ResponseWriter).Hijack()
	if err == nil && !s.wrote {
		s.status = http.StatusSwitchingProtocols
		s.wrote = true
	}
	return conn, rw, err
}

// safeRequestID limits client-supplied request IDs to a log-safe alphabet.
var safeRequestID = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

func newRequestID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand failing means the platform is broken; a timestamp keeps
		// the request traceable without panicking the server.
		return "t" + time.Now().UTC().Format("20060102T150405.000000000")
	}
	return hex.EncodeToString(b[:])
}

// RequestID attaches a request ID to the context and the X-Request-ID
// response header. A client-supplied X-Request-ID is reused only if it is
// short and made of safe characters.
func RequestID() Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id := r.Header.Get("X-Request-ID")
			if !safeRequestID.MatchString(id) {
				id = newRequestID()
			}
			w.Header().Set("X-Request-ID", id)
			next.ServeHTTP(w, r.WithContext(requestctx.WithRequestID(r.Context(), id)))
		})
	}
}

// AccessLog logs one structured line per request. It logs the path but never
// the query string or headers, which may carry credentials.
func AccessLog(log zerolog.Logger) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(rec, r)

			ev := log.Info()
			result := "ok"
			switch {
			case rec.status >= 500:
				ev, result = log.Error(), "server_error"
			case rec.status >= 400:
				result = "client_error"
			}
			ev.Str("component", "http").
				Str("operation", r.Method+" "+r.URL.Path).
				Str("request_id", requestctx.RequestID(r.Context())).
				Str("client_ip", requestctx.ClientIP(r.Context())).
				Int("status", rec.status).
				Int("bytes", rec.bytes).
				Str("result", result).
				Dur("duration", time.Since(start)).
				Msg("request")
		})
	}
}

// Recover converts a handler panic into a 500 response. The panic value and
// stack go to the log only; the client sees a generic message. It must run
// inside AccessLog so the status is recorded.
func Recover(log zerolog.Logger) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				p := recover()
				if p == nil {
					return
				}
				if p == http.ErrAbortHandler {
					panic(p) // intentional abort: let net/http handle it
				}
				log.Error().
					Str("component", "http").
					Str("operation", "panic_recovered").
					Str("request_id", requestctx.RequestID(r.Context())).
					Str("error_code", string(apierrors.InternalError)).
					Interface("panic", p).
					Bytes("stack", debug.Stack()).
					Msg("handler panicked")
				if rec, ok := w.(*statusRecorder); ok && rec.wrote {
					return // response already started; nothing safe to add
				}
				responses.Error(w, r, apierrors.InternalError, "internal server error")
			}()
			next.ServeHTTP(w, r)
		})
	}
}

// BodyLimit caps request bodies. Handlers that read past the limit get an
// error from the body reader.
func BodyLimit(maxBytes int64) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Body != nil {
				r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
			}
			next.ServeHTTP(w, r)
		})
	}
}

// SecurityHeaders sets conservative headers on every response.
func SecurityHeaders() Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h := w.Header()
			h.Set("X-Content-Type-Options", "nosniff")
			h.Set("Referrer-Policy", "no-referrer")
			next.ServeHTTP(w, r)
		})
	}
}

// AllowMethods answers other methods with a JSON 405 and an Allow header.
func AllowMethods(methods ...string) Middleware {
	allow := strings.Join(methods, ", ")
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if slices.Contains(methods, r.Method) {
				next.ServeHTTP(w, r)
				return
			}
			w.Header().Set("Allow", allow)
			responses.Error(w, r, apierrors.MethodNotAllowed, "method not allowed")
		})
	}
}

// ErrBodyTooLarge reports whether err came from exceeding BodyLimit.
func ErrBodyTooLarge(err error) bool {
	var mbe *http.MaxBytesError
	return errors.As(err, &mbe)
}
