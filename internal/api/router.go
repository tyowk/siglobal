// Package api assembles the HTTP router and shared middleware.
package api

import (
	"net/http"
	"net/netip"
	"sort"
	"strings"

	"github.com/rs/zerolog"

	"github.com/tyowk/siglobal/internal/api/handlers"
	"github.com/tyowk/siglobal/internal/api/middleware"
	"github.com/tyowk/siglobal/internal/api/responses"
	"github.com/tyowk/siglobal/internal/auth"
	"github.com/tyowk/siglobal/internal/delivery"
	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/gateway"
	"github.com/tyowk/siglobal/internal/health"
	"github.com/tyowk/siglobal/internal/message"
	"github.com/tyowk/siglobal/internal/metrics"
	"github.com/tyowk/siglobal/internal/moderation"
	"github.com/tyowk/siglobal/internal/registry"
	"github.com/tyowk/siglobal/internal/routing"
	"github.com/tyowk/siglobal/internal/webhook"
)

// maxBodyBytes is the default request body limit. Endpoints that need more
// must opt in explicitly.
const maxBodyBytes = 1 << 20

// Deps are the collaborators handlers need.
type Deps struct {
	Log             zerolog.Logger
	Health          *health.Registry
	Auth            *auth.Service
	Throttle        *auth.Throttle
	TrustedProxies  []netip.Prefix
	CacheMaxEntries int
	// Gateway serves the WebSocket endpoint. Nil disables it.
	Gateway *gateway.Hub
	// Registry backs the guild and channel endpoints. Nil disables them.
	Registry *registry.Service
	// Webhooks backs the webhook endpoints. Nil disables them.
	Webhooks *webhook.Manager
	// Messages backs the read-only message endpoints. Nil disables them.
	Messages *message.Store
	// Moderation backs user bans and guild restrictions. Nil disables them.
	Moderation *moderation.Service
	// Metrics exposes protected Prometheus-compatible output. Nil disables it.
	Metrics *metrics.Registry
	// Deliveries backs operator delivery reconciliation. Nil disables it.
	Deliveries *delivery.Engine
	// Routing backs the network exclusion endpoints. Nil disables them.
	Routing *routing.Router
}

// NewRouter returns the root handler with all middleware applied.
func NewRouter(d Deps) http.Handler {
	mux := http.NewServeMux()
	readOnly := middleware.AllowMethods(http.MethodGet, http.MethodHead)

	// Probes are public. They are served at the root and under the
	// /v1 base path.
	for _, prefix := range []string{"", "/v1"} {
		mux.Handle(prefix+"/health", readOnly(http.HandlerFunc(d.Health.ReadyHandler)))
		mux.Handle(prefix+"/health/live", readOnly(http.HandlerFunc(d.Health.Live)))
		mux.Handle(prefix+"/health/ready", readOnly(http.HandlerFunc(d.Health.ReadyHandler)))
	}

	// Every other endpoint goes through secured(), which authenticates the
	// caller and declares the one permission the endpoint requires. There is no
	// other way to register an administrative route.
	authn := middleware.AuthenticateWithLimiter(d.Auth, d.Throttle, middleware.NewRequestLimiter(d.CacheMaxEntries), d.Log)
	secured := func(perm auth.Permission, h http.HandlerFunc) http.Handler {
		return authn(middleware.Require(perm)(h))
	}

	keys := &handlers.APIKeys{Auth: d.Auth, Log: d.Log}
	mux.Handle("/v1/apikeys", methods(map[string]http.Handler{
		http.MethodGet:  secured(auth.APIKeyRead, keys.List),
		http.MethodPost: secured(auth.APIKeyCreate, keys.Create),
	}))
	mux.Handle("/v1/apikeys/{key_id}", methods(map[string]http.Handler{
		http.MethodGet:    secured(auth.APIKeyRead, keys.Get),
		http.MethodPatch:  secured(auth.APIKeyCreate, keys.Update),
		http.MethodDelete: secured(auth.APIKeyRevoke, keys.Revoke),
	}))

	gws := &handlers.Gateways{Auth: d.Auth, Log: d.Log}
	if d.Gateway != nil {
		gws.Sessions = d.Gateway
		gws.OnRevoked = d.Gateway.RevokeGateway
		// The WebSocket authenticates inside the protocol (identify), so the
		// upgrade itself is not behind the bearer middleware.
		mux.Handle("/v1/gateway", readOnly(d.Gateway))
	}
	mux.Handle("/v1/gateways", methods(map[string]http.Handler{
		http.MethodGet:  secured(auth.GatewayRead, gws.List),
		http.MethodPost: secured(auth.GatewayManage, gws.Create),
	}))
	mux.Handle("/v1/gateways/{gateway_id}", methods(map[string]http.Handler{
		http.MethodGet:    secured(auth.GatewayRead, gws.Get),
		http.MethodPatch:  secured(auth.GatewayManage, gws.Update),
		http.MethodDelete: secured(auth.GatewayRevoke, gws.Revoke),
	}))

	if d.Registry != nil {
		reg := &handlers.Registry{Service: d.Registry, Log: d.Log}
		if d.Gateway != nil {
			reg.Apply = d.Gateway.ApplyRegistryEffects
		}
		// Guild and channel routes check the permission for the specific guild
		// in the handler, so the route only requires it in some scope.
		securedAny := func(perm auth.Permission, h http.HandlerFunc) http.Handler {
			return authn(middleware.RequireAny(perm)(h))
		}
		mux.Handle("/v1/guilds", methods(map[string]http.Handler{
			http.MethodGet:  securedAny(auth.GuildRead, reg.ListGuilds),
			http.MethodPost: securedAny(auth.GuildManage, reg.CreateGuild),
		}))
		mux.Handle("/v1/guilds/{guild_id}", methods(map[string]http.Handler{
			http.MethodGet:    securedAny(auth.GuildRead, reg.GetGuild),
			http.MethodPatch:  securedAny(auth.GuildManage, reg.UpdateGuild),
			http.MethodDelete: securedAny(auth.GuildDelete, reg.DeleteGuild),
		}))
		mux.Handle("/v1/guilds/{guild_id}/channels/{channel_id}", methods(map[string]http.Handler{
			http.MethodPut: securedAny(auth.GuildManage, reg.RegisterGuildChannel),
		}))
		mux.Handle("/v1/guilds/{guild_id}/gateways", methods(map[string]http.Handler{
			http.MethodGet:  securedAny(auth.GuildRead, reg.ListGuildGateways),
			http.MethodPost: securedAny(auth.GuildManage, reg.AddGuildGateway),
		}))
		mux.Handle("/v1/guilds/{guild_id}/gateways/{gateway_id}", methods(map[string]http.Handler{
			http.MethodDelete: securedAny(auth.GuildManage, reg.RemoveGuildGateway),
		}))
		mux.Handle("/v1/channels", methods(map[string]http.Handler{
			http.MethodGet:  securedAny(auth.ChannelRead, reg.ListChannels),
			http.MethodPost: securedAny(auth.ChannelManage, reg.CreateChannel),
		}))
		mux.Handle("/v1/channels/{channel_id}", methods(map[string]http.Handler{
			http.MethodGet:    securedAny(auth.ChannelRead, reg.GetChannel),
			http.MethodPatch:  securedAny(auth.ChannelManage, reg.UpdateChannel),
			http.MethodDelete: securedAny(auth.ChannelDelete, reg.DeleteChannel),
		}))
	}

	if d.Webhooks != nil && d.Registry != nil {
		wh := &handlers.Webhooks{Manager: d.Webhooks, Registry: d.Registry, Log: d.Log}
		securedAny := func(perm auth.Permission, h http.HandlerFunc) http.Handler {
			return authn(middleware.RequireAny(perm)(h))
		}
		mux.Handle("/v1/webhooks", methods(map[string]http.Handler{
			http.MethodGet: securedAny(auth.WebhookRead, wh.List),
		}))
		mux.Handle("/v1/webhooks/register", methods(map[string]http.Handler{
			http.MethodPost: securedAny(auth.WebhookManage, wh.Register),
		}))
		mux.Handle("/v1/webhooks/{webhook_id}", methods(map[string]http.Handler{
			http.MethodGet:    securedAny(auth.WebhookRead, wh.Get),
			http.MethodDelete: securedAny(auth.WebhookManage, wh.Delete),
		}))
		mux.Handle("/v1/webhooks/{webhook_id}/repair", methods(map[string]http.Handler{
			http.MethodPost: securedAny(auth.WebhookManage, wh.Repair),
		}))
	}

	if d.Messages != nil {
		msgs := &handlers.Messages{Store: d.Messages, Log: d.Log}
		securedAny := func(perm auth.Permission, h http.HandlerFunc) http.Handler {
			return authn(middleware.RequireAny(perm)(h))
		}
		// Editing and deleting messages (PATCH, DELETE) arrive with moderation.
		mux.Handle("/v1/messages", methods(map[string]http.Handler{
			http.MethodGet: securedAny(auth.MessageRead, msgs.List),
		}))
		mux.Handle("/v1/messages/{message_id}", methods(map[string]http.Handler{
			http.MethodGet:    securedAny(auth.MessageRead, msgs.Get),
			http.MethodPatch:  securedAny(auth.MessageEdit, msgs.Edit),
			http.MethodDelete: securedAny(auth.MessageDelete, msgs.Delete),
		}))
	}

	if d.Moderation != nil {
		users := &handlers.Users{Service: d.Moderation, Log: d.Log}
		securedAny := func(perm auth.Permission, h http.HandlerFunc) http.Handler {
			return authn(middleware.RequireAny(perm)(h))
		}
		mux.Handle("/v1/users/{user_id}", methods(map[string]http.Handler{
			http.MethodGet: secured(auth.UserRead, users.Get),
		}))
		mux.Handle("/v1/users/{user_id}/bans", methods(map[string]http.Handler{
			http.MethodGet: secured(auth.UserRead, users.ListBans),
		}))
		mux.Handle("/v1/users/{user_id}/ban", methods(map[string]http.Handler{
			http.MethodPost:   secured(auth.UserBan, users.Ban),
			http.MethodDelete: secured(auth.UserUnban, users.Unban),
		}))
		mux.Handle("/v1/guilds/{guild_id}/users/{user_id}/restriction", methods(map[string]http.Handler{
			http.MethodPost:   securedAny(auth.ModerationManage, users.Restrict),
			http.MethodDelete: securedAny(auth.ModerationManage, users.Unrestrict),
		}))
		mux.Handle("/v1/channels/{channel_id}/users/{user_id}/restriction", methods(map[string]http.Handler{
			http.MethodPost:   securedAny(auth.ModerationManage, users.RestrictChannel),
			http.MethodDelete: securedAny(auth.ModerationManage, users.UnrestrictChannel),
		}))
	}

	if d.Metrics != nil {
		mux.Handle("/metrics", methods(map[string]http.Handler{
			http.MethodGet: secured(auth.MetricsRead, http.HandlerFunc(d.Metrics.ServeHTTP)),
		}))
	}

	if d.Deliveries != nil {
		deliveryOps := &handlers.Deliveries{Engine: d.Deliveries, Log: d.Log}
		mux.Handle("/v1/deliveries/unknown", methods(map[string]http.Handler{
			http.MethodGet: secured(auth.SystemRead, deliveryOps.ListUnknown),
		}))
		mux.Handle("/v1/deliveries/{queue_id}/reconcile", methods(map[string]http.Handler{
			http.MethodPost: secured(auth.SystemManage, deliveryOps.Reconcile),
		}))
	}

	if d.Routing != nil {
		rt := &handlers.Routing{Router: d.Routing, Log: d.Log}
		// Network policy is an operator concern: global system permissions only.
		mux.Handle("/v1/routing/exclusions", methods(map[string]http.Handler{
			http.MethodGet:  secured(auth.SystemRead, rt.ListExclusions),
			http.MethodPost: secured(auth.SystemManage, rt.CreateExclusion),
		}))
		mux.Handle("/v1/routing/exclusions/{exclusion_id}", methods(map[string]http.Handler{
			http.MethodDelete: secured(auth.SystemManage, rt.DeleteExclusion),
		}))
	}

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		responses.Error(w, r, apierrors.ResourceNotFound, "the requested resource does not exist")
	})

	h := middleware.Chain(mux,
		middleware.SecurityHeaders(),
		middleware.RequestID(),
		middleware.ClientIP(d.TrustedProxies),
		middleware.AccessLog(d.Log),
		middleware.Recover(d.Log),
		middleware.BodyLimit(maxBodyBytes),
	)
	if d.Metrics != nil {
		h = d.Metrics.Middleware(h)
	}
	return h
}

// methods dispatches by HTTP method and answers other methods with a JSON 405
// and an Allow header.
func methods(byMethod map[string]http.Handler) http.Handler {
	allowed := make([]string, 0, len(byMethod))
	for m := range byMethod {
		allowed = append(allowed, m)
	}
	sort.Strings(allowed)
	allow := strings.Join(allowed, ", ")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h, ok := byMethod[r.Method]; ok {
			h.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Allow", allow)
		responses.Error(w, r, apierrors.MethodNotAllowed, "method not allowed")
	})
}
