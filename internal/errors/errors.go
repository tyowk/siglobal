// Package errors defines the centralized error codes returned to API clients.
//
// Codes are safe to expose. Internal diagnostic detail belongs in protected
// logs, never in a client-facing message.
package errors

import "net/http"

// Code is a stable, machine-readable error identifier.
type Code string

const (
	InvalidRequest     Code = "INVALID_REQUEST"
	Unauthorized       Code = "UNAUTHORIZED"
	Forbidden          Code = "FORBIDDEN"
	ResourceNotFound   Code = "RESOURCE_NOT_FOUND"
	MethodNotAllowed   Code = "METHOD_NOT_ALLOWED"
	ResourceConflict   Code = "RESOURCE_CONFLICT"
	PayloadTooLarge    Code = "PAYLOAD_TOO_LARGE"
	DuplicateEvent     Code = "DUPLICATE_EVENT"
	UserBanned         Code = "USER_BANNED"
	UserRestricted     Code = "USER_RESTRICTED"
	GuildSuspended     Code = "GUILD_SUSPENDED"
	ChannelSuspended   Code = "CHANNEL_SUSPENDED"
	GatewayNotOwner    Code = "GATEWAY_NOT_OWNER"
	OwnershipExpired   Code = "OWNERSHIP_EXPIRED"
	WebhookUnavailable Code = "WEBHOOK_UNAVAILABLE"
	RateLimited        Code = "RATE_LIMITED"
	MessageFiltered    Code = "MESSAGE_FILTERED"
	ServiceUnavailable Code = "SERVICE_UNAVAILABLE"
	DatabaseError      Code = "DATABASE_ERROR"
	InternalError      Code = "INTERNAL_ERROR"
)

// HTTPStatus maps a code to its HTTP status. Unknown codes map to 500.
func HTTPStatus(c Code) int {
	switch c {
	case InvalidRequest:
		return http.StatusBadRequest
	case Unauthorized:
		return http.StatusUnauthorized
	case Forbidden, UserBanned, UserRestricted, GuildSuspended, ChannelSuspended:
		return http.StatusForbidden
	case ResourceNotFound:
		return http.StatusNotFound
	case MethodNotAllowed:
		return http.StatusMethodNotAllowed
	case PayloadTooLarge:
		return http.StatusRequestEntityTooLarge
	case DuplicateEvent, GatewayNotOwner, OwnershipExpired, ResourceConflict:
		return http.StatusConflict
	case MessageFiltered:
		return http.StatusUnprocessableEntity
	case RateLimited:
		return http.StatusTooManyRequests
	case WebhookUnavailable, ServiceUnavailable:
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}
