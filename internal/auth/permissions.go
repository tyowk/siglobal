package auth

import (
	"regexp"
	"strings"
)

// Permission is a granular capability granted to an API key.
type Permission string

// All supported permissions.
const (
	GuildRead   Permission = "guild.read"
	GuildManage Permission = "guild.manage"
	GuildDelete Permission = "guild.delete"

	ChannelRead   Permission = "channel.read"
	ChannelManage Permission = "channel.manage"
	ChannelDelete Permission = "channel.delete"

	GatewayRead    Permission = "gateway.read"
	GatewayManage  Permission = "gateway.manage"
	GatewayRevoke  Permission = "gateway.revoke"
	GatewayConnect Permission = "gateway.connect"

	MessageRead   Permission = "message.read"
	MessageDelete Permission = "message.delete"
	MessageEdit   Permission = "message.edit"

	UserRead  Permission = "user.read"
	UserBan   Permission = "user.ban"
	UserUnban Permission = "user.unban"

	WebhookRead   Permission = "webhook.read"
	WebhookManage Permission = "webhook.manage"

	MetricsRead Permission = "metrics.read"
	AuditRead   Permission = "audit.read"

	ModerationRead   Permission = "moderation.read"
	ModerationManage Permission = "moderation.manage"

	APIKeyRead   Permission = "apikey.read"
	APIKeyCreate Permission = "apikey.create"
	APIKeyRevoke Permission = "apikey.revoke"

	SystemRead   Permission = "system.read"
	SystemManage Permission = "system.manage"
)

var allPermissions = []Permission{
	GuildRead, GuildManage, GuildDelete,
	ChannelRead, ChannelManage, ChannelDelete,
	GatewayRead, GatewayManage, GatewayRevoke, GatewayConnect,
	MessageRead, MessageDelete, MessageEdit,
	UserRead, UserBan, UserUnban,
	WebhookRead, WebhookManage,
	MetricsRead, AuditRead,
	ModerationRead, ModerationManage,
	APIKeyRead, APIKeyCreate, APIKeyRevoke,
	SystemRead, SystemManage,
}

var knownPermissions = func() map[Permission]struct{} {
	m := make(map[Permission]struct{}, len(allPermissions))
	for _, p := range allPermissions {
		m[p] = struct{}{}
	}
	return m
}()

// AllPermissions returns every supported permission.
func AllPermissions() []Permission {
	return append([]Permission(nil), allPermissions...)
}

// ParsePermission validates a permission name.
func ParsePermission(s string) (Permission, bool) {
	p := Permission(s)
	_, ok := knownPermissions[p]
	return p, ok
}

// Scopable reports whether the permission can be restricted to one guild.
// Permissions about network-wide resources (users, API keys, gateways,
// metrics, audit, system) are global-only.
func (p Permission) Scopable() bool {
	for _, prefix := range []string{"guild.", "channel.", "message.", "webhook.", "moderation."} {
		if strings.HasPrefix(string(p), prefix) {
			return true
		}
	}
	return false
}

var guildIDPattern = regexp.MustCompile(`^[0-9]{1,20}$`)

// ValidGuildID reports whether s looks like a Discord snowflake.
func ValidGuildID(s string) bool { return guildIDPattern.MatchString(s) }

// Grant gives one permission, either globally (GuildScope nil) or for a single
// guild.
type Grant struct {
	Permission Permission `json:"permission"`
	GuildScope *string    `json:"guild_scope"`
}
