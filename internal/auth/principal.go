package auth

import "context"

// Kind says what authenticated a request.
type Kind string

const (
	KindMaster Kind = "master"
	KindAPIKey Kind = "api_key"
)

// Principal is the authenticated caller.
type Principal struct {
	Kind    Kind
	ID      string // stable identifier used in audit records
	Name    string
	OwnerID string
	all     bool // master key: every known permission, globally
	grants  []Grant
}

// ActorID is the identifier written to audit records.
func (p *Principal) ActorID() string { return p.ID }

// Can reports whether the principal holds perm for the given guild. An empty
// guildID asks about a resource that is not tied to one guild, which only a
// global grant satisfies. Authorization is deny-by-default: unknown
// permissions are always refused, even for the master key.
func (p *Principal) Can(perm Permission, guildID string) bool {
	if p == nil {
		return false
	}
	if _, ok := knownPermissions[perm]; !ok {
		return false
	}
	if p.all {
		return true
	}
	for _, g := range p.grants {
		if g.Permission != perm {
			continue
		}
		if g.GuildScope == nil {
			return true
		}
		if guildID != "" && *g.GuildScope == guildID {
			return true
		}
	}
	return false
}

// HasAny reports whether the principal holds perm in any scope. Use it at the
// route level for guild-scoped resources, then refine with Can per guild.
func (p *Principal) HasAny(perm Permission) bool {
	if p == nil {
		return false
	}
	if _, ok := knownPermissions[perm]; !ok {
		return false
	}
	if p.all {
		return true
	}
	for _, g := range p.grants {
		if g.Permission == perm {
			return true
		}
	}
	return false
}

// Scopes describes where the principal holds perm: globally, or only in the
// listed guilds. It is used to filter list results.
func (p *Principal) Scopes(perm Permission) (global bool, guilds []string) {
	if p == nil {
		return false, nil
	}
	if _, ok := knownPermissions[perm]; !ok {
		return false, nil
	}
	if p.all {
		return true, nil
	}
	for _, g := range p.grants {
		if g.Permission != perm {
			continue
		}
		if g.GuildScope == nil {
			return true, nil
		}
		guilds = append(guilds, *g.GuildScope)
	}
	return false, guilds
}

type principalKey struct{}

// WithPrincipal stores the principal in ctx.
func WithPrincipal(ctx context.Context, p *Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// PrincipalFrom returns the authenticated principal, or nil.
func PrincipalFrom(ctx context.Context) *Principal {
	p, _ := ctx.Value(principalKey{}).(*Principal)
	return p
}
