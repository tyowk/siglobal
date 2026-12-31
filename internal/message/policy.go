package message

import (
	"strings"
	"time"

	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/ratelimit"
)

// Policy configures built-in message frequency and content checks.
type Policy struct {
	UserBurst     int
	UserWindow    time.Duration
	GuildBurst    int
	GuildWindow   time.Duration
	ChannelBurst  int
	ChannelWindow time.Duration
	BlockedTerms  []string
}

func defaultPolicy() Policy {
	return Policy{
		UserBurst: 5, UserWindow: 10 * time.Second,
		GuildBurst: 100, GuildWindow: 10 * time.Second,
		ChannelBurst: 25, ChannelWindow: 10 * time.Second,
	}
}

func (p *Processor) SetPolicy(policy Policy, cacheMaxEntries int) {
	defaults := defaultPolicy()
	if policy.UserBurst <= 0 {
		policy.UserBurst = defaults.UserBurst
	}
	if policy.UserWindow <= 0 {
		policy.UserWindow = defaults.UserWindow
	}
	if policy.GuildBurst <= 0 {
		policy.GuildBurst = defaults.GuildBurst
	}
	if policy.GuildWindow <= 0 {
		policy.GuildWindow = defaults.GuildWindow
	}
	if policy.ChannelBurst <= 0 {
		policy.ChannelBurst = defaults.ChannelBurst
	}
	if policy.ChannelWindow <= 0 {
		policy.ChannelWindow = defaults.ChannelWindow
	}
	terms := make([]string, 0, len(policy.BlockedTerms))
	for _, term := range policy.BlockedTerms {
		if term = strings.ToLower(strings.TrimSpace(term)); term != "" {
			terms = append(terms, term)
		}
	}
	p.policy = policy
	p.policy.BlockedTerms = terms
	p.rateLimiter = ratelimit.New(cacheMaxEntries, time.Hour)
}

func (p *Processor) checkPolicy(n *Normalized, now time.Time) *Rejection {
	for _, term := range p.policy.BlockedTerms {
		if strings.Contains(strings.ToLower(n.Content), term) {
			return rejectCode(apierrors.MessageFiltered, "message content is not allowed")
		}
	}
	limits := []struct {
		key      string
		capacity int
		window   time.Duration
	}{
		{"user:" + n.Author.ID, p.policy.UserBurst, p.policy.UserWindow},
		{"guild:" + n.GuildID, p.policy.GuildBurst, p.policy.GuildWindow},
		{"channel:" + n.ChannelID, p.policy.ChannelBurst, p.policy.ChannelWindow},
	}
	for _, limit := range limits {
		if allowed, _ := p.rateLimiter.Allow(limit.key, limit.capacity, limit.window, now); !allowed {
			return rejectCode(apierrors.RateLimited, "message rate limit exceeded")
		}
	}
	return nil
}
