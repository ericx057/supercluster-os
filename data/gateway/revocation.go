package gateway

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Presence of <ns>+prefix+<id> means revoked.
const (
	RevokedAgentPrefix = "/revoked/agent/"
	RevokedJTIPrefix   = "/revoked/jti/"

	// Disjoint from the revocation prefixes ("-" vs "/" after "/revoked"), so history never
	// appears in the revocation fetch.
	RevokedHistoryPrefix = "/revoked-history/agent/"

	// An agent token issued strictly before the RFC3339 watermark is refused, so a rotation
	// kills tokens from the old secret while the new secret keeps working.
	RevokedBeforePrefix = "/revoked-before/agent/"

	// Presence refuses every agent token, and every descendant, owned by that user.
	RevokedOwnerPrefix = "/revoked/owner/"
)

// Implementations must fail closed: unable to answer means revoked.
type RevocationChecker interface {
	// issuedAt is the token's iat, needed to apply a rotation watermark.
	Revoked(ctx context.Context, agentID, jti string, issuedAt time.Time) bool
}

// verifyBearer refuses a non-empty owner when the checker does not implement this.
// Implementations must fail closed.
type OwnerRevocationChecker interface {
	OwnerRevoked(ctx context.Context, owner string) bool
}

type RevocationSet struct {
	AgentIDs []string
	JTIs     []string
	Owners   []string
	// A token whose iat is strictly before its agent's entry is refused.
	NotBefore map[string]time.Time
}

type RevocationFetch func(ctx context.Context) (RevocationSet, error)

type CachedRevocations struct {
	fetch    RevocationFetch
	interval time.Duration
	maxStale time.Duration
	now      func() time.Time

	mu        sync.RWMutex
	agents    map[string]struct{}
	jtis      map[string]struct{}
	owners    map[string]struct{}
	notBefore map[string]time.Time
	fetchedAt time.Time
}

// A zero interval or maxStale, or a nil fetch or now, is rejected.
func NewCachedRevocations(fetch RevocationFetch, interval, maxStale time.Duration, now func() time.Time) (*CachedRevocations, error) {
	if fetch == nil || now == nil || interval <= 0 || maxStale <= 0 {
		return nil, errors.New("gateway: revocations require fetch, now, interval>0, maxStale>0")
	}
	return &CachedRevocations{
		fetch: fetch, interval: interval, maxStale: maxStale, now: now,
		agents: map[string]struct{}{}, jtis: map[string]struct{}{},
		owners: map[string]struct{}{}, notBefore: map[string]time.Time{},
	}, nil
}

func (c *CachedRevocations) Refresh(ctx context.Context) error {
	set, err := c.fetch(ctx)
	if err != nil {
		return err
	}
	agents := make(map[string]struct{}, len(set.AgentIDs))
	for _, a := range set.AgentIDs {
		agents[a] = struct{}{}
	}
	jtis := make(map[string]struct{}, len(set.JTIs))
	for _, j := range set.JTIs {
		jtis[j] = struct{}{}
	}
	owners := make(map[string]struct{}, len(set.Owners))
	for _, o := range set.Owners {
		owners[o] = struct{}{}
	}
	notBefore := make(map[string]time.Time, len(set.NotBefore))
	for k, v := range set.NotBefore {
		notBefore[k] = v
	}
	c.mu.Lock()
	c.agents, c.jtis, c.owners, c.notBefore, c.fetchedAt = agents, jtis, owners, notBefore, c.now()
	c.mu.Unlock()
	return nil
}

// Fetch errors are swallowed: Revoked's staleness ceiling turns persistent failure into deny-all.
func (c *CachedRevocations) Run(ctx context.Context) {
	t := time.NewTicker(c.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_ = c.Refresh(ctx)
		}
	}
}

// Zero until the first successful Refresh.
func (c *CachedRevocations) Counts() (agents, jtis int) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.agents), len(c.jtis)
}

// A zero issuedAt skips only the watermark, for re-checks below the edge. validateAgentClaims
// refuses agent tokens without iat, so a verified token never passes zero.
func (c *CachedRevocations) Revoked(_ context.Context, agentID, jti string, issuedAt time.Time) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.staleLocked() {
		return true // cannot answer → revoked (agents only reach here)
	}
	if agentID != "" {
		if _, ok := c.agents[agentID]; ok {
			return true
		}
		if watermark, ok := c.notBefore[agentID]; ok && !issuedAt.IsZero() {
			// Second granularity: a token minted in the rotation's second survives.
			if issuedAt.Before(watermark) {
				return true
			}
		}
	}
	if jti != "" {
		if _, ok := c.jtis[jti]; ok {
			return true
		}
	}
	return false
}

// A stale cache treats every owner as disabled.
func (c *CachedRevocations) OwnerRevoked(_ context.Context, owner string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.staleLocked() {
		return true
	}
	_, ok := c.owners[owner]
	return ok
}

// Callers hold c.mu.
func (c *CachedRevocations) staleLocked() bool {
	return c.fetchedAt.IsZero() || c.now().Sub(c.fetchedAt) > c.maxStale
}

func (c *CachedRevocations) NotBeforeCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.notBefore)
}
