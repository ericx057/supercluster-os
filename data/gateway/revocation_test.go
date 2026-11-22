package gateway

import (
	"context"
	"crypto/x509"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

var testIat = time.Unix(1_700_000_000, 0).UTC()

type verifierFunc func(ctx context.Context, bearer string) (Principal, error)

func (f verifierFunc) Verify(ctx context.Context, bearer string) (Principal, error) {
	return f(ctx, bearer)
}

type staticRevocations struct {
	agents map[string]bool
	jtis   map[string]bool
}

func (s staticRevocations) Revoked(_ context.Context, agentID, jti string, _ time.Time) bool {
	return s.agents[agentID] || s.jtis[jti]
}

func agentCertChain(t *testing.T) []*x509.Certificate {
	t.Helper()
	return []*x509.Certificate{makeCert(t, []string{"agent.example.com"})}
}

func TestCachedRevocations_RefreshAndRevoke(t *testing.T) {
	revoked := atomic.Bool{}
	fetch := func(ctx context.Context) (RevocationSet, error) {
		if revoked.Load() {
			return RevocationSet{AgentIDs: []string{"agent-9"}, JTIs: []string{"jti-9"}}, nil
		}
		return RevocationSet{}, nil
	}
	now := time.Now()
	cr, err := NewCachedRevocations(fetch, 5*time.Second, time.Minute, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if err := cr.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if cr.Revoked(context.Background(), "agent-9", "", testIat) {
		t.Fatal("not yet revoked")
	}
	revoked.Store(true)
	if err := cr.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !cr.Revoked(context.Background(), "agent-9", "", testIat) {
		t.Fatal("agent-9 must be revoked after refresh (propagation SLO = one poll)")
	}
	if !cr.Revoked(context.Background(), "other", "jti-9", testIat) {
		t.Fatal("jti revocation must hold")
	}
}

func TestCountsReportFetchedSetSizes(t *testing.T) {
	fetch := func(ctx context.Context) (RevocationSet, error) {
		return RevocationSet{AgentIDs: []string{"agent-1", "agent-2", "agent-3"}, JTIs: []string{"jti-1"}}, nil
	}
	cr, err := NewCachedRevocations(fetch, 5*time.Second, time.Minute, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if a, j := cr.Counts(); a != 0 || j != 0 {
		t.Fatalf("counts before first refresh must be zero, got agents=%d jtis=%d", a, j)
	}
	if err := cr.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if a, j := cr.Counts(); a != 3 || j != 1 {
		t.Fatalf("Counts must report fetched set sizes, got agents=%d jtis=%d (want 3,1)", a, j)
	}
}

func TestCachedRevocations_StalenessFailsClosed(t *testing.T) {
	fetch := func(ctx context.Context) (RevocationSet, error) { return RevocationSet{}, nil }
	now := time.Now()
	cr, err := NewCachedRevocations(fetch, 5*time.Second, time.Minute, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	_ = cr.Refresh(context.Background())
	now = now.Add(2 * time.Minute)
	if !cr.Revoked(context.Background(), "any-agent", "any-jti", testIat) {
		t.Fatal("stale revocation set must fail closed (treat agents as revoked)")
	}
}

func TestCachedRevocations_RefreshPropagatesFetchError(t *testing.T) {
	boom := errors.New("etcd down")
	cr, err := NewCachedRevocations(
		func(context.Context) (RevocationSet, error) { return RevocationSet{}, boom },
		time.Second, time.Minute, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if err := cr.Refresh(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("Refresh must propagate the fetch error, got %v", err)
	}
}

func TestCachedRevocations_RunPollsUntilCancel(t *testing.T) {
	called := make(chan struct{}, 1)
	fetch := func(context.Context) (RevocationSet, error) {
		select {
		case called <- struct{}{}:
		default:
		}
		return RevocationSet{}, nil
	}
	cr, err := NewCachedRevocations(fetch, time.Millisecond, time.Minute, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { cr.Run(ctx); close(done) }()
	select {
	case <-called:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("Run did not poll within 1s")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return after ctx cancel")
	}
}

func TestCachedRevocations_ConstructorFailsClosed(t *testing.T) {
	if _, err := NewCachedRevocations(nil, time.Second, time.Minute, time.Now); err == nil {
		t.Fatal("nil fetch must be rejected")
	}
	if _, err := NewCachedRevocations(func(context.Context) (RevocationSet, error) { return RevocationSet{}, nil }, 0, time.Minute, time.Now); err == nil {
		t.Fatal("zero interval must be rejected")
	}
}

func TestAuthenticator_AgentDeniedWithoutRevocations(t *testing.T) {
	v := verifierFunc(func(ctx context.Context, bearer string) (Principal, error) {
		return Principal{Subject: "s", Tenant: "t", AgentID: "a1", ScopeSources: []string{"src"}}, nil
	})
	a, err := NewAuthenticator(v, []string{"agent.example.com"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.Check(context.Background(), agentCertChain(t), "bearer-token")
	if err == nil {
		t.Fatal("agent token with nil RevocationChecker must be denied")
	}
}

func TestAuthenticator_RevokedAgentDenied(t *testing.T) {
	v := verifierFunc(func(ctx context.Context, bearer string) (Principal, error) {
		return Principal{Subject: "s", Tenant: "t", AgentID: "a1", JTI: "j1", ScopeSources: []string{"src"}}, nil
	})
	rev := staticRevocations{agents: map[string]bool{"a1": true}}
	a, err := NewAuthenticator(v, []string{"agent.example.com"}, rev)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Check(context.Background(), agentCertChain(t), "bearer-token"); err == nil {
		t.Fatal("revoked agent must be denied")
	}
}

func TestAuthenticator_LiveAgentPasses(t *testing.T) {
	v := verifierFunc(func(ctx context.Context, bearer string) (Principal, error) {
		return Principal{Subject: "s", Tenant: "t", AgentID: "a1", JTI: "j1", ScopeSources: []string{"src"}}, nil
	})
	rev := staticRevocations{agents: map[string]bool{}}
	a, err := NewAuthenticator(v, []string{"agent.example.com"}, rev)
	if err != nil {
		t.Fatal(err)
	}
	p, err := a.Check(context.Background(), agentCertChain(t), "bearer-token")
	if err != nil {
		t.Fatalf("live agent must pass: %v", err)
	}
	if p.AgentID != "a1" || p.SAN != "agent.example.com" || len(p.ScopeSources) != 1 {
		t.Fatalf("agent claims not carried onto principal: %+v", p)
	}
}

func TestRevokedAppliesTheRotationWatermark(t *testing.T) {
	rotatedAt := time.Date(2026, 8, 28, 12, 0, 0, 0, time.UTC)
	fetch := func(context.Context) (RevocationSet, error) {
		return RevocationSet{NotBefore: map[string]time.Time{"copilot": rotatedAt}}, nil
	}
	cr, err := NewCachedRevocations(fetch, time.Second, time.Minute, func() time.Time { return rotatedAt })
	if err != nil {
		t.Fatal(err)
	}
	if err := cr.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}

	if !cr.Revoked(context.Background(), "copilot", "", rotatedAt.Add(-time.Second)) {
		t.Error("a token issued BEFORE the rotation must be refused")
	}
	if cr.Revoked(context.Background(), "copilot", "", rotatedAt.Add(time.Second)) {
		t.Error("a token issued AFTER the rotation must be accepted")
	}
	if cr.Revoked(context.Background(), "copilot", "", rotatedAt) {
		t.Error("a token issued in the same second as the rotation must survive")
	}
	if cr.Revoked(context.Background(), "other", "", rotatedAt.Add(-time.Hour)) {
		t.Error("an agent with no watermark must be unaffected")
	}
	if got := cr.NotBeforeCount(); got != 1 {
		t.Errorf("NotBeforeCount = %d, want 1", got)
	}
}

func TestRevokedZeroIatSkipsTheWatermarkButNotTheKillSwitch(t *testing.T) {
	at := time.Date(2026, 8, 28, 12, 0, 0, 0, time.UTC)
	fetch := func(context.Context) (RevocationSet, error) {
		return RevocationSet{
			AgentIDs:  []string{"killed"},
			NotBefore: map[string]time.Time{"rotated": at},
		}, nil
	}
	cr, err := NewCachedRevocations(fetch, time.Second, time.Minute, func() time.Time { return at })
	if err != nil {
		t.Fatal(err)
	}
	if err := cr.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if cr.Revoked(context.Background(), "rotated", "", time.Time{}) {
		t.Error("a zero iat must skip the watermark, not deny the agent")
	}
	if !cr.Revoked(context.Background(), "killed", "", time.Time{}) {
		t.Error("a zero iat must still get the agent kill switch")
	}
}

func TestRevokedStalenessOutranksTheWatermark(t *testing.T) {
	at := time.Date(2026, 8, 28, 12, 0, 0, 0, time.UTC)
	now := at
	fetch := func(context.Context) (RevocationSet, error) {
		return RevocationSet{NotBefore: map[string]time.Time{"copilot": at}}, nil
	}
	cr, err := NewCachedRevocations(fetch, time.Second, time.Minute, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if err := cr.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	now = at.Add(2 * time.Minute)
	if !cr.Revoked(context.Background(), "copilot", "", at.Add(time.Hour)) {
		t.Error("a stale cache must deny even a token issued after the watermark")
	}
}

func TestRefreshReplacesTheWatermarkMapWholesale(t *testing.T) {
	at := time.Date(2026, 8, 28, 12, 0, 0, 0, time.UTC)
	set := RevocationSet{NotBefore: map[string]time.Time{"copilot": at}}
	cr, err := NewCachedRevocations(func(context.Context) (RevocationSet, error) { return set, nil },
		time.Second, time.Minute, func() time.Time { return at })
	if err != nil {
		t.Fatal(err)
	}
	if err := cr.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !cr.Revoked(context.Background(), "copilot", "", at.Add(-time.Second)) {
		t.Fatal("setup: the watermark should be in force")
	}
	set = RevocationSet{}
	if err := cr.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if cr.Revoked(context.Background(), "copilot", "", at.Add(-time.Second)) {
		t.Error("a dropped watermark must stop being enforced")
	}
	if got := cr.NotBeforeCount(); got != 0 {
		t.Errorf("NotBeforeCount = %d after the watermark vanished, want 0", got)
	}
}

func TestCachedRevocations_OwnerRevoked(t *testing.T) {
	now := time.Now()
	fetch := func(context.Context) (RevocationSet, error) {
		return RevocationSet{Owners: []string{"u1"}}, nil
	}
	cr, err := NewCachedRevocations(fetch, 5*time.Second, time.Minute, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if !cr.OwnerRevoked(ctx, "u2") {
		t.Fatal("a cache that has never refreshed must fail closed")
	}
	if err := cr.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, owner string
		advance     time.Duration
		want        bool
	}{
		{"disabled owner", "u1", 0, true},
		{"live owner", "u2", 0, false},
		{"stale cache denies a live owner", "u2", 2 * time.Minute, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now = now.Add(tc.advance)
			if got := cr.OwnerRevoked(ctx, tc.owner); got != tc.want {
				t.Fatalf("OwnerRevoked(%q) = %v, want %v", tc.owner, got, tc.want)
			}
		})
	}
}

func TestRefreshReplacesTheOwnerSetWholesale(t *testing.T) {
	owners := []string{"u1"}
	fetch := func(context.Context) (RevocationSet, error) { return RevocationSet{Owners: owners}, nil }
	cr, _ := NewCachedRevocations(fetch, time.Second, time.Minute, time.Now)
	ctx := context.Background()
	_ = cr.Refresh(ctx)
	owners = nil
	_ = cr.Refresh(ctx)
	if cr.OwnerRevoked(ctx, "u1") {
		t.Fatal("a re-enabled owner must clear on the next refresh")
	}
}

type ownerRevocations struct {
	staticRevocations
	owners map[string]bool
}

func (o ownerRevocations) OwnerRevoked(_ context.Context, owner string) bool { return o.owners[owner] }

type staleOwners struct {
	staticRevocations
	cr *CachedRevocations
}

func (s staleOwners) OwnerRevoked(ctx context.Context, owner string) bool {
	return s.cr.OwnerRevoked(ctx, owner)
}

func TestVerifyBearerOwner(t *testing.T) {
	cases := []struct {
		name         string
		p            Principal
		ownerRevoked bool
		noOwnerCheck bool
		stale        bool
		wantErr      bool
	}{
		{"live owner", Principal{AgentID: "a", Owner: "u1", IssuedAt: testIat}, false, false, false, false},
		{"revoked owner", Principal{AgentID: "a", Owner: "u1", IssuedAt: testIat}, true, false, false, true},
		{"child of revoked owner", Principal{AgentID: "sub-x", ParentAgentID: "a", RootAgentID: "a", ParentJTI: "pj", RootJTI: "pj", Owner: "u1", IssuedAt: testIat}, true, false, false, true},
		{"stale cache", Principal{AgentID: "a", Owner: "u1", IssuedAt: testIat}, false, false, true, true},
		{"ownerless agent is left to the agent checks", Principal{AgentID: "a", IssuedAt: testIat}, true, true, false, false},
		{"owner but checker cannot answer for owners", Principal{AgentID: "a", Owner: "u1", IssuedAt: testIat}, false, true, false, true},
		{"operator token skips owner check", Principal{Tenant: "t"}, true, false, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := verifierFunc(func(context.Context, string) (Principal, error) { return tc.p, nil })
			base := staticRevocations{}
			var rev RevocationChecker = ownerRevocations{base, map[string]bool{"u1": tc.ownerRevoked}}
			switch {
			case tc.noOwnerCheck:
				rev = base
			case tc.stale:
				now := time.Now()
				cr, err := NewCachedRevocations(func(context.Context) (RevocationSet, error) { return RevocationSet{}, nil },
					time.Second, time.Minute, func() time.Time { return now })
				if err != nil {
					t.Fatal(err)
				}
				_ = cr.Refresh(context.Background())
				now = now.Add(2 * time.Minute)
				rev = staleOwners{base, cr}
			}
			_, err := verifyBearer(context.Background(), v, rev, "tok")
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}
