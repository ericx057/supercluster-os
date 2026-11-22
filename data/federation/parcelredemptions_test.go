package federation

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/cache"
)

func redemptionBounds(max int) Bounds {
	b := a2aBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent)
	b.A2AMaxRedemptions = max
	return b
}

func redemptionFixture(t *testing.T, max int) parcelFixture {
	t.Helper()
	return newParcelFixtureWithBounds(t, parcelTwoSourceYAML, redemptionBounds(max))
}

type countingDeps struct {
	inner Deps
	calls atomic.Int32
}

func (d *countingDeps) LegDeps(ctx context.Context, tenant, source string) (LegDeps, error) {
	d.calls.Add(1)
	return d.inner.LegDeps(ctx, tenant, source)
}

type flakyDeps struct {
	inner Deps
	fail  atomic.Bool
}

func (d *flakyDeps) LegDeps(ctx context.Context, tenant, source string) (LegDeps, error) {
	if d.fail.Load() {
		return LegDeps{}, core.New(core.SOURCE_UNAVAILABLE, "source down")
	}
	return d.inner.LegDeps(ctx, tenant, source)
}

func TestSpend_TheProbeLoopIsBoundedByTheRedemptionCeiling(t *testing.T) {
	const probes = 3
	pf := redemptionFixture(t, probes)
	wire := delegated(t, pf, "agent-1", crmQuery())

	for i := 1; i <= probes; i++ {
		if _, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1")); err != nil {
			t.Fatalf("probe %d of %d must be permitted: %v", i, probes, err)
		}
	}
	_, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
	wantCode(t, err, core.PERMISSION_DENIED)
	wantUniformRefusal(t, err)
}

func TestSpend_RedelegatingTheSameParentDoesNotResetTheCounter(t *testing.T) {
	pf := redemptionFixture(t, 1)
	issuer := agentPrincipal("agent-1", "crm", "hr")
	parent, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	first, err := pf.f.Delegate(context.Background(), issuer, []string{parent}, svcAgent)
	if err != nil {
		t.Fatalf("Delegate: %v", err)
	}
	second, err := pf.f.Delegate(context.Background(), issuer, []string{parent}, svcAgent)
	if err != nil {
		t.Fatalf("Delegate: %v", err)
	}
	if first == second {
		t.Fatal("fixture assumption broken: two Delegates must yield two distinct wires")
	}

	if _, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(first, "agent-1")); err != nil {
		t.Fatalf("the first redemption must be permitted: %v", err)
	}
	_, err = pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(second, "agent-1"))
	wantCode(t, err, core.PERMISSION_DENIED)
	wantUniformRefusal(t, err)
}

func TestSpend_TwoParcelsCountIndependently(t *testing.T) {
	pf := redemptionFixture(t, 1)
	one := delegated(t, pf, "agent-1", crmQuery())
	two := delegated(t, pf, "agent-2", crmQuery())

	if _, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(one, "agent-1")); err != nil {
		t.Fatalf("agent-1's first redemption: %v", err)
	}
	if _, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(two, "agent-2")); err != nil {
		t.Fatalf("agent-2's parcel must carry its own counter: %v", err)
	}
	_, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(two, "agent-2"))
	wantCode(t, err, core.PERMISSION_DENIED)
	wantUniformRefusal(t, err)
}

func TestSpend_ARefusedReplayPerformsNoBackendRead(t *testing.T) {
	pf := redemptionFixture(t, 1)
	wire := delegated(t, pf, "agent-1", crmQuery())
	deps := &countingDeps{inner: pf.f.deps}
	pf.f.deps = deps

	if _, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1")); err != nil {
		t.Fatalf("the first redemption must be permitted: %v", err)
	}
	after := deps.calls.Load()
	if after == 0 {
		t.Fatal("fixture assumption broken: a permitted spend must resolve leg deps")
	}

	_, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
	wantCode(t, err, core.PERMISSION_DENIED)
	if got := deps.calls.Load(); got != after {
		t.Fatalf("a refused replay must touch no backend: leg deps resolved %d times, want %d", got, after)
	}
}

func TestSpend_ASpendThatProducedNothingDoesNotBurnARedemption(t *testing.T) {
	t.Run("a transient source failure", func(t *testing.T) {
		pf := redemptionFixture(t, 1)
		wire := delegated(t, pf, "agent-1", crmQuery())
		deps := &flakyDeps{inner: pf.f.deps}
		pf.f.deps = deps

		deps.fail.Store(true)
		if _, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1")); err == nil {
			t.Fatal("fixture assumption broken: the read must fail while the source is down")
		}
		deps.fail.Store(false)
		if _, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1")); err != nil {
			t.Fatalf("a failed read must not burn the parcel's only redemption: %v", err)
		}
	})

	t.Run("a row-cap refusal", func(t *testing.T) {
		b := redemptionBounds(1)
		b.MaxRowsPerLeg = 2
		pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)
		wire := delegated(t, pf, "agent-1", crmQuery())

		_, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
		wantCode(t, err, core.PERMISSION_DENIED)

		pf.f.deps = mapDeps{
			"crm": parcelDeps("crm", [][]any{{"1", "alice"}}),
			"hr":  parcelDeps("hr", [][]any{{"1", "alice-hr"}}),
		}
		if _, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1")); err != nil {
			t.Fatalf("a row-cap refusal must not burn the parcel's only redemption: %v", err)
		}
	})
}

func TestSpend_ACacheHitConsumesARedemption(t *testing.T) {
	pf := redemptionFixture(t, 2)
	c, err := cache.New(64, time.Minute, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	WithCache(c)(pf.f)
	deps := &countingDeps{inner: pf.f.deps}
	pf.f.deps = deps
	wire := delegated(t, pf, "agent-1", crmQuery())

	if _, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1")); err != nil {
		t.Fatalf("the first redemption: %v", err)
	}
	afterMiss := deps.calls.Load()
	if afterMiss == 0 {
		t.Fatal("fixture assumption broken: the first spend must reach the backend")
	}

	if _, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1")); err != nil {
		t.Fatalf("the second redemption: %v", err)
	}
	if got := deps.calls.Load(); got != afterMiss {
		t.Fatalf("fixture assumption broken: the second spend must be a cache hit, resolved deps %d times, want %d", got, afterMiss)
	}

	_, err = pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
	wantCode(t, err, core.PERMISSION_DENIED)
	wantUniformRefusal(t, err)
}

func TestSpend_ConcurrentRedemptionsCannotExceedTheCeiling(t *testing.T) {
	const ceiling, callers = 5, 24
	pf := redemptionFixture(t, ceiling)
	wire := delegated(t, pf, "agent-1", crmQuery())

	var ok, denied atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
			switch {
			case err == nil:
				ok.Add(1)
			case isUniformRefusal(err):
				denied.Add(1)
			}
		}()
	}
	wg.Wait()

	if got := ok.Load(); got != ceiling {
		t.Fatalf("%d concurrent spends of one digest must yield exactly %d redemptions, got %d", callers, ceiling, got)
	}
	if got := denied.Load(); got != callers-ceiling {
		t.Fatalf("every other spend must be refused by the ceiling: got %d of %d", got, callers-ceiling)
	}
}

func TestSpend_TheCeilingIsInertWhenA2AIsDisabled(t *testing.T) {
	b := redemptionBounds(1)
	b.A2AEnabled = false
	pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)
	wire := delegated(t, pf, "agent-1", crmQuery())

	for i := 1; i <= 3; i++ {
		if _, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1")); err != nil {
			t.Fatalf("redemption %d must be permitted with A2A off: %v", i, err)
		}
	}
}

func TestSpend_AnUnsetCeilingIsInert(t *testing.T) {
	pf := redemptionFixture(t, 0)
	wire := delegated(t, pf, "agent-1", crmQuery())

	for i := 1; i <= 3; i++ {
		if _, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1")); err != nil {
			t.Fatalf("redemption %d must be permitted with no ceiling configured: %v", i, err)
		}
	}
}

func TestRedemptionLedger_EntriesExpireWithTheParcelAndAreSwept(t *testing.T) {
	const sweepEvery = 5 * time.Minute
	now := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	l := newRedemptionLedger(func() time.Time { return now })
	shortLived := now.Add(time.Minute)
	longLived := now.Add(time.Hour)

	if !l.reserve("old", 1, shortLived, sweepEvery) {
		t.Fatal("the first redemption must be permitted")
	}
	if l.reserve("old", 1, shortLived, sweepEvery) {
		t.Fatal("the second redemption must be refused")
	}
	if !l.reserve("young", 1, longLived, sweepEvery) {
		t.Fatal("a second parcel must be permitted")
	}

	now = now.Add(sweepEvery + time.Second)
	if !l.reserve("old", 1, shortLived, sweepEvery) {
		t.Fatal("an expired parcel's entry must not hold a counter")
	}
	if l.reserve("young", 1, longLived, sweepEvery) {
		t.Fatal("a live parcel's counter must survive the sweep")
	}
	l.mu.Lock()
	resident := len(l.entries)
	l.mu.Unlock()
	if resident != 2 {
		t.Fatalf("the sweep must drop expired entries: %d resident, want 2", resident)
	}
}

func TestSpend_LoweringTheTTLDoesNotResetALongLivedParcelsCounter(t *testing.T) {
	b := redemptionBounds(1)
	b.ParcelTTL = time.Hour
	pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, b)
	wire := delegated(t, pf, "agent-1", crmQuery())

	pf.f.bounds.ParcelTTL = 2 * time.Second
	now := time.Now().UTC()
	pf.f.redemptions = newRedemptionLedger(func() time.Time { return now })

	if _, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1")); err != nil {
		t.Fatalf("the one permitted redemption: %v", err)
	}
	now = now.Add(time.Minute)
	_, err := pf.f.Spend(context.Background(), svcPrincipal(), crmSpend(wire, "agent-1"))
	wantCode(t, err, core.PERMISSION_DENIED)
	wantUniformRefusal(t, err)
}

func TestReserveRedemption_SweepsOnTheConfiguredTTLNotTheDefault(t *testing.T) {
	if DefaultBounds().ParcelTTL >= time.Hour {
		t.Fatal("fixture assumption broken: the configured TTL below must differ from the default")
	}
	now := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	f := &Federator{bounds: Bounds{A2AEnabled: true, A2AMaxRedemptions: 1, ParcelTTL: time.Hour}}
	f.redemptions = newRedemptionLedger(func() time.Time { return now })

	if _, err := f.reserveRedemption("expires-soon", now.Add(time.Second)); err != nil {
		t.Fatalf("the first redemption must be permitted: %v", err)
	}
	now = now.Add(10 * time.Minute)
	if _, err := f.reserveRedemption("other", now.Add(time.Hour)); err != nil {
		t.Fatalf("a second parcel must be permitted: %v", err)
	}
	f.redemptions.mu.Lock()
	resident := len(f.redemptions.entries)
	f.redemptions.mu.Unlock()
	if resident != 2 {
		t.Fatalf("no sweep is due for another 50 minutes: %d entries resident, want 2", resident)
	}

	now = now.Add(time.Hour)
	if _, err := f.reserveRedemption("other", now.Add(time.Hour)); err != nil {
		t.Fatalf("the second parcel's own ceiling: %v", err)
	}
	f.redemptions.mu.Lock()
	_, stale := f.redemptions.entries["expires-soon"]
	f.redemptions.mu.Unlock()
	if stale {
		t.Fatal("the sweep must fire once the configured interval has elapsed")
	}
}

func TestRedemptionLedger_ReserveIsAtomic(t *testing.T) {
	const ceiling, callers, rounds = 5, 64, 20
	for round := 0; round < rounds; round++ {
		l := newRedemptionLedger(nil)
		start := make(chan struct{})
		var ok atomic.Int32
		var wg sync.WaitGroup
		for i := 0; i < callers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if l.reserve("one-digest", ceiling, time.Now().Add(time.Hour), time.Minute) {
					ok.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()
		if got := ok.Load(); got != ceiling {
			t.Fatalf("round %d: %d concurrent reservations against a ceiling of %d yielded %d", round, callers, ceiling, got)
		}
	}
}

func TestRedemptionLedger_ReleaseCannotDriveTheCounterNegative(t *testing.T) {
	l := newRedemptionLedger(nil)
	l.release("never-reserved")
	l.release("never-reserved")
	if !l.reserve("never-reserved", 1, time.Now().Add(time.Hour), time.Minute) {
		t.Fatal("the first redemption must be permitted")
	}
	l.release("never-reserved")
	l.release("never-reserved")
	if !l.reserve("never-reserved", 1, time.Now().Add(time.Hour), time.Minute) {
		t.Fatal("one release must give back exactly one reservation")
	}
	if l.reserve("never-reserved", 1, time.Now().Add(time.Hour), time.Minute) {
		t.Fatal("a released reservation must not accumulate credit")
	}
}

func isUniformRefusal(err error) bool {
	var ce *core.Error
	return errors.As(err, &ce) && ce.Code == core.PERMISSION_DENIED && ce.Message == parcelFloorMessage
}

func wantUniformRefusal(t *testing.T, err error) {
	t.Helper()
	if !isUniformRefusal(err) {
		t.Fatalf("the ceiling refusal must be the uniform spend denial %q, got %v", parcelFloorMessage, err)
	}
}

func TestSpend_HandoffDoesNotMultiplyTheRedemptionCeiling(t *testing.T) {
	const ceiling = 2
	pf := redemptionFixture(t, ceiling)
	ctx := context.Background()

	issuer := agentPrincipal("agent-1", "crm", "hr")
	root, err := pf.f.Issue(ctx, issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	spendable := []string{}
	own, err := pf.f.Delegate(ctx, issuer, []string{root}, svcAgent)
	if err != nil {
		t.Fatalf("Delegate: %v", err)
	}
	spendable = append(spendable, own)
	redeemers := []string{"agent-1"}

	for _, peer := range []string{"agent-2", "agent-3", "agent-4"} {
		handed, err := pf.f.Handoff(ctx, issuer, []string{root}, peer)
		if err != nil {
			t.Fatalf("Handoff to %s: %v", peer, err)
		}
		child, err := pf.f.Delegate(ctx, agentPrincipal(peer, "crm", "hr"), []string{handed}, svcAgent)
		if err != nil {
			t.Fatalf("Delegate by %s: %v", peer, err)
		}
		spendable = append(spendable, child)
		redeemers = append(redeemers, peer)
	}

	seen := map[string]bool{}
	for _, w := range spendable {
		if seen[w] {
			t.Fatal("fixture built the same wire twice")
		}
		seen[w] = true
	}

	allowed := 0
	for i, w := range spendable {
		_, err := pf.f.Spend(ctx, svcPrincipal(), crmSpend(w, redeemers[i]))
		if err == nil {
			allowed++
			continue
		}
		wantCode(t, err, core.PERMISSION_DENIED)
		wantUniformRefusal(t, err)
	}
	if allowed != ceiling {
		t.Fatalf("%d of %d descendants spent against a ceiling of %d: the ceiling counts parcels, not authorizations",
			allowed, len(spendable), ceiling)
	}
}
