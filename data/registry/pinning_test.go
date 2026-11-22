package registry

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func newPinTestRegistry(t *testing.T) (*testRegistry, string, string) {
	t.Helper()
	tr := newTestRegistry(t)
	ctx := context.Background()
	src := Source{
		ID:        "s1",
		Tenant:    "t1",
		AdapterID: core.AdapterID("conformance-noop"),
		Endpoint:  "localhost:5432",
	}
	if _, err := tr.reg.Register(ctx, src); err != nil {
		t.Fatalf("setup Register: %v", err)
	}
	return tr, "t1", "s1"
}

func TestPinNewVersionDrainsCleanly(t *testing.T) {
	tr, tenant, sourceID := newPinTestRegistry(t)
	ctx := context.Background()

	_, err := tr.reg.PinAdapterVersion(ctx, tenant, sourceID, "v1", PinOptions{})
	if err != nil {
		t.Fatalf("PinAdapterVersion v1: %v", err)
	}

	var handles [5]*DrainHandle
	for i := range handles {
		handles[i] = tr.reg.drains.Begin(sourceID, "v1")
	}

	for _, h := range handles {
		h.Done()
	}

	result, err := tr.reg.PinAdapterVersion(ctx, tenant, sourceID, "v2", PinOptions{})
	if err != nil {
		t.Fatalf("PinAdapterVersion v2: %v", err)
	}
	if result.PreviousVersion != "v1" {
		t.Errorf("PreviousVersion = %q, want %q", result.PreviousVersion, "v1")
	}
	if result.NewVersion != "v2" {
		t.Errorf("NewVersion = %q, want %q", result.NewVersion, "v2")
	}
	if !result.Drained {
		t.Errorf("Drained = false, want true")
	}
	if result.DrainElapsed >= time.Second {
		t.Errorf("DrainElapsed = %v, want < 1s", result.DrainElapsed)
	}
	if result.StuckOpsCount != 0 {
		t.Errorf("StuckOpsCount = %d, want 0", result.StuckOpsCount)
	}
}

func TestPinDrainTimesOut(t *testing.T) {
	tr, tenant, sourceID := newPinTestRegistry(t)
	ctx := context.Background()

	_, err := tr.reg.PinAdapterVersion(ctx, tenant, sourceID, "v1", PinOptions{})
	if err != nil {
		t.Fatalf("PinAdapterVersion v1: %v", err)
	}

	_ = tr.reg.drains.Begin(sourceID, "v1")

	result, err := tr.reg.PinAdapterVersion(ctx, tenant, sourceID, "v2", PinOptions{
		DrainDeadline: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("PinAdapterVersion v2: %v", err)
	}
	if result.Drained {
		t.Errorf("Drained = true, want false")
	}
	if result.StuckOpsCount != 1 {
		t.Errorf("StuckOpsCount = %d, want 1", result.StuckOpsCount)
	}
}

func TestPinNewOpsRouteToNewVersion(t *testing.T) {
	tr, tenant, sourceID := newPinTestRegistry(t)
	ctx := context.Background()

	_, err := tr.reg.PinAdapterVersion(ctx, tenant, sourceID, "v1", PinOptions{})
	if err != nil {
		t.Fatalf("PinAdapterVersion v1: %v", err)
	}

	oldHandle := tr.reg.drains.Begin(sourceID, "v1")

	_, err = tr.reg.PinAdapterVersion(ctx, tenant, sourceID, "v2", PinOptions{
		DrainDeadline: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("PinAdapterVersion v2: %v", err)
	}

	got, err := tr.reg.GetPinnedVersion(ctx, tenant, sourceID)
	if err != nil {
		t.Fatalf("GetPinnedVersion: %v", err)
	}
	if got != "v2" {
		t.Errorf("GetPinnedVersion = %q, want %q", got, "v2")
	}

	if oldHandle.Version() != "v1" {
		t.Errorf("old handle version = %q, want %q", oldHandle.Version(), "v1")
	}

	oldHandle.Done()
}

func TestPinDefaultDeadline(t *testing.T) {
	tr, tenant, sourceID := newPinTestRegistry(t)
	ctx := context.Background()

	_, err := tr.reg.PinAdapterVersion(ctx, tenant, sourceID, "v1", PinOptions{})
	if err != nil {
		t.Fatalf("PinAdapterVersion v1: %v", err)
	}

	tr.reg.drains.setTestHookDeadline(func(d time.Duration) {
		if d != DefaultDrainDeadline {
			t.Errorf("effective deadline = %v, want %v", d, DefaultDrainDeadline)
		}
	})

	_, err = tr.reg.PinAdapterVersion(ctx, tenant, sourceID, "v2", PinOptions{})
	if err != nil {
		t.Fatalf("PinAdapterVersion v2: %v", err)
	}
}

func TestPinRollback(t *testing.T) {
	tr, tenant, sourceID := newPinTestRegistry(t)
	ctx := context.Background()

	for _, seq := range []struct{ from, to string }{
		{"", "v1"},
		{"v1", "v2"},
		{"v2", "v1"},
	} {
		result, err := tr.reg.PinAdapterVersion(ctx, tenant, sourceID, seq.to, PinOptions{
			DrainDeadline: 200 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("PinAdapterVersion %q->%q: %v", seq.from, seq.to, err)
		}
		if result.NewVersion != seq.to {
			t.Errorf("NewVersion = %q, want %q", result.NewVersion, seq.to)
		}
		if !result.Drained {
			t.Errorf("step %q->%q: Drained=false, want true (no in-flight ops)", seq.from, seq.to)
		}
	}

	got, err := tr.reg.GetPinnedVersion(ctx, tenant, sourceID)
	if err != nil {
		t.Fatalf("GetPinnedVersion after rollback: %v", err)
	}
	if got != "v1" {
		t.Errorf("GetPinnedVersion = %q, want v1", got)
	}
}

func TestPinSameVersionNoop(t *testing.T) {
	tr, tenant, sourceID := newPinTestRegistry(t)
	ctx := context.Background()

	_, err := tr.reg.PinAdapterVersion(ctx, tenant, sourceID, "v1", PinOptions{})
	if err != nil {
		t.Fatalf("PinAdapterVersion v1 (first): %v", err)
	}
	beforeCount := tr.writer.totalCount()

	result, err := tr.reg.PinAdapterVersion(ctx, tenant, sourceID, "v1", PinOptions{})
	if err != nil {
		t.Fatalf("PinAdapterVersion v1 (noop): %v", err)
	}
	if !result.Drained {
		t.Errorf("noop Drained = false, want true")
	}
	if result.StuckOpsCount != 0 {
		t.Errorf("noop StuckOpsCount = %d, want 0", result.StuckOpsCount)
	}
	if tr.writer.totalCount() != beforeCount {
		t.Errorf("audit count changed on noop: before=%d after=%d", beforeCount, tr.writer.totalCount())
	}
}

func TestPinConcurrentSourcesIndependent(t *testing.T) {
	tr := newTestRegistry(t)
	ctx := context.Background()

	for _, id := range []string{"sA", "sB"} {
		src := Source{
			ID:        id,
			Tenant:    "t1",
			AdapterID: core.AdapterID("conformance-noop"),
			Endpoint:  "localhost:5432",
		}
		if _, err := tr.reg.Register(ctx, src); err != nil {
			t.Fatalf("Register %s: %v", id, err)
		}
	}

	var wg sync.WaitGroup
	errs := make([]error, 2)
	results := make([]PinResult, 2)

	for i, id := range []string{"sA", "sB"} {
		wg.Add(1)
		go func(idx int, srcID string) {
			defer wg.Done()
			var err error
			results[idx], err = tr.reg.PinAdapterVersion(ctx, "t1", srcID, "v1", PinOptions{})
			errs[idx] = err
		}(i, id)
	}
	wg.Wait()

	for i, id := range []string{"sA", "sB"} {
		if errs[i] != nil {
			t.Errorf("PinAdapterVersion %s: %v", id, errs[i])
		}
		if results[i].NewVersion != "v1" {
			t.Errorf("source %s NewVersion = %q, want v1", id, results[i].NewVersion)
		}
	}
}

func TestPinNonexistentSource(t *testing.T) {
	tr := newTestRegistry(t)
	ctx := context.Background()

	_, err := tr.reg.PinAdapterVersion(ctx, "t1", "ghost", "v1", PinOptions{})
	if err == nil {
		t.Fatal("expected error for nonexistent source, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.SOURCE_NOT_FOUND {
		t.Errorf("Code = %v, want SOURCE_NOT_FOUND", ce.Code)
	}
}

func TestPinAuditEventEmitted(t *testing.T) {
	tr, tenant, sourceID := newPinTestRegistry(t)
	ctx := context.Background()

	_, err := tr.reg.PinAdapterVersion(ctx, tenant, sourceID, "v1", PinOptions{})
	if err != nil {
		t.Fatalf("PinAdapterVersion v1: %v", err)
	}
	beforeUpdated := len(tr.writer.Updated())

	_, err = tr.reg.PinAdapterVersion(ctx, tenant, sourceID, "v2", PinOptions{})
	if err != nil {
		t.Fatalf("PinAdapterVersion v2: %v", err)
	}

	updated := tr.writer.Updated()
	if len(updated) <= beforeUpdated {
		t.Fatalf("no SOURCE_UPDATED event emitted after v1→v2 pin")
	}
	evt := updated[len(updated)-1]
	if evt.SourceID != sourceID {
		t.Errorf("SourceID = %q, want %q", evt.SourceID, sourceID)
	}
	hasFromVersion := false
	hasToVersion := false
	for _, f := range evt.ChangedFields {
		if f == "pinned_adapter_version_from" {
			hasFromVersion = true
		}
		if f == "pinned_adapter_version_to" {
			hasToVersion = true
		}
	}
	if !hasFromVersion {
		t.Errorf("ChangedFields missing pinned_adapter_version_from: %v", evt.ChangedFields)
	}
	if !hasToVersion {
		t.Errorf("ChangedFields missing pinned_adapter_version_to: %v", evt.ChangedFields)
	}
}

func TestDrainHandleDoneIdempotent(t *testing.T) {
	coord := newDrainCoordinator()
	h := coord.Begin("src1", "v1")

	h.Done()

	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("Done() panicked on second call: %v", r)
			}
		}()
		h.Done()
	}()

	drained, stuck, _ := coord.Wait(context.Background(), "src1", "v1", time.Second)
	if !drained {
		t.Errorf("Wait: drained=false, want true")
	}
	if stuck != 0 {
		t.Errorf("Wait: stuck=%d, want 0", stuck)
	}
}

func TestInFlightCountTrackedCorrectly(t *testing.T) {
	coord := newDrainCoordinator()
	h1 := coord.Begin("src1", "v1")
	h2 := coord.Begin("src1", "v1")
	h3 := coord.Begin("src1", "v1")

	h1.Done()

	ctx := context.Background()
	drained, stuck, _ := coord.Wait(ctx, "src1", "v1", 50*time.Millisecond)
	if drained {
		t.Errorf("Wait: drained=true but 2 ops still in-flight")
	}
	if stuck != 2 {
		t.Errorf("Wait stuck=%d, want 2", stuck)
	}

	h2.Done()
	h3.Done()
}

func TestGetPinnedVersionNonexistentSource(t *testing.T) {
	tr := newTestRegistry(t)
	_, err := tr.reg.GetPinnedVersion(context.Background(), "t1", "ghost")
	if err == nil {
		t.Fatal("expected SOURCE_NOT_FOUND, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.SOURCE_NOT_FOUND {
		t.Errorf("Code = %v, want SOURCE_NOT_FOUND", ce.Code)
	}
}

func TestPinAuditFailureRollsBackPin(t *testing.T) {
	tr, tenant, sourceID := newPinTestRegistry(t)
	ctx := context.Background()

	_, err := tr.reg.PinAdapterVersion(ctx, tenant, sourceID, "v1", PinOptions{})
	if err != nil {
		t.Fatalf("PinAdapterVersion v1: %v", err)
	}

	tr.writer.mu.Lock()
	tr.writer.updatedErr = core.New(core.INTERNAL_ERROR, "audit_unavailable")
	tr.writer.mu.Unlock()

	_, err = tr.reg.PinAdapterVersion(ctx, tenant, sourceID, "v2", PinOptions{})
	if err == nil {
		t.Fatal("expected audit failure error, got nil")
	}

	got, err2 := tr.reg.GetPinnedVersion(ctx, tenant, sourceID)
	if err2 != nil {
		t.Fatalf("GetPinnedVersion: %v", err2)
	}
	if got != "v1" {
		t.Errorf("after rollback PinnedAdapterVersion = %q, want v1", got)
	}
}

func TestPinContextCancelDuringDrain(t *testing.T) {
	tr, tenant, sourceID := newPinTestRegistry(t)

	_, err := tr.reg.PinAdapterVersion(context.Background(), tenant, sourceID, "v1", PinOptions{})
	if err != nil {
		t.Fatalf("PinAdapterVersion v1: %v", err)
	}

	_ = tr.reg.drains.Begin(sourceID, "v1")

	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()

	_, err = tr.reg.PinAdapterVersion(ctx, tenant, sourceID, "v2", PinOptions{
		DrainDeadline: 5 * time.Second,
	})
	if err == nil {
		t.Fatal("expected error after context cancel, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.CONTEXT_CANCELED {
		t.Errorf("Code = %v, want CONTEXT_CANCELED", ce.Code)
	}

	got, err2 := tr.reg.GetPinnedVersion(context.Background(), tenant, sourceID)
	if err2 != nil {
		t.Fatalf("GetPinnedVersion after cancel: %v", err2)
	}
	if got != "v1" {
		t.Errorf("after ctx cancel: PinnedAdapterVersion = %q, want v1 (rollback expected)", got)
	}
}

func TestDrainMapCleanedUpAfterDrain(t *testing.T) {
	const (
		numSources = 3
		numPins    = 10
	)
	tr := newTestRegistry(t)
	ctx := context.Background()

	sources := make([]string, numSources)
	for i := range sources {
		id := "src-map-test-" + string(rune('A'+i))
		sources[i] = id
		src := Source{
			ID:        id,
			Tenant:    "t1",
			AdapterID: core.AdapterID("conformance-noop"),
			Endpoint:  "localhost:5432",
		}
		if _, err := tr.reg.Register(ctx, src); err != nil {
			t.Fatalf("Register %s: %v", id, err)
		}
	}

	for cycle := range numPins {
		ver := "v" + string(rune('0'+cycle%9+1))
		for _, id := range sources {
			_, err := tr.reg.PinAdapterVersion(ctx, "t1", id, ver, PinOptions{
				DrainDeadline: 200 * time.Millisecond,
			})
			if err != nil {
				t.Fatalf("PinAdapterVersion %s %s: %v", id, ver, err)
			}
		}
	}

	tr.reg.drains.mu.Lock()
	mapSize := len(tr.reg.drains.inflight)
	tr.reg.drains.mu.Unlock()

	maxExpected := numSources * 2
	if mapSize > maxExpected {
		t.Errorf("inflight map size = %d after %d pin cycles on %d sources; want <= %d (map not cleaned up)",
			mapSize, numPins, numSources, maxExpected)
	}
}
