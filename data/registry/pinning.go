package registry

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
)

const DefaultDrainDeadline = 30 * time.Second

type PinOptions struct {
	DrainDeadline time.Duration
}

type PinResult struct {
	PreviousVersion string
	NewVersion      string
	Drained         bool
	DrainElapsed    time.Duration
	StuckOpsCount   int
}

type DrainHandle struct {
	sourceID string
	version  string
	done     atomic.Bool
	wg       *sync.WaitGroup
	active   *atomic.Int32
}

func (h *DrainHandle) Done() {
	if h.done.CompareAndSwap(false, true) {
		h.active.Add(-1)
		h.wg.Done()
	}
}

func (h *DrainHandle) Version() string {
	return h.version
}

type versionInflight struct {
	active atomic.Int32
	wg     sync.WaitGroup
}

type drainCoordinator struct {
	mu       sync.Mutex
	inflight map[string]*versionInflight

	testHookDeadline func(time.Duration)
}

func newDrainCoordinator() *drainCoordinator {
	return &drainCoordinator{
		inflight: map[string]*versionInflight{},
	}
}

func (c *drainCoordinator) setTestHookDeadline(fn func(time.Duration)) {
	c.mu.Lock()
	c.testHookDeadline = fn
	c.mu.Unlock()
}

func inflightKey(sourceID, version string) string {
	return sourceID + "|" + version
}

func (c *drainCoordinator) Begin(sourceID, version string) *DrainHandle {
	key := inflightKey(sourceID, version)
	c.mu.Lock()
	counter, ok := c.inflight[key]
	if !ok {
		counter = &versionInflight{}
		c.inflight[key] = counter
	}
	counter.active.Add(1)
	counter.wg.Add(1)
	c.mu.Unlock()
	return &DrainHandle{
		sourceID: sourceID,
		version:  version,
		wg:       &counter.wg,
		active:   &counter.active,
	}
}

func (c *drainCoordinator) Wait(
	ctx context.Context,
	sourceID, version string,
	deadline time.Duration,
) (drained bool, stuck int, elapsed time.Duration) {
	c.mu.Lock()
	hook := c.testHookDeadline
	c.mu.Unlock()
	if hook != nil {
		hook(deadline)
	}

	key := inflightKey(sourceID, version)
	c.mu.Lock()
	counter, ok := c.inflight[key]
	c.mu.Unlock()
	if !ok {
		return true, 0, 0
	}

	start := time.Now()
	done := make(chan struct{})
	go func() {
		counter.wg.Wait()
		close(done)
	}()

	timer := time.NewTimer(deadline)
	defer timer.Stop()

	select {
	case <-done:
		c.mu.Lock()
		if counter.active.Load() == 0 {
			delete(c.inflight, key)
		}
		c.mu.Unlock()
		return true, 0, time.Since(start)
	case <-timer.C:
		remaining := counter.active.Load()
		return false, int(remaining), time.Since(start)
	case <-ctx.Done():
		remaining := counter.active.Load()
		return false, int(remaining), time.Since(start)
	}
}

func (r *InMemoryRegistry) PinAdapterVersion(
	ctx context.Context,
	tenant, sourceID, newVersion string,
	opts PinOptions,
) (PinResult, error) {
	if opts.DrainDeadline <= 0 {
		opts.DrainDeadline = DefaultDrainDeadline
	}

	key := sourceKey{tenant: tenant, id: sourceID}

	r.mu.Lock()
	existing, ok := r.entries[key]
	if !ok {
		r.mu.Unlock()
		return PinResult{}, core.New(core.SOURCE_NOT_FOUND, "source_not_found")
	}
	prevVersion := existing.PinnedAdapterVersion
	if prevVersion == newVersion {
		r.mu.Unlock()
		return PinResult{
			PreviousVersion: prevVersion,
			NewVersion:      newVersion,
			Drained:         true,
			DrainElapsed:    0,
			StuckOpsCount:   0,
		}, nil
	}
	existing.PinnedAdapterVersion = newVersion
	adapterID := existing.AdapterID
	r.mu.Unlock()

	var (
		drained bool
		stuck   int
		elapsed time.Duration
	)
	if prevVersion != "" {
		drained, stuck, elapsed = r.drains.Wait(ctx, sourceID, prevVersion, opts.DrainDeadline)
	} else {
		drained = true
	}

	if err := ctx.Err(); err != nil {
		r.mu.Lock()
		if cur, stillRegistered := r.entries[key]; stillRegistered {
			cur.PinnedAdapterVersion = prevVersion
		}
		r.mu.Unlock()
		return PinResult{}, core.Wrap(core.CONTEXT_CANCELED, err,
			core.Field{Key: "source_id", Value: sourceID})
	}

	now := r.now()
	evt := audit.SourceUpdatedEvent{
		EventID:    r.nextEventID("src-pin", tenant, sourceID),
		TenantID:   tenant,
		OperatorID: operatorFromContext(ctx),
		SourceID:   sourceID,
		AdapterID:  adapterID,
		ChangedFields: []string{
			"pinned_adapter_version_from",
			"pinned_adapter_version_to",
		},
		Timestamp: now,
	}
	if err := r.audit.WriteSourceUpdated(ctx, evt); err != nil {
		r.mu.Lock()
		if cur, stillRegistered := r.entries[key]; stillRegistered {
			cur.PinnedAdapterVersion = prevVersion
		}
		r.mu.Unlock()
		return PinResult{}, wrapAuditError(err, "pin_adapter_version")
	}

	return PinResult{
		PreviousVersion: prevVersion,
		NewVersion:      newVersion,
		Drained:         drained,
		DrainElapsed:    elapsed,
		StuckOpsCount:   stuck,
	}, nil
}

func (r *InMemoryRegistry) GetPinnedVersion(ctx context.Context, tenant, sourceID string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	existing, ok := r.entries[sourceKey{tenant: tenant, id: sourceID}]
	if !ok {
		return "", core.New(core.SOURCE_NOT_FOUND, "source_not_found")
	}
	return existing.PinnedAdapterVersion, nil
}
