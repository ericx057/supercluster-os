package snowflake

import (
	"context"
	"sync"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Well below Snowflake's default 60s auto-suspend, so a real consecutive resume still emits.
const resumeCoalesceWindow = 30 * time.Second

const maxResumeTrackedWarehouses = 1024

const resumeEntryMaxAge = 5 * resumeCoalesceWindow

type resumeDetector struct {
	observer base.Observer
	clock    resumeClock

	mu       sync.Mutex
	lastEmit map[string]time.Time
}

type resumeClock interface {
	Now() time.Time
}

type realResumeClock struct{}

func (realResumeClock) Now() time.Time { return time.Now() }

func newResumeDetector(o base.Observer) *resumeDetector {
	return &resumeDetector{
		observer: o,
		clock:    realResumeClock{},
		lastEmit: make(map[string]time.Time),
	}
}

// An empty warehouseName is ignored: it is the only attribution dimension.
func (d *resumeDetector) NotifyResume(ctx context.Context, source string, warehouseName string) {
	if d == nil || d.observer == nil || warehouseName == "" {
		return
	}
	now := d.clock.Now()
	d.mu.Lock()
	if len(d.lastEmit) >= maxResumeTrackedWarehouses {
		for k, ts := range d.lastEmit {
			if now.Sub(ts) > resumeEntryMaxAge {
				delete(d.lastEmit, k)
			}
		}
	}
	if last, ok := d.lastEmit[warehouseName]; ok && now.Sub(last) < resumeCoalesceWindow {
		d.mu.Unlock()
		return
	}
	d.lastEmit[warehouseName] = now
	d.mu.Unlock()
	d.observer.RecordOp(ctx, base.OpInfo{
		Phase:     base.OpPhaseEnd,
		AdapterID: string(adapterID),
		Operation: "warehouse_resumed",
		Source:    source,
		Code:      core.OK,
		Attrs: map[string]string{
			"warehouse_name": warehouseName,
		},
	})
}

func (d *resumeDetector) withClock(c resumeClock) *resumeDetector {
	d.clock = c
	return d
}
