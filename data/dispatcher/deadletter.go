package dispatcher

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type DeadLetterRecord struct {
	Intent IntentRecord
	Cause  string
	At     time.Time
}

type DeadLetter interface {
	Quarantine(ctx context.Context, rec IntentRecord, cause error) error
}

func NewInMemoryDeadLetter() *InMemoryDeadLetter {
	return &InMemoryDeadLetter{now: time.Now}
}

type InMemoryDeadLetter struct {
	mu      sync.Mutex
	records []DeadLetterRecord
	now     func() time.Time
}

func (d *InMemoryDeadLetter) WithClock(now func() time.Time) *InMemoryDeadLetter {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.now = now
	return d
}

func (d *InMemoryDeadLetter) Quarantine(_ context.Context, rec IntentRecord, cause error) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.records = append(d.records, DeadLetterRecord{
		Intent: rec,
		Cause:  canonicalCause(cause),
		At:     d.now(),
	})
	return nil
}

func (d *InMemoryDeadLetter) Records() []DeadLetterRecord {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]DeadLetterRecord, len(d.records))
	copy(out, d.records)
	return out
}

func canonicalCause(cause error) string {
	if cause == nil {
		return "unknown"
	}
	var adapterPanic *panicCause
	if errors.As(cause, &adapterPanic) {
		return "panic"
	}
	var coreErr *core.Error
	if errors.As(cause, &coreErr) {
		return coreErr.Code.String()
	}
	return core.INTERNAL_ERROR.String()
}
