package dispatcher

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type Status int

const (
	StatusUnspecified Status = iota
	StatusPending
	StatusCommitted
	StatusActed
	StatusResulted
	StatusFailed
)

func (s Status) String() string {
	switch s {
	case StatusPending:
		return "pending"
	case StatusCommitted:
		return "committed"
	case StatusActed:
		return "acted"
	case StatusResulted:
		return "resulted"
	case StatusFailed:
		return "failed"
	default:
		return "unspecified"
	}
}

type IntentRecord struct {
	IntentID  string
	Tenant    string
	Operation string
	SourceID  string
	QueryHash string
	Status    Status
	CreatedAt time.Time
	UpdatedAt time.Time
	Attempts  int
}

type Outbox interface {
	Put(ctx context.Context, rec IntentRecord) (IntentRecord, error)
	Mark(ctx context.Context, intentID string, to Status) error
	Get(ctx context.Context, intentID string) (IntentRecord, error)
	IncrementAttempts(ctx context.Context, intentID string) (int, error)
}

var ErrInvalidTransition = errors.New("dispatcher: invalid outbox transition")

var ErrIntentNotFound = errors.New("dispatcher: intent not found")

func NewInMemoryOutbox() *InMemoryOutbox {
	return &InMemoryOutbox{
		entries: map[string]*IntentRecord{},
		now:     time.Now,
	}
}

type InMemoryOutbox struct {
	mu      sync.Mutex
	entries map[string]*IntentRecord
	seq     atomic.Int64
	now     func() time.Time
}

func (o *InMemoryOutbox) WithClock(now func() time.Time) *InMemoryOutbox {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.now = now
	return o
}

func (o *InMemoryOutbox) Put(_ context.Context, rec IntentRecord) (IntentRecord, error) {
	seq := o.seq.Add(1)
	o.mu.Lock()
	defer o.mu.Unlock()
	now := o.now()
	rec.IntentID = "oi-" + rec.Tenant + "-" + strconv.FormatInt(seq, 10)
	rec.Status = StatusPending
	rec.CreatedAt = now
	rec.UpdatedAt = now
	rec.Attempts = 0
	stored := rec
	o.entries[rec.IntentID] = &stored
	return stored, nil
}

func (o *InMemoryOutbox) Mark(_ context.Context, intentID string, to Status) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	rec, ok := o.entries[intentID]
	if !ok {
		return core.Wrap(core.INTERNAL_ERROR, ErrIntentNotFound)
	}
	if !validStatusTransition(rec.Status, to) {
		return core.Wrap(core.INTERNAL_ERROR, ErrInvalidTransition)
	}
	rec.Status = to
	rec.UpdatedAt = o.now()
	return nil
}

func (o *InMemoryOutbox) Get(_ context.Context, intentID string) (IntentRecord, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	rec, ok := o.entries[intentID]
	if !ok {
		return IntentRecord{}, core.Wrap(core.INTERNAL_ERROR, ErrIntentNotFound)
	}
	return *rec, nil
}

func (o *InMemoryOutbox) IncrementAttempts(_ context.Context, intentID string) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	rec, ok := o.entries[intentID]
	if !ok {
		return 0, core.Wrap(core.INTERNAL_ERROR, ErrIntentNotFound)
	}
	rec.Attempts++
	return rec.Attempts, nil
}

func validStatusTransition(from, to Status) bool {
	switch from {
	case StatusPending:
		return to == StatusCommitted || to == StatusFailed
	case StatusCommitted:
		return to == StatusActed || to == StatusFailed
	case StatusActed:
		return to == StatusResulted || to == StatusFailed
	default:
		return false
	}
}
