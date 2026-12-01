package quality

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type FindingsQueue interface {
	Enqueue(ctx context.Context, f Finding) error
	Pending(tenant string) []Finding
	Ack(ctx context.Context, tenant, object, column string, family MetricFamily, operator string) error
	Sweep(ctx context.Context) (int, error)
}

type QueueOption func(*findingsQueue)

func WithQueueClock(fn func() time.Time) QueueOption {
	return func(q *findingsQueue) {
		if fn != nil {
			q.now = fn
		}
	}
}

type findingKey struct {
	tenant, object, column string
	family                 MetricFamily
}

// Unbounded; use a durable store at production scale.
type findingsQueue struct {
	mu       sync.Mutex
	findings map[findingKey]Finding
	now      func() time.Time
}

func NewFindingsQueue(opts ...QueueOption) FindingsQueue {
	q := &findingsQueue{findings: map[findingKey]Finding{}, now: time.Now}
	for _, o := range opts {
		if o != nil {
			o(q)
		}
	}
	return q
}

func (q *findingsQueue) Enqueue(_ context.Context, f Finding) error {
	if f.TenantID == "" || f.Object == "" {
		return core.New(core.INVALID_QUERY, "quality: finding missing tenant or object")
	}
	if f.RaisedAt.IsZero() {
		f.RaisedAt = q.now()
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.findings[findingKey{f.TenantID, f.Object, f.Column, f.Family}] = f
	return nil
}

func (q *findingsQueue) Pending(tenant string) []Finding {
	q.mu.Lock()
	defer q.mu.Unlock()
	var out []Finding
	for k, v := range q.findings {
		if tenant == "" || k.tenant == tenant {
			out = append(out, v)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].TenantID != out[j].TenantID {
			return out[i].TenantID < out[j].TenantID
		}
		if out[i].Object != out[j].Object {
			return out[i].Object < out[j].Object
		}
		if out[i].Column != out[j].Column {
			return out[i].Column < out[j].Column
		}
		if out[i].Family != out[j].Family {
			return out[i].Family < out[j].Family
		}
		return out[i].Label < out[j].Label
	})
	return out
}

func (q *findingsQueue) Ack(_ context.Context, tenant, object, column string, family MetricFamily, operator string) error {
	if operator == "" {
		return core.New(core.INVALID_QUERY, "quality: ack missing operator")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	k := findingKey{tenant, object, column, family}
	if _, ok := q.findings[k]; !ok {
		return core.New(core.SCHEMA_NOT_FOUND, "quality: no such finding")
	}
	delete(q.findings, k)
	return nil
}

func (q *findingsQueue) Sweep(_ context.Context) (int, error) { return 0, nil }
