package quality

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type Annotation struct {
	TenantID       string       `json:"tenant_id"`
	SourceID       string       `json:"source_id"`
	Object         string       `json:"object"`
	Column         string       `json:"column"`
	Family         MetricFamily `json:"family"`
	Value          float64      `json:"value"`
	Threshold      float64      `json:"threshold"`
	Estimated      bool         `json:"estimated"`
	RulesetVersion int64        `json:"ruleset_version"`
	At             time.Time    `json:"at"`
}

func annotationFromMetric(tenant, source string, m MetricResult, rulesetVersion int64, now time.Time) Annotation {
	return Annotation{
		TenantID: tenant, SourceID: source, Object: m.Object, Column: m.Column,
		Family: m.Family, Value: m.Value, Threshold: m.Threshold,
		Estimated: m.Estimated, RulesetVersion: rulesetVersion, At: now,
	}
}

type AnnotationStore interface {
	Put(ctx context.Context, a Annotation) error
	List(ctx context.Context, tenant, object string) ([]Annotation, error)
}

// Unbounded; use a durable store at production scale.
type memAnnotationStore struct {
	mu          sync.Mutex
	annotations []Annotation
}

func NewMemAnnotationStore() AnnotationStore { return &memAnnotationStore{} }

func (s *memAnnotationStore) Put(_ context.Context, a Annotation) error {
	if a.TenantID == "" || a.Object == "" {
		return core.New(core.INVALID_QUERY, "quality: annotation missing tenant or object")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.annotations = append(s.annotations, a)
	return nil
}

func (s *memAnnotationStore) List(_ context.Context, tenant, object string) ([]Annotation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Annotation
	for _, a := range s.annotations {
		if a.TenantID == tenant && (object == "" || a.Object == object) {
			out = append(out, a)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Column < out[j].Column })
	return out, nil
}
