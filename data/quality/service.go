package quality

import (
	"context"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type Service struct {
	engine *Engine
	gate   ReadGate
	pin    ResidencyPin
	store  AnnotationStore
	queue  FindingsQueue
	now    func() time.Time
}

type ServiceOption func(*Service)

func WithServiceClock(fn func() time.Time) ServiceOption {
	return func(s *Service) {
		if fn != nil {
			s.now = fn
		}
	}
}

func NewService(engine *Engine, gate ReadGate, pin ResidencyPin, store AnnotationStore, queue FindingsQueue, opts ...ServiceOption) (*Service, error) {
	switch {
	case engine == nil:
		return nil, core.New(core.INVALID_QUERY, "quality: nil engine")
	case gate == nil:
		return nil, core.New(core.INVALID_QUERY, "quality: nil gate")
	case pin == nil:
		return nil, core.New(core.INVALID_QUERY, "quality: nil residency pin")
	case store == nil:
		return nil, core.New(core.INVALID_QUERY, "quality: nil annotation store")
	case queue == nil:
		return nil, core.New(core.INVALID_QUERY, "quality: nil findings queue")
	}
	s := &Service{engine: engine, gate: gate, pin: pin, store: store, queue: queue, now: time.Now}
	for _, o := range opts {
		if o != nil {
			o(s)
		}
	}
	return s, nil
}

type ProfileRequest struct {
	TenantID       string
	SourceID       string
	Region         string
	Source         Source
	Spec           ProfileSpec
	Redaction      map[string]core.RedactionRule
	RulesetVersion int64
}

func (s *Service) Profile(ctx context.Context, req ProfileRequest) (ProfileResult, error) {
	readReq := ReadRequest{TenantID: req.TenantID, SourceID: req.SourceID, Object: req.Spec.Object, Region: req.Region}
	if err := s.gate.AllowProfile(ctx, readReq); err != nil {
		return ProfileResult{}, err
	}
	if err := checkResidency(s.pin, readReq); err != nil {
		return ProfileResult{}, err
	}
	metrics, err := s.engine.Profile(ctx, req.Source, req.Spec, req.Redaction)
	if err != nil {
		return ProfileResult{}, err
	}
	now := s.now()
	for _, m := range metrics {
		if err := s.store.Put(ctx, annotationFromMetric(req.TenantID, req.SourceID, m, req.RulesetVersion, now)); err != nil {
			return ProfileResult{}, err
		}
		if f, raised := findingFromMetric(req.TenantID, req.SourceID, m, metricLabel(m), now); raised {
			if err := s.queue.Enqueue(ctx, f); err != nil {
				return ProfileResult{}, err
			}
		}
	}
	return ProfileResult{TenantID: req.TenantID, SourceID: req.SourceID, Object: req.Spec.Object, Metrics: metrics, ProducedAt: now}, nil
}

func metricLabel(m MetricResult) string {
	if m.Label != "" {
		return m.Label
	}
	return m.Family.String()
}

func (s *Service) PendingFindings(tenant string) []Finding { return s.queue.Pending(tenant) }

func (s *Service) Ack(ctx context.Context, tenant, object, column string, family MetricFamily, operator string) error {
	return s.queue.Ack(ctx, tenant, object, column, family, operator)
}

func (s *Service) SweepFindings(ctx context.Context) (int, error) { return s.queue.Sweep(ctx) }
