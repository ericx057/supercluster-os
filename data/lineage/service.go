package lineage

import (
	"context"
	"fmt"
	"time"
)

type MutationContext struct {
	LinkID string

	Tenant string

	MutationResultID ResultID

	DerivedFrom []ResultID

	RowHashes []string

	Source string

	Operation string

	Target string

	Timestamp time.Time

	Role RoleLineageRequirement
}

type Service struct {
	emitter         *Emitter
	store           Store
	walker          *Walker
	forgottenWalker *ForgottenWalker
	clock           func() time.Time
	maxDepth        int
	maxFanout       int
}

type ServiceOption func(*Service)

func WithServiceClock(now func() time.Time) ServiceOption {
	return func(s *Service) {
		s.clock = now
	}
}

func WithServiceWalkLimits(depth, fanout int) ServiceOption {
	return func(s *Service) {
		if depth > 0 {
			s.maxDepth = depth
		}
		if fanout > 0 {
			s.maxFanout = fanout
		}
	}
}

func NewService(sink ChainSink, store Store, opts ...ServiceOption) (*Service, error) {
	if sink == nil {
		return nil, fmt.Errorf("service: chain sink: nil")
	}
	if store == nil {
		return nil, fmt.Errorf("service: store: nil")
	}
	s := &Service{
		store:     store,
		clock:     time.Now,
		maxDepth:  DefaultMaxDepth,
		maxFanout: DefaultMaxFanout,
	}
	for _, opt := range opts {
		opt(s)
	}
	s.emitter = NewEmitter(sink, WithClock(s.clock))
	s.walker = NewWalker(store)
	s.forgottenWalker = NewForgottenWalker(store)
	return s, nil
}

func (s *Service) RecordMutation(ctx context.Context, mc MutationContext) (LinkRecord, error) {
	if err := ctx.Err(); err != nil {
		return LinkRecord{}, err
	}
	if err := CheckMutationLineage(mc.Role, mc.DerivedFrom); err != nil {
		return LinkRecord{}, fmt.Errorf("service: policy: %w", err)
	}
	in := buildLinkInput(mc, s.clock)
	record, err := BuildLinkRecord(in)
	if err != nil {
		return LinkRecord{}, fmt.Errorf("service: build_link: %w", err)
	}
	if err := s.emitter.Emit(ctx, record); err != nil {
		return LinkRecord{}, fmt.Errorf("service: emit: %w", err)
	}
	if err := s.store.Put(ctx, record); err != nil {
		return LinkRecord{}, fmt.Errorf("service: store_put: %w", err)
	}
	return record, nil
}

func (s *Service) Walk(ctx context.Context, tenant string, seed ResultID,
	direction Direction) (WalkResult, error) {
	return s.walker.Walk(ctx, tenant, seed, direction, WalkOptions{
		MaxDepth:  s.maxDepth,
		MaxFanout: s.maxFanout,
	})
}

func (s *Service) Forgotten(ctx context.Context, tenant string,
	seeds []ForgottenSeed) (ForgottenResult, error) {
	return s.forgottenWalker.Candidates(ctx, tenant, seeds, WalkOptions{
		MaxDepth:  s.maxDepth,
		MaxFanout: s.maxFanout,
	})
}

func buildLinkInput(mc MutationContext, clock func() time.Time) LinkInput {
	ts := mc.Timestamp
	if ts.IsZero() {
		ts = clock().UTC()
	}
	return LinkInput{
		LinkID:           mc.LinkID,
		Tenant:           mc.Tenant,
		MutationResultID: mc.MutationResultID,
		DerivedFrom:      mc.DerivedFrom,
		RowHashes:        mc.RowHashes,
		Source:           mc.Source,
		Operation:        mc.Operation,
		Target:           mc.Target,
		Timestamp:        ts,
	}
}
