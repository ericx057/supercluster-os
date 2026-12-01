package cleanse

import (
	"context"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type ServiceConfig struct {
	Validator    *Validator
	Approvals    *ApprovalGate
	Store        Store
	Pinner       *Pinner
	PreviewGate  PreviewGate
	Sample       SampleSource
	References   ReferenceResolver
	Redaction    RedactionFunc
	Residency    ResidencyResolver
	CallerRegion string
	PreviewLimit int
	Clock        func() time.Time
}

type Service struct {
	cfg ServiceConfig
}

func NewService(cfg ServiceConfig) (*Service, error) {
	if cfg.Validator == nil {
		return nil, core.New(core.INVALID_QUERY, "cleanse: nil validator")
	}
	if cfg.Approvals == nil {
		return nil, core.New(core.INVALID_QUERY, "cleanse: nil approval gate")
	}
	if cfg.Store == nil {
		return nil, core.New(core.INVALID_QUERY, "cleanse: nil store")
	}
	if cfg.References == nil {
		return nil, core.New(core.INVALID_QUERY, "cleanse: nil reference resolver")
	}
	if cfg.Residency == nil || cfg.CallerRegion == "" {
		return nil, core.New(core.INVALID_QUERY, "cleanse: residency resolver and caller region are required")
	}
	if cfg.Pinner == nil {
		cfg.Pinner = NewPinner()
	}
	if cfg.Clock == nil {
		cfg.Clock = func() time.Time { return time.Now().UTC() }
	}
	return &Service{cfg: cfg}, nil
}

type PublishRequest struct {
	Tenant     string
	OperatorID string
	Version    Version
	Ruleset    Ruleset
	Approval   Approval
}

func (s *Service) Publish(ctx context.Context, req PublishRequest) (VersionedRuleset, error) {
	if req.Tenant == "" || req.OperatorID == "" {
		return VersionedRuleset{}, core.New(core.INVALID_QUERY, "cleanse: publish missing tenant or operator")
	}
	if req.Version <= 0 {
		return VersionedRuleset{}, core.New(core.INVALID_QUERY, "cleanse: publish invalid version")
	}
	if err := s.cfg.Validator.Validate(req.Ruleset); err != nil {
		return VersionedRuleset{}, err
	}
	if err := s.cfg.Approvals.Verify(req.Tenant, req.Version, req.Ruleset, req.Approval); err != nil {
		return VersionedRuleset{}, err
	}
	vr := VersionedRuleset{
		Tenant:    req.Tenant,
		Version:   req.Version,
		Ruleset:   req.Ruleset,
		CreatedAt: s.cfg.Clock(),
		Sig:       append([]byte(nil), req.Approval.Signature.Sig...),
	}
	return s.cfg.Store.Put(ctx, vr)
}

type PreviewRequest struct {
	Tenant     string
	OperatorID string
	Name       string
	Version    Version
}

func (s *Service) Preview(ctx context.Context, req PreviewRequest) (PreviewResult, error) {
	if req.Tenant == "" || req.OperatorID == "" {
		return PreviewResult{}, core.New(core.INVALID_QUERY, "cleanse: preview missing tenant or operator")
	}
	if req.Name == "" {
		return PreviewResult{}, core.New(core.INVALID_QUERY, "cleanse: preview missing name")
	}
	var (
		vr  VersionedRuleset
		err error
	)
	if req.Version > 0 {
		vr, err = s.cfg.Store.GetVersion(ctx, req.Tenant, req.Name, req.Version)
	} else {
		vr, err = s.cfg.Store.Get(ctx, req.Tenant, req.Name)
	}
	if err != nil {
		return PreviewResult{}, err
	}
	if s.cfg.PreviewGate == nil {
		return PreviewResult{}, core.New(core.INVALID_QUERY, "cleanse: no preview gate configured")
	}
	if err := s.cfg.PreviewGate.Allow(ctx, req.Tenant, vr.Ruleset.Target.Source, vr.Ruleset.Target.Object, req.OperatorID); err != nil {
		return PreviewResult{}, err
	}
	rc := residencyCheck{resolver: s.cfg.Residency, callerRegion: s.cfg.CallerRegion}
	if err := rc.verify(vr.Ruleset.Target.Source); err != nil {
		return PreviewResult{}, err
	}
	if s.cfg.Sample == nil {
		return PreviewResult{}, core.New(core.INVALID_QUERY, "cleanse: no sample source configured")
	}
	unpin := s.cfg.Pinner.Pin(req.Tenant, vr.Ruleset.Name, vr.Version)
	defer unpin()
	return preview(ctx, req.Tenant, vr.Ruleset, s.cfg.Sample, s.cfg.References, s.cfg.Redaction, s.cfg.PreviewLimit, s.cfg.Clock)
}

func (s *Service) Get(ctx context.Context, tenant, name string) (VersionedRuleset, error) {
	return s.cfg.Store.Get(ctx, tenant, name)
}

func (s *Service) List(ctx context.Context, tenant string) ([]VersionedRuleset, error) {
	return s.cfg.Store.List(ctx, tenant)
}
