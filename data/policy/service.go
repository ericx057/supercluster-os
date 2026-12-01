package policy

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/deployenv"
)

var (
	ErrPendingSignoff = errors.New("policy: pending two-person signoff")
	ErrUnsignedPolicy = errors.New("policy: unsigned bundle rejected")
	// Operator identity must differ from the signing key so one principal cannot
	// bypass two-person by rotating keys.
	ErrTwoPersonRequiresDistinctOperator = errors.New("policy: RESTRICTED publish requires operatorID distinct from keyID")
)

const libraryBundleVersion = "library-v1"

type bundleKey struct {
	Tenant, Role string
}

type KeyManager interface {
	KeyRegistry
	Deactivate(keyID string)
}

// engine is atomic so Evaluate never contends with activation; mu guards bundles
// and pendingSignoff.
type Service struct {
	engine          atomic.Pointer[Engine]
	publisher       Publisher
	outbox          OutboxSink
	applied         AppliedSink
	keyRegistry     KeyManager
	approvals       *ApprovalBridgeImpl
	auditor         *Auditor
	decisions       AuditSink
	decisionCounter Counter
	twoPersonTags   TagResolver
	signoffSink     SignoffSink
	clock           Clock
	region          RegionResolver
	catalog         TagCatalog
	errorLog        func(err error, msg string, kv ...any)
	activeKeyID     string

	// limiter is reused across engine rebuilds so a publish does not refill every budget.
	limiter RateLimiter

	engineBuilder func(*Bundle) (*Engine, error)

	signoffMu      sync.Mutex
	activateMu     sync.Mutex
	mu             sync.Mutex
	bundles        map[bundleKey]*Bundle
	pendingSignoff map[bundleKey]*SignoffState
}

type ServiceOption func(*Service)

func WithServicePublisher(p Publisher) ServiceOption {
	return func(s *Service) { s.publisher = p }
}

func WithServiceOutbox(o OutboxSink) ServiceOption {
	return func(s *Service) { s.outbox = o }
}

func WithServiceAppliedSink(a AppliedSink) ServiceOption {
	return func(s *Service) { s.applied = a }
}

func WithServiceKeyRegistry(r KeyManager) ServiceOption {
	return func(s *Service) { s.keyRegistry = r }
}

func WithServiceApprovals(b *ApprovalBridgeImpl) ServiceOption {
	return func(s *Service) { s.approvals = b }
}

func WithServiceAuditor(a *Auditor) ServiceOption {
	return func(s *Service) { s.auditor = a }
}

// WithServiceDecisionSink is applied to every engine the Service builds, including rebuilds on Swap.
func WithServiceDecisionSink(sink AuditSink) ServiceOption {
	return func(s *Service) { s.decisions = sink }
}

// WithServiceDecisionCounter is applied to every engine the Service builds.
func WithServiceDecisionCounter(c Counter) ServiceOption {
	return func(s *Service) { s.decisionCounter = c }
}

// A nil resolver disables two-person sign-off.
func WithServiceTagResolver(t TagResolver) ServiceOption {
	return func(s *Service) { s.twoPersonTags = t }
}

func WithServiceSignoffSink(sink SignoffSink) ServiceOption {
	return func(s *Service) { s.signoffSink = sink }
}

func WithServiceClock(c Clock) ServiceOption {
	return func(s *Service) { s.clock = c }
}

func WithServiceActiveKey(keyID string) ServiceOption {
	return func(s *Service) { s.activeKeyID = keyID }
}

// WithServiceEngine is for tests; otherwise the engine is built from the first activated bundle.
func WithServiceEngine(e *Engine) ServiceOption {
	return func(s *Service) {
		if e != nil {
			s.engine.Store(e)
		}
	}
}

func WithServiceRegionResolver(r RegionResolver) ServiceOption {
	return func(s *Service) { s.region = r }
}

func WithServiceTagCatalog(c TagCatalog) ServiceOption {
	return func(s *Service) { s.catalog = c }
}

func WithServiceErrorLog(fn func(err error, msg string, kv ...any)) ServiceOption {
	return func(s *Service) {
		if fn != nil {
			s.errorLog = fn
		}
	}
}

// NewService requires a KeyManager.
func NewService(opts ...ServiceOption) (*Service, error) {
	s := &Service{
		clock:          wallClock{},
		errorLog:       func(error, string, ...any) {},
		bundles:        make(map[bundleKey]*Bundle),
		pendingSignoff: make(map[bundleKey]*SignoffState),
	}
	for _, opt := range opts {
		opt(s)
	}
	if s.keyRegistry == nil {
		return nil, errors.New("policy: NewService requires a key registry")
	}
	if s.limiter == nil {
		s.limiter = NewRateLimiter(WithRateLimiterClock(s.clock))
	}
	return s, nil
}

// operator must differ from keyID for RESTRICTED-scope bundles.
func (s *Service) Publish(ctx context.Context, raw []byte, signature []byte, keyID, tenant, role, version, operator string) (*Bundle, error) {
	return s.PublishAs(ctx, raw, signature, keyID, tenant, role, version, operator)
}

func (s *Service) PublishAs(ctx context.Context, raw []byte, signature []byte, keyID, tenant, role, version, operator string) (*Bundle, error) {
	if len(signature) == 0 {
		return nil, ErrUnsignedPolicy
	}
	bundle, err := ParseAndVerify(raw, signature, keyID, tenant, role, version, s.keyRegistry, true)
	if err != nil {
		return nil, fmt.Errorf("policy: publish: %w", err)
	}

	key := bundleKey{Tenant: tenant, Role: role}
	restricted := s.twoPersonTags != nil && RequireTwoPerson(bundle, s.twoPersonTags)

	if restricted {
		if operator == "" || operator == keyID {
			return nil, ErrTwoPersonRequiresDistinctOperator
		}
		wantSHA := hexSHA(bundle.SHA)
		now := s.clock.Now()
		s.signoffMu.Lock()
		pending := s.pendingSignoff[key]
		if pending == nil || now.After(pending.CreatedAt.Add(SignoffExpiry)) {
			state := NewSignoffState(tenant, role, wantSHA, operator, now)
			s.pendingSignoff[key] = state
			s.signoffMu.Unlock()
			return nil, ErrPendingSignoff
		}
		if pending.BundleSHA != wantSHA {
			s.signoffMu.Unlock()
			return nil, fmt.Errorf("policy: publish second sign: bundle SHA mismatch (pending %s, got %s)", pending.BundleSHA, wantSHA)
		}
		if err := RecordSecondSign(ctx, pending, operator, now, s.signoffSink); err != nil {
			s.signoffMu.Unlock()
			return nil, fmt.Errorf("policy: publish second sign: %w", err)
		}
		delete(s.pendingSignoff, key)
		s.signoffMu.Unlock()
	}

	if err := s.activate(ctx, bundle); err != nil {
		return nil, fmt.Errorf("policy: publish activate: %w", err)
	}

	if s.publisher != nil {
		if err := PublishBundle(ctx, s.publisher, s.outbox, bundle, raw, operator); err != nil {
			return bundle, fmt.Errorf("policy: publish persistence: %w", err)
		}
	}
	if s.auditor != nil {
		if err := s.auditor.OnPublish(ctx, bundle, operator); err != nil {
			s.errorLog(err, "policy: auditor.OnPublish failed", "tenant", tenant, "role", role)
		}
	}
	return bundle, nil
}

// activate errors only when the engine builder fails; audit errors go to errorLog
// so a flaky sink cannot roll back a valid activation.
func (s *Service) activate(ctx context.Context, bundle *Bundle) error {
	if bundle == nil {
		return errors.New("policy: activate requires a non-nil bundle")
	}
	builder := s.engineBuilder
	if builder == nil {
		builder = s.buildEngine
	}
	s.activateMu.Lock()
	if eng := s.engine.Load(); eng == nil {
		built, err := builder(bundle)
		if err != nil {
			s.activateMu.Unlock()
			return err
		}
		s.engine.Store(built)
	} else if err := eng.Swap(bundle); err != nil {
		s.activateMu.Unlock()
		return fmt.Errorf("swap: %w", err)
	}
	s.mu.Lock()
	s.bundles[bundleKey{Tenant: bundle.Tenant, Role: bundle.Role}] = bundle
	s.mu.Unlock()
	s.activateMu.Unlock()
	if s.auditor != nil {
		if err := s.auditor.OnBundleSwap(ctx, bundle); err != nil {
			s.errorLog(err, "policy: auditor.OnBundleSwap failed", "tenant", bundle.Tenant, "role", bundle.Role)
		}
	}
	if s.applied != nil {
		if err := RecordApplied(ctx, s.applied, bundle); err != nil {
			s.errorLog(err, "policy: RecordApplied failed", "tenant", bundle.Tenant, "role", bundle.Role)
		}
	}
	return nil
}

func (s *Service) buildEngine(bundle *Bundle) (*Engine, error) {
	celOpts := []CELOption{}
	if s.region != nil {
		celOpts = append(celOpts, WithRegionResolver(s.region))
	}
	if s.catalog != nil {
		celOpts = append(celOpts, WithTagCatalog(s.catalog))
	}
	env, err := NewCELEnvironment(celOpts...)
	if err != nil {
		return nil, fmt.Errorf("cel env: %w", err)
	}
	opts := []EngineOption{WithCELEnv(env), WithEngineClock(s.clock)}
	if s.approvals != nil {
		opts = append(opts, WithApprovalBridge(s.approvals))
	}
	// Re-applied on every rebuild so a publish never drops the sink.
	if s.decisions != nil {
		opts = append(opts, WithAuditSink(s.decisions))
	}
	if s.decisionCounter != nil {
		opts = append(opts, WithCounter(s.decisionCounter))
	}
	// Always install a limiter: a nil one lets rate-limited requests fall through to ALLOW.
	// Budgets are per process; replicas each get the full allowance.
	opts = append(opts, WithRateLimiter(s.limiter))
	return NewEngine(bundle, opts...)
}

func (s *Service) Evaluate(ctx context.Context, op Operation, caller Caller) (Decision, error) {
	eng := s.engine.Load()
	if eng == nil {
		return Decision{}, errors.New("policy: Evaluate before any bundle activation")
	}
	return eng.Evaluate(ctx, op, caller)
}

// RecordRefusal audits a deny the engine never made, such as an agent with no role.
// A nil Service or decision sink is a no-op.
func (s *Service) RecordRefusal(ctx context.Context, caller Caller, op Operation, reason DenyReason) error {
	if s == nil || s.decisions == nil {
		return nil
	}
	now := time.Now().UTC()
	if s.clock != nil {
		now = s.clock.Now().UTC()
	}
	ev := PolicyDecisionEvent{
		Caller:    caller,
		Op:        op,
		Outcome:   OutcomeDeny,
		Reason:    reason,
		DecidedAt: now,
	}
	// Bound the sink call, matching Engine.emit.
	sinkCtx, cancel := context.WithTimeout(ctx, auditSinkTimeout)
	defer cancel()
	if err := s.decisions.OnDecision(sinkCtx, ev); err != nil {
		return fmt.Errorf("policy: record refusal: %w", err)
	}
	return nil
}

// ActiveBundle is nil before any activation. See Engine.ActiveBundle.
func (s *Service) ActiveBundle() *Bundle {
	eng := s.engine.Load()
	if eng == nil {
		return nil
	}
	return eng.ActiveBundle()
}

// ErrLibraryInProduction: the library is example policy, never a production baseline.
var ErrLibraryInProduction = errors.New("policy: the starter policy library is not loadable in production")

// LoadLibrary tags each bundle's Role by policy name. Refused in production.
func (s *Service) LoadLibrary(ctx context.Context, tenant string) error {
	if deployenv.IsProduction(os.Getenv("SUPERCLUSTER_ENV")) {
		return fmt.Errorf("policy: LoadLibrary: %w", ErrLibraryInProduction)
	}
	refs, err := Library()
	if err != nil {
		return fmt.Errorf("policy: LoadLibrary: %w", err)
	}
	for _, ref := range refs {
		role := ref.Name
		bundle := NewBundleFromPolicy(tenant, ref.Policy, ref.Raw, libraryBundleVersion)
		bundle.Role = role
		if err := s.activate(ctx, bundle); err != nil {
			return fmt.Errorf("policy: LoadLibrary activate %q: %w", role, err)
		}
	}
	return nil
}

// LoadLibraryPolicy activates one policy unsigned with Role set to its single agent
// key, so per-role directive recovery finds it. Zero or many agents is an error.
func (s *Service) LoadLibraryPolicy(ctx context.Context, tenant, name string) (string, error) {
	if deployenv.IsProduction(os.Getenv("SUPERCLUSTER_ENV")) {
		return "", fmt.Errorf("policy: LoadLibraryPolicy: %w", ErrLibraryInProduction)
	}
	refs, err := Library()
	if err != nil {
		return "", fmt.Errorf("policy: LoadLibraryPolicy: %w", err)
	}
	for _, ref := range refs {
		if ref.Name != name {
			continue
		}
		if len(ref.Policy.Agents) != 1 {
			return "", fmt.Errorf("policy: LoadLibraryPolicy %q: policy declares %d agents, want exactly 1 (per-role bundle needs an unambiguous role)", name, len(ref.Policy.Agents))
		}
		var role string
		for agentRole := range ref.Policy.Agents {
			role = agentRole
		}
		bundle := NewBundleFromPolicy(tenant, ref.Policy, ref.Raw, libraryBundleVersion)
		bundle.Role = role
		if err := s.activate(ctx, bundle); err != nil {
			return "", fmt.Errorf("policy: LoadLibraryPolicy activate %q: %w", role, err)
		}
		return role, nil
	}
	return "", fmt.Errorf("policy: LoadLibraryPolicy: no embedded reference policy named %q", name)
}

// ActivateDerivedPolicy activates compiled-in policy unsigned: a hand-built Policy
// cannot produce the DSL bytes the signed Publish path needs.
func (s *Service) ActivateDerivedPolicy(ctx context.Context, tenant, role, version string, p Policy) error {
	if tenant == "" {
		return errors.New("policy: ActivateDerivedPolicy requires a tenant")
	}
	if role == "" {
		return errors.New("policy: ActivateDerivedPolicy requires a role")
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return fmt.Errorf("policy: ActivateDerivedPolicy marshal: %w", err)
	}
	bundle := NewBundleFromPolicy(tenant, p, raw, version)
	bundle.Role = role
	if err := s.activate(ctx, bundle); err != nil {
		return fmt.Errorf("policy: ActivateDerivedPolicy activate %q: %w", role, err)
	}
	return nil
}

// Sorted by role. Returned bundles are shared; treat them as read-only.
func (s *Service) ListActiveBundles(tenant string) []*Bundle {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*Bundle
	for k, b := range s.bundles {
		if k.Tenant == tenant {
			out = append(out, b)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Role < out[j].Role })
	return out
}

// Historical bundles keep verifying; only new Publishes with the old key fail.
func (s *Service) RotateSigningKey(keyID string) error {
	if s.keyRegistry == nil {
		return errors.New("policy: RotateSigningKey requires a key registry")
	}
	if keyID == "" {
		return errors.New("policy: RotateSigningKey requires a non-empty keyID")
	}
	s.mu.Lock()
	if s.activeKeyID != "" {
		s.keyRegistry.Deactivate(s.activeKeyID)
	}
	s.activeKeyID = keyID
	s.mu.Unlock()
	return nil
}

// RegisterVerifyKey fails unless the registry is an *InMemoryKeyRegistry, so a
// misconfiguration fails at boot.
func (s *Service) RegisterVerifyKey(keyID string, pub ed25519.PublicKey) error {
	registry, ok := s.keyRegistry.(*InMemoryKeyRegistry)
	if !ok {
		return fmt.Errorf("policy: RegisterVerifyKey requires an *InMemoryKeyRegistry, got %T", s.keyRegistry)
	}
	registry.Register(keyID, pub)
	return nil
}
