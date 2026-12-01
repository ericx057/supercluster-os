package policy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ericx057/supercluster-os/data/adapter/core"
)

const auditSinkTimeout = 50 * time.Millisecond

// Bundle is immutable. SHA is the SHA-256 of the canonical YAML; Version is the cache-key suffix.
type Bundle struct {
	Tenant      string
	Role        string
	Policy      Policy
	SHA         [32]byte
	Version     string
	PublishedAt time.Time
}

// NewBundleFromPolicy runs AssignRuleIDs so callers cannot skip it.
func NewBundleFromPolicy(tenant string, p Policy, raw []byte, version string) *Bundle {
	return &Bundle{
		Tenant:      tenant,
		Policy:      p.AssignRuleIDs(),
		SHA:         sha256Of(raw),
		Version:     version,
		PublishedAt: time.Now().UTC(),
	}
}

func sha256Of(raw []byte) [32]byte {
	return sha256.Sum256(raw)
}

// PolicyDecisionEvent fields are wire-stable scalars.
type PolicyDecisionEvent struct {
	PolicySHA     string
	PolicyVersion string
	Caller        Caller
	Op            Operation
	Outcome       Outcome
	Reason        DenyReason
	RuleIDs       []RuleID
	RetryAfter    time.Duration
	ApprovalID    string
	DecidedAt     time.Time
	EvalLatency   time.Duration
	// ResolutionPath records how an approval resolution was settled, such as "human" or "reused"; else empty.
	ResolutionPath string
	PrecedentID    string
	// PrecedentDecidedBy/At name the human decision a replay stands on; the precedent
	// id alone does not survive a restart.
	PrecedentDecidedBy string
	PrecedentDecidedAt time.Time
	// KThreshold is recorded with AggDiscount so the discount can be re-checked.
	AggDiscount bool
	KThreshold  int
	// Tier and Ceiling are strings because the enum's zero value (PUBLIC) is a real tier.
	Tier    string
	Ceiling string
	// ConfigVersion labels the decider's own settings, versioned independently of PolicyVersion.
	ConfigVersion    string
	EscalationReason string
	// Generalizable marks a resolution eligible for replay on future matching requests.
	Generalizable bool
	// Outcome collapses every grant form to ALLOW; these preserve which one was chosen.
	ResolutionKind string
	ScopedColumns  []string
	MonitorTag     string
	// RequestedBy is set when Caller names the deciding operator instead of the requester.
	RequestedBy Caller
	// Zero means not time-boxed, or nothing granted.
	GrantExpiresAt time.Time
	// BreakGlassGrantID is not named GrantID: GrantExpiresAt here is the approval
	// grant's window, unrelated to break-glass.
	BreakGlassGrantID string
	RedirectTable     string
}

// AuditSink must not block; sink errors never fail the request.
type AuditSink interface {
	OnDecision(ctx context.Context, ev PolicyDecisionEvent) error
}

// Counter labels are coarse to bound cardinality.
type Counter interface {
	Inc(labels map[string]string)
}

// NotificationHook may block.
type NotificationHook func(ctx context.Context, d Decision, op Operation, caller Caller)

type AnomalyHook func(ctx context.Context, d Decision, op Operation, caller Caller)

// A non-nil resolved means the submission was settled during the call and is
// applied; nil means a human still has to decide.
type ApprovalBridge interface {
	RequestApproval(ctx context.Context, op Operation, caller Caller, matchingExprs []string) (id string, resolved *Resolution, err error)
}

type EngineOption func(*Engine)

func WithAuditSink(s AuditSink) EngineOption { return func(e *Engine) { e.sink = s } }

func WithCounter(c Counter) EngineOption { return func(e *Engine) { e.counter = c } }

func WithNotificationHook(h NotificationHook) EngineOption {
	return func(e *Engine) { e.notify = h }
}

func WithAnomalyHook(h AnomalyHook) EngineOption { return func(e *Engine) { e.anomaly = h } }

func WithApprovalBridge(b ApprovalBridge) EngineOption {
	return func(e *Engine) { e.approvals = b }
}

func WithDecisionCache(c DecisionCache) EngineOption {
	return func(e *Engine) { e.cache = c }
}

// Without an env, a bundle using CEL features fails closed.
func WithCELEnv(env *CELEnvironment) EngineOption { return func(e *Engine) { e.cel = env } }

// A nil limiter disables rate gating.
func WithRateLimiter(r RateLimiter) EngineOption { return func(e *Engine) { e.rate = r } }

// The clock also supplies CEL `now` when ec.Now is zero.
func WithEngineClock(c Clock) EngineOption { return func(e *Engine) { e.clock = c } }

// The hook runs inline before Evaluate returns; it must not block.
func WithSinkErrorHook(h func(error)) EngineOption {
	return func(e *Engine) { e.onSinkError = h }
}

type Engine struct {
	bundle       atomic.Value // *Bundle
	cel          *CELEnvironment
	rate         RateLimiter
	cache        DecisionCache
	sink         AuditSink
	notify       NotificationHook
	anomaly      AnomalyHook
	counter      Counter
	approvals    ApprovalBridge
	clock        Clock
	onSinkError  func(error)
	sinkFailures atomic.Uint64
}

func NewEngine(initial *Bundle, opts ...EngineOption) (*Engine, error) {
	if initial == nil {
		return nil, errors.New("policy: NewEngine requires a non-nil initial Bundle")
	}
	e := &Engine{clock: wallClock{}}
	for _, opt := range opts {
		opt(e)
	}
	e.bundle.Store(initial)
	return e, nil
}

func (e *Engine) Swap(b *Bundle) error {
	if b == nil {
		return errors.New("policy: Swap requires a non-nil Bundle")
	}
	e.bundle.Store(b)
	if e.cache != nil {
		e.cache.InvalidateAll()
	}
	// Reset so a more restrictive bundle applies immediately.
	if e.rate != nil {
		e.rate.Reset()
	}
	return nil
}

// ActiveBundle is the bundle to re-resolve stripped directives from, so decision and
// directives come from the same document; a role-keyed lookup can miss it.
func (e *Engine) ActiveBundle() *Bundle {
	b, _ := e.bundle.Load().(*Bundle)
	return b
}

func (e *Engine) SinkFailureCount() uint64 {
	return e.sinkFailures.Load()
}

// Evaluate returns the sanitised Decision; the audit sink sees the full one. Cache
// hits still flow through audit, counters and hooks.
func (e *Engine) Evaluate(ctx context.Context, op Operation, caller Caller) (Decision, error) {
	start := e.clock.Now()
	bundle := e.bundle.Load().(*Bundle)
	cacheKey := ""
	if e.cache != nil && !strings.Contains(caller.TenantID, "|") && !strings.Contains(caller.Role, "|") {
		cacheKey = op.ShapeHash() + "|" + caller.TenantID + "|" + caller.Role + "|" + bundle.Version
		if hit, ok := e.cache.Get(cacheKey); ok {
			// Fresh DecidedAt: the record reflects this evaluation, not the cached one.
			hit.DecidedAt = e.clock.Now()
			hit.EvalLatency = hit.DecidedAt.Sub(start)
			e.emit(ctx, hit, op, caller)
			return hit.Sanitise(), nil
		}
	}

	d, cacheable, err := e.compute(ctx, bundle, op, caller)
	// Stamp identity before the error check: even a failed decision must be audited.
	d.PolicySHA = hex.EncodeToString(bundle.SHA[:])
	d.PolicyVersion = bundle.Version
	d.DecidedAt = e.clock.Now()
	d.EvalLatency = d.DecidedAt.Sub(start)
	if err != nil {
		e.emit(ctx, d, op, caller)
		return Decision{}, err
	}

	e.emit(ctx, d, op, caller)

	// Never cache APPROVAL_REQUIRED or anything compute marked uncacheable. Guarding
	// Put suffices: cacheability is a pure function of the key's inputs.
	if e.cache != nil && cacheKey != "" && cacheable && d.Outcome != OutcomeApprovalRequired {
		e.cache.Put(cacheKey, d)
	}
	return d.Sanitise(), nil
}

// compute returns (decision, cacheable). Ignoring cacheable reintroduces the
// fail-open the CEL gates exist to prevent.
func (e *Engine) compute(ctx context.Context, bundle *Bundle, op Operation, caller Caller) (Decision, bool, error) {
	denyMatches, allowMatches := MatchRules(bundle.Policy, caller.Role, op)

	hasGrantRule := false
	for _, m := range allowMatches {
		if m.Rule.GrantID != "" {
			hasGrantRule = true
			break
		}
	}

	grantNow := op.Now
	if grantNow.IsZero() {
		grantNow = e.clock.Now()
	}
	allowMatches = dropInapplicableGrantRules(allowMatches, caller, grantNow)

	if d, final := e.checkDeny(denyMatches); final {
		return d, true, nil
	}
	if d, final := e.checkOutOfScope(allowMatches, caller.Role); final {
		return d, !hasGrantRule, nil
	}

	resolved, err := ResolveAllowSet(allowMatches, caller)
	if err != nil {
		return Decision{}, false, fmt.Errorf("policy: resolve allow set: %w", err)
	}
	auditIDs := append([]RuleID(nil), resolved.AppliedRuleIDs...)
	resolved = applyColumnScope(resolved, op)
	resolved.BundleVersion = bundle.Version

	hasCallerRowFilter := false
	for _, m := range allowMatches {
		if strings.Contains(m.Rule.RowFilter, "caller.") {
			hasCallerRowFilter = true
			break
		}
	}
	cacheable := !hasGrantRule &&
		!hasCallerRowFilter &&
		len(resolved.ConstraintExprs) == 0 &&
		len(resolved.ApprovalRequired) == 0 &&
		resolved.RateLimits == nil &&
		resolved.GrantID == ""

	if columnScopeRefused(resolved, op) {
		return Decision{Outcome: OutcomeDeny, Reason: ReasonOutOfScope, RuleIDs: auditIDs}, cacheable, nil
	}

	if d, final := e.checkFilters(resolved, op, auditIDs); final {
		return d, cacheable, nil
	}
	if d, final := e.checkCostCaps(resolved, op, auditIDs); final {
		return d, cacheable, nil
	}
	if d, final := e.checkCELConstraints(ctx, resolved, op, caller, auditIDs); final {
		return d, cacheable, nil
	}
	if d, final := e.checkRateLimit(op, caller, resolved, auditIDs); final {
		return d, cacheable, nil
	}
	if d, final, err := e.checkApprovalRequired(ctx, resolved, op, caller, auditIDs); final {
		return d, cacheable, err
	}

	// A mandated row filter is a restriction: label it AllowWithRedaction so guards
	// fire if directive recovery later yields nothing.
	restricted := len(resolved.ColumnExclude) > 0 || resolved.RowFilter.Root.Op != core.FilterOpUnspecified
	if restricted {
		return Decision{
			Outcome:       OutcomeAllowWithRedaction,
			RedactColumns: append([]string(nil), resolved.ColumnExclude...),
			RowFilter:     resolved.RowFilter,
			RuleIDs:       auditIDs,
			GrantID:       resolved.GrantID,
		}, cacheable, nil
	}
	return Decision{
		Outcome:   OutcomeAllow,
		RowFilter: resolved.RowFilter,
		RuleIDs:   auditIDs,
		GrantID:   resolved.GrantID,
	}, cacheable, nil
}

func (e *Engine) checkDeny(denyMatches []Match) (Decision, bool) {
	if len(denyMatches) == 0 {
		return Decision{}, false
	}
	winner := ResolveDeny(denyMatches)
	return Decision{
		Outcome: OutcomeDeny,
		Reason:  winner.Reason,
		RuleIDs: []RuleID{winner.RuleID},
	}, true
}

// An empty role gets MISSING_ROLE: it cannot match anything, so it is a wiring bug.
func (e *Engine) checkOutOfScope(allowMatches []Match, role string) (Decision, bool) {
	if len(allowMatches) > 0 {
		return Decision{}, false
	}
	reason := ReasonOutOfScope
	if strings.TrimSpace(role) == "" {
		reason = ReasonMissingRole
	}
	return Decision{
		Outcome: OutcomeDeny,
		Reason:  reason,
	}, true
}

// checkFilters enforces the filters_required gate; a field marked NonConjunctive does not count.
func (e *Engine) checkFilters(resolved ResolvedAllow, op Operation, auditIDs []RuleID) (Decision, bool) {
	for _, f := range resolved.FiltersRequired {
		if v, ok := op.Filters[f]; !ok || !filterConstrains(v) {
			return Decision{
				Outcome: OutcomeDeny,
				Reason:  ReasonMissingRequiredFilter,
				RuleIDs: auditIDs,
			}, true
		}
	}
	return Decision{}, false
}

func (e *Engine) checkCostCaps(resolved ResolvedAllow, op Operation, auditIDs []RuleID) (Decision, bool) {
	if resolved.CostCaps == nil {
		return Decision{}, false
	}
	if resolved.CostCaps.BigQueryBytesPerDay > 0 && op.EstBytes > resolved.CostCaps.BigQueryBytesPerDay {
		return Decision{
			Outcome: OutcomeDeny,
			Reason:  ReasonCostCapExceeded,
			RuleIDs: auditIDs,
		}, true
	}
	if resolved.CostCaps.SnowflakeCreditsPerDay > 0 && op.EstCredits > resolved.CostCaps.SnowflakeCreditsPerDay {
		return Decision{
			Outcome: OutcomeDeny,
			Reason:  ReasonCostCapExceeded,
			RuleIDs: auditIDs,
		}, true
	}
	return Decision{}, false
}

// A CEL eval error or a missing CEL env fails closed.
func (e *Engine) checkCELConstraints(ctx context.Context, resolved ResolvedAllow, op Operation, caller Caller, auditIDs []RuleID) (Decision, bool) {
	if len(resolved.ConstraintExprs) == 0 {
		return Decision{}, false
	}
	if e.cel == nil {
		return Decision{
			Outcome: OutcomeDeny,
			Reason:  ReasonConstraintViolation,
			RuleIDs: auditIDs,
		}, true
	}
	ec := buildExprContext(op, caller, e.clock)
	for i, expr := range resolved.ConstraintExprs {
		ok, err := e.cel.Eval(ctx, expr, ec)
		if err != nil {
			var cerr *core.Error
			if errors.As(err, &cerr) && cerr.Code == core.POLICY_TIMEOUT {
				return Decision{
					Outcome: OutcomeDeny,
					Reason:  ReasonPolicyTimeout,
					RuleIDs: auditIDs,
				}, true
			}
			slog.Error("policy: constraint CEL eval failed", "expr_index", i, "rules", auditIDs, "category", celErrCategory(err))
			return Decision{
				Outcome: OutcomeDeny,
				Reason:  ReasonPolicyEvalError,
				RuleIDs: auditIDs,
			}, true
		}
		if !ok {
			return Decision{
				Outcome: OutcomeDeny,
				Reason:  ReasonConstraintViolation,
				RuleIDs: auditIDs,
			}, true
		}
	}
	return Decision{}, false
}

// celErrCategory names a CEL failure without its text: the wrapped error
// embeds the expression source, and policy literals must not reach logs.
func celErrCategory(err error) string {
	var cerr *core.Error
	if errors.As(err, &cerr) {
		return cerr.Code.String()
	}
	return "cel_eval_error"
}

// Sequenced after constraints so a denied constraint consumes no token.
func (e *Engine) checkRateLimit(op Operation, caller Caller, resolved ResolvedAllow, auditIDs []RuleID) (Decision, bool) {
	if e.rate == nil {
		return Decision{}, false
	}
	granted, retry := e.rate.Reserve(caller.TenantID, caller.Role, op, resolved)
	if granted {
		return Decision{}, false
	}
	return Decision{
		Outcome:    OutcomeRateLimited,
		RetryAfter: retry,
		RuleIDs:    auditIDs,
	}, true
}

// checkApprovalRequired: any path that cannot prove no expression matched must be
// final and deny; a non-final empty Decision falls through to ALLOW.
func (e *Engine) checkApprovalRequired(ctx context.Context, resolved ResolvedAllow, op Operation, caller Caller, auditIDs []RuleID) (Decision, bool, error) {
	if len(resolved.ApprovalRequired) == 0 {
		return Decision{}, false, nil
	}
	// Cannot evaluate is not "does not match".
	if e.cel == nil {
		return Decision{
			Outcome: OutcomeDeny,
			Reason:  ReasonApprovalUnavailable,
			RuleIDs: auditIDs,
		}, true, nil
	}
	var matching []string
	ec := buildExprContext(op, caller, e.clock)
	for i, expr := range resolved.ApprovalRequired {
		ok, err := e.cel.Eval(ctx, expr, ec)
		if err != nil {
			slog.Error("policy: approval_required CEL eval failed", "expr_index", i, "rules", auditIDs, "category", celErrCategory(err))
			return Decision{
				Outcome: OutcomeDeny,
				Reason:  ReasonPolicyEvalError,
				RuleIDs: auditIDs,
			}, true, nil
		}
		if ok {
			matching = append(matching, expr)
		}
	}
	// Every expression evaluated and none matched: the only legitimate fall-through.
	if len(matching) == 0 {
		return Decision{}, false, nil
	}
	// A match with no bridge has no human to ask, so deny.
	if e.approvals == nil {
		return Decision{
			Outcome: OutcomeDeny,
			Reason:  ReasonApprovalUnavailable,
			RuleIDs: auditIDs,
		}, true, nil
	}
	ref := ApprovalRuleRef{Role: caller.Role, Version: resolved.BundleVersion, RuleIDs: auditIDs}
	ctx = WithApprovalRuleRef(ctx, ref)
	id, settled, err := e.approvals.RequestApproval(ctx, op, caller, matching)
	if err != nil {
		slog.Error("policy: approval bridge failed", "rules", auditIDs, "err", err)
		return Decision{
			Outcome: OutcomeDeny,
			Reason:  ReasonApprovalUnavailable,
			RuleIDs: auditIDs,
		}, true, fmt.Errorf("policy: approval bridge: %w", err)
	}
	if settled != nil {
		switch e.settledOutcome(*settled) {
		case settledGrant:
			return Decision{}, false, nil
		case settledDeny:
			return Decision{
				Outcome: OutcomeDeny,
				Reason:  ReasonApprovalDenied,
				RuleIDs: auditIDs,
			}, true, nil
		}
	}
	return Decision{
		Outcome:    OutcomeApprovalRequired,
		ApprovalID: id,
		RowFilter:  resolved.RowFilter,
		RuleIDs:    auditIDs,
	}, true, nil
}

type settledKind int

const (
	// settledUnapplicable is the default for anything not positively read.
	settledUnapplicable settledKind = iota
	settledGrant
	settledDeny
)

// Only a plain grant or deny is applied: conditional grants are not enforced
// downstream, so applying them would hand over more than the operator allowed.
func (e *Engine) settledOutcome(res Resolution) settledKind {
	if !res.ExpiresAt.IsZero() && e.clock.Now().After(res.ExpiresAt) {
		return settledUnapplicable // time box lapsed: ask a human again
	}
	switch res.Kind {
	case ResolutionGrant:
		return settledGrant
	case ResolutionDeny:
		return settledDeny
	default:
		return settledUnapplicable
	}
}

func (e *Engine) emit(ctx context.Context, d Decision, op Operation, caller Caller) {
	if e.sink != nil {
		// Copy RuleIDs so the sink cannot retain a slice we later mutate.
		ev := PolicyDecisionEvent{
			PolicySHA:     d.PolicySHA,
			PolicyVersion: d.PolicyVersion,
			Caller:        caller,
			Op:            op,
			Outcome:       d.Outcome,
			Reason:        d.Reason,
			RuleIDs:       append([]RuleID(nil), d.RuleIDs...),
			RetryAfter:    d.RetryAfter,
			ApprovalID:    d.ApprovalID,
			DecidedAt:     d.DecidedAt,
			EvalLatency:   d.EvalLatency,

			BreakGlassGrantID: d.GrantID,
		}
		// Bound the sink call so a slow sink cannot stall the hot path.
		sinkCtx, cancel := context.WithTimeout(ctx, auditSinkTimeout)
		err := e.sink.OnDecision(sinkCtx, ev)
		cancel()
		if err != nil {
			e.sinkFailures.Add(1)
			if e.onSinkError != nil {
				e.onSinkError(err)
			}
		}
	}
	if e.counter != nil {
		e.counter.Inc(map[string]string{
			"outcome": d.Outcome.String(),
			"reason":  string(d.Reason),
		})
	}
	if e.anomaly != nil {
		e.anomaly(ctx, d, op, caller)
	}
	if d.Outcome == OutcomeDeny && e.notify != nil {
		e.notify(ctx, d, op, caller)
	}
}

func buildExprContext(op Operation, caller Caller, clk Clock) ExpressionContext {
	now := op.Now
	if now.IsZero() {
		now = clk.Now()
	}
	return ExpressionContext{
		Op:     op,
		Caller: caller,
		Row:    op.Row,
		Now:    now,
	}
}
