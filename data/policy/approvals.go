package policy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultApprovalExpiry: a pending approval is auto-rejected on the first sweep after it.
const DefaultApprovalExpiry = 1 * time.Hour

const ReasonApprovalTimeout DenyReason = "APPROVAL_TIMEOUT"

const (
	resolutionPathHuman  = "human"
	resolutionPathReused = "reused"

	consoleDecisionApproved = "approved"
	consoleDecisionRejected = "rejected"

	sweepOperatorID = "auto-reject"
)

// ErrUnauthorizedOperator is also returned for an empty operator when no registry is set.
var ErrUnauthorizedOperator = errors.New("policy: unauthorized operator")

// ErrApprovalNotPending is returned before any audit record is written.
var ErrApprovalNotPending = errors.New("policy: approval not pending")

type OperatorRegistry interface {
	IsAuthorized(ctx context.Context, operator string) (bool, error)
}

type ConsoleApprovalService interface {
	Submit(ctx context.Context, req ApprovalSubmission) (id string, err error)
	Decide(ctx context.Context, id string, operator string, decision string, comment string) error
	DecideResolved(ctx context.Context, id string, operator string, res Resolution) error
	SweepExpired(ctx context.Context) (rejected int, err error)
}

type ApprovalSubmission struct {
	Tenant      string
	Caller      Caller
	Op          Operation
	Conditions  []string // matching approval_required expressions
	SubmittedAt time.Time
	ExpiresAt   time.Time
	Rule        ApprovalRuleRef
}

// WebhookSink runs only after the console submission succeeds; its errors never fail it.
type WebhookSink func(ctx context.Context, url string, payload []byte) error

// ResolvedChecker lets a service that settled an id during Submit suppress a
// contradicting APPROVAL_TIMEOUT on the next sweep.
type ResolvedChecker interface {
	// TakeResolved consumes the fact: each id is asked at most once.
	TakeResolved(id string) bool
}

// ResolutionReader reports a decision recorded outside this process.
type ResolutionReader interface {
	// ok is false while pending, or when the approval expired without a human decision.
	ResolvedDecision(ctx context.Context, id string) (operator string, res Resolution, ok bool, err error)
}

// ApprovedCaseFinder is an optional interface a ConsoleApprovalService
// implements to find a still-valid human grant for an identical request.
type ApprovedCaseFinder interface {
	FindApproved(ctx context.Context, req ApprovalSubmission) (id string, res Resolution, ok bool, err error)
}

// DeniedCaseFinder is the denial counterpart: a recent human denial of an
// identical request is returned as a settled DENY instead of a new case.
type DeniedCaseFinder interface {
	FindDenied(ctx context.Context, req ApprovalSubmission) (id string, res Resolution, ok bool, err error)
}

type pendingApproval struct {
	id        string
	tenant    string
	expiresAt time.Time
	// caller and op let the decision record name the access a human authorized.
	// op is deep-copied so later caller mutation cannot rewrite it.
	caller Caller
	op     Operation
}

type ApprovalBridgeImpl struct {
	svc           ConsoleApprovalService
	webhook       WebhookSink
	webhookURL    string
	clock         Clock
	defaultExpiry time.Duration
	auditSink     AuditSink
	operatorReg   OperatorRegistry
	onSinkError   func(error)

	webhookFailures atomic.Uint64

	mu      sync.Mutex
	pending []pendingApproval
}

type ApprovalBridgeOption func(*ApprovalBridgeImpl)

func WithWebhookNotification(sink WebhookSink, url string) ApprovalBridgeOption {
	return func(b *ApprovalBridgeImpl) {
		b.webhook = sink
		b.webhookURL = url
	}
}

func WithApprovalExpiry(d time.Duration) ApprovalBridgeOption {
	return func(b *ApprovalBridgeImpl) { b.defaultExpiry = d }
}

func WithApprovalAuditSink(sink AuditSink) ApprovalBridgeOption {
	return func(b *ApprovalBridgeImpl) { b.auditSink = sink }
}

// WithOperatorRegistry gates Decide; without it any non-empty operator is accepted.
func WithOperatorRegistry(reg OperatorRegistry) ApprovalBridgeOption {
	return func(b *ApprovalBridgeImpl) { b.operatorReg = reg }
}

// The hook must be fast and non-blocking; the bridge does not retry.
func WithApprovalSinkErrorHook(hook func(error)) ApprovalBridgeOption {
	return func(b *ApprovalBridgeImpl) { b.onSinkError = hook }
}

func NewApprovalBridge(svc ConsoleApprovalService, clock Clock, opts ...ApprovalBridgeOption) *ApprovalBridgeImpl {
	if clock == nil {
		clock = wallClock{}
	}
	b := &ApprovalBridgeImpl{
		svc:           svc,
		clock:         clock,
		defaultExpiry: DefaultApprovalExpiry,
	}
	for _, opt := range opts {
		opt(b)
	}
	return b
}

func (b *ApprovalBridgeImpl) WebhookFailureCount() uint64 {
	return b.webhookFailures.Load()
}

// SettlingApprovalService reports only what the submitting call itself decided;
// later human decisions arrive through the ordinary queue.
type SettlingApprovalService interface {
	ResolvedNow(id string) (Resolution, bool)
}

func (b *ApprovalBridgeImpl) RequestApproval(ctx context.Context, op Operation, caller Caller, matchingExprs []string) (string, *Resolution, error) {
	if b.svc == nil {
		return "", nil, fmt.Errorf("policy: ApprovalBridge requires a console service")
	}
	now := b.clock.Now()
	expiresAt := now.Add(b.defaultExpiry)
	req := ApprovalSubmission{
		Tenant:      caller.TenantID,
		Caller:      caller,
		Op:          op,
		Conditions:  append([]string(nil), matchingExprs...),
		SubmittedAt: now,
		ExpiresAt:   expiresAt,
	}
	req.Rule, _ = ApprovalRuleRefFrom(ctx)
	// A retry of an already-approved request reuses that case instead of
	// opening a new one. A lookup error falls through to Submit (fail closed).
	if finder, ok := b.svc.(ApprovedCaseFinder); ok {
		if id, res, found, ferr := finder.FindApproved(ctx, req); ferr == nil && found {
			reusable := res.Kind == ResolutionGrant && (res.ExpiresAt.IsZero() || !now.After(res.ExpiresAt))
			if reusable {
				b.emitReused(ctx, id, caller, op, res)
				return id, &res, nil
			}
		} else if ferr != nil && b.onSinkError != nil {
			b.onSinkError(fmt.Errorf("policy: find approved case: %w", ferr))
		}
	}
	if finder, ok := b.svc.(DeniedCaseFinder); ok {
		if id, res, found, ferr := finder.FindDenied(ctx, req); ferr == nil && found {
			b.emitReused(ctx, id, caller, op, res)
			return id, &res, nil
		} else if ferr != nil && b.onSinkError != nil {
			b.onSinkError(fmt.Errorf("policy: find denied case: %w", ferr))
		}
	}
	id, err := b.svc.Submit(ctx, req)
	if err != nil {
		return "", nil, fmt.Errorf("policy: console submit: %w", err)
	}
	// Ask before anything else observes the id. A settled submission still gets
	// pending bookkeeping so the sweep reaches it.
	var settled *Resolution
	if s, ok := b.svc.(SettlingApprovalService); ok {
		if res, resolved := s.ResolvedNow(id); resolved {
			settled = &res
		}
	}
	b.mu.Lock()
	// A pending retry returns the existing id; track and notify it once.
	fresh := !slices.ContainsFunc(b.pending, func(p pendingApproval) bool { return p.id == id })
	if fresh {
		b.pending = append(b.pending, pendingApproval{
			id:        id,
			tenant:    caller.TenantID,
			expiresAt: expiresAt,
			caller:    caller,
			op:        cloneOperation(op),
		})
	}
	b.mu.Unlock()
	if fresh && b.webhook != nil && b.webhookURL != "" {
		// Never send the operation envelope: the webhook gets only a SHA-256 hint.
		payload := webhookPayload(id, caller, op)
		if err := b.webhook(ctx, b.webhookURL, payload); err != nil {
			b.webhookFailures.Add(1)
			if b.onSinkError != nil {
				b.onSinkError(fmt.Errorf("policy: webhook: %w", err))
			}
		}
	}
	return id, settled, nil
}

func (b *ApprovalBridgeImpl) emitReused(ctx context.Context, id string, caller Caller, op Operation, res Resolution) {
	if b.auditSink == nil {
		return
	}
	ev := PolicyDecisionEvent{
		Caller:         caller,
		Op:             cloneOperation(op),
		ApprovalID:     id,
		Outcome:        res.Outcome(),
		DecidedAt:      b.clock.Now().UTC(),
		ResolutionPath: resolutionPathReused,
		GrantExpiresAt: res.ExpiresAt,
		ResolutionKind: res.Kind.String(),
	}
	if err := b.auditSink.OnDecision(ctx, ev); err != nil && b.onSinkError != nil {
		b.onSinkError(fmt.Errorf("policy: decision sink: %w", err))
	}
}

// SubmissionReader reports the request behind an id from shared storage so any
// replica's decision names it. ok is false when unknown or already decided.
type SubmissionReader interface {
	Submission(ctx context.Context, id string) (caller Caller, op Operation, ok bool, err error)
}

// Decide writes the audit record first; a failed write refuses the decision.
// An empty operator is never accepted.
func (b *ApprovalBridgeImpl) Decide(ctx context.Context, id string, operator string, decision string, comment string) error {
	if b.svc == nil {
		return fmt.Errorf("policy: ApprovalBridge requires a console service")
	}
	if err := b.authorize(ctx, operator); err != nil {
		return err
	}
	caller, op, err := b.requestOf(ctx, id)
	if err != nil {
		return err
	}
	if err := b.recordDecision(ctx, PolicyDecisionEvent{
		Caller:      Caller{AgentID: operator},
		RequestedBy: caller,
		Op:          op,
		ApprovalID:  id,
		Outcome:     decisionOutcome(decision),
		Reason:      decisionReason(decision),
		DecidedAt:   b.clock.Now().UTC(),
	}); err != nil {
		return err
	}
	if err := b.svc.Decide(ctx, id, operator, decision, comment); err != nil {
		return fmt.Errorf("policy: console decide: %w", err)
	}
	b.removePending(id)
	return nil
}

// DecideResolved validates, then follows Decide's authorisation and record-first rule.
func (b *ApprovalBridgeImpl) DecideResolved(ctx context.Context, id string, operator string, res Resolution) error {
	if b.svc == nil {
		return fmt.Errorf("policy: ApprovalBridge requires a console service")
	}
	if err := b.authorize(ctx, operator); err != nil {
		return err
	}
	if err := res.Valid(); err != nil {
		return fmt.Errorf("policy: decide resolved: %w", err)
	}
	caller, op, err := b.requestOf(ctx, id)
	if err != nil {
		return err
	}
	// Caller is the operator; the judged request is in Op and RequestedBy.
	if err := b.recordDecision(ctx, PolicyDecisionEvent{
		Caller:         Caller{AgentID: operator},
		RequestedBy:    caller,
		Op:             op,
		ApprovalID:     id,
		Outcome:        res.Outcome(),
		Reason:         ResolutionReason(res),
		DecidedAt:      b.clock.Now().UTC(),
		ResolutionPath: resolutionPathHuman,
		PrecedentID:    res.PrecedentID,
		Generalizable:  res.Generalizable,
		GrantExpiresAt: res.ExpiresAt,
		RedirectTable:  res.RedirectTable,
		ResolutionKind: res.Kind.String(),
		ScopedColumns:  append([]string(nil), res.ScopedColumns...),
		MonitorTag:     res.MonitorTag,
	}); err != nil {
		return err
	}
	if err := b.svc.DecideResolved(ctx, id, operator, res.Clone()); err != nil {
		return fmt.Errorf("policy: console decide resolved: %w", err)
	}
	b.removePending(id)
	return nil
}

func (b *ApprovalBridgeImpl) authorize(ctx context.Context, operator string) error {
	if operator == "" {
		return ErrUnauthorizedOperator
	}
	if b.operatorReg == nil {
		return nil
	}
	ok, err := b.operatorReg.IsAuthorized(ctx, operator)
	if err != nil {
		return fmt.Errorf("policy: operator registry: %w", err)
	}
	if !ok {
		return ErrUnauthorizedOperator
	}
	return nil
}

// requestOf: this replica's pending entry, else the shared store. Unknown or
// already decided refuses before any record is written.
func (b *ApprovalBridgeImpl) requestOf(ctx context.Context, id string) (Caller, Operation, error) {
	b.mu.Lock()
	i := slices.IndexFunc(b.pending, func(p pendingApproval) bool { return p.id == id })
	var local pendingApproval
	if i >= 0 {
		local = b.pending[i]
	}
	b.mu.Unlock()
	if i >= 0 {
		return local.caller, cloneOperation(local.op), nil
	}
	reader, ok := b.svc.(SubmissionReader)
	if !ok {
		return Caller{}, Operation{}, nil
	}
	caller, op, ok, err := reader.Submission(ctx, id)
	if err != nil {
		return Caller{}, Operation{}, fmt.Errorf("policy: read approval %s: %w", id, err)
	}
	if !ok {
		return Caller{}, Operation{}, fmt.Errorf("%w: %s", ErrApprovalNotPending, id)
	}
	return caller, op, nil
}

// Written before the console commits: a console refusal leaves a record of an
// attempted decision, which beats a gap.
func (b *ApprovalBridgeImpl) recordDecision(ctx context.Context, ev PolicyDecisionEvent) error {
	if b.auditSink == nil {
		return nil
	}
	if err := b.auditSink.OnDecision(ctx, ev); err != nil {
		return fmt.Errorf("policy: decision audit: %w", err)
	}
	return nil
}

// ResolutionReason maps a resolution to a DenyReason; only a deny carries one.
func ResolutionReason(res Resolution) DenyReason {
	if res.Kind == ResolutionDeny {
		return ReasonRoleDeny
	}
	return ""
}

// SweepExpired asks ResolvedChecker about every expired id exactly once, even
// with no audit sink. Sink errors never change the return.
func (b *ApprovalBridgeImpl) SweepExpired(ctx context.Context) (int, error) {
	if b.svc == nil {
		return 0, fmt.Errorf("policy: ApprovalBridge requires a console service")
	}
	rejected, err := b.svc.SweepExpired(ctx)
	if err != nil {
		return rejected, fmt.Errorf("policy: console sweep: %w", err)
	}
	now := b.clock.Now()
	expired := b.takeExpiredIDs(now)
	resolved, _ := b.svc.(ResolvedChecker)
	for _, id := range expired {
		if resolved != nil && resolved.TakeResolved(id) {
			continue
		}
		if b.auditSink == nil {
			continue
		}
		ev := PolicyDecisionEvent{
			Caller:     Caller{AgentID: sweepOperatorID},
			ApprovalID: id,
			Outcome:    OutcomeDeny,
			Reason:     ReasonApprovalTimeout,
			DecidedAt:  now.UTC(),
		}
		if err := b.auditSink.OnDecision(ctx, ev); err != nil && b.onSinkError != nil {
			b.onSinkError(fmt.Errorf("policy: decision sink: %w", err))
		}
	}
	return rejected, nil
}

// removePending runs after the console acknowledges, so a decided approval
// never also times out.
func (b *ApprovalBridgeImpl) removePending(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pending = slices.DeleteFunc(b.pending, func(p pendingApproval) bool { return p.id == id })
}

func cloneOperation(op Operation) Operation {
	out := op
	out.Columns = append([]string(nil), op.Columns...)
	out.Filters = cloneStringMap(op.Filters)
	out.Row = cloneStringMap(op.Row)
	if op.Aggregate != nil {
		agg := *op.Aggregate
		agg.GroupBy = append([]string(nil), op.Aggregate.GroupBy...)
		agg.Funcs = append([]string(nil), op.Aggregate.Funcs...)
		out.Aggregate = &agg
	}
	return out
}

func cloneStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func (b *ApprovalBridgeImpl) takeExpiredIDs(now time.Time) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var expired []string
	stillPending := b.pending[:0]
	for _, p := range b.pending {
		if now.After(p.expiresAt) {
			expired = append(expired, p.id)
			continue
		}
		stillPending = append(stillPending, p)
	}
	clear(b.pending[len(stillPending):])
	b.pending = stillPending
	return expired
}

// Unknown values map to OutcomeApprovalRequired.
func decisionOutcome(decision string) Outcome {
	switch decision {
	case consoleDecisionApproved:
		return OutcomeAllow
	case consoleDecisionRejected:
		return OutcomeDeny
	default:
		return OutcomeApprovalRequired
	}
}

func decisionReason(decision string) DenyReason {
	if decision == consoleDecisionRejected {
		return ReasonRoleDeny
	}
	return ""
}

func webhookPayload(id string, caller Caller, op Operation) []byte {
	h := sha256.New()
	h.Write([]byte(id))
	h.Write([]byte("|"))
	h.Write([]byte(caller.TenantID))
	h.Write([]byte("|"))
	h.Write([]byte(caller.Role))
	h.Write([]byte("|"))
	h.Write([]byte(op.ShapeHash()))
	sum := h.Sum(nil)
	return []byte(hex.EncodeToString(sum))
}
