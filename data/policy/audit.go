package policy

import (
	"context"
	"fmt"
)

// Auditor accepts nil sinks; a nil sink is a no-op.
type Auditor struct {
	sink          AuditSink
	appliedSink   AppliedSink
	publishedSink OutboxSink
	counter       Counter
	clock         Clock
}

func NewAuditor(sink AuditSink, applied AppliedSink, published OutboxSink, counter Counter, clock Clock) *Auditor {
	if clock == nil {
		clock = wallClock{}
	}
	return &Auditor{
		sink:          sink,
		appliedSink:   applied,
		publishedSink: published,
		counter:       counter,
		clock:         clock,
	}
}

// OnDecision copies RuleIDs so later mutation of d cannot alter the record.
func (a *Auditor) OnDecision(ctx context.Context, d Decision, op Operation, caller Caller) error {
	if a.sink == nil {
		return nil
	}
	ruleIDs := append([]RuleID(nil), d.RuleIDs...)
	ev := PolicyDecisionEvent{
		PolicySHA:     d.PolicySHA,
		PolicyVersion: d.PolicyVersion,
		Caller:        caller,
		Op:            op,
		Outcome:       d.Outcome,
		Reason:        d.Reason,
		RuleIDs:       ruleIDs,
		RetryAfter:    d.RetryAfter,
		ApprovalID:    d.ApprovalID,
		DecidedAt:     d.DecidedAt,
		EvalLatency:   d.EvalLatency,

		BreakGlassGrantID: d.GrantID,
	}
	if err := a.sink.OnDecision(ctx, ev); err != nil {
		if a.counter != nil {
			a.counter.Inc(map[string]string{"sink": "decision", "result": "failure"})
		}
		return fmt.Errorf("policy: decision sink: %w", err)
	}
	return nil
}

func (a *Auditor) OnBundleSwap(ctx context.Context, b *Bundle) error {
	if a.appliedSink == nil {
		return nil
	}
	if b == nil {
		return fmt.Errorf("policy: OnBundleSwap requires a non-nil bundle")
	}
	ev := PolicyAppliedEvent{
		Tenant:    b.Tenant,
		Role:      b.Role,
		SHA:       hexSHA(b.SHA),
		Version:   b.Version,
		AppliedAt: a.clock.Now().UTC(),
	}
	if err := a.appliedSink.Emit(ctx, ev); err != nil {
		if a.counter != nil {
			a.counter.Inc(map[string]string{"sink": "applied", "result": "failure"})
		}
		return fmt.Errorf("policy: applied sink: %w", err)
	}
	return nil
}

func (a *Auditor) OnPublish(ctx context.Context, b *Bundle, operator string) error {
	if a.publishedSink == nil {
		return nil
	}
	if b == nil {
		return fmt.Errorf("policy: OnPublish requires a non-nil bundle")
	}
	publishedAt := b.PublishedAt
	if publishedAt.IsZero() {
		publishedAt = a.clock.Now().UTC()
	}
	ev := PolicyPublishedEvent{
		Tenant:      b.Tenant,
		Role:        b.Role,
		SHA:         hexSHA(b.SHA),
		Version:     b.Version,
		Operator:    operator,
		PublishedAt: publishedAt,
	}
	if err := a.publishedSink.Emit(ctx, ev); err != nil {
		if a.counter != nil {
			a.counter.Inc(map[string]string{"sink": "published", "result": "failure"})
		}
		return fmt.Errorf("policy: published sink: %w", err)
	}
	return nil
}
