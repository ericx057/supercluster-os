package federation

import (
	"context"
	"log/slog"
	"strings"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/lineage"
)

type LineageEmitter interface {
	Emit(ctx context.Context, rec lineage.LinkRecord) error
}

type AuditSink interface {
	Append(ctx context.Context, env audit.Envelope) error
}

type Provenance struct {
	Lineage LineageEmitter
	Audit   AuditSink
}

// emitFederatedProvenance emits one lineage graph and one sealed audit over the
// merged sha, fail-closed, detached from caller cancellation.
func emitFederatedProvenance(ctx context.Context, pv Provenance, p agent.Principal, sources []string, mergedSHA, extra string) (string, error) {
	if pv.Lineage == nil || pv.Audit == nil {
		return "", core.New(core.INTERNAL_ERROR, "federated_provenance_unwired")
	}
	if len(sources) == 0 {
		return "", core.New(core.INTERNAL_ERROR, "federated_provenance_no_sources")
	}
	ctx, cancel := detachedAuditCtx(ctx)
	defer cancel()

	// LinkID is random; the other ids are graph nodes and must be recomputable.
	linkID, err := lineage.NewResultID()
	if err != nil {
		return "", err
	}
	mergedResultID, err := lineage.FederatedResultID(p.Tenant, mergedSHA)
	if err != nil {
		return "", err
	}
	from := make([]lineage.ResultID, len(sources))
	for i, src := range sources {
		// Keyed on mergedSHA too, or every read of a source would share one parent.
		if from[i], err = lineage.FederatedLegResultID(p.Tenant, src, mergedSHA); err != nil {
			return "", err
		}
	}
	now := time.Now().UTC()
	rec, err := lineage.BuildLinkRecord(lineage.LinkInput{
		LinkID:           string(linkID),
		Tenant:           p.Tenant,
		MutationResultID: mergedResultID,
		DerivedFrom:      from,
		Source:           "federated",
		Operation:        "SELECT",
		Target:           "federated",
		Timestamp:        now,
	})
	if err != nil {
		return "", err
	}
	if err := pv.Lineage.Emit(ctx, rec); err != nil {
		return "", err
	}
	// source= and lineage= are the join keys audit consumers read back.
	payload := mergedSHA +
		" source=" + strings.Join(sources, ",") +
		" lineage=" + string(linkID) +
		" channel=" + agent.ChannelLabel(p.Channel) + extra
	if err := pv.Audit.Append(ctx, audit.Envelope{
		Topic:          audit.TopicDataResult,
		Tenant:         p.Tenant,
		Payload:        []byte(payload),
		Timestamp:      now,
		AgentID:        p.AgentID,
		ParentWorkflow: p.ParentWorkflow,
		ParentAgentID:  p.ParentAgentID,
		RootAgentID:    p.RootAgentID,
		OwnerUserID:    p.Owner,
	}); err != nil {
		return "", err
	}
	return string(linkID), nil
}

// detachedAuditTimeout bounds a detached provenance write. It binds only sinks
// that honour ctx.
const detachedAuditTimeout = 5 * time.Second

// detachedAuditCtx keeps completed, charged work auditable after the client
// disconnects.
func detachedAuditCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), detachedAuditTimeout)
}

// emitParcelMovement is fail-closed: an unauditable parcel move fails the
// operation.
func emitParcelMovement(ctx context.Context, pv Provenance, p agent.Principal, payload string) error {
	if pv.Audit == nil {
		return core.New(core.INTERNAL_ERROR, "parcel_movement_audit_unwired")
	}
	ctx, cancel := detachedAuditCtx(ctx)
	defer cancel()
	return pv.Audit.Append(ctx, audit.Envelope{
		Topic:          audit.TopicDataMovement,
		Tenant:         p.Tenant,
		Payload:        []byte(payload),
		Timestamp:      time.Now().UTC(),
		AgentID:        p.AgentID,
		ParentWorkflow: p.ParentWorkflow,
		ParentAgentID:  p.ParentAgentID,
		RootAgentID:    p.RootAgentID,
		OwnerUserID:    p.Owner,
	})
}

// emitParcelDenial is best-effort. cause is the server-side reason the client
// never sees; client refusals are byte-identical so they cannot be used as a probe.
func emitParcelDenial(ctx context.Context, pv Provenance, p agent.Principal, op, digest, recipient, reason, cause string) {
	// Logged before the sink guard, so a deployment without a sink still explains
	// its refusals.
	slog.WarnContext(ctx, "federation: parcel operation denied",
		"op", op, "cause", cause, "reason", reason, "tenant", p.Tenant,
		"agent", p.AgentID, "digest", digest, "recipient", recipient)
	if pv.Audit == nil {
		return
	}
	ctx, cancel := detachedAuditCtx(ctx)
	defer cancel()
	payload := "parcel_" + op + "_deny reason=" + reason
	if cause != "" {
		payload += " cause=" + cause
	}
	if digest != "" {
		payload += " digest=" + digest
	}
	if recipient != "" {
		payload += " recipient=" + recipient
	}
	if err := pv.Audit.Append(ctx, audit.Envelope{
		Topic:          audit.TopicDataMovement,
		Tenant:         p.Tenant,
		Payload:        []byte(payload),
		Timestamp:      time.Now().UTC(),
		AgentID:        p.AgentID,
		ParentWorkflow: p.ParentWorkflow,
		ParentAgentID:  p.ParentAgentID,
		RootAgentID:    p.RootAgentID,
		OwnerUserID:    p.Owner,
	}); err != nil {
		slog.WarnContext(ctx, "federation: parcel-movement denial audit append failed",
			"op", op, "reason", reason, "tenant", p.Tenant, "agent", p.AgentID, "err", err)
	}
}

// emitAdmissionDenial is best-effort: an audit error must not replace RATE_LIMITED.
func emitAdmissionDenial(ctx context.Context, pv Provenance, p agent.Principal, denyErr error) {
	if pv.Audit == nil {
		return
	}
	if err := pv.Audit.Append(ctx, audit.Envelope{
		Topic:          audit.TopicDataIntent,
		Tenant:         p.Tenant,
		Payload:        []byte("admission_deny reason=" + denyErr.Error() + " channel=" + agent.ChannelLabel(p.Channel)),
		Timestamp:      time.Now().UTC(),
		AgentID:        p.AgentID,
		ParentWorkflow: p.ParentWorkflow,
		ParentAgentID:  p.ParentAgentID,
		RootAgentID:    p.RootAgentID,
		OwnerUserID:    p.Owner,
	}); err != nil {
		slog.WarnContext(ctx, "federation: admission-denial audit append failed",
			"deny_reason", denyErr.Error(), "tenant", p.Tenant, "agent", p.AgentID, "err", err)
	}
}

// emitParcelChain records one edge, best-effort. Node ids derive from the keyed
// digest so both ends match; only digests are written, never operands.
func emitParcelChain(ctx context.Context, pv Provenance, p agent.Principal, op, childDigest string, parentDigests []string) {
	if pv.Lineage == nil || childDigest == "" || len(parentDigests) == 0 {
		return
	}
	child, err := lineage.ResultIDFromDigest(childDigest)
	if err != nil {
		return
	}
	from := make([]lineage.ResultID, 0, len(parentDigests))
	for _, d := range parentDigests {
		id, derr := lineage.ResultIDFromDigest(d)
		if derr != nil {
			// A parent we cannot name would make this edge claim a narrower
			// provenance than the truth. Drop the whole record instead.
			return
		}
		from = append(from, id)
	}
	linkID, err := lineage.NewResultID()
	if err != nil {
		return
	}
	rec, err := lineage.BuildLinkRecord(lineage.LinkInput{
		LinkID:           string(linkID),
		Tenant:           p.Tenant,
		MutationResultID: child,
		DerivedFrom:      from,
		Source:           "parcel",
		// The lineage verb set is closed; the parcel operation rides in Target.
		Operation: "SELECT",
		Target:    op,
		Timestamp: time.Now().UTC(),
	})
	if err != nil {
		return
	}
	ctx, cancel := detachedAuditCtx(ctx)
	defer cancel()
	_ = pv.Lineage.Emit(ctx, rec)
}

// spendEffectDigest names the node a spend produced, distinct from the parcel it
// consumed, as a pure function of the same keyed digest.
func spendEffectDigest(parcelDigest string) string {
	if parcelDigest == "" {
		return ""
	}
	return "spend-effect\x00" + parcelDigest
}
