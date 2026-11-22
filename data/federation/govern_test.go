package federation

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/lineage"
)

type fakeLineage struct {
	count int
	last  lineage.LinkRecord
	err   error
}

func (f *fakeLineage) Emit(_ context.Context, rec lineage.LinkRecord) error {
	if f.err != nil {
		return f.err
	}
	f.count++
	f.last = rec
	return nil
}

type fakeAudit struct {
	count int
	last  audit.Envelope
	err   error
}

func (f *fakeAudit) Append(_ context.Context, env audit.Envelope) error {
	if f.err != nil {
		return f.err
	}
	f.count++
	f.last = env
	return nil
}

type memLineageSinkT struct{}

func (memLineageSinkT) Append(context.Context, lineage.Envelope) error { return nil }

func TestEmitFederatedProvenance_OneGraphOneAudit(t *testing.T) {
	le := &fakeLineage{}
	as := &fakeAudit{}
	id, err := emitFederatedProvenance(context.Background(), Provenance{Lineage: le, Audit: as}, agent.Principal{Tenant: "acme"}, []string{"zendesk", "gcalendar"}, "sha-merged", "")
	if err != nil {
		t.Fatal(err)
	}
	if le.count != 1 {
		t.Fatalf("want exactly ONE lineage graph, got %d", le.count)
	}
	if len(le.last.DerivedFrom) != 2 {
		t.Fatalf("graph must link both legs, got %d", len(le.last.DerivedFrom))
	}
	if as.count != 1 || !strings.HasPrefix(string(as.last.Payload), "sha-merged ") {
		t.Fatalf("want ONE audit headed by the merged sha, got count=%d payload=%q", as.count, as.last.Payload)
	}
	if !strings.Contains(string(as.last.Payload), "source=zendesk,gcalendar") {
		t.Fatalf("one record spans every leg, so it must name them all: %q", as.last.Payload)
	}
	if as.last.Topic != audit.TopicDataResult || as.last.Tenant != "acme" {
		t.Fatalf("audit envelope mis-addressed: %+v", as.last)
	}
	if id == "" {
		t.Fatal("lineage id required")
	}
}

func TestEmitFederatedProvenance_LineageErrorAbortsBeforeAudit(t *testing.T) {
	le := &fakeLineage{err: core.New(core.INTERNAL_ERROR, "boom")}
	as := &fakeAudit{}
	_, err := emitFederatedProvenance(context.Background(), Provenance{Lineage: le, Audit: as}, agent.Principal{Tenant: "acme"}, []string{"zendesk"}, "sha", "")
	if err == nil {
		t.Fatal("lineage failure MUST fail the emit")
	}
	if as.count != 0 {
		t.Fatal("audit must NOT be appended after a lineage failure")
	}
}

func TestEmitFederatedProvenance_AuditErrorPropagates(t *testing.T) {
	le := &fakeLineage{}
	as := &fakeAudit{err: core.New(core.INTERNAL_ERROR, "boom")}
	_, err := emitFederatedProvenance(context.Background(), Provenance{Lineage: le, Audit: as}, agent.Principal{Tenant: "acme"}, []string{"zendesk"}, "sha", "")
	if err == nil {
		t.Fatal("audit failure MUST fail the emit")
	}
}

func TestEmitFederatedProvenance_GuardsFailClosed(t *testing.T) {
	_, err := emitFederatedProvenance(context.Background(), Provenance{Lineage: &fakeLineage{}, Audit: &fakeAudit{}}, agent.Principal{Tenant: "acme"}, nil, "sha", "")
	wantCode(t, err, core.INTERNAL_ERROR)
	le := &fakeLineage{}
	_, err = emitFederatedProvenance(context.Background(), Provenance{Lineage: le, Audit: &fakeAudit{}}, agent.Principal{}, []string{"zendesk"}, "sha", "")
	if err == nil || le.count != 0 {
		t.Fatalf("invalid tenant must refuse before emitting, err=%v count=%d", err, le.count)
	}
}

func TestEmitFederatedProvenance_NilSeamsFailClosed(t *testing.T) {
	for _, tc := range []struct {
		name string
		pv   Provenance
	}{
		{"nil lineage", Provenance{Audit: &fakeAudit{}}},
		{"nil audit", Provenance{Lineage: &fakeLineage{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := emitFederatedProvenance(context.Background(), tc.pv, agent.Principal{Tenant: "acme"}, []string{"zendesk"}, "sha", "")
			wantCode(t, err, core.INTERNAL_ERROR)
		})
	}
}

func TestFederatedProvenance_AttributesPrincipal(t *testing.T) {
	sink := audit.NewInMemSink()
	pv := Provenance{Lineage: lineage.NewEmitter(&memLineageSinkT{}), Audit: sink}
	p := agent.Principal{Tenant: "acme", AgentID: "agent-7", ParentWorkflow: "swarm-1",
		Scope: agent.Scope{Sources: []string{"s"}}}
	if _, err := emitFederatedProvenance(context.Background(), pv, p, []string{"s"}, "sha", ""); err != nil {
		t.Fatal(err)
	}
	envs := sink.All()
	if len(envs) != 1 {
		t.Fatalf("want 1 envelope, got %d", len(envs))
	}
	e := envs[0]
	if e.AgentID != "agent-7" || e.ParentWorkflow != "swarm-1" {
		t.Fatalf("attribution missing: %+v", e)
	}
	if !strings.HasPrefix(string(e.Payload), "sha source=s lineage=") {
		t.Fatalf("payload must be the sha followed by join keys, got %q", e.Payload)
	}
}

func TestAdmissionDenial_AttributesPrincipal(t *testing.T) {
	sink := audit.NewInMemSink()
	p := agent.Principal{Tenant: "acme", AgentID: "agent-7", ParentWorkflow: "swarm-1",
		Scope: agent.Scope{Sources: []string{"s"}}}
	emitAdmissionDenial(context.Background(), Provenance{Audit: sink}, p,
		core.New(core.RATE_LIMITED, "agent_rate_exceeded"))
	envs := sink.All()
	if len(envs) != 1 || envs[0].AgentID != "agent-7" || envs[0].ParentWorkflow != "swarm-1" {
		t.Fatalf("denial not attributed: %+v", envs)
	}
}

func TestEmitParcelMovement_Success(t *testing.T) {
	as := &fakeAudit{}
	p := agent.Principal{Tenant: "acme", AgentID: "agent-1", ParentWorkflow: "swarm-1"}
	if err := emitParcelMovement(context.Background(), Provenance{Audit: as}, p, "parcel_issue accesses=crm.contacts digest=abc"); err != nil {
		t.Fatalf("emitParcelMovement: %v", err)
	}
	if as.count != 1 {
		t.Fatalf("want exactly ONE envelope, got %d", as.count)
	}
	if as.last.Topic != audit.TopicDataMovement || as.last.Tenant != "acme" {
		t.Fatalf("envelope mis-addressed: %+v", as.last)
	}
	if as.last.AgentID != "agent-1" || as.last.ParentWorkflow != "swarm-1" {
		t.Fatalf("attribution missing: %+v", as.last)
	}
	if string(as.last.Payload) != "parcel_issue accesses=crm.contacts digest=abc" {
		t.Fatalf("payload not carried through verbatim: %q", as.last.Payload)
	}
}

func TestEmitParcelMovement_NilAuditFailsClosed(t *testing.T) {
	err := emitParcelMovement(context.Background(), Provenance{}, agent.Principal{Tenant: "acme"}, "payload")
	wantCode(t, err, core.INTERNAL_ERROR)
}

func TestEmitParcelMovement_SinkErrorPropagates(t *testing.T) {
	as := &fakeAudit{err: core.New(core.INTERNAL_ERROR, "boom")}
	err := emitParcelMovement(context.Background(), Provenance{Audit: as}, agent.Principal{Tenant: "acme"}, "payload")
	if err == nil {
		t.Fatal("a sink error MUST fail the emit (allow fails closed)")
	}
}

func TestEmitParcelDenial_AttributesPrincipal(t *testing.T) {
	sink := audit.NewInMemSink()
	p := agent.Principal{Tenant: "acme", AgentID: "agent-7", ParentWorkflow: "swarm-1"}
	emitParcelDenial(context.Background(), Provenance{Audit: sink}, p, "handoff", "", "", "parcel: hop cap exceeded", "")
	envs := sink.All()
	if len(envs) != 1 {
		t.Fatalf("want exactly 1 envelope, got %d", len(envs))
	}
	e := envs[0]
	if e.Topic != audit.TopicDataMovement || e.Tenant != "acme" {
		t.Fatalf("envelope mis-addressed: %+v", e)
	}
	if e.AgentID != "agent-7" || e.ParentWorkflow != "swarm-1" {
		t.Fatalf("attribution missing: %+v", e)
	}
	if !strings.HasPrefix(string(e.Payload), "parcel_handoff_deny reason=parcel: hop cap exceeded") {
		t.Fatalf("op label / reason not recorded: %q", e.Payload)
	}
}

func TestEmitParcelDenial_DigestAndRecipientAppended(t *testing.T) {
	sink := audit.NewInMemSink()
	p := agent.Principal{Tenant: "acme", AgentID: "agent-2"}
	emitParcelDenial(context.Background(), Provenance{Audit: sink}, p, "open", "abc123", "", "parcel: bearer not authorized for every access", "")
	emitParcelDenial(context.Background(), Provenance{Audit: sink}, p, "handoff", "", "agent-9", "parcel: hop cap exceeded", "")

	envs := sink.All()
	if len(envs) != 2 {
		t.Fatalf("want 2 envelopes, got %d", len(envs))
	}
	if !strings.Contains(string(envs[0].Payload), "digest=abc123") {
		t.Fatalf("digest not recorded: %q", envs[0].Payload)
	}
	if !strings.Contains(string(envs[1].Payload), "recipient=agent-9") {
		t.Fatalf("recipient not recorded: %q", envs[1].Payload)
	}
}

func TestEmitParcelDenial_OpLabelDistinguishesOtherwiseIdenticalReason(t *testing.T) {
	sink := audit.NewInMemSink()
	p := agent.Principal{Tenant: "acme", AgentID: "agent-1"}
	const reason = "parcel: operator principal cannot hold a parcel"
	emitParcelDenial(context.Background(), Provenance{Audit: sink}, p, "issue", "", "", reason, "")
	emitParcelDenial(context.Background(), Provenance{Audit: sink}, p, "handoff", "", "", reason, "")
	emitParcelDenial(context.Background(), Provenance{Audit: sink}, p, "open", "", "", reason, "")

	envs := sink.All()
	if len(envs) != 3 {
		t.Fatalf("want 3 envelopes, got %d", len(envs))
	}
	seen := map[string]bool{}
	for _, e := range envs {
		seen[string(e.Payload)] = true
	}
	if len(seen) != 3 {
		t.Fatalf("want 3 DISTINCT payloads for the same reason across the 3 ops, got %d distinct: %v", len(seen), seen)
	}
}

func TestEmitParcelDenial_NilSinkNoOp(t *testing.T) {
	emitParcelDenial(context.Background(), Provenance{}, agent.Principal{Tenant: "acme"}, "issue", "", "", "any reason", "")
}

func TestEmitParcelDenial_LogsTheCause_WithNoAuditSink(t *testing.T) {
	buf := captureLogs(t)

	emitParcelDenial(context.Background(), Provenance{},
		agent.Principal{Tenant: "acme", AgentID: "a1"}, "spend", "d1", "", parcelFloorMessage, "redeemer_mismatch")

	logged := buf.String()
	if !strings.Contains(logged, "cause=redeemer_mismatch") {
		t.Fatalf("a denial with no audit sink must still reach the operator log with its cause; log=%q", logged)
	}
	if !strings.Contains(logged, "op=spend") {
		t.Fatalf("the denial log must name the operation; log=%q", logged)
	}
	if strings.Contains(logged, "audit append failed") {
		t.Fatalf("a missing sink is not an append failure; log=%q", logged)
	}
}

func TestEmitParcelDenial_SinkError_IsLoggedNotSwallowed(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	defer slog.SetDefault(prev)

	pv := Provenance{Audit: errSink{}}
	emitParcelDenial(context.Background(), pv, agent.Principal{Tenant: "acme", AgentID: "a1"}, "handoff", "", "", "parcel: hop cap exceeded", "")

	if !strings.Contains(buf.String(), "parcel-movement denial audit append failed") {
		t.Fatalf("sink error was not logged; log=%q", buf.String())
	}
}

type errSink struct{}

func (errSink) Append(context.Context, audit.Envelope) error { return errors.New("sink down") }

func TestEmitAdmissionDenial_SinkError_IsLoggedNotSwallowed(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	defer slog.SetDefault(prev)

	pv := Provenance{Audit: errSink{}}
	emitAdmissionDenial(context.Background(), pv, agent.Principal{Tenant: "acme", AgentID: "a1"}, errors.New("RATE_LIMITED"))

	if !strings.Contains(buf.String(), "admission-denial audit append failed") {
		t.Fatalf("sink error was not logged; log=%q", buf.String())
	}
}

func TestEmitFederatedProvenance_NodeIDsAreRecomputable(t *testing.T) {
	le, as := &fakeLineage{}, &fakeAudit{}
	sources := []string{"zendesk", "gcalendar"}
	const tenant, mergedSHA = "acme", "sha-merged"

	if _, err := emitFederatedProvenance(context.Background(),
		Provenance{Lineage: le, Audit: as},
		agent.Principal{Tenant: tenant}, sources, mergedSHA, ""); err != nil {
		t.Fatal(err)
	}

	wantMerged, err := lineage.FederatedResultID(tenant, mergedSHA)
	if err != nil {
		t.Fatalf("FederatedResultID: %v", err)
	}
	if le.last.MutationResultID != wantMerged {
		t.Errorf("merged node = %q, but a downstream consumer would look for %q",
			le.last.MutationResultID, wantMerged)
	}
	if len(le.last.DerivedFrom) != len(sources) {
		t.Fatalf("DerivedFrom has %d entries, want one per source (%d)",
			len(le.last.DerivedFrom), len(sources))
	}
	for i, src := range sources {
		want, err := lineage.FederatedLegResultID(tenant, src, mergedSHA)
		if err != nil {
			t.Fatalf("FederatedLegResultID(%s): %v", src, err)
		}
		if le.last.DerivedFrom[i] != want {
			t.Errorf("leg for %s = %q, want %q", src, le.last.DerivedFrom[i], want)
		}
	}
}

func TestEmitFederatedProvenance_RepeatedEmitsAgreeOnNodes(t *testing.T) {
	emit := func() lineage.LinkRecord {
		le, as := &fakeLineage{}, &fakeAudit{}
		if _, err := emitFederatedProvenance(context.Background(),
			Provenance{Lineage: le, Audit: as},
			agent.Principal{Tenant: "acme"}, []string{"zendesk"}, "sha-merged", ""); err != nil {
			t.Fatal(err)
		}
		return le.last
	}
	a, b := emit(), emit()
	if a.MutationResultID != b.MutationResultID {
		t.Errorf("two emits of one read produced different merged nodes: %q vs %q",
			a.MutationResultID, b.MutationResultID)
	}
	if a.DerivedFrom[0] != b.DerivedFrom[0] {
		t.Errorf("two emits of one read produced different legs: %q vs %q",
			a.DerivedFrom[0], b.DerivedFrom[0])
	}
	if a.LinkID == b.LinkID {
		t.Error("two separate emits reused one link id")
	}
}

func TestEmitFederatedProvenance_DifferentReadsAreDifferentNodes(t *testing.T) {
	emit := func(tenant, sha string) lineage.LinkRecord {
		le, as := &fakeLineage{}, &fakeAudit{}
		if _, err := emitFederatedProvenance(context.Background(),
			Provenance{Lineage: le, Audit: as},
			agent.Principal{Tenant: tenant}, []string{"zendesk"}, sha, ""); err != nil {
			t.Fatal(err)
		}
		return le.last
	}
	base := emit("acme", "sha-a")
	if got := emit("acme", "sha-b"); got.MutationResultID == base.MutationResultID {
		t.Error("two different merged hashes produced one node")
	}
	if got := emit("globex", "sha-a"); got.MutationResultID == base.MutationResultID {
		t.Error("two tenants produced one node")
	}
}
