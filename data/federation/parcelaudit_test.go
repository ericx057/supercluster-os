package federation

import (
	"context"
	"strings"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/lineage"
	"github.com/ericx057/supercluster-dataplane/data/parcel"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func newParcelFixtureWithProvenance(t *testing.T, yaml string, pv Provenance) parcelFixture {
	t.Helper()
	svc, priv := buildParcelGate(t, yaml)
	cat := newParcelCatalog(t)
	deps := mapDeps{
		"crm": parcelDeps("crm", [][]any{{"1", "alice"}, {"2", "bob"}}),
		"hr":  parcelDeps("hr", [][]any{{"1", "alice-hr"}, {"2", "bob-hr"}}),
	}
	sealer := testSealer(t)
	f := NewFederator(
		NewPlanner(cat, DefaultBounds()),
		Governors{Gate: policy.NewGate(svc), Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)},
		pv,
		deps,
		cat,
		DefaultBounds(),
		WithParcelSealer(sealer),
	)
	return parcelFixture{f: f, svc: svc, priv: priv, sealer: sealer}
}

type topicFailingSink struct {
	inner    audit.ChainSink
	failOn   string
	failWith error
}

func (s *topicFailingSink) Append(ctx context.Context, env audit.Envelope) error {
	if env.Topic == s.failOn {
		return s.failWith
	}
	return s.inner.Append(ctx, env)
}

func movementEnvelopes(envs []audit.Envelope) []audit.Envelope {
	var out []audit.Envelope
	for _, e := range envs {
		if e.Topic == audit.TopicDataMovement {
			out = append(out, e)
		}
	}
	return out
}

func TestIssue_MovementAudit_OneEnvelopeOnAllow(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	sink := pf.f.prov.Audit.(*audit.InMemSink)
	caller := agentPrincipal("agent-1", "crm")

	wire, err := pf.f.Issue(context.Background(), caller, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	envs := movementEnvelopes(sink.All())
	if len(envs) != 1 {
		t.Fatalf("want exactly 1 movement envelope, got %d", len(envs))
	}
	e := envs[0]
	if e.Topic != audit.TopicDataMovement || e.Tenant != "acme" {
		t.Fatalf("envelope mis-addressed: %+v", e)
	}
	if e.AgentID != "agent-1" {
		t.Fatalf("attribution missing: %+v", e)
	}
	if strings.Contains(string(e.Payload), wire) {
		t.Fatal("payload must never contain the bearer wire (a capability)")
	}
}

func TestIssue_MovementAudit_OneEnvelopeOnDeny(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	sink := pf.f.prov.Audit.(*audit.InMemSink)
	op := operatorPrincipal("acme")

	_, err := pf.f.Issue(context.Background(), op, crmQuery())
	wantCode(t, err, core.PERMISSION_DENIED)

	envs := movementEnvelopes(sink.All())
	if len(envs) != 1 {
		t.Fatalf("want exactly 1 movement envelope, got %d", len(envs))
	}
	if !strings.Contains(string(envs[0].Payload), "reason=") {
		t.Fatalf("deny envelope must record the reason: %q", envs[0].Payload)
	}
}

func TestIssue_TopicFailingAuditSink_AllowFailsClosed(t *testing.T) {
	pv := Provenance{
		Lineage: lineage.NewEmitter(&memLineageSinkT{}),
		Audit: &topicFailingSink{
			inner:    audit.NewInMemSink(),
			failOn:   audit.TopicDataMovement,
			failWith: core.New(core.INTERNAL_ERROR, "movement sink down"),
		},
	}
	pf := newParcelFixtureWithProvenance(t, parcelTwoSourceYAML, pv)
	caller := agentPrincipal("agent-1", "crm")

	wire, err := pf.f.Issue(context.Background(), caller, crmQuery())
	wantCode(t, err, core.INTERNAL_ERROR)
	if wire != "" {
		t.Fatalf("a movement-audit failure must fail closed, got wire=%q", wire)
	}
}

func TestIssue_ErroringAuditSink_DenyReturnsOriginalErrorUnchanged(t *testing.T) {
	pf := newParcelFixtureWithProvenance(t, parcelTwoSourceYAML, Provenance{Audit: errSink{}})
	op := operatorPrincipal("acme")

	_, err := pf.f.Issue(context.Background(), op, crmQuery())
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestHandoff_MovementAudit_OneEnvelopeOnAllow(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	sink := pf.f.prov.Audit.(*audit.InMemSink)
	issuer := agentPrincipal("agent-1", "crm")

	wire, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	before := len(movementEnvelopes(sink.All()))

	childWire, err := pf.f.Handoff(context.Background(), issuer, []string{wire}, "agent-2")
	if err != nil {
		t.Fatalf("Handoff: %v", err)
	}

	envs := movementEnvelopes(sink.All())
	if len(envs)-before != 1 {
		t.Fatalf("want exactly 1 NEW movement envelope from Handoff, got %d", len(envs)-before)
	}
	e := envs[len(envs)-1]
	if e.Topic != audit.TopicDataMovement || e.Tenant != "acme" || e.AgentID != "agent-1" {
		t.Fatalf("envelope mis-addressed/attributed: %+v", e)
	}
	payload := string(e.Payload)
	if !strings.Contains(payload, "sender=agent-1") || !strings.Contains(payload, "recipient=agent-2") {
		t.Fatalf("payload missing sender/recipient: %q", payload)
	}
	if strings.Contains(payload, wire) || strings.Contains(payload, childWire) {
		t.Fatal("payload must never contain a bearer wire (a capability)")
	}
}

func TestHandoff_MovementAudit_OneEnvelopeOnDeny(t *testing.T) {
	pf := newParcelFixtureWithBounds(t, parcelTwoSourceYAML, Bounds{
		MaxSources: 8, MaxRowsPerLeg: 50000, MaxJoinedRows: 100000,
		ParcelMaxHop: 1, ParcelTTL: 15 * time.Minute,
	})
	sink := pf.f.prov.Audit.(*audit.InMemSink)
	issuer := agentPrincipal("agent-1", "crm")

	wire, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	agent2 := agentPrincipal("agent-2", "crm")
	childWire, err := pf.f.Handoff(context.Background(), issuer, []string{wire}, "agent-2")
	if err != nil {
		t.Fatalf("Handoff hop 0->1 (within cap): %v", err)
	}
	before := len(movementEnvelopes(sink.All()))

	_, err = pf.f.Handoff(context.Background(), agent2, []string{childWire}, "agent-3")
	wantCode(t, err, core.PERMISSION_DENIED)

	envs := movementEnvelopes(sink.All())
	if len(envs)-before != 1 {
		t.Fatalf("want exactly 1 NEW movement envelope from the denied Handoff, got %d", len(envs)-before)
	}
	last := envs[len(envs)-1]
	if !strings.Contains(string(last.Payload), "reason=") {
		t.Fatalf("deny envelope must record the reason: %q", last.Payload)
	}
	if last.AgentID != "agent-2" {
		t.Fatalf("attribution missing: %+v", last)
	}
}

func TestHandoff_NilAuditSink_AllowFailsClosed(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	issuer := agentPrincipal("agent-1", "crm")
	wire, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	noAudit := newParcelFixtureWithProvenance(t, parcelTwoSourceYAML, Provenance{})
	childWire, err := noAudit.f.Handoff(context.Background(), issuer, []string{wire}, "agent-2")
	wantCode(t, err, core.FEATURE_DISABLED)
	if childWire != "" {
		t.Fatalf("an unwired audit sink must fail Handoff closed, got wire=%q", childWire)
	}
}

func TestHandoff_ErroringAuditSink_AllowFailsClosed(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	issuer := agentPrincipal("agent-1", "crm")
	wire, err := pf.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	erroring := newParcelFixtureWithProvenance(t, parcelTwoSourceYAML, Provenance{Audit: errSink{}})
	childWire, err := erroring.f.Handoff(context.Background(), issuer, []string{wire}, "agent-2")
	if err == nil {
		t.Fatal("an erroring movement-audit sink must fail Handoff closed")
	}
	if childWire != "" {
		t.Fatalf("an erroring audit sink must fail Handoff closed, got wire=%q", childWire)
	}
}

func TestHandoff_ErroringAuditSink_DenyReturnsOriginalErrorUnchanged(t *testing.T) {
	pf := newParcelFixtureWithProvenance(t, parcelTwoSourceYAML, Provenance{Audit: errSink{}})
	op := operatorPrincipal("acme")

	_, err := pf.f.Handoff(context.Background(), op, []string{"whatever"}, "agent-2")
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestOpen_MovementAudit_OneEnvelopeOnAllow(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	sink := pf.f.prov.Audit.(*audit.InMemSink)
	caller := agentPrincipal("agent-1", "crm")

	wire, err := pf.f.Issue(context.Background(), caller, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	before := len(movementEnvelopes(sink.All()))

	if _, err := pf.f.Open(context.Background(), caller, wire); err != nil {
		t.Fatalf("Open: %v", err)
	}

	envs := movementEnvelopes(sink.All())
	if len(envs)-before != 1 {
		t.Fatalf("want exactly 1 NEW movement envelope from Open, got %d", len(envs)-before)
	}
	e := envs[len(envs)-1]
	if e.Topic != audit.TopicDataMovement || e.Tenant != "acme" || e.AgentID != "agent-1" {
		t.Fatalf("envelope mis-addressed/attributed: %+v", e)
	}
	payload := string(e.Payload)
	if !strings.Contains(payload, "decision=allow") {
		t.Fatalf("allow envelope must record the decision: %q", payload)
	}
	if strings.Contains(payload, wire) {
		t.Fatal("payload must never contain the bearer wire (a capability)")
	}
}

func TestOpen_MovementAudit_OneEnvelopeOnDeny(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	sink := pf.f.prov.Audit.(*audit.InMemSink)
	expired := parcel.Parcel{
		V: parcel.Version, Tenant: "acme", Bearer: "agent-1",
		Accesses: parcel.AccessSet{{Source: "crm", Table: "contacts", Limit: 10}},
		Hop:      0, Exp: time.Now().UTC().Add(-1 * time.Minute),
	}
	wire, err := pf.sealer.Seal(expired)
	if err != nil {
		t.Fatalf("Seal expired parcel: %v", err)
	}
	caller := agentPrincipal("agent-1", "crm")

	_, err = pf.f.Open(context.Background(), caller, wire)
	wantCode(t, err, core.PERMISSION_DENIED)

	envs := movementEnvelopes(sink.All())
	if len(envs) != 1 {
		t.Fatalf("want exactly 1 movement envelope, got %d", len(envs))
	}
	if !strings.Contains(string(envs[0].Payload), "reason=") {
		t.Fatalf("deny envelope must record the reason: %q", envs[0].Payload)
	}
}

func TestOpen_TopicFailingAuditSink_AllowFailsClosed(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	caller := agentPrincipal("agent-1", "crm")
	wire, err := pf.f.Issue(context.Background(), caller, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	pv := Provenance{
		Lineage: lineage.NewEmitter(&memLineageSinkT{}),
		Audit: &topicFailingSink{
			inner:    audit.NewInMemSink(),
			failOn:   audit.TopicDataMovement,
			failWith: core.New(core.INTERNAL_ERROR, "movement sink down"),
		},
	}
	failing := newParcelFixtureWithProvenance(t, parcelTwoSourceYAML, pv)

	res, err := failing.f.Open(context.Background(), caller, wire)
	wantCode(t, err, core.INTERNAL_ERROR)
	if res != nil {
		t.Fatalf("a movement-audit failure must fail Open closed, got a result")
	}
}

func TestOpen_ErroringAuditSink_DenyReturnsOriginalErrorUnchanged(t *testing.T) {
	pf := newParcelFixtureWithProvenance(t, parcelTwoSourceYAML, Provenance{Audit: errSink{}})
	op := operatorPrincipal("acme")

	_, err := pf.f.Open(context.Background(), op, "whatever")
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestParcelDeny_OpLabelDistinguishesAcrossRealOperations(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	sink := pf.f.prov.Audit.(*audit.InMemSink)
	op := operatorPrincipal("acme")

	_, err := pf.f.Issue(context.Background(), op, crmQuery())
	wantCode(t, err, core.PERMISSION_DENIED)
	_, err = pf.f.Handoff(context.Background(), op, []string{"whatever"}, "agent-2")
	wantCode(t, err, core.PERMISSION_DENIED)
	_, err = pf.f.Open(context.Background(), op, "whatever")
	wantCode(t, err, core.PERMISSION_DENIED)

	envs := movementEnvelopes(sink.All())
	if len(envs) != 3 {
		t.Fatalf("want 3 movement envelopes, got %d", len(envs))
	}
	seen := map[string]bool{}
	for _, e := range envs {
		seen[string(e.Payload)] = true
	}
	if len(seen) != 3 {
		t.Fatalf("want 3 DISTINCT deny payloads for the identical underlying reason, got %d distinct: %v", len(seen), seen)
	}
}

func TestIssue_EmptyTenantPrincipal_NoDenyEnvelopeAttempted(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	sink := pf.f.prov.Audit.(*audit.InMemSink)
	zero := agent.Principal{}

	_, err := pf.f.Issue(context.Background(), zero, crmQuery())
	wantCode(t, err, core.PERMISSION_DENIED)

	if envs := movementEnvelopes(sink.All()); len(envs) != 0 {
		t.Fatalf("an empty-Tenant deny must never attempt an envelope, got %d", len(envs))
	}
}

func TestHandoffAndOpen_EmptyTenantPrincipal_NoDenyEnvelopeAttempted(t *testing.T) {
	zero := agent.Principal{}

	handoff := newParcelFixture(t, parcelTwoSourceYAML)
	_, err := handoff.f.Handoff(context.Background(), zero, []string{"whatever"}, "agent-2")
	wantCode(t, err, core.PERMISSION_DENIED)
	if envs := movementEnvelopes(handoff.f.prov.Audit.(*audit.InMemSink).All()); len(envs) != 0 {
		t.Fatalf("handoff: an empty-Tenant deny must never attempt an envelope, got %d", len(envs))
	}

	open := newParcelFixture(t, parcelTwoSourceYAML)
	_, err = open.f.Open(context.Background(), zero, "whatever")
	wantCode(t, err, core.PERMISSION_DENIED)
	if envs := movementEnvelopes(open.f.prov.Audit.(*audit.InMemSink).All()); len(envs) != 0 {
		t.Fatalf("open: an empty-Tenant deny must never attempt an envelope, got %d", len(envs))
	}
}

func TestOpen_DenyEnvelopeCarriesTheParcelDigest(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	sink := pf.f.prov.Audit.(*audit.InMemSink)

	pc := parcel.Parcel{
		V: parcel.Version, Tenant: "acme", Bearer: "agent-2",
		Accesses: parcel.AccessSet{{Source: "crm", Table: "contacts", Columns: []string{"id", "name"}, Limit: 10}},
		Hop:      0, Exp: time.Now().UTC().Add(time.Hour),
	}
	wire, err := pf.sealer.Seal(pc)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	want, err := pf.sealer.Digest(pc)
	if err != nil {
		t.Fatalf("Digest: %v", err)
	}

	_, err = pf.f.Open(context.Background(), agentPrincipal("agent-2", "hr"), wire)
	wantCode(t, err, core.PERMISSION_DENIED)

	envs := movementEnvelopes(sink.All())
	if len(envs) != 1 {
		t.Fatalf("want exactly 1 movement envelope, got %d", len(envs))
	}
	if payload := string(envs[0].Payload); !strings.Contains(payload, "digest="+want) {
		t.Fatalf("open deny must record WHICH parcel was refused (digest=%s): %q", want, payload)
	}
}

func TestHandoff_DenyEnvelopeCarriesTheAttemptedRecipient(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	sink := pf.f.prov.Audit.(*audit.InMemSink)

	_, err := pf.f.Handoff(context.Background(), agentPrincipal("agent-1", "crm"), []string{"not-a-wire"}, "agent-3")
	wantCode(t, err, core.SIGNATURE_REJECTED)

	envs := movementEnvelopes(sink.All())
	if len(envs) != 1 {
		t.Fatalf("want exactly 1 movement envelope, got %d", len(envs))
	}
	if payload := string(envs[0].Payload); !strings.Contains(payload, "recipient=agent-3") {
		t.Fatalf("handoff deny must record the attempted recipient: %q", payload)
	}
}

type panicDeps struct{}

func (panicDeps) LegDeps(context.Context, string, string) (LegDeps, error) {
	panic("simulated collaborator panic")
}

func TestIssue_PanicInBody_NoEnvelopeWritten(t *testing.T) {
	svc, _ := buildParcelGate(t, parcelTwoSourceYAML)
	cat := newParcelCatalog(t)
	sealer := testSealer(t)
	sink := audit.NewInMemSink()
	f := NewFederator(
		NewPlanner(cat, DefaultBounds()),
		Governors{Gate: policy.NewGate(svc), Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)},
		Provenance{Lineage: lineage.NewEmitter(&memLineageSinkT{}), Audit: sink},
		panicDeps{},
		cat,
		DefaultBounds(),
		WithParcelSealer(sealer),
	)
	caller := agentPrincipal("agent-1", "crm")

	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected the fake collaborator's panic to propagate")
			}
		}()
		_, _ = f.Issue(context.Background(), caller, crmQuery())
	}()

	if envs := sink.All(); len(envs) != 0 {
		t.Fatalf("a panic must never write ANY audit envelope, got %d: %+v", len(envs), envs)
	}
}

func TestOpen_PanicInBody_NoEnvelopeWritten(t *testing.T) {
	svc, _ := buildParcelGate(t, parcelTwoSourceYAML)
	cat := newParcelCatalog(t)
	sealer := testSealer(t)
	sink := audit.NewInMemSink()
	f := NewFederator(
		NewPlanner(cat, DefaultBounds()),
		Governors{Gate: policy.NewGate(svc), Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)},
		Provenance{Lineage: lineage.NewEmitter(&memLineageSinkT{}), Audit: sink},
		panicDeps{},
		cat,
		DefaultBounds(),
		WithParcelSealer(sealer),
	)
	wire, err := sealer.Seal(parcel.Parcel{
		V: parcel.Version, Tenant: "acme", Bearer: "agent-1",
		Accesses: parcel.AccessSet{{Source: "crm", Table: "contacts", Columns: []string{"id", "name"}, Limit: 10}},
		Hop:      0, Exp: time.Now().UTC().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}

	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected the fake collaborator's panic to propagate")
			}
		}()
		_, _ = f.Open(context.Background(), agentPrincipal("agent-1", "crm"), wire)
	}()

	if envs := sink.All(); len(envs) != 0 {
		t.Fatalf("a panic must never write ANY audit envelope, got %d: %+v", len(envs), envs)
	}
}

func TestParcelMovementAudit_NoPredicateOperandLeak(t *testing.T) {
	const operand = "ULTRA-DISTINCTIVE-OPERAND-7f3a9c"
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	sink := pf.f.prov.Audit.(*audit.InMemSink)
	issuer := agentPrincipal("agent-1", "crm")

	q := FederatedQuery{Targets: []Target{
		{Source: "crm", Object: "contacts", Fields: []string{"id", "name"}, Predicates: eq("ssn", operand)},
	}, Limit: 10}
	wire, err := pf.f.Issue(context.Background(), issuer, q)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	childWire, err := pf.f.Handoff(context.Background(), issuer, []string{wire}, "agent-2")
	if err != nil {
		t.Fatalf("Handoff: %v", err)
	}

	recipient := agentPrincipal("agent-2", "crm")
	if _, err := pf.f.Open(context.Background(), recipient, childWire); err != nil {
		t.Fatalf("Open: %v", err)
	}

	envs := movementEnvelopes(sink.All())
	if len(envs) != 3 {
		t.Fatalf("want 3 movement envelopes (issue+handoff+open), got %d", len(envs))
	}
	for _, e := range envs {
		payload := string(e.Payload)
		if strings.Contains(payload, operand) {
			t.Fatalf("audit payload leaked the predicate operand: %q", payload)
		}
		if strings.Contains(payload, wire) || strings.Contains(payload, childWire) {
			t.Fatalf("audit payload leaked a bearer wire: %q", payload)
		}
	}
}

func TestParcelMovementAudit_NoPredicateOperandLeak_OnDeny(t *testing.T) {
	const operand = "ULTRA-DISTINCTIVE-OPERAND-DENY-b21e"
	pf := newParcelFixture(t, parcelApprovalYAML)
	sink := pf.f.prov.Audit.(*audit.InMemSink)
	caller := agentPrincipal("agent-1", "crm")

	q := FederatedQuery{Targets: []Target{
		{Source: "crm", Object: "contacts", Fields: []string{"id", "name"}, Predicates: eq("ssn", operand)},
	}, Limit: 10}
	_, err := pf.f.Issue(context.Background(), caller, q)
	wantCode(t, err, core.APPROVAL_REQUIRED)

	envs := movementEnvelopes(sink.All())
	if len(envs) != 1 {
		t.Fatalf("want exactly 1 movement envelope, got %d", len(envs))
	}
	if strings.Contains(string(envs[0].Payload), operand) {
		t.Fatalf("deny envelope leaked the predicate operand: %q", envs[0].Payload)
	}
}
