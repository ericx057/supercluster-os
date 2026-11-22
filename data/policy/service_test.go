package policy

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"sync"
	"testing"
	"time"
)

const servicePolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
`

const secondaryPolicyYAML = `
schema_version: 1
agents:
  reporter:
    sources:
      reports_db:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
`

const restrictedServicePolicyYAML = `
schema_version: 1
agents:
  compliance_agent:
    sources:
      ledger:
        operations:
          - verb: read
            schema: ledger
            tables: [accounts]
            columns:
              include: [pii_ssn, account_id]
            redact_response: [pii_ssn]
`

type memServicePublisher struct {
	mu    sync.Mutex
	store map[string][]byte
}

func newMemServicePublisher() *memServicePublisher {
	return &memServicePublisher{store: make(map[string][]byte)}
}

func (m *memServicePublisher) Put(_ context.Context, key string, value []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.store[key] = append([]byte(nil), value...)
	return nil
}

type memServiceOutbox struct {
	mu     sync.Mutex
	events []PolicyPublishedEvent
}

func (m *memServiceOutbox) Emit(_ context.Context, ev PolicyPublishedEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, ev)
	return nil
}

type nopConsole struct{}

func (nopConsole) Submit(_ context.Context, _ ApprovalSubmission) (string, error) {
	return "appr_nop", nil
}
func (nopConsole) Decide(_ context.Context, _, _, _, _ string) error                 { return nil }
func (nopConsole) DecideResolved(_ context.Context, _, _ string, _ Resolution) error { return nil }
func (nopConsole) SweepExpired(_ context.Context) (int, error)                       { return 0, nil }

func signCanonical(t *testing.T, raw []byte, priv ed25519.PrivateKey) ([]byte, []byte) {
	t.Helper()
	canon, err := Canonicalise(raw)
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	return canon, Sign(canon, priv)
}

func newTestService(t *testing.T, opts ...ServiceOption) (*Service, ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	bridge := NewApprovalBridge(nopConsole{}, clk)
	auditor := NewAuditor(&captureSink{}, nil, nil, nil, clk)
	pub2 := newMemServicePublisher()
	outbox := &memServiceOutbox{}
	all := append([]ServiceOption{
		WithServiceKeyRegistry(reg),
		WithServiceActiveKey("op-1"),
		WithServicePublisher(pub2),
		WithServiceOutbox(outbox),
		WithServiceApprovals(bridge),
		WithServiceAuditor(auditor),
		WithServiceClock(clk),
	}, opts...)
	svc, err := NewService(all...)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return svc, pub, priv
}

func TestService_PublishAndEvaluate_EndToEnd(t *testing.T) {
	svc, _, priv := newTestService(t)
	canon, sig := signCanonical(t, []byte(servicePolicyYAML), priv)

	b, err := svc.Publish(context.Background(), canon, sig, "op-1", "acme", "finance_agent", "v1", "alice@op")
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if b == nil {
		t.Fatal("Publish returned nil bundle")
	}
	d, err := svc.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeAllow {
		t.Fatalf("Outcome = %v, want OutcomeAllow", d.Outcome)
	}
	if d.PolicyVersion != "v1" {
		t.Fatalf("PolicyVersion = %q, want v1", d.PolicyVersion)
	}
}

func TestService_PublishUnsignedRejected(t *testing.T) {
	svc, _, _ := newTestService(t)
	canon, err := Canonicalise([]byte(servicePolicyYAML))
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	_, err = svc.Publish(context.Background(), canon, nil, "op-1", "acme", "finance_agent", "v1", "alice@op")
	if err == nil {
		t.Fatal("expected error for unsigned publish")
	}
	if !errors.Is(err, ErrUnsignedPolicy) {
		t.Fatalf("expected ErrUnsignedPolicy, got %v", err)
	}
}

func TestService_PublishUnknownKey_Rejected(t *testing.T) {
	svc, _, priv := newTestService(t)
	canon, sig := signCanonical(t, []byte(servicePolicyYAML), priv)
	_, err := svc.Publish(context.Background(), canon, sig, "unknown-key", "acme", "finance_agent", "v1", "alice@op")
	if err == nil {
		t.Fatal("expected error for unknown signer key")
	}
	if !errors.Is(err, ErrUnknownSigner) {
		t.Fatalf("expected ErrUnknownSigner, got %v", err)
	}
}

func TestService_RestrictedPolicy_RequiresSecondSignoff(t *testing.T) {
	tags := newFakeTagResolver(map[string]string{
		"ledger.accounts.pii_ssn":    RestrictedTag,
		"ledger.accounts.account_id": "INTERNAL",
	})
	signoff := &captureSignoff{}

	pub1, priv1, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey 1: %v", err)
	}
	pub2, priv2, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey 2: %v", err)
	}
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub1)
	reg.Register("op-2", pub2)
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	bridge := NewApprovalBridge(nopConsole{}, clk)
	auditor := NewAuditor(&captureSink{}, nil, nil, nil, clk)

	svc, err := NewService(
		WithServiceKeyRegistry(reg),
		WithServiceActiveKey("op-1"),
		WithServicePublisher(newMemServicePublisher()),
		WithServiceOutbox(&memServiceOutbox{}),
		WithServiceApprovals(bridge),
		WithServiceAuditor(auditor),
		WithServiceTagResolver(tags),
		WithServiceSignoffSink(signoff),
		WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	canon, _ := signCanonical(t, []byte(restrictedServicePolicyYAML), priv1)
	sig1 := Sign(canon, priv1)
	_, err = svc.Publish(context.Background(), canon, sig1, "op-1", "acme", "compliance_agent", "v1", "alice@op")
	if !errors.Is(err, ErrPendingSignoff) {
		t.Fatalf("first publish: expected ErrPendingSignoff, got %v", err)
	}

	sig2 := Sign(canon, priv2)
	_ = priv2
	b, err := svc.Publish(context.Background(), canon, sig2, "op-2", "acme", "compliance_agent", "v1", "bob@op")
	if err != nil {
		t.Fatalf("second publish: %v", err)
	}
	if b == nil {
		t.Fatal("second publish returned nil bundle")
	}
	evs := signoff.snapshot()
	if len(evs) != 1 {
		t.Fatalf("signoff events = %d, want 1", len(evs))
	}
	op := Operation{Verb: VerbRead, Source: "ledger", Schema: "ledger", Table: "accounts", Columns: []string{"account_id"}}
	caller := Caller{AgentID: "agent-1", Role: "compliance_agent", TenantID: "acme"}
	d, err := svc.Evaluate(context.Background(), op, caller)
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeAllow && d.Outcome != OutcomeAllowWithRedaction {
		t.Fatalf("Outcome = %v, want ALLOW or ALLOW_WITH_REDACTION", d.Outcome)
	}
}

func TestService_ReloadLibrary_LoadsAllReferencePolicies(t *testing.T) {
	svc, _, _ := newTestService(t)
	if err := svc.LoadLibrary(context.Background(), "acme"); err != nil {
		t.Fatalf("LoadLibrary: %v", err)
	}
	bundles := svc.ListActiveBundles("acme")
	if len(bundles) < 6 {
		t.Fatalf("ListActiveBundles len = %d, want >= 6", len(bundles))
	}
}

func TestService_ListActiveBundles(t *testing.T) {
	svc, _, priv := newTestService(t)

	canon1, sig1 := signCanonical(t, []byte(servicePolicyYAML), priv)
	if _, err := svc.Publish(context.Background(), canon1, sig1, "op-1", "acme", "finance_agent", "v1", "alice@op"); err != nil {
		t.Fatalf("Publish 1: %v", err)
	}
	canon2, sig2 := signCanonical(t, []byte(secondaryPolicyYAML), priv)
	if _, err := svc.Publish(context.Background(), canon2, sig2, "op-1", "acme", "reporter", "v1", "alice@op"); err != nil {
		t.Fatalf("Publish 2: %v", err)
	}

	bundles := svc.ListActiveBundles("acme")
	if len(bundles) != 2 {
		t.Fatalf("ListActiveBundles = %d, want 2", len(bundles))
	}
	for _, b := range bundles {
		if b.Version == "" {
			t.Fatalf("bundle has empty Version: %+v", b)
		}
		var zero [32]byte
		if b.SHA == zero {
			t.Fatalf("bundle has zero SHA: %+v", b)
		}
	}
}

func TestService_RotateSigningKey(t *testing.T) {
	oldPub, oldPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey old: %v", err)
	}
	newPub, newPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey new: %v", err)
	}
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-old", oldPub)
	reg.Register("op-new", newPub)
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	bridge := NewApprovalBridge(nopConsole{}, clk)
	auditor := NewAuditor(&captureSink{}, nil, nil, nil, clk)

	svc, err := NewService(
		WithServiceKeyRegistry(reg),
		WithServiceActiveKey("op-old"),
		WithServicePublisher(newMemServicePublisher()),
		WithServiceOutbox(&memServiceOutbox{}),
		WithServiceApprovals(bridge),
		WithServiceAuditor(auditor),
		WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	canon, _ := signCanonical(t, []byte(servicePolicyYAML), oldPriv)
	sigOld := Sign(canon, oldPriv)
	if _, err := svc.Publish(context.Background(), canon, sigOld, "op-old", "acme", "finance_agent", "v1", "alice@op"); err != nil {
		t.Fatalf("publish before rotation: %v", err)
	}

	if err := svc.RotateSigningKey("op-new"); err != nil {
		t.Fatalf("RotateSigningKey: %v", err)
	}

	sigOld2 := Sign(canon, oldPriv)
	_, err = svc.Publish(context.Background(), canon, sigOld2, "op-old", "acme", "finance_agent", "v2", "alice@op")
	if err == nil {
		t.Fatal("expected old-key publish to be rejected after rotation")
	}
	if !errors.Is(err, ErrInactiveSigner) {
		t.Fatalf("expected ErrInactiveSigner, got %v", err)
	}

	sigNew := Sign(canon, newPriv)
	if _, err := svc.Publish(context.Background(), canon, sigNew, "op-new", "acme", "finance_agent", "v3", "alice@op"); err != nil {
		t.Fatalf("publish with new key: %v", err)
	}
}

func TestService_RegisterVerifyKey_AdmitsSignedBundle(t *testing.T) {
	svc, _, _ := newTestService(t)
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	if err := svc.RegisterVerifyKey("composite-automation", pub); err != nil {
		t.Fatalf("RegisterVerifyKey: %v", err)
	}
	canon, sig := signCanonical(t, []byte(servicePolicyYAML), priv)
	if _, err := svc.Publish(context.Background(), canon, sig, "composite-automation", "acme", "finance_agent", "v1", "composite-loader"); err != nil {
		t.Fatalf("Publish with registered key: %v", err)
	}
}

func TestService_RegisterVerifyKey_ErrorsOnNonInMemoryRegistry(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc, err := NewService(
		WithServiceKeyRegistry(fakeKeyManager{}),
		WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	if err := svc.RegisterVerifyKey("k", pub); err == nil {
		t.Fatal("expected error for non-*InMemoryKeyRegistry KeyManager")
	}
}

type fakeKeyManager struct{}

func (fakeKeyManager) Lookup(_ string) (ed25519.PublicKey, bool, bool) { return nil, false, false }
func (fakeKeyManager) Deactivate(_ string)                             {}
