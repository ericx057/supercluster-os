package policy

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"testing"
	"time"
)

type failPublisher struct{ err error }

func (f *failPublisher) Put(_ context.Context, _ string, _ []byte) error { return f.err }

func TestServiceBranch_NewService_RequiresKeyRegistry(t *testing.T) {
	_, err := NewService()
	if err == nil {
		t.Fatal("expected error when key registry is nil")
	}
}

func TestServiceBranch_ErrPendingSignoff_Is_Sentinel(t *testing.T) {
	tags := newFakeTagResolver(map[string]string{
		"ledger.accounts.pii_ssn":    RestrictedTag,
		"ledger.accounts.account_id": "INTERNAL",
	})
	signoff := &captureSignoff{}
	pub1, priv1, _ := ed25519.GenerateKey(rand.Reader)
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub1)
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc, err := NewService(
		WithServiceKeyRegistry(reg),
		WithServiceActiveKey("op-1"),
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
		t.Fatalf("expected ErrPendingSignoff, got %v", err)
	}
}

func TestServiceBranch_PublisherFailure_Surfaces_BundleActive(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc, err := NewService(
		WithServiceKeyRegistry(reg),
		WithServiceActiveKey("op-1"),
		WithServicePublisher(&failPublisher{err: errors.New("etcd offline")}),
		WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	canon, sig := signCanonical(t, []byte(servicePolicyYAML), priv)
	b, err := svc.Publish(context.Background(), canon, sig, "op-1", "acme", "finance_agent", "v1", "alice@op")
	if err == nil {
		t.Fatal("expected publisher error to surface")
	}
	if b == nil {
		t.Fatal("Publish must return the bundle even on persistence failure (local activation persisted)")
	}
	d, err := svc.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeAllow {
		t.Fatalf("Outcome = %v, want OutcomeAllow", d.Outcome)
	}
}

func TestServiceBranch_Evaluate_BeforeAnyActivation(t *testing.T) {
	reg := NewInMemoryKeyRegistry()
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc, err := NewService(
		WithServiceKeyRegistry(reg),
		WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	_, err = svc.Evaluate(context.Background(), defaultOp(), defaultCaller())
	if err == nil {
		t.Fatal("expected error when no bundle has been activated")
	}
}

func TestServiceBranch_RotateSigningKey_GuardRails(t *testing.T) {
	reg := NewInMemoryKeyRegistry()
	svc, err := NewService(WithServiceKeyRegistry(reg))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if err := svc.RotateSigningKey(""); err == nil {
		t.Fatal("expected error for empty keyID")
	}

	svc.keyRegistry = nil
	if err := svc.RotateSigningKey("op-x"); err == nil {
		t.Fatal("expected error when key registry is nil")
	}
}

func TestServiceBranch_WithServiceAppliedSink_Emits_AppliedEvent(t *testing.T) {
	applied := &memApplied{}
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc, err := NewService(
		WithServiceKeyRegistry(reg),
		WithServiceActiveKey("op-1"),
		WithServiceAppliedSink(applied),
		WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	canon, sig := signCanonical(t, []byte(servicePolicyYAML), priv)
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", "acme", "finance_agent", "v1", "alice@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(applied.Events()) == 0 {
		t.Fatal("expected at least one PolicyAppliedEvent")
	}
}

func TestServiceBranch_SecondSign_SameOperator_Rejected(t *testing.T) {
	tags := newFakeTagResolver(map[string]string{
		"ledger.accounts.pii_ssn":    RestrictedTag,
		"ledger.accounts.account_id": "INTERNAL",
	})
	signoff := &captureSignoff{}
	pub1, priv1, _ := ed25519.GenerateKey(rand.Reader)
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub1)
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc, err := NewService(
		WithServiceKeyRegistry(reg),
		WithServiceActiveKey("op-1"),
		WithServiceTagResolver(tags),
		WithServiceSignoffSink(signoff),
		WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	canon, _ := signCanonical(t, []byte(restrictedServicePolicyYAML), priv1)
	sig1 := Sign(canon, priv1)
	_, _ = svc.Publish(context.Background(), canon, sig1, "op-1", "acme", "compliance_agent", "v1", "alice@op")
	_, err = svc.Publish(context.Background(), canon, sig1, "op-1", "acme", "compliance_agent", "v1", "alice@op")
	if err == nil {
		t.Fatal("expected error when same operator attempts second sign")
	}
}

func TestServiceBranch_ListActiveBundles_UnknownTenant(t *testing.T) {
	reg := NewInMemoryKeyRegistry()
	svc, err := NewService(WithServiceKeyRegistry(reg))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	out := svc.ListActiveBundles("nobody")
	if len(out) != 0 {
		t.Fatalf("ListActiveBundles(unknown) = %d, want 0", len(out))
	}
}

func TestServiceBranch_Activate_NilBundle_Error(t *testing.T) {
	reg := NewInMemoryKeyRegistry()
	svc, err := NewService(WithServiceKeyRegistry(reg))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if err := svc.activate(context.Background(), nil); err == nil {
		t.Fatal("expected error on nil bundle")
	}
}

func TestServiceBranch_BuildEngine_NilBundle_Errors(t *testing.T) {
	reg := NewInMemoryKeyRegistry()
	svc, err := NewService(WithServiceKeyRegistry(reg))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	_, err = svc.buildEngine(nil)
	if err == nil {
		t.Fatal("expected NewEngine error for nil bundle")
	}
}

func TestServiceBranch_Activate_SwapError_NilBundle(t *testing.T) {
	pub, _, _ := ed25519.GenerateKey(rand.Reader)
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	pol := mustParse(t, servicePolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(servicePolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(bundle, WithCELEnv(env))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	svc, err := NewService(
		WithServiceKeyRegistry(reg),
		WithServiceEngine(eng),
		WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if err := svc.engine.Swap(nil); err == nil {
		t.Fatal("expected Engine.Swap(nil) to error — guards the Service activate branch")
	}
}

func TestServiceBranch_Publish_ActivateError_Surfaces(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc, err := NewService(
		WithServiceKeyRegistry(reg),
		WithServiceActiveKey("op-1"),
		WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	boom := errors.New("synthetic build failure")
	svc.engineBuilder = func(*Bundle) (*Engine, error) { return nil, boom }
	canon, sig := signCanonical(t, []byte(servicePolicyYAML), priv)
	_, err = svc.Publish(context.Background(), canon, sig, "op-1", "acme", "finance_agent", "v1", "alice@op")
	if err == nil {
		t.Fatal("expected wrapped activate error")
	}
	if !errors.Is(err, boom) {
		t.Fatalf("expected wrap of synthetic error, got %v", err)
	}
}

func TestServiceBranch_LoadLibrary_ActivateFailure_Wrapped(t *testing.T) {
	reg := NewInMemoryKeyRegistry()
	svc, err := NewService(WithServiceKeyRegistry(reg))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	boom := errors.New("library build failure")
	svc.engineBuilder = func(*Bundle) (*Engine, error) { return nil, boom }
	err = svc.LoadLibrary(context.Background(), "acme")
	if err == nil {
		t.Fatal("expected wrapped LoadLibrary error")
	}
	if !errors.Is(err, boom) {
		t.Fatalf("expected wrap of builder error, got %v", err)
	}
}

func TestServiceBranch_Activate_RecordsBundleOnlyAfterEngine(t *testing.T) {
	svc, err := NewService(WithServiceKeyRegistry(NewInMemoryKeyRegistry()))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	guardPassedEarly := false
	svc.engineBuilder = func(b *Bundle) (*Engine, error) {
		guardPassedEarly = guardPassedEarly || AssertActiveBundles(svc, b.Tenant) == nil
		return nil, errors.New("synthetic build failure")
	}
	if err := svc.LoadLibrary(context.Background(), "acme"); err == nil {
		t.Fatal("expected the build failure to surface")
	}
	if guardPassedEarly {
		t.Fatal("AssertActiveBundles passed before any engine existed")
	}
	if n := len(svc.ListActiveBundles("acme")); n != 0 {
		t.Fatalf("a failed build left %d bundles recorded as active", n)
	}
}

func TestServiceBranch_SecondPublish_SwapsExistingEngine(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc, err := NewService(
		WithServiceKeyRegistry(reg),
		WithServiceActiveKey("op-1"),
		WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	canon, sig := signCanonical(t, []byte(servicePolicyYAML), priv)
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", "acme", "finance_agent", "v1", "alice@op"); err != nil {
		t.Fatalf("first publish: %v", err)
	}
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", "acme", "finance_agent", "v2", "alice@op"); err != nil {
		t.Fatalf("second publish: %v", err)
	}
}

func TestServiceBranch_LoadLibrary_ActivatesEveryExample(t *testing.T) {
	reg := NewInMemoryKeyRegistry()
	svc, err := NewService(WithServiceKeyRegistry(reg))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if err := svc.LoadLibrary(context.Background(), "acme"); err != nil {
		t.Fatalf("LoadLibrary: %v", err)
	}
	if got := len(svc.ListActiveBundles("acme")); got != 6 {
		t.Fatalf("library entries activated: got %d, want 6", got)
	}
}

func TestServiceBranch_Publish_EmitsOutboxAndAppliedEvents(t *testing.T) {
	applied := &memApplied{}
	outbox := &memServiceOutbox{}
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	auditor := NewAuditor(&captureSink{}, applied, outbox, nil, clk)
	svc, err := NewService(
		WithServiceKeyRegistry(reg),
		WithServiceActiveKey("op-1"),
		WithServicePublisher(newMemServicePublisher()),
		WithServiceOutbox(outbox),
		WithServiceAppliedSink(applied),
		WithServiceAuditor(auditor),
		WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	canon, sig := signCanonical(t, []byte(servicePolicyYAML), priv)
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", "acme", "finance_agent", "v1", "alice@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(outbox.events) == 0 {
		t.Fatal("outbox got 0 events")
	}
	if len(applied.events) == 0 {
		t.Fatal("applied sink got 0 events")
	}
}
