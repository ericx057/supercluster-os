package cleanse

import (
	"context"
	"crypto/ed25519"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/signature"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type allowGate struct{}

func (allowGate) Allow(_ context.Context, _, _, _, _ string) error { return nil }

func buildService(t *testing.T, gate PreviewGate, src SampleSource) (*Service, signature.KeyID, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, _ := ed25519.GenerateKey(nil)
	ring := signature.NewKeyRing()
	keyID := signature.KeyID("op-1")
	if err := ring.Add(keyID, pub); err != nil {
		t.Fatal(err)
	}
	approvals, _ := NewApprovalGate(ring)
	validator, _ := NewValidator(newFakeSchema(), NewReferenceRegistry())
	svc, err := NewService(ServiceConfig{
		Validator: validator, Approvals: approvals, Store: NewMemoryStore(),
		PreviewGate: gate, Sample: src, References: NewReferenceRegistry(), Residency: testResidency, CallerRegion: testRegion,
		Redaction: func(string) core.RedactionRule { return core.RedactionNone },
		Clock:     func() time.Time { return fixedClock() },
	})
	if err != nil {
		t.Fatal(err)
	}
	return svc, keyID, priv
}

func publishOne(t *testing.T, svc *Service, keyID signature.KeyID, priv ed25519.PrivateKey) Ruleset {
	t.Helper()
	rs := Ruleset{
		Name: "r", Target: Target{Source: "crm", Object: "contacts"},
		Rules: []Rule{{ID: "1", Column: "email", Type: RuleTypeNormalize, Ops: []string{"trim", "lowercase"}}},
	}
	canon, _ := Canonicalise("t1", 1, rs)
	app := Approval{Signature: signature.Signature{KeyID: keyID, Sig: ed25519.Sign(priv, canon)}, Canonical: canon}
	if _, err := svc.Publish(context.Background(), PublishRequest{
		Tenant: "t1", OperatorID: "op-1", Version: 1, Ruleset: rs, Approval: app,
	}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	return rs
}

func TestServicePublishThenPreview(t *testing.T) {
	src := fakeSample{rows: []Row{{"email": " A@B.com "}, {"email": "c@d.com"}}}
	svc, keyID, priv := buildService(t, allowGate{}, src)
	publishOne(t, svc, keyID, priv)

	res, err := svc.Preview(context.Background(), PreviewRequest{Tenant: "t1", OperatorID: "op-1", Name: "r"})
	if err != nil {
		t.Fatalf("preview: %v", err)
	}
	if res.SampleSize != 2 {
		t.Errorf("sample size = %d, want 2", res.SampleSize)
	}
}

func TestServicePreviewDeniedFailsClosed(t *testing.T) {
	src := fakeSample{rows: []Row{{"email": "x@y.com"}}}
	svc, keyID, priv := buildService(t, denyGate{}, src)
	publishOne(t, svc, keyID, priv)
	if _, err := svc.Preview(context.Background(), PreviewRequest{Tenant: "t1", OperatorID: "op-1", Name: "r"}); err == nil {
		t.Error("denied policy must fail the preview closed")
	}
}

func TestServicePublishRejectsBadApproval(t *testing.T) {
	svc, _, _ := buildService(t, allowGate{}, fakeSample{})
	rs := Ruleset{
		Name: "r", Target: Target{Source: "crm", Object: "contacts"},
		Rules: []Rule{{ID: "1", Column: "email", Type: RuleTypeNormalize, Ops: []string{"trim"}}},
	}
	canon, _ := Canonicalise("t1", 1, rs)
	_, rogue, _ := ed25519.GenerateKey(nil)
	app := Approval{Signature: signature.Signature{KeyID: "ghost", Sig: ed25519.Sign(rogue, canon)}, Canonical: canon}
	_, err := svc.Publish(context.Background(), PublishRequest{Tenant: "t1", OperatorID: "op-1", Version: 1, Ruleset: rs, Approval: app})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.CLEANSE_RULE_INVALID {
		t.Errorf("rogue approval: want CLEANSE_RULE_INVALID, got %v", err)
	}
}

func TestNewServiceNilDeps(t *testing.T) {
	if _, err := NewService(ServiceConfig{}); err == nil {
		t.Error("nil validator must be rejected")
	}
}

func TestNewServiceNilDepsIndividual(t *testing.T) {
	validator, _ := NewValidator(newFakeSchema(), NewReferenceRegistry())
	approvals, _ := NewApprovalGate(signature.NewKeyRing())
	store := NewMemoryStore()
	refs := NewReferenceRegistry()

	if _, err := NewService(ServiceConfig{
		Validator: validator, Approvals: nil, Store: store, References: refs,
	}); err == nil {
		t.Error("nil Approvals must be rejected")
	}
	if _, err := NewService(ServiceConfig{
		Validator: validator, Approvals: approvals, Store: nil, References: refs,
	}); err == nil {
		t.Error("nil Store must be rejected")
	}
	if _, err := NewService(ServiceConfig{
		Validator: validator, Approvals: approvals, Store: store, References: nil,
	}); err == nil {
		t.Error("nil References must be rejected")
	}
}

func TestServicePreviewMissingName(t *testing.T) {
	svc, keyID, priv := buildService(t, allowGate{}, fakeSample{})
	publishOne(t, svc, keyID, priv)
	if _, err := svc.Preview(context.Background(), PreviewRequest{Tenant: "t1", OperatorID: "op-1"}); err == nil {
		t.Error("empty name must be rejected by Preview")
	}
}

func TestServiceGetAndList(t *testing.T) {
	src := fakeSample{rows: []Row{{"email": "a@b.com"}}}
	svc, keyID, priv := buildService(t, allowGate{}, src)
	publishOne(t, svc, keyID, priv)

	got, err := svc.Get(context.Background(), "t1", "r")
	if err != nil || got.Ruleset.Name != "r" {
		t.Fatalf("Get: got %v, err %v", got, err)
	}
	list, err := svc.List(context.Background(), "t1")
	if err != nil || len(list) != 1 {
		t.Fatalf("List: got %v, err %v", list, err)
	}
}

func TestServicePreviewVersioned(t *testing.T) {
	src := fakeSample{rows: []Row{{"email": "a@b.com"}}}
	svc, keyID, priv := buildService(t, allowGate{}, src)
	publishOne(t, svc, keyID, priv)

	res, err := svc.Preview(context.Background(), PreviewRequest{Tenant: "t1", OperatorID: "op-1", Name: "r", Version: 1})
	if err != nil {
		t.Fatalf("versioned preview: %v", err)
	}
	if res.SampleSize != 1 {
		t.Errorf("versioned preview: sample size = %d, want 1", res.SampleSize)
	}
}

func TestServiceNewServiceClockDefault(t *testing.T) {
	validator, _ := NewValidator(newFakeSchema(), NewReferenceRegistry())
	approvals, _ := NewApprovalGate(signature.NewKeyRing())
	svc, err := NewService(ServiceConfig{
		Validator: validator, Approvals: approvals, Store: NewMemoryStore(), References: NewReferenceRegistry(), Residency: testResidency, CallerRegion: testRegion,
	})
	if err != nil {
		t.Fatalf("NewService without Clock: %v", err)
	}
	if svc.cfg.Clock == nil {
		t.Error("Clock default must be set when not supplied")
	}
}

func TestServicePublishMissingTenantOrOperator(t *testing.T) {
	svc, _, _ := buildService(t, allowGate{}, fakeSample{})
	rs := Ruleset{
		Name: "r", Target: Target{Source: "crm", Object: "contacts"},
		Rules: []Rule{{ID: "1", Column: "email", Type: RuleTypeNormalize, Ops: []string{"trim"}}},
	}
	if _, err := svc.Publish(context.Background(), PublishRequest{
		Tenant: "", OperatorID: "op-1", Version: 1, Ruleset: rs,
	}); err == nil {
		t.Error("empty tenant must be rejected")
	}
	if _, err := svc.Publish(context.Background(), PublishRequest{
		Tenant: "t1", OperatorID: "", Version: 1, Ruleset: rs,
	}); err == nil {
		t.Error("empty operator must be rejected")
	}
}

func TestServicePublishInvalidVersion(t *testing.T) {
	svc, _, _ := buildService(t, allowGate{}, fakeSample{})
	rs := Ruleset{
		Name: "r", Target: Target{Source: "crm", Object: "contacts"},
		Rules: []Rule{{ID: "1", Column: "email", Type: RuleTypeNormalize, Ops: []string{"trim"}}},
	}
	if _, err := svc.Publish(context.Background(), PublishRequest{
		Tenant: "t1", OperatorID: "op-1", Version: 0, Ruleset: rs,
	}); err == nil {
		t.Error("version 0 must be rejected")
	}
}

func TestServicePreviewMissingTenantOrOperator(t *testing.T) {
	svc, _, _ := buildService(t, allowGate{}, fakeSample{})
	if _, err := svc.Preview(context.Background(), PreviewRequest{Tenant: "", OperatorID: "op-1", Name: "r"}); err == nil {
		t.Error("empty tenant must be rejected")
	}
	if _, err := svc.Preview(context.Background(), PreviewRequest{Tenant: "t1", OperatorID: "", Name: "r"}); err == nil {
		t.Error("empty operator must be rejected")
	}
}

func TestServicePreviewNilGate(t *testing.T) {
	validator, _ := NewValidator(newFakeSchema(), NewReferenceRegistry())
	approvals, _ := NewApprovalGate(signature.NewKeyRing())
	svc, err := NewService(ServiceConfig{
		Validator: validator, Approvals: approvals, Store: NewMemoryStore(), References: NewReferenceRegistry(), Residency: testResidency, CallerRegion: testRegion,
		Sample: fakeSample{rows: []Row{{"email": "a@b.com"}}},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	store := svc.cfg.Store
	_, _ = store.Put(context.Background(), VersionedRuleset{
		Tenant: "t1", Version: 1,
		Ruleset: Ruleset{
			Name: "r", Target: Target{Source: "crm", Object: "contacts"},
			Rules: []Rule{{ID: "1", Column: "email", Type: RuleTypeNormalize, Ops: []string{"trim"}}},
		},
	})
	if _, err := svc.Preview(context.Background(), PreviewRequest{Tenant: "t1", OperatorID: "op-1", Name: "r"}); err == nil {
		t.Error("nil PreviewGate must fail closed")
	}
}

func TestServicePreviewNilSample(t *testing.T) {
	validator, _ := NewValidator(newFakeSchema(), NewReferenceRegistry())
	approvals, _ := NewApprovalGate(signature.NewKeyRing())
	svc, err := NewService(ServiceConfig{
		Validator: validator, Approvals: approvals, Store: NewMemoryStore(),
		PreviewGate: allowGate{}, References: NewReferenceRegistry(), Residency: testResidency, CallerRegion: testRegion,
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	_, _ = svc.cfg.Store.Put(context.Background(), VersionedRuleset{
		Tenant: "t1", Version: 1,
		Ruleset: Ruleset{
			Name: "r", Target: Target{Source: "crm", Object: "contacts"},
			Rules: []Rule{{ID: "1", Column: "email", Type: RuleTypeNormalize, Ops: []string{"trim"}}},
		},
	})
	if _, err := svc.Preview(context.Background(), PreviewRequest{Tenant: "t1", OperatorID: "op-1", Name: "r"}); err == nil {
		t.Error("nil Sample must fail the preview")
	}
}

func TestNewServiceRequiresResidency(t *testing.T) {
	validator, _ := NewValidator(newFakeSchema(), NewReferenceRegistry())
	approvals, _ := NewApprovalGate(signature.NewKeyRing())
	cfg := ServiceConfig{Validator: validator, Approvals: approvals, Store: NewMemoryStore(), References: NewReferenceRegistry()}
	if _, err := NewService(cfg); err == nil {
		t.Error("missing residency resolver must be rejected")
	}
	cfg.Residency = testResidency
	if _, err := NewService(cfg); err == nil {
		t.Error("empty caller region must be rejected")
	}
}
