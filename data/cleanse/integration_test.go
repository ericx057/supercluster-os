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

func TestIntegrationDirtyFixtureGolden(t *testing.T) {
	rs := Ruleset{
		Name: "normalize_contacts", Target: Target{Source: "crm", Object: "contacts"},
		Rules: []Rule{
			{ID: "trim_email", Column: "email", Type: RuleTypeNormalize, Ops: []string{"trim", "lowercase"}},
			{ID: "require_email", Column: "email", Type: RuleTypeValidateQuarantine, Params: map[string]string{"matches": `^[^@]+@[^@]+\.[^@]+$`}},
			{ID: "coerce_signup", Column: "signup", Type: RuleTypeCoerce, Params: map[string]string{"to": "date", "from_format": "MM/DD/YYYY"}},
			{ID: "std_country", Column: "country", Type: RuleTypeStandardize, Reference: "iso_3166_alpha2"},
			{ID: "fill_country", Column: "country", Type: RuleTypeImpute, Params: map[string]string{"default": "US"}},
		},
	}
	src := fakeSample{rows: []Row{
		{"email": " Alice@Corp.COM ", "signup": "03/14/2021", "country": "United States"},
		{"email": "broken", "signup": "13/13/2021", "country": ""},
		{"email": "bob@corp.com", "signup": "01/02/2020", "country": "canada"},
	}}

	pub, priv, _ := ed25519.GenerateKey(nil)
	ring := signature.NewKeyRing()
	_ = ring.Add(signature.KeyID("op"), pub)
	approvals, _ := NewApprovalGate(ring)
	validator, _ := NewValidator(newFakeSchema(), NewReferenceRegistry())
	svc, _ := NewService(ServiceConfig{
		Validator: validator, Approvals: approvals, Store: NewMemoryStore(),
		PreviewGate: allowGate{}, Sample: src, References: NewReferenceRegistry(), Residency: testResidency, CallerRegion: testRegion,
		Redaction: func(string) core.RedactionRule { return core.RedactionNone },
		Clock:     func() time.Time { return fixedClock() },
	})

	canon, _ := Canonicalise("t1", 1, rs)
	app := Approval{Signature: signature.Signature{KeyID: signature.KeyID("op"), Sig: ed25519.Sign(priv, canon)}, Canonical: canon}
	if _, err := svc.Publish(context.Background(), PublishRequest{Tenant: "t1", OperatorID: "op", Version: 1, Ruleset: rs, Approval: app}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	res, err := svc.Preview(context.Background(), PreviewRequest{Tenant: "t1", OperatorID: "op", Name: "normalize_contacts"})
	if err != nil {
		t.Fatalf("preview: %v", err)
	}

	want := map[string]struct{ changed, quarantined int64 }{
		"email":   {changed: 1, quarantined: 1},
		"signup":  {changed: 2, quarantined: 1},
		"country": {changed: 3, quarantined: 0},
	}
	got := map[string]ColumnChange{}
	for _, c := range res.Columns {
		got[c.Column] = c
	}
	for col, w := range want {
		c, ok := got[col]
		if !ok {
			t.Errorf("missing column %q in preview", col)
			continue
		}
		if c.Changed != w.changed || c.Quarantined != w.quarantined {
			t.Errorf("%s = changed:%d quarantined:%d, want changed:%d quarantined:%d", col, c.Changed, c.Quarantined, w.changed, w.quarantined)
		}
	}
	if res.QuarantinedRows != 1 {
		t.Errorf("quarantined rows = %d, want 1", res.QuarantinedRows)
	}
}

func TestIntegrationPublishRejectsSchemaInvalid(t *testing.T) {
	validator, _ := NewValidator(newFakeSchema(), NewReferenceRegistry())
	approvals, _ := NewApprovalGate(signature.NewKeyRing())
	svc, _ := NewService(ServiceConfig{
		Validator: validator, Approvals: approvals, Store: NewMemoryStore(),
		PreviewGate: allowGate{}, References: NewReferenceRegistry(), Residency: testResidency, CallerRegion: testRegion,
	})
	bad := Ruleset{
		Name: "x", Target: Target{Source: "crm", Object: "contacts"},
		Rules: []Rule{{ID: "1", Column: "does_not_exist", Type: RuleTypeNormalize, Ops: []string{"trim"}}},
	}
	canon, _ := Canonicalise("t1", 1, bad)
	_, err := svc.Publish(context.Background(), PublishRequest{Tenant: "t1", OperatorID: "op", Version: 1, Ruleset: bad, Approval: Approval{Canonical: canon}})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.CLEANSE_RULE_INVALID {
		t.Errorf("schema-invalid publish: want CLEANSE_RULE_INVALID, got %v", err)
	}
}
