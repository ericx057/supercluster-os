package policy

import (
	"context"
	"crypto/sha256"
	"sync"
	"testing"
	"time"
)

const standardPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [accounts]
            columns:
              include: [name, email]
`

const restrictedPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            schema: public
            tables: [customers]
            columns:
              include: [name, ssn]
`

type fakeTagResolver struct {
	tags map[string]string
}

func newFakeTagResolver(tags map[string]string) *fakeTagResolver {
	return &fakeTagResolver{tags: tags}
}

func (f *fakeTagResolver) Tag(schema, table, column string) string {
	return f.tags[schema+"."+table+"."+column]
}

type captureSignoff struct {
	mu     sync.Mutex
	events []SignoffCompletedEvent
}

func (c *captureSignoff) OnSignoffCompleted(_ context.Context, ev SignoffCompletedEvent) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, ev)
	return nil
}

func (c *captureSignoff) snapshot() []SignoffCompletedEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]SignoffCompletedEvent, len(c.events))
	copy(out, c.events)
	return out
}

func TestTwoPerson_StandardScope_NoSecondSign_RequiredForPublish(t *testing.T) {
	pol := mustParse(t, standardPolicyYAML).AssignRuleIDs()
	b := NewBundleFromPolicy("acme", pol, []byte(standardPolicyYAML), "v1")
	resolver := newFakeTagResolver(map[string]string{
		"public.accounts.name":  "INTERNAL",
		"public.accounts.email": "INTERNAL",
	})
	if RequireTwoPerson(b, resolver) {
		t.Fatalf("RequireTwoPerson = true, want false (no RESTRICTED columns)")
	}
}

func TestTwoPerson_RestrictedScope_Requires_SecondSign(t *testing.T) {
	pol := mustParse(t, restrictedPolicyYAML).AssignRuleIDs()
	b := NewBundleFromPolicy("acme", pol, []byte(restrictedPolicyYAML), "v1")
	resolver := newFakeTagResolver(map[string]string{
		"public.customers.name": "INTERNAL",
		"public.customers.ssn":  RestrictedTag,
	})
	if !RequireTwoPerson(b, resolver) {
		t.Fatalf("RequireTwoPerson = false, want true (ssn is RESTRICTED)")
	}
}

func TestTwoPerson_SecondSign_MustBe_DifferentOperator(t *testing.T) {
	now := time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC)
	state := NewSignoffState("acme", "finance_agent", "abc123", "alice@op", now)
	sink := &captureSignoff{}

	err := RecordSecondSign(context.Background(), state, "alice@op", now.Add(5*time.Minute), sink)
	if err == nil {
		t.Fatalf("RecordSecondSign with same operator must fail")
	}
	if state.State == "complete" {
		t.Fatalf("state must NOT be complete after same-operator rejection")
	}
}

func TestTwoPerson_SecondSign_TimeoutDefault(t *testing.T) {
	now := time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC)
	state := NewSignoffState("acme", "finance_agent", "abc123", "alice@op", now)
	sink := &captureSignoff{}

	err := RecordSecondSign(context.Background(), state, "bob@op", now.Add(SignoffExpiry+time.Minute), sink)
	if err == nil {
		t.Fatalf("RecordSecondSign past expiry must fail")
	}
	if state.State == "complete" {
		t.Fatalf("state must NOT be complete on expiry")
	}
}

func TestTwoPerson_AuditRecordsBothSigners(t *testing.T) {
	now := time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC)
	sha := sha256.Sum256([]byte("policy-bytes"))
	state := NewSignoffState("acme", "finance_agent", hexSHA(sha), "alice@op", now)
	sink := &captureSignoff{}

	err := RecordSecondSign(context.Background(), state, "bob@op", now.Add(5*time.Minute), sink)
	if err != nil {
		t.Fatalf("RecordSecondSign: %v", err)
	}
	if state.State != "complete" {
		t.Fatalf("state = %q, want complete", state.State)
	}
	evs := sink.snapshot()
	if len(evs) != 1 {
		t.Fatalf("sink got %d events, want 1", len(evs))
	}
	ev := evs[0]
	if ev.FirstSigner != "alice@op" || ev.SecondSigner != "bob@op" {
		t.Fatalf("signers = (%q, %q), want (alice@op, bob@op)", ev.FirstSigner, ev.SecondSigner)
	}
	if ev.BundleSHA != hexSHA(sha) {
		t.Fatalf("BundleSHA = %q, want %q", ev.BundleSHA, hexSHA(sha))
	}
	if ev.Tenant != "acme" || ev.Role != "finance_agent" {
		t.Fatalf("identity tuple mismatch: %+v", ev)
	}
	if ev.CompletedAt.IsZero() {
		t.Fatalf("CompletedAt must be populated")
	}
}
