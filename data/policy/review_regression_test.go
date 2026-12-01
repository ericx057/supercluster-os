package policy

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"strings"
	"testing"
	"time"
)

type reviewTagResolver map[string]string

func (r reviewTagResolver) Tag(schema, table, column string) string {
	return r[schema+"."+table+"."+column]
}

func TestTwoPersonSignoff_SHAMismatchAndExpiryRecovery(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	reg := NewInMemoryKeyRegistry()
	reg.Register("k1", pub)
	clk := NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	tags := reviewTagResolver{"public.users.ssn": RestrictedTag}

	svc, err := NewService(
		WithServiceKeyRegistry(reg),
		WithServiceTagResolver(tags),
		WithServiceClock(clk),
	)
	if err != nil {
		t.Fatal(err)
	}

	yamlA := []byte(`schema_version: 1
agents:
  analyst:
    sources:
      pg:
        operations:
          - verb: read
            schema: public
            tables: [users]
            columns:
              include: [id, ssn]
`)
	yamlB := []byte(`schema_version: 1
agents:
  analyst:
    sources:
      pg:
        operations:
          - verb: read
            schema: public
            tables: [users]
            columns:
              include: [id, ssn, email]
`)
	canonA, err := Canonicalise(yamlA)
	if err != nil {
		t.Fatal(err)
	}
	canonB, err := Canonicalise(yamlB)
	if err != nil {
		t.Fatal(err)
	}
	sigA := Sign(canonA, priv)
	sigB := Sign(canonB, priv)

	if _, err := svc.PublishAs(context.Background(), canonA, sigA, "k1", "acme", "analyst", "v1", "op-1"); !errors.Is(err, ErrPendingSignoff) {
		t.Fatalf("first sign err = %v, want ErrPendingSignoff", err)
	}

	if _, err := svc.PublishAs(context.Background(), canonB, sigB, "k1", "acme", "analyst", "v2", "op-2"); err == nil || !strings.Contains(err.Error(), "bundle SHA mismatch") {
		t.Fatalf("mismatched second sign err = %v, want bundle SHA mismatch", err)
	}

	clk.Advance(SignoffExpiry + time.Minute)
	if _, err := svc.PublishAs(context.Background(), canonB, sigB, "k1", "acme", "analyst", "v2", "op-2"); !errors.Is(err, ErrPendingSignoff) {
		t.Fatalf("post-expiry sign err = %v, want ErrPendingSignoff", err)
	}

	if _, err := svc.PublishAs(context.Background(), canonB, sigB, "k1", "acme", "analyst", "v2", "op-3"); err != nil {
		t.Fatalf("matching second sign after expiry failed: %v", err)
	}
}

func TestResolveActiveDirectives_RespectsDenyAndExpiredGrant(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := NewFakeClock(now)
	pol := Policy{
		Agents: map[string]AgentPolicy{
			"analyst": {
				Sources: map[string]SourcePolicy{
					"pg": {
						Operations: []OperationRule{
							{
								Verb:           VerbRead,
								Tables:         []string{"secret"},
								GrantID:        "g-expired",
								GrantExpiresAt: now.Add(-time.Minute),
							},
						},
					},
					"blocked_src": {
						Operations: []OperationRule{
							{
								Verb:   VerbRead,
								Tables: []string{"blocked"},
							},
						},
					},
				},
				Deny: []DenyRule{{Source: "blocked_src", Reason: "denied"}},
			},
		},
	}
	b := NewBundleFromPolicy("acme", pol, []byte("raw"), "v1")
	svc, err := NewService(WithServiceKeyRegistry(NewInMemoryKeyRegistry()), WithServiceClock(clk))
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.activate(context.Background(), b); err != nil {
		t.Fatal(err)
	}
	caller := Caller{TenantID: "acme", Role: "analyst", AgentID: "agent-1"}

	if _, ok, err := ResolveActiveDirectives(svc, caller, Operation{Verb: VerbRead, Source: "pg", Table: "secret"}); err != nil || ok {
		t.Fatalf("expired grant resolved ok=%v err=%v, want ok=false", ok, err)
	}
	if _, ok, err := ResolveActiveDirectives(svc, caller, Operation{Verb: VerbRead, Source: "blocked_src", Table: "blocked"}); err != nil || ok {
		t.Fatalf("denied source resolved ok=%v err=%v, want ok=false", ok, err)
	}
}

func TestEngine_AgentScopedGrantDenyDoesNotPoisonCache(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := NewFakeClock(now)
	pol := Policy{
		Agents: map[string]AgentPolicy{
			"analyst": {
				Sources: map[string]SourcePolicy{
					"pg": {
						Operations: []OperationRule{
							{
								Verb:           VerbRead,
								Tables:         []string{"sensitive"},
								GrantID:        "g-1",
								GrantExpiresAt: now.Add(time.Hour),
								GrantAgentID:   "agent-a",
							},
						},
					},
				},
			},
		},
	}
	b := NewBundleFromPolicy("acme", pol, []byte("raw"), "v1")
	eng, err := NewEngine(b, WithDecisionCache(NewMemoryDecisionCache()), WithEngineClock(clk))
	if err != nil {
		t.Fatal(err)
	}
	op := Operation{Verb: VerbRead, Source: "pg", Table: "sensitive"}

	dB, err := eng.Evaluate(context.Background(), op, Caller{TenantID: "acme", Role: "analyst", AgentID: "agent-b"})
	if err != nil || dB.Outcome != OutcomeDeny {
		t.Fatalf("agent-b decision = %v err=%v, want DENY", dB.Outcome, err)
	}
	dA, err := eng.Evaluate(context.Background(), op, Caller{TenantID: "acme", Role: "analyst", AgentID: "agent-a"})
	if err != nil || dA.Outcome != OutcomeAllow {
		t.Fatalf("agent-a decision = %v err=%v, want ALLOW (cache poisoned)", dA.Outcome, err)
	}
}

func TestCanonicalise_RejectsYAMLAliasBomb(t *testing.T) {
	bomb := []byte(`schema_version: 1
a: &a [x, x, x, x, x, x, x, x, x, x]
b: &b [*a, *a, *a, *a, *a, *a, *a, *a, *a, *a]
c: &c [*b, *b, *b, *b, *b, *b, *b, *b, *b, *b]
d: &d [*c, *c, *c, *c, *c, *c, *c, *c, *c, *c]
e: [*d, *d, *d, *d, *d, *d, *d, *d, *d, *d]
`)
	if _, err := Canonicalise(bomb); !errors.Is(err, ErrBundleStructureLimit) {
		t.Fatalf("alias bomb err = %v, want ErrBundleStructureLimit", err)
	}
}

func TestParse_RejectsGrantAgentIDWithoutGrantID(t *testing.T) {
	raw := []byte(`schema_version: 1
agents:
  analyst:
    sources:
      pg:
        operations:
          - verb: read
            tables: [users]
            grant_agent_id: agent-1
`)
	if _, err := Parse(raw); err == nil {
		t.Fatal("expected parse error for grant_agent_id without grant_id")
	}
}

type reviewSchemaCatalog struct{}

func (reviewSchemaCatalog) Tables(_ string) []string { return []string{"orders"} }
func (reviewSchemaCatalog) ColumnType(_, _, _ string) (string, bool) {
	return "integer", true
}

func TestValidate_BrokenMultiClauseConstraintFailsCELCompile(t *testing.T) {
	raw := []byte(`schema_version: 1
agents:
  analyst:
    sources:
      pg:
        operations:
          - verb: read
            tables: [orders]
            constraints:
              - "amount < 100 && broken((("
`)
	pol, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	celEnv, err := NewCELEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	issues := Validate(raw, pol, reviewSchemaCatalog{}, celEnv)
	found := false
	for _, iss := range issues {
		if iss.Level == LevelError && strings.Contains(iss.Message, "CEL compile error") {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected CEL compile error for broken multi-clause constraint, got %+v", issues)
	}
}

func TestDriftAndFailCloseHooks_NoSelfDeadlock(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	var dm *DriftMonitor
	calledDrift := false
	dm = NewDriftMonitor("acme", clk, func(_ DriftAlert) {
		_ = dm.Snapshot()
		calledDrift = true
	})
	dm.Observe("r1", [32]byte{1})
	dm.Observe("r2", [32]byte{2})
	clk.Advance(2 * time.Minute)
	dm.Tick()
	if !calledDrift {
		t.Fatal("expected drift hook to fire")
	}

	var gate *FailCloseGate
	calledGate := false
	gate = NewFailCloseGate(clk, func(_ string, _ [32]byte, _ time.Duration) {
		_ = gate.Reason()
		calledGate = true
	})
	gate.ObserveLocal([32]byte{1})
	gate.ObserveLatest([32]byte{2})
	clk.Advance(2 * time.Minute)
	if gate.ShouldServe() {
		t.Fatal("expected fail-close gate to stop serving")
	}
	if !calledGate {
		t.Fatal("expected fail-close hook to fire")
	}
}
