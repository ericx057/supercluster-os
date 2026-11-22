package policy

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"testing"
	"time"
)

const rateLimitedPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    rate_limits:
      reads_per_min: 2
    sources:
      pg_prod:
        operations:
          - verb: read
            tables: [accounts]
`

func serviceWithPolicy(t *testing.T, yaml, tenant, role string, clk *FakeClock) *Service {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	svc, err := NewService(
		WithServiceKeyRegistry(reg),
		WithServiceActiveKey("op-1"),
		WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	canon, err := Canonicalise([]byte(yaml))
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	if _, err := svc.Publish(context.Background(), canon, Sign(canon, priv),
		"op-1", tenant, role, "v1", "test@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	return svc
}

func TestService_EnforcesPolicyRateLimits(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 8, 13, 12, 0, 0, 0, time.UTC))
	svc := serviceWithPolicy(t, rateLimitedPolicyYAML, "acme", "finance_agent", clk)

	op := Operation{Verb: VerbRead, Source: "pg_prod", Table: "accounts"}
	caller := Caller{TenantID: "acme", Role: "finance_agent", AgentID: "a1"}
	ctx := context.Background()

	for i := 0; i < 2; i++ {
		d, err := svc.Evaluate(ctx, op, caller)
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if d.Outcome != OutcomeAllow && d.Outcome != OutcomeAllowWithRedaction {
			t.Fatalf("read %d: outcome=%v, want an allow inside the budget", i, d.Outcome)
		}
	}

	d, err := svc.Evaluate(ctx, op, caller)
	if err != nil {
		t.Fatalf("read 3: %v", err)
	}
	if d.Outcome != OutcomeRateLimited {
		t.Fatalf("read 3: outcome=%v, want OutcomeRateLimited — reads_per_min is not enforced", d.Outcome)
	}
	if d.RetryAfter <= 0 {
		t.Errorf("RetryAfter = %v, want a positive hint the caller can act on", d.RetryAfter)
	}

	clk.Advance(time.Minute)
	if d, err := svc.Evaluate(ctx, op, caller); err != nil {
		t.Fatalf("after refill: %v", err)
	} else if d.Outcome == OutcomeRateLimited {
		t.Error("the bucket never refilled; a rate limit that does not recover is an outage")
	}
}

func TestService_NoRateLimitsDeclaredIsUnlimited(t *testing.T) {
	const yaml = `
schema_version: 1
agents:
  finance_agent:
    sources:
      pg_prod:
        operations:
          - verb: read
            tables: [accounts]
`
	clk := NewFakeClock(time.Date(2026, 8, 13, 12, 0, 0, 0, time.UTC))
	svc := serviceWithPolicy(t, yaml, "acme", "finance_agent", clk)

	op := Operation{Verb: VerbRead, Source: "pg_prod", Table: "accounts"}
	caller := Caller{TenantID: "acme", Role: "finance_agent", AgentID: "a1"}
	for i := 0; i < 50; i++ {
		d, err := svc.Evaluate(context.Background(), op, caller)
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if d.Outcome == OutcomeRateLimited {
			t.Fatalf("read %d was rate limited under a policy declaring no limits", i)
		}
	}
}

func TestService_RateLimitBudgetsAreScopedPerRole(t *testing.T) {
	const twoRoles = `
schema_version: 1
agents:
  finance_agent:
    rate_limits:
      reads_per_min: 1
    sources:
      pg_prod:
        operations:
          - verb: read
            tables: [accounts]
  ops_agent:
    rate_limits:
      reads_per_min: 1
    sources:
      pg_prod:
        operations:
          - verb: read
            tables: [accounts]
`
	clk := NewFakeClock(time.Date(2026, 8, 13, 12, 0, 0, 0, time.UTC))
	svc := serviceWithPolicy(t, twoRoles, "acme", "finance_agent", clk)
	op := Operation{Verb: VerbRead, Source: "pg_prod", Table: "accounts"}
	ctx := context.Background()

	fin := Caller{TenantID: "acme", Role: "finance_agent", AgentID: "a1"}
	if d, _ := svc.Evaluate(ctx, op, fin); d.Outcome == OutcomeRateLimited {
		t.Fatal("finance_agent's first read was rate limited")
	}
	if d, _ := svc.Evaluate(ctx, op, fin); d.Outcome != OutcomeRateLimited {
		t.Fatalf("finance_agent's second read: outcome=%v, want rate limited", d.Outcome)
	}

	ops := Caller{TenantID: "acme", Role: "ops_agent", AgentID: "a2"}
	if d, _ := svc.Evaluate(ctx, op, ops); d.Outcome == OutcomeRateLimited {
		t.Fatal("ops_agent was rate limited by finance_agent's spending; budgets must be per role")
	}
}
