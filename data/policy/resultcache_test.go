package policy

import (
	"context"
	"reflect"
	"testing"
	"time"
)

func parseForScope(t *testing.T, yaml string) Policy {
	t.Helper()
	p, err := Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	return p
}

func TestResultCacheScope_PinsAgentIDBinding(t *testing.T) {
	p := parseForScope(t, `
schema_version: 1
agents:
  reader:
    sources:
      zendesk:
        operations:
          - verb: read
            tables: [tickets]
            row_filter: "row['cust_id'] == caller.agent_id"
`)
	got := p.ResultCacheScope()
	if !got.Cacheable {
		t.Error("a row_filter alone must not disable caching; it narrows the key instead")
	}
	if !reflect.DeepEqual(got.PinCallerAttrs, []string{"agent_id"}) {
		t.Errorf("PinCallerAttrs = %v, want [agent_id]", got.PinCallerAttrs)
	}
}

func TestResultCacheScope_KeyCoveredAttrsAreNotPinned(t *testing.T) {
	p := parseForScope(t, `
schema_version: 1
agents:
  reader:
    sources:
      zendesk:
        operations:
          - verb: read
            tables: [tickets]
            row_filter: "row['t'] == caller.tenant_id && row['r'] == caller.role"
          - verb: read
            tables: [comments]
            row_filter: "row['reg'] == caller.region"
`)
	got := p.ResultCacheScope()
	if len(got.PinCallerAttrs) != 0 {
		t.Errorf("PinCallerAttrs = %v, want none: all three are already fixed by the key", got.PinCallerAttrs)
	}
}

func TestResultCacheScope_ExpressionGatesDisableCaching(t *testing.T) {
	for name, yaml := range map[string]string{
		"constraints": `
schema_version: 1
agents:
  reader:
    sources:
      zendesk:
        operations:
          - verb: read
            tables: [tickets]
            constraints: ["caller.tenant_id == 'acme'"]
`,
		"approval_required": `
schema_version: 1
agents:
  reader:
    sources:
      zendesk:
        operations:
          - verb: read
            tables: [tickets]
            approval_required: ["caller.tenant_id == 'acme'"]
`,
	} {
		t.Run(name, func(t *testing.T) {
			if got := parseForScope(t, yaml).ResultCacheScope(); got.Cacheable {
				t.Errorf("%s left the read cacheable; a cache hit skips the gate entirely", name)
			}
		})
	}
}

func TestResultCacheScope_ScansEveryRoleAndDefaults(t *testing.T) {
	byOtherRole := parseForScope(t, `
schema_version: 1
agents:
  reader:
    sources:
      zendesk:
        operations:
          - verb: read
            tables: [tickets]
  auditor:
    sources:
      zendesk:
        operations:
          - verb: read
            tables: [tickets]
            row_filter: "row['cust_id'] == caller.agent_id"
`)
	if got := byOtherRole.ResultCacheScope(); len(got.PinCallerAttrs) != 1 {
		t.Errorf("a binding under another role was missed: %v", got.PinCallerAttrs)
	}

	byDefaults := parseForScope(t, `
schema_version: 1
agents:
  reader:
    sources:
      zendesk:
        operations:
          - verb: read
            tables: [tickets]
defaults:
  sources:
    zendesk:
      operations:
        - verb: read
          tables: [tickets]
          constraints: ["caller.tenant_id == 'acme'"]
`)
	if got := byDefaults.ResultCacheScope(); got.Cacheable {
		t.Error("a constraint in the defaults block was missed")
	}
}

func TestResultCacheScope_PlainPolicyIsUnconstrained(t *testing.T) {
	p := parseForScope(t, `
schema_version: 1
agents:
  reader:
    sources:
      zendesk:
        operations:
          - verb: read
            tables: [tickets]
`)
	got := p.ResultCacheScope()
	if !got.Cacheable || len(got.PinCallerAttrs) != 0 {
		t.Errorf("scope = %+v, want unconstrained", got)
	}
}

func TestDecisionCache_DoesNotBypassTheRateLimiter(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	pol := mustParse(t, rateLimitPolicyYAML).AssignRuleIDs()
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatalf("cel env: %v", err)
	}
	eng, err := NewEngine(
		NewBundleFromPolicy("acme", pol, []byte(rateLimitPolicyYAML), "v1"),
		WithCELEnv(env),
		WithRateLimiter(NewRateLimiter(WithRateLimiterClock(clk))),
		WithEngineClock(clk),
		WithDecisionCache(NewMemoryDecisionCache()),
	)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	var outcomes []Outcome
	for i := 0; i < 4; i++ {
		d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
		if err != nil {
			t.Fatalf("eval %d: %v", i, err)
		}
		outcomes = append(outcomes, d.Outcome)
	}
	for i, want := range []Outcome{OutcomeAllow, OutcomeAllow, OutcomeRateLimited, OutcomeRateLimited} {
		if outcomes[i] != want {
			t.Fatalf("eval %d outcome = %v, want %v (all four: %v) — a cached ALLOW spent no token",
				i, outcomes[i], want, outcomes)
		}
	}
}

func TestCollectCallerRefs(t *testing.T) {
	for expr, want := range map[string][]string{
		"row['a'] == caller.agent_id":                            {"agent_id"},
		"row['a'] == caller.agent_id || row['b'] == caller.role": {"agent_id", "role"},
		"row['a'] == 'caller'":                                   nil,
		"caller.":                                                nil,
		"caller.a caller.b caller.a":                             {"a", "b"},
	} {
		got := map[string]bool{}
		collectCallerRefs(expr, got)
		if len(got) != len(want) {
			t.Errorf("%q: got %v, want %v", expr, got, want)
			continue
		}
		for _, w := range want {
			if !got[w] {
				t.Errorf("%q: missing %q (got %v)", expr, w, got)
			}
		}
	}
}
