package policy

import (
	"context"
	"testing"
	"time"
)

const cacheTestPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
`

func newCacheTestEngine(t *testing.T, cache DecisionCache) *Engine {
	t.Helper()
	pol := mustParse(t, cacheTestPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(cacheTestPolicyYAML), "v1")
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	opts := []EngineOption{
		WithCELEnv(env),
		WithEngineClock(clk),
	}
	if cache != nil {
		opts = append(opts, WithDecisionCache(cache))
	}
	eng, err := NewEngine(bundle, opts...)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	return eng
}

func cacheTestOp() Operation {
	return Operation{Verb: VerbRead, Source: "bigquery_prod", Table: "accounts"}
}

func cacheTestCaller() Caller {
	return Caller{AgentID: "agent-1", Role: "finance_agent", TenantID: "acme"}
}

func TestCache_HitReturnsSameDecision(t *testing.T) {
	cache := NewMemoryDecisionCache()
	eng := newCacheTestEngine(t, cache)
	op := cacheTestOp()
	caller := cacheTestCaller()

	first, err := eng.Evaluate(context.Background(), op, caller)
	if err != nil {
		t.Fatalf("first eval: %v", err)
	}
	second, err := eng.Evaluate(context.Background(), op, caller)
	if err != nil {
		t.Fatalf("second eval: %v", err)
	}
	if first.Outcome != second.Outcome {
		t.Fatalf("Outcome differs: first=%v second=%v", first.Outcome, second.Outcome)
	}
	if first.PolicySHA != second.PolicySHA {
		t.Fatalf("PolicySHA differs: %s vs %s", first.PolicySHA, second.PolicySHA)
	}
	if first.PolicyVersion != second.PolicyVersion {
		t.Fatalf("PolicyVersion differs: %s vs %s", first.PolicyVersion, second.PolicyVersion)
	}
	if first.Reason != second.Reason {
		t.Fatalf("Reason differs: %v vs %v", first.Reason, second.Reason)
	}
}

func TestCache_MissThenStore(t *testing.T) {
	cache := NewMemoryDecisionCache()
	eng := newCacheTestEngine(t, cache)
	op := cacheTestOp()
	caller := cacheTestCaller()

	key := op.ShapeHash() + "|" + caller.TenantID + "|" + caller.Role + "|v1"
	if _, ok := cache.Get(key); ok {
		t.Fatalf("cache unexpectedly populated before eval")
	}

	if _, err := eng.Evaluate(context.Background(), op, caller); err != nil {
		t.Fatalf("eval: %v", err)
	}
	if _, ok := cache.Get(key); !ok {
		t.Fatalf("cache miss after eval; expected entry at key %q", key)
	}
}

func TestCache_InvalidatedOnBundleSwap(t *testing.T) {
	cache := NewMemoryDecisionCache()
	eng := newCacheTestEngine(t, cache)
	op := cacheTestOp()
	caller := cacheTestCaller()

	if _, err := eng.Evaluate(context.Background(), op, caller); err != nil {
		t.Fatalf("eval: %v", err)
	}
	key := op.ShapeHash() + "|" + caller.TenantID + "|" + caller.Role + "|v1"
	if _, ok := cache.Get(key); !ok {
		t.Fatalf("cache miss after first eval; expected entry")
	}

	pol2 := mustParse(t, cacheTestPolicyYAML).AssignRuleIDs()
	bundle2 := NewBundleFromPolicy("acme", pol2, []byte(cacheTestPolicyYAML), "v2")
	if err := eng.Swap(bundle2); err != nil {
		t.Fatalf("Swap: %v", err)
	}

	if _, ok := cache.Get(key); ok {
		t.Fatalf("cache entry at %q must be cleared on Swap", key)
	}
}

func TestCache_InvalidatedOnSchemaChange(t *testing.T) {
	cache := NewMemoryDecisionCache()
	cache.Put("k1", Decision{Outcome: OutcomeAllow})
	cache.Put("k2", Decision{Outcome: OutcomeDeny})
	if _, ok := cache.Get("k1"); !ok {
		t.Fatalf("expected k1 present before InvalidateAll")
	}
	cache.InvalidateAll()
	if _, ok := cache.Get("k1"); ok {
		t.Fatalf("expected k1 cleared after InvalidateAll")
	}
	if _, ok := cache.Get("k2"); ok {
		t.Fatalf("expected k2 cleared after InvalidateAll")
	}
}

func TestCache_OptInByDefault_Off(t *testing.T) {
	eng := newCacheTestEngine(t, nil)
	op := cacheTestOp()
	caller := cacheTestCaller()

	if _, err := eng.Evaluate(context.Background(), op, caller); err != nil {
		t.Fatalf("eval1: %v", err)
	}
	pol2 := mustParse(t, cacheTestPolicyYAML).AssignRuleIDs()
	bundle2 := NewBundleFromPolicy("acme", pol2, []byte(cacheTestPolicyYAML), "v2")
	if err := eng.Swap(bundle2); err != nil {
		t.Fatalf("Swap with nil cache must not error: %v", err)
	}
	if _, err := eng.Evaluate(context.Background(), op, caller); err != nil {
		t.Fatalf("eval2: %v", err)
	}
}

func TestCache_KeyIncludesOpShapeAndCallerRoleAndPolicyVersion(t *testing.T) {
	cache := NewMemoryDecisionCache()
	eng := newCacheTestEngine(t, cache)

	op1 := cacheTestOp()
	caller1 := cacheTestCaller()
	if _, err := eng.Evaluate(context.Background(), op1, caller1); err != nil {
		t.Fatalf("baseline eval: %v", err)
	}

	op2 := cacheTestOp()
	op2.Table = "other_table"
	key2 := op2.ShapeHash() + "|" + caller1.TenantID + "|" + caller1.Role + "|v1"
	if _, ok := cache.Get(key2); ok {
		t.Fatalf("cache wrongly populated for op2 shape; key=%q", key2)
	}

	caller3 := caller1
	caller3.Role = "other_role"
	key3 := op1.ShapeHash() + "|" + caller3.TenantID + "|" + caller3.Role + "|v1"
	if _, ok := cache.Get(key3); ok {
		t.Fatalf("cache wrongly populated for different role; key=%q", key3)
	}

	pol2 := mustParse(t, cacheTestPolicyYAML).AssignRuleIDs()
	bundle2 := NewBundleFromPolicy("acme", pol2, []byte(cacheTestPolicyYAML), "v2")
	if err := eng.Swap(bundle2); err != nil {
		t.Fatalf("Swap: %v", err)
	}
	if _, err := eng.Evaluate(context.Background(), op1, caller1); err != nil {
		t.Fatalf("eval after swap: %v", err)
	}
	keyV1 := op1.ShapeHash() + "|" + caller1.TenantID + "|" + caller1.Role + "|v1"
	if _, ok := cache.Get(keyV1); ok {
		t.Fatalf("v1 cache entry should not exist after Swap; key=%q", keyV1)
	}
	keyV2 := op1.ShapeHash() + "|" + caller1.TenantID + "|" + caller1.Role + "|v2"
	if _, ok := cache.Get(keyV2); !ok {
		t.Fatalf("v2 cache entry should exist after eval; key=%q", keyV2)
	}
}
