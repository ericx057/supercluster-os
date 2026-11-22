package policy

import (
	"context"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

var grantTestNow = time.Date(2026, 8, 20, 12, 0, 0, 0, time.UTC)

func grantPolicy(grantSource string, grantTables []string, expires time.Time) Policy {
	grantRule := OperationRule{
		Verb:           VerbRead,
		GrantID:        "bg-1",
		GrantExpiresAt: expires,
	}
	if len(grantTables) == 0 {
		grantRule.Wildcard = true
	} else {
		grantRule.Tables = grantTables
	}
	sources := map[string]SourcePolicy{
		"warehouse-us": {Operations: []OperationRule{
			{Verb: VerbRead, Tables: []string{"orders"}},
		}},
	}
	if existing, ok := sources[grantSource]; ok {
		existing.Operations = append(existing.Operations, grantRule)
		sources[grantSource] = existing
	} else {
		sources[grantSource] = SourcePolicy{Operations: []OperationRule{grantRule}}
	}
	return Policy{
		SchemaVersion: SupportedSchemaVersion,
		Agents:        map[string]AgentPolicy{"analyst": {Sources: sources}},
	}
}

func grantEngine(t *testing.T, p Policy, now time.Time) *Engine {
	t.Helper()
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	bundle := NewBundleFromPolicy("acme", p, []byte("grant-test"), "v1")
	bundle.Role = "analyst"
	eng, err := NewEngine(bundle, WithCELEnv(env), WithEngineClock(NewFakeClock(now)))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	return eng
}

func grantCaller() Caller {
	return Caller{AgentID: "agent-1", Role: "analyst", TenantID: "acme"}
}

func TestGrantRule_WidensWhileActive(t *testing.T) {
	eng := grantEngine(t, grantPolicy("pii-vault", nil, grantTestNow.Add(time.Hour)), grantTestNow)
	d, err := eng.Evaluate(context.Background(),
		Operation{Verb: VerbRead, Source: "pii-vault", Table: "ssn"}, grantCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeAllow {
		t.Fatalf("Outcome = %v (reason %v), want OutcomeAllow -- an active grant must widen", d.Outcome, d.Reason)
	}
}

func TestGrantRule_ExpiredStopsWidening(t *testing.T) {
	eng := grantEngine(t, grantPolicy("pii-vault", nil, grantTestNow.Add(-time.Minute)), grantTestNow)
	d, err := eng.Evaluate(context.Background(),
		Operation{Verb: VerbRead, Source: "pii-vault", Table: "ssn"}, grantCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeDeny {
		t.Fatalf("Outcome = %v, want OutcomeDeny -- an expired grant must not widen", d.Outcome)
	}
	if d.Reason != ReasonOutOfScope {
		t.Fatalf("Reason = %v, want %v -- an expired grant must leave the ORDINARY denial, "+
			"not a denial of its own", d.Reason, ReasonOutOfScope)
	}
}

func TestGrantRule_ExpiredDoesNotDenyOrdinaryReads(t *testing.T) {
	p := grantPolicy("warehouse-us", nil, grantTestNow.Add(-time.Minute))
	eng := grantEngine(t, p, grantTestNow)
	d, err := eng.Evaluate(context.Background(),
		Operation{Verb: VerbRead, Source: "warehouse-us", Table: "orders"}, grantCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeAllow {
		t.Fatalf("Outcome = %v (reason %v), want OutcomeAllow -- an EXPIRED grant must be inert, "+
			"never a new denial over what the operator policy already allowed", d.Outcome, d.Reason)
	}
}

func TestGrantRule_DenyBeatsGrant(t *testing.T) {
	p := grantPolicy("pii-vault", nil, grantTestNow.Add(time.Hour))
	ap := p.Agents["analyst"]
	ap.Deny = []DenyRule{{Source: "pii-vault", Reason: "floor"}}
	p.Agents["analyst"] = ap

	eng := grantEngine(t, p, grantTestNow)
	d, err := eng.Evaluate(context.Background(),
		Operation{Verb: VerbRead, Source: "pii-vault", Table: "ssn"}, grantCaller())
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeDeny {
		t.Fatalf("Outcome = %v, want OutcomeDeny -- a grant must never cross a deny", d.Outcome)
	}
}

func TestResultCacheScope_LiveGrantIsUncacheable(t *testing.T) {
	p := grantPolicy("pii-vault", nil, grantTestNow.Add(time.Hour))
	if got := p.ResultCacheScope(); got.Cacheable {
		t.Fatal("ResultCacheScope.Cacheable = true, want false -- a read widened by a grant " +
			"must not be cached past the grant")
	}
	plain := Policy{
		SchemaVersion: SupportedSchemaVersion,
		Agents: map[string]AgentPolicy{"analyst": {Sources: map[string]SourcePolicy{
			"warehouse-us": {Operations: []OperationRule{{Verb: VerbRead, Wildcard: true}}},
		}}},
	}
	if got := plain.ResultCacheScope(); !got.Cacheable {
		t.Fatal("ResultCacheScope.Cacheable = false for a grant-free policy, want true")
	}
}

func TestDecision_GrantIDAttribution(t *testing.T) {
	p := grantPolicy("pii-vault", nil, grantTestNow.Add(time.Hour))
	eng := grantEngine(t, p, grantTestNow)

	widened, err := eng.Evaluate(context.Background(),
		Operation{Verb: VerbRead, Source: "pii-vault", Table: "ssn"}, grantCaller())
	if err != nil {
		t.Fatalf("Evaluate widened: %v", err)
	}
	if widened.GrantID != "bg-1" {
		t.Fatalf("GrantID = %q, want %q on the read the grant widened", widened.GrantID, "bg-1")
	}

	ordinary, err := eng.Evaluate(context.Background(),
		Operation{Verb: VerbRead, Source: "warehouse-us", Table: "orders"}, grantCaller())
	if err != nil {
		t.Fatalf("Evaluate ordinary: %v", err)
	}
	if ordinary.GrantID != "" {
		t.Fatalf("GrantID = %q on a read ordinary policy allowed, want empty -- "+
			"a grant must not be credited with access it did not give", ordinary.GrantID)
	}
}

func TestGrantRule_SurvivesYAMLRoundTrip(t *testing.T) {
	expires := grantTestNow.Add(time.Hour)
	p := grantPolicy("pii-vault", nil, expires)

	raw, err := yaml.Marshal(p)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	got, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse: %v\n%s", err, raw)
	}
	var found bool
	for _, op := range got.Agents["analyst"].Sources["pii-vault"].Operations {
		if op.GrantID == "" {
			continue
		}
		found = true
		if op.GrantID != "bg-1" {
			t.Fatalf("GrantID = %q after round trip, want bg-1", op.GrantID)
		}
		if !op.GrantExpiresAt.Equal(expires) {
			t.Fatalf("GrantExpiresAt = %v after round trip, want %v", op.GrantExpiresAt, expires)
		}
	}
	if !found {
		t.Fatalf("grant rule lost in the YAML round trip -- it would never reach the engine:\n%s", raw)
	}
}

func TestGrantRule_ParseRefusesGrantWithoutExpiry(t *testing.T) {
	const yamlSrc = `
schema_version: 1
agents:
  analyst:
    sources:
      pii-vault:
        operations:
          - verb: read
            tables: "*"
            grant_id: forged
`
	if _, err := Parse([]byte(yamlSrc)); err == nil {
		t.Fatal("Parse accepted a grant rule with no expiry -- that is a permanent elevation " +
			"authored outside the two-person workflow")
	}
}

func TestGrantRule_AgentScopedGrantAppliesToNamedAgentOnly(t *testing.T) {
	p := grantPolicy("pii-vault", nil, grantTestNow.Add(time.Hour))
	sp := p.Agents["analyst"].Sources["pii-vault"]
	sp.Operations[0].GrantAgentID = "agent-1"
	p.Agents["analyst"].Sources["pii-vault"] = sp
	eng := grantEngine(t, p, grantTestNow)

	op := Operation{Verb: VerbRead, Source: "pii-vault", Table: "ssn"}

	named, err := eng.Evaluate(context.Background(), op, grantCaller())
	if err != nil {
		t.Fatalf("Evaluate named: %v", err)
	}
	if named.Outcome != OutcomeAllow {
		t.Fatalf("Outcome = %v for the named agent, want OutcomeAllow", named.Outcome)
	}

	other := grantCaller()
	other.AgentID = "agent-2"
	d, err := eng.Evaluate(context.Background(), op, other)
	if err != nil {
		t.Fatalf("Evaluate other: %v", err)
	}
	if d.Outcome != OutcomeDeny || d.Reason != ReasonOutOfScope {
		t.Fatalf("Outcome = %v / %v for an agent the grant does not name, want Deny/%v -- "+
			"an agent-scoped grant must not elevate the whole role",
			d.Outcome, d.Reason, ReasonOutOfScope)
	}
}

func TestGrantRule_AgentScopedGrantDoesNotDenyOthersOrdinaryReads(t *testing.T) {
	p := grantPolicy("warehouse-us", nil, grantTestNow.Add(time.Hour))
	sp := p.Agents["analyst"].Sources["warehouse-us"]
	sp.Operations[len(sp.Operations)-1].GrantAgentID = "agent-1"
	p.Agents["analyst"].Sources["warehouse-us"] = sp
	eng := grantEngine(t, p, grantTestNow)

	other := grantCaller()
	other.AgentID = "agent-2"
	d, err := eng.Evaluate(context.Background(),
		Operation{Verb: VerbRead, Source: "warehouse-us", Table: "orders"}, other)
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if d.Outcome != OutcomeAllow {
		t.Fatalf("Outcome = %v (reason %v), want OutcomeAllow -- another agent's grant "+
			"must not remove access the operator policy already gave this one", d.Outcome, d.Reason)
	}
}
