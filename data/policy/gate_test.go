package policy

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const gateAllowPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
`

const gateDenyPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    deny:
      - source: bigquery_prod
        reason: blocked
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
`

const gateRateLimitPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    rate_limits:
      reads_per_min: 1
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
`

const gateApprovalPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            approval_required:
              - op.verb == "read"
`

const gateConstraintTimeoutPolicyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            constraints:
              - op.verb == "read"
`

type stubGateApproval struct{ id string }

func (s *stubGateApproval) RequestApproval(_ context.Context, _ Operation, _ Caller, _ []string) (string, *Resolution, error) {
	return s.id, nil, nil
}

type gateAuditCounter struct {
	mu sync.Mutex
	n  int
}

func (g *gateAuditCounter) OnDecision(_ context.Context, _ PolicyDecisionEvent) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.n++
	return nil
}

func (g *gateAuditCounter) count() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.n
}

type captureOpSink struct {
	mu sync.Mutex
	op Operation
}

func (c *captureOpSink) OnDecision(_ context.Context, ev PolicyDecisionEvent) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.op = ev.Op
	return nil
}

func (c *captureOpSink) load() Operation {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.op
}

func gateServiceWithEngine(t *testing.T, yaml string, opts ...EngineOption) *Service {
	t.Helper()
	pol := mustParse(t, yaml).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(yaml), "v1")
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	all := append([]EngineOption{WithCELEnv(env), WithEngineClock(clk)}, opts...)
	eng, err := NewEngine(bundle, all...)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	pub, _, _ := ed25519.GenerateKey(rand.Reader)
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	bridge := NewApprovalBridge(nopConsole{}, clk)
	auditor := NewAuditor(&captureSink{}, nil, nil, nil, clk)
	svc, err := NewService(
		WithServiceEngine(eng),
		WithServiceKeyRegistry(reg),
		WithServiceActiveKey("op-1"),
		WithServiceApprovals(bridge),
		WithServiceAuditor(auditor),
		WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return svc
}

func TestGate_Allow_PassesThrough(t *testing.T) {
	svc := gateServiceWithEngine(t, gateAllowPolicyYAML)
	g := NewGate(svc)
	res := g.Check(context.Background(), AdapterRequest{Op: defaultOp(), Caller: defaultCaller()})
	if !res.Allow {
		t.Fatalf("Allow = %v, want true", res.Allow)
	}
	if res.Err != nil {
		t.Fatalf("Err = %v, want nil", res.Err)
	}
	if res.Decision.Outcome != OutcomeAllow {
		t.Fatalf("Decision.Outcome = %v, want OutcomeAllow", res.Decision.Outcome)
	}
}

func TestGate_Deny_ReturnsPermissionDeniedError(t *testing.T) {
	svc := gateServiceWithEngine(t, gateDenyPolicyYAML)
	g := NewGate(svc)
	res := g.Check(context.Background(), AdapterRequest{Op: defaultOp(), Caller: defaultCaller()})
	if res.Allow {
		t.Fatal("Allow = true, want false on DENY")
	}
	if res.Err == nil {
		t.Fatal("Err == nil, want *core.Error")
	}
	if res.Err.Code != core.PERMISSION_DENIED {
		t.Fatalf("Err.Code = %v, want PERMISSION_DENIED", res.Err.Code)
	}
}

func TestGate_RateLimited_ReturnsRateLimitedError_WithRetryAfter(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := NewRateLimiter(WithRateLimiterClock(clk))
	svc := gateServiceWithEngine(t, gateRateLimitPolicyYAML, WithRateLimiter(rl), WithEngineClock(clk))
	g := NewGate(svc)
	first := g.Check(context.Background(), AdapterRequest{Op: defaultOp(), Caller: defaultCaller()})
	if !first.Allow {
		t.Fatalf("first call: Allow = %v, want true", first.Allow)
	}
	res := g.Check(context.Background(), AdapterRequest{Op: defaultOp(), Caller: defaultCaller()})
	if res.Allow {
		t.Fatal("second call: Allow = true, want false")
	}
	if res.Err == nil {
		t.Fatal("Err == nil, want *core.Error")
	}
	if res.Err.Code != core.RATE_LIMITED {
		t.Fatalf("Err.Code = %v, want RATE_LIMITED", res.Err.Code)
	}
	if res.Decision.RetryAfter <= 0 {
		t.Fatalf("Decision.RetryAfter = %v, want > 0", res.Decision.RetryAfter)
	}
}

func TestGate_ApprovalRequired_BlocksUntilDecide(t *testing.T) {
	bridge := &stubGateApproval{id: "appr_test"}
	svc := gateServiceWithEngine(t, gateApprovalPolicyYAML, WithApprovalBridge(bridge))
	g := NewGate(svc)
	res := g.Check(context.Background(), AdapterRequest{Op: defaultOp(), Caller: defaultCaller()})
	if res.Allow {
		t.Fatal("Allow = true, want false on APPROVAL_REQUIRED")
	}
	if res.Err == nil || res.Err.Code != core.APPROVAL_REQUIRED {
		t.Fatalf("Err = %v, want APPROVAL_REQUIRED", res.Err)
	}
	if res.Decision.ApprovalID != "appr_test" {
		t.Fatalf("Decision.ApprovalID = %q, want appr_test", res.Decision.ApprovalID)
	}
	if !strings.Contains(res.Err.Error(), "appr_test") {
		t.Fatalf("Err.Error() = %q, want it to include the ApprovalID", res.Err.Error())
	}
}

func TestGate_PolicyTimeout_ReturnsPolicyTimeoutError(t *testing.T) {
	env, err := NewCELEnvironment(WithCELTimeout(1 * time.Nanosecond))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	pol := mustParse(t, gateConstraintTimeoutPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(gateConstraintTimeoutPolicyYAML), "v1")
	eng, err := NewEngine(bundle, WithCELEnv(env))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	pub, _, _ := ed25519.GenerateKey(rand.Reader)
	reg := NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc, err := NewService(
		WithServiceEngine(eng),
		WithServiceKeyRegistry(reg),
		WithServiceActiveKey("op-1"),
		WithServiceApprovals(NewApprovalBridge(nopConsole{}, clk)),
		WithServiceAuditor(NewAuditor(&captureSink{}, nil, nil, nil, clk)),
		WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	g := NewGate(svc)
	res := g.Check(context.Background(), AdapterRequest{Op: defaultOp(), Caller: defaultCaller()})
	if res.Allow {
		t.Fatal("Allow = true, want false on CEL timeout")
	}
	if res.Err == nil {
		t.Fatal("Err == nil, want *core.Error")
	}
	if res.Err.Code != core.POLICY_TIMEOUT {
		t.Fatalf("Err.Code = %v, want POLICY_TIMEOUT", res.Err.Code)
	}
}

func TestGate_RecordsAuditOnEveryDecision(t *testing.T) {
	sink := &gateAuditCounter{}
	svc := gateServiceWithEngine(t, gateAllowPolicyYAML, WithAuditSink(sink))
	g := NewGate(svc)
	for i := 0; i < 4; i++ {
		_ = g.Check(context.Background(), AdapterRequest{Op: defaultOp(), Caller: defaultCaller()})
	}
	if got := sink.count(); got != 4 {
		t.Fatalf("audit count = %d, want 4", got)
	}
}

func TestGate_OperationShapePassedThrough_FromAdapter(t *testing.T) {
	sink := &captureOpSink{}
	svc := gateServiceWithEngine(t, gateAllowPolicyYAML, WithAuditSink(sink))
	g := NewGate(svc)
	op := Operation{
		Verb:    VerbRead,
		Source:  "bigquery_prod",
		Schema:  "public",
		Table:   "accounts",
		Columns: []string{"id", "name", "ssn"},
		Filters: map[string]string{"tenant_id": "acme"},
	}
	res := g.Check(context.Background(), AdapterRequest{Op: op, Caller: defaultCaller()})
	if res.Err != nil {
		t.Fatalf("Err = %v, want nil", res.Err)
	}
	got := sink.load()
	if got.Verb != op.Verb || got.Source != op.Source || got.Schema != op.Schema || got.Table != op.Table {
		t.Fatalf("shape mismatch: got %+v want %+v", got, op)
	}
	if len(got.Columns) != len(op.Columns) {
		t.Fatalf("Columns len mismatch: got %d want %d", len(got.Columns), len(op.Columns))
	}
	if got.Filters["tenant_id"] != "acme" {
		t.Fatalf("Filters[tenant_id] = %q, want acme", got.Filters["tenant_id"])
	}
}

var _ error = ErrUnsignedPolicy
var _ error = errors.New("guard")
