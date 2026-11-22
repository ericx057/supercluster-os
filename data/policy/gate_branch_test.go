package policy

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestGateBranch_NilGate_ReturnsInternalError(t *testing.T) {
	var g *Gate
	res := g.Check(context.Background(), AdapterRequest{Op: defaultOp(), Caller: defaultCaller()})
	if res.Err == nil {
		t.Fatal("Err == nil, want internal error")
	}
	if res.Err.Code != core.INTERNAL_ERROR {
		t.Fatalf("Err.Code = %v, want INTERNAL_ERROR", res.Err.Code)
	}
}

func TestGateBranch_NilService_ReturnsInternalError(t *testing.T) {
	g := NewGate(nil)
	res := g.Check(context.Background(), AdapterRequest{Op: defaultOp(), Caller: defaultCaller()})
	if res.Err == nil || res.Err.Code != core.INTERNAL_ERROR {
		t.Fatalf("Err = %v, want INTERNAL_ERROR", res.Err)
	}
}

func TestGateBranch_PlainEngineError_WrappedAsInternalError(t *testing.T) {
	bridge := &errBridge{err: errors.New("bridge down")}
	pol := mustParse(t, gateApprovalPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(gateApprovalPolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(bundle, WithCELEnv(env), WithApprovalBridge(bridge))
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
	if res.Err == nil {
		t.Fatal("Err == nil, want INTERNAL_ERROR")
	}
	if res.Err.Code != core.INTERNAL_ERROR {
		t.Fatalf("Err.Code = %v, want INTERNAL_ERROR", res.Err.Code)
	}
}

func TestGateBranch_CoreErrorEngine_PassedThrough(t *testing.T) {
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
		t.Fatal("Allow = true, want false on POLICY_TIMEOUT")
	}
	if res.Err == nil || res.Err.Code != core.POLICY_TIMEOUT {
		t.Fatalf("Err = %v, want POLICY_TIMEOUT", res.Err)
	}
}

func TestGateBranch_AllowWithRedaction_IsAllowed(t *testing.T) {
	svc := gateServiceWithEngine(t, redactionPolicyYAML)
	g := NewGate(svc)
	res := g.Check(context.Background(), AdapterRequest{Op: defaultOp(), Caller: defaultCaller()})
	if !res.Allow {
		t.Fatalf("Allow = %v, want true on ALLOW_WITH_REDACTION", res.Allow)
	}
}

type errBridge struct{ err error }

func (e *errBridge) RequestApproval(_ context.Context, _ Operation, _ Caller, _ []string) (string, *Resolution, error) {
	return "", nil, e.err
}

func TestGateBranch_TranslateDecision_UnspecifiedOutcome(t *testing.T) {
	res := translateDecision(Decision{Outcome: OutcomeUnspecified})
	if res.Allow {
		t.Fatal("Allow = true, want false")
	}
	if res.Err == nil || res.Err.Code != core.INTERNAL_ERROR {
		t.Fatalf("Err = %v, want INTERNAL_ERROR", res.Err)
	}
}

func TestGateBranch_EngineErrorIsCoreError_Unwrapped(t *testing.T) {
	wantCode := core.SOURCE_UNAVAILABLE
	bridge := &errBridge{err: core.New(wantCode, "fake outage")}
	pol := mustParse(t, gateApprovalPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(gateApprovalPolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(bundle, WithCELEnv(env), WithApprovalBridge(bridge))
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
	if res.Err == nil {
		t.Fatal("Err == nil, want *core.Error")
	}
	if res.Err.Code != wantCode {
		t.Fatalf("Err.Code = %v, want %v (unwrapped from engine err)", res.Err.Code, wantCode)
	}
}
