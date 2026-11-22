package grpc

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const grpcAllowYAML = `
schema_version: 1
agents:
  reader:
    sources:
      grpc_prod:
        operations:
          - verb: read
            tables: ["Ping"]
`

const grpcRowFilterYAML = `
schema_version: 1
agents:
  reader:
    sources:
      grpc_prod:
        operations:
          - verb: read
            tables: ["Ping"]
            row_filter: "row['tenant_id'] == 'acme'"
`

func buildGrpcPolicyService(t *testing.T, yaml, tenant, role string) *policy.Service {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	env, err := policy.NewCELEnvironment(policy.WithCELTimeout(5 * time.Second))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	pol, err := policy.Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	pol = pol.AssignRuleIDs()
	bundle := policy.NewBundleFromPolicy(tenant, pol, []byte(yaml), "v1")
	eng, err := policy.NewEngine(bundle, policy.WithCELEnv(env))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	reg := policy.NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	svc, err := policy.NewService(
		policy.WithServiceEngine(eng),
		policy.WithServiceKeyRegistry(reg),
		policy.WithServiceActiveKey("op-1"),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	canon, err := policy.Canonicalise([]byte(yaml))
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	sig := policy.Sign(canon, priv)
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", tenant, role, "v1", "test@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	return svc
}

func countingDriver(calls *atomic.Int32) fakeDriver {
	return fakeDriver{unaryFn: func(_ context.Context, _ string, _, _ proto.Message, _ metadata.MD) error {
		calls.Add(1)
		return nil
	}}
}

func newGatedGrpcAdapter(t *testing.T, driver Driver, svc *policy.Service, caller policy.Caller) *GrpcAdapter {
	t.Helper()
	a, err := New(
		WithDriver(driver),
		WithObserver(fakeObserver{}),
		WithSandbox(fakeSandbox{}),
		WithAdapterVersion("grpc-test"),
		WithPolicyGate(policy.NewGate(svc)),
		WithPolicyService(svc),
		WithPolicyCaller(caller),
		WithPolicySource("grpc_prod"),
	)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestPolicyGate_Denies_OutOfScope(t *testing.T) {
	var calls atomic.Int32
	svc := buildGrpcPolicyService(t, grpcAllowYAML, "acme", "reader")
	a := newGatedGrpcAdapter(t, countingDriver(&calls), svc, policy.Caller{AgentID: "a1", Role: "reader", TenantID: "acme"})
	conn, err := a.Connect(context.Background(), connectionConfigFromOpts(t))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(conn)

	_, qerr := a.Query(context.Background(), conn, core.Query{Target: "secrets"})
	if qerr == nil {
		t.Fatal("Query: expected PERMISSION_DENIED for out-of-scope operation, got nil")
	}
	ce, ok := qerr.(*core.Error)
	if !ok || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("Query: got %v, want PERMISSION_DENIED", qerr)
	}
	if calls.Load() != 0 {
		t.Errorf("driver calls = %d, want 0 (deny before RPC I/O)", calls.Load())
	}
}

func TestPolicyGate_Denies_MandatedRowFilter(t *testing.T) {
	var calls atomic.Int32
	svc := buildGrpcPolicyService(t, grpcRowFilterYAML, "acme", "reader")
	a := newGatedGrpcAdapter(t, countingDriver(&calls), svc, policy.Caller{AgentID: "a1", Role: "reader", TenantID: "acme"})
	conn, err := a.Connect(context.Background(), connectionConfigFromOpts(t))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(conn)

	_, qerr := a.Query(context.Background(), conn, core.Query{Target: "Ping"})
	if qerr == nil {
		t.Fatal("Query: expected FEATURE_DISABLED (row filter unenforceable), got nil — ungoverned rows returned")
	}
	ce, ok := qerr.(*core.Error)
	if !ok || ce.Code != core.FEATURE_DISABLED {
		t.Fatalf("Query: got %v, want FEATURE_DISABLED", qerr)
	}
	if calls.Load() != 0 {
		t.Errorf("driver calls = %d, want 0 (deny before RPC I/O)", calls.Load())
	}
}

func TestPolicyGate_Allows_PureAllow(t *testing.T) {
	var calls atomic.Int32
	svc := buildGrpcPolicyService(t, grpcAllowYAML, "acme", "reader")
	a := newGatedGrpcAdapter(t, countingDriver(&calls), svc, policy.Caller{AgentID: "a1", Role: "reader", TenantID: "acme"})
	conn, err := a.Connect(context.Background(), connectionConfigFromOpts(t))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(conn)

	res, qerr := a.Query(context.Background(), conn, core.Query{Target: "Ping"})
	if qerr != nil {
		t.Fatalf("Query: unexpected error on pure-allow policy: %v", qerr)
	}
	if res.AdapterID != "grpc" {
		t.Fatalf("AdapterID = %q, want grpc", res.AdapterID)
	}
	if calls.Load() != 1 {
		t.Errorf("driver calls = %d, want 1 (allow proceeds to RPC)", calls.Load())
	}
}
