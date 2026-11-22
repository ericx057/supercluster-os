package rest

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const restAllowYAML = `
schema_version: 1
agents:
  reader:
    sources:
      rest_prod:
        operations:
          - verb: read
            tables: ["/users"]
`

const restRowFilterYAML = `
schema_version: 1
agents:
  reader:
    sources:
      rest_prod:
        operations:
          - verb: read
            tables: ["/users"]
            row_filter: "row['tenant_id'] == 'acme'"
`

func buildRestPolicyService(t *testing.T, yaml, tenant, role string) *policy.Service {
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

func newGatedRestAdapter(t *testing.T, driver HttpDriver, svc *policy.Service, caller policy.Caller) *RestAdapter {
	t.Helper()
	a, err := New(
		WithDriver(driver),
		WithObserver(noopObserver{}),
		WithSandbox(noopSandbox{}),
		WithAdapterVersion("rest-test"),
		WithPolicyGate(policy.NewGate(svc)),
		WithPolicyService(svc),
		WithPolicyCaller(caller),
		WithPolicySource("rest_prod"),
	)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestPolicyGate_Denies_OutOfScope(t *testing.T) {
	fd := newFakeDriver()
	svc := buildRestPolicyService(t, restAllowYAML, "acme", "reader")
	a := newGatedRestAdapter(t, fd, svc, policy.Caller{AgentID: "a1", Role: "reader", TenantID: "acme"})
	conn, err := a.Connect(context.Background(), newConnConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(conn)

	_, qerr := a.Query(context.Background(), conn, core.Query{Target: "/secrets"})
	if qerr == nil {
		t.Fatal("Query: expected PERMISSION_DENIED for out-of-scope table, got nil")
	}
	ce, ok := qerr.(*core.Error)
	if !ok || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("Query: got %v, want PERMISSION_DENIED", qerr)
	}
	if fd.Attempts() != 0 {
		t.Errorf("driver attempts = %d, want 0 (deny before HTTP I/O)", fd.Attempts())
	}
}

func TestPolicyGate_Denies_MandatedRowFilter(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/v1/users", fakeResponse{Status: 200, Body: []byte(`[{"id":1}]`)})
	svc := buildRestPolicyService(t, restRowFilterYAML, "acme", "reader")
	a := newGatedRestAdapter(t, fd, svc, policy.Caller{AgentID: "a1", Role: "reader", TenantID: "acme"})
	conn, err := a.Connect(context.Background(), newConnConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(conn)

	_, qerr := a.Query(context.Background(), conn, core.Query{Target: "/users"})
	if qerr == nil {
		t.Fatal("Query: expected FEATURE_DISABLED (row filter unenforceable), got nil — ungoverned rows returned")
	}
	ce, ok := qerr.(*core.Error)
	if !ok || ce.Code != core.FEATURE_DISABLED {
		t.Fatalf("Query: got %v, want FEATURE_DISABLED", qerr)
	}
	if fd.Attempts() != 0 {
		t.Errorf("driver attempts = %d, want 0 (deny before HTTP I/O)", fd.Attempts())
	}
}

func TestPolicyGate_Allows_PureAllow(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/v1/users", fakeResponse{Status: 200, Body: []byte(`[{"id":1}]`)})
	svc := buildRestPolicyService(t, restAllowYAML, "acme", "reader")
	a := newGatedRestAdapter(t, fd, svc, policy.Caller{AgentID: "a1", Role: "reader", TenantID: "acme"})
	conn, err := a.Connect(context.Background(), newConnConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(conn)

	res, qerr := a.Query(context.Background(), conn, core.Query{Target: "/users"})
	if qerr != nil {
		t.Fatalf("Query: unexpected error on pure-allow policy: %v", qerr)
	}
	if res.AdapterID != "rest" {
		t.Fatalf("AdapterID = %q, want rest", res.AdapterID)
	}
	if fd.Attempts() != 1 {
		t.Errorf("driver attempts = %d, want 1 (allow proceeds to HTTP)", fd.Attempts())
	}
}
