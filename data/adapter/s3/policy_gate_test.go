package s3_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	s3pkg "github.com/ericx057/supercluster-dataplane/data/adapter/s3"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const s3AllowYAML = `
schema_version: 1
agents:
  reader:
    sources:
      s3_prod:
        operations:
          - verb: read
            tables: ["my-bucket/data/key.txt"]
`

const s3RowFilterYAML = `
schema_version: 1
agents:
  reader:
    sources:
      s3_prod:
        operations:
          - verb: read
            tables: ["my-bucket/data/key.txt"]
            row_filter: "row['tenant_id'] == 'acme'"
`

func buildS3PolicyService(t *testing.T, yaml, tenant, role string) *policy.Service {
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

func connectGatedS3(t *testing.T, svc *policy.Service, caller policy.Caller, objs map[string]any) (*s3pkg.S3Adapter, core.Connection) {
	t.Helper()
	d := newQueryTestDriver()
	d.RegisterBucket(s3pkg.BucketSpec{Name: "my-bucket", Objects: objs})
	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{},
		s3pkg.WithPolicyGate(policy.NewGate(svc)),
		s3pkg.WithPolicyService(svc),
		s3pkg.WithPolicyCaller(caller),
		s3pkg.WithPolicySource("s3_prod"),
	)
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), validConfig("my-bucket", "data/"))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return a, conn
}

func s3Reader() policy.Caller {
	return policy.Caller{AgentID: "a1", Role: "reader", TenantID: "acme"}
}

func TestPolicyGate_S3_Denies_OutOfScope(t *testing.T) {
	svc := buildS3PolicyService(t, s3AllowYAML, "acme", "reader")
	a, conn := connectGatedS3(t, svc, s3Reader(), nil)
	defer a.Close(conn)

	_, err := a.Query(context.Background(), conn, selectQuery("my-bucket/data/other.txt"))
	if err == nil {
		t.Fatal("Query: expected PERMISSION_DENIED for out-of-scope object, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("Query: got %v, want PERMISSION_DENIED", err)
	}
}

func TestPolicyGate_S3_Denies_MandatedRowFilter(t *testing.T) {
	svc := buildS3PolicyService(t, s3RowFilterYAML, "acme", "reader")
	a, conn := connectGatedS3(t, svc, s3Reader(), map[string]any{"data/key.txt": FakeObject{Body: []byte("secret")}})
	defer a.Close(conn)

	_, err := a.Query(context.Background(), conn, selectQuery("my-bucket/data/key.txt"))
	if err == nil {
		t.Fatal("Query: expected FEATURE_DISABLED (row filter unenforceable), got nil — object served ungoverned")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.FEATURE_DISABLED {
		t.Fatalf("Query: got %v, want FEATURE_DISABLED", err)
	}
}

func TestPolicyGate_S3_Allows_PureAllow(t *testing.T) {
	svc := buildS3PolicyService(t, s3AllowYAML, "acme", "reader")
	a, conn := connectGatedS3(t, svc, s3Reader(), map[string]any{"data/key.txt": FakeObject{Body: []byte("hello")}})
	defer a.Close(conn)

	res, err := a.Query(context.Background(), conn, selectQuery("my-bucket/data/key.txt"))
	if err != nil {
		t.Fatalf("Query: unexpected error on pure-allow policy: %v", err)
	}
	if res.RowCount != 1 {
		t.Errorf("RowCount = %d, want 1 (allow proceeds to object fetch)", res.RowCount)
	}
}
