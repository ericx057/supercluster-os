package snowflake

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func TestAdapterQuery_FailsClosedOnDirectiveMismatch_RowFilterOnly(t *testing.T) {
	svc := snowflakeBuildRowFilterService(t)
	caller := policy.Caller{AgentID: "agent-1", Role: "reader", TenantID: "other_tenant"}
	drv := &rowFilterFakeDriver{chunk: twoTenantChunk()}
	a := newRowFilterTestAdapter(t, drv,
		WithPolicyGate(policy.NewGate(svc)),
		WithPolicyService(svc),
		WithPolicyCaller(caller),
		WithPolicySource("sf_prod"),
	)
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "other_tenant", SourceID: "sf_prod", AdapterID: "snowflake"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_, err = a.Query(context.Background(), conn, core.Query{Target: "accounts", Projection: []string{"tenant_id", "name"}})
	if err == nil {
		t.Fatal("Query: expected FEATURE_DISABLED (fail-closed), got nil — rows returned unfiltered")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Query: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.FEATURE_DISABLED {
		t.Errorf("Query: code = %v, want FEATURE_DISABLED (fail-closed on directive mismatch)", ce.Code)
	}
}
