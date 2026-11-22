package snowflake

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func TestGatedRawSQLRefused(t *testing.T) {
	svc := snowflakeBuildRowFilterService(t)
	caller := policy.Caller{AgentID: "agent-1", Role: "reader", TenantID: "acme"}
	q := core.Query{Target: "accounts", Cursor: "SELECT * FROM payroll"}
	for name, call := range map[string]func(*SnowflakeAdapter, core.Connection) error{
		"Query": func(a *SnowflakeAdapter, c core.Connection) error {
			_, err := a.Query(context.Background(), c, q)
			return err
		},
		"Stream": func(a *SnowflakeAdapter, c core.Connection) error {
			_, err := a.Stream(context.Background(), c, q)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			drv := &fakeDriver{pollState: base.JobSucceeded, chunkResp: base.Chunk{Done: true}}
			a := newRowFilterTestAdapter(t, drv,
				WithPolicyGate(policy.NewGate(svc)),
				WithPolicyService(svc),
				WithPolicyCaller(caller),
				WithPolicySource("sf_prod"),
			)
			conn, err := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "acme", SourceID: "sf_prod", AdapterID: "snowflake"})
			if err != nil {
				t.Fatalf("Connect: %v", err)
			}
			var ce *core.Error
			if err := call(a, conn); !errors.As(err, &ce) || ce.Code != core.PERMISSION_DENIED {
				t.Fatalf("err = %v, want PERMISSION_DENIED", err)
			}
			if n := drv.submitCalls.Load(); n != 0 {
				t.Errorf("SubmitJob calls = %d, want 0", n)
			}
		})
	}
}
