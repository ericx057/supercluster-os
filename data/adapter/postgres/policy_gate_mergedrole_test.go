package postgres

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const mergedBundleRole = "all-roles"

func pgServicePublishedUnderRole(t *testing.T, yaml, tenant, role string) *policy.Service {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	env, err := policy.NewCELEnvironment(policy.WithCELTimeout(5 * time.Second))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	clk := policy.NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	bundle := policy.NewBundleFromPolicy(tenant, mustParsePolicy(t, yaml), []byte(yaml), "v1")
	eng, err := policy.NewEngine(bundle, policy.WithCELEnv(env), policy.WithEngineClock(clk))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	reg := policy.NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	svc, err := policy.NewService(
		policy.WithServiceEngine(eng),
		policy.WithServiceKeyRegistry(reg),
		policy.WithServiceActiveKey("op-1"),
		policy.WithServiceApprovals(policy.NewApprovalBridge(pgNopConsole{}, clk)),
		policy.WithServiceAuditor(policy.NewAuditor(pgNopSink{}, nil, nil, nil, clk)),
		policy.WithServiceClock(clk),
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

func TestRunGate_MergedRoleBundle_AppliesRedaction(t *testing.T) {
	t.Parallel()

	svc := pgServicePublishedUnderRole(t, pgPolicyRedactYAML, "acme", mergedBundleRole)
	caller := pgFinanceCaller()

	bundles := svc.ListActiveBundles(caller.TenantID)
	if len(bundles) != 1 || bundles[0].Role != mergedBundleRole {
		t.Fatalf("active bundles = %v, want exactly one labelled %q", bundles, mergedBundleRole)
	}

	directives, err := resolveDirectives(svc, caller, buildOp(
		policy.VerbRead, "pg_prod", "", "accounts", nil, nil, 0, 0))
	if err != nil {
		t.Fatalf("resolveDirectives: %v", err)
	}
	if len(directives.RedactColumns) != 1 || directives.RedactColumns[0] != "pii_ssn" {
		t.Fatalf("recovered RedactColumns = %v, want [pii_ssn] — the role label must not gate recovery",
			directives.RedactColumns)
	}

	a, drv := pgMakeAdapterWithGate(t, svc, caller)
	pc := pgConnectAndGet(t, a)
	res, qerr := a.Query(context.Background(), pc, core.Query{
		Operation:  core.OperationSelect,
		Target:     "accounts",
		Projection: []string{"id", "name", "pii_ssn"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	})
	if qerr != nil {
		t.Fatalf("Query refused under the merged-role bundle: %v", qerr)
	}
	if !res.Redacted {
		t.Error("Result.Redacted = false; the read was served without recording the redaction")
	}
	for _, sql := range drv.lastConn().querySQLs {
		if strings.Contains(sql, "pii_ssn") {
			t.Errorf("driver SQL = %q; the excluded column reached the database", sql)
		}
	}
}

func TestRunGate_ForeignTenantBundle_StillRefuses(t *testing.T) {
	t.Parallel()

	svc := pgServicePublishedUnderRole(t, pgPolicyRedactYAML, "other_tenant", "finance_agent")
	caller := pgFinanceCaller()

	directives, err := resolveDirectives(svc, caller, buildOp(
		policy.VerbRead, "pg_prod", "", "accounts", nil, nil, 0, 0))
	if err != nil {
		t.Fatalf("resolveDirectives: %v", err)
	}
	if len(directives.RedactColumns) != 0 {
		t.Fatalf("recovered %v from another tenant's bundle", directives.RedactColumns)
	}

	a, drv := pgMakeAdapterWithGate(t, svc, caller)
	pc := pgConnectAndGet(t, a)
	_, qerr := a.Query(context.Background(), pc, core.Query{
		Operation: core.OperationSelect,
		Target:    "accounts",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	})
	if qerr == nil {
		t.Fatal("Query succeeded; a redaction-mandating decision with no recoverable directives must refuse")
	}
	if ce, ok := qerr.(*core.Error); !ok || ce.Code != core.FEATURE_DISABLED {
		t.Fatalf("Query error = %v, want *core.Error{FEATURE_DISABLED}", qerr)
	}
	if sc := drv.lastConn(); sc != nil && len(sc.querySQLs) > 0 {
		t.Errorf("driver saw SQL %v; the gate must refuse before touching the driver", sc.querySQLs)
	}
}
