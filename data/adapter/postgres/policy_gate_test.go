package postgres

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const pgPolicyAllowYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      pg_prod:
        operations:
          - verb: read
            tables: [accounts]
          - verb: write
            tables: [accounts]
          - verb: introspect
            tables: "*"
`

const pgPolicyDenyYAML = `
schema_version: 1
agents:
  finance_agent:
    deny:
      - source: pg_prod
        reason: blocked
    sources:
      pg_prod:
        operations:
          - verb: read
            tables: [accounts]
`

const pgPolicyRateLimitYAML = `
schema_version: 1
agents:
  finance_agent:
    rate_limits:
      reads_per_min: 1
    sources:
      pg_prod:
        operations:
          - verb: read
            tables: [accounts]
`

const pgPolicyApprovalYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      pg_prod:
        operations:
          - verb: write
            tables: [accounts]
            approval_required:
              - op.verb == "write"
`

const pgPolicyRedactYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      pg_prod:
        operations:
          - verb: read
            tables: [accounts]
            columns:
              exclude: [pii_ssn]
`

const pgPolicyRowFilterYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      pg_prod:
        operations:
          - verb: read
            tables: [accounts]
            row_filter: "row['tenant_id'] == 'acme'"
`

const pgPolicyConstraintTimeoutYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      pg_prod:
        operations:
          - verb: read
            tables: [accounts]
            constraints:
              - op.verb == "read"
`

type pgStubApproval struct{ id string }

func (s *pgStubApproval) RequestApproval(_ context.Context, _ policy.Operation, _ policy.Caller, _ []string) (string, *policy.Resolution, error) {
	return s.id, nil, nil
}

type pgNopConsole struct{}

func (pgNopConsole) Submit(_ context.Context, _ policy.ApprovalSubmission) (string, error) {
	return "appr_nop", nil
}

func (pgNopConsole) Decide(_ context.Context, _, _, _, _ string) error { return nil }
func (pgNopConsole) DecideResolved(_ context.Context, _, _ string, _ policy.Resolution) error {
	return nil
}
func (pgNopConsole) SweepExpired(_ context.Context) (int, error) { return 0, nil }

type pgNopSink struct{}

func (pgNopSink) OnDecision(_ context.Context, _ policy.PolicyDecisionEvent) error { return nil }

func pgBuildService(t *testing.T, yaml string, opts ...policy.EngineOption) *policy.Service {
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

	bundle := policy.NewBundleFromPolicy("acme", mustParsePolicy(t, yaml), []byte(yaml), "v1")
	all := append([]policy.EngineOption{policy.WithCELEnv(env), policy.WithEngineClock(clk)}, opts...)
	eng, err := policy.NewEngine(bundle, all...)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	reg := policy.NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	bridge := policy.NewApprovalBridge(pgNopConsole{}, clk)
	auditor := policy.NewAuditor(pgNopSink{}, nil, nil, nil, clk)
	svc, err := policy.NewService(
		policy.WithServiceEngine(eng),
		policy.WithServiceKeyRegistry(reg),
		policy.WithServiceActiveKey("op-1"),
		policy.WithServiceApprovals(bridge),
		policy.WithServiceAuditor(auditor),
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
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", "acme", "finance_agent", "v1", "test@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	return svc
}

func mustParsePolicy(t *testing.T, yaml string) policy.Policy {
	t.Helper()
	pol, err := policy.Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	return pol.AssignRuleIDs()
}

func pgFinanceCaller() policy.Caller {
	return policy.Caller{AgentID: "agent-1", Role: "finance_agent", TenantID: "acme"}
}

func pgMakeAdapterWithGate(t *testing.T, svc *policy.Service, caller policy.Caller) (*PostgresAdapter, *scriptableDriver) {
	t.Helper()
	obs := &noopObserver{}
	sb := &noopSandbox{}
	b, err := base.NewBaseAdapter("postgres",
		base.WithObserver(obs),
		base.WithSandbox(sb),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	cfg := PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "db",
		StatementTimeout: 30 * time.Second,
	}
	drv := &scriptableDriver{}
	a, err := NewPostgresAdapter(b, drv, cfg,
		WithPolicyGate(policy.NewGate(svc)),
		WithPolicyService(svc),
		WithPolicyCaller(caller),
		WithPolicySource("pg_prod"),
	)
	if err != nil {
		t.Fatalf("NewPostgresAdapter: %v", err)
	}
	return a, drv
}

func pgConnectAndGet(t *testing.T, a *PostgresAdapter) *pgConnection {
	t.Helper()
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:    "acme",
		SourceID:  "pg_prod",
		AdapterID: "postgres",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	pc, ok := conn.(*pgConnection)
	if !ok {
		t.Fatalf("Connect: returned %T, want *pgConnection", conn)
	}
	return pc
}

func TestPostgresAdapter_Read_WithPolicyAllow_ProceedsToDriver(t *testing.T) {
	t.Parallel()

	svc := pgBuildService(t, pgPolicyAllowYAML)
	a, drv := pgMakeAdapterWithGate(t, svc, pgFinanceCaller())
	pc := pgConnectAndGet(t, a)

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "accounts",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	if _, err := a.Query(context.Background(), pc, q); err != nil {
		t.Fatalf("Query: unexpected error: %v", err)
	}

	sc := drv.lastConn()
	if sc == nil {
		t.Fatal("no scriptableConn recorded")
	}
	if len(sc.querySQLs) == 0 {
		t.Fatalf("driver received zero Query calls; expected the SELECT to reach the DB")
	}
}

func TestPostgresAdapter_Read_WithPolicyDeny_ReturnsPermissionDenied_NoDBCall(t *testing.T) {
	t.Parallel()

	svc := pgBuildService(t, pgPolicyDenyYAML)
	a, drv := pgMakeAdapterWithGate(t, svc, pgFinanceCaller())
	pc := pgConnectAndGet(t, a)

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "accounts",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	_, err := a.Query(context.Background(), pc, q)
	if err == nil {
		t.Fatal("Query: expected PERMISSION_DENIED, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Query: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Errorf("Query: code = %v, want PERMISSION_DENIED", ce.Code)
	}

	sc := drv.lastConn()
	if sc != nil {
		if got := len(sc.querySQLs); got != 0 {
			t.Errorf("driver received %d Query calls; expected 0", got)
		}
		if got := len(sc.execSQLs); got != 0 {
			t.Errorf("driver received %d Exec calls; expected 0", got)
		}
	}
}

func TestPostgresAdapter_Read_RateLimited_ReturnsRateLimited(t *testing.T) {
	t.Parallel()

	clk := policy.NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	rl := policy.NewRateLimiter(policy.WithRateLimiterClock(clk))
	svc := pgBuildService(t, pgPolicyRateLimitYAML,
		policy.WithRateLimiter(rl),
		policy.WithEngineClock(clk),
	)
	a, drv := pgMakeAdapterWithGate(t, svc, pgFinanceCaller())
	pc := pgConnectAndGet(t, a)

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "accounts",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	if _, err := a.Query(context.Background(), pc, q); err != nil {
		t.Fatalf("first Query: unexpected error: %v", err)
	}

	sc := drv.lastConn()
	preQueries := 0
	if sc != nil {
		preQueries = len(sc.querySQLs)
	}

	_, err := a.Query(context.Background(), pc, q)
	if err == nil {
		t.Fatal("second Query: expected RATE_LIMITED, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("second Query: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.RATE_LIMITED {
		t.Errorf("second Query: code = %v, want RATE_LIMITED", ce.Code)
	}

	postQueries := 0
	if sc2 := drv.lastConn(); sc2 != nil {
		postQueries = len(sc2.querySQLs)
	}
	if postQueries != preQueries {
		t.Errorf("driver Query count grew %d → %d on rate-limited call; expected unchanged", preQueries, postQueries)
	}
}

func TestPostgresAdapter_Write_ApprovalRequired_Blocks(t *testing.T) {
	t.Parallel()

	bridge := &pgStubApproval{id: "appr_pg_test"}
	svc := pgBuildService(t, pgPolicyApprovalYAML, policy.WithApprovalBridge(bridge))
	a, drv := pgMakeAdapterWithGate(t, svc, pgFinanceCaller())
	pc := pgConnectAndGet(t, a)

	m := core.Mutation{
		Verb:   core.MutationVerbInsert,
		Target: "accounts",
		Record: map[string]core.FilterValue{
			"id":   core.NewStringFilterValue("a-1"),
			"name": core.NewStringFilterValue("Acme"),
		},
		IdempotencyKey: "idk-1",
	}

	_, err := a.Mutate(context.Background(), pc, m)
	if err == nil {
		t.Fatal("Mutate: expected APPROVAL_REQUIRED, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Mutate: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.APPROVAL_REQUIRED {
		t.Errorf("Mutate: code = %v, want APPROVAL_REQUIRED", ce.Code)
	}
	if !strings.Contains(ce.Message, "appr_pg_test") {
		t.Errorf("Mutate: Message = %q, want it to surface the approval ID", ce.Message)
	}

	sc := drv.lastConn()
	if sc != nil {
		if got := len(sc.execSQLs); got != 0 {
			t.Errorf("driver received %d Exec calls; expected 0 (write blocked)", got)
		}
	}
}

func TestPostgresAdapter_RedactedColumns_Stripped_FromResult(t *testing.T) {
	t.Parallel()
	for name, yaml := range map[string]string{"exclude": pgPolicyRedactYAML, "redact_response": pgPolicyRedactResponseYAML} {
		t.Run(name, func(t *testing.T) { assertPIIStripped(t, yaml) })
	}
}

const pgPolicyRedactResponseYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      pg_prod:
        operations:
          - verb: read
            tables: [accounts]
            redact_response: [pii_ssn]
`

func assertPIIStripped(t *testing.T, yaml string) {
	t.Helper()
	svc := pgBuildService(t, yaml)
	a, drv := pgMakeAdapterWithGate(t, svc, pgFinanceCaller())
	pc := pgConnectAndGet(t, a)

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "accounts",
		Projection: []string{"id", "name", "pii_ssn"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	res, err := a.Query(context.Background(), pc, q)
	if err != nil {
		t.Fatalf("Query: unexpected error: %v", err)
	}

	if !res.Redacted {
		t.Errorf("Result.Redacted = false, want true")
	}
	found := false
	for _, c := range res.RedactedColumns {
		if c == "pii_ssn" {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("Result.RedactedColumns = %v, want it to include pii_ssn", res.RedactedColumns)
	}

	sc := drv.lastConn()
	if sc == nil {
		t.Fatal("no scriptableConn recorded")
	}
	for _, sql := range sc.querySQLs {
		if strings.Contains(sql, "pii_ssn") {
			t.Errorf("driver Query SQL = %q, expected pii_ssn to be stripped", sql)
		}
	}
	for _, sql := range sc.prepareSQLs {
		if strings.Contains(sql, "pii_ssn") {
			t.Errorf("driver Prepare SQL = %q, expected pii_ssn to be stripped", sql)
		}
	}
}

func TestPostgresAdapter_RowFilter_Injected_IntoWhereClause(t *testing.T) {
	t.Parallel()

	svc := pgBuildService(t, pgPolicyRowFilterYAML)
	a, drv := pgMakeAdapterWithGate(t, svc, pgFinanceCaller())
	pc := pgConnectAndGet(t, a)

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "accounts",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	if _, err := a.Query(context.Background(), pc, q); err != nil {
		t.Fatalf("Query: unexpected error: %v", err)
	}

	sc := drv.lastConn()
	if sc == nil {
		t.Fatal("no scriptableConn recorded")
	}

	wantClause := `"tenant_id" = $1`
	hit := false
	for _, sql := range sc.prepareSQLs {
		if strings.Contains(sql, wantClause) {
			hit = true
		}
		if strings.Contains(sql, "acme") {
			t.Errorf("Prepare SQL = %q, filter value must not be inlined", sql)
		}
	}
	for _, sql := range sc.querySQLs {
		if strings.Contains(sql, wantClause) {
			hit = true
		}
		if strings.Contains(sql, "acme") {
			t.Errorf("Query SQL = %q, filter value must not be inlined", sql)
		}
	}
	if !hit {
		t.Errorf("expected SQL to contain %q; prepareSQLs=%v querySQLs=%v",
			wantClause, sc.prepareSQLs, sc.querySQLs)
	}
}

func TestPostgresAdapter_PolicyTimeout_FallsThroughTo_POLICY_TIMEOUT(t *testing.T) {
	t.Parallel()

	env, err := policy.NewCELEnvironment(policy.WithCELTimeout(1 * time.Nanosecond))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	pol, err := policy.Parse([]byte(pgPolicyConstraintTimeoutYAML))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	pol = pol.AssignRuleIDs()
	bundle := policy.NewBundleFromPolicy("acme", pol, []byte(pgPolicyConstraintTimeoutYAML), "v1")
	eng, err := policy.NewEngine(bundle, policy.WithCELEnv(env))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	reg := policy.NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	clk := policy.NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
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

	canon, err := policy.Canonicalise([]byte(pgPolicyConstraintTimeoutYAML))
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	sig := policy.Sign(canon, priv)
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", "acme", "finance_agent", "v1", "test@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	a, drv := pgMakeAdapterWithGate(t, svc, pgFinanceCaller())
	pc := pgConnectAndGet(t, a)

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "accounts",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	_, err = a.Query(context.Background(), pc, q)
	if err == nil {
		t.Fatal("Query: expected POLICY_TIMEOUT, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Query: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.POLICY_TIMEOUT {
		t.Errorf("Query: code = %v, want POLICY_TIMEOUT", ce.Code)
	}

	sc := drv.lastConn()
	if sc != nil && len(sc.querySQLs) > 0 {
		t.Errorf("driver Query SQLs = %v; expected none on POLICY_TIMEOUT", sc.querySQLs)
	}
}

func TestRunGate_FailsClosedOnDirectiveMismatch_RedactColumns(t *testing.T) {
	t.Parallel()

	svc := pgBuildServiceWithMismatchTenant(t, pgPolicyRedactYAML)
	caller := pgFinanceCaller()
	a, drv := pgMakeAdapterWithGate(t, svc, caller)
	pc := pgConnectAndGet(t, a)

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "accounts",
		Projection: []string{"id", "name", "pii_ssn"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	_, err := a.Query(context.Background(), pc, q)
	if err == nil {
		t.Fatal("Query: expected FEATURE_DISABLED (fail-closed), got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Query: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.FEATURE_DISABLED {
		t.Errorf("Query: code = %v, want FEATURE_DISABLED (fail-closed on directive mismatch)", ce.Code)
	}

	sc := drv.lastConn()
	if sc != nil {
		if got := len(sc.querySQLs); got != 0 {
			t.Errorf("driver received %d Query calls; expected 0 (fail closed before DB I/O)", got)
		}
	}
}

const pgPolicyRedactAndRowFilterYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      pg_prod:
        operations:
          - verb: read
            tables: [accounts]
            columns:
              exclude: [pii_ssn]
            row_filter: "row['tenant_id'] == 'acme'"
`

func TestRunGate_FailsClosedOnDirectiveMismatch_RowFilter(t *testing.T) {
	t.Parallel()

	svc := pgBuildServiceWithMismatchTenant(t, pgPolicyRedactAndRowFilterYAML)
	caller := pgFinanceCaller()
	a, drv := pgMakeAdapterWithGate(t, svc, caller)
	pc := pgConnectAndGet(t, a)

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "accounts",
		Projection: []string{"id", "name", "pii_ssn"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	_, err := a.Query(context.Background(), pc, q)
	if err == nil {
		t.Fatal("Query: expected FEATURE_DISABLED (fail-closed), got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Query: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.FEATURE_DISABLED {
		t.Errorf("Query: code = %v, want FEATURE_DISABLED (fail-closed on directive mismatch)", ce.Code)
	}

	sc := drv.lastConn()
	if sc != nil {
		if got := len(sc.querySQLs); got != 0 {
			t.Errorf("driver received %d Query calls; expected 0 (fail closed before DB I/O)", got)
		}
	}
}

const pgPolicyRowFilterOnlyYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      pg_prod:
        operations:
          - verb: read
            tables: [accounts]
            row_filter: "row['tenant_id'] == 'acme'"
`

func TestRunGate_FailsClosedOnDirectiveMismatch_RowFilterOnly(t *testing.T) {
	t.Parallel()

	svc := pgBuildServiceWithMismatchTenant(t, pgPolicyRowFilterOnlyYAML)
	caller := pgFinanceCaller()
	a, drv := pgMakeAdapterWithGate(t, svc, caller)
	pc := pgConnectAndGet(t, a)

	q := core.Query{
		Operation:  core.OperationSelect,
		Target:     "accounts",
		Projection: []string{"id", "name"},
		Filter:     core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	_, err := a.Query(context.Background(), pc, q)
	if err == nil {
		t.Fatal("Query: expected FEATURE_DISABLED (fail-closed), got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("Query: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.FEATURE_DISABLED {
		t.Errorf("Query: code = %v, want FEATURE_DISABLED (fail-closed on directive mismatch)", ce.Code)
	}

	sc := drv.lastConn()
	if sc != nil {
		if got := len(sc.querySQLs); got != 0 {
			t.Errorf("driver received %d Query calls; expected 0 (fail closed before DB I/O)", got)
		}
	}
}

func pgBuildServiceWithMismatchTenant(t *testing.T, yaml string) *policy.Service {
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

	bundle := policy.NewBundleFromPolicy("acme", mustParsePolicy(t, yaml), []byte(yaml), "v1")
	eng, err := policy.NewEngine(bundle, policy.WithCELEnv(env), policy.WithEngineClock(clk))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	reg := policy.NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	bridge := policy.NewApprovalBridge(pgNopConsole{}, clk)
	auditor := policy.NewAuditor(pgNopSink{}, nil, nil, nil, clk)
	svc, err := policy.NewService(
		policy.WithServiceEngine(eng),
		policy.WithServiceKeyRegistry(reg),
		policy.WithServiceActiveKey("op-1"),
		policy.WithServiceApprovals(bridge),
		policy.WithServiceAuditor(auditor),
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
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", "other_tenant", "finance_agent", "v1", "test@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	return svc
}

func TestPostgresAdapter_GateOptional_NilGate_PreservesLegacyBehaviour(t *testing.T) {
	t.Parallel()

	obs := &noopObserver{}
	sb := &noopSandbox{}
	b, err := base.NewBaseAdapter("postgres",
		base.WithObserver(obs),
		base.WithSandbox(sb),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	cfg := PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "db",
		StatementTimeout: 30 * time.Second,
	}
	drv := &scriptableDriver{}
	a, err := NewPostgresAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewPostgresAdapter: %v", err)
	}
	pc := pgConnectAndGet(t, a)

	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "accounts",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	}

	if _, err := a.Query(context.Background(), pc, q); err != nil {
		t.Fatalf("Query: unexpected error: %v", err)
	}

	sc := drv.lastConn()
	if sc == nil {
		t.Fatal("no scriptableConn recorded")
	}
	if len(sc.querySQLs) == 0 {
		t.Fatal("expected legacy path to send a Query to the driver")
	}
}

const pgPolicyFiltersRequiredYAML = `
schema_version: 1
agents:
  finance_agent:
    sources:
      pg_prod:
        operations:
          - verb: read
            tables: [accounts]
            filters_required: [tenant_region]
`

func TestPostgresAdapter_Read_FiltersRequired_ConjunctiveOnly(t *testing.T) {
	t.Parallel()
	leaf := func(f string) core.FilterNode {
		return core.FilterNode{Op: core.FilterOpEq, Field: f, Values: []core.FilterValue{core.NewStringFilterValue("eu")}}
	}
	node := func(op core.FilterOp, c ...core.FilterNode) core.FilterNode {
		return core.FilterNode{Op: op, Children: c}
	}
	cases := []struct {
		name  string
		root  core.FilterNode
		allow bool
	}{
		{"leaf", leaf("tenant_region"), true},
		{"and", node(core.FilterOpAnd, leaf("tenant_region"), leaf("id")), true},
		{"or_one_branch", node(core.FilterOpOr, leaf("tenant_region"), leaf("id")), false},
		{"or_both_branches", node(core.FilterOpOr, leaf("tenant_region"), leaf("tenant_region")), false},
		{"not", node(core.FilterOpNot, leaf("tenant_region")), false},
		{"and_over_or", node(core.FilterOpAnd, leaf("id"), node(core.FilterOpOr, leaf("tenant_region"), leaf("id"))), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := pgBuildService(t, pgPolicyFiltersRequiredYAML)
			a, _ := pgMakeAdapterWithGate(t, svc, pgFinanceCaller())
			pc := pgConnectAndGet(t, a)
			_, err := a.Query(context.Background(), pc, core.Query{Operation: core.OperationSelect, Target: "accounts", Filter: core.FilterDoc{Root: tc.root}})
			ce, _ := err.(*core.Error)
			if denied := ce != nil && ce.Code == core.PERMISSION_DENIED; denied == tc.allow {
				t.Fatalf("allow = %v, err = %v", tc.allow, err)
			}
		})
	}
}
