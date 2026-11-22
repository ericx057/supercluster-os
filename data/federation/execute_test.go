package federation

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
	"github.com/ericx057/supercluster-dataplane/data/residency"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

type fakeConn struct{}

func (fakeConn) ID() string   { return "fake-conn" }
func (fakeConn) Close() error { return nil }

type fakeStream struct {
	i    int
	cols []string
	rows [][]any
	err  error
}

func (s *fakeStream) Next(_ context.Context) bool {
	if s.err != nil || s.i >= len(s.rows) {
		return false
	}
	s.i++
	return true
}
func (s *fakeStream) Err() error        { return s.err }
func (s *fakeStream) Close() error      { return nil }
func (s *fakeStream) Columns() []string { return s.cols }
func (s *fakeStream) Row() []any        { return s.rows[s.i-1] }

type countingAdapter struct {
	streamCalls atomic.Int32
}

func (a *countingAdapter) ID() core.AdapterID { return core.AdapterID("fake") }
func (a *countingAdapter) Version() string    { return "0.0.1" }
func (a *countingAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{}
}
func (a *countingAdapter) Connect(context.Context, core.ConnectionConfig) (core.Connection, error) {
	return fakeConn{}, nil
}
func (a *countingAdapter) Ping(context.Context, core.Connection) error { return nil }
func (a *countingAdapter) HealthCheck(context.Context, core.Connection) (core.Health, error) {
	return core.Health{}, nil
}
func (a *countingAdapter) Close(core.Connection) error { return nil }
func (a *countingAdapter) Introspect(context.Context, core.Connection) (core.Schema, error) {
	return core.Schema{}, nil
}
func (a *countingAdapter) Query(context.Context, core.Connection, core.Query) (core.Result, error) {
	return core.Result{}, nil
}
func (a *countingAdapter) Mutate(context.Context, core.Connection, core.Mutation) (core.Result, error) {
	return core.Result{}, nil
}
func (a *countingAdapter) Stream(context.Context, core.Connection, core.Query) (core.ResultStream, error) {
	a.streamCalls.Add(1)
	return &fakeStream{
		cols: []string{"id", "email", "status"},
		rows: [][]any{
			{int64(1), "a@example.com", "open"},
			{int64(2), "b@example.com", "closed"},
		},
	}, nil
}
func (a *countingAdapter) Transaction(context.Context, core.Connection, core.TxnFunc) error {
	return nil
}
func (a *countingAdapter) Subscribe(context.Context, core.Connection, core.Subscription) (core.Watch, error) {
	return nil, nil
}

const allowYAML = `
schema_version: 1
agents:
  reader:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
      zendesk:
        operations:
          - verb: read
            tables: [tickets]
      gcalendar:
        operations:
          - verb: read
            tables: [events]
      s:
        operations:
          - verb: read
            tables: "*"
`

const denyYAML = `
schema_version: 1
agents:
  reader:
    deny:
      - source: crm
        reason: blocked
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
`

const redactYAML = `
schema_version: 1
agents:
  reader:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
            columns:
              exclude: [email]
`

const redactResponseYAML = `
schema_version: 1
agents:
  reader:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
            redact_response: [email]
`

const redactResponseRowFilterYAML = `
schema_version: 1
agents:
  reader:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
            redact_response: [status]
            row_filter: "row['status'] == 'open'"
`

const rowFilterYAML = `
schema_version: 1
agents:
  reader:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
            row_filter: "row['status'] == 'open'"
`

type nopConsole struct{}

func (nopConsole) Submit(context.Context, policy.ApprovalSubmission) (string, error) {
	return "appr_test", nil
}
func (nopConsole) Decide(context.Context, string, string, string, string) error { return nil }
func (nopConsole) DecideResolved(context.Context, string, string, policy.Resolution) error {
	return nil
}
func (nopConsole) SweepExpired(context.Context) (int, error) { return 0, nil }

type nopAuditSink struct{}

func (nopAuditSink) OnDecision(context.Context, policy.PolicyDecisionEvent) error { return nil }

func buildGate(t *testing.T, yaml string) (*policy.Gate, *policy.Service) {
	t.Helper()
	return buildGateTenant(t, yaml, "acme")
}

func buildGateTenant(t *testing.T, yaml, publishTenant string) (*policy.Gate, *policy.Service) {
	t.Helper()
	return buildGateConsole(t, yaml, publishTenant, nopConsole{})
}

func buildGateConsole(t *testing.T, yaml, publishTenant string, console policy.ConsoleApprovalService) (*policy.Gate, *policy.Service) {
	t.Helper()
	clk := policy.NewFakeClock(time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC))
	pol, err := policy.Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	pol = pol.AssignRuleIDs()
	bundle := policy.NewBundleFromPolicy("acme", pol, []byte(yaml), "v1")
	bundle.Role = "reader"
	env, err := policy.NewCELEnvironment(policy.WithCELTimeout(5 * time.Second))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	eng, err := policy.NewEngine(bundle,
		policy.WithCELEnv(env),
		policy.WithEngineClock(clk),
		policy.WithApprovalBridge(policy.NewApprovalBridge(console, clk)),
	)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	reg := policy.NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	svc, err := policy.NewService(
		policy.WithServiceEngine(eng),
		policy.WithServiceKeyRegistry(reg),
		policy.WithServiceActiveKey("op-1"),
		policy.WithServiceApprovals(policy.NewApprovalBridge(console, clk)),
		policy.WithServiceAuditor(policy.NewAuditor(nopAuditSink{}, nil, nil, nil, clk)),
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
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", publishTenant, "reader", "v1", "test@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	return policy.NewGate(svc), svc
}

func readerCaller() policy.Caller {
	return policy.Caller{AgentID: "agent-1", Role: "reader", TenantID: "acme"}
}

func readOp() policy.Operation {
	return policy.Operation{Verb: policy.VerbRead, Source: "crm", Table: "contacts"}
}

func readOpFor(source string) policy.Operation {
	return policy.Operation{Verb: policy.VerbRead, Source: source}
}

func newEnforcer(t *testing.T) *residency.DefaultEnforcer {
	t.Helper()
	store := residency.NewInMemoryStore()
	err := store.Put(context.Background(), residency.ResidencyPolicy{
		Tenant:         "acme",
		Primary:        "us-east-1",
		AllowedRegions: []residency.Region{"us-east-1"},
	})
	if err != nil {
		t.Fatalf("store.Put: %v", err)
	}
	enf, err := residency.NewDefaultEnforcer(store, residency.NewFakeSink())
	if err != nil {
		t.Fatalf("NewDefaultEnforcer: %v", err)
	}
	return enf
}

func testKey(s string) []byte {
	k := make([]byte, 32)
	copy(k, s)
	return k
}

func testPipeline(t *testing.T) *result.Pipeline {
	t.Helper()
	kr := result.NewMemoryKeyring(nil)
	if _, err := kr.Rotate("acme", testKey("key-bytes-for-federation-test")); err != nil {
		t.Fatalf("keyring rotate: %v", err)
	}
	return result.NewPipeline(
		result.NewColumnRedactor(kr, nil),
		result.NewScrubber(result.DefaultPatterns(), 50_000_000),
		result.NewRowFilter(),
		result.NewLimiter(result.LimitsConfig{MaxBytes: 1 << 30, MaxRows: 1 << 30}),
		result.NewHasher(false),
	)
}

func testMeta() result.PolicyMeta {
	return result.PolicyMeta{
		Tenant:        "acme",
		PolicyVersion: 1,
		Rules: []result.RedactionRule{
			{Column: "email", Action: result.ActionHash},
		},
	}
}

func testLeg() Leg {
	return Leg{
		Source: "crm",
		Query: core.Query{
			Source:    "crm",
			Target:    "contacts",
			Operation: core.OperationSelect,
			Limit:     100,
		},
	}
}

func testDeps(ad *countingAdapter) LegDeps {
	return LegDeps{
		Adapter: ad,
		Conn:    fakeConn{},
		Region:  residency.Region("us-east-1"),
		Op:      readOp(),
		Caller:  readerCaller(),
		Meta:    testMeta(),
	}
}

func wantCode(t *testing.T, err error, code core.ErrorCode) {
	t.Helper()
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != code {
		t.Fatalf("want %v, got %v", code, err)
	}
}

func findField(rows []result.Row, name string) bool {
	for _, r := range rows {
		for _, c := range r.Columns {
			if c.Name == name {
				return true
			}
		}
	}
	return false
}

func TestExecuteLeg_HappyPath(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGate(t, allowYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	lr, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), testDeps(ad), 100)
	if err != nil {
		t.Fatalf("executeLeg: %v", err)
	}
	if lr.Source != "crm" {
		t.Fatalf("Source = %q, want crm", lr.Source)
	}
	if len(lr.Rows) != 2 {
		t.Fatalf("rows = %d, want 2", len(lr.Rows))
	}
	if lr.ContentSHA == "" {
		t.Fatal("ContentSHA must be non-empty")
	}
	if ad.streamCalls.Load() != 1 {
		t.Fatalf("streamCalls = %d, want 1", ad.streamCalls.Load())
	}
}

func TestExecuteLeg_GateChecksTheLegsTableNotTheTemplates(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGate(t, allowYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}

	leg := testLeg()
	leg.Query.Target = "salaries"

	_, err := executeLeg(context.Background(), g, testPrincipal, leg, testDeps(ad), 100)
	wantCode(t, err, core.PERMISSION_DENIED)
	if ad.streamCalls.Load() != 0 {
		t.Fatal("a table no rule allows must not reach the backend")
	}
}

func TestExecuteLeg_TemplateOpIsNotMutated(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGate(t, allowYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}

	d := testDeps(ad)
	d.Op = readOpFor("crm")
	leg := testLeg()
	leg.Query.Projection = []string{"id", "email"}

	if _, err := executeLeg(context.Background(), g, testPrincipal, leg, d, 100); err != nil {
		t.Fatalf("executeLeg: %v", err)
	}
	if d.Op.Table != "" || len(d.Op.Columns) != 0 {
		t.Fatalf("the per-source template was mutated: %+v", d.Op)
	}
}

func TestExecuteLeg_RefusesADepsTemplateForAnotherSource(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGate(t, allowYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}

	d := testDeps(ad)
	d.Op.Source = "payroll"
	_, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), d, 100)
	wantCode(t, err, core.INTERNAL_ERROR)
	if ad.streamCalls.Load() != 0 {
		t.Fatal("a mis-wired Deps must not reach the backend")
	}
}

func TestExecuteLeg_GateDenySkipsBackend(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGate(t, denyYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	_, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), testDeps(ad), 100)
	wantCode(t, err, core.PERMISSION_DENIED)
	if ad.streamCalls.Load() != 0 {
		t.Fatal("backend MUST NOT be touched after gate deny")
	}
}

func TestExecuteLeg_ResidencyDenyFirst(t *testing.T) {
	ad := &countingAdapter{}
	g := Governors{Gate: nil, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	d := testDeps(ad)
	d.Region = residency.Region("eu-west-1")
	_, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), d, 100)
	wantCode(t, err, core.RESIDENCY_VIOLATION)
	if ad.streamCalls.Load() != 0 {
		t.Fatal("backend MUST NOT be touched after residency deny")
	}
}

func TestExecuteLeg_NilEnforcerFailsClosed(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGate(t, allowYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: nil, Pipeline: testPipeline(t)}
	_, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), testDeps(ad), 100)
	wantCode(t, err, core.INTERNAL_ERROR)
	if ad.streamCalls.Load() != 0 {
		t.Fatal("backend MUST NOT be touched with nil enforcer")
	}
}

func TestExecuteLeg_NilPipelineFailsClosed(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGate(t, allowYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: nil, Permits: testPool(t)}
	_, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), testDeps(ad), 100)
	wantCode(t, err, core.INTERNAL_ERROR)
}

func TestExecuteLeg_NilPolicyServiceFailsClosed(t *testing.T) {
	ad := &countingAdapter{}
	gate, _ := buildGate(t, allowYAML)
	g := Governors{Gate: gate, Policy: nil, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	_, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), testDeps(ad), 100)
	wantCode(t, err, core.INTERNAL_ERROR)
	if ad.streamCalls.Load() != 0 {
		t.Fatal("backend MUST NOT be touched with nil policy service")
	}
}

func TestExecuteLeg_GateMandatedRedaction(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGate(t, redactYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	d := testDeps(ad)
	d.Meta.Rules = nil
	lr, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), d, 100)
	if err != nil {
		t.Fatalf("executeLeg: %v", err)
	}
	if len(lr.Rows) != 2 {
		t.Fatalf("rows = %d, want 2", len(lr.Rows))
	}
	if findField(lr.Rows, "email") {
		t.Fatal("gate-mandated redact column email leaked to output")
	}

	d = testDeps(ad)
	d.Meta.Rules = []result.RedactionRule{{Column: "email", Action: result.ActionNone}}
	lr, err = executeLeg(context.Background(), g, testPrincipal, testLeg(), d, 100)
	if err != nil {
		t.Fatalf("executeLeg (ActionNone shadow): %v", err)
	}
	if findField(lr.Rows, "email") {
		t.Fatal("ActionNone caller rule shadowed the gate mandate")
	}
}

func TestExecuteLeg_DirectiveMismatchFailsClosed(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGateTenant(t, redactYAML, "other_tenant")
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	_, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), testDeps(ad), 100)
	wantCode(t, err, core.FEATURE_DISABLED)
	if ad.streamCalls.Load() != 0 {
		t.Fatal("backend MUST NOT be touched when directives are unresolvable")
	}
}

func TestExecuteLeg_GateRowFilterMandateAutoApplied(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGate(t, rowFilterYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}

	lr, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), testDeps(ad), 100)
	if err != nil {
		t.Fatalf("executeLeg: %v", err)
	}
	if len(lr.Rows) != 1 {
		t.Fatalf("rows = %d, want 1 (status=open only, mandate auto-applied)", len(lr.Rows))
	}

	leg := testLeg()
	leg.Residual = []core.FilterNode{{
		Op: core.FilterOpEq, Field: "id",
		Values: []core.FilterValue{core.NewInt64FilterValue(2)},
	}}
	lr, err = executeLeg(context.Background(), g, testPrincipal, leg, testDeps(ad), 100)
	if err != nil {
		t.Fatalf("executeLeg with mandate+residual: %v", err)
	}
	if len(lr.Rows) != 0 {
		t.Fatalf("rows = %d, want 0 (status=open AND id=2 matches nothing)", len(lr.Rows))
	}
}

func TestExecuteLeg_ResidualAppliedInPlane(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGate(t, allowYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	leg := testLeg()
	leg.Residual = []core.FilterNode{{
		Op: core.FilterOpEq, Field: "status",
		Values: []core.FilterValue{core.NewStringFilterValue("open")},
	}}
	lr, err := executeLeg(context.Background(), g, testPrincipal, leg, testDeps(ad), 100)
	if err != nil {
		t.Fatalf("executeLeg: %v", err)
	}
	if len(lr.Rows) != 1 {
		t.Fatalf("rows = %d, want 1 (residual status=open)", len(lr.Rows))
	}
	if lr.ContentSHA == "" {
		t.Fatal("ContentSHA must be non-empty")
	}
}

func TestExecuteLeg_MaxRowsFailsClosed(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGate(t, allowYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	_, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), testDeps(ad), 1)
	wantCode(t, err, core.RESULT_TOO_LARGE)
}

const twoSourceYAML = `
schema_version: 1
agents:
  reader:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
      hr:
        operations:
          - verb: read
            tables: [contacts]
`

const denyHRYAML = `
schema_version: 1
agents:
  reader:
    deny:
      - source: hr
        reason: blocked
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
      hr:
        operations:
          - verb: read
            tables: [contacts]
`

func legFor(source string) Leg {
	return Leg{
		Source: source,
		Query: core.Query{
			Source:    source,
			Target:    "contacts",
			Operation: core.OperationSelect,
			Limit:     100,
		},
	}
}

func depsFor(ad *countingAdapter, source string) LegDeps {
	return LegDeps{
		Adapter: ad,
		Conn:    fakeConn{},
		Region:  residency.Region("us-east-1"),
		Op:      policy.Operation{Verb: policy.VerbRead, Source: source, Table: "contacts"},
		Caller:  readerCaller(),
		Meta:    testMeta(),
	}
}

func TestExecuteLegs_ConcurrentBothReturn(t *testing.T) {
	crm, hr := &countingAdapter{}, &countingAdapter{}
	gate, svc := buildGate(t, twoSourceYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	legs := []Leg{legFor("crm"), legFor("hr")}
	deps := []LegDeps{depsFor(crm, "crm"), depsFor(hr, "hr")}
	out, err := executeLegs(context.Background(), g, testPrincipal, legs, deps, 100)
	if err != nil {
		t.Fatalf("executeLegs: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("legs returned = %d, want 2", len(out))
	}
	if out[0].Source != "crm" || out[1].Source != "hr" {
		t.Fatalf("leg order = %q,%q, want crm,hr", out[0].Source, out[1].Source)
	}
	for _, lr := range out {
		if len(lr.Rows) != 2 || lr.ContentSHA == "" {
			t.Fatalf("leg %s: rows=%d sha=%q", lr.Source, len(lr.Rows), lr.ContentSHA)
		}
	}
}

func TestExecuteLegs_OneDenyNoPartial(t *testing.T) {
	crm, hr := &countingAdapter{}, &countingAdapter{}
	gate, svc := buildGate(t, denyHRYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	legs := []Leg{legFor("crm"), legFor("hr")}
	deps := []LegDeps{depsFor(crm, "crm"), depsFor(hr, "hr")}
	out, err := executeLegs(context.Background(), g, testPrincipal, legs, deps, 100)
	wantCode(t, err, core.PERMISSION_DENIED)
	if out != nil {
		t.Fatalf("partial rows returned on deny: %v", out)
	}
	if hr.streamCalls.Load() != 0 {
		t.Fatal("denied leg MUST NOT touch its backend")
	}
}

func TestExecuteLegs_MissingDepsFailsClosed(t *testing.T) {
	crm := &countingAdapter{}
	gate, svc := buildGate(t, twoSourceYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	legs := []Leg{legFor("crm"), legFor("hr")}
	deps := []LegDeps{depsFor(crm, "crm")}
	_, err := executeLegs(context.Background(), g, testPrincipal, legs, deps, 100)
	wantCode(t, err, core.SOURCE_UNAVAILABLE)
	if crm.streamCalls.Load() != 0 {
		t.Fatal("no backend may be touched when the plan is unexecutable")
	}
}

func TestToRow_KindMapping(t *testing.T) {
	when := time.Date(2026, 7, 2, 1, 2, 3, 0, time.UTC)
	cols := []string{"n", "s", "i", "f", "b", "by", "t", "other"}
	row := toRow(cols, []any{nil, "s", int64(1), 2.5, true, []byte("x"), when, uint64(1 << 63)}, nil)
	want := []result.ColumnKind{
		result.KindNull, result.KindString, result.KindInt64, result.KindFloat64,
		result.KindBool, result.KindBytes, result.KindTime, result.KindString,
	}
	for i, k := range want {
		if row.Columns[i].Kind != k {
			t.Fatalf("col %d: want kind %v, got %v", i, k, row.Columns[i].Kind)
		}
	}
	if !row.Columns[0].Value.IsNull || row.Columns[7].Value.StringVal != "9223372036854775808" {
		t.Fatalf("value mapping wrong: %+v", row.Columns)
	}
	short := toRow([]string{"a"}, []any{"v1", "v2"}, nil)
	if short.Columns[1].Name != "" || short.Columns[1].Value.StringVal != "v2" {
		t.Fatalf("overflow column mis-mapped: %+v", short.Columns)
	}
}

func TestAsCoreError(t *testing.T) {
	typed := core.New(core.PERMISSION_DENIED, "x")
	if asCoreError(typed) != typed {
		t.Fatal("typed errors must pass through unchanged")
	}
	wantCode(t, asCoreError(errors.New("raw")), core.INTERNAL_ERROR)
}

func TestIsCanceled_PlainErrorFalse(t *testing.T) {
	if isCanceled(errors.New("nope")) {
		t.Fatal("plain errors are not cancellations")
	}
}

func TestResolveDirectives_Misses(t *testing.T) {
	if cols, rf, err := resolveDirectives(nil, readerCaller(), readOp()); cols != nil || rf.Root.Op != core.FilterOpUnspecified || err != nil {
		t.Fatal("nil service must resolve nothing")
	}
	_, svc := buildGate(t, allowYAML)
	other := readerCaller()
	other.Role = "other"
	if cols, rf, err := resolveDirectives(svc, other, readOp()); cols != nil || rf.Root.Op != core.FilterOpUnspecified || err != nil {
		t.Fatal("role without a bundle must resolve nothing")
	}
}

type noReaderStream struct{}

func (noReaderStream) Next(context.Context) bool { return false }
func (noReaderStream) Err() error                { return nil }
func (noReaderStream) Close() error              { return nil }

type noReaderAdapter struct{ countingAdapter }

func (a *noReaderAdapter) Stream(context.Context, core.Connection, core.Query) (core.ResultStream, error) {
	return noReaderStream{}, nil
}

type errStreamAdapter struct{ countingAdapter }

func (a *errStreamAdapter) Stream(context.Context, core.Connection, core.Query) (core.ResultStream, error) {
	return &fakeStream{err: errors.New("wire dropped")}, nil
}

func TestDrainRows_FailsClosed(t *testing.T) {
	q := testLeg().Query
	_, _, err := drainRows(context.Background(), &noReaderAdapter{}, fakeConn{}, q, 10, nil, "crm")
	wantCode(t, err, core.FEATURE_DISABLED)
	_, _, err = drainRows(context.Background(), &errStreamAdapter{}, fakeConn{}, q, 10, nil, "crm")
	wantCode(t, err, core.INTERNAL_ERROR)
	rows, _, err := drainRows(context.Background(), &countingAdapter{}, fakeConn{}, q, maxRowsCeiling+1, nil, "crm")
	if err != nil || len(rows) != 2 {
		t.Fatalf("clamped drain must still work: %v %d", err, len(rows))
	}
}

type stubRedactions struct {
	rules []result.RedactionRule
	err   error
	seen  struct{ tenant, source, table string }
}

func (s *stubRedactions) ColumnRedactions(_ context.Context, tenant, source, table string) ([]result.RedactionRule, error) {
	s.seen.tenant, s.seen.source, s.seen.table = tenant, source, table
	return s.rules, s.err
}

func TestExecuteLeg_DeclaredRedactionReachesTheRows(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGate(t, allowYAML)
	src := &stubRedactions{rules: []result.RedactionRule{{Column: "status", Action: result.ActionNull}}}
	g := Governors{
		Gate: gate, Policy: svc, Enforcer: newEnforcer(t),
		Pipeline: testPipeline(t), Permits: testPool(t), Redactions: src,
	}

	lr, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), testDeps(ad), 100)
	if err != nil {
		t.Fatalf("executeLeg: %v", err)
	}
	if src.seen.table != "contacts" || src.seen.source != "crm" || src.seen.tenant != "acme" {
		t.Fatalf("redaction lookup = %+v, want the leg's own coordinates", src.seen)
	}
	if len(lr.Rows) == 0 {
		t.Fatal("no rows")
	}
	for _, row := range lr.Rows {
		for _, col := range row.Columns {
			if col.Name == "status" && col.Kind != result.KindNull {
				t.Fatalf("status = %v (kind %v), want the declared NULL redaction applied", col.Value, col.Kind)
			}
		}
	}
}

func TestExecuteLeg_UnreadableRedactionsFailTheLeg(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGate(t, allowYAML)
	g := Governors{
		Gate: gate, Policy: svc, Enforcer: newEnforcer(t),
		Pipeline: testPipeline(t), Permits: testPool(t),
		Redactions: &stubRedactions{err: errors.New("schema unavailable")},
	}

	_, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), testDeps(ad), 100)
	wantCode(t, err, core.INTERNAL_ERROR)
}

func TestExecuteLeg_TypedRedactionLookupErrorKeepsItsCode(t *testing.T) {
	gate, svc := buildGate(t, allowYAML)
	g := Governors{
		Gate: gate, Policy: svc, Enforcer: newEnforcer(t),
		Pipeline: testPipeline(t), Permits: testPool(t),
		Redactions: &stubRedactions{err: core.New(core.PERMISSION_DENIED, "introspect denied")},
	}

	_, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), testDeps(&countingAdapter{}), 100)
	wantCode(t, err, core.PERMISSION_DENIED)
}

func TestExecuteLeg_AnExistingRuleBeatsTheDeclaration(t *testing.T) {
	emails := func(g Governors) []string {
		t.Helper()
		lr, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), testDeps(&countingAdapter{}), 100)
		if err != nil {
			t.Fatalf("executeLeg: %v", err)
		}
		var out []string
		for _, row := range lr.Rows {
			for _, col := range row.Columns {
				if col.Name == "email" {
					out = append(out, col.Value.StringVal)
				}
			}
		}
		if len(out) == 0 {
			t.Fatal("no email column in the result")
		}
		return out
	}

	gate, svc := buildGate(t, allowYAML)
	base := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	withDeclaration := base
	withDeclaration.Redactions = &stubRedactions{rules: []result.RedactionRule{
		{Column: "email", Action: result.ActionMask},
	}}

	before, after := emails(base), emails(withDeclaration)
	if len(before) != len(after) {
		t.Fatalf("row counts differ: %d vs %d", len(before), len(after))
	}
	for i := range before {
		if before[i] != after[i] {
			t.Fatalf("email[%d] changed from %q to %q: the declaration overrode a rule the request already carried",
				i, before[i], after[i])
		}
	}
}

func TestExecuteLeg_NoRedactionSourceIsNotAFailure(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGate(t, allowYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}

	if _, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), testDeps(ad), 100); err != nil {
		t.Fatalf("executeLeg with no redaction source: %v", err)
	}
}

func TestExecuteLeg_RedactResponseDropsTheColumn(t *testing.T) {
	run := func(yaml string) legRows {
		ad := &countingAdapter{}
		gate, svc := buildGate(t, yaml)
		g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
		d := testDeps(ad)
		d.Meta.Rules = nil
		lr, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), d, 100)
		if err != nil {
			t.Fatalf("executeLeg: %v", err)
		}
		return lr
	}
	lr := run(redactResponseYAML)
	if len(lr.Rows) != 2 || findField(lr.Rows, "email") {
		t.Fatalf("rows = %d, email present = %v; want 2 rows without email", len(lr.Rows), findField(lr.Rows, "email"))
	}
	if ex := run(redactYAML); lr.ContentSHA == "" || lr.ContentSHA != ex.ContentSHA {
		t.Fatalf("ContentSHA = %q, want the exclude run's %q", lr.ContentSHA, ex.ContentSHA)
	}
}

func TestExecuteLeg_RowFilterOnRedactResponseColumn(t *testing.T) {
	for _, proj := range [][]string{nil, {"id"}} {
		ad := &countingAdapter{}
		gate, svc := buildGate(t, redactResponseRowFilterYAML)
		g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
		leg := testLeg()
		leg.Query.Projection = proj
		lr, err := executeLeg(context.Background(), g, testPrincipal, leg, testDeps(ad), 100)
		if err != nil {
			t.Fatalf("projection %v: executeLeg: %v", proj, err)
		}
		if len(lr.Rows) != 1 || findField(lr.Rows, "status") {
			t.Fatalf("projection %v: rows = %d, status present = %v; want 1 row without status", proj, len(lr.Rows), findField(lr.Rows, "status"))
		}
	}
	ad := &countingAdapter{}
	gate, svc := buildGate(t, redactResponseRowFilterYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	leg := testLeg()
	leg.Residual = []core.FilterNode{{Op: core.FilterOpEq, Field: "status", Values: []core.FilterValue{core.NewStringFilterValue("open")}}}
	_, err := executeLeg(context.Background(), g, testPrincipal, leg, testDeps(ad), 100)
	wantCode(t, err, core.INVALID_QUERY)
}
