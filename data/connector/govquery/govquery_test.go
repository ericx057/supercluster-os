package govquery

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
	"github.com/ericx057/supercluster-dataplane/data/connector/ingest"
	"github.com/ericx057/supercluster-dataplane/data/lineage"
	"github.com/ericx057/supercluster-dataplane/data/policy"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

type fakeConn struct{}

func (fakeConn) ID() string   { return "fake-conn" }
func (fakeConn) Close() error { return nil }

type fakeStream struct {
	cols []string
	rows [][]any
	i    int
	err  error
}

func (s *fakeStream) Next(_ context.Context) bool {
	if s.err != nil {
		return false
	}
	if s.i >= len(s.rows) {
		return false
	}
	s.i++
	return true
}
func (s *fakeStream) Err() error        { return s.err }
func (s *fakeStream) Close() error      { return nil }
func (s *fakeStream) Columns() []string { return s.cols }
func (s *fakeStream) Row() []any        { return s.rows[s.i-1] }

type fakeAdapter struct {
	streamCalls *int
	newStream   func() (core.ResultStream, error)
}

func (a fakeAdapter) ID() core.AdapterID { return core.AdapterID("fake") }
func (a fakeAdapter) Version() string    { return "0.0.1" }
func (a fakeAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{}
}
func (a fakeAdapter) Connect(context.Context, core.ConnectionConfig) (core.Connection, error) {
	return fakeConn{}, nil
}
func (a fakeAdapter) Ping(context.Context, core.Connection) error { return nil }
func (a fakeAdapter) HealthCheck(context.Context, core.Connection) (core.Health, error) {
	return core.Health{}, nil
}
func (a fakeAdapter) Close(core.Connection) error { return nil }
func (a fakeAdapter) Introspect(context.Context, core.Connection) (core.Schema, error) {
	return core.Schema{}, nil
}
func (a fakeAdapter) Query(context.Context, core.Connection, core.Query) (core.Result, error) {
	return core.Result{}, core.New(core.FEATURE_DISABLED, "fake_no_query")
}
func (a fakeAdapter) Mutate(context.Context, core.Connection, core.Mutation) (core.Result, error) {
	return core.Result{}, core.New(core.FEATURE_DISABLED, "fake_read_only")
}
func (a fakeAdapter) Stream(context.Context, core.Connection, core.Query) (core.ResultStream, error) {
	if a.streamCalls != nil {
		*a.streamCalls++
	}
	return a.newStream()
}
func (a fakeAdapter) Transaction(context.Context, core.Connection, core.TxnFunc) error {
	return core.New(core.FEATURE_DISABLED, "fake_no_txn")
}
func (a fakeAdapter) Subscribe(context.Context, core.Connection, core.Subscription) (core.Watch, error) {
	return nil, core.New(core.FEATURE_DISABLED, "fake_no_subscribe")
}

func emailRows() func() (core.ResultStream, error) {
	return func() (core.ResultStream, error) {
		return &fakeStream{
			cols: []string{"id", "email"},
			rows: [][]any{
				{int64(1), "alice@example.com"},
				{int64(2), "bob@example.com"},
			},
		}, nil
	}
}

type captureEmitter struct{ recs []lineage.LinkRecord }

func (c *captureEmitter) Emit(_ context.Context, rec lineage.LinkRecord) error {
	c.recs = append(c.recs, rec)
	return nil
}

type captureAudit struct{ envs []audit.Envelope }

func (c *captureAudit) Append(_ context.Context, env audit.Envelope) error {
	c.envs = append(c.envs, env)
	return nil
}

type failEmitter struct{}

func (failEmitter) Emit(context.Context, lineage.LinkRecord) error {
	return errors.New("emit boom")
}

type failAudit struct{}

func (failAudit) Append(context.Context, audit.Envelope) error {
	return errors.New("append boom")
}

var _ ingest.LinkEmitter = (*captureEmitter)(nil)

const allowYAML = `
schema_version: 1
agents:
  reader:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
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

const rateLimitYAML = `
schema_version: 1
agents:
  reader:
    rate_limits:
      reads_per_min: 1
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
`

const approvalYAML = `
schema_version: 1
agents:
  reader:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
            approval_required:
              - op.verb == "read"
`

type nopApprovals struct{}

func (nopApprovals) Submit(context.Context, policy.ApprovalSubmission) (string, error) {
	return "appr_test", nil
}
func (nopApprovals) Decide(context.Context, string, string, string, string) error { return nil }
func (nopApprovals) DecideResolved(context.Context, string, string, policy.Resolution) error {
	return nil
}
func (nopApprovals) SweepExpired(context.Context) (int, error) { return 0, nil }

type nopAuditSink struct{}

func (nopAuditSink) OnDecision(context.Context, policy.PolicyDecisionEvent) error { return nil }

func buildGate(t *testing.T, yaml string, engineOpts ...policy.EngineOption) *policy.Gate {
	t.Helper()
	clk := policy.NewFakeClock(time.Date(2026, 6, 30, 12, 0, 0, 0, time.UTC))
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
	opts := append([]policy.EngineOption{
		policy.WithCELEnv(env),
		policy.WithEngineClock(clk),
		policy.WithApprovalBridge(policy.NewApprovalBridge(nopApprovals{}, clk)),
	}, engineOpts...)
	eng, err := policy.NewEngine(bundle, opts...)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	svc, err := policy.NewService(
		policy.WithServiceEngine(eng),
		policy.WithServiceKeyRegistry(policy.NewInMemoryKeyRegistry()),
		policy.WithServiceApprovals(policy.NewApprovalBridge(nopApprovals{}, clk)),
		policy.WithServiceAuditor(policy.NewAuditor(nopAuditSink{}, nil, nil, nil, clk)),
		policy.WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return policy.NewGate(svc)
}

func readerCaller() policy.Caller {
	return policy.Caller{AgentID: "agent-1", Role: "reader", TenantID: "acme"}
}

func readOp() policy.Operation {
	return policy.Operation{Verb: policy.VerbRead, Source: "crm", Table: "contacts"}
}

func pipeline(t *testing.T) *result.Pipeline {
	t.Helper()
	kr := result.NewMemoryKeyring(nil)
	if _, err := kr.Rotate("acme", testKey("key-bytes-for-govquery-test")); err != nil {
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

func testKey(s string) []byte {
	k := make([]byte, 32)
	copy(k, s)
	return k
}

func redactMeta() result.PolicyMeta {
	return result.PolicyMeta{
		Tenant: "acme",
		Rules:  []result.RedactionRule{{Column: "email", Action: result.ActionHash}},
	}
}

func baseInputs(t *testing.T, calls *int) (Inputs, *captureEmitter, *captureAudit) {
	t.Helper()
	emit := &captureEmitter{}
	aud := &captureAudit{}
	in := Inputs{
		Gate:     buildGate(t, allowYAML),
		Op:       readOp(),
		Caller:   readerCaller(),
		Adapter:  fakeAdapter{streamCalls: calls, newStream: emailRows()},
		Conn:     fakeConn{},
		Query:    core.Query{Source: "crm", Operation: core.OperationSelect, Target: "contacts"},
		Pipeline: pipeline(t),
		Meta:     redactMeta(),
		Lineage:  emit,
		Audit:    aud,
		Tenant:   "acme",
		Source:   "crm:contacts",
		MaxRows:  100,
	}
	return in, emit, aud
}

func TestGovernedRead_DenyNeverOpensAdapter(t *testing.T) {
	calls := 0
	in, _, _ := baseInputs(t, &calls)
	in.Gate = buildGate(t, denyYAML)

	_, err := GovernedRead(context.Background(), in)
	if err == nil {
		t.Fatal("expected PERMISSION_DENIED, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("err = %v, want PERMISSION_DENIED", err)
	}
	if calls != 0 {
		t.Fatalf("Stream called %d times on DENY, want 0", calls)
	}
}

func TestGovernedRead_AllowRedactsAndEmitsLineageAudit(t *testing.T) {
	calls := 0
	in, emit, aud := baseInputs(t, &calls)

	out, err := GovernedRead(context.Background(), in)
	if err != nil {
		t.Fatalf("GovernedRead: %v", err)
	}
	if calls != 1 {
		t.Fatalf("Stream called %d times, want 1", calls)
	}
	if !out.Result.Redacted {
		t.Fatal("Result.Redacted = false, want true (PII column must be redacted)")
	}
	if len(out.Result.RedactedColumns) == 0 {
		t.Fatalf("RedactedColumns empty, want the PII column redacted")
	}
	for _, row := range out.Rows {
		for _, col := range row.Columns {
			if col.Name == "email" && col.Value.StringVal == "alice@example.com" {
				t.Fatalf("raw PII survived redaction: %q", col.Value.StringVal)
			}
		}
	}
	if len(emit.recs) != 1 {
		t.Fatalf("lineage links = %d, want 1", len(emit.recs))
	}
	if emit.recs[0].Tenant != "acme" {
		t.Fatalf("lineage Tenant = %q, want acme", emit.recs[0].Tenant)
	}
	if len(aud.envs) != 1 {
		t.Fatalf("audit envelopes = %d, want 1", len(aud.envs))
	}
	if aud.envs[0].Tenant != "acme" {
		t.Fatalf("audit Tenant = %q, want acme", aud.envs[0].Tenant)
	}
	if aud.envs[0].Topic != audit.TopicDataResult {
		t.Fatalf("audit Topic = %q, want %q", aud.envs[0].Topic, audit.TopicDataResult)
	}
}

func TestGovernedRead_PipelineErrorPropagates(t *testing.T) {
	calls := 0
	in, emit, aud := baseInputs(t, &calls)
	in.Meta = result.PolicyMeta{
		Tenant: "acme",
		Rules:  []result.RedactionRule{{Column: "email", Action: result.RedactionAction(99)}},
	}
	_, err := GovernedRead(context.Background(), in)
	if err == nil {
		t.Fatal("expected pipeline error, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.INVALID_QUERY {
		t.Fatalf("err = %v, want INVALID_QUERY", err)
	}
	if len(emit.recs) != 0 || len(aud.envs) != 0 {
		t.Fatal("lineage/audit emitted despite pipeline failure (fail-closed violated)")
	}
}

func TestGovernedRead_DrainExceedsMaxRows(t *testing.T) {
	calls := 0
	in, _, _ := baseInputs(t, &calls)
	in.MaxRows = 1
	_, err := GovernedRead(context.Background(), in)
	if err == nil {
		t.Fatal("expected RESULT_TOO_LARGE, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.RESULT_TOO_LARGE {
		t.Fatalf("err = %v, want RESULT_TOO_LARGE", err)
	}
}

func TestGovernedRead_RateLimitedPassesThrough(t *testing.T) {
	calls := 0
	in, _, _ := baseInputs(t, &calls)
	rl := policy.NewRateLimiter(policy.WithRateLimiterClock(
		policy.NewFakeClock(time.Date(2026, 6, 30, 12, 0, 0, 0, time.UTC))))
	gate := buildGate(t, rateLimitYAML, policy.WithRateLimiter(rl))
	in.Gate = gate

	if _, err := GovernedRead(context.Background(), in); err != nil {
		t.Fatalf("first call: %v", err)
	}
	in2, _, _ := baseInputs(t, &calls)
	in2.Gate = gate
	_, err := GovernedRead(context.Background(), in2)
	if err == nil {
		t.Fatal("expected RATE_LIMITED, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.RATE_LIMITED {
		t.Fatalf("err = %v, want RATE_LIMITED", err)
	}
}

func TestGovernedRead_ApprovalRequiredPassesThrough(t *testing.T) {
	calls := 0
	in, _, _ := baseInputs(t, &calls)
	in.Gate = buildGate(t, approvalYAML)
	_, err := GovernedRead(context.Background(), in)
	if err == nil {
		t.Fatal("expected APPROVAL_REQUIRED, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.APPROVAL_REQUIRED {
		t.Fatalf("err = %v, want APPROVAL_REQUIRED", err)
	}
	if calls != 0 {
		t.Fatalf("Stream called %d times on APPROVAL_REQUIRED, want 0", calls)
	}
}

func TestGovernedRead_NilPipeline(t *testing.T) {
	calls := 0
	in, _, _ := baseInputs(t, &calls)
	in.Pipeline = nil
	_, err := GovernedRead(context.Background(), in)
	if err == nil {
		t.Fatal("expected INTERNAL_ERROR, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("err = %v, want INTERNAL_ERROR", err)
	}
}

func TestGovernedRead_NonRowReaderStream(t *testing.T) {
	calls := 0
	in, _, _ := baseInputs(t, &calls)
	in.Adapter = fakeAdapter{streamCalls: &calls, newStream: func() (core.ResultStream, error) {
		return bareStream{}, nil
	}}
	_, err := GovernedRead(context.Background(), in)
	if err == nil {
		t.Fatal("expected FEATURE_DISABLED, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.FEATURE_DISABLED {
		t.Fatalf("err = %v, want FEATURE_DISABLED", err)
	}
}

func TestGovernedRead_StreamOpenError(t *testing.T) {
	calls := 0
	in, _, _ := baseInputs(t, &calls)
	in.Adapter = fakeAdapter{streamCalls: &calls, newStream: func() (core.ResultStream, error) {
		return nil, core.New(core.SOURCE_UNAVAILABLE, "stream_open_boom")
	}}
	_, err := GovernedRead(context.Background(), in)
	if err == nil {
		t.Fatal("expected stream open error, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("err = %v, want SOURCE_UNAVAILABLE", err)
	}
}

func TestGovernedRead_StreamDrainError(t *testing.T) {
	calls := 0
	in, _, _ := baseInputs(t, &calls)
	in.Adapter = fakeAdapter{streamCalls: &calls, newStream: func() (core.ResultStream, error) {
		return &fakeStream{cols: []string{"id"}, err: core.New(core.INTERNAL_ERROR, "drain_boom")}, nil
	}}
	_, err := GovernedRead(context.Background(), in)
	if err == nil {
		t.Fatal("expected drain error, got nil")
	}
	if _, ok := err.(*core.Error); !ok {
		t.Fatalf("err = %T, want *core.Error", err)
	}
}

func TestGovernedRead_LineageBuildError_FailsClosedBeforeAudit(t *testing.T) {
	calls := 0
	in, _, aud := baseInputs(t, &calls)
	in.Source = ""
	_, err := GovernedRead(context.Background(), in)
	if err == nil {
		t.Fatal("expected lineage build error, got nil")
	}
	if len(aud.envs) != 0 {
		t.Fatal("audit emitted despite lineage build failure (fail-closed violated)")
	}
}

func TestGovernedRead_LineageEmitError(t *testing.T) {
	calls := 0
	in, _, aud := baseInputs(t, &calls)
	in.Lineage = failEmitter{}
	_, err := GovernedRead(context.Background(), in)
	if err == nil {
		t.Fatal("expected lineage emit error, got nil")
	}
	if len(aud.envs) != 0 {
		t.Fatal("audit emitted despite lineage failure (ordering/fail-closed violated)")
	}
}

func TestGovernedRead_AuditAppendError(t *testing.T) {
	calls := 0
	in, _, _ := baseInputs(t, &calls)
	in.Audit = failAudit{}
	_, err := GovernedRead(context.Background(), in)
	if err == nil {
		t.Fatal("expected audit append error, got nil")
	}
}

func TestGovernedRead_StreamDrainError_NonCore_WrappedInternal(t *testing.T) {
	calls := 0
	in, _, _ := baseInputs(t, &calls)
	in.Adapter = fakeAdapter{streamCalls: &calls, newStream: func() (core.ResultStream, error) {
		return &fakeStream{cols: []string{"id"}, err: errors.New("plain drain boom")}, nil
	}}
	_, err := GovernedRead(context.Background(), in)
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("err = %v, want INTERNAL_ERROR", err)
	}
}

func TestGovernedRead_AllValueKinds_DrainAndRedact(t *testing.T) {
	calls := 0
	in, _, _ := baseInputs(t, &calls)
	in.Meta = result.PolicyMeta{Tenant: "acme"}
	in.Adapter = fakeAdapter{streamCalls: &calls, newStream: func() (core.ResultStream, error) {
		return &fakeStream{
			cols: []string{"i", "f", "b", "s", "by", "tm", "nul"},
			rows: [][]any{
				{int64(7), 1.5, true, "txt", []byte{1, 2, 3}, time.Unix(0, 0).UTC(), nil},
			},
		}, nil
	}}
	out, err := GovernedRead(context.Background(), in)
	if err != nil {
		t.Fatalf("GovernedRead: %v", err)
	}
	if len(out.Rows) != 1 || len(out.Rows[0].Columns) != 7 {
		t.Fatalf("drained rows = %+v, want 1 row x 7 cols", out.Rows)
	}
	if out.Result.ContentSHA256 == "" {
		t.Fatal("ContentSHA256 empty; row not processed")
	}
}

func TestGovernedRead_UnknownValueKind_StringifiesViaDefault(t *testing.T) {
	calls := 0
	in, _, _ := baseInputs(t, &calls)
	in.Meta = result.PolicyMeta{Tenant: "acme"}
	in.Adapter = fakeAdapter{streamCalls: &calls, newStream: func() (core.ResultStream, error) {
		return &fakeStream{cols: []string{"weird"}, rows: [][]any{{42}}}, nil
	}}
	out, err := GovernedRead(context.Background(), in)
	if err != nil {
		t.Fatalf("GovernedRead: %v", err)
	}
	col := out.Rows[0].Columns[0]
	if col.Kind != result.KindString || col.Value.StringVal != "42" {
		t.Fatalf("default arm = %v/%q, want KindString/\"42\"", col.Kind, col.Value.StringVal)
	}
}

func TestGovernedRead_ClampsUnboundedMaxRows(t *testing.T) {
	var calls int
	in, _, _ := baseInputs(t, &calls)
	rows := make([][]any, maxRowsCeiling+1)
	for i := range rows {
		rows[i] = []any{int64(i), "x@example.com"}
	}
	in.Adapter = fakeAdapter{streamCalls: &calls, newStream: func() (core.ResultStream, error) {
		return &fakeStream{cols: []string{"id", "email"}, rows: rows}, nil
	}}
	in.MaxRows = 1 << 30

	_, err := GovernedRead(context.Background(), in)
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.RESULT_TOO_LARGE {
		t.Fatalf("expected *core.Error RESULT_TOO_LARGE from clamp, got %v", err)
	}
}

type bareStream struct{}

func (bareStream) Next(context.Context) bool { return false }
func (bareStream) Err() error                { return nil }
func (bareStream) Close() error              { return nil }

func TestGovernedRead_AuditCarriesTheOwner(t *testing.T) {
	const owner = "0123456789abcdef0123456789abcdef"
	calls := 0
	in, _, aud := baseInputs(t, &calls)
	in.Caller.Owner = owner
	if _, err := GovernedRead(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if len(aud.envs) != 1 || aud.envs[0].OwnerUserID != owner {
		t.Fatalf("audit envelope must carry the owner: %+v", aud.envs)
	}
}
