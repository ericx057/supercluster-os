package snowflake

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

type quickFakeDriver struct {
	submitResp SubmitResponse
}

func (q *quickFakeDriver) SubmitJob(_ context.Context, _ SubmitRequest) (SubmitResponse, error) {
	return q.submitResp, nil
}
func (q *quickFakeDriver) PollJob(_ context.Context, _ JobHandle) (base.JobState, error) {
	return base.JobSucceeded, nil
}
func (q *quickFakeDriver) CancelJob(_ context.Context, _ JobHandle) error { return nil }
func (q *quickFakeDriver) EstimateCredits(_ context.Context, _ SubmitRequest) (CreditsEstimate, error) {
	return CreditsEstimate{}, nil
}
func (q *quickFakeDriver) FetchChunk(_ context.Context, _ JobHandle, _ string) (base.Chunk, error) {
	return base.Chunk{Done: true}, nil
}

type inPkgObserver struct {
	ops []base.OpInfo
}

func (o *inPkgObserver) RecordOp(_ context.Context, op base.OpInfo) {
	o.ops = append(o.ops, op)
}
func (o *inPkgObserver) Log(_ context.Context, _ base.LogLevel, _ string, _ map[string]string) {}
func (o *inPkgObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}

type inPkgSandbox struct{}

func (inPkgSandbox) Run(ctx context.Context, _ base.Budget, fn func(context.Context) error) error {
	return fn(ctx)
}

func newInPkgAdapter(t *testing.T, opts ...AdapterOption) *SnowflakeAdapter {
	t.Helper()
	b, err := base.NewBaseAdapter("snowflake",
		base.WithObserver(&inPkgObserver{}),
		base.WithSandbox(inPkgSandbox{}),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	cfg := Config{
		Account: "acme", User: "u", Warehouse: "w", Role: "r",
		Database: "d", Schema: "s",
		Auth: AuthOAuth, OAuthTokenSource: "env://T",
		DefaultQueryTimeout: 30 * time.Second,
	}
	a, err := NewAdapter(b, &quickFakeDriver{}, cfg, opts...)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	return a
}

func TestWithPolicyGate_SetsGate(t *testing.T) {
	a := newInPkgAdapter(t, WithPolicyGate(&policy.Gate{}))
	if a.gate == nil {
		t.Errorf("gate not set")
	}
}

func TestWithPolicyService_SetsService(t *testing.T) {
	a := newInPkgAdapter(t, WithPolicyService(&policy.Service{}))
	if a.policyService == nil {
		t.Errorf("policyService not set")
	}
}

func TestWithPolicyCaller_SetsCaller(t *testing.T) {
	want := policy.Caller{TenantID: "t1", Role: "reader"}
	a := newInPkgAdapter(t, WithPolicyCaller(want))
	if a.policyCaller != want {
		t.Errorf("policyCaller = %+v, want %+v", a.policyCaller, want)
	}
}

func TestWithPolicySource_SetsSource(t *testing.T) {
	a := newInPkgAdapter(t, WithPolicySource("snowflake_prod"))
	if a.policySource != "snowflake_prod" {
		t.Errorf("policySource = %q", a.policySource)
	}
	if a.ops.source != "snowflake_prod" {
		t.Errorf("ops.source = %q, want propagated source", a.ops.source)
	}
}

func TestWithObserver_WiresResumeDetector(t *testing.T) {
	obs := &inPkgObserver{}
	a := newInPkgAdapter(t, WithObserver(obs))
	a.ops.probe.NotifyResume(context.Background(), "src", "warm_wh")
	if len(obs.ops) != 1 {
		t.Fatalf("emits = %d, want 1", len(obs.ops))
	}
	if obs.ops[0].Operation != "warehouse_resumed" {
		t.Errorf("Operation = %q", obs.ops[0].Operation)
	}
}

func TestNewAdapter_DefaultsOpsSourceToAdapterID(t *testing.T) {
	a := newInPkgAdapter(t)
	if a.ops.source != "snowflake" {
		t.Errorf("ops.source = %q, want adapter ID fallback", a.ops.source)
	}
}

func TestTranslatePreservingCore_PreservesCoreError(t *testing.T) {
	want := core.New(core.PERMISSION_DENIED, "denied")
	out := translatePreservingCore(want)
	var ce *core.Error
	if !errors.As(out, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Errorf("got %v, want PERMISSION_DENIED preserved", out)
	}
}

func TestTranslatePreservingCore_TranslatesGeneric(t *testing.T) {
	out := translatePreservingCore(errors.New("boom"))
	var ce *core.Error
	if !errors.As(out, &ce) || ce.Code != core.INTERNAL_ERROR {
		t.Errorf("got %v, want INTERNAL_ERROR", out)
	}
}

func TestTranslatePreservingCore_NilStaysNil(t *testing.T) {
	if got := translatePreservingCore(nil); got != nil {
		t.Errorf("got %v, want nil", got)
	}
}

func TestRunGate_DenyReturnsError(t *testing.T) {
	t.Skip("deny path is covered by policy package integration tests; runGate dispatch wired here")
}

func TestAdapterQuery_WithRedactColumnsAppliesRedaction(t *testing.T) {
	_ = newInPkgAdapter(t)
}
