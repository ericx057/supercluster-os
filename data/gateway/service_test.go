package gateway_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	gateway "github.com/ericx057/supercluster-dataplane/data/gateway"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

type fakeProf struct {
	metrics []gateway.Metric
	err     error
}

func (f fakeProf) Profile(_ context.Context, _, _, _, _ string, _ int64) ([]gateway.Metric, error) {
	return f.metrics, f.err
}

type fakePrev struct {
	preview gateway.Preview
	err     error
}

func (f fakePrev) Preview(_ context.Context, _, _, _ string, _ int64) (gateway.Preview, error) {
	return f.preview, f.err
}

type fakeStat struct {
	js  gateway.JobStatus
	err error
}

func (f fakeStat) Status(_ context.Context, _, _ string) (gateway.JobStatus, error) {
	return f.js, f.err
}

type fakeFed struct {
	gotTenant string
	result    gateway.FederatedResult
	schema    gateway.UnifiedSchema
	err       error

	wire       string
	gotQuery   gateway.FederatedQuery
	gotParents []string
	gotTo      string
	gotWire    string
	gotSpend   gateway.ParcelSpendRequest
}

func (f *fakeFed) FederatedQuery(_ context.Context, p agent.Principal, q gateway.FederatedQuery) (gateway.FederatedResult, error) {
	f.gotTenant = p.Tenant
	f.gotQuery = q
	return f.result, f.err
}

func (f *fakeFed) Catalog(_ context.Context, p agent.Principal) (gateway.UnifiedSchema, error) {
	f.gotTenant = p.Tenant
	return f.schema, f.err
}

func (f *fakeFed) ParcelIssue(_ context.Context, p agent.Principal, q gateway.FederatedQuery) (string, error) {
	f.gotTenant = p.Tenant
	f.gotQuery = q
	return f.wire, f.err
}

func (f *fakeFed) ParcelHandoff(_ context.Context, p agent.Principal, parents []string, to string) (string, error) {
	f.gotTenant = p.Tenant
	f.gotParents, f.gotTo = parents, to
	return f.wire, f.err
}

func (f *fakeFed) ParcelOpen(_ context.Context, p agent.Principal, wire string) (gateway.FederatedResult, error) {
	f.gotTenant = p.Tenant
	f.gotWire = wire
	return f.result, f.err
}

func (f *fakeFed) ParcelDelegate(_ context.Context, p agent.Principal, _ []string, to string) (string, error) {
	f.gotTenant = p.Tenant
	f.gotTo = to
	return f.wire, f.err
}

func (f *fakeFed) ParcelSpend(_ context.Context, p agent.Principal, req gateway.ParcelSpendRequest) (gateway.FederatedResult, error) {
	f.gotTenant = p.Tenant
	f.gotWire = req.Wire
	f.gotSpend = req
	return f.result, f.err
}

type recordingProf struct {
	gotTenant string
}

func (r *recordingProf) Profile(_ context.Context, tenant, _, _, _ string, _ int64) ([]gateway.Metric, error) {
	r.gotTenant = tenant
	return nil, nil
}

type recordingPrev struct {
	gotTenant string
}

func (r *recordingPrev) Preview(_ context.Context, tenant, _, _ string, _ int64) (gateway.Preview, error) {
	r.gotTenant = tenant
	return gateway.Preview{}, nil
}

type recordingStat struct {
	gotTenant string
}

func (r *recordingStat) Status(_ context.Context, tenant, _ string) (gateway.JobStatus, error) {
	r.gotTenant = tenant
	return gateway.JobStatus{ID: "j1", State: "running"}, nil
}

var ctx = context.Background()

func TestNewCore_NilProfilerFailsClosed(t *testing.T) {
	if _, err := gateway.NewCore("t", false, nil, fakePrev{}, fakeStat{}, &fakeFed{}); err == nil {
		t.Fatal("nil profiler must fail closed")
	}
}

func TestNewCore_NilPreviewerFailsClosed(t *testing.T) {
	if _, err := gateway.NewCore("t", false, fakeProf{}, nil, fakeStat{}, &fakeFed{}); err == nil {
		t.Fatal("nil previewer must fail closed")
	}
}

func TestNewCore_NilStatusReaderFailsClosed(t *testing.T) {
	if _, err := gateway.NewCore("t", false, fakeProf{}, fakePrev{}, nil, &fakeFed{}); err == nil {
		t.Fatal("nil status reader must fail closed")
	}
}

func TestNewCore_NilErrorIsInvalidQuery(t *testing.T) {
	_, err := gateway.NewCore("t", false, nil, fakePrev{}, fakeStat{}, &fakeFed{})
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("expected *core.Error, got %T", err)
	}
	if cerr.Code != core.INVALID_QUERY {
		t.Fatalf("expected INVALID_QUERY, got %v", cerr.Code)
	}
}

func TestCore_StatusDelegates(t *testing.T) {
	c, _ := gateway.NewCore("t", false, fakeProf{}, fakePrev{}, fakeStat{js: gateway.JobStatus{ID: "j1", State: "completed"}}, &fakeFed{})
	got, err := c.CleanJobStatus(ctx, gateway.StatusIn{Tenant: "t", JobID: "j1"})
	if err != nil || got.State != "completed" {
		t.Fatalf("got %v %v", got, err)
	}
}

func TestCore_ProfileDelegates(t *testing.T) {
	want := []gateway.Metric{{Family: "completeness", Column: "email", Value: 0.97, Passed: true}}
	c, _ := gateway.NewCore("t", false, fakeProf{metrics: want}, fakePrev{}, fakeStat{}, &fakeFed{})
	out, err := c.Profile(ctx, gateway.ProfileIn{
		Tenant:         "t",
		Source:         "s",
		Region:         "us-east-1",
		RulesetName:    "r",
		RulesetVersion: 1,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !reflect.DeepEqual(out.Metrics, want) {
		t.Fatalf("got %v want %v", out.Metrics, want)
	}
}

func TestCore_PreviewDelegates(t *testing.T) {
	want := gateway.Preview{TenantID: "t1", SourceID: "s1", SampleSize: 100}
	c, _ := gateway.NewCore("t", false, fakeProf{}, fakePrev{preview: want}, fakeStat{}, &fakeFed{})
	out, err := c.CleansePreview(ctx, gateway.PreviewIn{
		Tenant:     "t",
		OperatorID: "op1",
		Name:       "r",
		Version:    1,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !reflect.DeepEqual(out.Result, want) {
		t.Fatalf("got %v want %v", out.Result, want)
	}
}

func TestCore_BackendErrorPropagates(t *testing.T) {
	backendErr := core.New(core.SOURCE_UNAVAILABLE, "down")
	c, _ := gateway.NewCore("t", false, fakeProf{}, fakePrev{}, fakeStat{err: backendErr}, &fakeFed{})
	_, err := c.CleanJobStatus(ctx, gateway.StatusIn{Tenant: "t", JobID: "j1"})
	if err != backendErr {
		t.Fatalf("expected backend error unchanged, got %v", err)
	}
}

func TestCore_EmptyCallerTenantIsOverridden(t *testing.T) {
	stat := &recordingStat{}
	prof := &recordingProf{}
	prev := &recordingPrev{}

	c, err := gateway.NewCore("configured", false, prof, prev, stat, &fakeFed{})
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}

	_, err = c.CleanJobStatus(ctx, gateway.StatusIn{Tenant: "", JobID: "j1"})
	if err != nil {
		t.Fatalf("CleanJobStatus: unexpected error: %v", err)
	}
	if stat.gotTenant != "configured" {
		t.Errorf("CleanJobStatus: port received tenant %q, want %q", stat.gotTenant, "configured")
	}

	_, err = c.Profile(ctx, gateway.ProfileIn{Tenant: "", Source: "s"})
	if err != nil {
		t.Fatalf("Profile: unexpected error: %v", err)
	}
	if prof.gotTenant != "configured" {
		t.Errorf("Profile: port received tenant %q, want %q", prof.gotTenant, "configured")
	}

	_, err = c.CleansePreview(ctx, gateway.PreviewIn{Tenant: "", OperatorID: "op1"})
	if err != nil {
		t.Fatalf("CleansePreview: unexpected error: %v", err)
	}
	if prev.gotTenant != "configured" {
		t.Errorf("CleansePreview: port received tenant %q, want %q", prev.gotTenant, "configured")
	}
}

func TestCore_EmptyJobIDIsInvalidQuery(t *testing.T) {
	c, _ := gateway.NewCore("t", false, fakeProf{}, fakePrev{}, fakeStat{}, &fakeFed{})
	_, err := c.CleanJobStatus(ctx, gateway.StatusIn{Tenant: "t", JobID: ""})
	assertInvalidQuery(t, "CleanJobStatus empty job ID", err)
}

func assertInvalidQuery(t *testing.T, label string, err error) {
	t.Helper()
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("%s: expected *core.Error, got %T (%v)", label, err, err)
	}
	if cerr.Code != core.INVALID_QUERY {
		t.Fatalf("%s: expected INVALID_QUERY, got %v", label, cerr.Code)
	}
}

func TestCore_ProfileErrorPropagates(t *testing.T) {
	portErr := core.New(core.SOURCE_UNAVAILABLE, "profiler down")
	c, _ := gateway.NewCore("t", false, fakeProf{err: portErr}, fakePrev{}, fakeStat{}, &fakeFed{})
	_, err := c.Profile(ctx, gateway.ProfileIn{Tenant: "t", Source: "s"})
	if err != portErr {
		t.Fatalf("expected port error unchanged, got %v", err)
	}
}

func TestCore_CleansePreviewErrorPropagates(t *testing.T) {
	portErr := core.New(core.SOURCE_UNAVAILABLE, "previewer down")
	c, _ := gateway.NewCore("t", false, fakeProf{}, fakePrev{err: portErr}, fakeStat{}, &fakeFed{})
	_, err := c.CleansePreview(ctx, gateway.PreviewIn{Tenant: "t", OperatorID: "op1"})
	if err != portErr {
		t.Fatalf("expected port error unchanged, got %v", err)
	}
}

func TestCore_TenantOverride_CleanJobStatus(t *testing.T) {
	stat := &recordingStat{}
	c, err := gateway.NewCore("acme", false, fakeProf{}, fakePrev{}, stat, &fakeFed{})
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	_, err = c.CleanJobStatus(ctx, gateway.StatusIn{Tenant: "attacker", JobID: "j1"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if stat.gotTenant != "acme" {
		t.Errorf("port received tenant %q, want %q (configured)", stat.gotTenant, "acme")
	}
}

func TestCore_TenantOverride_Profile(t *testing.T) {
	prof := &recordingProf{}
	c, err := gateway.NewCore("acme", false, prof, fakePrev{}, fakeStat{}, &fakeFed{})
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	_, err = c.Profile(ctx, gateway.ProfileIn{Tenant: "attacker", Source: "s"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if prof.gotTenant != "acme" {
		t.Errorf("profiler received tenant %q, want %q (configured)", prof.gotTenant, "acme")
	}
}

func TestCore_TenantOverride_CleansePreview(t *testing.T) {
	prev := &recordingPrev{}
	c, err := gateway.NewCore("acme", false, fakeProf{}, prev, fakeStat{}, &fakeFed{})
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	_, err = c.CleansePreview(ctx, gateway.PreviewIn{Tenant: "attacker", OperatorID: "op1"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if prev.gotTenant != "acme" {
		t.Errorf("previewer received tenant %q, want %q (configured)", prev.gotTenant, "acme")
	}
}

func TestCore_EmptyConfiguredTenantFailsClosed(t *testing.T) {
	_, err := gateway.NewCore("", false, fakeProf{}, fakePrev{}, fakeStat{}, &fakeFed{})
	if err == nil {
		t.Fatal("expected error for empty configured tenant")
	}
}

func TestCore_HasNoMutationMethod(t *testing.T) {
	forbidden := []string{
		"Register", "Start", "Pause", "Resume",
		"Cancel", "Rollback", "Apply", "Write",
	}
	coreType := reflect.TypeOf((*gateway.Core)(nil))
	for _, name := range forbidden {
		if _, ok := coreType.MethodByName(name); ok {
			t.Errorf("*Core must not have mutation method %q (F2)", name)
		}
	}
	for _, name := range []string{"FederatedQuery", "Catalog", "Profile", "CleansePreview", "CleanJobStatus"} {
		if _, ok := coreType.MethodByName(name); !ok {
			t.Errorf("*Core must expose read method %q", name)
		}
	}
}

func TestNewCore_NilFederatorFailsClosed(t *testing.T) {
	_, err := gateway.NewCore("t", false, fakeProf{}, fakePrev{}, fakeStat{}, nil)
	var cerr *core.Error
	if !errors.As(err, &cerr) || cerr.Code != core.INVALID_QUERY {
		t.Fatalf("nil federator must fail closed with INVALID_QUERY, got %v", err)
	}
}

func TestCore_FederatedQuery_ForcesTenant(t *testing.T) {
	fed := &fakeFed{}
	c, _ := gateway.NewCore("acme", false, fakeProf{}, fakePrev{}, fakeStat{}, fed)
	if _, err := c.FederatedQuery(ctx, gateway.FederatedQuery{}); err != nil {
		t.Fatalf("federated query: %v", err)
	}
	if fed.gotTenant != "acme" {
		t.Fatalf("want forced tenant acme, got %q", fed.gotTenant)
	}
}

func TestCore_Catalog_ForcesTenant(t *testing.T) {
	fed := &fakeFed{}
	c, _ := gateway.NewCore("acme", false, fakeProf{}, fakePrev{}, fakeStat{}, fed)
	if _, err := c.Catalog(ctx); err != nil {
		t.Fatalf("catalog: %v", err)
	}
	if fed.gotTenant != "acme" {
		t.Fatalf("want forced tenant acme, got %q", fed.gotTenant)
	}
}
