package base_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestSampleSize_DefaultsConfiguredZero(t *testing.T) {
	t.Parallel()
	if got := base.SampleSize(0, 500); got != 100 {
		t.Errorf("SampleSize(0, 500) = %d, want 100", got)
	}
}

func TestSampleSize_DefaultsConfiguredNegative(t *testing.T) {
	t.Parallel()
	if got := base.SampleSize(-5, 500); got != 100 {
		t.Errorf("SampleSize(-5, 500) = %d, want 100", got)
	}
}

func TestSampleSize_NoCountReturnsConfigured(t *testing.T) {
	t.Parallel()
	if got := base.SampleSize(50, 0); got != 50 {
		t.Errorf("SampleSize(50, 0) = %d, want 50", got)
	}
	if got := base.SampleSize(50, -1); got != 50 {
		t.Errorf("SampleSize(50, -1) = %d, want 50", got)
	}
}

func TestSampleSize_SmallCollectionMin(t *testing.T) {
	t.Parallel()
	if got := base.SampleSize(100, 50); got != 50 {
		t.Errorf("SampleSize(100, 50) = %d, want 50", got)
	}
}

func TestSampleSize_LargeCollectionCap1pct(t *testing.T) {
	t.Parallel()
	if got := base.SampleSize(100, 50000); got != 100 {
		t.Errorf("SampleSize(100, 50000) = %d, want 100", got)
	}
}

func TestSampleSize_LargeCollection1pctBelowConfigured(t *testing.T) {
	t.Parallel()
	if got := base.SampleSize(2000, 50000); got != 500 {
		t.Errorf("SampleSize(2000, 50000) = %d, want 500", got)
	}
}

func TestSampleSize_LargeCollectionMinFloor(t *testing.T) {
	t.Parallel()
	if got := base.SampleSize(100, 10001); got != 100 {
		t.Errorf("SampleSize(100, 10001) = %d, want 100", got)
	}
}

func TestSampleSize_VeryLargeCollectionFloor1(t *testing.T) {
	t.Parallel()
	if got := base.SampleSize(1, 1000000); got != 1 {
		t.Errorf("SampleSize(1, 1000000) = %d, want 1", got)
	}
}

type fakeLister struct {
	collections []base.CollectionInfo
	err         error
}

func (l *fakeLister) ListCollections(_ context.Context) ([]base.CollectionInfo, error) {
	if l.err != nil {
		return nil, l.err
	}
	return l.collections, nil
}

type sampleCall struct {
	name       string
	sampleSize int
}

type fakeSampler struct {
	mu            sync.Mutex
	calls         []sampleCall
	resultsByName map[string][]core.SchemaColumn
	errByName     map[string]error
}

func (s *fakeSampler) SampleCollection(_ context.Context, info base.CollectionInfo, sampleSize int) ([]core.SchemaColumn, error) {
	s.mu.Lock()
	s.calls = append(s.calls, sampleCall{name: info.Name, sampleSize: sampleSize})
	s.mu.Unlock()
	if err, ok := s.errByName[info.Name]; ok && err != nil {
		return nil, err
	}
	if s.resultsByName != nil {
		return s.resultsByName[info.Name], nil
	}
	return nil, nil
}

func (s *fakeSampler) snapshotCalls() []sampleCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]sampleCall, len(s.calls))
	copy(cp, s.calls)
	return cp
}

func TestSampledIntrospect_DrivesListAndSample(t *testing.T) {
	t.Parallel()
	lister := &fakeLister{
		collections: []base.CollectionInfo{
			{Name: "users", EstimatedCount: 500},
			{Name: "events", EstimatedCount: 50000},
		},
	}
	sampler := &fakeSampler{}
	const configured = 100
	_, err := base.SampledIntrospect(context.Background(), "t", "s", "mongo", lister, sampler, configured)
	if err != nil {
		t.Fatalf("SampledIntrospect: %v", err)
	}
	calls := sampler.snapshotCalls()
	if len(calls) != 2 {
		t.Fatalf("sampler invoked %d times, want 2", len(calls))
	}
	if calls[0].name != "users" || calls[0].sampleSize != base.SampleSize(configured, 500) {
		t.Errorf("call[0] = %+v, want users with sampleSize %d", calls[0], base.SampleSize(configured, 500))
	}
	if calls[1].name != "events" || calls[1].sampleSize != base.SampleSize(configured, 50000) {
		t.Errorf("call[1] = %+v, want events with sampleSize %d", calls[1], base.SampleSize(configured, 50000))
	}
}

func TestSampledIntrospect_PropagatesListError(t *testing.T) {
	t.Parallel()
	cause := errors.New("list-boom")
	lister := &fakeLister{err: cause}
	sampler := &fakeSampler{}
	_, err := base.SampledIntrospect(context.Background(), "t", "s", "mongo", lister, sampler, 100)
	if err == nil {
		t.Fatal("expected err on lister failure")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("err code = %v, want INTERNAL_ERROR", ce.Code)
	}
	if !errors.Is(err, cause) {
		t.Error("list cause not preserved on Unwrap")
	}
	if got := len(sampler.snapshotCalls()); got != 0 {
		t.Errorf("sampler invoked %d times after list failure, want 0", got)
	}
}

func TestSampledIntrospect_PropagatesSamplerError(t *testing.T) {
	t.Parallel()
	cause := errors.New("sample-boom")
	lister := &fakeLister{
		collections: []base.CollectionInfo{
			{Name: "ok", EstimatedCount: 10},
			{Name: "bad", EstimatedCount: 10},
		},
	}
	sampler := &fakeSampler{
		errByName: map[string]error{"bad": cause},
	}
	got, err := base.SampledIntrospect(context.Background(), "t", "s", "mongo", lister, sampler, 100)
	if err == nil {
		t.Fatal("expected err on sampler failure")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("err code = %v, want INTERNAL_ERROR", ce.Code)
	}
	if !errors.Is(err, cause) {
		t.Error("sampler cause not preserved on Unwrap")
	}
	if len(got.Objects) != 0 {
		t.Errorf("partial result returned: %d objects, want 0", len(got.Objects))
	}
}

func TestSampledIntrospect_EmptyCollectionList_EmptySchema(t *testing.T) {
	t.Parallel()
	lister := &fakeLister{collections: nil}
	sampler := &fakeSampler{}
	got, err := base.SampledIntrospect(context.Background(), "t-1", "s-1", "mongo", lister, sampler, 100)
	if err != nil {
		t.Fatalf("SampledIntrospect: %v", err)
	}
	if got.TenantID != "t-1" || got.SourceID != "s-1" || string(got.AdapterID) != "mongo" {
		t.Errorf("meta not propagated: %+v", got)
	}
	if len(got.Objects) != 0 {
		t.Errorf("expected zero objects, got %d", len(got.Objects))
	}
	if got.RefreshedAt.IsZero() {
		t.Error("RefreshedAt was not stamped")
	}
}

func TestSampledIntrospect_NilListerOrSampler_Error(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		lister  base.CollectionLister
		sampler base.SampleFetcher
	}{
		{"nil_lister", nil, &fakeSampler{}},
		{"nil_sampler", &fakeLister{}, nil},
		{"both_nil", nil, nil},
	}
	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			_, err := base.SampledIntrospect(context.Background(), "t", "s", "mongo", c.lister, c.sampler, 100)
			if err == nil {
				t.Fatal("expected err on nil lister/sampler")
			}
			var ce *core.Error
			if !errors.As(err, &ce) {
				t.Fatalf("err is %T, want *core.Error", err)
			}
			if ce.Code != core.INVALID_QUERY {
				t.Errorf("err code = %v, want INVALID_QUERY", ce.Code)
			}
		})
	}
}

func TestSampledIntrospect_PopulatesObjectsKindAndColumns(t *testing.T) {
	t.Parallel()
	lister := &fakeLister{
		collections: []base.CollectionInfo{
			{Name: "users", EstimatedCount: 100},
			{Name: "events", EstimatedCount: 100},
		},
	}
	sampler := &fakeSampler{
		resultsByName: map[string][]core.SchemaColumn{
			"users":  {{Name: "_id", DataType: "BSON.ObjectID", Nullable: false}},
			"events": {{Name: "ts", DataType: "BSON.DateTime", Nullable: false}},
		},
	}
	got, err := base.SampledIntrospect(context.Background(), "t", "s", "mongo", lister, sampler, 100)
	if err != nil {
		t.Fatalf("SampledIntrospect: %v", err)
	}
	if len(got.Objects) != 2 {
		t.Fatalf("want 2 objects, got %d", len(got.Objects))
	}
	byName := map[string]core.SchemaObject{}
	for _, o := range got.Objects {
		byName[o.Name] = o
	}
	users, ok := byName["users"]
	if !ok {
		t.Fatal("users SchemaObject missing")
	}
	if users.Kind != "collection" {
		t.Errorf("users.Kind = %q, want collection", users.Kind)
	}
	if len(users.Columns) != 1 || users.Columns[0].Name != "_id" {
		t.Errorf("users.Columns = %+v, want one _id entry", users.Columns)
	}
	events, ok := byName["events"]
	if !ok {
		t.Fatal("events SchemaObject missing")
	}
	if events.Kind != "collection" {
		t.Errorf("events.Kind = %q, want collection", events.Kind)
	}
	if len(events.Columns) != 1 || events.Columns[0].Name != "ts" {
		t.Errorf("events.Columns = %+v, want one ts entry", events.Columns)
	}
}

type cancellingSampler struct {
	cancel context.CancelFunc
	calls  int
}

func (s *cancellingSampler) SampleCollection(ctx context.Context, _ base.CollectionInfo, _ int) ([]core.SchemaColumn, error) {
	s.calls++
	if s.calls == 1 {
		s.cancel()
		return nil, nil
	}
	return nil, ctx.Err()
}

func TestSampledIntrospect_ContextCancellationStops(t *testing.T) {
	t.Parallel()
	lister := &fakeLister{
		collections: []base.CollectionInfo{
			{Name: "one", EstimatedCount: 10},
			{Name: "two", EstimatedCount: 10},
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	sampler := &cancellingSampler{cancel: cancel}
	_, err := base.SampledIntrospect(ctx, "t", "s", "mongo", lister, sampler, 100)
	if err == nil {
		t.Fatal("expected err on ctx cancellation")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("err code = %v, want QUERY_TIMEOUT", ce.Code)
	}
}
