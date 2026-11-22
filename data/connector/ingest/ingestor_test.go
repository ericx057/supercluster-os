package ingest

import (
	"context"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/lineage"
)

type batch struct {
	recs []Record
	next string
}

type scriptedSource struct {
	batches map[string]batch
	calls   int
}

func (s *scriptedSource) Pull(_ context.Context, cursor string) ([]Record, string, error) {
	s.calls++
	b := s.batches[cursor]
	return b.recs, b.next, nil
}
func (s *scriptedSource) PrimaryKey() []string { return []string{"id"} }

type captureEmitter struct{ recs []lineage.LinkRecord }

func (c *captureEmitter) Emit(_ context.Context, r lineage.LinkRecord) error {
	c.recs = append(c.recs, r)
	return nil
}

func TestIngestor_TwoBatchSyncAdvancesCursorAndEmitsLineage(t *testing.T) {
	src := &scriptedSource{batches: map[string]batch{
		"":   {recs: []Record{{"id": "e1"}}, next: "c1"},
		"c1": {recs: []Record{{"id": "e2"}}, next: "c2"},
		"c2": {recs: nil, next: "c2"},
	}}
	store := NewMemoryProjection().(*memoryProjection)
	emit := &captureEmitter{}
	ing := NewIngestor(src, store, "gcal_events",
		WithLineage(emit, "tenant-1", "gcal:primary"),
		WithClock(func() time.Time { return time.Now().Add(-time.Hour).UTC() }))
	ctx := context.Background()

	for i := 0; i < 2; i++ {
		if err := ing.Sync(ctx); err != nil {
			t.Fatalf("sync %d: %v", i, err)
		}
	}
	if got := store.Count("gcal_events"); got != 2 {
		t.Fatalf("rows = %d, want 2", got)
	}
	if cur, _ := store.Cursor(ctx, "gcal_events"); cur != "c2" {
		t.Fatalf("cursor = %q, want c2", cur)
	}
	if len(emit.recs) != 2 {
		t.Fatalf("lineage links = %d, want 2 (one per non-empty batch)", len(emit.recs))
	}
	r := emit.recs[0]
	if r.Operation != "UPSERT" || r.Target != "gcal_events" || r.Tenant != "tenant-1" {
		t.Fatalf("link = %+v; want UPSERT/gcal_events/tenant-1", r)
	}
	if len(r.DerivedFrom) == 0 {
		t.Fatal("link.DerivedFrom must be non-empty")
	}
}

func TestIngestor_EmptyBatchEmitsNoLineageNoError(t *testing.T) {
	src := &scriptedSource{batches: map[string]batch{"": {recs: nil, next: ""}}}
	emit := &captureEmitter{}
	ing := NewIngestor(src, NewMemoryProjection(), "gcal_events",
		WithLineage(emit, "t", "s"))
	if err := ing.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(emit.recs) != 0 {
		t.Fatalf("empty batch emitted %d links, want 0", len(emit.recs))
	}
}

func TestIngestor_NoLineageSeamStillSyncs(t *testing.T) {
	src := &scriptedSource{batches: map[string]batch{"": {recs: []Record{{"id": "e1"}}, next: "c1"}}}
	store := NewMemoryProjection().(*memoryProjection)
	ing := NewIngestor(src, store, "gcal_events")
	if err := ing.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.Count("gcal_events") != 1 {
		t.Fatal("sync without lineage seam must still upsert")
	}
}

type failCursorStore struct{ ProjectionStore }

func (failCursorStore) Cursor(context.Context, string) (string, error) {
	return "", context.DeadlineExceeded
}

func TestIngestor_CursorErrorAborts(t *testing.T) {
	src := &scriptedSource{batches: map[string]batch{}}
	ing := NewIngestor(src, failCursorStore{NewMemoryProjection()}, "gcal_events")
	if err := ing.Sync(context.Background()); err == nil {
		t.Fatal("want fail-closed error when cursor read fails")
	}
	if src.calls != 0 {
		t.Fatal("must not Pull after a cursor failure")
	}
}

type errSource struct{}

func (errSource) Pull(context.Context, string) ([]Record, string, error) {
	return nil, "", context.DeadlineExceeded
}
func (errSource) PrimaryKey() []string { return []string{"id"} }

func TestIngestor_PullErrorAborts(t *testing.T) {
	ing := NewIngestor(errSource{}, NewMemoryProjection(), "gcal_events")
	if err := ing.Sync(context.Background()); err == nil {
		t.Fatal("want fail-closed error when Pull fails")
	}
}

type failUpsertStore struct{ ProjectionStore }

func (failUpsertStore) Upsert(context.Context, string, []string, []Record) error {
	return context.DeadlineExceeded
}

func TestIngestor_UpsertErrorAborts(t *testing.T) {
	src := &scriptedSource{batches: map[string]batch{"": {recs: []Record{{"id": "e1"}}, next: "c1"}}}
	ing := NewIngestor(src, failUpsertStore{NewMemoryProjection()}, "gcal_events")
	if err := ing.Sync(context.Background()); err == nil {
		t.Fatal("want fail-closed error when Upsert fails")
	}
}

type failSetCursorStore struct{ ProjectionStore }

func (failSetCursorStore) SetCursor(context.Context, string, string) error {
	return context.DeadlineExceeded
}

func TestIngestor_SetCursorErrorAborts(t *testing.T) {
	src := &scriptedSource{batches: map[string]batch{"": {recs: []Record{{"id": "e1"}}, next: "c1"}}}
	ing := NewIngestor(src, failSetCursorStore{NewMemoryProjection()}, "gcal_events")
	if err := ing.Sync(context.Background()); err == nil {
		t.Fatal("want fail-closed error when SetCursor fails")
	}
}

func TestIngestor_LineageBuildErrorAborts(t *testing.T) {
	src := &scriptedSource{batches: map[string]batch{"": {recs: []Record{{"id": "e1"}}, next: "c1"}}}
	ing := NewIngestor(src, NewMemoryProjection(), "gcal_events",
		WithLineage(&captureEmitter{}, "", "gcal:primary"))
	if err := ing.Sync(context.Background()); err == nil {
		t.Fatal("want fail-closed error when lineage build fails (empty tenant)")
	}
}

type failEmitter struct{}

func (failEmitter) Emit(context.Context, lineage.LinkRecord) error {
	return context.DeadlineExceeded
}

func TestIngestor_LineageEmitErrorAborts(t *testing.T) {
	src := &scriptedSource{batches: map[string]batch{"": {recs: []Record{{"id": "e1"}}, next: "c1"}}}
	ing := NewIngestor(src, NewMemoryProjection(), "gcal_events",
		WithLineage(failEmitter{}, "tenant-1", "gcal:primary"))
	if err := ing.Sync(context.Background()); err == nil {
		t.Fatal("want fail-closed error when lineage emit fails")
	}
}
