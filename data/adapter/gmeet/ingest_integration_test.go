package gmeet

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/connector/ingest"
	"github.com/ericx057/supercluster-dataplane/data/lineage"
)

type captureEmitter struct{ recs []lineage.LinkRecord }

func (c *captureEmitter) Emit(_ context.Context, r lineage.LinkRecord) error {
	c.recs = append(c.recs, r)
	return nil
}

func TestP4_IngestPathEndToEnd(t *testing.T) {
	fm := newFakeMeet()
	defer fm.Close()
	atomic.StoreInt32(&fm.transcriptReady, 1)

	src := newTestSource(t, fm.srv.URL)
	store := ingest.NewMemoryProjection()
	emit := &captureEmitter{}
	ing := ingest.NewIngestor(src, store, "gmeet_transcript_entries",
		ingest.WithLineage(emit, "tenant-1", "gmeet:transcripts"))

	if err := ing.Sync(context.Background()); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	cur, err := store.Cursor(context.Background(), "gmeet_transcript_entries")
	if err != nil || cur != "2026-06-30T09:00:00Z" {
		t.Fatalf("cursor = %q,%v; want meeting endTime (proves walk→upsert→advance)", cur, err)
	}
	if len(emit.recs) != 1 {
		t.Fatalf("lineage links = %d, want 1", len(emit.recs))
	}
	if l := emit.recs[0]; l.Target != "gmeet_transcript_entries" || l.Tenant != "tenant-1" || l.Operation != "UPSERT" {
		t.Fatalf("link = %+v; want UPSERT/gmeet_transcript_entries/tenant-1", l)
	}
}

func TestP4_LateTranscriptReconciles(t *testing.T) {
	fm := newFakeMeet()
	defer fm.Close()

	src := newTestSource(t, fm.srv.URL)
	store := ingest.NewMemoryProjection()
	emit := &captureEmitter{}
	ing := ingest.NewIngestor(src, store, "gmeet_transcript_entries",
		ingest.WithLineage(emit, "tenant-1", "gmeet:transcripts"))

	if err := ing.Sync(context.Background()); err != nil {
		t.Fatalf("sync1: %v", err)
	}
	if len(emit.recs) != 0 {
		t.Fatalf("links after sync1 = %d, want 0 (transcript pending)", len(emit.recs))
	}
	cur, _ := store.Cursor(context.Background(), "gmeet_transcript_entries")
	if cur != "2026-06-30T09:00:00Z" {
		t.Fatalf("cursor after sync1 = %q, want meeting endTime", cur)
	}

	atomic.StoreInt32(&fm.transcriptReady, 1)
	if err := ing.Sync(context.Background()); err != nil {
		t.Fatalf("sync2: %v", err)
	}
	if len(emit.recs) != 1 {
		t.Fatalf("links after sync2 = %d, want 1 (late transcript reconciled)", len(emit.recs))
	}
	if l := emit.recs[0]; l.Target != "gmeet_transcript_entries" || l.Operation != "UPSERT" {
		t.Fatalf("reconciled link = %+v", l)
	}
}

func TestP4_ReadAdapterHoldsNoMeetClient(t *testing.T) {
	a := newTestAdapter(t)
	conn := mustConnect(t, a)
	q := core.Query{Source: "gm", Operation: core.OperationSelect, Target: "gmeet_transcript_entries"}
	if _, err := a.Query(context.Background(), conn, q); err != nil {
		t.Fatalf("read-path Query (postgres-only) err: %v", err)
	}
}
