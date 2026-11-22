package gcalendar

import (
	"context"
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

func TestP2_IngestPathEndToEnd(t *testing.T) {
	srv := fakeGoogle()
	defer srv.Close()

	src := newTestSource(t, srv.URL)
	store := ingest.NewMemoryProjection()
	emit := &captureEmitter{}
	ing := ingest.NewIngestor(src, store, "gcal_events",
		ingest.WithLineage(emit, "tenant-1", "gcal:primary"))

	if err := ing.Sync(context.Background()); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	cur, err := store.Cursor(context.Background(), "gcal_events")
	if err != nil || cur != "tok-2" {
		t.Fatalf("cursor = %q,%v; want tok-2 (proves pull→upsert→advance)", cur, err)
	}
	if len(emit.recs) != 1 {
		t.Fatalf("lineage links = %d, want 1", len(emit.recs))
	}
	if l := emit.recs[0]; l.Target != "gcal_events" || l.Tenant != "tenant-1" || l.Operation != "UPSERT" {
		t.Fatalf("link = %+v; want UPSERT/gcal_events/tenant-1", l)
	}
}

func TestP2_ReadAdapterHoldsNoGoogleClient(t *testing.T) {
	a := newTestAdapter(t)
	conn := mustConnect(t, a)
	q := core.Query{Source: "gcal", Operation: core.OperationSelect, Target: "gcal_events"}
	if _, err := a.Query(context.Background(), conn, q); err != nil {
		t.Fatalf("read-path Query (postgres-only) err: %v", err)
	}
}
