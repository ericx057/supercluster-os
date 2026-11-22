package zendesk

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

func TestP3_IngestPathEndToEnd(t *testing.T) {
	srv := fakeZendesk()
	defer srv.Close()

	src := newTestSource(t, srv.URL)
	store := ingest.NewMemoryProjection()
	emit := &captureEmitter{}
	ing := ingest.NewIngestor(src, store, "zendesk_tickets",
		ingest.WithLineage(emit, "tenant-1", "zendesk:tickets"))

	if err := ing.Sync(context.Background()); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	cur, err := store.Cursor(context.Background(), "zendesk_tickets")
	if err != nil || cur != "1751270400" {
		t.Fatalf("cursor = %q,%v; want 1751270400 (proves pull→upsert→advance)", cur, err)
	}
	if len(emit.recs) != 1 {
		t.Fatalf("lineage links = %d, want 1", len(emit.recs))
	}
	if l := emit.recs[0]; l.Target != "zendesk_tickets" || l.Tenant != "tenant-1" || l.Operation != "UPSERT" {
		t.Fatalf("link = %+v; want UPSERT/zendesk_tickets/tenant-1", l)
	}
}

func TestP3_ReadAdapterHoldsNoZendeskClient(t *testing.T) {
	a := newTestAdapter(t)
	conn := mustConnect(t, a)
	q := core.Query{Source: "zd", Operation: core.OperationSelect, Target: "zendesk_tickets"}
	if _, err := a.Query(context.Background(), conn, q); err != nil {
		t.Fatalf("read-path Query (postgres-only) err: %v", err)
	}
}
