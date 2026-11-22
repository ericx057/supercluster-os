package ingest

import (
	"context"
	"testing"
)

func TestMemoryProjection_IdempotentUpsert(t *testing.T) {
	m := NewMemoryProjection().(*memoryProjection)
	ctx := context.Background()
	rec := []Record{{"id": "e1", "summary": "a"}}
	_ = m.Upsert(ctx, "gcal_events", []string{"id"}, rec)
	_ = m.Upsert(ctx, "gcal_events", []string{"id"}, rec)
	if got := m.Count("gcal_events"); got != 1 {
		t.Fatalf("replay produced %d rows, want 1 (idempotent)", got)
	}
	_ = m.Upsert(ctx, "gcal_events", []string{"id"}, []Record{{"id": "e2"}})
	if got := m.Count("gcal_events"); got != 2 {
		t.Fatalf("distinct PK count = %d, want 2", got)
	}
}

func TestMemoryProjection_CursorRoundTrip(t *testing.T) {
	m := NewMemoryProjection()
	ctx := context.Background()
	if cur, _ := m.Cursor(ctx, "gcal_events"); cur != "" {
		t.Fatalf("initial cursor = %q, want empty", cur)
	}
	if err := m.SetCursor(ctx, "gcal_events", "tok-9"); err != nil {
		t.Fatal(err)
	}
	if cur, _ := m.Cursor(ctx, "gcal_events"); cur != "tok-9" {
		t.Fatalf("cursor = %q, want tok-9", cur)
	}
}

func TestMemoryProjection_NilPrimaryKeyValueKeysOnEmpty(t *testing.T) {
	m := NewMemoryProjection().(*memoryProjection)
	_ = m.Upsert(context.Background(), "gcal_events", []string{"id"}, []Record{{"summary": "no-id"}})
	if got := m.Count("gcal_events"); got != 1 {
		t.Fatalf("nil-pk upsert count = %d, want 1", got)
	}
}

func TestMemoryProjection_RejectsBadIdentifier(t *testing.T) {
	m := NewMemoryProjection()
	if err := m.Upsert(context.Background(), "bad name", []string{"id"}, []Record{{"id": "1"}}); err == nil {
		t.Fatal("want fail-closed error on bad table identifier")
	}
}
