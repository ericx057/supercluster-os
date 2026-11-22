package ingest

import (
	"context"
	"database/sql"
	"strings"
	"testing"
)

type fakeExecer struct {
	rows    map[string]Record
	cursors map[string]string
	lastSQL string
	execErr error
}

func newFakeExecer() *fakeExecer {
	return &fakeExecer{rows: map[string]Record{}, cursors: map[string]string{}}
}

func (f *fakeExecer) ExecContext(_ context.Context, query string, args ...any) error {
	f.lastSQL = query
	switch {
	case strings.Contains(query, "ingest_cursors"):
		f.cursors[args[0].(string)] = args[1].(string)
	default:
		if f.execErr != nil {
			return f.execErr
		}
		if len(args) > 0 {
			f.rows[toKey(args[0])] = Record{"v": args[0]}
		}
	}
	return nil
}

func (f *fakeExecer) QueryRowContext(_ context.Context, query string, args ...any) RowScanner {
	if strings.Contains(query, "ingest_cursors") {
		c, ok := f.cursors[args[0].(string)]
		return &fakeScan{val: c, ok: ok}
	}
	return &fakeScan{ok: false}
}

type fakeScan struct {
	val string
	ok  bool
}

func (s *fakeScan) Scan(dest ...any) error {
	if !s.ok {
		return sql.ErrNoRows
	}
	*dest[0].(*string) = s.val
	return nil
}

func TestPostgresProjection_CursorRoundTripAndMissIsEmpty(t *testing.T) {
	db := newFakeExecer()
	s := NewPostgresProjection(db)
	ctx := context.Background()

	cur, err := s.Cursor(ctx, "gcal_events")
	if err != nil || cur != "" {
		t.Fatalf("first Cursor = %q,%v; want \"\",nil", cur, err)
	}
	if err := s.SetCursor(ctx, "gcal_events", "tok-1"); err != nil {
		t.Fatal(err)
	}
	cur, err = s.Cursor(ctx, "gcal_events")
	if err != nil || cur != "tok-1" {
		t.Fatalf("Cursor after set = %q,%v; want tok-1,nil", cur, err)
	}
}

func TestPostgresProjection_RejectsBadIdentifier(t *testing.T) {
	s := NewPostgresProjection(newFakeExecer())
	err := s.Upsert(context.Background(), "gcal events; DROP TABLE", []string{"id"},
		[]Record{{"id": "1"}})
	if err == nil {
		t.Fatal("want fail-closed error on non-identifier table name")
	}
}

func TestPostgresProjection_RejectsBadColumn(t *testing.T) {
	s := NewPostgresProjection(newFakeExecer())
	err := s.Upsert(context.Background(), "gcal_events", []string{"id"},
		[]Record{{"id; DROP": "1"}})
	if err == nil {
		t.Fatal("want fail-closed error on non-identifier column name")
	}
}

func TestPostgresProjection_UpsertBuildsOnConflict(t *testing.T) {
	db := newFakeExecer()
	s := NewPostgresProjection(db)
	if err := s.Upsert(context.Background(), "gcal_events", []string{"id"},
		[]Record{{"id": "e1", "summary": "standup"}}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(db.lastSQL, "ON CONFLICT") || !strings.Contains(db.lastSQL, "gcal_events") {
		t.Fatalf("upsert SQL missing ON CONFLICT/table: %q", db.lastSQL)
	}
}

func TestPostgresProjection_BadIdentifierFailsClosedEverywhere(t *testing.T) {
	s := NewPostgresProjection(newFakeExecer())
	ctx := context.Background()
	if _, err := s.Cursor(ctx, "bad name"); err == nil {
		t.Fatal("Cursor: want error on bad table identifier")
	}
	if err := s.SetCursor(ctx, "bad name", "x"); err == nil {
		t.Fatal("SetCursor: want error on bad table identifier")
	}
	if err := s.Upsert(ctx, "gcal_events", []string{"bad pk"}, []Record{{"id": "1"}}); err == nil {
		t.Fatal("Upsert: want error on bad pk identifier")
	}
}

func TestPostgresProjection_EmptyBatchIsNoOp(t *testing.T) {
	db := newFakeExecer()
	s := NewPostgresProjection(db)
	if err := s.Upsert(context.Background(), "gcal_events", []string{"id"}, nil); err != nil {
		t.Fatalf("empty upsert err: %v", err)
	}
	if db.lastSQL != "" {
		t.Fatalf("empty batch issued SQL: %q", db.lastSQL)
	}
}

func TestPostgresProjection_UpsertExecErrorPropagates(t *testing.T) {
	db := newFakeExecer()
	db.execErr = sql.ErrConnDone
	s := NewPostgresProjection(db)
	err := s.Upsert(context.Background(), "gcal_events", []string{"id"}, []Record{{"id": "e1"}})
	if err == nil {
		t.Fatal("want upsert error to propagate")
	}
}

func TestPostgresProjection_CursorDBErrorIsNotMiss(t *testing.T) {
	db := &errExecer{}
	s := NewPostgresProjection(db)
	if _, err := s.Cursor(context.Background(), "gcal_events"); err == nil {
		t.Fatal("a DB error must propagate, not look like an empty cursor (fail-closed)")
	}
}

type errExecer struct{}

func (errExecer) ExecContext(context.Context, string, ...any) error { return nil }
func (errExecer) QueryRowContext(context.Context, string, ...any) RowScanner {
	return errScan{}
}

type errScan struct{}

func (errScan) Scan(...any) error { return sql.ErrConnDone }
