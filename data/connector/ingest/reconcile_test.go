package ingest

import (
	"context"
	"errors"
	"testing"
	"time"
)

func waitForRows(t *testing.T, store *memoryProjection, table string) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for store.Count(table) == 0 {
		select {
		case <-deadline:
			t.Fatalf("rows never appeared in %s", table)
		case <-time.After(2 * time.Millisecond):
		}
	}
}

func TestRunSync_SyncsOnceAtStart(t *testing.T) {
	src := &scriptedSource{batches: map[string]batch{"": {recs: []Record{{"id": "boot"}}, next: "c1"}}}
	store := NewMemoryProjection().(*memoryProjection)
	ing := NewIngestor(src, store, "gcal_events")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go RunSync(ctx, ing, time.Hour, nil, nil)
	waitForRows(t, store, "gcal_events")
}

func TestRunSync_TickReconcilesMissedWebhook(t *testing.T) {
	src := &scriptedSource{batches: map[string]batch{
		"":   {recs: nil, next: "c1"},
		"c1": {recs: []Record{{"id": "missed"}}, next: "c2"},
	}}
	store := NewMemoryProjection().(*memoryProjection)
	ing := NewIngestor(src, store, "gcal_events")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go RunSync(ctx, ing, 5*time.Millisecond, nil, nil)
	waitForRows(t, store, "gcal_events")
}

func TestRunSync_SignalTriggersImmediatePull(t *testing.T) {
	src := &scriptedSource{batches: map[string]batch{
		"":   {recs: nil, next: "c1"},
		"c1": {recs: []Record{{"id": "wh"}}, next: "c2"},
	}}
	store := NewMemoryProjection().(*memoryProjection)
	ing := NewIngestor(src, store, "gcal_events")
	sig := make(chan struct{}, 1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go RunSync(ctx, ing, time.Hour, sig, nil)
	sig <- struct{}{}
	waitForRows(t, store, "gcal_events")
}

type failingSource struct{ err error }

func (f failingSource) Pull(context.Context, string) ([]Record, string, error) { return nil, "", f.err }
func (failingSource) PrimaryKey() []string                                     { return []string{"id"} }

func TestRunSync_ReportsSyncErrors(t *testing.T) {
	boom := errors.New("upstream down")
	ing := NewIngestor(failingSource{err: boom}, NewMemoryProjection(), "gcal_events")
	errs := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go RunSync(ctx, ing, time.Hour, nil, func(err error) {
		select {
		case errs <- err:
		default:
		}
	})
	select {
	case err := <-errs:
		if !errors.Is(err, boom) {
			t.Fatalf("reported %v, want %v", err, boom)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a failed sync was never reported")
	}
}

func TestRunSync_NoReportAfterCancel(t *testing.T) {
	ing := NewIngestor(failingSource{err: context.Canceled}, NewMemoryProjection(), "gcal_events")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	reported := false
	RunSync(ctx, ing, time.Millisecond, nil, func(error) { reported = true })
	if reported {
		t.Fatal("a sync cut short by shutdown was reported as an error")
	}
}

func TestRunSync_StopsOnContextCancel(t *testing.T) {
	src := &scriptedSource{batches: map[string]batch{"": {recs: nil, next: ""}}}
	ing := NewIngestor(src, NewMemoryProjection(), "gcal_events")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { RunSync(ctx, ing, time.Millisecond, nil, nil); close(done) }()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RunSync did not return after context cancel")
	}
}
