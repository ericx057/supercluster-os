package dispatcher

import (
	"context"
	"errors"
	"sync"
	"testing"
)

func TestDeadLetterQuarantine(t *testing.T) {
	t.Parallel()
	dl := NewInMemoryDeadLetter()
	rec := IntentRecord{IntentID: "i-1", Tenant: "t1", Operation: "select", SourceID: "s1"}
	if err := dl.Quarantine(context.Background(), rec, errors.New("boom")); err != nil {
		t.Fatalf("Quarantine: %v", err)
	}
	got := dl.Records()
	if len(got) != 1 {
		t.Fatalf("Records len = %d want 1", len(got))
	}
	if got[0].Intent.IntentID != rec.IntentID {
		t.Fatalf("IntentID = %q want %q", got[0].Intent.IntentID, rec.IntentID)
	}
	if got[0].Cause == "" {
		t.Fatalf("Cause empty")
	}
	if got[0].At.IsZero() {
		t.Fatalf("At zero")
	}
}

func TestDeadLetterQuarantineRequiresIntent(t *testing.T) {
	t.Parallel()
	dl := NewInMemoryDeadLetter()
	err := dl.Quarantine(context.Background(), IntentRecord{}, errors.New("panic"))
	if err != nil {
		t.Fatalf("Quarantine: %v", err)
	}
	got := dl.Records()
	if len(got) != 1 {
		t.Fatalf("Records len = %d want 1", len(got))
	}
	if got[0].Cause == "" {
		t.Fatalf("Cause should be preserved")
	}
}

func TestDeadLetterRecordsSnapshot(t *testing.T) {
	t.Parallel()
	dl := NewInMemoryDeadLetter()
	if err := dl.Quarantine(context.Background(), IntentRecord{IntentID: "i-1"}, errors.New("x")); err != nil {
		t.Fatalf("Quarantine: %v", err)
	}
	got := dl.Records()
	if len(got) != 1 {
		t.Fatalf("len = %d", len(got))
	}
	got[0].Intent.IntentID = "mutated"
	got2 := dl.Records()
	if got2[0].Intent.IntentID != "i-1" {
		t.Fatalf("internal state mutated through returned snapshot")
	}
}

func TestDeadLetterConcurrent(t *testing.T) {
	t.Parallel()
	dl := NewInMemoryDeadLetter()
	ctx := context.Background()
	const N = 64
	var wg sync.WaitGroup
	wg.Add(N * 2)
	for i := 0; i < N; i++ {
		i := i
		go func() {
			defer wg.Done()
			_ = dl.Quarantine(ctx, IntentRecord{IntentID: id(i)}, errors.New("x"))
		}()
		go func() {
			defer wg.Done()
			_ = dl.Records()
		}()
	}
	wg.Wait()
}
