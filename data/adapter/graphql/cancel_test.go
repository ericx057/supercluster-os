package graphql

import (
	"context"
	"testing"
	"time"
)

func TestWithStatementTimeout_ZeroBudgetIsNoop(t *testing.T) {
	ctx, cancel := withStatementTimeout(context.Background(), 0)
	defer cancel()
	if _, ok := ctx.Deadline(); ok {
		t.Fatal("zero budget must not impose a deadline")
	}
}

func TestWithStatementTimeout_AppliesBudget(t *testing.T) {
	start := time.Now()
	ctx, cancel := withStatementTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	dl, ok := ctx.Deadline()
	if !ok {
		t.Fatal("expected deadline")
	}
	if dl.Sub(start) > 100*time.Millisecond {
		t.Fatalf("deadline too far: %v", dl.Sub(start))
	}
}

func TestWithStatementTimeout_TighterParentDeadlineWins(t *testing.T) {
	parent, parentCancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer parentCancel()
	ctx, cancel := withStatementTimeout(parent, time.Hour)
	defer cancel()
	dl, ok := ctx.Deadline()
	if !ok {
		t.Fatal("expected deadline from parent")
	}
	if dl.Sub(time.Now()) > 50*time.Millisecond {
		t.Fatalf("budget overrode tighter parent: %v", dl)
	}
}
