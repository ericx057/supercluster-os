package policy

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPublish_NilPublisher(t *testing.T) {
	b := newBundleForPublish(t, "acme", "finance_agent", "v1")
	if err := PublishBundle(context.Background(), nil, &memOutbox{}, b, nil, "op"); err == nil {
		t.Fatal("expected error for nil publisher")
	}
}

func TestPublish_NilBundle(t *testing.T) {
	if err := PublishBundle(context.Background(), &memPublisher{}, &memOutbox{}, nil, nil, "op"); err == nil {
		t.Fatal("expected error for nil bundle")
	}
}

func TestPublish_NilOutbox_NoEmit(t *testing.T) {
	pub := &memPublisher{}
	b := newBundleForPublish(t, "acme", "finance_agent", "v1")
	if err := PublishBundle(context.Background(), pub, nil, b, []byte("signed"), "op"); err != nil {
		t.Fatalf("PublishBundle: %v", err)
	}
	if len(pub.Calls()) != 1 {
		t.Fatalf("expected 1 publisher call; got %d", len(pub.Calls()))
	}
}

func TestPublish_ZeroPublishedAt_FilledIn(t *testing.T) {
	pub := &memPublisher{}
	outbox := &memOutbox{}
	b := newBundleForPublish(t, "acme", "finance_agent", "v1")
	b.PublishedAt = time.Time{}

	if err := PublishBundle(context.Background(), pub, outbox, b, []byte("signed"), "op"); err != nil {
		t.Fatalf("PublishBundle: %v", err)
	}
	evs := outbox.Events()
	if len(evs) != 1 {
		t.Fatalf("expected 1 outbox event; got %d", len(evs))
	}
	if evs[0].PublishedAt.IsZero() {
		t.Fatal("PublishedAt should have been populated from time.Now()")
	}
}

type failingOutbox struct{ err error }

func (f *failingOutbox) Emit(ctx context.Context, ev PolicyPublishedEvent) error { return f.err }

func TestPublish_OutboxFailure_Surfaces(t *testing.T) {
	pub := &memPublisher{}
	boom := errors.New("outbox-down")
	b := newBundleForPublish(t, "acme", "finance_agent", "v1")
	if err := PublishBundle(context.Background(), pub, &failingOutbox{err: boom}, b, []byte("signed"), "op"); err == nil {
		t.Fatal("expected outbox error to surface")
	}
}

func TestPublish_RecordApplied_NilSink(t *testing.T) {
	b := newBundleForPublish(t, "acme", "finance_agent", "v1")
	if err := RecordApplied(context.Background(), nil, b); err != nil {
		t.Fatalf("RecordApplied(nil sink): %v", err)
	}
}

func TestPublish_RecordApplied_NilBundle(t *testing.T) {
	if err := RecordApplied(context.Background(), &memApplied{}, nil); err == nil {
		t.Fatal("expected error for nil bundle")
	}
}

type failingApplied struct{ err error }

func (f *failingApplied) Emit(ctx context.Context, ev PolicyAppliedEvent) error { return f.err }

func TestPublish_RecordApplied_SinkFailure(t *testing.T) {
	b := newBundleForPublish(t, "acme", "finance_agent", "v1")
	boom := errors.New("audit-down")
	if err := RecordApplied(context.Background(), &failingApplied{err: boom}, b); err == nil {
		t.Fatal("expected sink error to surface")
	}
}
