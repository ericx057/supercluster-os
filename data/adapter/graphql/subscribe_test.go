package graphql

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type failingBus struct{}

func (failingBus) Subscribe(_ context.Context, _ Topic) (core.Watch, error) {
	return nil, errors.New("bus offline")
}

func newConnConfigWithSubs(extra map[string]string) core.ConnectionConfig {
	all := map[string]string{
		"enable_subscriptions": "true",
	}
	for k, v := range extra {
		all[k] = v
	}
	return newConnConfig(all)
}

func TestSubscribe_HappyPath(t *testing.T) {
	bus := &recordingBus{}
	a := newGraphqlAdapter(t, newFakeDriver(), bus)
	conn, err := a.Connect(context.Background(), newConnConfigWithSubs(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(conn)
	w, err := a.Subscribe(context.Background(), conn, core.Subscription{Target: "WatchItems"})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if w == nil {
		t.Fatal("nil watch")
	}
	if bus.subscribes != 1 {
		t.Fatalf("bus.subscribes=%d", bus.subscribes)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if bus.closed != 1 {
		t.Fatalf("bus.closed=%d", bus.closed)
	}
}

func TestSubscribe_DisabledWithoutBus(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, err := a.Connect(context.Background(), newConnConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(conn)
	_, err = a.Subscribe(context.Background(), conn, core.Subscription{Target: "WatchItems"})
	ce, _ := err.(*core.Error)
	if ce == nil || ce.Code != core.FEATURE_DISABLED {
		t.Fatalf("want FEATURE_DISABLED, got %v", err)
	}
}

func TestSubscribe_DisabledByConfig(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver(), &recordingBus{})
	conn, err := a.Connect(context.Background(), newConnConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(conn)
	_, err = a.Subscribe(context.Background(), conn, core.Subscription{Target: "WatchItems"})
	ce, _ := err.(*core.Error)
	if ce == nil || ce.Code != core.FEATURE_DISABLED {
		t.Fatalf("want FEATURE_DISABLED, got %v", err)
	}
}

func TestSubscribe_RejectsClosedConn(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver(), &recordingBus{})
	conn, _ := a.Connect(context.Background(), newConnConfigWithSubs(nil))
	_ = a.Close(conn)
	_, err := a.Subscribe(context.Background(), conn, core.Subscription{Target: "WatchItems"})
	if err == nil {
		t.Fatal("expected reject on closed conn")
	}
}

func TestSubscribe_RejectsWrongConnType(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver(), &recordingBus{})
	_, err := a.Subscribe(context.Background(), wrongConn{}, core.Subscription{Target: "WatchItems"})
	if err == nil {
		t.Fatal("expected reject")
	}
}

func TestSubscribe_RejectsUnknownOperation(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver(), &recordingBus{})
	conn, _ := a.Connect(context.Background(), newConnConfigWithSubs(nil))
	defer a.Close(conn)
	_, err := a.Subscribe(context.Background(), conn, core.Subscription{Target: "DoesNotExist"})
	if err == nil {
		t.Fatal("expected reject")
	}
}

func TestSubscribe_RejectsQueryAsSubscription(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver(), &recordingBus{})
	conn, _ := a.Connect(context.Background(), newConnConfigWithSubs(nil))
	defer a.Close(conn)
	_, err := a.Subscribe(context.Background(), conn, core.Subscription{Target: "GetItem"})
	if err == nil {
		t.Fatal("expected reject on query-as-subscription")
	}
	ce, _ := err.(*core.Error)
	if ce == nil || !strings.Contains(ce.Error(), "graphql_operation_kind_mismatch") {
		t.Fatalf("want kind_mismatch, got %v", err)
	}
}

func TestSubscribe_RejectsMutationAsSubscription(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver(), &recordingBus{})
	conn, _ := a.Connect(context.Background(), newConnConfigWithSubs(nil))
	defer a.Close(conn)
	_, err := a.Subscribe(context.Background(), conn, core.Subscription{Target: "AddItem"})
	if err == nil {
		t.Fatal("expected reject on mutation-as-subscription")
	}
}

func TestSubscribe_BusErrorPropagates(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver(), failingBus{})
	conn, _ := a.Connect(context.Background(), newConnConfigWithSubs(nil))
	defer a.Close(conn)
	_, err := a.Subscribe(context.Background(), conn, core.Subscription{Target: "WatchItems"})
	if err == nil {
		t.Fatal("expected bus error to propagate")
	}
	ce, _ := err.(*core.Error)
	if ce == nil || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("want SOURCE_UNAVAILABLE, got %v", err)
	}
}

func TestSubscribe_TopicCarriesContext(t *testing.T) {
	var seen Topic
	capturingBus := &capturingBus{onSubscribe: func(_ context.Context, tp Topic) (core.Watch, error) {
		seen = tp
		return &recordingWatch{owner: &recordingBus{}}, nil
	}}
	a := newGraphqlAdapter(t, newFakeDriver(), capturingBus)
	conn, _ := a.Connect(context.Background(), newConnConfigWithSubs(nil))
	defer a.Close(conn)
	sub := core.Subscription{
		Target: "WatchItems",
		Cursor: "resume-42",
	}
	if _, err := a.Subscribe(context.Background(), conn, sub); err != nil {
		t.Fatal(err)
	}
	if seen.Source != "src-1" {
		t.Fatalf("Topic.Source=%q", seen.Source)
	}
	if seen.Tenant != "t1" {
		t.Fatalf("Topic.Tenant=%q", seen.Tenant)
	}
	if seen.Operation != "WatchItems" {
		t.Fatalf("Topic.Operation=%q", seen.Operation)
	}
	if seen.Cursor != "resume-42" {
		t.Fatalf("Topic.Cursor=%q", seen.Cursor)
	}
}

type capturingBus struct {
	onSubscribe func(context.Context, Topic) (core.Watch, error)
}

func (b *capturingBus) Subscribe(ctx context.Context, t Topic) (core.Watch, error) {
	return b.onSubscribe(ctx, t)
}
