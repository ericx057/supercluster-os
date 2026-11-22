package audit

import (
	"bytes"
	"context"
	"testing"
	"time"
)

func TestChainSink_InMemAppendsInOrder(t *testing.T) {
	t.Parallel()
	sink := NewInMemSink()
	ctx := context.Background()
	envs := []Envelope{
		{Topic: TopicDataIntent, Tenant: "t1", Payload: []byte("A"), Timestamp: time.Unix(1, 0).UTC()},
		{Topic: TopicDataResult, Tenant: "t1", Payload: []byte("B"), Timestamp: time.Unix(2, 0).UTC()},
		{Topic: TopicDataDenied, Tenant: "t1", Payload: []byte("C"), Timestamp: time.Unix(3, 0).UTC()},
	}
	for _, e := range envs {
		if err := sink.Append(ctx, e); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	got := sink.All()
	if len(got) != 3 {
		t.Fatalf("expected 3, got %d", len(got))
	}
	for i, want := range []byte{'A', 'B', 'C'} {
		if !bytes.Equal(got[i].Payload, []byte{want}) {
			t.Fatalf("position %d: got %q want %q", i, got[i].Payload, []byte{want})
		}
	}
}

func TestChainSink_TenantIndexed(t *testing.T) {
	t.Parallel()
	sink := NewInMemSink()
	ctx := context.Background()
	if err := sink.Append(ctx, Envelope{Topic: TopicDataIntent, Tenant: "tenant-a", Payload: []byte("A1")}); err != nil {
		t.Fatalf("Append A1: %v", err)
	}
	if err := sink.Append(ctx, Envelope{Topic: TopicDataResult, Tenant: "tenant-b", Payload: []byte("B1")}); err != nil {
		t.Fatalf("Append B1: %v", err)
	}
	if err := sink.Append(ctx, Envelope{Topic: TopicDataIntent, Tenant: "tenant-a", Payload: []byte("A2")}); err != nil {
		t.Fatalf("Append A2: %v", err)
	}
	a := sink.ByTenant("tenant-a")
	if len(a) != 2 {
		t.Fatalf("tenant-a: expected 2, got %d", len(a))
	}
	b := sink.ByTenant("tenant-b")
	if len(b) != 1 {
		t.Fatalf("tenant-b: expected 1, got %d", len(b))
	}
	if !bytes.Equal(b[0].Payload, []byte("B1")) {
		t.Fatalf("tenant-b: payload mismatch")
	}
}

func TestInMemSink_PreservesV4Attribution(t *testing.T) {
	t.Parallel()
	sink := NewInMemSink()
	env := Envelope{
		Topic: TopicDataResult, Tenant: "acme", Payload: []byte("sha=abc"),
		Timestamp: time.Unix(1_700_000_000, 0),
		AgentID:   "agent-7", ParentWorkflow: "swarm-tickets",
	}
	if err := sink.Append(context.Background(), env); err != nil {
		t.Fatalf("Append: %v", err)
	}
	got := sink.All()
	if len(got) != 1 {
		t.Fatalf("expected 1 envelope, got %d", len(got))
	}
	if got[0].AgentID != "agent-7" || got[0].ParentWorkflow != "swarm-tickets" {
		t.Fatalf("attribution not preserved: AgentID=%q ParentWorkflow=%q",
			got[0].AgentID, got[0].ParentWorkflow)
	}
}

func TestTopicAgentEffect_IsWireStable(t *testing.T) {
	if TopicAgentEffect != "agent.effect" {
		t.Fatalf("TopicAgentEffect = %q, want %q", TopicAgentEffect, "agent.effect")
	}
}
