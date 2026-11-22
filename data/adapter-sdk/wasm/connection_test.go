package wasm_test

import (
	"context"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestConnectionIDStable(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(testCtx(t), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	first := conn.ID()
	if first == "" {
		t.Fatal("Connection.ID() is empty")
	}
	for i := 0; i < 100; i++ {
		if conn.ID() != first {
			t.Fatalf("ID() changed on call %d", i)
		}
	}
	_ = adapter.Close(conn)
}

func TestConnectionCloseIdempotent(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(testCtx(t), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}

	for i := 0; i < 5; i++ {
		if err := conn.Close(); err != nil {
			t.Fatalf("Close() call %d returned error: %v", i, err)
		}
	}
}

func TestConnectionImplementsInterface(t *testing.T) {
	adapter := newEchoAdapter(t)
	conn, err := adapter.Connect(testCtx(t), core.ConnectionConfig{SourceID: "s1"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}

	var iface core.Connection = conn
	if iface.ID() == "" {
		t.Error("interface-typed Connection.ID() returned empty string")
	}
	_ = iface.Close()
}
