package wasm_test

import (
	"context"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime/testdata"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/wasm"
	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
)

type recordingWriter struct {
	intents []audit.DataIntentEvent
	results []audit.DataResultEvent
}

func (r *recordingWriter) WriteIntent(_ context.Context, e audit.DataIntentEvent) error {
	r.intents = append(r.intents, e)
	return nil
}

func (r *recordingWriter) WriteResult(_ context.Context, e audit.DataResultEvent) error {
	r.results = append(r.results, e)
	return nil
}

func (r *recordingWriter) WriteDenied(_ context.Context, _ audit.DataDeniedEvent) error {
	return nil
}

var _ audit.Writer = (*recordingWriter)(nil)

func buildVersionedAdapter(t *testing.T, id, version string) *wasm.WasmAdapter {
	t.Helper()
	rt, _ := newTestRuntime(t)
	module := testdata.AdapterVersionedModule(id, version)
	kr, sig := testKeyRingAndSignedModule(t, module)
	adapter, err := wasm.NewAdapter(context.Background(), wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    module,
		Signature: sig,
		Budget:    runtime.NewBudget(runtime.WithDeadline(5 * time.Second)),
		PoolSize:  2,
	})
	if err != nil {
		t.Fatalf("NewAdapter(%s/%s): %v", id, version, err)
	}
	t.Cleanup(func() { _ = adapter.Shutdown(context.Background()) })
	return adapter
}

func simulateAuditRow(
	t *testing.T,
	w *recordingWriter,
	adapter *wasm.WasmAdapter,
	operation, target, eventID string,
) {
	t.Helper()
	intent := audit.DataIntentEvent{
		EventID:        eventID + "-intent",
		TenantID:       "tenant-test",
		PrincipalID:    "svc-test",
		SourceID:       "src-test",
		AdapterID:      adapter.ID(),
		AdapterVersion: adapter.Version(),
		Operation:      operation,
		Target:         target,
		PolicyVersion:  1,
		QueryHash:      "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Timestamp:      time.Now(),
	}
	if err := w.WriteIntent(context.Background(), intent); err != nil {
		t.Fatalf("WriteIntent: %v", err)
	}
	result := audit.DataResultEvent{
		EventID:        eventID + "-result",
		IntentEventID:  intent.EventID,
		TenantID:       intent.TenantID,
		PrincipalID:    intent.PrincipalID,
		SourceID:       intent.SourceID,
		AdapterID:      adapter.ID(),
		AdapterVersion: adapter.Version(),
		Operation:      operation,
		Target:         target,
		Code:           core.OK,
		RowsReturned:   1,
		Timestamp:      time.Now(),
	}
	if err := w.WriteResult(context.Background(), result); err != nil {
		t.Fatalf("WriteResult: %v", err)
	}
}

func TestWasmAdapterVersionMatchesGuest(t *testing.T) {
	const wantVersion = "v0.7.3-test"
	adapter := buildVersionedAdapter(t, "echo-adapter-test", wantVersion)

	if got := adapter.Version(); got != wantVersion {
		t.Errorf("Version() = %q, want %q", got, wantVersion)
	}
}

func TestWasmAdapterVersionStableAcrossCalls(t *testing.T) {
	const wantVersion = "v0.7.3-test"
	adapter := buildVersionedAdapter(t, "echo-adapter-test", wantVersion)

	first := adapter.Version()
	if first != wantVersion {
		t.Fatalf("initial Version() = %q, want %q", first, wantVersion)
	}
	for i := 1; i < 100; i++ {
		if got := adapter.Version(); got != first {
			t.Fatalf("Version() changed at iteration %d: got %q, want %q", i, got, first)
		}
	}
}

func TestAuditWriteCapturesWasmAdapterVersion(t *testing.T) {
	const wantVersion = "v0.7.3-test"
	adapter := buildVersionedAdapter(t, "echo-adapter-test", wantVersion)

	w := &recordingWriter{}
	simulateAuditRow(t, w, adapter, "select", "users", "evt-001")

	if len(w.intents) != 1 {
		t.Fatalf("expected 1 intent event, got %d", len(w.intents))
	}
	if len(w.results) != 1 {
		t.Fatalf("expected 1 result event, got %d", len(w.results))
	}

	if got := w.intents[0].AdapterVersion; got != wantVersion {
		t.Errorf("intent.AdapterVersion = %q, want %q", got, wantVersion)
	}
	if got := w.results[0].AdapterVersion; got != wantVersion {
		t.Errorf("result.AdapterVersion = %q, want %q", got, wantVersion)
	}
}

func TestAuditUpgradeBoundaryVisible(t *testing.T) {
	adapterV1 := buildVersionedAdapter(t, "echo-adapter", "v1")
	adapterV2 := buildVersionedAdapter(t, "echo-adapter", "v2")

	w := &recordingWriter{}

	simulateAuditRow(t, w, adapterV1, "select", "orders", "evt-v1-001")
	simulateAuditRow(t, w, adapterV1, "select", "orders", "evt-v1-002")
	simulateAuditRow(t, w, adapterV2, "select", "orders", "evt-v2-001")
	simulateAuditRow(t, w, adapterV2, "select", "orders", "evt-v2-002")

	if len(w.intents) != 4 {
		t.Fatalf("expected 4 intent events, got %d", len(w.intents))
	}
	if len(w.results) != 4 {
		t.Fatalf("expected 4 result events, got %d", len(w.results))
	}

	for i := 0; i < 2; i++ {
		if got := w.intents[i].AdapterVersion; got != "v1" {
			t.Errorf("intent[%d].AdapterVersion = %q, want %q", i, got, "v1")
		}
		if got := w.results[i].AdapterVersion; got != "v1" {
			t.Errorf("result[%d].AdapterVersion = %q, want %q", i, got, "v1")
		}
	}

	for i := 2; i < 4; i++ {
		if got := w.intents[i].AdapterVersion; got != "v2" {
			t.Errorf("intent[%d].AdapterVersion = %q, want %q", i, got, "v2")
		}
		if got := w.results[i].AdapterVersion; got != "v2" {
			t.Errorf("result[%d].AdapterVersion = %q, want %q", i, got, "v2")
		}
	}

	lastPre := w.intents[1].AdapterVersion
	firstPost := w.intents[2].AdapterVersion
	if lastPre == firstPost {
		t.Errorf("upgrade boundary not visible: both sides show AdapterVersion=%q", lastPre)
	}
}

func TestAdapterVersionNeverEmpty(t *testing.T) {
	adapter := newEchoAdapter(t)
	if got := adapter.Version(); got == "" {
		t.Error("Version() returned empty string for AdapterEchoModule")
	}
}
