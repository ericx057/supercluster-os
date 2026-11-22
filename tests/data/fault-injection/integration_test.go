package faultinjection_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
	"github.com/ericx057/supercluster-dataplane/data/conformance"
	"github.com/ericx057/supercluster-dataplane/data/dispatcher"
	faultinjection "github.com/ericx057/supercluster-dataplane/tests/data/fault-injection"
)

type recordingAuditWriter struct {
	mu      sync.Mutex
	intents []audit.DataIntentEvent
	results []audit.DataResultEvent
	denials []audit.DataDeniedEvent
}

func newRecordingAuditWriter() *recordingAuditWriter {
	return &recordingAuditWriter{}
}

func (w *recordingAuditWriter) WriteIntent(_ context.Context, e audit.DataIntentEvent) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.intents = append(w.intents, e)
	return nil
}

func (w *recordingAuditWriter) WriteResult(_ context.Context, e audit.DataResultEvent) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.results = append(w.results, e)
	return nil
}

func (w *recordingAuditWriter) WriteDenied(_ context.Context, e audit.DataDeniedEvent) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.denials = append(w.denials, e)
	return nil
}

func (w *recordingAuditWriter) intentEvents() []audit.DataIntentEvent {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]audit.DataIntentEvent, len(w.intents))
	copy(out, w.intents)
	return out
}

func (w *recordingAuditWriter) resultEvents() []audit.DataResultEvent {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]audit.DataResultEvent, len(w.results))
	copy(out, w.results)
	return out
}

type integrationHarness struct {
	disp     *dispatcher.Dispatcher
	writer   *recordingAuditWriter
	outbox   *dispatcher.InMemoryOutbox
	deadLet  dispatcher.DeadLetter
	resolver *dispatcher.InMemorySourceResolver
	wrapped  core.Adapter
	conn     core.Connection
}

func newIntegrationHarness(t *testing.T, panicTimes int) *integrationHarness {
	t.Helper()

	h := faultinjection.NewHarness()
	h.Register(faultinjection.SeamQueryStart, faultinjection.Injector{
		Action: faultinjection.ActionPanic,
		Times:  panicTimes,
	})

	connSource := conformance.NewNoopAdapter()
	conn, err := connSource.Connect(context.Background(), core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: connSource.ID(),
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	wrapped := faultinjection.Wrap(conformance.NewNoopAdapter(), h)

	resolver := dispatcher.NewInMemorySourceResolver()
	resolver.Set("t1", "s1", dispatcher.ResolvedSource{
		Adapter:    wrapped,
		Connection: conn,
	})

	writer := newRecordingAuditWriter()
	outbox := dispatcher.NewInMemoryOutbox()
	deadLet := dispatcher.NewInMemoryDeadLetter()

	d, err := dispatcher.NewDispatcher(
		writer,
		dispatcher.NewStubIdentityVerifier(),
		dispatcher.NewNoopLoadShedder(),
		resolver,
		outbox,
		dispatcher.NewIdempotencyRegistry(16, 0),
		dispatcher.WithDeadLetter(deadLet),
	)
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	t.Cleanup(func() {
		_ = conn.Close()
	})

	return &integrationHarness{
		disp:     d,
		writer:   writer,
		outbox:   outbox,
		deadLet:  deadLet,
		resolver: resolver,
		wrapped:  wrapped,
		conn:     conn,
	}
}

func (ih *integrationHarness) queryRequest(idemKey string) dispatcher.Request {
	return dispatcher.Request{
		Op:             dispatcher.OpQuery,
		Tenant:         "t1",
		Principal:      "p1",
		SourceID:       "s1",
		IdempotencyKey: idemKey,
		Query: &core.Query{
			Source:    "s1",
			Operation: core.OperationSelect,
			Target:    "things",
			Filter: core.FilterDoc{
				Root: core.FilterNode{
					Op:    core.FilterOpEq,
					Field: "id",
					Values: []core.FilterValue{
						core.NewInt64FilterValue(1),
					},
				},
			},
		},
	}
}

func TestIntegration_PanicAtQueryStart_QuarantinesAfterRetries(t *testing.T) {
	t.Parallel()
	ih := newIntegrationHarness(t, -1)

	req := ih.queryRequest("k-panic-1")
	_, err := ih.disp.Dispatch(context.Background(), req)

	if err == nil {
		t.Fatalf("Dispatch returned nil error; want INTERNAL_ERROR")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err type = %T; want *core.Error", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("err.Code = %v; want INTERNAL_ERROR", ce.Code)
	}
	if ce.Message != "adapter_panic" {
		t.Fatalf("err.Message = %q; want %q", ce.Message, "adapter_panic")
	}

	concrete, ok := ih.deadLet.(*dispatcher.InMemoryDeadLetter)
	if !ok {
		t.Fatalf("deadLetter type = %T; want *dispatcher.InMemoryDeadLetter", ih.deadLet)
	}
	records := concrete.Records()
	if len(records) != 1 {
		t.Fatalf("dead-letter records = %d; want 1", len(records))
	}
	if records[0].Cause != "panic" {
		t.Fatalf("dead-letter Cause = %q; want %q", records[0].Cause, "panic")
	}

	if got, want := records[0].Intent.Attempts, dispatcher.DefaultMaxAdapterRetries; got != want {
		t.Fatalf("Attempts = %d; want %d", got, want)
	}

	rec, getErr := ih.outbox.Get(context.Background(), records[0].Intent.IntentID)
	if getErr != nil {
		t.Fatalf("outbox.Get(%q): %v", records[0].Intent.IntentID, getErr)
	}
	if rec.Status != dispatcher.StatusFailed {
		t.Fatalf("outbox Status = %v; want StatusFailed", rec.Status)
	}

	intents := ih.writer.intentEvents()
	results := ih.writer.resultEvents()
	if len(intents) != 1 {
		t.Fatalf("intents = %d; want 1", len(intents))
	}
	if len(results) != 1 {
		t.Fatalf("results = %d; want 1", len(results))
	}
	if results[0].Code != core.INTERNAL_ERROR {
		t.Fatalf("result.Code = %v; want INTERNAL_ERROR", results[0].Code)
	}
	if results[0].IntentEventID != intents[0].EventID {
		t.Fatalf("result.IntentEventID = %q; want %q",
			results[0].IntentEventID, intents[0].EventID)
	}
}

func TestIntegration_PanicRecovers_BeforeQuarantine(t *testing.T) {
	t.Parallel()
	ih := newIntegrationHarness(t, 3)

	req := ih.queryRequest("k-recover-1")
	res, err := ih.disp.Dispatch(context.Background(), req)

	if err != nil {
		t.Fatalf("Dispatch: %v; want nil error after retry-absorbed panics", err)
	}
	if got, want := res.AdapterID, ih.wrapped.ID(); got != want {
		t.Fatalf("Result.AdapterID = %q; want %q", got, want)
	}

	concrete, ok := ih.deadLet.(*dispatcher.InMemoryDeadLetter)
	if !ok {
		t.Fatalf("deadLetter type = %T; want *dispatcher.InMemoryDeadLetter", ih.deadLet)
	}
	if records := concrete.Records(); len(records) != 0 {
		t.Fatalf("dead-letter records = %d; want 0", len(records))
	}

	intents := ih.writer.intentEvents()
	results := ih.writer.resultEvents()
	if len(intents) != 1 {
		t.Fatalf("intents = %d; want 1", len(intents))
	}
	if len(results) != 1 {
		t.Fatalf("results = %d; want 1", len(results))
	}
	if results[0].Code != core.OK {
		t.Fatalf("result.Code = %v; want OK", results[0].Code)
	}

	// InMemoryOutbox assigns ids "oi-<tenant>-<seq>" starting at seq 1.
	rec, getErr := ih.outbox.Get(context.Background(), "oi-t1-1")
	if getErr != nil {
		t.Fatalf("outbox.Get(\"oi-t1-1\"): %v", getErr)
	}
	if rec.Attempts != 4 {
		t.Fatalf("Attempts = %d; want 4 (three panics + one success)", rec.Attempts)
	}
	if rec.Status != dispatcher.StatusResulted {
		t.Fatalf("outbox Status = %v; want StatusResulted", rec.Status)
	}
}
