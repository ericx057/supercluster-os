package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
)

func TestNewDispatcherRequiresAllSeams(t *testing.T) {
	t.Parallel()
	w := newRecordingWriter()
	id := NewStubIdentityVerifier()
	ls := NewNoopLoadShedder()
	res := NewInMemorySourceResolver()
	ob := NewInMemoryOutbox()
	im := NewIdempotencyRegistry(16, time.Minute)
	type nilCase struct {
		name string
		make func() (*Dispatcher, error)
	}
	cases := []nilCase{
		{"audit", func() (*Dispatcher, error) { return NewDispatcher(nil, id, ls, res, ob, im) }},
		{"identity", func() (*Dispatcher, error) { return NewDispatcher(w, nil, ls, res, ob, im) }},
		{"loadshedder", func() (*Dispatcher, error) { return NewDispatcher(w, id, nil, res, ob, im) }},
		{"resolver", func() (*Dispatcher, error) { return NewDispatcher(w, id, ls, nil, ob, im) }},
		{"outbox", func() (*Dispatcher, error) { return NewDispatcher(w, id, ls, res, nil, im) }},
		{"idempotency", func() (*Dispatcher, error) { return NewDispatcher(w, id, ls, res, ob, nil) }},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d, err := tc.make()
			if d != nil || err == nil {
				t.Fatalf("nil %s: dispatcher = %v err = %v", tc.name, d, err)
			}
			var ce *core.Error
			if !errors.As(err, &ce) {
				t.Fatalf("err = %T want *core.Error", err)
			}
		})
	}
}

func TestDispatchHappyPathQuery(t *testing.T) {
	h := newTestDispatcher(t)
	req := h.queryReq("t1", "p1", "s1", "tbl", "idem-q1")
	res, err := h.disp.Dispatch(context.Background(), req)
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if res.AdapterID != h.adapter.ID() {
		t.Fatalf("Result.AdapterID = %v want %v", res.AdapterID, h.adapter.ID())
	}
	intents := h.writer.IntentEvents()
	results := h.writer.ResultEvents()
	if len(intents) != 1 || len(results) != 1 {
		t.Fatalf("counts: intents=%d results=%d (want 1,1)", len(intents), len(results))
	}
	if len(h.writer.DeniedEvents()) != 0 {
		t.Fatalf("denials = %d want 0", len(h.writer.DeniedEvents()))
	}
	intent := intents[0]
	result := results[0]
	if intent.TenantID != "t1" || intent.PrincipalID != "p1" || intent.SourceID != "s1" {
		t.Fatalf("intent identity wrong: %+v", intent)
	}
	if intent.IdempotencyKey != "idem-q1" {
		t.Fatalf("IdempotencyKey = %q want idem-q1", intent.IdempotencyKey)
	}
	if intent.QueryHash != req.Hash() {
		t.Fatalf("QueryHash mismatch")
	}
	if intent.AdapterID != h.adapter.ID() {
		t.Fatalf("intent.AdapterID = %v want %v", intent.AdapterID, h.adapter.ID())
	}
	if intent.AdapterVersion != h.adapter.Version() {
		t.Fatalf("intent.AdapterVersion = %q want %q", intent.AdapterVersion, h.adapter.Version())
	}
	if intent.Operation != "select" || intent.Target != "tbl" {
		t.Fatalf("intent op/target wrong: %+v", intent)
	}
	if result.IntentEventID != intent.EventID {
		t.Fatalf("result.IntentEventID(%q) != intent.EventID(%q)", result.IntentEventID, intent.EventID)
	}
	if result.Code != core.OK {
		t.Fatalf("Code = %v want OK", result.Code)
	}
	if result.Retryable {
		t.Fatalf("Retryable = true on OK")
	}
	if result.RowsScanned != res.RowCount {
		t.Fatalf("RowsScanned %d != Result.RowCount %d", result.RowsScanned, res.RowCount)
	}
	if result.LatencyMs < 0 {
		t.Fatalf("LatencyMs = %v want >= 0", result.LatencyMs)
	}
	rec, err := h.outbox.Get(context.Background(), intent.EventID)
	if err == nil && rec.Status != StatusResulted {
		rec = h.lastOutboxRecord(t)
	} else if err != nil {
		rec = h.lastOutboxRecord(t)
	}
	if rec.Status != StatusResulted {
		t.Fatalf("outbox Status = %v want StatusResulted", rec.Status)
	}
}

func TestDispatchHappyPathMutateWithIdempotencyKey(t *testing.T) {
	h := newTestDispatcher(t)
	req := h.mutateReq("t1", "p1", "s1", "tbl", core.MutationVerbInsert, "idem-m1")
	if _, err := h.disp.Dispatch(context.Background(), req); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	intents := h.writer.IntentEvents()
	results := h.writer.ResultEvents()
	if len(intents) != 1 || len(results) != 1 {
		t.Fatalf("intents=%d results=%d (want 1,1)", len(intents), len(results))
	}
	if intents[0].Operation != "insert" {
		t.Fatalf("Operation = %q want insert", intents[0].Operation)
	}
	if _, ok, err := h.idem.Lookup(context.Background(), "t1", "idem-m1"); err != nil || !ok {
		t.Fatalf("idempotency cache should hold the result after success: ok=%v err=%v", ok, err)
	}
}

func TestDispatchIdempotencyReplayReturnsCachedResult(t *testing.T) {
	h := newTestDispatcher(t)
	req := h.mutateReq("t1", "p1", "s1", "tbl", core.MutationVerbInsert, "idem-replay")
	res1, err := h.disp.Dispatch(context.Background(), req)
	if err != nil {
		t.Fatalf("first Dispatch: %v", err)
	}
	panicAdapter := &panickingAdapter{id: "panic-adapter", version: "p-1"}
	conn, _ := panicAdapter.Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})
	h.resolver.Set("t1", "s1", ResolvedSource{Adapter: panicAdapter, Connection: conn})
	res2, err := h.disp.Dispatch(context.Background(), req)
	if err != nil {
		t.Fatalf("replay Dispatch: %v", err)
	}
	if res2.ResultID != res1.ResultID || res2.AdapterID != res1.AdapterID {
		t.Fatalf("replay result diverges: %+v vs %+v", res2, res1)
	}
	intents := h.writer.IntentEvents()
	results := h.writer.ResultEvents()
	if len(intents) != 2 || len(results) != 2 {
		t.Fatalf("audit pair count: intents=%d results=%d (want 2,2)", len(intents), len(results))
	}
	if results[1].Code != core.OK {
		t.Fatalf("replay Code = %v want OK", results[1].Code)
	}
}

func TestDispatchIdempotencyLookupErrorFailsClosed(t *testing.T) {
	h := newTestDispatcher(t)
	spy := &staticErrAdapter{id: "spy", version: "v1", err: core.New(core.INTERNAL_ERROR, "adapter must not be invoked")}
	conn, _ := spy.Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})
	h.resolver.Set("t1", "s1", ResolvedSource{Adapter: spy, Connection: conn})

	failing := &erroringIdempotency{err: errors.New("idempotency store down")}
	d, err := NewDispatcher(h.writer, h.identity, h.shedder, h.resolver, h.outbox, failing,
		WithClock(h.clock), WithEventIDGen(h.eventID), WithDeadLetter(h.deadLet))
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	req := h.mutateReq("t1", "p1", "s1", "tbl", core.MutationVerbInsert, "idem-fail")
	_, dispatchErr := d.Dispatch(context.Background(), req)
	var ce *core.Error
	if !errors.As(dispatchErr, &ce) || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("Dispatch err = %v want *core.Error{Code: SOURCE_UNAVAILABLE}", dispatchErr)
	}
	if spy.callCount() != 0 {
		t.Fatalf("adapter callCount = %d want 0 (must never be invoked on a Lookup error)", spy.callCount())
	}
	den := h.writer.DeniedEvents()
	if len(den) != 1 || den[0].Reason != core.SOURCE_UNAVAILABLE {
		t.Fatalf("want exactly one DeniedEvent{Reason: SOURCE_UNAVAILABLE}, got %+v", den)
	}
}

func TestDispatchInvalidQueryEmitsDeniedOnly(t *testing.T) {
	h := newTestDispatcher(t)
	req := h.queryReq("", "p1", "s1", "tbl", "idem")
	_, err := h.disp.Dispatch(context.Background(), req)
	if err == nil {
		t.Fatalf("want error on invalid Request")
	}
	if len(h.writer.IntentEvents()) != 0 || len(h.writer.ResultEvents()) != 0 {
		t.Fatalf("intent/result emitted on invalid Request")
	}
	d := h.writer.DeniedEvents()
	if len(d) != 1 {
		t.Fatalf("denials = %d want 1", len(d))
	}
	if d[0].Reason != core.INVALID_QUERY {
		t.Fatalf("Reason = %v want INVALID_QUERY", d[0].Reason)
	}
}

func TestDispatchIdentityFailureEmitsDenied(t *testing.T) {
	h := newTestDispatcher(t)
	h.swapIdentity(t, &staticDenyIdentity{code: core.PERMISSION_DENIED})
	req := h.queryReq("t1", "p1", "s1", "tbl", "idem-id")
	_, err := h.disp.Dispatch(context.Background(), req)
	if err == nil {
		t.Fatalf("want error")
	}
	d := h.writer.DeniedEvents()
	if len(d) != 1 {
		t.Fatalf("denials = %d want 1", len(d))
	}
	if d[0].Reason != core.PERMISSION_DENIED {
		t.Fatalf("Reason = %v want PERMISSION_DENIED", d[0].Reason)
	}
	if len(h.writer.IntentEvents()) != 0 {
		t.Fatalf("intent emitted on identity denial")
	}
}

func TestDispatchLoadShedEmitsDenied(t *testing.T) {
	h := newTestDispatcher(t)
	h.swapLoadShedder(t, RejectingLoadShedder{})
	req := h.queryReq("t1", "p1", "s1", "tbl", "idem-ls")
	_, err := h.disp.Dispatch(context.Background(), req)
	if err == nil {
		t.Fatalf("want error")
	}
	d := h.writer.DeniedEvents()
	if len(d) != 1 {
		t.Fatalf("denials = %d want 1", len(d))
	}
	if d[0].Reason != core.RATE_LIMITED {
		t.Fatalf("Reason = %v want RATE_LIMITED", d[0].Reason)
	}
}

func TestDispatchSourceNotFoundEmitsIntentAndResultDenied(t *testing.T) {
	h := newTestDispatcher(t)
	req := h.queryReq("t1", "p1", "missing-source", "tbl", "idem-sn")
	_, err := h.disp.Dispatch(context.Background(), req)
	if err == nil {
		t.Fatalf("want error")
	}
	if got := len(h.writer.IntentEvents()); got != 1 {
		t.Fatalf("intents = %d want 1", got)
	}
	results := h.writer.ResultEvents()
	if len(results) != 1 {
		t.Fatalf("results = %d want 1", len(results))
	}
	if results[0].Code != core.SCHEMA_NOT_FOUND {
		t.Fatalf("Code = %v want SCHEMA_NOT_FOUND", results[0].Code)
	}
	rec := h.lastOutboxRecord(t)
	if rec.Status != StatusFailed {
		t.Fatalf("outbox Status = %v want StatusFailed", rec.Status)
	}
}

func TestDispatchAuditIntentFailureMarksOutboxFailed(t *testing.T) {
	h := newTestDispatcher(t)
	h.writer.errOnFirstWriteIntent(core.New(core.INTERNAL_ERROR, "audit_down"))
	req := h.queryReq("t1", "p1", "s1", "tbl", "idem-af")
	_, err := h.disp.Dispatch(context.Background(), req)
	if err == nil {
		t.Fatalf("want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("err code = %v want INTERNAL_ERROR (err=%v)", ce, err)
	}
	if len(h.writer.ResultEvents()) != 0 {
		t.Fatalf("DataResult written after intent failure")
	}
	rec := h.lastOutboxRecord(t)
	if rec.Status != StatusFailed {
		t.Fatalf("outbox Status = %v want StatusFailed", rec.Status)
	}
}

func TestDispatchAdapterRetryableErrorRetries(t *testing.T) {
	h := newTestDispatcher(t)
	r := &retryableAdapter{
		id: "retry-adapter", version: "r-1",
		failFirst: 2,
		err:       core.New(core.SOURCE_UNAVAILABLE, "unavailable"),
	}
	conn, _ := r.Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})
	h.resolver.Set("t1", "s1", ResolvedSource{Adapter: r, Connection: conn})
	req := h.queryReq("t1", "p1", "s1", "tbl", "idem-rt")
	if _, err := h.disp.Dispatch(context.Background(), req); err != nil {
		t.Fatalf("Dispatch (retryable success): %v", err)
	}
	if got := len(h.writer.IntentEvents()); got != 1 {
		t.Fatalf("intents = %d want 1", got)
	}
	if got := len(h.writer.ResultEvents()); got != 1 {
		t.Fatalf("results = %d want 1", got)
	}
	if r.callCount() < 3 {
		t.Fatalf("adapter called %d times want >=3", r.callCount())
	}
}

func TestDispatchAdapterNonRetryableErrorNoRetry(t *testing.T) {
	h := newTestDispatcher(t)
	a := &staticErrAdapter{id: "static-err", version: "s-1", err: core.New(core.PERMISSION_DENIED, "denied_by_adapter")}
	conn, _ := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})
	h.resolver.Set("t1", "s1", ResolvedSource{Adapter: a, Connection: conn})
	req := h.queryReq("t1", "p1", "s1", "tbl", "idem-nr")
	_, err := h.disp.Dispatch(context.Background(), req)
	if err == nil {
		t.Fatalf("want error")
	}
	if a.callCount() != 1 {
		t.Fatalf("adapter calls = %d want 1", a.callCount())
	}
	results := h.writer.ResultEvents()
	if len(results) != 1 {
		t.Fatalf("results = %d want 1", len(results))
	}
	if results[0].Code != core.PERMISSION_DENIED {
		t.Fatalf("Code = %v want PERMISSION_DENIED", results[0].Code)
	}
	rec := h.lastOutboxRecord(t)
	if rec.Status != StatusResulted {
		t.Fatalf("outbox Status = %v want StatusResulted", rec.Status)
	}
}

func TestDispatchAdapterPanicQuarantinesAfterRetries(t *testing.T) {
	h := newTestDispatcher(t)
	p := &panickingAdapter{id: "always-panic", version: "p-1"}
	conn, _ := p.Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})
	h.resolver.Set("t1", "s1", ResolvedSource{Adapter: p, Connection: conn})
	req := h.queryReq("t1", "p1", "s1", "tbl", "idem-pn")
	_, err := h.disp.Dispatch(context.Background(), req)
	if err == nil {
		t.Fatalf("want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("err code = %v want INTERNAL_ERROR (err=%v)", ce, err)
	}
	if p.callCount() != DefaultMaxAdapterRetries {
		t.Fatalf("adapter calls = %d want %d", p.callCount(), DefaultMaxAdapterRetries)
	}
	results := h.writer.ResultEvents()
	if len(results) != 1 || results[0].Code != core.INTERNAL_ERROR {
		t.Fatalf("results = %+v want one INTERNAL_ERROR", results)
	}
	rec := h.lastOutboxRecord(t)
	if rec.Status != StatusFailed {
		t.Fatalf("outbox Status = %v want StatusFailed", rec.Status)
	}
	dlRecords := h.disp.DeadLetter().(*InMemoryDeadLetter).Records()
	if len(dlRecords) != 1 {
		t.Fatalf("dead-letter records = %d want 1", len(dlRecords))
	}
	if dlRecords[0].Cause != "panic" {
		t.Fatalf("Cause = %q want %q", dlRecords[0].Cause, "panic")
	}
	if dlRecords[0].Intent.Attempts != DefaultMaxAdapterRetries {
		t.Fatalf("Attempts = %d want %d", dlRecords[0].Intent.Attempts, DefaultMaxAdapterRetries)
	}
}

func TestDispatchRespectsContextCancellation(t *testing.T) {
	h := newTestDispatcher(t)
	sentinel := &countingIdentity{}
	h.swapIdentity(t, sentinel)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := h.queryReq("t1", "p1", "s1", "tbl", "idem-ctx")
	_, err := h.disp.Dispatch(ctx, req)
	if err == nil {
		t.Fatalf("want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.QUERY_TIMEOUT {
		t.Fatalf("err code = %v want QUERY_TIMEOUT", ce)
	}
	d := h.writer.DeniedEvents()
	if len(d) != 1 || d[0].Reason != core.QUERY_TIMEOUT {
		t.Fatalf("denied = %+v want one QUERY_TIMEOUT", d)
	}
	if sentinel.calls() != 0 {
		t.Fatalf("identity called %d times; must be 0 (ctx-cancel precedes identity)", sentinel.calls())
	}
}

func TestDispatchConcurrent(t *testing.T) {
	h := newTestDispatcher(t)
	const N = 64
	var wg sync.WaitGroup
	wg.Add(N)
	for i := 0; i < N; i++ {
		i := i
		go func() {
			defer wg.Done()
			req := h.queryReq("t1", "p1", "s1", "tbl", "idem-c-"+id(i))
			if _, err := h.disp.Dispatch(context.Background(), req); err != nil {
				t.Errorf("Dispatch[%d]: %v", i, err)
			}
		}()
	}
	wg.Wait()
	if got := len(h.writer.IntentEvents()); got != N {
		t.Fatalf("intents = %d want %d", got, N)
	}
	if got := len(h.writer.ResultEvents()); got != N {
		t.Fatalf("results = %d want %d", got, N)
	}
}

func TestDispatchAuditEventsNeverContainRawValues(t *testing.T) {
	h := newTestDispatcher(t)
	mut := &core.Mutation{
		Source: "s1",
		Verb:   core.MutationVerbInsert,
		Target: "tbl",
		Record: map[string]core.FilterValue{
			"secret_field": core.NewStringFilterValue("SUPER_SECRET"),
		},
		IdempotencyKey: "idem-secret",
	}
	req := Request{
		Op: OpMutate, Tenant: "t1", Principal: "p1", SourceID: "s1",
		Mutation: mut, IdempotencyKey: "idem-secret",
	}
	if _, err := h.disp.Dispatch(context.Background(), req); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	for _, raw := range h.writer.IntentRaw() {
		if strings.Contains(string(raw), "SUPER_SECRET") {
			t.Fatalf("DataIntentEvent JSON contains plaintext: %s", string(raw))
		}
	}
	for _, raw := range h.writer.ResultRaw() {
		if strings.Contains(string(raw), "SUPER_SECRET") {
			t.Fatalf("DataResultEvent JSON contains plaintext: %s", string(raw))
		}
	}
}

func TestDispatch_NoopAdapterEmitsIntentResultPair(t *testing.T) {
	h := newTestDispatcher(t)
	req := h.queryReq("t1", "p1", "s1", "tbl", "idem-exit")
	if _, err := h.disp.Dispatch(context.Background(), req); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	intents := h.writer.IntentEvents()
	results := h.writer.ResultEvents()
	if len(intents) != 1 || len(results) != 1 {
		t.Fatalf("counts: intents=%d results=%d (want 1,1)", len(intents), len(results))
	}
	intent, result := intents[0], results[0]
	if result.IntentEventID != intent.EventID {
		t.Fatalf("intent.EventID(%q) != result.IntentEventID(%q)", intent.EventID, result.IntentEventID)
	}
	if intent.TenantID != result.TenantID || intent.SourceID != result.SourceID ||
		intent.Operation != result.Operation || intent.Target != result.Target ||
		intent.AdapterID != result.AdapterID {
		ix, _ := json.Marshal(intent)
		rx, _ := json.Marshal(result)
		t.Fatalf("intent/result fields diverge:\n%s\n%s", ix, rx)
	}
}

type staticDenyIdentity struct {
	code core.ErrorCode
}

func (s *staticDenyIdentity) Verify(_ context.Context, _, _ string) error {
	return core.New(s.code, "static_deny")
}

type countingIdentity struct {
	mu    sync.Mutex
	count int
}

func (c *countingIdentity) Verify(_ context.Context, _, _ string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.count++
	return nil
}

func (c *countingIdentity) calls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.count
}

type recordingWriter struct {
	mu        sync.Mutex
	intents   []audit.DataIntentEvent
	results   []audit.DataResultEvent
	denials   []audit.DataDeniedEvent
	intentRaw [][]byte
	resultRaw [][]byte
	intentErr error
	resultErr error
	deniedErr error
}

func newRecordingWriter() *recordingWriter {
	return &recordingWriter{}
}

func (w *recordingWriter) WriteIntent(_ context.Context, e audit.DataIntentEvent) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.intentErr != nil {
		err := w.intentErr
		w.intentErr = nil
		return err
	}
	b, _ := json.Marshal(e)
	w.intents = append(w.intents, e)
	w.intentRaw = append(w.intentRaw, b)
	return nil
}

func (w *recordingWriter) WriteResult(_ context.Context, e audit.DataResultEvent) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.resultErr != nil {
		err := w.resultErr
		w.resultErr = nil
		return err
	}
	b, _ := json.Marshal(e)
	w.results = append(w.results, e)
	w.resultRaw = append(w.resultRaw, b)
	return nil
}

func (w *recordingWriter) WriteDenied(_ context.Context, e audit.DataDeniedEvent) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.deniedErr != nil {
		err := w.deniedErr
		w.deniedErr = nil
		return err
	}
	w.denials = append(w.denials, e)
	return nil
}

func (w *recordingWriter) errOnFirstWriteIntent(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.intentErr = err
}

func (w *recordingWriter) IntentEvents() []audit.DataIntentEvent {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]audit.DataIntentEvent, len(w.intents))
	copy(out, w.intents)
	return out
}

func (w *recordingWriter) ResultEvents() []audit.DataResultEvent {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]audit.DataResultEvent, len(w.results))
	copy(out, w.results)
	return out
}

func (w *recordingWriter) DeniedEvents() []audit.DataDeniedEvent {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]audit.DataDeniedEvent, len(w.denials))
	copy(out, w.denials)
	return out
}

func (w *recordingWriter) IntentRaw() [][]byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([][]byte, len(w.intentRaw))
	for i, b := range w.intentRaw {
		out[i] = append([]byte(nil), b...)
	}
	return out
}

func (w *recordingWriter) ResultRaw() [][]byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([][]byte, len(w.resultRaw))
	for i, b := range w.resultRaw {
		out[i] = append([]byte(nil), b...)
	}
	return out
}
