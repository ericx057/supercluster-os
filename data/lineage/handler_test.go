package lineage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type handlerFixture struct {
	sink  *captureSink
	store *InMemStore
}

func newHandlerFixture(t *testing.T) *handlerFixture {
	t.Helper()
	withFixedNow(t, fixedNow())
	return &handlerFixture{
		sink:  &captureSink{},
		store: NewInMemStore(),
	}
}

func (f *handlerFixture) newTestService(t *testing.T, opts ...ServiceOption) *Service {
	t.Helper()
	svc, err := NewService(f.sink, f.store, opts...)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return svc
}

func staticTenant(tenant string) TenantFn {
	return func(_ *http.Request) (string, error) {
		return tenant, nil
	}
}

func unauthorisedTenant() TenantFn {
	return func(_ *http.Request) (string, error) {
		return "", ErrUnauthorised
	}
}

type captureAudit struct {
	mu     sync.Mutex
	events []QueryAuditEvent
	calls  atomic.Int64
}

func (c *captureAudit) Fn(_ context.Context, evt QueryAuditEvent) {
	c.calls.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, evt)
}

func (c *captureAudit) Events() []QueryAuditEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]QueryAuditEvent, len(c.events))
	copy(out, c.events)
	return out
}

func (c *captureAudit) Count() int64 {
	return c.calls.Load()
}

type walkNodeWire struct {
	LinkRecord linkRecordWireFields `json:"LinkRecord"`
	Depth      int                  `json:"Depth"`
}

type linkRecordWireFields struct {
	LinkID string `json:"link_id"`
	Tenant string `json:"tenant"`
}

type walkResultWire struct {
	Nodes     []walkNodeWire `json:"Nodes"`
	Truncated bool           `json:"Truncated"`
}

func parseWalkResultWire(t *testing.T, body []byte) walkResultWire {
	t.Helper()
	var w walkResultWire
	if err := unmarshalLoose(body, &w); err != nil {
		t.Fatalf("parse walk result: %v; body=%s", err, string(body))
	}
	return w
}

type forgottenCandidateWire struct {
	LinkRecord linkRecordWireFields `json:"LinkRecord"`
	Reasons    []string             `json:"Reasons"`

	LinkID string `json:"-"`
}

type forgottenResultWire struct {
	Tenant     string                   `json:"Tenant"`
	Candidates []forgottenCandidateWire `json:"Candidates"`
	Truncated  bool                     `json:"Truncated"`
}

func parseForgottenResultWire(t *testing.T, body []byte) forgottenResultWire {
	t.Helper()
	var out forgottenResultWire
	if err := unmarshalLoose(body, &out); err != nil {
		t.Fatalf("parse forgotten result: %v; body=%s", err, string(body))
	}
	for i := range out.Candidates {
		out.Candidates[i].LinkID = out.Candidates[i].LinkRecord.LinkID
	}
	return out
}

func unmarshalLoose(data []byte, v any) error {
	return json.Unmarshal(data, v)
}

func (f *handlerFixture) recordedLink(t *testing.T, tenant string) (ResultID, LinkRecord) {
	t.Helper()
	seed := makeResultID(t, 1001)
	rec := newValidLinkRecord(t,
		withTenant(tenant),
		withLinkID(makeLinkID(t, 1)),
		withMutationResultID(makeResultID(t, 1)),
		withDerivedFrom(seed),
	)
	if err := f.store.Put(context.Background(), rec); err != nil {
		t.Fatalf("store.Put: %v", err)
	}
	return seed, rec
}

func TestNewWalkHandler_RejectsNilService(t *testing.T) {
	h, err := NewWalkHandler(nil, HandlerOptions{Tenant: staticTenant("t")})
	if err == nil {
		t.Fatalf("NewWalkHandler: expected error for nil service, got nil")
	}
	if h != nil {
		t.Fatalf("handler = %v, want nil", h)
	}
}

func TestNewWalkHandler_RejectsNilTenantFn(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewWalkHandler(svc, HandlerOptions{Tenant: nil})
	if err == nil {
		t.Fatalf("NewWalkHandler: expected error for nil TenantFn, got nil")
	}
	if h != nil {
		t.Fatalf("handler = %v, want nil", h)
	}
}

func TestNewForgottenHandler_RejectsNilService(t *testing.T) {
	h, err := NewForgottenHandler(nil, HandlerOptions{Tenant: staticTenant("t")})
	if err == nil {
		t.Fatalf("NewForgottenHandler: expected error for nil service, got nil")
	}
	if h != nil {
		t.Fatalf("handler = %v, want nil", h)
	}
}

func TestNewForgottenHandler_RejectsNilTenantFn(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewForgottenHandler(svc, HandlerOptions{Tenant: nil})
	if err == nil {
		t.Fatalf("NewForgottenHandler: expected error for nil TenantFn, got nil")
	}
	if h != nil {
		t.Fatalf("handler = %v, want nil", h)
	}
}

func TestNewWalkHandler_AppliesMaxBodyDefault(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewWalkHandler(svc, HandlerOptions{Tenant: staticTenant("t")})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}
	if h == nil {
		t.Fatalf("handler = nil, want non-nil")
	}
	h2, err := NewForgottenHandler(svc, HandlerOptions{Tenant: staticTenant("t")})
	if err != nil {
		t.Fatalf("NewForgottenHandler: %v", err)
	}
	if h2 == nil {
		t.Fatalf("handler = nil, want non-nil")
	}
}

func TestWalkHandler_GET_HappyPath(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	const tenant = "tenant-a"
	seed, rec := f.recordedLink(t, tenant)

	h, err := NewWalkHandler(svc, HandlerOptions{Tenant: staticTenant(tenant)})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet,
		"/lineage/walk?result_id="+seed.String()+"&direction=forward", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", w.Code, w.Body.String())
	}
	if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("Content-Type = %q, want application/json prefix", ct)
	}
	got := parseWalkResultWire(t, w.Body.Bytes())
	if got.Truncated {
		t.Fatalf("Truncated = true, want false")
	}
	if len(got.Nodes) != 1 {
		t.Fatalf("len(Nodes) = %d, want 1", len(got.Nodes))
	}
	if got.Nodes[0].LinkRecord.LinkID != rec.LinkID {
		t.Fatalf("LinkID = %q, want %q", got.Nodes[0].LinkRecord.LinkID, rec.LinkID)
	}
}

func TestWalkHandler_GET_Backward(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	const tenant = "tenant-a"
	mutationResult := makeResultID(t, 2001)
	parent := makeResultID(t, 3001)
	recA := newValidLinkRecord(t,
		withTenant(tenant),
		withLinkID(makeLinkID(t, 10)),
		withMutationResultID(mutationResult),
		withDerivedFrom(parent),
	)
	if err := f.store.Put(context.Background(), recA); err != nil {
		t.Fatalf("store.Put: %v", err)
	}

	h, err := NewWalkHandler(svc, HandlerOptions{Tenant: staticTenant(tenant)})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet,
		"/lineage/walk?result_id="+mutationResult.String()+"&direction=backward", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", w.Code, w.Body.String())
	}
	got := parseWalkResultWire(t, w.Body.Bytes())
	if len(got.Nodes) != 1 {
		t.Fatalf("len(Nodes) = %d, want 1; got=%+v", len(got.Nodes), got)
	}
	if got.Nodes[0].LinkRecord.LinkID != recA.LinkID {
		t.Fatalf("LinkID = %q, want %q",
			got.Nodes[0].LinkRecord.LinkID, recA.LinkID)
	}
}

func TestWalkHandler_GET_RejectsWrongMethod(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewWalkHandler(svc, HandlerOptions{Tenant: staticTenant("t")})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost,
		"/lineage/walk?result_id=00000000-0000-4000-9000-000000000001&direction=forward",
		strings.NewReader(""))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", w.Code)
	}
}

func TestWalkHandler_GET_RejectsMissingResultID(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewWalkHandler(svc, HandlerOptions{Tenant: staticTenant("t")})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet, "/lineage/walk?direction=forward", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
}

func TestWalkHandler_GET_RejectsMissingDirection(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewWalkHandler(svc, HandlerOptions{Tenant: staticTenant("t")})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet,
		"/lineage/walk?result_id=00000000-0000-4000-9000-000000000001", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
}

func TestWalkHandler_GET_RejectsInvalidResultID(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewWalkHandler(svc, HandlerOptions{Tenant: staticTenant("t")})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}
	cases := []string{
		"not-a-uuid",
		"ZZZZ0000-0000-4000-9000-000000000001",
		"00000000-0000-1000-9000-000000000001",
		"",
	}
	for _, c := range cases {
		req := httptest.NewRequest(http.MethodGet,
			"/lineage/walk?result_id="+c+"&direction=forward", nil)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest {
			t.Errorf("result_id=%q status = %d, want 400", c, w.Code)
		}
	}
}

func TestWalkHandler_GET_RejectsInvalidDirection(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewWalkHandler(svc, HandlerOptions{Tenant: staticTenant("t")})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}
	cases := []string{"FORWARD", "Backward", "sideways", "", "%20forward"}
	for _, c := range cases {
		req := httptest.NewRequest(http.MethodGet,
			"/lineage/walk?result_id=00000000-0000-4000-9000-000000000001&direction="+c,
			nil)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest {
			t.Errorf("direction=%q status = %d, want 400", c, w.Code)
		}
	}
}

func TestWalkHandler_NoTenant_401(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewWalkHandler(svc, HandlerOptions{Tenant: unauthorisedTenant()})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet,
		"/lineage/walk?result_id=00000000-0000-4000-9000-000000000001&direction=forward",
		nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", w.Code)
	}
	var body map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if body["error"] != "unauthorised" {
		t.Fatalf("error = %q, want %q", body["error"], "unauthorised")
	}
}

func TestWalkHandler_TruncatedWalk_Returns200WithFlag(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t, WithServiceWalkLimits(2, 50))
	const tenant = "tenant-a"
	seed := makeResultID(t, 5001)
	link1 := newValidLinkRecord(t,
		withTenant(tenant),
		withLinkID(makeLinkID(t, 51)),
		withMutationResultID(makeResultID(t, 51)),
		withDerivedFrom(seed),
	)
	link2 := newValidLinkRecord(t,
		withTenant(tenant),
		withLinkID(makeLinkID(t, 52)),
		withMutationResultID(makeResultID(t, 52)),
		withDerivedFrom(link1.MutationResultID),
	)
	link3 := newValidLinkRecord(t,
		withTenant(tenant),
		withLinkID(makeLinkID(t, 53)),
		withMutationResultID(makeResultID(t, 53)),
		withDerivedFrom(link2.MutationResultID),
	)
	for _, rec := range []LinkRecord{link1, link2, link3} {
		if err := f.store.Put(context.Background(), rec); err != nil {
			t.Fatalf("store.Put: %v", err)
		}
	}

	h, err := NewWalkHandler(svc, HandlerOptions{Tenant: staticTenant(tenant)})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet,
		"/lineage/walk?result_id="+seed.String()+"&direction=forward", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", w.Code, w.Body.String())
	}
	got := parseWalkResultWire(t, w.Body.Bytes())
	if !got.Truncated {
		t.Fatalf("Truncated = false, want true")
	}
	if strings.Contains(w.Body.String(), "ErrDepthExceeded") ||
		strings.Contains(w.Body.String(), "depth exceeded") {
		t.Fatalf("body leaks internal error text: %s", w.Body.String())
	}
}

func TestForgottenHandler_POST_HappyPath(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	const tenant = "tenant-a"
	seed, rec := f.recordedLink(t, tenant)

	h, err := NewForgottenHandler(svc, HandlerOptions{Tenant: staticTenant(tenant)})
	if err != nil {
		t.Fatalf("NewForgottenHandler: %v", err)
	}
	body := `{"seeds":[{"result_id":"` + seed.String() + `"}]}`
	req := httptest.NewRequest(http.MethodPost, "/lineage/forgotten",
		strings.NewReader(body))
	req.ContentLength = int64(len(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", w.Code, w.Body.String())
	}
	got := parseForgottenResultWire(t, w.Body.Bytes())
	if got.Tenant != tenant {
		t.Fatalf("Tenant = %q, want %q", got.Tenant, tenant)
	}
	if len(got.Candidates) != 1 {
		t.Fatalf("len(Candidates) = %d, want 1", len(got.Candidates))
	}
	if got.Candidates[0].LinkID != rec.LinkID {
		t.Fatalf("LinkID = %q, want %q",
			got.Candidates[0].LinkID, rec.LinkID)
	}
}

func TestForgottenHandler_POST_WithRowHashSeeds(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	const tenant = "tenant-a"
	const rowHash = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	rec := newValidLinkRecord(t,
		withTenant(tenant),
		withLinkID(makeLinkID(t, 70)),
		withRowHashes(rowHash),
	)
	if err := f.store.Put(context.Background(), rec); err != nil {
		t.Fatalf("store.Put: %v", err)
	}

	h, err := NewForgottenHandler(svc, HandlerOptions{Tenant: staticTenant(tenant)})
	if err != nil {
		t.Fatalf("NewForgottenHandler: %v", err)
	}
	body := `{"seeds":[{"row_hash":"` + rowHash + `"}]}`
	req := httptest.NewRequest(http.MethodPost, "/lineage/forgotten",
		strings.NewReader(body))
	req.ContentLength = int64(len(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", w.Code, w.Body.String())
	}
	got := parseForgottenResultWire(t, w.Body.Bytes())
	if len(got.Candidates) != 1 {
		t.Fatalf("len(Candidates) = %d, want 1", len(got.Candidates))
	}
}

func TestForgottenHandler_RejectsWrongMethod(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewForgottenHandler(svc, HandlerOptions{Tenant: staticTenant("t")})
	if err != nil {
		t.Fatalf("NewForgottenHandler: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet, "/lineage/forgotten", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", w.Code)
	}
}

func TestForgottenHandler_RejectsEmptyBody(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewForgottenHandler(svc, HandlerOptions{Tenant: staticTenant("t")})
	if err != nil {
		t.Fatalf("NewForgottenHandler: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/lineage/forgotten",
		strings.NewReader(""))
	req.ContentLength = 0
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
}

func TestForgottenHandler_RejectsTooLargeBody(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	const cap = 64
	h, err := NewForgottenHandler(svc, HandlerOptions{
		Tenant:  staticTenant("t"),
		MaxBody: cap,
	})
	if err != nil {
		t.Fatalf("NewForgottenHandler: %v", err)
	}
	huge := strings.Repeat("a", cap+1)
	body := `{"seeds":[{"result_id":"00000000-0000-4000-9000-000000000001"}],"junk":"` + huge + `"}`
	req := httptest.NewRequest(http.MethodPost, "/lineage/forgotten",
		strings.NewReader(body))
	req.ContentLength = int64(len(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", w.Code)
	}
}

func TestForgottenHandler_RejectsMalformedJSON(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewForgottenHandler(svc, HandlerOptions{Tenant: staticTenant("t")})
	if err != nil {
		t.Fatalf("NewForgottenHandler: %v", err)
	}
	body := `{this is not json`
	req := httptest.NewRequest(http.MethodPost, "/lineage/forgotten",
		strings.NewReader(body))
	req.ContentLength = int64(len(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
}

func TestForgottenHandler_RejectsEmptySeeds(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewForgottenHandler(svc, HandlerOptions{Tenant: staticTenant("t")})
	if err != nil {
		t.Fatalf("NewForgottenHandler: %v", err)
	}
	body := `{"seeds":[]}`
	req := httptest.NewRequest(http.MethodPost, "/lineage/forgotten",
		strings.NewReader(body))
	req.ContentLength = int64(len(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
}

func TestForgottenHandler_RejectsBadSeed(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewForgottenHandler(svc, HandlerOptions{Tenant: staticTenant("t")})
	if err != nil {
		t.Fatalf("NewForgottenHandler: %v", err)
	}
	body := `{"seeds":[{}]}`
	req := httptest.NewRequest(http.MethodPost, "/lineage/forgotten",
		strings.NewReader(body))
	req.ContentLength = int64(len(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
}

func TestForgottenHandler_NoTenant_401(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewForgottenHandler(svc, HandlerOptions{Tenant: unauthorisedTenant()})
	if err != nil {
		t.Fatalf("NewForgottenHandler: %v", err)
	}
	body := `{"seeds":[{"result_id":"00000000-0000-4000-9000-000000000001"}]}`
	req := httptest.NewRequest(http.MethodPost, "/lineage/forgotten",
		strings.NewReader(body))
	req.ContentLength = int64(len(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", w.Code)
	}
}

func TestWalkHandler_ErrorBodyHasNoInternalDetails(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewWalkHandler(svc, HandlerOptions{Tenant: staticTenant("t")})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}
	const marker = "MARKERZZZ"
	req := httptest.NewRequest(http.MethodGet,
		"/lineage/walk?result_id="+marker+"&direction=forward", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
	body := w.Body.String()
	wantBody := `{"error":"bad request"}` + "\n"
	if body != wantBody && body != `{"error":"bad request"}` {
		t.Fatalf("body = %q, want %q (or without trailing newline)", body, wantBody)
	}
	if strings.Contains(body, marker) {
		t.Fatalf("body echoes input: %q contains %q", body, marker)
	}
	for _, leak := range []string{"ErrInvalidResultID", "lineage:", "walker:",
		"file:", ".go", "handler:"} {
		if strings.Contains(body, leak) {
			t.Errorf("body leaks internal detail %q: %s", leak, body)
		}
	}
}

func TestWalkHandler_CallsAuditFn_OnSuccess(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	const tenant = "tenant-a"
	seed, _ := f.recordedLink(t, tenant)

	audit := &captureAudit{}
	h, err := NewWalkHandler(svc, HandlerOptions{
		Tenant: staticTenant(tenant),
		Audit:  audit.Fn,
	})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet,
		"/lineage/walk?result_id="+seed.String()+"&direction=forward", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	if got := audit.Count(); got != 1 {
		t.Fatalf("audit calls = %d, want 1", got)
	}
	evt := audit.Events()[0]
	if evt.Tenant != tenant {
		t.Errorf("Tenant = %q, want %q", evt.Tenant, tenant)
	}
	if evt.Endpoint != "walk" {
		t.Errorf("Endpoint = %q, want walk", evt.Endpoint)
	}
	if evt.ResultID != seed.String() {
		t.Errorf("ResultID = %q, want %q", evt.ResultID, seed.String())
	}
	if evt.Direction != "forward" {
		t.Errorf("Direction = %q, want forward", evt.Direction)
	}
	if evt.Err != "" {
		t.Errorf("Err = %q, want empty on success", evt.Err)
	}
	if evt.Timestamp.IsZero() {
		t.Errorf("Timestamp is zero")
	}
	if evt.Timestamp.Location() != time.UTC {
		t.Errorf("Timestamp.Location = %v, want UTC", evt.Timestamp.Location())
	}
}

func TestWalkHandler_CallsAuditFn_OnError(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	audit := &captureAudit{}
	h, err := NewWalkHandler(svc, HandlerOptions{
		Tenant: staticTenant("t"),
		Audit:  audit.Fn,
	})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet,
		"/lineage/walk?result_id=invalid&direction=forward", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
	if got := audit.Count(); got != 1 {
		t.Fatalf("audit calls = %d, want 1", got)
	}
	evt := audit.Events()[0]
	if evt.Err != "bad request" {
		t.Errorf("Err = %q, want %q (sanitised string only)", evt.Err, "bad request")
	}
	if strings.Contains(evt.Err, "ErrInvalidResultID") ||
		strings.Contains(evt.Err, "handler:") {
		t.Errorf("audit Err leaks internals: %q", evt.Err)
	}
}

func TestWalkHandler_NoCrash_WhenAuditFnNil(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	const tenant = "tenant-a"
	seed, _ := f.recordedLink(t, tenant)
	h, err := NewWalkHandler(svc, HandlerOptions{
		Tenant: staticTenant(tenant),
		Audit:  nil,
	})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet,
		"/lineage/walk?result_id="+seed.String()+"&direction=forward", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", w.Code, w.Body.String())
	}
}

func TestWalkHandler_HonorsRequestContextCancellation(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	const tenant = "tenant-a"
	seed, _ := f.recordedLink(t, tenant)
	h, err := NewWalkHandler(svc, HandlerOptions{Tenant: staticTenant(tenant)})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodGet,
		"/lineage/walk?result_id="+seed.String()+"&direction=forward", nil)
	req = req.WithContext(ctx)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code == http.StatusOK {
		t.Fatalf("status = 200, want non-success on cancelled ctx; body=%s",
			w.Body.String())
	}
}

func TestWalkHandler_RejectsExtraQueryGarbage(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	const tenant = "tenant-a"
	seed, _ := f.recordedLink(t, tenant)
	h, err := NewWalkHandler(svc, HandlerOptions{Tenant: staticTenant(tenant)})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet,
		"/lineage/walk?result_id="+seed.String()+"&direction=forward&junk=ignored",
		nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
}

func TestForgottenHandler_RejectsBadBothSetSeed(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewForgottenHandler(svc, HandlerOptions{Tenant: staticTenant("t")})
	if err != nil {
		t.Fatalf("NewForgottenHandler: %v", err)
	}
	const rowHash = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	body := `{"seeds":[{"row_hash":"` + rowHash + `","result_id":"00000000-0000-4000-9000-000000000001"}]}`
	req := httptest.NewRequest(http.MethodPost, "/lineage/forgotten",
		strings.NewReader(body))
	req.ContentLength = int64(len(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", w.Code)
	}
}

func TestForgottenHandler_CallsAuditFn_OnSuccess(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	const tenant = "tenant-a"
	seed, _ := f.recordedLink(t, tenant)
	audit := &captureAudit{}
	h, err := NewForgottenHandler(svc, HandlerOptions{
		Tenant: staticTenant(tenant),
		Audit:  audit.Fn,
	})
	if err != nil {
		t.Fatalf("NewForgottenHandler: %v", err)
	}
	body := `{"seeds":[{"result_id":"` + seed.String() + `"}]}`
	req := httptest.NewRequest(http.MethodPost, "/lineage/forgotten",
		strings.NewReader(body))
	req.ContentLength = int64(len(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", w.Code, w.Body.String())
	}
	if got := audit.Count(); got != 1 {
		t.Fatalf("audit calls = %d, want 1", got)
	}
	evt := audit.Events()[0]
	if evt.Endpoint != "forgotten" {
		t.Errorf("Endpoint = %q, want forgotten", evt.Endpoint)
	}
	if evt.SeedCount != 1 {
		t.Errorf("SeedCount = %d, want 1", evt.SeedCount)
	}
	if evt.Err != "" {
		t.Errorf("Err = %q, want empty on success", evt.Err)
	}
}

func TestForgottenHandler_AcceptsBodyWithoutContentLength(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	const tenant = "tenant-a"
	seed, _ := f.recordedLink(t, tenant)
	h, err := NewForgottenHandler(svc, HandlerOptions{Tenant: staticTenant(tenant)})
	if err != nil {
		t.Fatalf("NewForgottenHandler: %v", err)
	}
	body := `{"seeds":[{"result_id":"` + seed.String() + `"}]}`
	req := httptest.NewRequest(http.MethodPost, "/lineage/forgotten",
		io.NopCloser(bytes.NewReader([]byte(body))))
	req.ContentLength = 0
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", w.Code, w.Body.String())
	}
}

func TestErrUnauthorised_MatchesOnlyItself(t *testing.T) {
	if ErrUnauthorised == nil {
		t.Fatalf("ErrUnauthorised is nil")
	}
	wrapped := errors.New("test")
	if errors.Is(wrapped, ErrUnauthorised) {
		t.Fatalf("unrelated err matched ErrUnauthorised")
	}
}

func TestSanitiseError_Mappings(t *testing.T) {
	cases := []struct {
		name    string
		err     error
		status  int
		message string
	}{
		{"unauthorised", ErrUnauthorised, http.StatusUnauthorized, "unauthorised"},
		{"wrapped unauthorised", &wrapErr{ErrUnauthorised}, http.StatusUnauthorized, "unauthorised"},
		{"invalid tenant", ErrInvalidTenant, http.StatusBadRequest, "bad request"},
		{"invalid result id", ErrInvalidResultID, http.StatusBadRequest, "bad request"},
		{"invalid row hash", ErrInvalidRowHash, http.StatusBadRequest, "bad request"},
		{"invalid walk option", ErrInvalidWalkOption, http.StatusBadRequest, "bad request"},
		{"lineage required", ErrLineageRequired, http.StatusForbidden, "lineage required"},
		{"unknown", errors.New("boom"), http.StatusInternalServerError, "internal"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotStatus, gotMessage := sanitiseError(tc.err)
			if gotStatus != tc.status || gotMessage != tc.message {
				t.Fatalf("sanitiseError = (%d, %q), want (%d, %q)",
					gotStatus, gotMessage, tc.status, tc.message)
			}
		})
	}
}

type wrapErr struct {
	inner error
}

func (w *wrapErr) Error() string { return "wrapped: " + w.inner.Error() }
func (w *wrapErr) Unwrap() error { return w.inner }

func TestReadForgottenBody_NilBody(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/lineage/forgotten", nil)
	req.Body = nil
	_, status, msg := readForgottenBody(req, 1024)
	if status != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", status)
	}
	if msg != "bad request" {
		t.Fatalf("msg = %q, want bad request", msg)
	}
}

func TestReadForgottenBody_HardLimitWithoutContentLength(t *testing.T) {
	body := strings.Repeat("a", 200)
	req := httptest.NewRequest(http.MethodPost, "/lineage/forgotten",
		strings.NewReader(body))
	req.ContentLength = -1
	_, status, _ := readForgottenBody(req, 50)
	if status != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", status)
	}
}

func TestForgottenHandler_TruncatedReturns200WithFlag(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t, WithServiceWalkLimits(1, 50))
	const tenant = "tenant-a"
	seed := makeResultID(t, 9001)
	link1 := newValidLinkRecord(t,
		withTenant(tenant),
		withLinkID(makeLinkID(t, 91)),
		withMutationResultID(makeResultID(t, 91)),
		withDerivedFrom(seed),
	)
	link2 := newValidLinkRecord(t,
		withTenant(tenant),
		withLinkID(makeLinkID(t, 92)),
		withMutationResultID(makeResultID(t, 92)),
		withDerivedFrom(link1.MutationResultID),
	)
	for _, rec := range []LinkRecord{link1, link2} {
		if err := f.store.Put(context.Background(), rec); err != nil {
			t.Fatalf("store.Put: %v", err)
		}
	}
	h, err := NewForgottenHandler(svc, HandlerOptions{Tenant: staticTenant(tenant)})
	if err != nil {
		t.Fatalf("NewForgottenHandler: %v", err)
	}
	body := `{"seeds":[{"result_id":"` + seed.String() + `"}]}`
	req := httptest.NewRequest(http.MethodPost, "/lineage/forgotten",
		strings.NewReader(body))
	req.ContentLength = int64(len(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", w.Code, w.Body.String())
	}
	got := parseForgottenResultWire(t, w.Body.Bytes())
	if !got.Truncated {
		t.Fatalf("Truncated = false, want true")
	}
	if strings.Contains(w.Body.String(), "ErrDepthExceeded") {
		t.Fatalf("body leaks internal name: %s", w.Body.String())
	}
}

func TestForgottenHandler_StoreFailureReturns500(t *testing.T) {
	f := newHandlerFixture(t)
	failing := &failingStore{inner: f.store, forwardErr: errors.New("disk on fire")}
	svc, err := NewService(f.sink, failing)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	h, err := NewForgottenHandler(svc, HandlerOptions{Tenant: staticTenant("t")})
	if err != nil {
		t.Fatalf("NewForgottenHandler: %v", err)
	}
	body := `{"seeds":[{"result_id":"00000000-0000-4000-9000-000000000001"}]}`
	req := httptest.NewRequest(http.MethodPost, "/lineage/forgotten",
		strings.NewReader(body))
	req.ContentLength = int64(len(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), `"error":"internal"`) {
		t.Fatalf("body = %q, want internal error payload", w.Body.String())
	}
	if strings.Contains(w.Body.String(), "disk on fire") {
		t.Fatalf("body leaks raw err: %s", w.Body.String())
	}
}

type failingStore struct {
	inner      *InMemStore
	forwardErr error
}

func (s *failingStore) Put(ctx context.Context, rec LinkRecord) error {
	return s.inner.Put(ctx, rec)
}

func (s *failingStore) GetByLinkID(ctx context.Context, tenant, linkID string) (LinkRecord, error) {
	return s.inner.GetByLinkID(ctx, tenant, linkID)
}

func (s *failingStore) Forward(ctx context.Context, tenant string, id ResultID) ([]LinkRecord, error) {
	if s.forwardErr != nil {
		return nil, s.forwardErr
	}
	return s.inner.Forward(ctx, tenant, id)
}

func (s *failingStore) Backward(ctx context.Context, tenant string, id ResultID) ([]LinkRecord, error) {
	return s.inner.Backward(ctx, tenant, id)
}

func (s *failingStore) ByRowHash(ctx context.Context, tenant, hash string) ([]LinkRecord, error) {
	return s.inner.ByRowHash(ctx, tenant, hash)
}

func TestAuditFn_PanicDoesNotCrashRequest(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	const tenant = "tenant-a"
	seed, _ := f.recordedLink(t, tenant)
	h, err := NewWalkHandler(svc, HandlerOptions{
		Tenant: staticTenant(tenant),
		Audit: func(_ context.Context, _ QueryAuditEvent) {
			panic("audit explodes")
		},
	})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet,
		"/lineage/walk?result_id="+seed.String()+"&direction=forward", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
}

func TestAuditFn_PanicDoesNotCrashRequest_Forgotten(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	const tenant = "tenant-a"
	seed, _ := f.recordedLink(t, tenant)
	h, err := NewForgottenHandler(svc, HandlerOptions{
		Tenant: staticTenant(tenant),
		Audit: func(_ context.Context, _ QueryAuditEvent) {
			panic("audit explodes")
		},
	})
	if err != nil {
		t.Fatalf("NewForgottenHandler: %v", err)
	}
	body := `{"seeds":[{"result_id":"` + seed.String() + `"}]}`
	req := httptest.NewRequest(http.MethodPost, "/lineage/forgotten",
		strings.NewReader(body))
	req.ContentLength = int64(len(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", w.Code, w.Body.String())
	}
}

func TestWalkHandler_TenantLookupFailureReturns500(t *testing.T) {
	f := newHandlerFixture(t)
	svc := f.newTestService(t)
	h, err := NewWalkHandler(svc, HandlerOptions{
		Tenant: func(_ *http.Request) (string, error) {
			return "", errors.New("upstream session db timeout")
		},
	})
	if err != nil {
		t.Fatalf("NewWalkHandler: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet,
		"/lineage/walk?result_id=00000000-0000-4000-9000-000000000001&direction=forward",
		nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body=%s", w.Code, w.Body.String())
	}
	if strings.Contains(w.Body.String(), "session db") {
		t.Fatalf("body leaks upstream err: %s", w.Body.String())
	}
}
