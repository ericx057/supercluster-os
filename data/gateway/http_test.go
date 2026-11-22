package gateway_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	adaptercore "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	gateway "github.com/ericx057/supercluster-dataplane/data/gateway"
)

type httpAllowChecker struct{}

func (httpAllowChecker) Check(_ context.Context, _ []*x509.Certificate, _ string) (gateway.Principal, error) {
	return gateway.Principal{Subject: "http-agent", SAN: "http.example.com"}, nil
}

type httpDenyChecker struct{}

func (httpDenyChecker) Check(_ context.Context, _ []*x509.Certificate, _ string) (gateway.Principal, error) {
	return gateway.Principal{}, adaptercore.New(adaptercore.PERMISSION_DENIED, "authentication required")
}

func decodeEnvelope(t *testing.T, body io.Reader) map[string]interface{} {
	t.Helper()
	var m map[string]interface{}
	if err := json.NewDecoder(body).Decode(&m); err != nil {
		t.Fatalf("decode envelope: %v", err)
	}
	return m
}

func doRequest(handler http.Handler, method, path string, body io.Reader) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, body)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Authorization", "Bearer test-token")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	return w
}

func doRequestNoAuth(handler http.Handler, method, path string, body io.Reader) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, body)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	return w
}

func TestNewHTTPHandler_NilCorePanics(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic for nil core")
		}
	}()
	gateway.NewHTTPHandler(nil, httpAllowChecker{})
}

func TestNewHTTPHandler_NilCheckerPanics(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic for nil checker")
		}
	}()
	gateway.NewHTTPHandler(c, nil)
}

func TestHTTP_DenyChecker_StatusEndpoint(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpDenyChecker{})

	w := doRequest(h, http.MethodGet, "/v1/clean_job/job-1/status?tenant=t1", nil)

	if w.Code != http.StatusForbidden {
		t.Errorf("expected 403, got %d", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Errorf("expected application/json content-type, got %q", ct)
	}
	env := decodeEnvelope(t, w.Body)
	if env["code"] == nil {
		t.Error("expected 'code' field in error envelope")
	}
	if env["message"] == nil {
		t.Error("expected 'message' field in error envelope")
	}
	for _, forbidden := range []string{"rows", "data", "values", "records"} {
		if _, ok := env[forbidden]; ok {
			t.Errorf("row field %q must not appear in error envelope", forbidden)
		}
	}
}

func TestHTTP_MissingBearer_StatusEndpoint(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpDenyChecker{})

	w := doRequestNoAuth(h, http.MethodGet, "/v1/clean_job/job-1/status?tenant=t1", nil)

	if w.Code != http.StatusForbidden {
		t.Errorf("expected 403, got %d", w.Code)
	}
}

func TestHTTP_DenyChecker_HandlerNotReached(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpDenyChecker{})

	body := bytes.NewBufferString(`{"tenant":"t1","source":"s1"}`)
	w := doRequest(h, http.MethodPost, "/v1/profile", body)

	if w.Code == http.StatusOK {
		t.Error("handler must not succeed when checker denies")
	}
	env := decodeEnvelope(t, w.Body)
	if _, ok := env["code"]; !ok {
		t.Error("expected error envelope with 'code' field")
	}
}

func TestHTTP_CleanJobStatus_HappyPath(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	w := doRequest(h, http.MethodGet, "/v1/clean_job/job-1/status?tenant=t1", nil)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d; body: %s", w.Code, w.Body.String())
	}
	if ct := w.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Errorf("expected application/json, got %q", ct)
	}

	var js map[string]interface{}
	if err := json.NewDecoder(w.Body).Decode(&js); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if js["id"] != "job-1" {
		t.Errorf("expected id=job-1, got %v", js["id"])
	}
	if js["state"] != "running" {
		t.Errorf("expected state=running, got %v", js["state"])
	}
	if js["chunks_total"].(float64) != 10 {
		t.Errorf("expected chunks_total=10, got %v", js["chunks_total"])
	}

	for _, forbidden := range []string{"rows", "data", "values", "records", "raw"} {
		if _, ok := js[forbidden]; ok {
			t.Errorf("row field %q must not appear in JobStatus response", forbidden)
		}
	}
}

func TestHTTP_CleanJobStatus_XTenantNoLongerNeeded(t *testing.T) {
	stat := &recordingStatPortHTTP{}
	c, err := gateway.NewCore("test-tenant", false, alwaysProf{}, alwaysPrev{}, stat, &fakeFed{})
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	req := httptest.NewRequest(http.MethodGet, "/v1/clean_job/job-1/status", nil)
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("X-Tenant", "t1")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200 (Core supplies tenant), got %d; body: %s", w.Code, w.Body.String())
	}
	if stat.gotTenant != "test-tenant" {
		t.Errorf("port received tenant %q, want %q (configured)", stat.gotTenant, "test-tenant")
	}
}

func TestHTTP_CleanJobStatus_MissingTenant(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	w := doRequest(h, http.MethodGet, "/v1/clean_job/job-1/status", nil)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200 (Core supplies tenant), got %d; body: %s", w.Code, w.Body.String())
	}
}

func TestHTTP_CleanJobStatus_HaltedError(t *testing.T) {
	c, err := newTestCore(func(s *fakeStatPort) {
		s.err = adaptercore.New(adaptercore.CLEAN_JOB_HALTED, "job halted by quality gate")
	})
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	w := doRequest(h, http.MethodGet, "/v1/clean_job/job-1/status?tenant=t1", nil)

	if w.Code != http.StatusPreconditionFailed {
		t.Errorf("expected 412, got %d", w.Code)
	}
	env := decodeEnvelope(t, w.Body)
	code, ok := env["code"].(float64)
	if !ok {
		t.Fatalf("expected numeric code in envelope, got %T %v", env["code"], env["code"])
	}
	if int(code) != int(adaptercore.CLEAN_JOB_HALTED) {
		t.Errorf("expected code=%d (CLEAN_JOB_HALTED), got %v", adaptercore.CLEAN_JOB_HALTED, code)
	}
}

func TestHTTP_Profile_HappyPath(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	bodyJSON := `{"tenant":"t1","source":"src1","region":"us-east-1","ruleset_name":"default","ruleset_version":1}`
	w := doRequest(h, http.MethodPost, "/v1/profile", strings.NewReader(bodyJSON))

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d; body: %s", w.Code, w.Body.String())
	}
	var resp map[string]interface{}
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	metrics, ok := resp["metrics"].([]interface{})
	if !ok {
		t.Fatalf("expected metrics array, got %T", resp["metrics"])
	}
	if len(metrics) == 0 {
		t.Error("expected at least one metric")
	}
}

func TestHTTP_Profile_MalformedJSON(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	w := doRequest(h, http.MethodPost, "/v1/profile", strings.NewReader("{bad json"))

	if w.Code == http.StatusOK {
		t.Error("expected non-200 for malformed JSON")
	}
	env := decodeEnvelope(t, w.Body)
	if _, ok := env["code"]; !ok {
		t.Error("expected error envelope with 'code' field for malformed JSON")
	}
	if _, ok := env["message"]; !ok {
		t.Error("expected error envelope with 'message' field for malformed JSON")
	}
}

func TestHTTP_Profile_MissingTenant(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	w := doRequest(h, http.MethodPost, "/v1/profile", strings.NewReader(`{"source":"s1"}`))

	if w.Code != http.StatusOK {
		t.Errorf("expected 200 (Core supplies tenant), got %d; body: %s", w.Code, w.Body.String())
	}
}

func TestHTTP_CleansePreview_HappyPath(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	bodyJSON := `{"tenant":"t1","operator_id":"op1","name":"ruleset-v1","version":1}`
	w := doRequest(h, http.MethodPost, "/v1/cleanse_preview", strings.NewReader(bodyJSON))

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d; body: %s", w.Code, w.Body.String())
	}
	var resp map[string]interface{}
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	result, ok := resp["result"].(map[string]interface{})
	if !ok {
		t.Fatalf("expected 'result' object, got %T", resp["result"])
	}
	if result["tenant_id"] != "t1" {
		t.Errorf("expected tenant_id=t1, got %v", result["tenant_id"])
	}
	for _, forbidden := range []string{"rows", "data", "values", "records", "raw"} {
		if _, ok := result[forbidden]; ok {
			t.Errorf("row field %q must not appear in preview response", forbidden)
		}
	}
}

func TestHTTP_CleansePreview_MalformedJSON(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	w := doRequest(h, http.MethodPost, "/v1/cleanse_preview", strings.NewReader("not-json"))

	if w.Code == http.StatusOK {
		t.Error("expected non-200 for malformed JSON")
	}
	env := decodeEnvelope(t, w.Body)
	if _, ok := env["code"]; !ok {
		t.Error("expected 'code' in error envelope")
	}
}

func TestHTTP_MalformedJSON_NoParserDetail(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	for _, tc := range []struct {
		name   string
		path   string
		method string
		body   string
	}{
		{"profile malformed", "/v1/profile", http.MethodPost, "{bad json"},
		{"preview malformed", "/v1/cleanse_preview", http.MethodPost, "not-json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := doRequest(h, tc.method, tc.path, strings.NewReader(tc.body))

			if w.Code == http.StatusOK {
				t.Error("expected non-200 for malformed JSON")
			}
			body := w.Body.String()
			if !strings.Contains(body, "malformed JSON") {
				t.Errorf("expected 'malformed JSON' in body, got: %s", body)
			}
			for _, detail := range []string{"invalid character", "offset", "cannot unmarshal", "unexpected end"} {
				if strings.Contains(body, detail) {
					t.Errorf("parser detail %q must not appear in error body, got: %s", detail, body)
				}
			}
		})
	}
}

func TestHTTP_PrincipalInContext(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	w := doRequest(h, http.MethodGet, "/v1/clean_job/job-1/status?tenant=t1", nil)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200 (middleware stored principal OK), got %d", w.Code)
	}
}

type httpCapturingCertsChecker struct {
	capturedCerts *[]*x509.Certificate
}

func (c *httpCapturingCertsChecker) Check(_ context.Context, certs []*x509.Certificate, _ string) (gateway.Principal, error) {
	*c.capturedCerts = certs
	return gateway.Principal{Subject: "s", SAN: "san"}, nil
}

func TestHTTP_CertsForwardedToChecker(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	var capturedCerts []*x509.Certificate
	checker := &httpCapturingCertsChecker{capturedCerts: &capturedCerts}
	h := gateway.NewHTTPHandler(c, checker)

	injected := &x509.Certificate{DNSNames: []string{"agent.test"}}
	req := httptest.NewRequest(http.MethodGet, "/v1/clean_job/job-1/status?tenant=t1", nil)
	req.Header.Set("Authorization", "Bearer test-token")
	req.TLS = &tls.ConnectionState{
		PeerCertificates: []*x509.Certificate{injected},
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d; body: %s", w.Code, w.Body.String())
	}
	if len(capturedCerts) != 1 {
		t.Fatalf("expected 1 cert forwarded to checker, got %d", len(capturedCerts))
	}
	if len(capturedCerts[0].DNSNames) == 0 || capturedCerts[0].DNSNames[0] != "agent.test" {
		t.Errorf("expected DNSNames=[agent.test], got %v", capturedCerts[0].DNSNames)
	}
}

type recordingStatPortHTTP struct {
	gotTenant string
}

func (r *recordingStatPortHTTP) Status(_ context.Context, tenant, _ string) (gateway.JobStatus, error) {
	r.gotTenant = tenant
	return gateway.JobStatus{ID: "job-1", State: "running", ChunksTotal: 10}, nil
}

func TestHTTP_CleanJobStatus_TenantOverride(t *testing.T) {
	stat := &recordingStatPortHTTP{}
	c, err := gateway.NewCore("configured-tenant", false, alwaysProf{}, alwaysPrev{}, stat, &fakeFed{})
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	req := httptest.NewRequest(http.MethodGet, "/v1/clean_job/job-1/status?tenant=attacker", nil)
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("X-Tenant", "also-attacker")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d; body: %s", w.Code, w.Body.String())
	}
	if stat.gotTenant != "configured-tenant" {
		t.Errorf("port received tenant %q, want %q (configured)", stat.gotTenant, "configured-tenant")
	}
}

func TestHTTP_CleanJobStatus_XTenantHeaderIgnored(t *testing.T) {
	stat := &recordingStatPortHTTP{}
	c, err := gateway.NewCore("configured-tenant", false, alwaysProf{}, alwaysPrev{}, stat, &fakeFed{})
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	req := httptest.NewRequest(http.MethodGet, "/v1/clean_job/job-1/status", nil)
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("X-Tenant", "x-tenant-value")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d; body: %s", w.Code, w.Body.String())
	}
	if stat.gotTenant != "configured-tenant" {
		t.Errorf("port received tenant %q, want %q (configured)", stat.gotTenant, "configured-tenant")
	}
}

func TestHTTP_CleansePreview_MissingTenant(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	w := doRequest(h, http.MethodPost, "/v1/cleanse_preview",
		strings.NewReader(`{"operator_id":"op1","name":"ruleset-v1","version":1}`))

	if w.Code != http.StatusOK {
		t.Errorf("expected 200 (Core supplies tenant), got %d; body: %s", w.Code, w.Body.String())
	}
}

func TestHTTP_FederatedQuery_ForcesTenant(t *testing.T) {
	fed := &fakeFed{result: gateway.FederatedResult{
		Records:    []gateway.FederatedRecord{{Fields: map[string]string{"email": "REDACTED"}}},
		RowCount:   1,
		Sources:    []string{"gcal", "zendesk"},
		LineageID:  "lin-1",
		ContentSHA: "sha-1",
	}}
	c, err := gateway.NewCore("test-tenant", false, alwaysProf{}, alwaysPrev{}, &fakeStatPort{}, fed)
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	body := strings.NewReader(`{"tenant":"hostile","targets":[{"source":"gcal","object":"events","fields":["id"]}],"links":["cust"],"limit":10}`)
	w := doRequest(h, http.MethodPost, "/v1/federated-query", body)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d; body: %s", w.Code, w.Body.String())
	}
	var js map[string]interface{}
	if err := json.NewDecoder(w.Body).Decode(&js); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if js["row_count"].(float64) != 1 {
		t.Errorf("row_count = %v, want 1", js["row_count"])
	}
	if js["lineage_id"] != "lin-1" {
		t.Errorf("lineage_id = %v, want lin-1", js["lineage_id"])
	}
	if fed.gotTenant != "test-tenant" {
		t.Fatalf("hostile body tenant must be ignored; federator saw %q", fed.gotTenant)
	}
}

func TestHTTP_FederatedQuery_RejectsUnknownFields(t *testing.T) {
	c, err := gateway.NewCore("test-tenant", false, alwaysProf{}, alwaysPrev{}, &fakeStatPort{}, &fakeFed{})
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})
	body := strings.NewReader(`{"targets":[{"source":"gcal","filter":{"root":{}}}]}`)
	w := doRequest(h, http.MethodPost, "/v1/federated-query", body)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("unknown field must be rejected 400, got %d; body: %s", w.Code, w.Body.String())
	}
}

func TestHTTP_FederatedQuery_Predicates(t *testing.T) {
	fed := &fakeFed{}
	c, err := gateway.NewCore("test-tenant", false, alwaysProf{}, alwaysPrev{}, &fakeStatPort{}, fed)
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})
	body := strings.NewReader(`{"targets":[{"source":"orders","object":"orders","fields":["id"],
		"predicates":{"root":{"op":"FILTER_OP_EQ","field":"status","values":[{"kind":"KIND_STRING","stringValue":"open"}]}}}]}`)
	w := doRequest(h, http.MethodPost, "/v1/federated-query", body)
	if w.Code != http.StatusOK {
		t.Fatalf("status %d; body: %s", w.Code, w.Body.String())
	}
	root := fed.gotQuery.Targets[0].Predicates.Root
	if root.Op != adaptercore.FilterOpEq || root.Field != "status" || len(root.Values) != 1 || root.Values[0].Kind() != adaptercore.FilterKindString {
		t.Fatalf("predicate did not reach the federator: %+v", root)
	}

	for name, pred := range map[string]string{
		"not proto json": `{"root":{"op":"EQUALS"}}`,
		"unknown field":  `{"root":{"op":"FILTER_OP_EQ","bogus":1}}`,
	} {
		body := strings.NewReader(`{"targets":[{"source":"orders","predicates":` + pred + `}]}`)
		if w := doRequest(h, http.MethodPost, "/v1/federated-query", body); w.Code != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", name, w.Code)
		}
	}
}

func TestHTTP_RateLimitedCarriesRetryAfter(t *testing.T) {
	fed := &fakeFed{err: adaptercore.New(adaptercore.RATE_LIMITED, "backend_rate_exceeded")}
	c, err := gateway.NewCore("test-tenant", false, alwaysProf{}, alwaysPrev{}, &fakeStatPort{}, fed)
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})
	body := strings.NewReader(`{"targets":[{"source":"s","object":"o"}]}`)
	w := doRequest(h, http.MethodPost, "/v1/federated-query", body)
	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429; body: %s", w.Code, w.Body.String())
	}
	if got := w.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After = %q, want \"1\"", got)
	}
}

func TestHTTP_OlderRoutes_OversizedBodyRejected(t *testing.T) {
	c, err := gateway.NewCore("test-tenant", false, alwaysProf{}, alwaysPrev{}, &fakeStatPort{}, &fakeFed{})
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	filler := strings.Repeat("A", 2<<20)
	for path, body := range map[string]string{
		"/v1/profile":         `{"tenant":"t1","source":"` + filler + `"}`,
		"/v1/cleanse_preview": `{"tenant":"t1","name":"` + filler + `"}`,
		"/v1/federated-query": `{"targets":[{"source":"` + filler + `","object":"o"}]}`,
	} {
		w := doRequest(h, http.MethodPost, path, strings.NewReader(body))
		if w.Code != http.StatusBadRequest {
			t.Errorf("%s oversized body = %d, want 400 (capped, fail-closed); body: %s", path, w.Code, w.Body.String())
		}
	}

	small := `{"tenant":"t1","source":"` + strings.Repeat("A", 1024) + `"}`
	if w := doRequest(h, http.MethodPost, "/v1/profile", strings.NewReader(small)); w.Code != http.StatusOK {
		t.Errorf("an under-cap body must still be served: %d %s", w.Code, w.Body.String())
	}
}
