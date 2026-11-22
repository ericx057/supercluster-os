package gateway_test

import (
	"net/http"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/gateway"
)

const operatorPrefix = "/api/v1/operator/"

type mountedProbe struct {
	called bool
	path   string
	san    string
}

func (m *mountedProbe) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.called = true
	m.path = r.URL.Path
	m.san = gateway.PrincipalFromContext(r.Context()).SAN
	w.WriteHeader(http.StatusOK)
}

func TestWithOperatorAPI_ReachesTheHandlerWithTheFullPath(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	probe := &mountedProbe{}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{}, gateway.WithOperatorAPI(operatorPrefix, probe))

	w := doRequest(h, http.MethodGet, operatorPrefix+"sources?tenant=t1", nil)

	if !probe.called {
		t.Fatalf("the operator handler was never reached (status %d)", w.Code)
	}

	if probe.path != operatorPrefix+"sources" {
		t.Fatalf("handler saw path %q, want the unstripped request path", probe.path)
	}

	if probe.san == "" {
		t.Fatal("the verified principal did not reach the operator handler")
	}
}

func TestWithOperatorAPI_IsBehindTheAuthMiddleware(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	probe := &mountedProbe{}
	h := gateway.NewHTTPHandler(c, httpDenyChecker{}, gateway.WithOperatorAPI(operatorPrefix, probe))

	w := doRequest(h, http.MethodGet, operatorPrefix+"sources", nil)

	if probe.called {
		t.Fatal("the operator handler ran despite the Checker denying")
	}
	if w.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", w.Code)
	}
}

func TestWithOperatorAPI_UnmountedByDefault(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	if w := doRequest(h, http.MethodGet, operatorPrefix+"sources", nil); w.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 when no operator API is mounted", w.Code)
	}
}

func TestWithOperatorAPI_RefusesANonSubtreePrefix(t *testing.T) {
	c, err := newTestCore()
	if err != nil {
		t.Fatalf("newTestCore: %v", err)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("a non-subtree prefix was accepted")
		}
	}()
	gateway.NewHTTPHandler(c, httpAllowChecker{}, gateway.WithOperatorAPI("/api/v1/operator", &mountedProbe{}))
}
