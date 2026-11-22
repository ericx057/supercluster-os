package gateway_test

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"

	adaptercore "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	gateway "github.com/ericx057/supercluster-dataplane/data/gateway"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

func parcelCore(t *testing.T, fed gateway.Federator) *gateway.Core {
	t.Helper()
	c, err := gateway.NewCore("test-tenant", false, alwaysProf{}, alwaysPrev{}, &fakeStatPort{}, fed)
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	return c
}

func parcelCoreWithSpendIdentity(t *testing.T, fed gateway.Federator, a2aEnabled bool, serviceAgentID string) *gateway.Core {
	t.Helper()
	c, err := gateway.NewCore("test-tenant", false, alwaysProf{}, alwaysPrev{}, &fakeStatPort{}, fed,
		gateway.WithParcelSpendIdentity(a2aEnabled, serviceAgentID))
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	return c
}

type httpAgentChecker struct{ agentID string }

func (c httpAgentChecker) Check(_ context.Context, _ []*x509.Certificate, _ string) (gateway.Principal, error) {
	return gateway.Principal{Subject: "s", Tenant: "test-tenant", AgentID: c.agentID, ScopeSources: []string{"crm"}}, nil
}

func TestHTTP_ParcelIssue_BodyCarriesOnlyTheWire(t *testing.T) {
	fed := &fakeFed{
		wire: "WIRE-0123456789",
		result: gateway.FederatedResult{
			Records:    []gateway.FederatedRecord{{Fields: map[string]string{"ssn": "DISTINCTIVE-ROW-VALUE-7f3a9c"}}},
			RowCount:   1,
			Sources:    []string{"crm"},
			LineageID:  "lin-parcel-1",
			ContentSHA: "CONTENT-SHA-abcdef",
		},
	}
	h := gateway.NewHTTPHandler(parcelCore(t, fed), httpAllowChecker{})

	body := strings.NewReader(`{"targets":[{"source":"crm","object":"contacts","fields":["id"]}],"limit":10}`)
	w := doRequest(h, http.MethodPost, "/v1/parcel/issue", body)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", w.Code, w.Body.String())
	}

	raw := strings.TrimSpace(w.Body.String())
	if raw != `{"wire":"WIRE-0123456789"}` {
		t.Fatalf("issue body = %s, want exactly {\"wire\":\"WIRE-0123456789\"} — the response must carry the wire and nothing derived from the rows", raw)
	}
	for _, forbidden := range []string{
		"DISTINCTIVE-ROW-VALUE-7f3a9c",
		"CONTENT-SHA-abcdef",
		"lin-parcel-1",
		"records", "row_count", "content_sha", "lineage_id", "sources",
		"digest", "count", "rows",
	} {
		if strings.Contains(raw, forbidden) {
			t.Errorf("issue body leaks %q: %s", forbidden, raw)
		}
	}
}

func TestHTTP_ParcelIssue_ReachesPortWithForcedTenant(t *testing.T) {
	fed := &fakeFed{wire: "w-1"}
	h := gateway.NewHTTPHandler(parcelCore(t, fed), httpAllowChecker{})

	body := strings.NewReader(`{"tenant":"hostile","targets":[{"source":"crm","object":"contacts","fields":["id","email"]}],"limit":7}`)
	w := doRequest(h, http.MethodPost, "/v1/parcel/issue", body)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", w.Code, w.Body.String())
	}
	if fed.gotTenant != "test-tenant" {
		t.Fatalf("hostile body tenant must be ignored; federator saw %q", fed.gotTenant)
	}
	if len(fed.gotQuery.Targets) != 1 || fed.gotQuery.Targets[0].Source != "crm" || fed.gotQuery.Limit != 7 {
		t.Fatalf("query did not reach the port intact: %+v", fed.gotQuery)
	}
	if got := fed.gotQuery.Targets[0].Fields; len(got) != 2 || got[0] != "id" || got[1] != "email" {
		t.Fatalf("fields did not reach the port intact (an empty column set is an UNRESTRICTED grant): %v", got)
	}
}

func TestHTTP_ParcelHandoff_ReachesPort(t *testing.T) {
	fed := &fakeFed{wire: "child-wire"}
	h := gateway.NewHTTPHandler(parcelCore(t, fed), httpAllowChecker{})

	body := strings.NewReader(`{"parents":["p1","p2"],"to":"agent-2"}`)
	w := doRequest(h, http.MethodPost, "/v1/parcel/handoff", body)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", w.Code, w.Body.String())
	}
	if raw := strings.TrimSpace(w.Body.String()); raw != `{"wire":"child-wire"}` {
		t.Fatalf("handoff body = %s, want exactly {\"wire\":\"child-wire\"}", raw)
	}
	if strings.Join(fed.gotParents, ",") != "p1,p2" || fed.gotTo != "agent-2" {
		t.Fatalf("handoff args did not reach the port: parents=%v to=%q", fed.gotParents, fed.gotTo)
	}
}

func TestHTTP_ParcelOpen_ReturnsFederatedResult(t *testing.T) {
	fed := &fakeFed{result: gateway.FederatedResult{
		Records:   []gateway.FederatedRecord{{Fields: map[string]string{"id": "1"}}},
		RowCount:  1,
		Sources:   []string{"crm"},
		LineageID: "lin-1",
	}}
	h := gateway.NewHTTPHandler(parcelCore(t, fed), httpAllowChecker{})

	body := strings.NewReader(`{"wire":"some-wire"}`)
	w := doRequest(h, http.MethodPost, "/v1/parcel/open", body)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", w.Code, w.Body.String())
	}
	var js map[string]any
	if err := json.NewDecoder(w.Body).Decode(&js); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if js["row_count"].(float64) != 1 || js["lineage_id"] != "lin-1" {
		t.Fatalf("open did not return the federated result shape: %v", js)
	}
	if fed.gotWire != "some-wire" {
		t.Fatalf("wire did not reach the port: %q", fed.gotWire)
	}
}

func TestHTTP_ParcelOpen_BodyCarriesTheKeyedDigest(t *testing.T) {
	fed := &fakeFed{result: gateway.FederatedResult{
		Records:      []gateway.FederatedRecord{{Fields: map[string]string{"id": "1"}}},
		RowCount:     1,
		Sources:      []string{"crm"},
		LineageID:    "lin-1",
		ParcelDigest: "DIGEST-9a1f",
	}}
	h := gateway.NewHTTPHandler(parcelCore(t, fed), httpAllowChecker{})

	w := doRequest(h, http.MethodPost, "/v1/parcel/open", strings.NewReader(`{"wire":"some-wire"}`))
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", w.Code, w.Body.String())
	}
	raw := w.Body.String()
	if !strings.Contains(raw, `"parcel_digest":"DIGEST-9a1f"`) {
		t.Fatalf("open body must carry the keyed parcel digest, got %s", raw)
	}
}

func TestHTTP_FederatedQuery_BodyCarriesNoParcelDigest(t *testing.T) {
	fed := &fakeFed{result: gateway.FederatedResult{
		Records:  []gateway.FederatedRecord{{Fields: map[string]string{"id": "1"}}},
		RowCount: 1,
	}}
	h := gateway.NewHTTPHandler(parcelCore(t, fed), httpAllowChecker{})

	body := strings.NewReader(`{"targets":[{"source":"crm","object":"contacts","fields":["id"]}],"limit":10}`)
	w := doRequest(h, http.MethodPost, "/v1/federated-query", body)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", w.Code, w.Body.String())
	}
	if strings.Contains(w.Body.String(), "parcel_digest") {
		t.Fatalf("federated-query body must not carry a parcel digest: %s", w.Body.String())
	}
}

func TestHTTP_Parcel_ErrorMappingIsTheExistingOne(t *testing.T) {
	routes := map[string]string{
		"/v1/parcel/issue":   `{"targets":[{"source":"crm","object":"contacts"}]}`,
		"/v1/parcel/handoff": `{"parents":["p"],"to":"agent-2"}`,
		"/v1/parcel/open":    `{"wire":"w"}`,
	}
	cases := []struct {
		code adaptercore.ErrorCode
		want int
	}{
		{adaptercore.FEATURE_DISABLED, http.StatusNotImplemented},
		{adaptercore.PERMISSION_DENIED, http.StatusForbidden},
		{adaptercore.SIGNATURE_REJECTED, http.StatusPreconditionFailed},
	}
	for path, reqBody := range routes {
		for _, tc := range cases {
			fed := &fakeFed{err: adaptercore.New(tc.code, "denied")}
			h := gateway.NewHTTPHandler(parcelCore(t, fed), httpAllowChecker{})
			w := doRequest(h, http.MethodPost, path, strings.NewReader(reqBody))
			if w.Code != tc.want {
				t.Errorf("%s with %v = %d, want %d", path, tc.code, w.Code, tc.want)
			}
		}
	}
}

func TestHTTP_Parcel_OversizedBodyRejected(t *testing.T) {
	h := gateway.NewHTTPHandler(parcelCore(t, &fakeFed{}), httpAllowChecker{})
	huge := `{"wire":"` + strings.Repeat("A", 1<<20) + `"}`
	w := doRequest(h, http.MethodPost, "/v1/parcel/open", strings.NewReader(huge))
	if w.Code != http.StatusBadRequest {
		t.Fatalf("oversized parcel body = %d, want 400 (capped, fail-closed); body: %s", w.Code, w.Body.String())
	}
}

func TestHTTP_Parcel_MalformedAndUnknownFieldsRejected(t *testing.T) {
	h := gateway.NewHTTPHandler(parcelCore(t, &fakeFed{}), httpAllowChecker{})
	for _, tc := range []struct{ path, body string }{
		{"/v1/parcel/issue", `{not json`},
		{"/v1/parcel/handoff", `{"parents":["p"],"to":"a2","SURPRISE-FIELD-9c1a":1}`},
		{"/v1/parcel/open", `{"wire":"w","predicates":{}}`},
	} {
		w := doRequest(h, http.MethodPost, tc.path, strings.NewReader(tc.body))
		if w.Code != http.StatusBadRequest {
			t.Errorf("%s body %q = %d, want 400", tc.path, tc.body, w.Code)
		}
		assertFixedDecodeError(t, tc.path, w.Body.String())
	}
}

func assertFixedDecodeError(t *testing.T, path, body string) {
	t.Helper()
	var env struct {
		Message string `json:"message"`
	}
	if err := json.NewDecoder(strings.NewReader(body)).Decode(&env); err != nil {
		t.Fatalf("%s: decode error envelope: %v (body %q)", path, err, body)
	}
	if env.Message != "malformed or unsupported JSON body" {
		t.Errorf("%s: decode error must be the fixed string, got %q", path, env.Message)
	}
	for _, forbidden := range []string{
		"SURPRISE-FIELD-9c1a",
		"unknown field",
		"invalid character",
		"json:",
	} {
		if strings.Contains(body, forbidden) {
			t.Errorf("%s: decode error leaks %q: %s", path, forbidden, body)
		}
	}
}

type linkRefusingFed struct{ *fakeFed }

func (f *linkRefusingFed) ParcelIssue(ctx context.Context, p agent.Principal, q gateway.FederatedQuery) (string, error) {
	if len(q.Links) > 0 {
		return "", adaptercore.New(adaptercore.PERMISSION_DENIED, "parcel: linked queries cannot be parcelled")
	}
	return f.fakeFed.ParcelIssue(ctx, p, q)
}

func TestHTTP_ParcelIssue_LinkedQueryReachesThePortAndIsRefused(t *testing.T) {
	fed := &linkRefusingFed{fakeFed: &fakeFed{wire: "must-not-be-minted"}}
	h := gateway.NewHTTPHandler(parcelCore(t, fed), httpAllowChecker{})

	body := `{"targets":[{"source":"crm","object":"contacts","fields":["id"]}],"links":["crm_hr"],"limit":10}`
	w := doRequest(h, http.MethodPost, "/v1/parcel/issue", strings.NewReader(body))
	if w.Code != http.StatusForbidden {
		t.Fatalf("a linked parcel issue = %d, want 403; body: %s", w.Code, w.Body.String())
	}
	if strings.Contains(w.Body.String(), "must-not-be-minted") {
		t.Fatal("a linked query must mint no wire")
	}
}

func TestHTTP_Parcel_DeniedCheckerNeverReachesHandler(t *testing.T) {
	fed := &fakeFed{wire: "must-not-be-minted"}
	h := gateway.NewHTTPHandler(parcelCore(t, fed), httpDenyChecker{})
	for _, path := range []string{"/v1/parcel/issue", "/v1/parcel/handoff", "/v1/parcel/open"} {
		w := doRequest(h, http.MethodPost, path, strings.NewReader(`{}`))
		if w.Code != http.StatusForbidden {
			t.Errorf("%s with a denied checker = %d, want 403", path, w.Code)
		}
		if strings.Contains(w.Body.String(), "must-not-be-minted") {
			t.Errorf("%s reached the handler despite a denied checker", path)
		}
	}
}

func TestHTTP_Parcel_UnresolvablePrincipalNeverReachesPort(t *testing.T) {
	fed := &fakeFed{wire: "must-not-be-minted"}
	c, err := gateway.NewCore("test-tenant", true, alwaysProf{}, alwaysPrev{}, &fakeStatPort{}, fed)
	if err != nil {
		t.Fatalf("NewCore: %v", err)
	}
	h := gateway.NewHTTPHandler(c, httpAllowChecker{})

	for path, reqBody := range map[string]string{
		"/v1/parcel/issue":   `{"targets":[{"source":"crm","object":"contacts"}]}`,
		"/v1/parcel/handoff": `{"parents":["p"],"to":"agent-2"}`,
		"/v1/parcel/open":    `{"wire":"w"}`,
	} {
		w := doRequest(h, http.MethodPost, path, strings.NewReader(reqBody))
		if w.Code != http.StatusForbidden {
			t.Errorf("%s with an unresolvable principal = %d, want 403", path, w.Code)
		}
	}
	if fed.gotTenant != "" || fed.gotTo != "" || fed.gotWire != "" {
		t.Fatalf("the port must never be reached: tenant=%q to=%q wire=%q", fed.gotTenant, fed.gotTo, fed.gotWire)
	}
}

func TestHTTP_ParcelDelegate_CallerCannotChooseTheRedeemer(t *testing.T) {
	fed := &fakeFed{wire: "CHILD-WIRE"}
	h := gateway.NewHTTPHandler(parcelCore(t, fed), httpAllowChecker{})

	body := strings.NewReader(`{"parents":["A"],"to":"effects-svc","redeemer":"some-peer"}`)
	w := doRequest(h, http.MethodPost, "/v1/parcel/delegate", body)
	if w.Code == http.StatusOK {
		t.Fatalf("a caller-supplied redeemer must be refused, got 200: %s", w.Body.String())
	}
	if fed.gotTo != "" {
		t.Fatal("a refused delegate must never reach the port")
	}

	w = doRequest(h, http.MethodPost, "/v1/parcel/delegate",
		strings.NewReader(`{"parents":["A"],"to":"effects-svc"}`))
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", w.Code, w.Body.String())
	}
	if strings.TrimSpace(w.Body.String()) != `{"wire":"CHILD-WIRE"}` {
		t.Fatalf("delegate body = %s, want the wire alone", w.Body.String())
	}
}

func TestHTTP_ParcelSpend_ReachesPortIntact(t *testing.T) {
	fed := &fakeFed{result: gateway.FederatedResult{RowCount: 2, ParcelDigest: "KEYED-DIGEST"}}
	h := gateway.NewHTTPHandler(parcelCore(t, fed), httpAllowChecker{})

	body := strings.NewReader(`{"wire":"W-1","redeemer":"agent-1","workflow":"swarm-A","scope":["crm"],` +
		`"budget_rpm":30,"budget_cost":900,"class":"batch","source":"crm","table":"contacts"}`)
	w := doRequest(h, http.MethodPost, "/v1/parcel/spend", body)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", w.Code, w.Body.String())
	}
	want := gateway.ParcelSpendRequest{Wire: "W-1", Redeemer: "agent-1", Workflow: "swarm-A",
		Scope: []string{"crm"}, BudgetRPM: 30, BudgetCost: 900, Class: "batch",
		Source: "crm", Table: "contacts"}
	got := fed.gotSpend
	if got.Wire != want.Wire || got.Redeemer != want.Redeemer || got.Workflow != want.Workflow ||
		got.Source != want.Source || got.Table != want.Table || !slices.Equal(got.Scope, want.Scope) ||
		got.BudgetRPM != want.BudgetRPM || got.BudgetCost != want.BudgetCost || got.Class != want.Class {
		t.Fatalf("port got %+v, want %+v", got, want)
	}
	if !strings.Contains(w.Body.String(), `"parcel_digest":"KEYED-DIGEST"`) {
		t.Fatalf("spend body must carry the keyed digest: %s", w.Body.String())
	}
}

func TestHTTP_ParcelSpend_NonServiceIdentityRefusedNoRecords(t *testing.T) {
	fed := &fakeFed{result: gateway.FederatedResult{
		RowCount: 10,
		Records: []gateway.FederatedRecord{
			{Fields: map[string]string{"id": "m1", "condition": "DISTINCTIVE-CONDITION-VALUE-9c1a"}},
		},
		Sources:      []string{"crm"},
		LineageID:    "lin-spend-1",
		ContentSHA:   "CONTENT-SHA-spend",
		ParcelDigest: "KEYED-DIGEST-spend",
	}}
	core := parcelCoreWithSpendIdentity(t, fed, true, "effects-svc")
	h := gateway.NewHTTPHandler(core, httpAgentChecker{agentID: "agent-1"})

	body := strings.NewReader(`{"wire":"W-1","redeemer":"agent-1","scope":["crm"],"source":"crm","table":"contacts"}`)
	w := doRequest(h, http.MethodPost, "/v1/parcel/spend", body)
	if w.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403; body: %s", w.Code, w.Body.String())
	}
	raw := w.Body.String()
	for _, forbidden := range []string{
		"DISTINCTIVE-CONDITION-VALUE-9c1a",
		"records", "row_count", "condition",
		"CONTENT-SHA-spend", "lin-spend-1", "KEYED-DIGEST-spend", "parcel_digest",
	} {
		if strings.Contains(raw, forbidden) {
			t.Fatalf("refused spend body leaks %q: %s", forbidden, raw)
		}
	}
	if !strings.Contains(raw, "parcel: caller is not the bearer") {
		t.Fatalf("refusal must carry the uniform message, got: %s", raw)
	}
	if fed.gotSpend.Wire != "" {
		t.Fatal("a refused spend must never reach the port")
	}
}

func TestHTTP_ParcelSpend_ServiceIdentityAdmitted(t *testing.T) {
	fed := &fakeFed{result: gateway.FederatedResult{RowCount: 1, ParcelDigest: "KEYED-DIGEST"}}
	core := parcelCoreWithSpendIdentity(t, fed, true, "effects-svc")
	h := gateway.NewHTTPHandler(core, httpAgentChecker{agentID: "effects-svc"})

	body := strings.NewReader(`{"wire":"W-1","redeemer":"agent-1","scope":["crm"],"source":"crm","table":"contacts"}`)
	w := doRequest(h, http.MethodPost, "/v1/parcel/spend", body)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", w.Code, w.Body.String())
	}
	if fed.gotSpend.Wire != "W-1" {
		t.Fatalf("the service identity's own spend must reach the port, got %+v", fed.gotSpend)
	}
}

func TestHTTP_ParcelSpend_A2ADisabledLeavesRouteOpen(t *testing.T) {
	fed := &fakeFed{result: gateway.FederatedResult{RowCount: 1}}
	core := parcelCoreWithSpendIdentity(t, fed, false, "effects-svc")
	h := gateway.NewHTTPHandler(core, httpAgentChecker{agentID: "agent-1"})

	body := strings.NewReader(`{"wire":"W-1","redeemer":"agent-1","scope":["crm"],"source":"crm","table":"contacts"}`)
	w := doRequest(h, http.MethodPost, "/v1/parcel/spend", body)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (A2A disabled, guard inert by design); body: %s", w.Code, w.Body.String())
	}
	if fed.gotSpend.Wire != "W-1" {
		t.Fatal("an ordinary agent must still reach the port when A2A is disabled")
	}
}
