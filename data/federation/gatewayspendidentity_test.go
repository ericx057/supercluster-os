package federation

import (
	"context"
	"crypto/x509"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/gateway"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

type alwaysRefuseFed struct{}

func (alwaysRefuseFed) FederatedQuery(context.Context, agent.Principal, gateway.FederatedQuery) (gateway.FederatedResult, error) {
	return gateway.FederatedResult{}, core.New(core.FEATURE_DISABLED, "reached the port")
}

func (alwaysRefuseFed) Catalog(context.Context, agent.Principal) (gateway.UnifiedSchema, error) {
	return gateway.UnifiedSchema{}, core.New(core.FEATURE_DISABLED, "reached the port")
}

func (alwaysRefuseFed) ParcelIssue(context.Context, agent.Principal, gateway.FederatedQuery) (string, error) {
	return "", core.New(core.FEATURE_DISABLED, "reached the port")
}

func (alwaysRefuseFed) ParcelHandoff(context.Context, agent.Principal, []string, string) (string, error) {
	return "", core.New(core.FEATURE_DISABLED, "reached the port")
}

func (alwaysRefuseFed) ParcelDelegate(context.Context, agent.Principal, []string, string) (string, error) {
	return "", core.New(core.FEATURE_DISABLED, "reached the port")
}

func (alwaysRefuseFed) ParcelOpen(context.Context, agent.Principal, string) (gateway.FederatedResult, error) {
	return gateway.FederatedResult{}, core.New(core.FEATURE_DISABLED, "reached the port")
}

func (alwaysRefuseFed) ParcelSpend(context.Context, agent.Principal, gateway.ParcelSpendRequest) (gateway.FederatedResult, error) {
	return gateway.FederatedResult{}, core.New(core.FEATURE_DISABLED, "reached the port")
}

type nopProfiler struct{}

func (nopProfiler) Profile(context.Context, string, string, string, string, int64) ([]gateway.Metric, error) {
	return nil, nil
}

type nopPreviewer struct{}

func (nopPreviewer) Preview(context.Context, string, string, string, int64) (gateway.Preview, error) {
	return gateway.Preview{}, nil
}

type nopStatus struct{}

func (nopStatus) Status(context.Context, string, string) (gateway.JobStatus, error) {
	return gateway.JobStatus{}, nil
}

func gatewaySpendAdmitted(t *testing.T, enabled bool, serviceAgentID, callerAgentID string) bool {
	t.Helper()
	c, err := gateway.NewCore("acme", false, nopProfiler{}, nopPreviewer{}, nopStatus{}, alwaysRefuseFed{},
		gateway.WithParcelSpendIdentity(enabled, serviceAgentID))
	if err != nil {
		t.Fatalf("gateway.NewCore: %v", err)
	}
	ctx := gateway.ContextWithPrincipal(context.Background(),
		gateway.Principal{Subject: "s", Tenant: "acme", AgentID: callerAgentID, ScopeSources: []string{"crm"}})
	_, err = c.ParcelSpend(ctx, gateway.ParcelSpendRequest{Wire: "w"})
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("ParcelSpend returned a non-core error: %v", err)
	}
	switch ce.Code {
	case core.FEATURE_DISABLED:
		return true
	case core.PERMISSION_DENIED:
		return false
	default:
		t.Fatalf("unexpected code %v (%v)", ce.Code, err)
		return false
	}
}

func TestServiceIdentity_GatewayGuardAgreesWithFederation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		caller string
	}{
		{"matching caller", svcAgent},
		{"non-matching caller", "agent-1"},
		{"empty agent id (operator-shaped token)", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := DefaultBounds()
			b.A2AEnabled = true
			b.A2AServiceAgentID = svcAgent
			f := &Federator{bounds: b}
			p := agent.Principal{Tenant: "acme", AgentID: tc.caller}

			wantAdmit := f.isServiceIdentity(p)
			gotAdmit := gatewaySpendAdmitted(t, true, svcAgent, tc.caller)
			if gotAdmit != wantAdmit {
				t.Fatalf("federation isServiceIdentity(%q)=%v, gateway admitted=%v — the two spellings of the privilege boundary disagree", tc.caller, wantAdmit, gotAdmit)
			}
		})
	}
}

func TestParcelFloorMessage_MatchesTheGatewayDuplicate(t *testing.T) {
	const gatewayDuplicate = "parcel: caller is not the bearer"
	if parcelFloorMessage != gatewayDuplicate {
		t.Fatalf("parcelFloorMessage = %q, gateway's duplicate = %q — update data/gateway/service.go:285 to match", parcelFloorMessage, gatewayDuplicate)
	}
}

type refusingChecker struct{ err error }

func (c refusingChecker) Check(context.Context, []*x509.Certificate, string) (gateway.Principal, error) {
	return gateway.Principal{}, c.err
}

func TestClientBody_MatchesTheGatewayResponseBody(t *testing.T) {
	refusal := core.New(core.PERMISSION_DENIED, parcelFloorMessage)

	c, err := gateway.NewCore("acme", false, nopProfiler{}, nopPreviewer{}, nopStatus{}, alwaysRefuseFed{})
	if err != nil {
		t.Fatalf("gateway.NewCore: %v", err)
	}
	rec := httptest.NewRecorder()
	gateway.NewHTTPHandler(c, refusingChecker{err: refusal}).ServeHTTP(
		rec, httptest.NewRequest("POST", "/v1/parcel/spend", strings.NewReader("{}")))

	got := strings.TrimSpace(rec.Body.String())
	if want := clientBody(t, refusal); got != want {
		t.Fatalf("the gateway wrote %s, clientBody rebuilds %s — writeJSONError's body shape has drifted from the duplicate every uniformity assertion in this package is built on", got, want)
	}
}
