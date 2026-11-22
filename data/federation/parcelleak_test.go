package federation

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
	"github.com/ericx057/supercluster-dataplane/data/parcel"
)

func pgUUIDOperandError(operand string) error {
	return core.New(core.INVALID_QUERY, `invalid input syntax for type uuid: "`+operand+`"`)
}

type erroringAdapter struct {
	countingAdapter
	err error
}

func (a *erroringAdapter) Stream(context.Context, core.Connection, core.Query) (core.ResultStream, error) {
	return nil, a.err
}

func poisonedCRMFixture(t *testing.T, backendErr error) parcelFixture {
	t.Helper()
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	d := parcelDeps("crm", nil)
	d.Adapter = &erroringAdapter{err: backendErr}
	pf.f.deps = mapDeps{"crm": d}
	return pf
}

func sealedCRMParcel(t *testing.T, pf parcelFixture, operand string) string {
	t.Helper()
	wire, err := pf.sealer.Seal(parcel.Parcel{
		V: parcel.Version, Tenant: "acme", Bearer: "agent-1",
		Accesses: parcel.AccessSet{{
			Source: "crm", Table: "contacts", Columns: []string{"id", "name"},
			Filter: eq("ssn", operand), Limit: 10,
		}},
		Hop: 0, Exp: time.Now().UTC().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	return wire
}

func TestOpen_BackendErrorDoesNotLeakSealedOperandToBearer(t *testing.T) {
	const operand = "OPERAND-0f21a-DO-NOT-DISCLOSE"
	pf := poisonedCRMFixture(t, pgUUIDOperandError(operand))
	wire := sealedCRMParcel(t, pf, operand)

	_, err := pf.f.Open(context.Background(), agentPrincipal("agent-1", "crm"), wire)
	wantCode(t, err, core.INVALID_QUERY)
	if strings.Contains(err.Error(), operand) {
		t.Fatalf("Open handed the parcel's sealed operand to its bearer: %q", err.Error())
	}
}

func TestOpen_BackendErrorDoesNotLeakSealedOperandToAudit(t *testing.T) {
	const operand = "OPERAND-4b8d2-DO-NOT-DISCLOSE"
	pf := poisonedCRMFixture(t, pgUUIDOperandError(operand))
	sink := pf.f.prov.Audit.(*audit.InMemSink)
	wire := sealedCRMParcel(t, pf, operand)

	if _, err := pf.f.Open(context.Background(), agentPrincipal("agent-1", "crm"), wire); err == nil {
		t.Fatal("Open must fail: the backend adapter always errors")
	}
	envs := movementEnvelopes(sink.All())
	if len(envs) != 1 {
		t.Fatalf("want exactly 1 movement envelope, got %d", len(envs))
	}
	if strings.Contains(string(envs[0].Payload), operand) {
		t.Fatalf("movement audit recorded the sealed operand: %q", envs[0].Payload)
	}
}

func TestIssue_BackendErrorDoesNotLeakOperandToAudit(t *testing.T) {
	const operand = "OPERAND-9c73b-DO-NOT-DISCLOSE"
	pf := poisonedCRMFixture(t, pgUUIDOperandError(operand))
	sink := pf.f.prov.Audit.(*audit.InMemSink)

	q := FederatedQuery{Targets: []Target{
		{Source: "crm", Object: "contacts", Fields: []string{"id", "name"}, Predicates: eq("ssn", operand)},
	}, Limit: 10}
	_, err := pf.f.Issue(context.Background(), agentPrincipal("agent-1", "crm"), q)
	wantCode(t, err, core.INVALID_QUERY)
	if strings.Contains(err.Error(), operand) {
		t.Fatalf("Issue returned the raw adapter message: %q", err.Error())
	}
	envs := movementEnvelopes(sink.All())
	if len(envs) != 1 {
		t.Fatalf("want exactly 1 movement envelope, got %d", len(envs))
	}
	if strings.Contains(string(envs[0].Payload), operand) {
		t.Fatalf("movement audit recorded the raw adapter message: %q", envs[0].Payload)
	}
}

func TestCollapseReplayError_UntypedErrorBecomesInternal(t *testing.T) {
	const operand = "OPERAND-untyped-7ae1"
	err := collapseReplayError(errors.New(`invalid input syntax for type uuid: "` + operand + `"`))
	wantCode(t, err, core.INTERNAL_ERROR)
	if strings.Contains(err.Error(), operand) {
		t.Fatalf("untyped error forwarded verbatim: %q", err.Error())
	}
}

func TestOpen_CatalogDriftDoesNotLeakSealedTable(t *testing.T) {
	const table = "SEALED-TABLE-NAME-e17c"
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	sink := pf.f.prov.Audit.(*audit.InMemSink)

	wire, err := pf.sealer.Seal(parcel.Parcel{
		V: parcel.Version, Tenant: "acme", Bearer: "agent-1",
		Accesses: parcel.AccessSet{{Source: "crm", Table: table, Limit: 10}},
		Hop:      0, Exp: time.Now().UTC().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}

	_, err = pf.f.Open(context.Background(), agentPrincipal("agent-1", "crm"), wire)
	wantCode(t, err, core.SCHEMA_NOT_FOUND)
	if strings.Contains(err.Error(), table) {
		t.Fatalf("Open named the parcel's sealed table: %q", err.Error())
	}
	envs := movementEnvelopes(sink.All())
	if len(envs) != 1 {
		t.Fatalf("want exactly 1 movement envelope, got %d", len(envs))
	}
	if strings.Contains(string(envs[0].Payload), table) {
		t.Fatalf("movement audit named the parcel's sealed table: %q", envs[0].Payload)
	}
}
