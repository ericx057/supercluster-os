package federation

import (
	"context"
	"testing"

	audit "github.com/ericx057/supercluster-dataplane/data/audit"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/lineage"
)

func TestFederationEnvelopesCarryOwner(t *testing.T) {
	const owner = "0123456789abcdef0123456789abcdef"
	p := agent.Principal{Tenant: "acme", AgentID: "agent-7", ParentWorkflow: "swarm-1", Owner: owner,
		Scope: agent.Scope{Sources: []string{"s"}}}
	for _, tc := range []struct {
		name string
		emit func(Provenance)
	}{
		{"provenance", func(pv Provenance) {
			pv.Lineage = lineage.NewEmitter(&memLineageSinkT{})
			_, _ = emitFederatedProvenance(context.Background(), pv, p, []string{"s"}, "sha", "")
		}},
		{"parcel movement", func(pv Provenance) { _ = emitParcelMovement(context.Background(), pv, p, "parcel_issue") }},
		{"parcel denial", func(pv Provenance) { emitParcelDenial(context.Background(), pv, p, "open", "", "", "r", "") }},
		{"admission denial", func(pv Provenance) {
			emitAdmissionDenial(context.Background(), pv, p, errString("agent_rate_exceeded"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sink := audit.NewInMemSink()
			tc.emit(Provenance{Audit: sink})
			envs := sink.All()
			if len(envs) == 0 {
				t.Fatal("no envelope emitted")
			}
			for _, e := range envs {
				if e.OwnerUserID != owner {
					t.Fatalf("OwnerUserID = %q, want %q", e.OwnerUserID, owner)
				}
			}
		})
	}
}

func TestCatalogListEnvelopeCarriesOwner(t *testing.T) {
	f, sink := mcpCatalogFed(t, 10)
	p := mcpAgent()
	p.Owner = "0123456789abcdef0123456789abcdef"
	if _, err := f.Catalog(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	envs := sink.All()
	if len(envs) != 1 || envs[0].OwnerUserID != p.Owner {
		t.Fatalf("catalog_list envelope must carry the owner: %+v", envs)
	}
}

type errString string

func (e errString) Error() string { return string(e) }
