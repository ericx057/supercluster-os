package federation

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/federation/admission"
	"github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

const catalogChannelYAML = `
schema_version: 1
agents:
  reader:
    sources:
      zendesk:
        operations:
          - verb: read
            tables: [tickets]
          - verb: read
            tables: [agents]
            constraints: ['caller.channel != "mcp"']
`

func mcpCatalogFedYAML(t *testing.T, yaml string, rpm int) (*Federator, *countingAudit) {
	t.Helper()
	f := newCatalogFederator(t, yaml, staticRoles{"agent-1": "reader"}, nopAuditSink{})
	adm, err := admission.NewController(admission.Limits{DefaultAgentRPM: rpm, DefaultAgentCost: 1000,
		SwarmRPM: 1000, DefaultBackendRPM: 1000, CostTTL: time.Hour, ReplicaShare: 1}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	sink := &countingAudit{}
	f.gov.Admission = adm
	f.prov = Provenance{Audit: sink}
	return f, sink
}

func mcpCatalogFed(t *testing.T, rpm int) (*Federator, *countingAudit) {
	return mcpCatalogFedYAML(t, catalogChannelYAML, rpm)
}

func mcpAgent() agent.Principal {
	p := agentPrincipal("agent-1", "zendesk")
	p.Channel = agent.ChannelMCP
	return p
}

func TestCatalogMCP_HidesConstrainedObjects(t *testing.T) {
	f, _ := mcpCatalogFed(t, 100)
	u, err := f.Catalog(context.Background(), mcpAgent())
	if err != nil {
		t.Fatal(err)
	}
	if len(u.Sources) != 1 || len(u.Sources[0].Objects) != 1 || u.Sources[0].Objects[0].Name != "tickets" {
		t.Fatalf("MCP must see only the unconstrained table: %+v", u.Sources)
	}
	sdk, err := f.Catalog(context.Background(), agentPrincipal("agent-1", "zendesk"))
	if err != nil || len(sdk.Sources) != 1 || len(sdk.Sources[0].Objects) != 2 {
		t.Fatalf("SDK discovery is unchanged: %+v %v", sdk.Sources, err)
	}
}

func TestCatalogMCP_AdmitsAndAuditsOncePerListing(t *testing.T) {
	f, sink := mcpCatalogFed(t, 2)
	for i := 0; i < 2; i++ {
		if _, err := f.Catalog(context.Background(), mcpAgent()); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	if _, err := f.Catalog(context.Background(), mcpAgent()); err == nil {
		t.Fatal("third listing must be rate limited")
	}
	listings := 0
	for _, e := range sink.All() {
		if strings.HasPrefix(string(e.Payload), "catalog_list ") {
			listings++
			if !strings.Contains(string(e.Payload), "channel=mcp") || strings.Contains(string(e.Payload), "tickets") {
				t.Fatalf("listing audit must name the channel and no schema: %q", e.Payload)
			}
		}
	}
	if listings != 2 {
		t.Fatalf("want one listing record per served listing, got %d", listings)
	}
}

func TestCatalogMCP_NilRolesIsEmpty(t *testing.T) {
	f, _ := mcpCatalogFed(t, 100)
	f.roles = nil
	f.gov.Roles = nil
	u, err := f.Catalog(context.Background(), mcpAgent())
	if err != nil || len(u.Sources) != 0 {
		t.Fatalf("MCP must never take the scope-only branch: %+v %v", u.Sources, err)
	}
}

func TestCatalogMCP_RequiresAdmissionAndAudit(t *testing.T) {
	f := newCatalogFederator(t, catalogChannelYAML, staticRoles{"agent-1": "reader"}, nopAuditSink{})
	if _, err := f.Catalog(context.Background(), mcpAgent()); err == nil {
		t.Fatal("an MCP listing with no admission or audit wired must fail closed")
	}
	f2, _ := mcpCatalogFed(t, 100)
	f2.prov = Provenance{}
	if _, err := f2.Catalog(context.Background(), mcpAgent()); err == nil {
		t.Fatal("an MCP listing with admission but no audit must fail closed")
	}
}

func TestCatalogMCP_RefusesOperatorScope(t *testing.T) {
	f, sink := mcpCatalogFed(t, 100)
	p := agent.Principal{Tenant: "acme", Scope: agent.Scope{All: true}, Channel: agent.ChannelMCP}
	if err := p.Validate(); err != nil {
		t.Fatalf("fixture must be a valid operator principal: %v", err)
	}
	if _, err := f.Catalog(context.Background(), p); err == nil {
		t.Fatal("an MCP listing must never take the unfiltered operator branch")
	}
	if sink.Count() != 0 {
		t.Fatalf("a refused listing appends no listing record, got %d", sink.Count())
	}
}
