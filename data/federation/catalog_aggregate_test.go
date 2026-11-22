package federation

import (
	"context"
	"reflect"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/admission"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	"github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/registry"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

const aggCatalogYAML = `
schema_version: 1
agents:
  analyst:
    sources:
      hr:
        operations:
          - verb: aggregate
            tables: [salaries]
            columns:
              include: [dept, salary]
          - verb: read
            tables: [people]
`

const aggCatalogConstrainedYAML = `
schema_version: 1
agents:
  analyst:
    sources:
      hr:
        operations:
          - verb: aggregate
            tables: [salaries]
            constraints: ['caller.channel == "mcp"']
          - verb: read
            tables: [people]
`

func aggCatalogFed(t *testing.T, yaml string) *Federator {
	t.Helper()
	_, svc := buildAuditedGate(t, yaml, nopAuditSink{})
	reg := registry.NewInMemoryConnectorCatalog()
	if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: "hr", AuthState: registry.AuthStateOK}); err != nil {
		t.Fatal(err)
	}
	cols := []core.SchemaColumn{{Name: "dept", DataType: "text"}, {Name: "salary", DataType: "int"}, {Name: "ssn", DataType: "text"}}
	src := &planStubSchemas{schemas: map[string]core.Schema{"hr": {SourceID: "hr", Objects: []core.SchemaObject{
		{Name: "people", Kind: "table", Columns: cols},
		{Name: "salaries", Kind: "table", Columns: cols},
	}}}}
	cat := catalog.NewUnifiedCatalog(reg, src, catalog.NewInMemoryEntityLinks())
	f := NewFederator(nil, Governors{Policy: svc, Roles: staticRoles{"agent-1": "analyst"}}, Provenance{}, nil, cat, DefaultBounds())
	adm, err := admission.NewController(admission.Limits{DefaultAgentRPM: 100, DefaultAgentCost: 1000,
		SwarmRPM: 1000, DefaultBackendRPM: 1000, CostTTL: time.Hour, ReplicaShare: 1}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	f.gov.Admission = adm
	f.prov = Provenance{Audit: &countingAudit{}}
	return f
}

func aggObjects(t *testing.T, f *Federator, channel string) catalog.SourceSchema {
	t.Helper()
	p := agentPrincipal("agent-1", "hr")
	p.Channel = channel
	u, err := f.Catalog(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	if len(u.Sources) != 1 {
		t.Fatalf("want one source: %+v", u.Sources)
	}
	return u.Sources[0]
}

func TestCatalog_MCPListsAggregateOnlyObject(t *testing.T) {
	s := aggObjects(t, aggCatalogFed(t, aggCatalogYAML), agent.ChannelMCP)
	if len(s.Objects) != 2 {
		t.Fatalf("want people and salaries: %+v", s.Objects)
	}
	if !reflect.DeepEqual(s.AggregateOnly, []string{"salaries"}) {
		t.Fatalf("AggregateOnly = %v", s.AggregateOnly)
	}
	var got []string
	for _, c := range s.Objects[1].Columns {
		got = append(got, c.Name)
	}
	if s.Objects[1].Name != "salaries" || !reflect.DeepEqual(got, []string{"dept", "salary"}) {
		t.Fatalf("salaries columns = %v", got)
	}
}

func TestCatalog_SDKOmitsAggregateOnlyObject(t *testing.T) {
	s := aggObjects(t, aggCatalogFed(t, aggCatalogYAML), "")
	if len(s.Objects) != 1 || s.Objects[0].Name != "people" || len(s.AggregateOnly) != 0 {
		t.Fatalf("SDK must not see salaries: %+v", s)
	}
}

func TestCatalog_MCPHidesConstrainedAggregateObject(t *testing.T) {
	s := aggObjects(t, aggCatalogFed(t, aggCatalogConstrainedYAML), agent.ChannelMCP)
	if len(s.Objects) != 1 || s.Objects[0].Name != "people" || len(s.AggregateOnly) != 0 {
		t.Fatalf("constrained aggregate object must be hidden: %+v", s)
	}
}

func aggColumnNames(t *testing.T, f *Federator) []string {
	t.Helper()
	s := aggObjects(t, f, agent.ChannelMCP)
	for _, o := range s.Objects {
		if o.Name == "salaries" {
			var names []string
			for _, c := range o.Columns {
				names = append(names, c.Name)
			}
			return names
		}
	}
	t.Fatalf("salaries not listed: %+v", s.Objects)
	return nil
}

func aggPolicy(rule string) string {
	return "schema_version: 1\nagents:\n  analyst:\n    sources:\n      hr:\n        operations:\n" + rule
}

func TestCatalog_AggregateOnlyHonoursColumnExclude(t *testing.T) {
	f := aggCatalogFed(t, aggPolicy(`          - verb: aggregate
            tables: [salaries]
            columns:
              exclude: [salary]
`))
	if got := aggColumnNames(t, f); !reflect.DeepEqual(got, []string{"dept", "ssn"}) {
		t.Fatalf("columns = %v", got)
	}
}

func TestCatalog_AggregateOnlyDropsPolicyRedactedColumns(t *testing.T) {
	f := aggCatalogFed(t, aggPolicy(`          - verb: aggregate
            tables: [salaries]
            redact_response: [ssn]
`))
	if got := aggColumnNames(t, f); !reflect.DeepEqual(got, []string{"dept", "salary"}) {
		t.Fatalf("columns = %v", got)
	}
}

func TestCatalog_AggregateOnlyDropsMaskedKeepsHashedAnnotation(t *testing.T) {
	f := aggCatalogFed(t, aggPolicy(`          - verb: aggregate
            tables: [salaries]
`))
	f.gov.Redactions = &stubRedactions{rules: []result.RedactionRule{
		{Column: "salary", Action: result.ActionMask},
		{Column: "ssn", Action: result.ActionHash},
	}}
	if got := aggColumnNames(t, f); !reflect.DeepEqual(got, []string{"dept", "ssn"}) {
		t.Fatalf("columns = %v", got)
	}
}

func TestCatalog_AggregateOnlyUsesAggregateRuleColumns(t *testing.T) {
	f := aggCatalogFed(t, aggPolicy(`          - verb: read
            tables: [salaries]
            constraints: ['caller.channel != "mcp"']
            columns:
              include: [dept, ssn]
          - verb: aggregate
            tables: [salaries]
            columns:
              include: [dept, salary]
`))
	if got := aggColumnNames(t, f); !reflect.DeepEqual(got, []string{"dept", "salary"}) {
		t.Fatalf("columns = %v", got)
	}
}
