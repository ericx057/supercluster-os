package federation

import (
	"context"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	"github.com/ericx057/supercluster-dataplane/data/registry"
)

const catalogColumnsYAML = `
schema_version: 1
agents:
  inc:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
            columns:
              include: [id, name]
  exc:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
            columns:
              exclude: [ssn]
  plain:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
`

func catalogColumnNames(t *testing.T, role string) []string {
	t.Helper()
	_, svc := buildAuditedGate(t, catalogColumnsYAML, nopAuditSink{})
	reg := registry.NewInMemoryConnectorCatalog()
	if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: "crm", AuthState: registry.AuthStateOK}); err != nil {
		t.Fatal(err)
	}
	src := &planStubSchemas{schemas: map[string]core.Schema{"crm": {SourceID: "crm", Objects: []core.SchemaObject{{
		Name: "contacts", Kind: "table", Columns: []core.SchemaColumn{
			{Name: "id", DataType: "int"},
			{Name: "Name", DataType: "text"},
			{Name: "ssn", DataType: "text", Annotation: &core.Annotation{Sensitivity: core.SensitivityRestricted}},
		},
	}}}}}
	cat := catalog.NewUnifiedCatalog(reg, src, catalog.NewInMemoryEntityLinks())
	f := NewFederator(nil, Governors{Policy: svc, Roles: staticRoles{"a": role}}, Provenance{}, nil, cat, DefaultBounds())
	u, err := f.Catalog(context.Background(), agentPrincipal("a", "crm"))
	if err != nil {
		t.Fatal(err)
	}
	if len(u.Sources) != 1 || len(u.Sources[0].Objects) != 1 {
		t.Fatalf("object-level filtering changed: %+v", u.Sources)
	}
	var names []string
	for _, c := range u.Sources[0].Objects[0].Columns {
		names = append(names, c.Name)
	}
	return names
}

func TestFederatorCatalog_ColumnsFollowPolicy(t *testing.T) {
	cases := map[string][]string{
		"plain": {"id", "Name", "ssn"},
		"inc":   {"id", "Name"},
		"exc":   {"id", "Name"},
	}
	for role, want := range cases {
		got := catalogColumnNames(t, role)
		if len(got) != len(want) {
			t.Fatalf("%s: columns = %v, want %v", role, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s: columns = %v, want %v", role, got, want)
			}
		}
	}
}
