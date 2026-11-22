package policy

import (
	"testing"
	"time"
)

func TestCatalogReadable(t *testing.T) {
	p, err := Parse([]byte(`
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
`))
	if err != nil {
		t.Fatal(err)
	}
	c := Caller{AgentID: "a", Role: "reader", TenantID: "acme"}
	op := func(tbl string) Operation { return Operation{Verb: VerbRead, Source: "zendesk", Table: tbl} }
	now := time.Now()
	if !CatalogReadable(p, c, op("tickets"), now, true) || CatalogReadable(p, c, op("agents"), now, true) {
		t.Fatal("hideConstrained must drop only the constrained table")
	}
	if !CatalogReadable(p, c, op("agents"), now, false) || CatalogReadable(p, c, op("payroll"), now, false) {
		t.Fatal("without hiding, constrained tables stay visible and ungranted ones do not")
	}
}

func TestCatalogReadable_InapplicableGrantsHidden(t *testing.T) {
	op := Operation{Verb: VerbRead, Source: "pii-vault", Table: "ssn"}
	active := grantPolicy("pii-vault", nil, grantTestNow.Add(time.Hour))
	if !CatalogReadable(active, grantCaller(), op, grantTestNow, false) {
		t.Fatal("an active grant for this caller is discoverable")
	}
	expired := grantPolicy("pii-vault", nil, grantTestNow.Add(-time.Minute))
	foreign := grantPolicy("pii-vault", nil, grantTestNow.Add(time.Hour))
	r := foreign.Agents["analyst"].Sources["pii-vault"].Operations[0]
	r.GrantAgentID = "someone-else"
	foreign.Agents["analyst"].Sources["pii-vault"] = SourcePolicy{Operations: []OperationRule{r}}
	for name, p := range map[string]Policy{"expired": expired, "foreign": foreign} {
		for _, hide := range []bool{true, false} {
			if CatalogReadable(p, grantCaller(), op, grantTestNow, hide) {
				t.Fatalf("%s grant (hide=%v) must not make the table discoverable", name, hide)
			}
		}
	}
}
