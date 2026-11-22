package graphql

import (
	"context"
	"reflect"
	"slices"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const graphqlRedactYAML = `
schema_version: 1
agents:
  reader:
    sources:
      graphql_prod:
        operations:
          - verb: read
            tables: ["GetItem"]
            columns:
              exclude: [ssn]
`

func gatedGraphqlStream(t *testing.T, yaml, body string) ([]string, [][]any, error) {
	t.Helper()
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{Status: 200, Body: []byte(body)})
	svc := buildGraphqlPolicyService(t, yaml, "acme", "reader")
	a := newGatedGraphqlAdapter(t, fd, svc, policy.Caller{AgentID: "a1", Role: "reader", TenantID: "acme"})
	conn, err := a.Connect(context.Background(), newConnConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(conn)
	s, err := a.Stream(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{"id": core.NewStringFilterValue("x")}))
	if err != nil {
		return nil, nil, err
	}
	defer s.Close()
	r := s.(core.RowReader)
	var rows [][]any
	for s.Next(context.Background()) {
		rows = append(rows, append([]any(nil), r.Row()...))
	}
	return r.Columns(), rows, s.Err()
}

func TestStreamGate_TenantRowFilterYieldsOnlyMatchingRows(t *testing.T) {
	cols, rows, err := gatedGraphqlStream(t, graphqlRowFilterYAML,
		`{"data":{"items":[{"id":"1","tenant_id":"acme"},{"id":"2","tenant_id":"other"},{"id":"3"},{"id":"4","tenant_id":"acme"}]}}`)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	want := [][]any{{"1", "acme"}, {"4", "acme"}}
	if !reflect.DeepEqual(cols, []string{"id", "tenant_id"}) || !reflect.DeepEqual(rows, want) {
		t.Fatalf("got %v %v, want %v", cols, rows, want)
	}
}

func TestStreamGate_RowFilterColumnAbsentRefuses(t *testing.T) {
	_, rows, err := gatedGraphqlStream(t, graphqlRowFilterYAML, `{"data":{"items":[{"id":"1"},{"id":"2","tenant_id":"acme"}]}}`)
	if ce, ok := err.(*core.Error); !ok || ce.Code != core.FEATURE_DISABLED {
		t.Fatalf("err = %v, want FEATURE_DISABLED", err)
	}
	if len(rows) != 0 {
		t.Fatalf("rows leaked: %v", rows)
	}
}

func TestStreamGate_RedactedColumnNeverAppears(t *testing.T) {
	cols, rows, err := gatedGraphqlStream(t, graphqlRedactYAML, `{"data":{"items":[{"id":"1","ssn":"111"},{"id":"2","ssn":"222"}]}}`)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if slices.Contains(cols, "ssn") || !reflect.DeepEqual(rows, [][]any{{"1"}, {"2"}}) {
		t.Fatalf("got %v %v", cols, rows)
	}
}

func TestStreamGate_RedactionOverNestedObjectRefuses(t *testing.T) {
	_, rows, err := gatedGraphqlStream(t, graphqlRedactYAML, `{"data":{"item":{"id":"1","ssn":"111"}}}`)
	if ce, ok := err.(*core.Error); !ok || ce.Code != core.FEATURE_DISABLED {
		t.Fatalf("err = %v, want FEATURE_DISABLED", err)
	}
	if len(rows) != 0 {
		t.Fatalf("rows leaked: %v", rows)
	}
}
