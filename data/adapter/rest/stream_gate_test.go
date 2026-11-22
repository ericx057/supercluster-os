package rest

import (
	"context"
	"reflect"
	"slices"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const restRedactYAML = `
schema_version: 1
agents:
  reader:
    sources:
      rest_prod:
        operations:
          - verb: read
            tables: ["/users"]
            columns:
              exclude: [ssn]
`

func gatedRestStream(t *testing.T, yaml, body string) ([]string, [][]any, error) {
	t.Helper()
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/v1/users", fakeResponse{Status: 200, Body: []byte(body)})
	svc := buildRestPolicyService(t, yaml, "acme", "reader")
	a := newGatedRestAdapter(t, fd, svc, policy.Caller{AgentID: "a1", Role: "reader", TenantID: "acme"})
	conn, err := a.Connect(context.Background(), newConnConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(conn)
	s, err := a.Stream(context.Background(), conn, core.Query{Target: "/users"})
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
	body := `{"id":1,"tenant_id":"acme"}` + "\n" + `{"id":2,"tenant_id":"other"}` + "\n" + `{"id":3}` + "\n" + `{"id":4,"tenant_id":"acme"}` + "\n"
	cols, rows, err := gatedRestStream(t, restRowFilterYAML, body)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	want := [][]any{{int64(1), "acme"}, {int64(4), "acme"}}
	if !reflect.DeepEqual(cols, []string{"id", "tenant_id"}) || !reflect.DeepEqual(rows, want) {
		t.Fatalf("got %v %v, want %v", cols, rows, want)
	}
}

func TestStreamGate_RowFilterColumnAbsentRefuses(t *testing.T) {
	_, rows, err := gatedRestStream(t, restRowFilterYAML, `{"id":1}`+"\n"+`{"id":2,"tenant_id":"acme"}`+"\n")
	if ce, ok := err.(*core.Error); !ok || ce.Code != core.FEATURE_DISABLED {
		t.Fatalf("err = %v, want FEATURE_DISABLED", err)
	}
	if len(rows) != 0 {
		t.Fatalf("rows leaked: %v", rows)
	}
}

func TestStreamGate_RedactedColumnNeverAppears(t *testing.T) {
	cols, rows, err := gatedRestStream(t, restRedactYAML, `{"id":1,"ssn":"111"}`+"\n"+`{"id":2,"ssn":"222"}`+"\n")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if slices.Contains(cols, "ssn") || !reflect.DeepEqual(rows, [][]any{{int64(1)}, {int64(2)}}) {
		t.Fatalf("got %v %v", cols, rows)
	}
}

func TestStreamGate_JSONArrayBodyIsFiltered(t *testing.T) {
	body := `[{"id":1,"tenant_id":"acme"},{"id":2,"tenant_id":"other"},{"id":4,"tenant_id":"acme"}]`
	_, rows, err := gatedRestStream(t, restRowFilterYAML, body)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if want := [][]any{{int64(1), "acme"}, {int64(4), "acme"}}; !reflect.DeepEqual(rows, want) {
		t.Fatalf("rows = %v, want %v", rows, want)
	}
}
