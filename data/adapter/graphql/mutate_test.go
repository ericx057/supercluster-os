package graphql

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func mutationWithRecord(target string, verb core.MutationVerb, rec map[string]core.FilterValue) core.Mutation {
	return core.Mutation{
		Source: "src-1",
		Verb:   verb,
		Target: target,
		Record: rec,
	}
}

func TestMutate_HappyPath(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{
		Status: 200,
		Body:   []byte(`{"data":{"addItem":{"id":"1"}}}`),
	})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	res, err := a.Mutate(context.Background(), conn, mutationWithRecord("AddItem", core.MutationVerbInsert, map[string]core.FilterValue{
		"name": core.NewStringFilterValue("widget"),
	}))
	if err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if res.RowCount != 1 {
		t.Fatalf("RowCount=%d", res.RowCount)
	}
	if res.AdapterID != "graphql" {
		t.Fatalf("AdapterID=%q", res.AdapterID)
	}
}

func TestMutate_PostsRecordAsVariables(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{Status: 200, Body: []byte(`{"data":{}}`)})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Mutate(context.Background(), conn, mutationWithRecord("AddItem", core.MutationVerbInsert, map[string]core.FilterValue{
		"name": core.NewStringFilterValue("widget"),
	}))
	if err != nil {
		t.Fatal(err)
	}
	last := fd.LastRequest()
	if last == nil || last.Method != "POST" {
		t.Fatalf("expected POST, got %+v", last)
	}
	body, _ := io.ReadAll(last.Body)
	var got struct {
		OperationName string         `json:"operationName"`
		Variables     map[string]any `json:"variables"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("body parse: %v", err)
	}
	if got.OperationName != "AddItem" {
		t.Fatalf("operationName=%q", got.OperationName)
	}
	if got.Variables["name"] != "widget" {
		t.Fatalf("variables.name=%v", got.Variables["name"])
	}
}

func TestMutate_ForwardsIdempotencyKey(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{Status: 200, Body: []byte(`{"data":{}}`)})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	m := mutationWithRecord("AddItem", core.MutationVerbInsert, map[string]core.FilterValue{
		"name": core.NewStringFilterValue("k"),
	})
	m.IdempotencyKey = "idem-xyz"
	if _, err := a.Mutate(context.Background(), conn, m); err != nil {
		t.Fatal(err)
	}
	last := fd.LastRequest()
	if got := last.Header.Get("Idempotency-Key"); got != "idem-xyz" {
		t.Fatalf("Idempotency-Key=%q", got)
	}
}

func TestMutate_OmitsIdempotencyKeyWhenEmpty(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{Status: 200, Body: []byte(`{"data":{}}`)})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	if _, err := a.Mutate(context.Background(), conn, mutationWithRecord("AddItem", core.MutationVerbInsert, map[string]core.FilterValue{
		"name": core.NewStringFilterValue("k"),
	})); err != nil {
		t.Fatal(err)
	}
	last := fd.LastRequest()
	if got := last.Header.Get("Idempotency-Key"); got != "" {
		t.Fatalf("Idempotency-Key should be empty, got %q", got)
	}
}

func TestMutate_RejectsClosedConn(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	_ = a.Close(conn)
	_, err := a.Mutate(context.Background(), conn, mutationWithRecord("AddItem", core.MutationVerbInsert, map[string]core.FilterValue{"name": core.NewStringFilterValue("x")}))
	if err == nil {
		t.Fatal("expected reject on closed conn")
	}
}

func TestMutate_RejectsWrongConnType(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	_, err := a.Mutate(context.Background(), wrongConn{}, mutationWithRecord("AddItem", core.MutationVerbInsert, nil))
	if err == nil {
		t.Fatal("expected reject")
	}
}

func TestMutate_RejectsUnknownOperation(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Mutate(context.Background(), conn, mutationWithRecord("NoSuchOp", core.MutationVerbInsert, nil))
	if err == nil {
		t.Fatal("expected reject")
	}
}

func TestMutate_RejectsQueryKindAsMutation(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Mutate(context.Background(), conn, mutationWithRecord("GetItem", core.MutationVerbInsert, nil))
	if err == nil {
		t.Fatal("expected reject when calling a query through Mutate")
	}
	ce, _ := err.(*core.Error)
	if ce == nil || !strings.Contains(ce.Error(), "graphql_operation_kind_mismatch") {
		t.Fatalf("want kind_mismatch token, got %v", err)
	}
}

func TestMutate_RejectsUnsupportedVerb(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Mutate(context.Background(), conn, mutationWithRecord("AddItem", core.MutationVerb(99), nil))
	if err == nil {
		t.Fatal("expected reject on unknown verb")
	}
}

func TestMutate_AcceptsAllKnownVerbs(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{Status: 200, Body: []byte(`{"data":{}}`)})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	for _, v := range []core.MutationVerb{core.MutationVerbInsert, core.MutationVerbUpdate, core.MutationVerbUpsert, core.MutationVerbDelete} {
		t.Run(v.String(), func(t *testing.T) {
			if _, err := a.Mutate(context.Background(), conn, mutationWithRecord("AddItem", v, map[string]core.FilterValue{"name": core.NewStringFilterValue("v")})); err != nil {
				t.Fatalf("Mutate verb=%v: %v", v, err)
			}
		})
	}
}

func TestMutate_RejectsMissingRequiredVariable(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Mutate(context.Background(), conn, mutationWithRecord("AddItem", core.MutationVerbInsert, nil))
	if err == nil {
		t.Fatal("expected reject on missing required variable")
	}
}

func TestMutate_MapsGraphqlErrors(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{
		Status: 200,
		Body:   []byte(`{"errors":[{"message":"conflict"}]}`),
	})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Mutate(context.Background(), conn, mutationWithRecord("AddItem", core.MutationVerbInsert, map[string]core.FilterValue{"name": core.NewStringFilterValue("k")}))
	ce, _ := err.(*core.Error)
	if ce == nil || ce.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY, got %v", err)
	}
}
