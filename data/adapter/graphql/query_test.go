package graphql

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func queryEq(field string, v core.FilterValue) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpEq, Field: field, Values: []core.FilterValue{v}}
}

func queryWithVars(target string, vars map[string]core.FilterValue) core.Query {
	children := make([]core.FilterNode, 0, len(vars))
	for k, v := range vars {
		children = append(children, queryEq(k, v))
	}
	return core.Query{
		Source:    "src-1",
		Operation: core.OperationSelect,
		Target:    target,
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpAnd, Children: children}},
	}
}

func TestQuery_HappyPath(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{
		Status: 200,
		Body:   []byte(`{"data":{"item":{"id":"42","name":"x"}}}`),
	})
	a := newGraphqlAdapter(t, fd)
	conn, err := a.Connect(context.Background(), newConnConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(conn)
	res, err := a.Query(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{
		"id": core.NewStringFilterValue("42"),
	}))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.AdapterID != "graphql" {
		t.Fatalf("AdapterID=%q", res.AdapterID)
	}
	if res.BytesRead == 0 {
		t.Fatal("BytesRead should be non-zero")
	}
	if res.Consistency != core.ConsistencyEventual {
		t.Fatalf("Consistency=%v", res.Consistency)
	}
}

func TestQuery_PostsToEndpoint(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{Status: 200, Body: []byte(`{"data":{}}`)})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Query(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{
		"id": core.NewStringFilterValue("42"),
	}))
	if err != nil {
		t.Fatal(err)
	}
	last := fd.LastRequest()
	if last == nil || last.Method != "POST" {
		t.Fatalf("expected POST request, got %+v", last)
	}
	body, _ := io.ReadAll(last.Body)
	var got struct {
		Query         string         `json:"query"`
		OperationName string         `json:"operationName"`
		Variables     map[string]any `json:"variables"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("body parse: %v body=%s", err, body)
	}
	if !strings.Contains(got.Query, "query GetItem") {
		t.Fatalf("body.query missing document: %q", got.Query)
	}
	if got.OperationName != "GetItem" {
		t.Fatalf("body.operationName=%q", got.OperationName)
	}
	if got.Variables["id"] != "42" {
		t.Fatalf("body.variables.id=%v", got.Variables["id"])
	}
	if last.Header.Get("Authorization") != "Bearer tk" {
		t.Fatalf("auth header lost: %q", last.Header.Get("Authorization"))
	}
	if last.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("Content-Type=%q", last.Header.Get("Content-Type"))
	}
}

func TestQuery_RejectsClosedConn(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	_ = a.Close(conn)
	_, err := a.Query(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{"id": core.NewStringFilterValue("x")}))
	if err == nil {
		t.Fatal("expected reject on closed conn")
	}
}

func TestQuery_RejectsWrongConnType(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	_, err := a.Query(context.Background(), wrongConn{}, queryWithVars("GetItem", nil))
	if err == nil {
		t.Fatal("expected reject")
	}
}

func TestQuery_RejectsUnknownOperation(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Query(context.Background(), conn, queryWithVars("DoesNotExist", nil))
	if err == nil {
		t.Fatal("expected reject")
	}
	ce, _ := err.(*core.Error)
	if ce == nil || ce.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY got %v", err)
	}
}

func TestQuery_RejectsMutationKindAsQuery(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Query(context.Background(), conn, queryWithVars("AddItem", nil))
	if err == nil {
		t.Fatal("expected reject when calling a mutation through Query")
	}
}

func TestQuery_RejectsSubscriptionKindAsQuery(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Query(context.Background(), conn, queryWithVars("WatchItems", nil))
	if err == nil {
		t.Fatal("expected reject when calling a subscription through Query")
	}
}

func TestQuery_RejectsMissingRequiredVariable(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Query(context.Background(), conn, queryWithVars("GetItem", nil))
	if err == nil {
		t.Fatal("expected reject when required variable missing")
	}
}

func TestQuery_MapsHTTPError(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{Status: 401, Body: []byte("nope")})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Query(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{"id": core.NewStringFilterValue("x")}))
	ce, _ := err.(*core.Error)
	if ce == nil || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("want PERMISSION_DENIED got %v", err)
	}
}

func TestQuery_MapsGraphqlErrorsArray(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{
		Status: 200,
		Body:   []byte(`{"errors":[{"message":"oops"}]}`),
	})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Query(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{"id": core.NewStringFilterValue("x")}))
	ce, _ := err.(*core.Error)
	if ce == nil || ce.Code != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY got %v", err)
	}
	if !strings.Contains(ce.Error(), "graphql_response_errors") {
		t.Fatalf("expected graphql_response_errors token in %q", ce.Error())
	}
}

func TestQuery_MapsTransportError(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{Err: http.ErrServerClosed})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	_, err := a.Query(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{"id": core.NewStringFilterValue("x")}))
	ce, _ := err.(*core.Error)
	if ce == nil || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("want SOURCE_UNAVAILABLE got %v", err)
	}
}

func TestQuery_GatesAllowList(t *testing.T) {
	a := newGraphqlAdapter(t, newFakeDriver())
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	gc := conn.(*graphqlConnection)
	gc.cfg.Endpoint = "https://evil.example.com/graphql"
	_, err := a.Query(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{"id": core.NewStringFilterValue("x")}))
	if err == nil {
		t.Fatal("expected Gate to reject off-allowlist host")
	}
}

func TestQuery_RootLeafFilterAsVariable(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{Status: 200, Body: []byte(`{"data":{}}`)})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(nil))
	defer a.Close(conn)
	q := core.Query{
		Source: "src-1",
		Target: "GetItem",
		Filter: core.FilterDoc{Root: queryEq("id", core.NewStringFilterValue("99"))},
	}
	_, err := a.Query(context.Background(), conn, q)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
}

func TestQuery_StreamedBodyPath(t *testing.T) {
	fd := newFakeDriver()
	big := []byte(`{"data":{"x":"` + strings.Repeat("y", 4096) + `"}}`)
	fd.handle("POST", "https://gql.example.test/graphql", fakeResponse{Status: 200, Body: big})
	a := newGraphqlAdapter(t, fd)
	conn, _ := a.Connect(context.Background(), newConnConfig(map[string]string{
		"stream_threshold_bytes": "1024",
	}))
	defer a.Close(conn)
	res, err := a.Query(context.Background(), conn, queryWithVars("GetItem", map[string]core.FilterValue{
		"id": core.NewStringFilterValue("x"),
	}))
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.BytesRead == 0 {
		t.Fatal("BytesRead should be non-zero on streamed path")
	}
}
