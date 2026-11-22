package graphql

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func opEmpty() Operation {
	return Operation{
		Name:     "Ping",
		Document: "query Ping { ping }",
		Kind:     OperationQuery,
	}
}

func opInt() Operation {
	return Operation{
		Name:     "GetUser",
		Document: "query GetUser($id:Int!){ user(id:$id){ id } }",
		Kind:     OperationQuery,
		Variables: map[string]VariableSpec{
			"id": {Type: "Int!", Required: true},
		},
	}
}

func opOptInt() Operation {
	return Operation{
		Name:     "ListUsers",
		Document: "query ListUsers($limit:Int){ users(limit:$limit){ id } }",
		Kind:     OperationQuery,
		Variables: map[string]VariableSpec{
			"limit": {Type: "Int", Required: false},
		},
	}
}

func opString() Operation {
	return Operation{
		Name:     "FindByName",
		Document: "query FindByName($name:String!){ user(name:$name){ id } }",
		Kind:     OperationQuery,
		Variables: map[string]VariableSpec{
			"name": {Type: "String!", Required: true},
		},
	}
}

func opFloat() Operation {
	return Operation{
		Name:     "SetScore",
		Document: "mutation SetScore($v:Float!){ setScore(v:$v) }",
		Kind:     OperationMutation,
		Variables: map[string]VariableSpec{
			"v": {Type: "Float!", Required: true},
		},
	}
}

func opBool() Operation {
	return Operation{
		Name:     "SetActive",
		Document: "mutation SetActive($a:Boolean!){ setActive(a:$a) }",
		Kind:     OperationMutation,
		Variables: map[string]VariableSpec{
			"a": {Type: "Boolean!", Required: true},
		},
	}
}

func opID() Operation {
	return Operation{
		Name:     "GetByID",
		Document: "query GetByID($id:ID!){ node(id:$id){ id } }",
		Kind:     OperationQuery,
		Variables: map[string]VariableSpec{
			"id": {Type: "ID!", Required: true},
		},
	}
}

func opList() Operation {
	return Operation{
		Name:     "GetAll",
		Document: "query GetAll($ids:[String!]!){ many(ids:$ids){ id } }",
		Kind:     OperationQuery,
		Variables: map[string]VariableSpec{
			"ids": {Type: "[String!]!", Required: true},
		},
	}
}

func assertCoreErr(t *testing.T, err error, token string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected *core.Error with token %q, got nil", token)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Fatalf("expected INVALID_QUERY, got %s", ce.Code)
	}
	if !strings.Contains(ce.Error(), token) {
		t.Fatalf("expected token %q in error, got %q", token, ce.Error())
	}
}

func TestNewRegistry_BuildsFromSlice(t *testing.T) {
	r, err := NewRegistry([]Operation{opEmpty(), opInt(), opFloat()})
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	if r == nil {
		t.Fatal("NewRegistry: nil registry")
	}
	if names := r.Names(); len(names) != 3 {
		t.Fatalf("expected 3 names, got %d (%v)", len(names), names)
	}
}

func TestNewRegistry_DuplicateRejected(t *testing.T) {
	a := opInt()
	b := opInt()
	_, err := NewRegistry([]Operation{a, b})
	assertCoreErr(t, err, "graphql_registry_duplicate")
}

func TestNewRegistry_EmptySliceYieldsNoNames(t *testing.T) {
	r, err := NewRegistry(nil)
	if err != nil {
		t.Fatalf("NewRegistry(nil): %v", err)
	}
	if len(r.Names()) != 0 {
		t.Fatalf("expected 0 names, got %v", r.Names())
	}
}

func TestResolve_KnownNameReturnsOperation(t *testing.T) {
	r, _ := NewRegistry([]Operation{opInt()})
	op, err := r.Resolve("GetUser")
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if op.Name != "GetUser" {
		t.Fatalf("expected GetUser, got %q", op.Name)
	}
}

func TestResolve_EmptyNameRejected(t *testing.T) {
	r, _ := NewRegistry([]Operation{opInt()})
	_, err := r.Resolve("")
	assertCoreErr(t, err, "graphql_operation_unknown")
}

func TestResolve_UnknownNameRejected(t *testing.T) {
	r, _ := NewRegistry([]Operation{opInt()})
	_, err := r.Resolve("NoSuch")
	assertCoreErr(t, err, "graphql_operation_unknown")
}

func TestKind_ReturnsRegisteredKind(t *testing.T) {
	r, _ := NewRegistry([]Operation{opInt(), opFloat()})
	k, err := r.Kind("SetScore")
	if err != nil {
		t.Fatalf("Kind: %v", err)
	}
	if k != OperationMutation {
		t.Fatalf("expected mutation, got %s", k)
	}
}

func TestKind_UnknownNameRejected(t *testing.T) {
	r, _ := NewRegistry([]Operation{opInt()})
	_, err := r.Kind("NoSuch")
	assertCoreErr(t, err, "graphql_operation_unknown")
}

func TestNames_DeterministicOrder(t *testing.T) {
	r, err := NewRegistry([]Operation{
		opFloat(),
		opEmpty(),
		opString(),
		opInt(),
	})
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	got := r.Names()
	want := []string{"FindByName", "GetUser", "Ping", "SetScore"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Names: expected %v, got %v", want, got)
	}
	got2 := r.Names()
	got2[0] = "MUTATED"
	if r.Names()[0] == "MUTATED" {
		t.Fatal("Names: returned slice aliases internal state")
	}
}

func unmarshalBody(t *testing.T, body []byte) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		t.Fatalf("json.Unmarshal: %v\nbody=%s", err, body)
	}
	return m
}

func TestBuildBody_NoVars_OmitsVariables(t *testing.T) {
	body, err := BuildBody(opEmpty(), nil)
	if err != nil {
		t.Fatalf("BuildBody: %v", err)
	}
	m := unmarshalBody(t, body)
	if m["query"] != opEmpty().Document {
		t.Fatalf("query field mismatch: got %v", m["query"])
	}
	if m["operationName"] != "Ping" {
		t.Fatalf("operationName: got %v", m["operationName"])
	}
	if _, present := m["variables"]; present {
		t.Fatalf("variables key must be omitted, got body=%s", body)
	}
}

func TestBuildBody_IntVar_TypedNumber(t *testing.T) {
	vars := map[string]core.FilterValue{
		"id": core.NewInt64FilterValue(42),
	}
	body, err := BuildBody(opInt(), vars)
	if err != nil {
		t.Fatalf("BuildBody: %v", err)
	}
	m := unmarshalBody(t, body)
	v := m["variables"].(map[string]any)
	if v["id"].(float64) != 42 {
		t.Fatalf("id wire value: got %v", v["id"])
	}
}

func TestBuildBody_OptionalOmitted(t *testing.T) {
	body, err := BuildBody(opOptInt(), nil)
	if err != nil {
		t.Fatalf("BuildBody: %v", err)
	}
	m := unmarshalBody(t, body)
	if _, present := m["variables"]; present {
		t.Fatalf("optional-only op with no supplied vars must omit variables key, got body=%s", body)
	}
}

func TestBuildBody_StringVar(t *testing.T) {
	vars := map[string]core.FilterValue{
		"name": core.NewStringFilterValue("eric"),
	}
	body, err := BuildBody(opString(), vars)
	if err != nil {
		t.Fatalf("BuildBody: %v", err)
	}
	m := unmarshalBody(t, body)
	v := m["variables"].(map[string]any)
	if v["name"].(string) != "eric" {
		t.Fatalf("name wire value: got %v", v["name"])
	}
}

func TestBuildBody_FloatVar(t *testing.T) {
	vars := map[string]core.FilterValue{
		"v": core.NewFloat64FilterValue(3.14),
	}
	body, err := BuildBody(opFloat(), vars)
	if err != nil {
		t.Fatalf("BuildBody: %v", err)
	}
	m := unmarshalBody(t, body)
	v := m["variables"].(map[string]any)
	if v["v"].(float64) != 3.14 {
		t.Fatalf("v wire value: got %v", v["v"])
	}
}

func TestBuildBody_BoolVar(t *testing.T) {
	vars := map[string]core.FilterValue{
		"a": core.NewBoolFilterValue(true),
	}
	body, err := BuildBody(opBool(), vars)
	if err != nil {
		t.Fatalf("BuildBody: %v", err)
	}
	m := unmarshalBody(t, body)
	v := m["variables"].(map[string]any)
	if v["a"].(bool) != true {
		t.Fatalf("a wire value: got %v", v["a"])
	}
}

func TestBuildBody_IDVarMapsToString(t *testing.T) {
	vars := map[string]core.FilterValue{
		"id": core.NewStringFilterValue("node-1"),
	}
	body, err := BuildBody(opID(), vars)
	if err != nil {
		t.Fatalf("BuildBody: %v", err)
	}
	m := unmarshalBody(t, body)
	v := m["variables"].(map[string]any)
	if v["id"].(string) != "node-1" {
		t.Fatalf("id wire value: got %v", v["id"])
	}
}

func TestBuildBody_RequiredVariableMissingRejected(t *testing.T) {
	_, err := BuildBody(opInt(), nil)
	assertCoreErr(t, err, "graphql_variable_missing")
}

func TestBuildBody_RequiredVariableWithEmptyMapRejected(t *testing.T) {
	_, err := BuildBody(opInt(), map[string]core.FilterValue{})
	assertCoreErr(t, err, "graphql_variable_missing")
}

func TestBuildBody_TypeMismatchRejected(t *testing.T) {
	vars := map[string]core.FilterValue{
		"id": core.NewStringFilterValue("oops"),
	}
	_, err := BuildBody(opInt(), vars)
	assertCoreErr(t, err, "graphql_variable_type_mismatch")
}

func TestBuildBody_TypeUnsupported_List(t *testing.T) {
	vars := map[string]core.FilterValue{
		"ids": core.NewStringFilterValue("not-a-list-anyway"),
	}
	_, err := BuildBody(opList(), vars)
	assertCoreErr(t, err, "graphql_variable_type_unsupported")
}

func TestBuildBody_TypeUnsupported_CustomScalar(t *testing.T) {
	op := Operation{
		Name:     "GetByDate",
		Document: "query GetByDate($d:DateTime!){ node(d:$d){ id } }",
		Kind:     OperationQuery,
		Variables: map[string]VariableSpec{
			"d": {Type: "DateTime!", Required: true},
		},
	}
	vars := map[string]core.FilterValue{
		"d": core.NewStringFilterValue("2026-05-19"),
	}
	_, err := BuildBody(op, vars)
	assertCoreErr(t, err, "graphql_variable_type_unsupported")
}

func TestBuildBody_UnknownVariableRejected(t *testing.T) {
	vars := map[string]core.FilterValue{
		"id":    core.NewInt64FilterValue(7),
		"extra": core.NewStringFilterValue("nope"),
	}
	_, err := BuildBody(opInt(), vars)
	assertCoreErr(t, err, "graphql_variable_unknown")
}

func TestBuildBody_NullForInt_TypeMismatch(t *testing.T) {
	vars := map[string]core.FilterValue{
		"id": core.NewNullFilterValue(),
	}
	_, err := BuildBody(opInt(), vars)
	assertCoreErr(t, err, "graphql_variable_type_mismatch")
}

func TestBuildBody_WireFieldsExact(t *testing.T) {
	vars := map[string]core.FilterValue{
		"id": core.NewInt64FilterValue(99),
	}
	body, err := BuildBody(opInt(), vars)
	if err != nil {
		t.Fatalf("BuildBody: %v", err)
	}
	m := unmarshalBody(t, body)
	want := map[string]struct{}{
		"query":         {},
		"operationName": {},
		"variables":     {},
	}
	for k := range m {
		if _, ok := want[k]; !ok {
			t.Fatalf("unexpected wire field %q in body=%s", k, body)
		}
	}
	if _, ok := m["query"]; !ok {
		t.Fatal("query field missing")
	}
	if _, ok := m["operationName"]; !ok {
		t.Fatal("operationName field missing")
	}
	if _, ok := m["variables"]; !ok {
		t.Fatal("variables field missing")
	}
}

func TestBuildBody_NoRedactionSentinelOnWire(t *testing.T) {
	vars := map[string]core.FilterValue{
		"name": core.NewStringFilterValue("public-handle"),
	}
	body, err := BuildBody(opString(), vars)
	if err != nil {
		t.Fatalf("BuildBody: %v", err)
	}
	if strings.Contains(string(body), "<redacted>") {
		t.Fatalf("redaction sentinel leaked to wire: %s", body)
	}
	if !strings.Contains(string(body), "public-handle") {
		t.Fatalf("variable value missing on wire: %s", body)
	}
}
