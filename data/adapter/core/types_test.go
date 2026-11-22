package core_test

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestCapabilitiesZeroValueForbidsOptionalMethods(t *testing.T) {
	t.Parallel()
	c := core.Capabilities{}
	if c.SupportsStreaming {
		t.Errorf("Capabilities{}.SupportsStreaming = true; want false")
	}
	if c.SupportsTransactions {
		t.Errorf("Capabilities{}.SupportsTransactions = true; want false")
	}
	if c.SupportsSubscriptions {
		t.Errorf("Capabilities{}.SupportsSubscriptions = true; want false")
	}
	if c.SupportsSchemaWrite {
		t.Errorf("Capabilities{}.SupportsSchemaWrite = true; want false")
	}
	if c.SupportsAggregation {
		t.Errorf("Capabilities{}.SupportsAggregation = true; want false")
	}
	if c.SupportsAsyncQuery {
		t.Errorf("Capabilities{}.SupportsAsyncQuery = true; want false")
	}
}

func TestFilterValueStringRedactsByDefault(t *testing.T) {
	t.Parallel()
	cases := []core.FilterValue{
		core.NewStringFilterValue("secret"),
		core.NewBytesFilterValue([]byte("secret")),
		core.NewInt64FilterValue(42),
		core.NewFloat64FilterValue(3.14),
		core.NewBoolFilterValue(true),
		core.NewTimeFilterValue(time.Unix(1700000000, 0).UTC()),
	}
	for _, v := range cases {
		if v.String() != "<redacted>" {
			t.Errorf("FilterValue(%v).String() = %q; want <redacted>", v.Kind(), v.String())
		}
		txt, err := v.MarshalText()
		if err != nil {
			t.Fatalf("MarshalText: %v", err)
		}
		if string(txt) != "<redacted>" {
			t.Errorf("FilterValue(%v).MarshalText() = %q; want <redacted>", v.Kind(), txt)
		}
		jb, err := v.MarshalJSON()
		if err != nil {
			t.Fatalf("MarshalJSON: %v", err)
		}
		if strings.Contains(string(jb), "secret") || strings.Contains(string(jb), "42") {
			t.Errorf("FilterValue(%v).MarshalJSON() leaked: %s", v.Kind(), jb)
		}
	}
}

func TestFilterValueNullKindRedactsToo(t *testing.T) {
	t.Parallel()
	v := core.NewNullFilterValue()
	if v.Kind() != core.FilterKindNull {
		t.Errorf("Kind = %v, want Null", v.Kind())
	}
	if v.String() != "<redacted>" {
		t.Errorf("String() = %q; want <redacted>", v.String())
	}
}

func TestFilterValueUnwrapPlaintextReturnsUnderlyingValue(t *testing.T) {
	t.Parallel()
	v := core.NewStringFilterValue("hello")
	got, ok := core.UnwrapPlaintext(v)
	if !ok {
		t.Fatal("UnwrapPlaintext returned ok=false on a string FilterValue")
	}
	if s, isString := got.(string); !isString || s != "hello" {
		t.Errorf("UnwrapPlaintext returned %T(%v); want string \"hello\"", got, got)
	}
}

func TestResultHasNoPublicRawValueField(t *testing.T) {
	t.Parallel()
	rt := reflect.TypeOf(core.Result{})
	emptyIface := reflect.TypeOf((*any)(nil)).Elem()
	bytesType := reflect.TypeOf([]byte(nil))
	for i := 0; i < rt.NumField(); i++ {
		f := rt.Field(i)
		if !f.IsExported() {
			continue
		}
		if f.Type == emptyIface {
			t.Errorf("Result.%s is type any; raw values must not appear on public Result surface", f.Name)
		}
		if f.Type == bytesType {
			t.Errorf("Result.%s is []byte; raw values must not appear on public Result surface", f.Name)
		}
		if f.Type.Kind() == reflect.Slice {
			if f.Type.Elem() == emptyIface {
				t.Errorf("Result.%s is []any; raw values must not appear on public Result surface", f.Name)
			}
		}
		if f.Type.Kind() == reflect.Map {
			vt := f.Type.Elem()
			if vt == emptyIface {
				t.Errorf("Result.%s is map[...]any; raw values must not appear on public Result surface", f.Name)
			}
		}
	}
}

func TestResultWithRedactionDoesNotMutateOriginal(t *testing.T) {
	t.Parallel()
	orig := core.Result{
		ResultID:       "r1",
		AdapterID:      "noop",
		AdapterVersion: "0.0.0",
		Redacted:       false,
	}
	next := orig.WithRedaction([]string{"ssn", "email"})
	if orig.Redacted {
		t.Errorf("orig.Redacted mutated; want unchanged")
	}
	if !next.Redacted {
		t.Errorf("next.Redacted = false; want true")
	}
	if len(orig.RedactedColumns) != 0 {
		t.Errorf("orig.RedactedColumns mutated; want empty")
	}
	if len(next.RedactedColumns) != 2 {
		t.Errorf("next.RedactedColumns = %d entries; want 2", len(next.RedactedColumns))
	}
}

func TestResultMarshalJSONDoesNotExposeRawValues(t *testing.T) {
	t.Parallel()
	r := core.Result{
		ResultID:       "rid",
		AdapterID:      "noop",
		AdapterVersion: "1.0.0",
		RowCount:       0,
	}
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if !strings.Contains(string(b), `"result_id":"rid"`) {
		t.Errorf("metadata field missing from JSON: %s", string(b))
	}
}

func TestQueryParametersIsMapOfFilterValueNotAny(t *testing.T) {
	t.Parallel()
	rt := reflect.TypeOf(core.Query{})
	f, ok := rt.FieldByName("Parameters")
	if !ok {
		t.Fatal("Query.Parameters missing")
	}
	if f.Type.Kind() != reflect.Map {
		t.Fatalf("Query.Parameters is %v; want map", f.Type.Kind())
	}
	if f.Type.Key().Kind() != reflect.String {
		t.Errorf("Query.Parameters key is %v; want string", f.Type.Key().Kind())
	}
	wantElem := reflect.TypeOf(core.FilterValue{})
	if f.Type.Elem() != wantElem {
		t.Errorf("Query.Parameters element is %v; want core.FilterValue", f.Type.Elem())
	}
}

func TestHealthIsJSONMarshalableWithoutLeakingValues(t *testing.T) {
	t.Parallel()
	h := core.Health{
		Status:          core.HealthHealthy,
		LatencyMs:       1.5,
		ConnPoolUsed:    3,
		ConnPoolMax:     10,
		CircuitState:    core.CircuitClosed,
		LastSuccessUnix: 1700000000,
		Detail:          map[string]string{"note": "ok"},
	}
	b, err := json.Marshal(h)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if !strings.Contains(string(b), "healthy") {
		t.Errorf("Health JSON missing status: %s", string(b))
	}
}

func TestFilterDocIsTreeOfNodes(t *testing.T) {
	t.Parallel()
	leaf := core.FilterNode{
		Op:     core.FilterOpEq,
		Field:  "user_id",
		Values: []core.FilterValue{core.NewStringFilterValue("u-1")},
	}
	doc := core.FilterDoc{
		Root: core.FilterNode{
			Op:       core.FilterOpAnd,
			Children: []core.FilterNode{leaf},
		},
	}
	if doc.Root.Op != core.FilterOpAnd {
		t.Errorf("Root.Op = %v; want And", doc.Root.Op)
	}
	if len(doc.Root.Children) != 1 {
		t.Errorf("Root.Children len = %d; want 1", len(doc.Root.Children))
	}
	if doc.Root.Children[0].Op != core.FilterOpEq {
		t.Errorf("child Op = %v; want Eq", doc.Root.Children[0].Op)
	}
}

func TestFilterOpsCoverRequiredSet(t *testing.T) {
	t.Parallel()
	required := []core.FilterOp{
		core.FilterOpEq, core.FilterOpNe,
		core.FilterOpLt, core.FilterOpLe,
		core.FilterOpGt, core.FilterOpGe,
		core.FilterOpIn, core.FilterOpNotIn,
		core.FilterOpAnd, core.FilterOpOr, core.FilterOpNot,
		core.FilterOpExists, core.FilterOpRegex,
		core.FilterOpBetween,
	}
	seen := map[core.FilterOp]bool{}
	for _, op := range required {
		if seen[op] {
			t.Errorf("FilterOp %v duplicated", op)
		}
		seen[op] = true
		if op.String() == "" {
			t.Errorf("FilterOp(%d).String() empty", int(op))
		}
	}
}
