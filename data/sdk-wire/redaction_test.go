package sdkwire_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	sdkwire "github.com/ericx057/supercluster-dataplane/data/sdk-wire"
)

const plaintextSentinel = "plaintext-sentinel-9f3a2c"

func TestQueryRedactionEndToEnd(t *testing.T) {
	t.Parallel()

	in := core.Query{
		Source:    "src-1",
		Operation: core.OperationSelect,
		Target:    "users",
		Filter: core.FilterDoc{
			Root: core.FilterNode{
				Op:    core.FilterOpEq,
				Field: "secret",
				Values: []core.FilterValue{
					core.NewStringFilterValue(plaintextSentinel),
				},
			},
		},
		Parameters: map[string]core.FilterValue{
			"p_secret": core.NewStringFilterValue(plaintextSentinel),
		},
	}

	jsonIn, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("json.Marshal(core.Query in): %v", err)
	}
	if bytes.Contains(jsonIn, []byte(plaintextSentinel)) {
		t.Errorf("core.Query JSON leaks plaintext sentinel: %s", string(jsonIn))
	}

	p, err := sdkwire.QueryToProto(in)
	if err != nil {
		t.Fatalf("QueryToProto: %v", err)
	}

	out, err := sdkwire.QueryFromProto(p)
	if err != nil {
		t.Fatalf("QueryFromProto: %v", err)
	}

	gotParam, ok := out.Parameters["p_secret"]
	if !ok {
		t.Fatalf("round-trip dropped Parameters[p_secret]")
	}
	v, ok := core.UnwrapPlaintext(gotParam)
	if !ok {
		t.Fatalf("UnwrapPlaintext(parameter): ok=false")
	}
	if got, _ := v.(string); got != plaintextSentinel {
		t.Errorf("parameter sentinel mutated: got=%q want=%q", got, plaintextSentinel)
	}

	if len(out.Filter.Root.Values) != 1 {
		t.Fatalf("round-trip filter values count = %d; want 1",
			len(out.Filter.Root.Values))
	}
	leafV, ok := core.UnwrapPlaintext(out.Filter.Root.Values[0])
	if !ok {
		t.Fatalf("UnwrapPlaintext(leaf): ok=false")
	}
	if got, _ := leafV.(string); got != plaintextSentinel {
		t.Errorf("leaf sentinel mutated: got=%q want=%q", got, plaintextSentinel)
	}

	jsonOut, err := json.Marshal(out)
	if err != nil {
		t.Fatalf("json.Marshal(core.Query out): %v", err)
	}
	if bytes.Contains(jsonOut, []byte(plaintextSentinel)) {
		t.Errorf("round-tripped core.Query JSON leaks plaintext sentinel: %s",
			string(jsonOut))
	}

	count := strings.Count(string(jsonOut), `"redacted":true`)
	if count < 2 {
		t.Errorf("round-tripped core.Query JSON has only %d redaction markers; "+
			"want >= 2 (one parameter, one leaf operand). JSON=%s",
			count, string(jsonOut))
	}
}

func TestFilterValueMarshalJSONNeverLeaks(t *testing.T) {
	t.Parallel()
	v := core.NewStringFilterValue(plaintextSentinel)
	out, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("json.Marshal(FilterValue): %v", err)
	}
	if bytes.Contains(out, []byte(plaintextSentinel)) {
		t.Errorf("FilterValue JSON leaks plaintext: %s", string(out))
	}
	if !bytes.Contains(out, []byte(`"redacted":true`)) {
		t.Errorf("FilterValue JSON missing redacted marker: %s", string(out))
	}
}
