package gateway

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func errText(err error) string {
	return toolError(err).Content[0].(*mcp.TextContent).Text
}

func callText(t *testing.T, out map[string]any) string {
	t.Helper()
	b, _ := json.Marshal(out["result"].(map[string]any)["content"])
	var c []struct{ Text string }
	_ = json.Unmarshal(b, &c)
	if len(c) == 0 {
		t.Fatalf("no content: %v", out)
	}
	return c[0].Text
}

func TestMCPToolsList_IncludesAggregate(t *testing.T) {
	w := post(newTestMCPWith(t, &fakeMCPFederator{}), `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`, nil)
	var out struct {
		Result struct {
			Tools []struct {
				Name        string
				InputSchema struct {
					AdditionalProperties *bool    `json:"additionalProperties"`
					Required             []string `json:"required"`
				} `json:"inputSchema"`
			}
		}
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatalf("body=%s", w.Body)
	}
	var names []string
	for _, tl := range out.Result.Tools {
		names = append(names, tl.Name)
		if tl.Name != "aggregate" {
			continue
		}
		s := tl.InputSchema
		if s.AdditionalProperties == nil || *s.AdditionalProperties || !reflect.DeepEqual(s.Required, []string{"source", "object", "metrics"}) {
			t.Fatalf("aggregate schema = %+v", s)
		}
	}
	if !reflect.DeepEqual(names, []string{"aggregate", "list_sources", "query"}) {
		t.Fatalf("tools = %v", names)
	}
}

func TestDecodeAggregate(t *testing.T) {
	got, err := decodeAggregate(json.RawMessage(`{"source":"hr","object":"emp","group_by":["dept"],
"metrics":[{"op":"avg","column":"salary"},{"op":"count"}],"order_by":{"key":"avg(salary)","direction":"desc"},"top":10}`))
	if err != nil {
		t.Fatal(err)
	}
	want := FederatedQuery{Targets: []FederatedTarget{{Source: "hr", Object: "emp"}}, Aggregate: &AggregateSpec{
		GroupBy: []string{"dept"}, Metrics: []AggMetric{{Op: "avg", Column: "salary"}, {Op: "count"}},
		OrderBy: &AggOrderBy{Key: "avg(salary)", Desc: true}, Top: 10}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v\nwant %+v", got, want)
	}

	pred, err := decodeAggregate(json.RawMessage(`{"source":"hr","object":"emp","metrics":[{"op":"count"}],
"predicates":{"root":{"op":"FILTER_OP_EQ","field":"id","values":[{"kind":"KIND_INT64","int64Value":"7"}]}}}`))
	if err != nil || reflect.ValueOf(pred.Targets[0].Predicates).IsZero() || pred.Aggregate.Top != 0 || pred.Aggregate.OrderBy != nil {
		t.Fatalf("pred=%+v err=%v", pred, err)
	}

	for _, top := range []string{"0", "100000"} {
		q, err := decodeAggregate(json.RawMessage(`{"source":"a","object":"b","metrics":[{"op":"count"}],"top":` + top + `}`))
		if err != nil || q.Aggregate.Top == 0 && top != "0" {
			t.Fatalf("top %s: q=%+v err=%v", top, q, err)
		}
	}

	refused := map[string]string{
		"fields":         `{"source":"a","object":"b","metrics":[{"op":"count"}],"fields":["x"]}`,
		"tenant":         `{"source":"a","object":"b","metrics":[{"op":"count"}],"tenant":"evil"}`,
		"links":          `{"source":"a","object":"b","metrics":[{"op":"count"}],"links":["l"]}`,
		"empty metrics":  `{"source":"a","object":"b","metrics":[]}`,
		"median":         `{"source":"a","object":"b","metrics":[{"op":"median","column":"x"}]}`,
		"no column":      `{"source":"a","object":"b","metrics":[{"op":"sum"}]}`,
		"negative top":   `{"source":"a","object":"b","metrics":[{"op":"count"}],"top":-1}`,
		"float top":      `{"source":"a","object":"b","metrics":[{"op":"count"}],"top":1.5}`,
		"direction up":   `{"source":"a","object":"b","metrics":[{"op":"count"}],"order_by":{"key":"count(*)","direction":"up"}}`,
		"unknown key":    `{"source":"a","object":"b","metrics":[{"op":"count"}],"order_by":{"key":"sum(x)"}}`,
		"duplicate":      `{"source":"a","object":"b","metrics":[{"op":"count"},{"op":"count"}]}`,
		"no source":      `{"object":"b","metrics":[{"op":"count"}]}`,
		"bad predicates": `{"source":"a","object":"b","metrics":[{"op":"count"}],"predicates":{"root":7}}`,
	}
	mustName := map[string]string{"fields": `"fields"`, "median": `"median"`, "unknown key": `"sum(x)"`, "direction up": `"up"`, "no column": `"sum"`}
	for name, args := range refused {
		_, err := decodeAggregate(json.RawMessage(args))
		if err == nil {
			t.Fatalf("%s: accepted", name)
		}
		text := errText(err)
		if !strings.HasPrefix(text, "INVALID_QUERY") || !strings.Contains(text, mustName[name]) {
			t.Fatalf("%s: %s", name, text)
		}
	}
}

func TestMCPAggregate_ShapesTypedGroups(t *testing.T) {
	fed := &fakeMCPFederator{result: FederatedResult{LineageID: "L", Aggregate: &AggregateResult{
		Groups: []AggGroup{{Keys: []AggValue{{Kind: "string", Text: "eng"}},
			Metrics: []AggValue{{Kind: "decimal", Text: "0.30"}, {Kind: "int", Text: "41"}, {Kind: "int", Text: "9007199254740995"}}}},
		Suppressed: 2, MinGroupSize: 5, Complete: true}}}
	out := callTool(t, fed, "aggregate", `{"source":"hr","object":"emp","group_by":["dept"],
"metrics":[{"op":"sum","column":"amount"},{"op":"count"},{"op":"sum","column":"big"}]}`)
	sc, isErr := result(t, out)
	if isErr {
		t.Fatalf("out=%v", out)
	}
	b, _ := json.Marshal(sc["groups"])
	if string(b) != `[{"count(*)":41,"dept":"eng","sum(amount)":"0.30","sum(big)":"9007199254740995"}]` {
		t.Fatalf("groups=%s", b)
	}
	if sc["suppressed_groups"] != 2.0 || sc["min_group_size"] != 5.0 || sc["complete"] != true || sc["group_count"] != 1.0 ||
		sc["groups_omitted"] != 0.0 || sc["lineage_id"] != "L" {
		t.Fatalf("sc=%v", sc)
	}
	if _, ok := sc["rows"]; ok {
		t.Fatal("aggregate output carries rows")
	}
	if fed.gotQuery.Aggregate == nil || fed.gotPrincipal.Channel != "mcp" {
		t.Fatalf("q=%+v", fed.gotQuery)
	}
	if txt := callText(t, out); txt != "1 groups returned, 2 suppressed, complete=true, lineage_id=L. Groups are in structuredContent." {
		t.Fatalf("text=%q", txt)
	}
}

func TestShapeAggregate_ValueKinds(t *testing.T) {
	spec := AggregateSpec{GroupBy: []string{"k"}, Metrics: []AggMetric{{Op: "min", Column: "f"}, {Op: "max", Column: "f"}, {Op: "min", Column: "b"}, {Op: "min", Column: "t"}}}
	res := FederatedResult{Aggregate: &AggregateResult{Groups: []AggGroup{{Keys: []AggValue{{Kind: "null"}},
		Metrics: []AggValue{{Kind: "float", Text: "1.5"}, {Kind: "float", Text: "NaN"}, {Kind: "bool", Text: "true"}, {Kind: "time", Text: "2026-01-01T00:00:00Z"}}}}}}
	m, err := shapeAggregate(spec, res)
	if err != nil {
		t.Fatal(err)
	}
	g := m["groups"].([]map[string]any)[0]
	if g["k"] != nil || g["min(f)"] != 1.5 || g["max(f)"] != "NaN" || g["min(b)"] != true || g["min(t)"] != "2026-01-01T00:00:00Z" {
		t.Fatalf("g=%v", g)
	}
	if _, err := shapeAggregate(spec, FederatedResult{}); err == nil {
		t.Fatal("nil aggregate result accepted")
	}
	bad := FederatedResult{Aggregate: &AggregateResult{Groups: []AggGroup{{Keys: nil, Metrics: nil}}}}
	if _, err := shapeAggregate(spec, bad); err == nil {
		t.Fatal("misaligned group accepted")
	}
}

func TestMCPAggregate_RedactedColumnError(t *testing.T) {
	fed := &fakeMCPFederator{err: core.New(core.INVALID_QUERY, "aggregate_redacted_column:salary")}
	txt := callText(t, callTool(t, fed, "aggregate", `{"source":"a","object":"b","metrics":[{"op":"sum","column":"salary"}]}`))
	want := `INVALID_QUERY: aggregate over column "salary" refused: masked or hashed columns allow only count; hashed columns also allow count_distinct and group_by.`
	if txt != want {
		t.Fatalf("text=%q", txt)
	}
	fed.err = core.New(core.INVALID_QUERY, "aggregate_redacted_column:sal ary\"; rule r-1")
	if txt := callText(t, callTool(t, fed, "aggregate", `{"source":"a","object":"b","metrics":[{"op":"count"}]}`)); txt != "INVALID_QUERY: malformed or unsupported arguments" {
		t.Fatalf("text=%q", txt)
	}
}

func TestMCPAggregate_NotNumericError(t *testing.T) {
	cases := map[string]string{
		"aggregate_not_numeric:name": `INVALID_QUERY: column "name" is not numeric; sum and avg need numbers.`,
		"aggregate_mixed_kinds:v":    `INVALID_QUERY: column "v" mixes value kinds and cannot be aggregated.`,
	}
	for msg, want := range cases {
		fed := &fakeMCPFederator{err: core.New(core.INVALID_QUERY, msg)}
		if txt := callText(t, callTool(t, fed, "aggregate", `{"source":"a","object":"b","metrics":[{"op":"count"}]}`)); txt != want {
			t.Fatalf("%s: text=%q", msg, txt)
		}
	}
}

func TestMCPAggregate_ApprovalAndDenyMapping(t *testing.T) {
	for _, code := range []core.ErrorCode{core.APPROVAL_REQUIRED, core.PERMISSION_DENIED} {
		err := core.New(code, "rule r-12 caller.role == 'x'")
		fed := &fakeMCPFederator{err: err}
		txt := callText(t, callTool(t, fed, "aggregate", `{"source":"a","object":"b","metrics":[{"op":"count"}]}`))
		if txt != errText(err) || strings.Contains(txt, "r-12") || strings.Contains(txt, "caller.role") {
			t.Fatalf("%s: %q", code, txt)
		}
	}
}

func TestMCPAggregate_ParcelWireRefused(t *testing.T) {
	fed := &fakeMCPFederator{result: FederatedResult{ParcelWire: "W"}}
	txt := callText(t, callTool(t, fed, "aggregate", `{"source":"a","object":"b","metrics":[{"op":"count"}]}`))
	if !strings.HasPrefix(txt, "PERMISSION_DENIED: this read requires the governed parcel workflow") || strings.Contains(txt, "W\"") {
		t.Fatalf("text=%q", txt)
	}
}

func TestMCPAggregate_TooLargeHintsTop(t *testing.T) {
	groups := make([]AggGroup, 2000)
	for i := range groups {
		groups[i] = AggGroup{Keys: []AggValue{{Kind: "string", Text: strings.Repeat("k", 600)}}, Metrics: []AggValue{{Kind: "int", Text: "9"}}}
	}
	want := "RESULT_TOO_LARGE: result too large; set top or use fewer group_by columns."
	for name, fed := range map[string]*fakeMCPFederator{
		"response": {result: FederatedResult{Aggregate: &AggregateResult{Groups: groups, Complete: true}}},
		"engine":   {err: core.New(core.RESULT_TOO_LARGE, "")},
	} {
		txt := callText(t, callTool(t, fed, "aggregate", `{"source":"a","object":"b","group_by":["k"],"metrics":[{"op":"count"}]}`))
		if txt != want {
			t.Fatalf("%s: text=%q", name, txt)
		}
	}
}

func TestToolError_SchemaNotFoundPointsAtListSources(t *testing.T) {
	got := errText(core.New(core.SCHEMA_NOT_FOUND, "no such source hr"))
	if !strings.Contains(got, "list_sources") || strings.Contains(got, "such source") {
		t.Fatalf("refusal = %q", got)
	}
}
