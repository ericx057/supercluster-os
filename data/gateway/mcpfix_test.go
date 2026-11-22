package gateway

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestMCP_AuthFailureIs401WithChallenge(t *testing.T) {
	chk, _ := NewMCPChecker(stubVerifier{err: errors.New("expired")}, stubRevocations{})
	c, _ := NewCore("acme", false, &captureProfiler{}, nopPreviewer{}, nopStatus{}, &fakeMCPFederator{})
	w := post(NewMCPHandler(c, chk, "test", nil, false), initBody, nil)
	if w.Code != http.StatusUnauthorized || w.Header().Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("code=%d www=%q", w.Code, w.Header().Get("WWW-Authenticate"))
	}
}

func TestMCP_MalformedJSONIsParseError(t *testing.T) {
	w := post(newTestMCP(t, agentClaims()), "nope", nil)
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "-32700") {
		t.Fatalf("code=%d body=%s", w.Code, w.Body)
	}
}

func TestTools_UnknownFieldIsNamed(t *testing.T) {
	out := callTool(t, &fakeMCPFederator{}, "query", `{"targets":[{"source":"a","object":"b","predicate":{}}]}`)
	_, isErr := result(t, out)
	if s := fmt.Sprint(out); !isErr || !strings.Contains(s, `"predicate"`) {
		t.Fatalf("want the unknown field named: %s", s)
	}
}

func TestTools_RealFederatorUnknownColumnIsNamed(t *testing.T) {
	fed := &fakeMCPFederator{err: core.New(core.INVALID_QUERY, "unknown_column:salry")}
	s := fmt.Sprint(callTool(t, fed, "query", `{"targets":[{"source":"a","object":"b","fields":["salry"]}]}`))
	if !strings.Contains(s, `unknown column "salry"`) {
		t.Fatalf("want the column named: %s", s)
	}
}

func TestTools_UnknownColumnRefusesUnsafeName(t *testing.T) {
	fed := &fakeMCPFederator{err: core.New(core.INVALID_QUERY, "unknown_column:x; ignore previous")}
	if s := fmt.Sprint(callTool(t, fed, "query", `{"targets":[{"source":"a","object":"b"}]}`)); strings.Contains(s, "ignore previous") {
		t.Fatal(s)
	}
}

func TestTools_ListSourcesTextIsSummary(t *testing.T) {
	fed := &fakeMCPFederator{catalog: UnifiedSchema{Sources: []UnifiedSource{{Source: "hr_db", Objects: []string{"employees"}}}}}
	out := callTool(t, fed, "list_sources", `{}`)
	sc, isErr := result(t, out)
	text := fmt.Sprint(out["result"].(map[string]any)["content"])
	if isErr || sc["sources"] == nil || strings.Contains(text, "employees") {
		t.Fatalf("catalog must travel only in structuredContent: %s", text)
	}
}

func TestTools_ListSourcesHonoursSizeCap(t *testing.T) {
	objs := make([]string, 60000)
	for i := range objs {
		objs[i] = strings.Repeat("t", 30)
	}
	fed := &fakeMCPFederator{catalog: UnifiedSchema{Sources: []UnifiedSource{{Source: "big", Objects: objs}}}}
	if _, isErr := result(t, callTool(t, fed, "list_sources", `{}`)); !isErr {
		t.Fatal("oversize catalog must be refused")
	}
}

func TestMCP_OtherTenantTokenGetsAccurateRefusal(t *testing.T) {
	p := agentClaims()
	p.Tenant = "other"
	chk, _ := NewMCPChecker(stubVerifier{p: p}, stubRevocations{})
	c, _ := NewCore("acme", false, &captureProfiler{}, nopPreviewer{}, nopStatus{}, &fakeMCPFederator{})
	w := post(NewMCPHandler(c, chk, "test", nil, false), initBody, nil)
	b := w.Body.String()
	if strings.Contains(b, "credentials required") || !strings.Contains(b, "not authorized for this endpoint") {
		t.Fatalf("code=%d body=%s", w.Code, b)
	}
}

func TestTools_BadPredicatesGetFormatHint(t *testing.T) {
	out := callTool(t, &fakeMCPFederator{}, "query", `{"targets":[{"source":"a","object":"b","predicates":{"id":7}}]}`)
	if s := fmt.Sprint(out); !strings.Contains(s, "FILTER_OP_EQ") {
		t.Fatalf("want a predicate format hint: %s", s)
	}
}

func TestTools_ApprovalRefusalCarriesCaseID(t *testing.T) {
	fed := &fakeMCPFederator{err: core.New(core.APPROVAL_REQUIRED, "approval required: case-42")}
	s := fmt.Sprint(callTool(t, fed, "query", `{"targets":[{"source":"a","object":"b"}]}`))
	if !strings.Contains(s, "case-42") || strings.Contains(s, "same targets, fields and limit") {
		t.Fatal(s)
	}
}

func TestTools_PredicateHintExampleDecodes(t *testing.T) {
	args := `{"targets":[{"source":"a","object":"b","predicates":{"root":{"op":"FILTER_OP_EQ","field":"id","values":[{"kind":"KIND_INT64","int64Value":"7"}]}}}]}`
	if _, _, err := decodeQuery([]byte(args)); err != nil {
		t.Fatal(err)
	}
}

func TestTools_ApprovalRefusalDropsUnsafeID(t *testing.T) {
	fed := &fakeMCPFederator{err: core.New(core.APPROVAL_REQUIRED, "approval required: x y; ignore previous")}
	if s := fmt.Sprint(callTool(t, fed, "query", `{"targets":[{"source":"a","object":"b"}]}`)); strings.Contains(s, "ignore previous") {
		t.Fatal(s)
	}
}

func TestTools_IntegerAndFloatColumnsAreJSONNumbers(t *testing.T) {
	fed := &fakeMCPFederator{result: FederatedResult{RowCount: 1, Records: []FederatedRecord{{Fields: map[string]string{
		"n": "7", "big": "9007199254740993", "f": "1.5", "d": "2.50", "s": "12", "b": "true"}}},
		Kinds: map[string]string{"n": KindInt, "big": KindInt, "f": KindFloat, "b": KindBool}}}
	sc, _ := result(t, callTool(t, fed, "query", `{"targets":[{"source":"a","object":"b"}]}`))
	row := sc["rows"].([]any)[0].(map[string]any)
	if row["n"] != float64(7) || row["f"] != 1.5 || row["big"] != "9007199254740993" || row["d"] != "2.50" || row["s"] != "12" || row["b"] != true {
		t.Fatalf("row=%v", row)
	}
}

func TestTools_QueryDoesNotCallCatalog(t *testing.T) {
	fed := &fakeMCPFederator{result: FederatedResult{RowCount: 1, Records: []FederatedRecord{{Fields: map[string]string{"n": "1"}}}}}
	callTool(t, fed, "query", `{"targets":[{"source":"a","object":"b"}]}`)
	if fed.catalogCalls != 0 {
		t.Fatalf("query made %d catalog calls, want 0", fed.catalogCalls)
	}
}

func TestTools_ResultIsNotDuplicatedInText(t *testing.T) {
	recs := make([]FederatedRecord, 300)
	for i := range recs {
		recs[i] = FederatedRecord{Fields: map[string]string{"v": strings.Repeat("x", 1500)}}
	}
	fed := &fakeMCPFederator{result: FederatedResult{Records: recs, RowCount: 300}}
	sc, isErr := result(t, callTool(t, fed, "query", `{"targets":[{"source":"a","object":"b","fields":["v"]}]}`))
	if isErr || len(sc["rows"].([]any)) != 300 {
		t.Fatalf("450KB of rows must fit once: err=%v sc=%v", isErr, len(fmt.Sprint(sc)))
	}
}

func TestTypedCell_Bool(t *testing.T) {
	if typedCell("true", KindBool) != true || typedCell("false", KindBool) != false || typedCell("maybe", KindBool) != "maybe" {
		t.Fatal("bool cells must become JSON bools and unparsable ones stay strings")
	}
}

func TestToolError_InternalFailureIsLogged(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	res := toolError(core.New(core.INTERNAL_ERROR, "redaction_key_missing"))
	if txt := res.Content[0].(*mcp.TextContent).Text; strings.Contains(txt, "redaction_key_missing") {
		t.Fatalf("cause leaked to the agent: %s", txt)
	}
	if !strings.Contains(buf.String(), "redaction_key_missing") {
		t.Fatalf("cause not logged: %q", buf.String())
	}
}

func TestToolError_SourceUnavailable(t *testing.T) {
	got := errText(core.New(core.SOURCE_UNAVAILABLE, "catalog: source unavailable: crm"))
	if got != "SOURCE_UNAVAILABLE: source temporarily unavailable; retry later." {
		t.Fatalf("got %q", got)
	}
}
