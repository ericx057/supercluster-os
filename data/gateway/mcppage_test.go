package gateway

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

const pageArgs = `{"targets":[{"source":"a","object":"b","fields":["id","pad"]}]}`

func pageRecs(n, pad int) []FederatedRecord {
	recs := make([]FederatedRecord, n)
	p := strings.Repeat("x", pad)
	for i := range recs {
		recs[i] = FederatedRecord{Fields: map[string]string{"id": fmt.Sprint(i + 1), "pad": p}}
	}
	return recs
}

func rowsOf(sc map[string]any) []any { r, _ := sc["rows"].([]any); return r }

func TestMCPQuery_NoRowCap(t *testing.T) {
	fed := &fakeMCPFederator{result: FederatedResult{Records: pageRecs(2000, 0), ContentSHA: "s1"}}
	sc, isErr := result(t, callTool(t, fed, "query", pageArgs))
	if isErr || len(rowsOf(sc)) != 2000 || sc["row_count"] != 2000.0 || sc["next_cursor"] != nil {
		t.Fatalf("isErr=%v rows=%d cursor=%v", isErr, len(rowsOf(sc)), sc["next_cursor"])
	}
}

func TestMCPQuery_LimitPassesThrough(t *testing.T) {
	for args, want := range map[string]int{
		`{"targets":[{"source":"a","object":"b"}],"limit":20}`:    20,
		`{"targets":[{"source":"a","object":"b"}],"limit":40000}`: 40000,
		`{"targets":[{"source":"a","object":"b"}]}`:               0,
	} {
		fed := &fakeMCPFederator{}
		callTool(t, fed, "query", args)
		if fed.gotQuery.Limit != want {
			t.Fatalf("%s: limit=%d want %d", args, fed.gotQuery.Limit, want)
		}
	}
}

func TestMCPQuery_PagesCoverEveryRowOnce(t *testing.T) {
	fed := &fakeMCPFederator{result: FederatedResult{Records: pageRecs(1200, 2048), ContentSHA: "s1"}}
	seen := map[string]bool{}
	cursor, pages := "", 0
	for {
		args := pageArgs
		if cursor != "" {
			args = strings.TrimSuffix(pageArgs, "}") + fmt.Sprintf(`,"cursor":%q}`, cursor)
		}
		sc, isErr := result(t, callTool(t, fed, "query", args))
		if isErr {
			t.Fatalf("page %d errored: %v", pages, sc)
		}
		pages++
		for _, r := range rowsOf(sc) {
			id := r.(map[string]any)["id"].(string)
			if seen[id] {
				t.Fatalf("duplicate %s", id)
			}
			seen[id] = true
		}
		next, _ := sc["next_cursor"].(string)
		if next == "" {
			break
		}
		cursor = next
	}
	if pages < 2 || len(seen) != 1200 {
		t.Fatalf("pages=%d rows=%d", pages, len(seen))
	}
}

func TestMCPQuery_PageIsByteAware(t *testing.T) {
	fed := &fakeMCPFederator{result: FederatedResult{Records: pageRecs(500, 4096), ContentSHA: "s1"}}
	w := post(newTestMCPWith(t, fed), fmt.Sprintf(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"query","arguments":%s}}`, pageArgs), nil)
	if w.Body.Len() > mcpMaxResponseBytes || strings.Contains(w.Body.String(), "RESULT_TOO_LARGE") {
		t.Fatalf("len=%d", w.Body.Len())
	}
	var out map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	sc, isErr := result(t, out)
	if isErr || sc["row_count"].(float64) >= 500 || sc["next_cursor"] == nil {
		t.Fatalf("isErr=%v count=%v cursor=%v", isErr, sc["row_count"], sc["next_cursor"])
	}
}

func TestMCPQuery_SingleOversizedRowStillRefused(t *testing.T) {
	fed := &fakeMCPFederator{result: FederatedResult{Records: pageRecs(1, 2<<20), ContentSHA: "s1"}}
	out := callTool(t, fed, "query", pageArgs)
	b, _ := json.Marshal(out)
	if _, isErr := result(t, out); !isErr || !strings.Contains(string(b), "RESULT_TOO_LARGE") {
		t.Fatal(string(b))
	}
}

func firstCursor(t *testing.T, fed *fakeMCPFederator, args string) string {
	t.Helper()
	sc, _ := result(t, callTool(t, fed, "query", args))
	c, _ := sc["next_cursor"].(string)
	if c == "" {
		t.Fatalf("no cursor: %v", sc["row_count"])
	}
	return c
}

func errTextOf(t *testing.T, out map[string]any) string {
	t.Helper()
	if _, isErr := result(t, out); !isErr {
		t.Fatal("want isError")
	}
	b, _ := json.Marshal(out)
	return string(b)
}

func TestMCPQuery_StaleCursorRefused(t *testing.T) {
	fed := &fakeMCPFederator{result: FederatedResult{Records: pageRecs(1200, 2048), ContentSHA: "s1"}}
	c := firstCursor(t, fed, pageArgs)
	fed.result.ContentSHA = "s2"
	s := errTextOf(t, callTool(t, fed, "query", strings.TrimSuffix(pageArgs, "}")+fmt.Sprintf(`,"cursor":%q}`, c)))
	if !strings.Contains(s, "INVALID_QUERY: cursor expired; the data changed, restart without cursor") {
		t.Fatal(s)
	}
}

func TestMCPQuery_CursorBoundToArguments(t *testing.T) {
	fed := &fakeMCPFederator{result: FederatedResult{Records: pageRecs(1200, 2048), ContentSHA: "s1"}}
	c := firstCursor(t, fed, pageArgs)
	other := `{"targets":[{"source":"a","object":"other","fields":["id","pad"]}],"cursor":` + fmt.Sprintf("%q", c) + `}`
	if s := errTextOf(t, callTool(t, fed, "query", other)); !strings.Contains(s, "INVALID_QUERY: cursor does not match this query") {
		t.Fatal(s)
	}
	reordered := fmt.Sprintf(`{ "cursor": %q,
	  "targets":[{"fields":["id","pad"],"object":"b","source":"a"}] }`, c)
	if sc, isErr := result(t, callTool(t, fed, "query", reordered)); isErr || sc["row_count"] == nil {
		t.Fatalf("reordered args refused: %v", sc)
	}
}

func TestMCPQuery_BadCursor(t *testing.T) {
	enc := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	fed := &fakeMCPFederator{result: FederatedResult{Records: pageRecs(3, 0), ContentSHA: "s1"}}
	dg := argsDigest(json.RawMessage(pageArgs))
	for name, c := range map[string]string{
		"not base64": "%%%",
		"not json":   enc("not json"),
		"negative":   enc(fmt.Sprintf(`{"o":-1,"s":"s1","a":%q}`, dg)),
		"beyond":     enc(fmt.Sprintf(`{"o":99,"s":"s1","a":%q}`, dg)),
	} {
		s := errTextOf(t, callTool(t, fed, "query", strings.TrimSuffix(pageArgs, "}")+fmt.Sprintf(`,"cursor":%q}`, c)))
		if !strings.Contains(s, "INVALID_QUERY: malformed or unsupported arguments") {
			t.Fatalf("%s: %s", name, s)
		}
	}
}

func TestMCPQuery_TruncatedOnEveryPage(t *testing.T) {
	fed := &fakeMCPFederator{result: FederatedResult{Records: pageRecs(1200, 2048), ContentSHA: "s1", Truncated: true}}
	c := firstCursor(t, fed, pageArgs)
	for _, args := range []string{pageArgs, strings.TrimSuffix(pageArgs, "}") + fmt.Sprintf(`,"cursor":%q}`, c)} {
		if sc, _ := result(t, callTool(t, fed, "query", args)); sc["truncated"] != true {
			t.Fatalf("truncated=%v", sc["truncated"])
		}
	}
}

func TestMCPQuery_UnionPageGroupsPerTarget(t *testing.T) {
	oa, ob := RecordOrigin{Source: "a", Object: "x"}, RecordOrigin{Source: "b", Object: "y"}
	var recs []FederatedRecord
	for i := 0; i < 600; i++ {
		recs = append(recs, FederatedRecord{Origin: oa, Fields: map[string]string{"id": fmt.Sprint(i), "pad": strings.Repeat("x", 2048)}})
	}
	for i := 0; i < 600; i++ {
		recs = append(recs, FederatedRecord{Origin: ob, Fields: map[string]string{"id": fmt.Sprint(i), "pad": strings.Repeat("x", 2048)}})
	}
	fed := &fakeMCPFederator{result: FederatedResult{Records: recs, ContentSHA: "s1"}}
	args := `{"targets":[{"source":"a","object":"x"},{"source":"b","object":"y"}]}`
	cursor := firstCursor(t, fed, args)
	sc, isErr := result(t, callTool(t, fed, "query", strings.TrimSuffix(args, "}")+fmt.Sprintf(`,"cursor":%q}`, cursor)))
	res, _ := sc["results"].([]any)
	if isErr || len(res) != 2 {
		t.Fatalf("isErr=%v results=%v", isErr, sc)
	}
	total := 0.0
	for i, want := range []string{"a", "b"} {
		g := res[i].(map[string]any)
		if g["source"] != want {
			t.Fatalf("order: %v", g["source"])
		}
		total += g["row_count"].(float64)
	}
	if total != sc["row_count"].(float64) {
		t.Fatalf("sum=%v row_count=%v", total, sc["row_count"])
	}
}
