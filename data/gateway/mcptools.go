package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Must stay below the 60s server WriteTimeout and the load balancer idle timeout.
const mcpToolTimeout = 45 * time.Second

const jsonRPCEnvelopeReserve = 16 << 10

// maxEchoedArgLen bounds caller input quoted back in an argument error.
const maxEchoedArgLen = 64

const mcpToolBudget = mcpMaxResponseBytes - jsonRPCEnvelopeReserve

var listSourcesSchema = json.RawMessage(`{"type":"object","additionalProperties":false}`)

const predicateHint = `predicates is a FilterDoc, for example {"root":{"op":"FILTER_OP_EQ","field":"id","values":[{"kind":"KIND_INT64","int64Value":"7"}]}}. ` +
	`leaf ops: FILTER_OP_EQ FILTER_OP_NE FILTER_OP_LT FILTER_OP_LE FILTER_OP_GT FILTER_OP_GE FILTER_OP_IN FILTER_OP_NOT_IN FILTER_OP_BETWEEN FILTER_OP_EXISTS FILTER_OP_REGEX; ` +
	`FILTER_OP_AND, FILTER_OP_OR and FILTER_OP_NOT combine "children" (use the full names). ` +
	`value kinds: KIND_STRING stringValue, KIND_INT64 int64Value (a string), KIND_FLOAT64 doubleValue, KIND_BOOL boolValue.`

var querySchema = func() json.RawMessage {
	hint, _ := json.Marshal(predicateHint)
	return json.RawMessage(strings.Replace(`{"type":"object","additionalProperties":false,"required":["targets"],
"properties":{"targets":{"type":"array","minItems":1,"items":{"type":"object","additionalProperties":false,
"required":["source","object"],"properties":{"source":{"type":"string"},"object":{"type":"string"},
"fields":{"type":"array","items":{"type":"string"}},"predicates":{"type":"object","description":@HINT@}}}},
"links":{"type":"array","items":{"type":"string"}},"limit":{"type":"integer","minimum":1},"cursor":{"type":"string","maxLength":512}}}`, "@HINT@", string(hint), 1))
}()

// Never carries policy text.
type argError string

func (e argError) Error() string { return string(e) }

type mcpQueryArgs struct {
	Targets []federatedTargetReq `json:"targets"`
	Links   []string             `json:"links"`
	Limit   *json.Number         `json:"limit"`
	Cursor  string               `json:"cursor,omitempty"`
}

// Handlers read only req.Params.Arguments; req.Extra.Header carries the raw bearer and is never touched.
func registerTools(s *mcp.Server, c *Core) {
	s.AddTool(&mcp.Tool{Name: "list_sources", InputSchema: listSourcesSchema,
		Description: "List the data sources, tables and columns this agent may read. Tables with access conditions may be omitted."},
		func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			ctx, cancel := toolContext(ctx)
			defer cancel()
			if !emptyArgs(req.Params.Arguments) {
				return toolError(core.New(core.INVALID_QUERY, "")), nil
			}
			catalog, err := c.Catalog(ctx)
			if err != nil {
				return toolError(err), nil
			}
			return toolResult(catalog), nil
		})
	s.AddTool(&mcp.Tool{Name: "query", InputSchema: querySchema,
		Description: "Read rows from governed tables. Every call is policy-checked and may be refused or need operator approval. " +
			"One target, or targets joined by links, returns flat rows. Several targets without links return results: one entry per target, in request order, " +
			"each with its source, object, rows, row_count and missing_requested_fields; rows never mix targets. " +
			"Null values and fields withheld by policy are both omitted from rows; missing_requested_fields lists requested fields absent from every row. " +
			"There is no row cap. A call returns as many rows as fit one response; when more remain, pass next_cursor back as cursor, with identical other arguments, for the next page. A cursor fails if the data changed; restart without it. limit caps the total rows read. " +
			"truncated:true means the engine's 50,000-row-per-table read ceiling (or limit) may have cut the result; it can be true when the result is exactly complete, so add predicates to check. " +
			"Integer and float columns are JSON numbers; integers beyond 2^53 and numeric/decimal columns are strings. " + predicateHint},
		func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			ctx, cancel := toolContext(ctx)
			defer cancel()
			q, page, err := decodeQuery(req.Params.Arguments)
			if err != nil {
				return toolError(err), nil
			}
			res, err := c.FederatedQuery(ctx, q)
			if err != nil {
				return toolError(err), nil
			}
			if res.ParcelWire != "" {
				return refusal(core.PERMISSION_DENIED, "this read requires the governed parcel workflow and cannot be returned here."), nil
			}
			shaped, err := shapeRows(q, res, page)
			if err != nil {
				return toolError(err), nil
			}
			return toolResult(shaped), nil
		})
	registerAggregateTool(s, c)
}

// The SDK does not propagate client disconnects for protocol versions before 2026-07-28.
func toolContext(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(parent, mcpToolTimeout)
	if clientGone := requestDone(parent); clientGone != nil {
		go func() {
			select {
			case <-clientGone:
				cancel()
			case <-ctx.Done():
			}
		}()
	}
	return ctx, cancel
}

func emptyArgs(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) == 0 || bytes.Equal(trimmed, []byte("{}")) || bytes.Equal(trimmed, []byte("null"))
}

// Predicates stay raw JSON so int64 values survive.
func decodeQuery(raw json.RawMessage) (FederatedQuery, pageReq, error) {
	bad := core.New(core.INVALID_QUERY, "")
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	dec.UseNumber()
	var args mcpQueryArgs
	if err := dec.Decode(&args); err != nil {
		return FederatedQuery{}, pageReq{}, unknownFieldError(err, bad)
	}
	if len(args.Targets) == 0 {
		return FederatedQuery{}, pageReq{}, bad
	}
	limit := 0 // the planner treats 0 as the engine's per-leg ceiling
	if args.Limit != nil {
		n, err := args.Limit.Int64()
		if err != nil || n < 1 {
			return FederatedQuery{}, pageReq{}, bad
		}
		limit = int(n)
	}
	targets, err := federatedTargets(args.Targets)
	if err != nil {
		return FederatedQuery{}, pageReq{}, argError("INVALID_QUERY: predicates rejected. " + predicateHint)
	}
	page := pageReq{digest: argsDigest(raw)}
	if args.Cursor != "" {
		cursor, ok := decodeCursor(args.Cursor)
		if !ok {
			return FederatedQuery{}, pageReq{}, bad
		}
		if cursor.ArgsDigest != page.digest {
			return FederatedQuery{}, pageReq{}, argError("INVALID_QUERY: cursor does not match this query")
		}
		page.offset, page.cursorSHA = cursor.Offset, cursor.ContentSHA
	}
	return FederatedQuery{Targets: targets, Links: args.Links, Limit: limit}, page, nil
}

// The key is the caller's own input, bounded and quoted.
func unknownFieldError(err error, fallback error) error {
	const prefix = "json: unknown field "
	msg := err.Error()
	if !strings.HasPrefix(msg, prefix) {
		return fallback
	}
	name, uerr := strconv.Unquote(strings.TrimPrefix(msg, prefix))
	if uerr != nil || len(name) > maxEchoedArgLen {
		return fallback
	}
	return argError(fmt.Sprintf("INVALID_QUERY: unknown field %q", name))
}

func shapeRows(q FederatedQuery, res FederatedResult, page pageReq) (map[string]any, error) {
	if page.cursorSHA != "" && (page.cursorSHA != res.ContentSHA) {
		return nil, argError("INVALID_QUERY: cursor expired; the data changed, restart without cursor")
	}
	offsetPastEnd := page.offset > 0 && page.offset >= len(res.Records)
	if page.offset < 0 || offsetPastEnd {
		return nil, core.New(core.INVALID_QUERY, "")
	}
	flat := len(q.Targets) < 2 || len(q.Links) > 0
	kinds := func(r FederatedRecord) map[string]string {
		if flat {
			return res.Kinds
		}
		return res.OriginKinds[r.Origin]
	}
	recs, next := pageRecords(res.Records, page.offset, kinds)
	out := map[string]any{"row_count": len(recs), "truncated": res.Truncated, "lineage_id": res.LineageID}
	if next >= 0 {
		out["next_cursor"] = encodeCursor(pageCursor{Offset: next, ContentSHA: res.ContentSHA, ArgsDigest: page.digest})
	}
	if flat {
		out["rows"] = typedRows(recs, res.Kinds)
		out["missing_requested_fields"] = missingFields(q, res.JoinedRightSource, fieldMaps(recs))
		return out, nil
	}
	results, err := unionResults(q, recs, res.OriginKinds)
	if err != nil {
		return nil, err
	}
	out["results"] = results
	return out, nil
}

// A row from no requested target fails closed.
func unionResults(q FederatedQuery, recs []FederatedRecord, kinds map[RecordOrigin]map[string]string) ([]map[string]any, error) {
	var order []RecordOrigin
	targets := map[RecordOrigin][]FederatedTarget{}
	for _, t := range q.Targets {
		origin := RecordOrigin{Source: t.Source, Object: t.Object}
		if _, seen := targets[origin]; !seen {
			order = append(order, origin)
		}
		targets[origin] = append(targets[origin], t)
	}
	byOrigin := map[RecordOrigin][]FederatedRecord{}
	for _, r := range recs {
		if _, ok := targets[r.Origin]; !ok {
			return nil, core.New(core.INTERNAL_ERROR, "mcp: union row carries no requested origin")
		}
		byOrigin[r.Origin] = append(byOrigin[r.Origin], r)
	}
	out := make([]map[string]any, len(order))
	for i, origin := range order {
		rows := byOrigin[origin]
		out[i] = map[string]any{"source": origin.Source, "object": origin.Object, "rows": typedRows(rows, kinds[origin]), "row_count": len(rows),
			"missing_requested_fields": missingFields(FederatedQuery{Targets: targets[origin]}, "", fieldMaps(rows))}
	}
	return out, nil
}

func fieldMaps(recs []FederatedRecord) []map[string]string {
	rows := make([]map[string]string, len(recs))
	for i, r := range recs {
		rows[i] = r.Fields
	}
	return rows
}

// missingFields names requested keys absent from every row; an empty result proves nothing.
func missingFields(q FederatedQuery, rightSource string, rows []map[string]string) []string {
	out := []string{}
	if len(rows) == 0 {
		return out
	}
	isRightLeg := func(t FederatedTarget) bool { return rightSource != "" && t.Source == rightSource }
	rightLegs := 0
	for _, t := range q.Targets {
		if isRightLeg(t) {
			rightLegs++
		}
	}
	if rightLegs > 1 { // a same-source join prefixes both legs; keys are ambiguous
		return out
	}
	seen := map[string]bool{}
	for _, t := range q.Targets {
		for _, f := range t.Fields {
			key := f
			if isRightLeg(t) {
				key = t.Source + "__" + f
			}
			if seen[key] {
				continue
			}
			seen[key] = true
			present := false
			for _, r := range rows {
				if _, ok := r[key]; ok {
					present = true
					break
				}
			}
			if !present {
				out = append(out, key)
			}
		}
	}
	sort.Strings(out)
	return out
}

// Escaping the text copy can triple the size, so measure the encoded result.
func toolResult(v any) *mcp.CallToolResult {
	b, err := json.Marshal(v)
	if err != nil {
		return toolError(err)
	}
	res := &mcp.CallToolResult{StructuredContent: json.RawMessage(b), Content: []mcp.Content{&mcp.TextContent{Text: summarize(v)}}}
	if out, err := json.Marshal(res); err != nil || len(out) > mcpToolBudget {
		return toolError(core.New(core.RESULT_TOO_LARGE, ""))
	}
	return res
}

// The rows travel once, in structuredContent.
func summarize(v any) string {
	if u, ok := v.(UnifiedSchema); ok {
		return fmt.Sprintf("%d sources listed. The catalog is in structuredContent.", len(u.Sources))
	}
	m, ok := v.(map[string]any)
	if !ok {
		b, _ := json.Marshal(v)
		return string(b)
	}
	if _, ok := m["groups"]; ok {
		return fmt.Sprintf("%v groups returned, %v suppressed, complete=%v, lineage_id=%v. Groups are in structuredContent.", m["group_count"], m["suppressed_groups"], m["complete"], m["lineage_id"])
	}
	more := ""
	if _, ok := m["next_cursor"]; ok {
		more = " More rows remain; pass next_cursor as cursor."
	}
	return fmt.Sprintf("%v rows returned, truncated=%v, lineage_id=%v.%s Rows are in structuredContent.", m["row_count"], m["truncated"], m["lineage_id"], more)
}

var columnNamePattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

// The federator words hidden and nonexistent columns alike, so echoing the name leaks nothing.
func unknownColumn(ce *core.Error) string {
	if ce == nil {
		return ""
	}
	name, ok := strings.CutPrefix(ce.Message, "unknown_column:")
	if !ok || !columnNamePattern.MatchString(name) {
		return ""
	}
	return name
}

var approvalIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func approvalCaseID(err error) string {
	var ce *core.Error
	if !errors.As(err, &ce) {
		return ""
	}
	id, ok := strings.CutPrefix(ce.Message, "approval required: ")
	if !ok || !approvalIDPattern.MatchString(id) {
		return ""
	}
	return id
}

// The incoming message is never used: it can carry CEL.
func toolError(err error) *mcp.CallToolResult {
	var ae argError
	if errors.As(err, &ae) {
		return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: string(ae)}}}
	}
	code, msg := core.INTERNAL_ERROR, "request failed"
	var ce *core.Error
	if errors.As(err, &ce) {
		code = ce.Code
	}
	switch code {
	case core.INVALID_QUERY:
		msg = "malformed or unsupported arguments"
		if col := unknownColumn(ce); col != "" {
			msg = fmt.Sprintf("unknown column %q (absent or not visible to this agent)", col)
		} else if t := aggregateRefusal(ce); t != "" {
			msg = t
		}
	case core.SCHEMA_NOT_FOUND:
		msg = "unknown source or object, or not visible to this agent; call list_sources for the names you may use."
	case core.APPROVAL_REQUIRED:
		msg = "approval_required: an operator must approve this read. Until a human approves, do not retry; after approval, repeat this exact call with identical arguments."
		if id := approvalCaseID(err); id != "" {
			msg += " Approval case id: " + id + "."
		}
	case core.APPROVAL_REJECTED, core.PERMISSION_DENIED, core.LLM_QUERY_DENIED, core.RESIDENCY_VIOLATION, core.QUARANTINED:
		msg = "denied by policy. Do not retry the same request."
	case core.RATE_LIMITED, core.ADAPTER_BUDGET_EXCEEDED:
		msg = "rate limited; wait before retrying."
	case core.SOURCE_UNAVAILABLE:
		msg = "source temporarily unavailable; retry later."
	case core.RESULT_TOO_LARGE:
		msg = "result too large; request fewer rows or fields."
	case core.INTERNAL_ERROR:
		slog.Error("mcp: tool call failed", "err", err) // the agent sees fixed text; the operator needs the cause
	}
	return refusal(code, msg)
}

func refusal(code core.ErrorCode, msg string) *mcp.CallToolResult {
	return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: code.String() + ": " + msg}}}
}
