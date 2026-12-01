package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const aggregateDescription = "Compute governed group totals over one table without returning rows. Every call is policy-checked and may be refused or need operator approval. " +
	"metrics: op is count, count_distinct, sum, avg, min or max; count without column counts rows. " +
	`Output keys are group_by columns and metric labels such as "avg(salary)" or "count(*)". ` +
	"Groups with fewer than min_group_size rows are dropped; suppressed_groups counts them. " +
	"complete:false means the table exceeded the scan ceiling and the totals cover only part of it; add predicates. " +
	"Masked columns cannot be used (only count(*)); hashed columns allow count, count_distinct and group_by. " +
	"Decimal and very large integer results are strings. " + predicateHint

const aggregateTooLarge = "result too large; set top or use fewer group_by columns."

var aggregateSchema = func() json.RawMessage {
	hint, _ := json.Marshal(predicateHint)
	return json.RawMessage(strings.Replace(`{"type":"object","additionalProperties":false,"required":["source","object","metrics"],
"properties":{"source":{"type":"string"},"object":{"type":"string"},"predicates":{"type":"object","description":@HINT@},
"group_by":{"type":"array","items":{"type":"string"}},
"metrics":{"type":"array","minItems":1,"items":{"type":"object","additionalProperties":false,"required":["op"],
"properties":{"op":{"type":"string","enum":["count","count_distinct","sum","avg","min","max"]},"column":{"type":"string"}}}},
"order_by":{"type":"object","additionalProperties":false,"required":["key"],
"properties":{"key":{"type":"string"},"direction":{"type":"string","enum":["asc","desc"]}}},
"top":{"type":"integer","minimum":0}}}`, "@HINT@", string(hint), 1))
}()

type mcpAggregateArgs struct {
	Source     string          `json:"source"`
	Object     string          `json:"object"`
	Predicates json.RawMessage `json:"predicates"`
	GroupBy    []string        `json:"group_by"`
	Metrics    []struct {
		Op     string `json:"op"`
		Column string `json:"column"`
	} `json:"metrics"`
	OrderBy *struct {
		Key       string `json:"key"`
		Direction string `json:"direction"`
	} `json:"order_by"`
	Top *json.Number `json:"top"`
}

var aggregateOps = map[string]bool{"count": true, "count_distinct": true, "sum": true, "avg": true, "min": true, "max": true}

func registerAggregateTool(s *mcp.Server, c *Core) {
	s.AddTool(&mcp.Tool{Name: "aggregate", InputSchema: aggregateSchema, Description: aggregateDescription},
		func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			ctx, cancel := toolContext(ctx)
			defer cancel()
			q, err := decodeAggregate(req.Params.Arguments)
			if err != nil {
				return toolError(err), nil
			}
			res, err := c.FederatedQuery(ctx, q)
			if err != nil {
				return aggregateError(err), nil
			}
			if res.ParcelWire != "" {
				return refusal(core.PERMISSION_DENIED, "this read requires the governed parcel workflow and cannot be returned here."), nil
			}
			shaped, err := shapeAggregate(*q.Aggregate, res)
			if err != nil {
				return toolError(err), nil
			}
			// An all-scalar map cannot fail to marshal, so toolResult errors here only on size.
			if out := toolResult(shaped); !out.IsError {
				return out, nil
			}
			return refusal(core.RESULT_TOO_LARGE, aggregateTooLarge), nil
		})
}

func aggregateError(err error) *mcp.CallToolResult {
	var ce *core.Error
	if errors.As(err, &ce) && ce.Code == core.RESULT_TOO_LARGE {
		return refusal(core.RESULT_TOO_LARGE, aggregateTooLarge)
	}
	return toolError(err)
}

func quotedArg(format, v string) error {
	if len(v) > maxEchoedArgLen {
		return core.New(core.INVALID_QUERY, "")
	}
	return argError("INVALID_QUERY: " + fmt.Sprintf(format, v))
}

// The federator re-validates the spec.
func decodeAggregate(raw json.RawMessage) (FederatedQuery, error) {
	bad := core.New(core.INVALID_QUERY, "")
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	dec.UseNumber()
	var args mcpAggregateArgs
	if err := dec.Decode(&args); err != nil {
		return FederatedQuery{}, unknownFieldError(err, bad)
	}
	if args.Source == "" || args.Object == "" {
		return FederatedQuery{}, bad
	}
	if len(args.Metrics) == 0 {
		return FederatedQuery{}, argError("INVALID_QUERY: metrics needs at least one entry")
	}
	spec := AggregateSpec{GroupBy: args.GroupBy, Metrics: make([]AggMetric, len(args.Metrics))}
	outputKeys := map[string]bool{}
	for _, column := range args.GroupBy {
		if column == "" {
			return FederatedQuery{}, argError("INVALID_QUERY: group_by column must be non-empty")
		}
		if outputKeys[column] {
			return FederatedQuery{}, quotedArg("duplicate output key %q", column)
		}
		outputKeys[column] = true
	}
	for i, m := range args.Metrics {
		if !aggregateOps[m.Op] {
			return FederatedQuery{}, quotedArg("unknown metric op %q", m.Op)
		}
		if m.Op != "count" && m.Column == "" {
			return FederatedQuery{}, quotedArg("metric op %q needs a column", m.Op)
		}
		spec.Metrics[i] = AggMetric{Op: m.Op, Column: m.Column}
		label := spec.Metrics[i].Label()
		if outputKeys[label] {
			return FederatedQuery{}, quotedArg("duplicate output key %q", label)
		}
		outputKeys[label] = true
	}
	if order := args.OrderBy; order != nil {
		validDirection := order.Direction == "" || order.Direction == "asc" || order.Direction == "desc"
		if !validDirection {
			return FederatedQuery{}, quotedArg("order_by.direction %q is not asc or desc", order.Direction)
		}
		if !outputKeys[order.Key] {
			return FederatedQuery{}, quotedArg("order_by.key %q is not a group_by column or metric label", order.Key)
		}
		spec.OrderBy = &AggOrderBy{Key: order.Key, Desc: order.Direction == "desc"}
	}
	if args.Top != nil {
		n, err := args.Top.Int64()
		if err != nil || n < 0 {
			return FederatedQuery{}, argError("INVALID_QUERY: top must be 0 (all groups) or a positive integer")
		}
		spec.Top = int(n)
	}
	targets, err := federatedTargets([]federatedTargetReq{{Source: args.Source, Object: args.Object, Predicates: args.Predicates}})
	if err != nil {
		return FederatedQuery{}, argError("INVALID_QUERY: predicates rejected. " + predicateHint)
	}
	return FederatedQuery{Targets: targets, Aggregate: &spec}, nil
}

// A misaligned group fails closed.
func shapeAggregate(spec AggregateSpec, res FederatedResult) (map[string]any, error) {
	agg := res.Aggregate
	if agg == nil {
		return nil, core.New(core.INTERNAL_ERROR, "mcp: aggregate query returned no aggregate result")
	}
	groups := make([]map[string]any, len(agg.Groups))
	for i, g := range agg.Groups {
		if len(g.Keys) != len(spec.GroupBy) || len(g.Metrics) != len(spec.Metrics) {
			return nil, core.New(core.INTERNAL_ERROR, "mcp: aggregate group does not match the spec")
		}
		row := make(map[string]any, len(g.Keys)+len(g.Metrics))
		for j, k := range g.Keys {
			row[spec.GroupBy[j]] = aggValue(k)
		}
		for j, m := range g.Metrics {
			row[spec.Metrics[j].Label()] = aggValue(m)
		}
		groups[i] = row
	}
	return map[string]any{"groups": groups, "group_count": len(groups), "suppressed_groups": agg.Suppressed,
		"groups_omitted": agg.Omitted, "min_group_size": agg.MinGroupSize, "complete": agg.Complete,
		"lineage_id": res.LineageID}, nil
}

// aggValue types int, float and bool like row cells; decimal, time, string and out-of-range numbers stay strings.
func aggValue(v AggValue) any {
	switch v.Kind {
	case "null":
		return nil
	case KindInt:
		return typedCell(v.Text, KindInt)
	case KindFloat:
		return typedCell(v.Text, KindFloat)
	case KindBool:
		return typedCell(v.Text, KindBool)
	}
	return v.Text
}

// Echoes only a safe column name.
func aggregateRefusal(ce *core.Error) string {
	if ce == nil {
		return ""
	}
	texts := map[string]string{
		"aggregate_redacted_column:": "aggregate over column %q refused: masked or hashed columns allow only count; hashed columns also allow count_distinct and group_by.",
		"aggregate_not_numeric:":     "column %q is not numeric; sum and avg need numbers.",
		"aggregate_mixed_kinds:":     "column %q mixes value kinds and cannot be aggregated.",
	}
	for prefix, text := range texts {
		if column, ok := strings.CutPrefix(ce.Message, prefix); ok && columnNamePattern.MatchString(column) {
			return fmt.Sprintf(text, column)
		}
	}
	return ""
}
