// Package govquery composes a governed read: policy gate, stream drain, result
// redaction, one lineage link and one audit envelope. Every step fails closed.
package govquery

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
	"github.com/ericx057/supercluster-dataplane/data/connector/ingest"
	"github.com/ericx057/supercluster-dataplane/data/lineage"
	"github.com/ericx057/supercluster-dataplane/data/policy"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

type auditSink interface {
	Append(ctx context.Context, env audit.Envelope) error
}

type Inputs struct {
	Gate     *policy.Gate
	Op       policy.Operation
	Caller   policy.Caller
	Adapter  core.Adapter
	Conn     core.Connection
	Query    core.Query
	Pipeline *result.Pipeline
	Meta     result.PolicyMeta
	Lineage  ingest.LinkEmitter
	Audit    auditSink
	Tenant   string
	Source   string
	MaxRows  int
}

func GovernedRead(ctx context.Context, in Inputs) (result.Processed, error) {
	if in.Gate == nil {
		return result.Processed{}, core.New(core.INTERNAL_ERROR, "govquery_no_gate")
	}
	if in.Adapter == nil {
		return result.Processed{}, core.New(core.INTERNAL_ERROR, "govquery_no_adapter")
	}
	res := in.Gate.Check(ctx, policy.AdapterRequest{Op: in.Op, Caller: in.Caller})
	if !res.Allow {
		if res.Err != nil {
			return result.Processed{}, res.Err
		}
		return result.Processed{}, core.New(core.PERMISSION_DENIED, "govquery_denied")
	}

	rows, base, err := drainRows(ctx, in.Adapter, in.Conn, in.Query, in.MaxRows)
	if err != nil {
		return result.Processed{}, err
	}

	if in.Pipeline == nil {
		return result.Processed{}, core.New(core.INTERNAL_ERROR, "govquery_no_pipeline")
	}
	out, err := in.Pipeline.Process(ctx, rows, in.Meta, base)
	if err != nil {
		return result.Processed{}, err
	}

	linkID, err := emitLineage(ctx, in)
	if err != nil {
		return result.Processed{}, err
	}

	if err := emitAudit(ctx, in, res.Decision, linkID, out); err != nil {
		return result.Processed{}, err
	}
	return out, nil
}

// Row-count cap only; per-row bytes are bounded later by the pipeline's limiter.
const maxRowsCeiling = 50000

func drainRows(ctx context.Context, adapter core.Adapter, conn core.Connection, q core.Query, maxRows int) ([]result.Row, core.Result, error) {
	if maxRows <= 0 || maxRows > maxRowsCeiling {
		maxRows = maxRowsCeiling
	}
	stream, err := adapter.Stream(ctx, conn, q)
	if err != nil {
		return nil, core.Result{}, asCoreError(err)
	}
	defer func() { _ = stream.Close() }()

	reader, ok := stream.(core.RowReader)
	if !ok {
		return nil, core.Result{}, core.New(core.FEATURE_DISABLED, "adapter_no_rowreader")
	}

	var (
		out  []result.Row
		cols []string
	)
	for stream.Next(ctx) {
		if len(out) >= maxRows {
			return nil, core.Result{}, core.New(core.RESULT_TOO_LARGE, "govquery_exceeds_max")
		}
		if cols == nil {
			cols = reader.Columns()
		}
		out = append(out, toRow(cols, reader.Row()))
	}
	if err := stream.Err(); err != nil {
		return nil, core.Result{}, asCoreError(err)
	}
	return out, core.Result{RowCount: int64(len(out))}, nil
}

func toRow(cols []string, vals []any) result.Row {
	columns := make([]result.Column, len(vals))
	for i, v := range vals {
		name := ""
		if i < len(cols) {
			name = cols[i]
		}
		columns[i] = result.Column{Name: name, Kind: kindOf(v), Value: valueOf(v)}
	}
	return result.Row{Columns: columns}
}

func kindOf(v any) result.ColumnKind {
	switch v.(type) {
	case nil:
		return result.KindNull
	case string:
		return result.KindString
	case int64:
		return result.KindInt64
	case float64:
		return result.KindFloat64
	case bool:
		return result.KindBool
	case []byte:
		return result.KindBytes
	case time.Time:
		return result.KindTime
	default:
		return result.KindString
	}
}

func valueOf(v any) result.Value {
	switch t := v.(type) {
	case nil:
		return result.Value{IsNull: true}
	case string:
		return result.Value{StringVal: t}
	case int64:
		return result.Value{Int64Val: t}
	case float64:
		return result.Value{Float64Val: t}
	case bool:
		return result.Value{BoolVal: t}
	case []byte:
		return result.Value{BytesVal: append([]byte(nil), t...)}
	case time.Time:
		return result.Value{TimeVal: t}
	default:
		return result.Value{StringVal: fmt.Sprintf("%v", t)}
	}
}

func emitLineage(ctx context.Context, in Inputs) (string, error) {
	linkID, err := lineage.NewResultID()
	if err != nil {
		return "", err
	}
	mutationResultID, err := lineage.NewResultID()
	if err != nil {
		return "", err
	}
	derivedFrom, err := lineage.NewResultID()
	if err != nil {
		return "", err
	}
	rec, err := lineage.BuildLinkRecord(lineage.LinkInput{
		LinkID:           string(linkID),
		Tenant:           in.Tenant,
		MutationResultID: mutationResultID,
		DerivedFrom:      []lineage.ResultID{derivedFrom},
		Source:           in.Source,
		Operation:        "SELECT",
		Target:           in.Query.Target,
		Timestamp:        time.Now().UTC(),
	})
	if err != nil {
		return "", err
	}
	if err := in.Lineage.Emit(ctx, rec); err != nil {
		return "", err
	}
	return string(linkID), nil
}

// The payload carries ids and the redacted content hash, never row values. It names
// role+version rather than a rule id because sanitised decisions never reveal the rule.
func emitAudit(ctx context.Context, in Inputs, decision policy.Decision, linkID string, out result.Processed) error {
	payload := out.Result.ContentSHA256 +
		" source=" + in.Source +
		" target=" + in.Query.Target +
		" lineage=" + linkID
	payload += " role=" + in.Caller.Role + " version=" + decision.PolicyVersion
	return in.Audit.Append(ctx, audit.Envelope{
		Topic:       audit.TopicDataResult,
		Tenant:      in.Tenant,
		Payload:     []byte(payload),
		Timestamp:   time.Now().UTC(),
		AgentID:     in.Caller.AgentID,
		OwnerUserID: in.Caller.Owner,
	})
}

func asCoreError(err error) error {
	var ce *core.Error
	if errors.As(err, &ce) {
		return ce
	}
	return core.New(core.INTERNAL_ERROR, "govquery_stream_failed")
}
