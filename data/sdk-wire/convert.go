package sdkwire

import (
	"errors"
	"fmt"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Flood guard for untrusted peers; mirrors lineage.MaxDerivedFromPerLink without the import cycle.
const maxDerivedFromPerLink = 1024

var ErrTooManyDerivedFrom = errors.New("sdkwire: derived_from list exceeds cap")

func QueryToProto(q core.Query) (*Query, error) {
	filter, err := FilterDocToProto(q.Filter)
	if err != nil {
		return nil, fmt.Errorf("sdkwire: query.filter: %w", err)
	}
	out := &Query{
		Source:      q.Source,
		Operation:   queryOperationToWire(q.Operation),
		Target:      q.Target,
		Filter:      filter,
		Limit:       int64(q.Limit),
		Offset:      int64(q.Offset),
		Cursor:      q.Cursor,
		DeadlineNs:  int64(q.Deadline),
		Consistency: consistencyToWire(q.Consistency),
	}
	if len(q.Projection) > 0 {
		out.Projection = append([]string(nil), q.Projection...)
	}
	if len(q.OrderBy) > 0 {
		out.OrderBy = make([]*SortClause, len(q.OrderBy))
		for i, s := range q.OrderBy {
			out.OrderBy[i] = &SortClause{
				Field:     s.Field,
				Direction: sortDirectionToWire(s.Direction),
			}
		}
	}
	if len(q.Parameters) > 0 {
		out.Parameters = make(map[string]*FilterValue, len(q.Parameters))
		for k, v := range q.Parameters {
			pv, err := FilterValueToProto(v)
			if err != nil {
				return nil, fmt.Errorf("sdkwire: query.parameters[%q]: %w", k, err)
			}
			out.Parameters[k] = pv
		}
	}
	return out, nil
}

func QueryFromProto(p *Query) (core.Query, error) {
	if p == nil {
		return core.Query{}, core.New(core.INVALID_QUERY, "sdkwire: nil Query")
	}
	if p.DeadlineNs < 0 {
		return core.Query{}, core.New(core.INVALID_QUERY, "sdkwire: negative deadline_ns")
	}
	if p.Limit < 0 {
		return core.Query{}, core.New(core.INVALID_QUERY, "sdkwire: negative limit")
	}
	if p.Offset < 0 {
		return core.Query{}, core.New(core.INVALID_QUERY, "sdkwire: negative offset")
	}
	filter, err := FilterDocFromProto(p.Filter)
	if err != nil {
		return core.Query{}, fmt.Errorf("sdkwire: query.filter: %w", err)
	}
	out := core.Query{
		Source:      p.Source,
		Operation:   queryOperationFromWire(p.Operation),
		Target:      p.Target,
		Filter:      filter,
		Limit:       int(p.Limit),
		Offset:      int(p.Offset),
		Cursor:      p.Cursor,
		Deadline:    time.Duration(p.DeadlineNs),
		Consistency: consistencyFromWire(p.Consistency),
	}
	if len(p.Projection) > 0 {
		out.Projection = append([]string(nil), p.Projection...)
	}
	if len(p.OrderBy) > 0 {
		out.OrderBy = make([]core.SortClause, 0, len(p.OrderBy))
		for _, s := range p.OrderBy {
			if s == nil {
				continue
			}
			out.OrderBy = append(out.OrderBy, core.SortClause{
				Field:     s.Field,
				Direction: sortDirectionFromWire(s.Direction),
			})
		}
	}
	if len(p.Parameters) > 0 {
		out.Parameters = make(map[string]core.FilterValue, len(p.Parameters))
		for k, v := range p.Parameters {
			cv, err := FilterValueFromProto(v)
			if err != nil {
				return core.Query{}, fmt.Errorf("sdkwire: query.parameters[%q]: %w", k, err)
			}
			out.Parameters[k] = cv
		}
	}
	return out, nil
}

func MutationToProto(m core.Mutation) (*Mutation, error) {
	conds, err := FilterDocToProto(m.Conditions)
	if err != nil {
		return nil, fmt.Errorf("sdkwire: mutation.conditions: %w", err)
	}
	out := &Mutation{
		Source:          m.Source,
		Verb:            mutationVerbToWire(m.Verb),
		Target:          m.Target,
		IdempotencyKey:  m.IdempotencyKey,
		Conditions:      conds,
		ExpectedVersion: m.ExpectedVersion,
		DeadlineNs:      int64(m.Deadline),
	}
	if len(m.Record) > 0 {
		out.Record = make(map[string]*FilterValue, len(m.Record))
		for k, v := range m.Record {
			pv, err := FilterValueToProto(v)
			if err != nil {
				return nil, fmt.Errorf("sdkwire: mutation.record[%q]: %w", k, err)
			}
			out.Record[k] = pv
		}
	}
	if len(m.DerivedFrom) > 0 {
		out.DerivedFrom = append([]string(nil), m.DerivedFrom...)
	}
	return out, nil
}

func MutationFromProto(p *Mutation) (core.Mutation, error) {
	if p == nil {
		return core.Mutation{}, core.New(core.INVALID_QUERY, "sdkwire: nil Mutation")
	}
	if p.DeadlineNs < 0 {
		return core.Mutation{}, core.New(core.INVALID_QUERY, "sdkwire: negative deadline_ns")
	}
	if len(p.DerivedFrom) > maxDerivedFromPerLink {
		return core.Mutation{}, fmt.Errorf("sdkwire: mutation.derived_from: %d > %d: %w",
			len(p.DerivedFrom), maxDerivedFromPerLink, ErrTooManyDerivedFrom)
	}
	conds, err := FilterDocFromProto(p.Conditions)
	if err != nil {
		return core.Mutation{}, fmt.Errorf("sdkwire: mutation.conditions: %w", err)
	}
	out := core.Mutation{
		Source:          p.Source,
		Verb:            mutationVerbFromWire(p.Verb),
		Target:          p.Target,
		IdempotencyKey:  p.IdempotencyKey,
		Conditions:      conds,
		ExpectedVersion: p.ExpectedVersion,
		Deadline:        time.Duration(p.DeadlineNs),
	}
	if len(p.Record) > 0 {
		out.Record = make(map[string]core.FilterValue, len(p.Record))
		for k, v := range p.Record {
			cv, err := FilterValueFromProto(v)
			if err != nil {
				return core.Mutation{}, fmt.Errorf("sdkwire: mutation.record[%q]: %w", k, err)
			}
			out.Record[k] = cv
		}
	}
	if len(p.DerivedFrom) > 0 {
		out.DerivedFrom = append([]string(nil), p.DerivedFrom...)
	}
	return out, nil
}

func ResultToProto(r core.Result) (*Result, error) {
	out := &Result{
		ResultId:       r.ResultID,
		AdapterId:      string(r.AdapterID),
		AdapterVersion: r.AdapterVersion,
		RowCount:       r.RowCount,
		BytesRead:      r.BytesRead,
		ContentSha256:  r.ContentSHA256,
		Cursor:         r.Cursor,
		Truncated:      r.Truncated,
		Redacted:       r.Redacted,
		Consistency:    consistencyToWire(r.Consistency),
	}
	if len(r.RedactedColumns) > 0 {
		out.RedactedColumns = append([]string(nil), r.RedactedColumns...)
	}
	return out, nil
}

func ResultFromProto(p *Result) (core.Result, error) {
	if p == nil {
		return core.Result{}, core.New(core.INVALID_QUERY, "sdkwire: nil Result")
	}
	out := core.Result{
		ResultID:       p.ResultId,
		AdapterID:      core.AdapterID(p.AdapterId),
		AdapterVersion: p.AdapterVersion,
		RowCount:       p.RowCount,
		BytesRead:      p.BytesRead,
		ContentSHA256:  p.ContentSha256,
		Cursor:         p.Cursor,
		Truncated:      p.Truncated,
		Redacted:       p.Redacted,
		Consistency:    consistencyFromWire(p.Consistency),
	}
	if len(p.RedactedColumns) > 0 {
		out.RedactedColumns = append([]string(nil), p.RedactedColumns...)
	}
	return out, nil
}

func SchemaToProto(s core.Schema) (*Schema, error) {
	out := &Schema{
		TenantId:        s.TenantID,
		SourceId:        s.SourceID,
		AdapterId:       string(s.AdapterID),
		AdapterVersion:  s.AdapterVersion,
		SchemaVersion:   s.SchemaVersion,
		RefreshedAtSec:  s.RefreshedAt.Unix(),
		RefreshedAtNano: int32(s.RefreshedAt.Nanosecond()),
	}
	if len(s.Objects) > 0 {
		out.Objects = make([]*SchemaObject, len(s.Objects))
		for i, o := range s.Objects {
			obj := &SchemaObject{
				Name: o.Name,
				Kind: o.Kind,
			}
			if len(o.Columns) > 0 {
				obj.Columns = make([]*SchemaColumn, len(o.Columns))
				for j, c := range o.Columns {
					obj.Columns[j] = &SchemaColumn{
						Name:     c.Name,
						DataType: c.DataType,
						Nullable: c.Nullable,
					}
				}
			}
			out.Objects[i] = obj
		}
	}
	// Zero time encodes as (0, 0) and decodes back to zero, not the Unix epoch.
	if s.RefreshedAt.IsZero() {
		out.RefreshedAtSec = 0
		out.RefreshedAtNano = 0
	}
	return out, nil
}

func SchemaFromProto(p *Schema) (core.Schema, error) {
	if p == nil {
		return core.Schema{}, core.New(core.INVALID_QUERY, "sdkwire: nil Schema")
	}
	var refreshedAt time.Time
	if p.RefreshedAtSec != 0 || p.RefreshedAtNano != 0 {
		refreshedAt = time.Unix(p.RefreshedAtSec, int64(p.RefreshedAtNano)).UTC()
	}
	out := core.Schema{
		TenantID:       p.TenantId,
		SourceID:       p.SourceId,
		AdapterID:      core.AdapterID(p.AdapterId),
		AdapterVersion: p.AdapterVersion,
		SchemaVersion:  p.SchemaVersion,
		RefreshedAt:    refreshedAt,
	}
	if len(p.Objects) > 0 {
		out.Objects = make([]core.SchemaObject, len(p.Objects))
		for i, o := range p.Objects {
			if o == nil {
				continue
			}
			obj := core.SchemaObject{
				Name: o.Name,
				Kind: o.Kind,
			}
			if len(o.Columns) > 0 {
				obj.Columns = make([]core.SchemaColumn, len(o.Columns))
				for j, c := range o.Columns {
					if c == nil {
						continue
					}
					obj.Columns[j] = core.SchemaColumn{
						Name:     c.Name,
						DataType: c.DataType,
						Nullable: c.Nullable,
					}
				}
			}
			out.Objects[i] = obj
		}
	}
	return out, nil
}

func FilterValueToProto(v core.FilterValue) (*FilterValue, error) {
	out := &FilterValue{Kind: filterKindToWire(v.Kind())}
	switch v.Kind() {
	case core.FilterKindUnspecified:
		return nil, core.New(core.INVALID_QUERY, "sdkwire: filter_value kind unspecified")
	case core.FilterKindNull:
	case core.FilterKindString:
		raw, ok := core.UnwrapPlaintext(v)
		if !ok {
			return nil, core.New(core.INVALID_QUERY, "sdkwire: filter_value string unwrap failed")
		}
		s, ok := raw.(string)
		if !ok {
			return nil, fmt.Errorf("sdkwire: filter_value string payload type=%T", raw)
		}
		out.StringValue = s
	case core.FilterKindInt64:
		raw, ok := core.UnwrapPlaintext(v)
		if !ok {
			return nil, core.New(core.INVALID_QUERY, "sdkwire: filter_value int64 unwrap failed")
		}
		n, ok := raw.(int64)
		if !ok {
			return nil, fmt.Errorf("sdkwire: filter_value int64 payload type=%T", raw)
		}
		out.Int64Value = n
	case core.FilterKindFloat64:
		raw, ok := core.UnwrapPlaintext(v)
		if !ok {
			return nil, core.New(core.INVALID_QUERY, "sdkwire: filter_value float64 unwrap failed")
		}
		f, ok := raw.(float64)
		if !ok {
			return nil, fmt.Errorf("sdkwire: filter_value float64 payload type=%T", raw)
		}
		out.DoubleValue = f
	case core.FilterKindBool:
		raw, ok := core.UnwrapPlaintext(v)
		if !ok {
			return nil, core.New(core.INVALID_QUERY, "sdkwire: filter_value bool unwrap failed")
		}
		b, ok := raw.(bool)
		if !ok {
			return nil, fmt.Errorf("sdkwire: filter_value bool payload type=%T", raw)
		}
		out.BoolValue = b
	case core.FilterKindBytes:
		raw, ok := core.UnwrapPlaintext(v)
		if !ok {
			return nil, core.New(core.INVALID_QUERY, "sdkwire: filter_value bytes unwrap failed")
		}
		b, ok := raw.([]byte)
		if !ok {
			return nil, fmt.Errorf("sdkwire: filter_value bytes payload type=%T", raw)
		}
		cp := make([]byte, len(b))
		copy(cp, b)
		out.BytesValue = cp
	case core.FilterKindTime:
		raw, ok := core.UnwrapPlaintext(v)
		if !ok {
			return nil, core.New(core.INVALID_QUERY, "sdkwire: filter_value time unwrap failed")
		}
		t, ok := raw.(time.Time)
		if !ok {
			return nil, fmt.Errorf("sdkwire: filter_value time payload type=%T", raw)
		}
		out.TimeSec = t.Unix()
		out.TimeNano = int32(t.Nanosecond())
	default:
		return nil, fmt.Errorf("sdkwire: filter_value unknown kind %d", int(v.Kind()))
	}
	return out, nil
}

func FilterValueFromProto(p *FilterValue) (core.FilterValue, error) {
	if p == nil {
		return core.FilterValue{}, core.New(core.INVALID_QUERY, "sdkwire: nil FilterValue")
	}
	switch filterKindFromWire(p.Kind) {
	case core.FilterKindUnspecified:
		return core.FilterValue{}, core.New(core.INVALID_QUERY, "sdkwire: filter_value kind unspecified")
	case core.FilterKindNull:
		return core.NewNullFilterValue(), nil
	case core.FilterKindString:
		return core.NewStringFilterValue(p.StringValue), nil
	case core.FilterKindInt64:
		return core.NewInt64FilterValue(p.Int64Value), nil
	case core.FilterKindFloat64:
		return core.NewFloat64FilterValue(p.DoubleValue), nil
	case core.FilterKindBool:
		return core.NewBoolFilterValue(p.BoolValue), nil
	case core.FilterKindBytes:
		cp := make([]byte, len(p.BytesValue))
		copy(cp, p.BytesValue)
		return core.NewBytesFilterValue(cp), nil
	case core.FilterKindTime:
		return core.NewTimeFilterValue(time.Unix(p.TimeSec, int64(p.TimeNano)).UTC()), nil
	default:
		return core.FilterValue{}, fmt.Errorf("sdkwire: filter_value unknown kind %d", int(p.Kind))
	}
}

func FilterDocToProto(d core.FilterDoc) (*FilterDoc, error) {
	root, err := filterNodeToProto(d.Root)
	if err != nil {
		return nil, err
	}
	return &FilterDoc{Root: root}, nil
}

func FilterDocFromProto(p *FilterDoc) (core.FilterDoc, error) {
	if p == nil {
		return core.FilterDoc{}, core.New(core.INVALID_QUERY, "sdkwire: nil FilterDoc")
	}
	root, err := filterNodeFromProto(p.Root)
	if err != nil {
		return core.FilterDoc{}, err
	}
	return core.FilterDoc{Root: root}, nil
}

const maxFilterDepth = 64

func filterNodeToProto(n core.FilterNode) (*FilterNode, error) {
	return filterNodeToProtoDepth(n, 0)
}

func filterNodeToProtoDepth(n core.FilterNode, depth int) (*FilterNode, error) {
	if depth > maxFilterDepth {
		return nil, core.New(core.INVALID_QUERY, "sdkwire: filter depth exceeded")
	}
	out := &FilterNode{
		Op:    filterOpToWire(n.Op),
		Field: n.Field,
	}
	if len(n.Values) > 0 {
		out.Values = make([]*FilterValue, len(n.Values))
		for i, v := range n.Values {
			pv, err := FilterValueToProto(v)
			if err != nil {
				return nil, fmt.Errorf("sdkwire: filter_node.values[%d]: %w", i, err)
			}
			out.Values[i] = pv
		}
	}
	if len(n.Children) > 0 {
		out.Children = make([]*FilterNode, len(n.Children))
		for i, c := range n.Children {
			pc, err := filterNodeToProtoDepth(c, depth+1)
			if err != nil {
				return nil, fmt.Errorf("sdkwire: filter_node.children[%d]: %w", i, err)
			}
			out.Children[i] = pc
		}
	}
	return out, nil
}

func filterNodeFromProto(p *FilterNode) (core.FilterNode, error) {
	return filterNodeFromProtoDepth(p, 0)
}

func filterNodeFromProtoDepth(p *FilterNode, depth int) (core.FilterNode, error) {
	if p == nil {
		return core.FilterNode{}, nil
	}
	if depth > maxFilterDepth {
		return core.FilterNode{}, core.New(core.INVALID_QUERY, "sdkwire: filter depth exceeded")
	}
	out := core.FilterNode{
		Op:    filterOpFromWire(p.Op),
		Field: p.Field,
	}
	if len(p.Values) > 0 {
		out.Values = make([]core.FilterValue, len(p.Values))
		for i, v := range p.Values {
			cv, err := FilterValueFromProto(v)
			if err != nil {
				return core.FilterNode{}, fmt.Errorf("sdkwire: filter_node.values[%d]: %w", i, err)
			}
			out.Values[i] = cv
		}
	}
	if len(p.Children) > 0 {
		out.Children = make([]core.FilterNode, len(p.Children))
		for i, c := range p.Children {
			cc, err := filterNodeFromProtoDepth(c, depth+1)
			if err != nil {
				return core.FilterNode{}, fmt.Errorf("sdkwire: filter_node.children[%d]: %w", i, err)
			}
			out.Children[i] = cc
		}
	}
	return out, nil
}

func ErrorToEnvelope(err *core.Error) *ErrorEnvelope {
	if err == nil {
		return nil
	}
	env := &ErrorEnvelope{
		Code:      errorCodeToWire(err.Code),
		Message:   err.Message,
		Retryable: err.Code.Retryable(),
	}
	if len(err.FieldKeys) > 0 {
		env.Fields = append([]string(nil), err.FieldKeys...)
	}
	return env
}

// ErrorFromEnvelope recomputes Retryable from the code; the peer's Retryable bit is never trusted.
func ErrorFromEnvelope(env *ErrorEnvelope) *core.Error {
	if env == nil {
		return nil
	}
	out := core.New(errorCodeFromWire(env.Code), env.Message)
	if len(env.Fields) > 0 {
		out.FieldKeys = append([]string(nil), env.Fields...)
	}
	return out
}
