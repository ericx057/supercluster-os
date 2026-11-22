package snowflake

import (
	"context"
	"fmt"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

// Call only when rowFilter is mandated (Root.Op != FilterOpUnspecified).
func applyRowFilter(ctx context.Context, rowFilter core.FilterDoc, cols []string, rows []core.Row) (int64, error) {
	if missing := missingFilterColumns(rowFilter, cols); len(missing) > 0 {
		return 0, core.New(core.INVALID_QUERY, "snowflake_row_filter_references_unknown_column")
	}
	named := make([]result.Row, len(rows))
	for i, r := range rows {
		named[i] = toResultRow(cols, r.Values)
	}
	matched, _, err := result.NewRowFilter().Apply(ctx, named, result.PolicyMeta{RowFilter: rowFilter})
	if err != nil {
		return 0, err
	}
	return int64(len(matched)), nil
}

func missingFilterColumns(rowFilter core.FilterDoc, cols []string) []string {
	fields := policy.ConjunctiveFields(rowFilter.Root)
	present := make(map[string]bool, len(cols))
	for _, c := range cols {
		present[c] = true
	}
	var missing []string
	for f := range fields {
		if !present[f] {
			missing = append(missing, f)
		}
	}
	return missing
}

func toResultRow(cols []string, vals []any) result.Row {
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

// Unknown types fall back to their string form so no value is silently dropped.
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
		b := make([]byte, len(t))
		copy(b, t)
		return result.Value{BytesVal: b}
	case time.Time:
		return result.Value{TimeVal: t}
	default:
		return result.Value{StringVal: fmt.Sprintf("%v", t)}
	}
}
