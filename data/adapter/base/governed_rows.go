package base

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

// GovernRows applies the row filter and column drops in-process for backends that cannot push them down.
// A backend Limit counts pre-filter rows; Scanned reports that count.
func GovernRows(s core.ResultStream, rowFilter core.FilterDoc, drop []string, pass ...string) (core.ResultStream, error) {
	if rowFilter.Root.Op == core.FilterOpUnspecified && len(drop) == 0 {
		return s, nil
	}
	rr, ok := s.(core.RowReader)
	if !ok {
		_ = s.Close()
		return nil, core.New(core.FEATURE_DISABLED, "governed_rows_stream_not_row_reader")
	}
	return &governedRows{inner: s, rr: rr, filter: rowFilter, drop: drop, pass: pass}, nil
}

// DropColumns: a dropped dotted path under a returned column still refuses.
func DropColumns(s core.ResultStream, drop []string, pass ...string) (core.ResultStream, error) {
	if len(drop) == 0 {
		return s, nil
	}
	rr, ok := s.(core.RowReader)
	if !ok {
		_ = s.Close()
		return nil, core.New(core.FEATURE_DISABLED, "governed_rows_stream_not_row_reader")
	}
	return &governedRows{inner: s, rr: rr, drop: drop, pass: pass, skipValueRefusals: true}, nil
}

// StripProjection removes the columns DropColumns would drop from an explicit projection. One left empty
// refuses, since an empty projection reads every column.
func StripProjection(cols, drop, pass []string) ([]string, error) {
	if len(cols) == 0 {
		return cols, nil
	}
	out := slices.DeleteFunc(slices.Clone(cols), func(c string) bool { return dropsColumn(c, drop, pass) })
	if len(out) == 0 {
		return nil, core.New(core.FEATURE_DISABLED, "projection_only_withheld_columns")
	}
	return out, nil
}

// WithoutPass is drop minus its entries SameColumn as a pass entry: what a backend-side projection excludes.
func WithoutPass(drop, pass []string) []string {
	return slices.DeleteFunc(slices.Clone(drop), func(d string) bool { return !dropsColumn(d, drop, pass) })
}

// A dotted pass entry never counts: the plane hides whole columns, not nested paths.
func dropsColumn(c string, drop, pass []string) bool {
	same := func(x string) bool { return result.SameColumn(x, c) }
	passes := func(p string) bool { return !strings.Contains(p, ".") && same(p) }
	return slices.ContainsFunc(drop, same) && !slices.ContainsFunc(pass, passes)
}

func RowMatches(ctx context.Context, rowFilter core.FilterDoc, cols []string, vals []any) (bool, error) {
	out, _, err := result.NewRowFilter().Apply(ctx, []result.Row{toResultRow(cols, vals)}, result.PolicyMeta{RowFilter: rowFilter})
	return len(out) == 1, err
}

type governedRows struct {
	inner             core.ResultStream
	rr                core.RowReader
	filter            core.FilterDoc
	drop              []string
	pass              []string
	keep              []int
	cols              []string
	row               []any
	err               error
	seen              int
	skipValueRefusals bool
}

var _ core.RowReader = (*governedRows)(nil)

func (g *governedRows) Scanned() int { return g.seen }

func (g *governedRows) Next(ctx context.Context) bool {
	for g.err == nil && g.inner.Next(ctx) {
		g.seen++
		if g.keep == nil {
			if g.err = g.plan(g.rr.Columns()); g.err != nil {
				return false
			}
		}
		vals := g.rr.Row()
		if g.filter.Root.Op != core.FilterOpUnspecified {
			ok, err := RowMatches(ctx, g.filter, g.rr.Columns(), vals)
			if err != nil {
				g.err = err
				return false
			}
			if !ok {
				continue
			}
		}
		row := make([]any, len(g.keep))
		for i, k := range g.keep {
			row[i] = vals[k]
		}
		if !g.skipValueRefusals && len(g.drop) > 0 && hasNestedValue(row) {
			g.err = core.New(core.FEATURE_DISABLED, "governed_rows_redaction_over_nested_value")
			return false
		}
		g.row = row
		return true
	}
	return false
}

// plan fixes the kept columns and refuses what cannot be applied: a filter field absent from the row, a
// dropped path nested under a column, or a raw single "value" column that may carry a dropped field.
func (g *governedRows) plan(cols []string) error {
	for _, f := range filterFields(g.filter.Root) {
		if !slices.Contains(cols, f) {
			return core.New(core.FEATURE_DISABLED, "governed_rows_filter_column_absent")
		}
	}
	if !g.skipValueRefusals && len(g.drop) > 0 && slices.Equal(cols, []string{"value"}) && !slices.ContainsFunc(g.drop, func(d string) bool { return result.SameColumn(d, "value") }) {
		return core.New(core.FEATURE_DISABLED, "governed_rows_redaction_over_raw_value")
	}
	g.keep = []int{}
	g.cols = []string{}
	for i, c := range cols {
		for _, d := range g.drop {
			if len(d) > len(c) && result.SameColumn(d[:len(c)+1], c+".") {
				return core.New(core.FEATURE_DISABLED, "governed_rows_redaction_under_column")
			}
		}
		if !dropsColumn(c, g.drop, g.pass) {
			g.keep = append(g.keep, i)
			g.cols = append(g.cols, c)
		}
	}
	return nil
}

func (g *governedRows) Columns() []string { return g.cols }
func (g *governedRows) Row() []any        { return g.row }
func (g *governedRows) Close() error      { return g.inner.Close() }

func (g *governedRows) Err() error {
	if g.err != nil {
		return g.err
	}
	return g.inner.Err()
}

func filterFields(n core.FilterNode) []string {
	var out []string
	if n.Field != "" {
		out = append(out, n.Field)
	}
	for _, c := range n.Children {
		out = append(out, filterFields(c)...)
	}
	return out
}

// hasNestedValue reports a value where a dropped field could hide: JSON text or bytes, or any slice/map.
func hasNestedValue(vals []any) bool {
	for _, v := range vals {
		var s string
		switch t := v.(type) {
		case string:
			s = t
		case []byte:
			s = string(t)
		default:
			if k := reflect.ValueOf(v).Kind(); k == reflect.Slice || k == reflect.Array || k == reflect.Map {
				return true
			}
			continue
		}
		s = strings.TrimSpace(s)
		if len(s) > 0 && (s[0] == '{' || s[0] == '[') && json.Valid([]byte(s)) {
			return true
		}
	}
	return false
}

func toResultRow(cols []string, vals []any) result.Row {
	out := make([]result.Column, len(vals))
	for i, v := range vals {
		name := ""
		if i < len(cols) {
			name = cols[i]
		}
		out[i] = toResultColumn(name, core.RowValue(v))
	}
	return result.Row{Columns: out}
}

func toResultColumn(name string, v any) result.Column {
	switch t := v.(type) {
	case nil:
		return result.Column{Name: name, Kind: result.KindNull, Value: result.Value{IsNull: true}}
	case string:
		return result.Column{Name: name, Kind: result.KindString, Value: result.Value{StringVal: t}}
	case int64:
		return result.Column{Name: name, Kind: result.KindInt64, Value: result.Value{Int64Val: t}}
	case float64:
		return result.Column{Name: name, Kind: result.KindFloat64, Value: result.Value{Float64Val: t}}
	case bool:
		return result.Column{Name: name, Kind: result.KindBool, Value: result.Value{BoolVal: t}}
	case []byte:
		return result.Column{Name: name, Kind: result.KindBytes, Value: result.Value{BytesVal: t}}
	case time.Time:
		return result.Column{Name: name, Kind: result.KindTime, Value: result.Value{TimeVal: t}}
	}
	return result.Column{Name: name, Kind: result.KindString, Value: result.Value{StringVal: fmt.Sprint(v)}}
}
