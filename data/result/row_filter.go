package result

import (
	"bytes"
	"context"
	"math"
	"regexp"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Bounds RE2 compile cost from a hostile policy document.
const defaultMaxRegexPatternLen = 512

// BytesProcessed counts dropped rows too, so a crafted filter cannot dodge the budget.
type RowFilter struct {
	maxPatternLen int
}

func NewRowFilter() *RowFilter {
	return &RowFilter{maxPatternLen: defaultMaxRegexPatternLen}
}

func (f *RowFilter) Name() string { return StageNameRowFilter }

type regexCache map[string]*regexp.Regexp

// An empty FilterDoc passes every row.
func (f *RowFilter) Apply(ctx context.Context, in []Row, meta PolicyMeta) ([]Row, StageStats, error) {
	if err := ctx.Err(); err != nil {
		return nil, StageStats{}, err
	}
	bytesIn := totalRowBytes(in)
	if meta.RowFilter.Root.Op == core.FilterOpUnspecified {
		out := make([]Row, len(in))
		copy(out, in)
		return out, StageStats{BytesProcessed: bytesIn}, nil
	}

	ev := &filterEvaluator{cache: make(regexCache), maxPatternLen: f.maxPatternLen}
	out := make([]Row, 0, len(in))
	var dropped int64
	for _, row := range in {
		if err := ctx.Err(); err != nil {
			return nil, StageStats{}, err
		}
		ok, err := ev.evalNode(meta.RowFilter.Root, row)
		if err != nil {
			return nil, StageStats{}, err
		}
		if ok {
			out = append(out, row)
		} else {
			dropped++
		}
	}
	return out, StageStats{RowsDropped: dropped, BytesProcessed: bytesIn}, nil
}

type filterEvaluator struct {
	cache         regexCache
	maxPatternLen int
}

func (ev *filterEvaluator) evalNode(n core.FilterNode, row Row) (bool, error) {
	switch n.Op {
	case core.FilterOpAnd:
		for _, c := range n.Children {
			ok, err := ev.evalNode(c, row)
			if err != nil {
				return false, err
			}
			if !ok {
				return false, nil
			}
		}
		return true, nil
	case core.FilterOpOr:
		for _, c := range n.Children {
			ok, err := ev.evalNode(c, row)
			if err != nil {
				return false, err
			}
			if ok {
				return true, nil
			}
		}
		return false, nil
	case core.FilterOpNot:
		if len(n.Children) != 1 {
			return false, core.New(core.INVALID_QUERY, "filter_not_arity")
		}
		ok, err := ev.evalNode(n.Children[0], row)
		if err != nil {
			return false, err
		}
		return !ok, nil
	case core.FilterOpExists:
		col, ok, err := findColumn(row, n.Field)
		return ok && !col.Value.IsNull, err
	}
	return ev.evalLeaf(n, row)
}

func (ev *filterEvaluator) evalLeaf(n core.FilterNode, row Row) (bool, error) {
	col, ok, err := findColumn(row, n.Field)
	if err != nil {
		return false, err
	}
	if !ok || col.Value.IsNull {
		return false, nil
	}
	switch n.Op {
	case core.FilterOpEq:
		if len(n.Values) != 1 {
			return false, core.New(core.INVALID_QUERY, "filter_eq_arity")
		}
		return compareEq(col, n.Values[0])
	case core.FilterOpNe:
		if len(n.Values) != 1 {
			return false, core.New(core.INVALID_QUERY, "filter_ne_arity")
		}
		eq, err := compareEq(col, n.Values[0])
		if err != nil {
			return false, err
		}
		return !eq, nil
	case core.FilterOpLt, core.FilterOpLe, core.FilterOpGt, core.FilterOpGe:
		if len(n.Values) != 1 {
			return false, core.New(core.INVALID_QUERY, "filter_order_arity")
		}
		return compareOrder(col, n.Values[0], n.Op)
	case core.FilterOpIn:
		return anyMatches(col, n.Values)
	case core.FilterOpNotIn:
		matched, err := anyMatches(col, n.Values)
		if err != nil {
			return false, err
		}
		return !matched, nil
	case core.FilterOpRegex:
		if len(n.Values) != 1 {
			return false, core.New(core.INVALID_QUERY, "filter_regex_arity")
		}
		raw, ok := core.UnwrapPlaintext(n.Values[0])
		if !ok {
			return false, nil
		}
		pattern, ok := raw.(string)
		if !ok {
			return false, core.New(core.INVALID_QUERY, "filter_regex_operand_kind")
		}
		re, err := ev.compileRegex(pattern)
		if err != nil {
			return false, err
		}
		if col.Kind != KindString && col.Kind != KindBytes {
			return false, nil
		}
		return re.MatchString(stringForMask(col)), nil
	case core.FilterOpBetween:
		if len(n.Values) != 2 {
			return false, core.New(core.INVALID_QUERY, "filter_between_arity")
		}
		lo, err := compareOrder(col, n.Values[0], core.FilterOpGe)
		if err != nil {
			return false, err
		}
		hi, err := compareOrder(col, n.Values[1], core.FilterOpLe)
		if err != nil {
			return false, err
		}
		return lo && hi, nil
	}
	return false, core.New(core.INVALID_QUERY, "filter_op_unknown")
}

func (ev *filterEvaluator) compileRegex(pattern string) (*regexp.Regexp, error) {
	if len(pattern) > ev.maxPatternLen {
		return nil, core.New(core.INVALID_QUERY, "filter_regex_too_long")
	}
	if re, ok := ev.cache[pattern]; ok {
		return re, nil
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, core.New(core.INVALID_QUERY, "filter_regex_invalid")
	}
	ev.cache[pattern] = re
	return re, nil
}

func anyMatches(col Column, values []core.FilterValue) (bool, error) {
	for _, v := range values {
		eq, err := compareEq(col, v)
		if err != nil {
			return false, err
		}
		if eq {
			return true, nil
		}
	}
	return false, nil
}

// A case/NFC-only match must be unique, or the filter could read the wrong twin.
func findColumn(row Row, field string) (Column, bool, error) {
	var found Column
	variantMatches := 0
	for _, c := range row.Columns {
		if c.Name == field {
			return c, true, nil
		}
		if SameColumn(c.Name, field) {
			found, variantMatches = c, variantMatches+1
		}
	}
	if variantMatches > 1 {
		return Column{}, false, core.New(core.INVALID_QUERY, "filter_ambiguous_column")
	}
	return found, variantMatches == 1, nil
}

// Mismatched kinds compare false so a stray policy operand cannot crash the filter.
func compareEq(col Column, v core.FilterValue) (bool, error) {
	if col.Kind != filterKindToColumnKind(v.Kind()) {
		return false, nil
	}
	raw, ok := core.UnwrapPlaintext(v)
	if !ok {
		return false, nil
	}
	switch col.Kind {
	case KindString:
		return col.Value.StringVal == raw.(string), nil
	case KindInt64:
		return col.Value.Int64Val == raw.(int64), nil
	case KindFloat64:
		return col.Value.Float64Val == raw.(float64), nil
	case KindBool:
		return col.Value.BoolVal == raw.(bool), nil
	case KindBytes:
		return bytes.Equal(col.Value.BytesVal, raw.([]byte)), nil
	case KindTime:
		return col.Value.TimeVal.Equal(raw.(time.Time)), nil
	}
	return false, nil
}

func compareOrder(col Column, v core.FilterValue, op core.FilterOp) (bool, error) {
	if col.Kind != filterKindToColumnKind(v.Kind()) {
		return false, nil
	}
	raw, ok := core.UnwrapPlaintext(v)
	if !ok {
		return false, nil
	}
	cmp, ok := compareKindOrder(col, raw)
	if !ok {
		return false, nil
	}
	return applyOrderOp(cmp, op)
}

func compareKindOrder(col Column, raw any) (int, bool) {
	switch col.Kind {
	case KindString:
		s := raw.(string)
		switch {
		case col.Value.StringVal < s:
			return -1, true
		case col.Value.StringVal > s:
			return 1, true
		}
		return 0, true
	case KindInt64:
		n := raw.(int64)
		switch {
		case col.Value.Int64Val < n:
			return -1, true
		case col.Value.Int64Val > n:
			return 1, true
		}
		return 0, true
	case KindFloat64:
		x := raw.(float64)
		if math.IsNaN(col.Value.Float64Val) || math.IsNaN(x) {
			return 0, false
		}
		switch {
		case col.Value.Float64Val < x:
			return -1, true
		case col.Value.Float64Val > x:
			return 1, true
		}
		return 0, true
	case KindTime:
		t := raw.(time.Time)
		switch {
		case col.Value.TimeVal.Before(t):
			return -1, true
		case col.Value.TimeVal.After(t):
			return 1, true
		}
		return 0, true
	}
	return 0, false
}

func applyOrderOp(cmp int, op core.FilterOp) (bool, error) {
	switch op {
	case core.FilterOpLt:
		return cmp < 0, nil
	case core.FilterOpLe:
		return cmp <= 0, nil
	case core.FilterOpGt:
		return cmp > 0, nil
	case core.FilterOpGe:
		return cmp >= 0, nil
	}
	return false, core.New(core.INVALID_QUERY, "filter_order_op_unknown")
}

func filterKindToColumnKind(k core.FilterKind) ColumnKind {
	switch k {
	case core.FilterKindNull:
		return KindNull
	case core.FilterKindString:
		return KindString
	case core.FilterKindInt64:
		return KindInt64
	case core.FilterKindFloat64:
		return KindFloat64
	case core.FilterKindBool:
		return KindBool
	case core.FilterKindBytes:
		return KindBytes
	case core.FilterKindTime:
		return KindTime
	}
	return KindNull
}

func totalRowBytes(rows []Row) int64 {
	var sum int64
	for _, r := range rows {
		for _, c := range r.Columns {
			sum += columnByteSize(c)
		}
	}
	return sum
}
