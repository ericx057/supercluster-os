package federation

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

type AggregateOp string

const (
	OpCount         AggregateOp = "count"
	OpCountDistinct AggregateOp = "count_distinct"
	OpSum           AggregateOp = "sum"
	OpAvg           AggregateOp = "avg"
	OpMin           AggregateOp = "min"
	OpMax           AggregateOp = "max"
)

const (
	maxAggMetrics = 16
	maxAggGroupBy = 8
)

var aggColumnRE = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

// Metric is one aggregate over Column; Column is empty only for count(*).
type Metric struct {
	Op     AggregateOp
	Column string
}

// OrderBy names a group_by column or a metric label.
type OrderBy struct {
	Key  string
	Desc bool
}

// AggregateSpec is the validated shape of an aggregate query; Top 0 means all groups.
type AggregateSpec struct {
	GroupBy []string
	Metrics []Metric
	OrderBy *OrderBy
	Top     int
}

// Label is the metric's output name, such as "avg(salary)" or "count(*)".
func (m Metric) Label() string {
	if m.Column == "" {
		return string(m.Op) + "(*)"
	}
	return string(m.Op) + "(" + m.Column + ")"
}

func invalidAgg(msg string) error { return core.New(core.INVALID_QUERY, msg) }

// Validate refuses any spec outside the aggregate rules with INVALID_QUERY.
func (s AggregateSpec) Validate() error {
	if n := len(s.Metrics); n < 1 || n > maxAggMetrics {
		return invalidAgg("aggregate_metrics_count")
	}
	if len(s.GroupBy) > maxAggGroupBy {
		return invalidAgg("aggregate_group_by_count")
	}
	if s.Top < 0 {
		return invalidAgg("aggregate_top_negative")
	}
	keys := map[string]bool{}
	for _, g := range s.GroupBy {
		if !aggColumnRE.MatchString(g) || keys[g] {
			return invalidAgg("aggregate_group_by_invalid")
		}
		keys[g] = true
	}
	labels := map[string]bool{}
	for _, m := range s.Metrics {
		switch m.Op {
		case OpCount:
		case OpCountDistinct, OpSum, OpAvg, OpMin, OpMax:
			if m.Column == "" {
				return invalidAgg("aggregate_column_required:" + string(m.Op))
			}
		default:
			return invalidAgg("aggregate_op_unknown")
		}
		if m.Column != "" && !aggColumnRE.MatchString(m.Column) {
			return invalidAgg("aggregate_column_invalid")
		}
		l := m.Label()
		if labels[l] || keys[l] {
			return invalidAgg("aggregate_duplicate:" + l)
		}
		labels[l] = true
	}
	if s.OrderBy != nil && !keys[s.OrderBy.Key] && !labels[s.OrderBy.Key] {
		return invalidAgg("aggregate_order_unknown")
	}
	return nil
}

// Columns is the sorted distinct set of group_by and metric columns.
func (s AggregateSpec) Columns() []string {
	set := map[string]bool{}
	for _, g := range s.GroupBy {
		set[g] = true
	}
	for _, m := range s.Metrics {
		if m.Column != "" {
			set[m.Column] = true
		}
	}
	out := make([]string, 0, len(set))
	for c := range set {
		out = append(out, c)
	}
	sort.Strings(out)
	return out
}

// Funcs is the sorted metric labels.
func (s AggregateSpec) Funcs() []string {
	out := make([]string, len(s.Metrics))
	for i, m := range s.Metrics {
		out[i] = m.Label()
	}
	sort.Strings(out)
	return out
}

type AggKind string

const (
	AggNull    AggKind = "null"
	AggInt     AggKind = "int"
	AggFloat   AggKind = "float"
	AggDecimal AggKind = "decimal"
	AggString  AggKind = "string"
	AggBool    AggKind = "bool"
	AggTime    AggKind = "time"
)

type AggValue struct {
	Kind AggKind
	Text string
}

// AggGroup holds Keys aligned with GroupBy and Metrics aligned with spec.Metrics.
type AggGroup struct{ Keys, Metrics []AggValue }

// AggregateResult carries the surviving groups and the counts hidden by suppression and top.
type AggregateResult struct {
	Groups                            []AggGroup
	Suppressed, Omitted, MinGroupSize int
	Complete                          bool
}

// groupValue types a column as a group key; null and missing are AggNull.
func groupValue(c result.Column) AggValue {
	if isNull(c) {
		return AggValue{Kind: AggNull}
	}
	t := renderValue(c)
	switch c.Kind {
	case result.KindInt64:
		return AggValue{Kind: AggInt, Text: t}
	case result.KindFloat64:
		return AggValue{Kind: AggFloat, Text: fmtFloat(c.Value.Float64Val)}
	case result.KindBool:
		return AggValue{Kind: AggBool, Text: t}
	case result.KindTime:
		return AggValue{Kind: AggTime, Text: t}
	}
	return AggValue{Kind: AggString, Text: t}
}

func column(r result.Row, name string) result.Column {
	for _, c := range r.Columns {
		if c.Name == name {
			return c
		}
	}
	return result.Column{Kind: result.KindNull, Value: result.Value{IsNull: true}}
}

type metricAcc struct {
	m        Metric
	count    int64
	distinct map[string]struct{}
	num      *numAcc
	ord      *ordAcc
}

func newMetricAcc(m Metric) *metricAcc {
	a := &metricAcc{m: m}
	switch m.Op {
	case OpCountDistinct:
		a.distinct = map[string]struct{}{}
	case OpSum, OpAvg:
		a.num = &numAcc{col: m.Column}
	case OpMin, OpMax:
		a.ord = &ordAcc{col: m.Column, wantMax: m.Op == OpMax}
	}
	return a
}

func (a *metricAcc) add(r result.Row) error {
	if a.m.Op == OpCount && a.m.Column == "" {
		a.count++
		return nil
	}
	c := column(r, a.m.Column)
	if isNull(c) {
		return nil
	}
	switch a.m.Op {
	case OpCount:
		a.count++
	case OpCountDistinct:
		a.distinct[strconv.Itoa(int(c.Kind))+"\x1f"+renderValue(c)] = struct{}{}
	case OpSum, OpAvg:
		return a.num.add(c)
	default:
		a.ord.add(c)
	}
	return nil
}

func (a *metricAcc) value() (AggValue, error) {
	switch a.m.Op {
	case OpCount:
		return AggValue{Kind: AggInt, Text: strconv.FormatInt(a.count, 10)}, nil
	case OpCountDistinct:
		return AggValue{Kind: AggInt, Text: strconv.Itoa(len(a.distinct))}, nil
	case OpSum:
		return a.num.sum(), nil
	case OpAvg:
		return a.num.avg(), nil
	}
	return a.ord.result()
}

// groupKey is a lossless canonical key: kind and length-prefixed raw text per column.
func groupKey(keys []AggValue) string {
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(string(k.Kind))
		b.WriteByte(':')
		b.WriteString(strconv.Itoa(len(k.Text)))
		b.WriteByte(':')
		b.WriteString(k.Text)
	}
	return b.String()
}

type groupAcc struct {
	key     string
	keys    []AggValue
	rows    int64
	metrics []*metricAcc
	err     error // first metric error; raised only if the group survives suppression
}

func newGroup(spec AggregateSpec, key string, keys []AggValue) *groupAcc {
	g := &groupAcc{key: key, keys: keys}
	for _, m := range spec.Metrics {
		g.metrics = append(g.metrics, newMetricAcc(m))
	}
	return g
}

// computeAggregate groups, computes and orders rows, hiding groups smaller than minGroupSize.
func computeAggregate(rows []result.Row, spec AggregateSpec, minGroupSize int) (AggregateResult, error) {
	if err := spec.Validate(); err != nil {
		return AggregateResult{}, err
	}
	if minGroupSize < 1 {
		return AggregateResult{}, invalidAgg("aggregate_min_group_size")
	}
	index := map[string]*groupAcc{}
	var order []*groupAcc
	for _, r := range rows {
		keys := make([]AggValue, len(spec.GroupBy))
		for i, g := range spec.GroupBy {
			keys[i] = groupValue(column(r, g))
		}
		key := groupKey(keys)
		g := index[key]
		if g == nil {
			g = newGroup(spec, key, keys)
			index[g.key] = g
			order = append(order, g)
		}
		g.rows++
		for _, m := range g.metrics {
			if g.err == nil {
				g.err = m.add(r)
			}
		}
	}
	if len(spec.GroupBy) == 0 && len(order) == 0 {
		order = append(order, newGroup(spec, "", []AggValue{}))
	}
	res := AggregateResult{MinGroupSize: minGroupSize}
	var kept []sortedGroup
	for _, g := range order {
		if minGroupSize > 1 && g.rows < int64(minGroupSize) {
			res.Suppressed++
			continue
		}
		if g.err != nil {
			return AggregateResult{}, g.err
		}
		out := AggGroup{Keys: g.keys, Metrics: make([]AggValue, len(g.metrics))}
		for i, m := range g.metrics {
			v, err := m.value()
			if err != nil {
				return AggregateResult{}, err
			}
			out.Metrics[i] = v
		}
		kept = append(kept, sortedGroup{g.key, out})
	}
	sortGroups(kept, spec)
	if spec.Top > 0 && len(kept) > spec.Top {
		res.Omitted = len(kept) - spec.Top
		kept = kept[:spec.Top]
	}
	for _, s := range kept {
		res.Groups = append(res.Groups, s.AggGroup)
	}
	res.Complete = true // cleared when the leg hit the drain ceiling
	return res, nil
}

type sortedGroup struct {
	key string
	AggGroup
}

func orderValue(g AggGroup, spec AggregateSpec) AggValue {
	key := spec.OrderBy.Key
	if i := slices.Index(spec.GroupBy, key); i >= 0 {
		return g.Keys[i]
	}
	for i, m := range spec.Metrics {
		if m.Label() == key {
			return g.Metrics[i]
		}
	}
	return AggValue{Kind: AggNull}
}

func cmpAgg(a, b AggValue) int {
	if isNumeric(a.Kind) && isNumeric(b.Kind) {
		return numKeyOf(a).cmp(numKeyOf(b))
	}
	if a.Kind == AggTime && b.Kind == AggTime {
		ta, errA := time.Parse(time.RFC3339Nano, a.Text)
		tb, errB := time.Parse(time.RFC3339Nano, b.Text)
		if errA == nil && errB == nil {
			return ta.Compare(tb)
		}
	}
	switch {
	case a.Text < b.Text:
		return -1
	case a.Text > b.Text:
		return 1
	}
	return 0
}

func sortGroups(gs []sortedGroup, spec AggregateSpec) {
	byKey := func(a, b sortedGroup) int {
		switch {
		case a.key < b.key:
			return -1
		case a.key > b.key:
			return 1
		}
		return 0
	}
	if spec.OrderBy == nil {
		slices.SortFunc(gs, byKey)
		return
	}
	desc := spec.OrderBy.Desc
	slices.SortStableFunc(gs, func(a, b sortedGroup) int {
		va, vb := orderValue(a.AggGroup, spec), orderValue(b.AggGroup, spec)
		aNull, bNull := va.Kind == AggNull, vb.Kind == AggNull
		c := 0
		switch {
		case aNull && bNull:
		case aNull:
			c = 1 // nulls last ascending, first descending
			if desc {
				c = -1
			}
		case bNull:
			c = -1
			if desc {
				c = 1
			}
		default:
			c = cmpAgg(va, vb)
			if desc {
				c = -c
			}
		}
		if c != 0 {
			return c
		}
		return byKey(a, b)
	})
}

func (r AggregateResult) contentSHA(spec AggregateSpec) string {
	b, _ := json.Marshal(struct {
		Spec                   AggregateSpec
		Groups                 []AggGroup
		Suppressed, Omitted, K int
		Complete               bool
	}{spec, r.Groups, r.Suppressed, r.Omitted, r.MinGroupSize, r.Complete})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// checkAggregateRedactions refuses a hashed column under sum/avg/min/max and any other redacted
// column under every metric and group_by, before the backend is touched.
func checkAggregateRedactions(rules []result.RedactionRule, spec AggregateSpec) error {
	action := func(col string) result.RedactionAction {
		for _, r := range rules {
			if strings.EqualFold(r.Column, col) {
				return r.Action
			}
		}
		return result.ActionNone
	}
	refuse := func(col string) error { return invalidAgg("aggregate_redacted_column:" + col) }
	for _, g := range spec.GroupBy {
		if a := action(g); a != result.ActionNone && a != result.ActionHash {
			return refuse(g)
		}
	}
	for _, m := range spec.Metrics {
		if m.Column == "" {
			continue
		}
		switch a := action(m.Column); {
		case a == result.ActionNone:
		case a != result.ActionHash:
			return refuse(m.Column)
		case m.Op == OpSum || m.Op == OpAvg || m.Op == OpMin || m.Op == OpMax:
			return refuse(m.Column)
		}
	}
	return nil
}

// canonAggregateSpec is the audit form, e.g. groupby=dept;metrics=avg(salary),count(*);order=avg(salary):desc;top=10.
func canonAggregateSpec(s AggregateSpec) string {
	order := ""
	if s.OrderBy != nil {
		order = s.OrderBy.Key + ":asc"
		if s.OrderBy.Desc {
			order = s.OrderBy.Key + ":desc"
		}
	}
	return "groupby=" + strings.Join(s.GroupBy, ",") + ";metrics=" + strings.Join(s.Funcs(), ",") +
		";order=" + order + ";top=" + strconv.Itoa(s.Top)
}

// clone deep-copies the groups so a caller cannot write into a shared cache entry.
func (r AggregateResult) clone() AggregateResult {
	out := r
	out.Groups = make([]AggGroup, len(r.Groups))
	for i, g := range r.Groups {
		out.Groups[i] = AggGroup{Keys: slices.Clone(g.Keys), Metrics: slices.Clone(g.Metrics)}
	}
	return out
}
