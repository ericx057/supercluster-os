package federation

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

func row(kv ...any) result.Row {
	cols := make([]string, 0, len(kv)/2)
	vals := make([]any, 0, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		cols = append(cols, kv[i].(string))
		vals = append(vals, kv[i+1])
	}
	return toRow(cols, vals, nil)
}

func singleColumnRows(name string, vals ...any) []result.Row {
	out := make([]result.Row, len(vals))
	for i, v := range vals {
		out[i] = row(name, v)
	}
	return out
}

func singleMetric(t *testing.T, rows []result.Row, m Metric, k int) AggValue {
	t.Helper()
	res, err := computeAggregate(rows, AggregateSpec{Metrics: []Metric{m}}, k)
	if err != nil {
		t.Fatalf("computeAggregate: %v", err)
	}
	if len(res.Groups) != 1 {
		t.Fatalf("groups = %d, want 1", len(res.Groups))
	}
	return res.Groups[0].Metrics[0]
}

func wantAgg(t *testing.T, got AggValue, kind AggKind, text string) {
	t.Helper()
	if got.Kind != kind || got.Text != text {
		t.Fatalf("got {%s %q}, want {%s %q}", got.Kind, got.Text, kind, text)
	}
}

func wantInvalid(t *testing.T, err error, msg string) {
	t.Helper()
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("err = %v, want INVALID_QUERY", err)
	}
	if msg != "" && !strings.Contains(ce.Message, msg) {
		t.Fatalf("message = %q, want containing %q", ce.Message, msg)
	}
}

func TestAggregateSpec_Validate(t *testing.T) {
	ok := AggregateSpec{
		GroupBy: []string{"dept"},
		Metrics: []Metric{{OpAvg, "salary"}, {OpCount, ""}},
		OrderBy: &OrderBy{Key: "avg(salary)", Desc: true},
		Top:     3,
	}
	many := func(n int) []Metric {
		out := make([]Metric, n)
		for i := range out {
			out[i] = Metric{OpSum, "c" + string(rune('a'+i))}
		}
		return out
	}
	cnt := []Metric{{OpCount, ""}}
	cases := []struct {
		name string
		spec AggregateSpec
		ok   bool
	}{
		{"ok", ok, true},
		{"top 0 means all", AggregateSpec{Metrics: cnt, Top: 0}, true},
		{"very large top", AggregateSpec{Metrics: cnt, Top: 100000}, true},
		{"negative top", AggregateSpec{Metrics: cnt, Top: -1}, false},
		{"no metrics", AggregateSpec{GroupBy: []string{"dept"}}, false},
		{"17 metrics", AggregateSpec{Metrics: many(17)}, false},
		{"16 metrics", AggregateSpec{Metrics: many(16)}, true},
		{"9 group_by", AggregateSpec{GroupBy: []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"}, Metrics: cnt}, false},
		{"bad op", AggregateSpec{Metrics: []Metric{{"median", "x"}}}, false},
		{"sum without column", AggregateSpec{Metrics: []Metric{{OpSum, ""}}}, false},
		{"duplicate label", AggregateSpec{Metrics: []Metric{{OpSum, "x"}, {OpSum, "x"}}}, false},
		{"duplicate group_by", AggregateSpec{GroupBy: []string{"a", "a"}, Metrics: cnt}, false},
		{"group_by equals label", AggregateSpec{GroupBy: []string{"count(*)"}, Metrics: cnt}, false},
		{"order key unknown", AggregateSpec{Metrics: cnt, OrderBy: &OrderBy{Key: "nope"}}, false},
		{"column with space", AggregateSpec{Metrics: []Metric{{OpSum, "a b"}}}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.spec.Validate()
			if tc.ok {
				if err != nil {
					t.Fatalf("Validate = %v, want nil", err)
				}
				return
			}
			wantInvalid(t, err, "")
		})
	}
}

func TestAggregateSpec_ColumnsFuncsLabel(t *testing.T) {
	s := AggregateSpec{GroupBy: []string{"dept", "city"}, Metrics: []Metric{{OpSum, "salary"}, {OpCount, ""}, {OpMax, "dept"}}}
	if got := strings.Join(s.Columns(), ","); got != "city,dept,salary" {
		t.Fatalf("Columns = %q", got)
	}
	if got := strings.Join(s.Funcs(), ","); got != "count(*),max(dept),sum(salary)" {
		t.Fatalf("Funcs = %q", got)
	}
}

func TestComputeAggregate_IntSumExactAndLarge(t *testing.T) {
	v := singleMetric(t, singleColumnRows("salary", int64(9007199254740993), int64(1)), Metric{OpSum, "salary"}, 1)
	wantAgg(t, v, AggInt, "9007199254740994")
}

func TestComputeAggregate_DecimalMoneyExact(t *testing.T) {
	rows := singleColumnRows("amount", "0.10", "0.10", "0.10")
	wantAgg(t, singleMetric(t, rows, Metric{OpSum, "amount"}, 1), AggDecimal, "0.30")
	wantAgg(t, singleMetric(t, rows, Metric{OpAvg, "amount"}, 1), AggDecimal, "0.10000000")
}

func TestComputeAggregate_FloatNeumaier(t *testing.T) {
	v := singleMetric(t, singleColumnRows("x", 1e16, 1.0, -1e16), Metric{OpSum, "x"}, 1)
	wantAgg(t, v, AggFloat, "1")
}

func TestComputeAggregate_MixedIntDecimalIsDecimal(t *testing.T) {
	v := singleMetric(t, singleColumnRows("x", int64(1), "2.5"), Metric{OpSum, "x"}, 1)
	wantAgg(t, v, AggDecimal, "3.5")
}

func TestComputeAggregate_NullsSkipped(t *testing.T) {
	rows := singleColumnRows("salary", nil, int64(10), nil)
	res, err := computeAggregate(rows, AggregateSpec{Metrics: []Metric{
		{OpCount, ""}, {OpCount, "salary"}, {OpSum, "salary"}, {OpAvg, "salary"},
	}}, 1)
	if err != nil {
		t.Fatal(err)
	}
	m := res.Groups[0].Metrics
	wantAgg(t, m[0], AggInt, "3")
	wantAgg(t, m[1], AggInt, "1")
	wantAgg(t, m[2], AggInt, "10")
	wantAgg(t, m[3], AggFloat, "10")
	wantAgg(t, singleMetric(t, singleColumnRows("salary", nil, nil), Metric{OpSum, "salary"}, 1), AggNull, "")
}

func TestComputeAggregate_NotNumericRefused(t *testing.T) {
	_, err := computeAggregate(singleColumnRows("salary", "abc"), AggregateSpec{Metrics: []Metric{{OpSum, "salary"}}}, 1)
	wantInvalid(t, err, "aggregate_not_numeric:salary")
	wantAgg(t, singleMetric(t, singleColumnRows("salary", "abc", "b"), Metric{OpMin, "salary"}, 1), AggString, "abc")
}

func TestComputeAggregate_MinMaxKinds(t *testing.T) {
	t1 := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	t2 := time.Date(2025, 1, 2, 3, 4, 5, 500, time.FixedZone("x", 3600))
	wantAgg(t, singleMetric(t, singleColumnRows("d", t1, t2), Metric{OpMax, "d"}, 1), AggTime, t2.UTC().Format(time.RFC3339Nano))
	wantAgg(t, singleMetric(t, singleColumnRows("a", "10.5", "9.75"), Metric{OpMax, "a"}, 1), AggDecimal, "10.5")
	wantAgg(t, singleMetric(t, singleColumnRows("a", int64(3), float64(math.NaN()), 2.5), Metric{OpMax, "a"}, 1), AggFloat, "NaN")
	_, err := computeAggregate(singleColumnRows("d", t1, int64(1)), AggregateSpec{Metrics: []Metric{{OpMax, "d"}}}, 1)
	wantInvalid(t, err, "aggregate_mixed_kinds:d")
}

func TestComputeAggregate_CountDistinctOnHashedStrings(t *testing.T) {
	v := singleMetric(t, singleColumnRows("email", "h1", "h1", "h2"), Metric{OpCountDistinct, "email"}, 1)
	wantAgg(t, v, AggInt, "2")
}

func deptRows(n map[string]int) []result.Row {
	var rows []result.Row
	for d, c := range n {
		for i := 0; i < c; i++ {
			rows = append(rows, row("dept", d))
		}
	}
	return rows
}

func TestComputeAggregate_KSuppression(t *testing.T) {
	spec := AggregateSpec{GroupBy: []string{"dept"}, Metrics: []Metric{{OpCount, ""}}}
	res, err := computeAggregate(deptRows(map[string]int{"eng": 5, "ops": 2}), spec, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Groups) != 1 || res.Groups[0].Keys[0].Text != "eng" || res.Suppressed != 1 || res.MinGroupSize != 5 {
		t.Fatalf("got %+v", res)
	}
	b, _ := json.Marshal(res)
	if strings.Contains(string(b), "ops") {
		t.Fatalf("suppressed key leaked: %s", b)
	}
}

func TestComputeAggregate_WholeTableBelowKSuppressed(t *testing.T) {
	spec := AggregateSpec{Metrics: []Metric{{OpCount, ""}}}
	res, _ := computeAggregate(singleColumnRows("x", 1, 2, 3), spec, 5)
	if len(res.Groups) != 0 || res.Suppressed != 1 {
		t.Fatalf("3 rows k=5: %+v", res)
	}
	res, _ = computeAggregate(nil, spec, 5)
	if len(res.Groups) != 0 || res.Suppressed != 1 {
		t.Fatalf("0 rows k=5: %+v", res)
	}
	res, _ = computeAggregate(nil, spec, 1)
	if len(res.Groups) != 1 {
		t.Fatalf("0 rows k=1: %+v", res)
	}
	wantAgg(t, res.Groups[0].Metrics[0], AggInt, "0")
}

func TestComputeAggregate_KOneDisables(t *testing.T) {
	spec := AggregateSpec{GroupBy: []string{"dept"}, Metrics: []Metric{{OpCount, ""}}}
	res, _ := computeAggregate(deptRows(map[string]int{"a": 1, "b": 1, "c": 1}), spec, 1)
	if len(res.Groups) != 3 || res.Suppressed != 0 {
		t.Fatalf("got %+v", res)
	}
}

func TestComputeAggregate_OrderTopOmitted(t *testing.T) {
	var rows []result.Row
	for i, d := range []string{"a", "b", "c", "d"} {
		rows = append(rows, row("dept", d, "s", int64((i+1)*10)), row("dept", d, "s", int64((i+1)*10)))
	}
	spec := AggregateSpec{GroupBy: []string{"dept"}, Metrics: []Metric{{OpAvg, "s"}}, OrderBy: &OrderBy{Key: "avg(s)", Desc: true}, Top: 2}
	res, err := computeAggregate(rows, spec, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Groups) != 2 || res.Omitted != 2 || res.Groups[0].Keys[0].Text != "d" || res.Groups[1].Keys[0].Text != "c" {
		t.Fatalf("got %+v", res)
	}
	spec.OrderBy, spec.Top = nil, 0
	res, _ = computeAggregate(rows, spec, 2)
	if len(res.Groups) != 4 || res.Omitted != 0 || res.Groups[0].Keys[0].Text != "a" || res.Groups[3].Keys[0].Text != "d" {
		t.Fatalf("unordered: %+v", res)
	}
	spec.Top = 1_000_000
	res, _ = computeAggregate(rows, spec, 2)
	if len(res.Groups) != 4 || res.Omitted != 0 {
		t.Fatalf("large top: %+v", res)
	}
}

func TestComputeAggregate_NullGroupKey(t *testing.T) {
	var rows []result.Row
	for i := 0; i < 5; i++ {
		rows = append(rows, row("dept", nil), row("dept", "eng"))
	}
	spec := AggregateSpec{GroupBy: []string{"dept"}, Metrics: []Metric{{OpCount, ""}}}
	res, _ := computeAggregate(rows, spec, 5)
	nulls := 0
	for _, g := range res.Groups {
		if g.Keys[0].Kind == AggNull {
			nulls++
		}
	}
	if len(res.Groups) != 2 || nulls != 1 {
		t.Fatalf("got %+v", res)
	}
}

func TestComputeAggregate_NaNRendered(t *testing.T) {
	wantAgg(t, singleMetric(t, singleColumnRows("x", math.NaN(), 1.0), Metric{OpSum, "x"}, 1), AggFloat, "NaN")
	wantAgg(t, singleMetric(t, singleColumnRows("x", math.Inf(1), 1.0), Metric{OpSum, "x"}, 1), AggFloat, "+Inf")
}

func TestAggregateResult_ContentSHAStable(t *testing.T) {
	a := []result.Row{row("d", "x", "s", int64(1)), row("d", "y", "s", int64(2)), row("d", "x", "s", int64(3))}
	b := []result.Row{a[2], a[0], a[1]}
	specAvg := AggregateSpec{GroupBy: []string{"d"}, Metrics: []Metric{{OpAvg, "s"}}}
	specMax := AggregateSpec{GroupBy: []string{"d"}, Metrics: []Metric{{OpMax, "s"}}}
	ra, _ := computeAggregate(a, specAvg, 1)
	rb, _ := computeAggregate(b, specAvg, 1)
	rm, _ := computeAggregate(a, specMax, 1)
	if ra.contentSHA(specAvg) != rb.contentSHA(specAvg) {
		t.Fatal("row order changed the SHA")
	}
	if ra.contentSHA(specAvg) == rm.contentSHA(specMax) {
		t.Fatal("different spec gave the same SHA")
	}
}

func TestComputeAggregate_OrderNulls(t *testing.T) {
	rows := []result.Row{row("d", "a", "v", nil), row("d", "b", "v", 2.5), row("d", "c", "v", 1.5)}
	for _, tc := range []struct {
		desc bool
		want string
	}{{false, "cba"}, {true, "abc"}} {
		spec := AggregateSpec{GroupBy: []string{"d"}, Metrics: []Metric{{OpMax, "v"}}, OrderBy: &OrderBy{Key: "max(v)", Desc: tc.desc}}
		res, err := computeAggregate(rows, spec, 1)
		if err != nil {
			t.Fatal(err)
		}
		got := ""
		for _, g := range res.Groups {
			got += g.Keys[0].Text
		}
		if got != tc.want {
			t.Fatalf("desc=%v order = %q, want %q", tc.desc, got, tc.want)
		}
	}
}

func TestComputeAggregate_BoolAvgAndStringKeyOrder(t *testing.T) {
	wantAgg(t, singleMetric(t, singleColumnRows("b", true, false), Metric{OpMax, "b"}, 1), AggBool, "true")
	wantAgg(t, singleMetric(t, singleColumnRows("b", true, false), Metric{OpMin, "b"}, 1), AggBool, "false")
	wantAgg(t, singleMetric(t, singleColumnRows("x", 1.0, 2.0), Metric{OpAvg, "x"}, 1), AggFloat, "1.5")
	wantAgg(t, singleMetric(t, singleColumnRows("x", "1.5", "2.5", "3.5"), Metric{OpAvg, "x"}, 1), AggDecimal, "2.5000000")
	wantAgg(t, singleMetric(t, singleColumnRows("x", int64(1), int64(2)), Metric{OpAvg, "x"}, 1), AggFloat, "1.5")
	wantAgg(t, singleMetric(t, singleColumnRows("x", "9", "10"), Metric{OpMax, "x"}, 1), AggDecimal, "10")
	wantAgg(t, singleMetric(t, singleColumnRows("x", "9", "abc", "10"), Metric{OpMax, "x"}, 1), AggString, "abc")
	wantAgg(t, singleMetric(t, singleColumnRows("x", nil), Metric{OpMax, "x"}, 1), AggNull, "")
}

func TestComputeAggregate_RefusesInvalidSpec(t *testing.T) {
	_, err := computeAggregate(nil, AggregateSpec{}, 1)
	wantInvalid(t, err, "")
}

func TestComputeAggregate_RefusesKBelowOne(t *testing.T) {
	spec := AggregateSpec{Metrics: []Metric{{OpCount, ""}}}
	for _, k := range []int{0, -1, -100} {
		_, err := computeAggregate(singleColumnRows("x", 1), spec, k)
		wantInvalid(t, err, "")
	}
}

func TestComputeAggregate_InvalidUTF8KeysStaySeparate(t *testing.T) {
	var rows []result.Row
	for i := 0; i < 3; i++ {
		rows = append(rows, row("d", []byte{0xff}))
	}
	for i := 0; i < 2; i++ {
		rows = append(rows, row("d", []byte{0xfe}))
	}
	spec := AggregateSpec{GroupBy: []string{"d"}, Metrics: []Metric{{OpCount, ""}}}
	res, err := computeAggregate(rows, spec, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Groups) != 0 || res.Suppressed != 2 {
		t.Fatalf("got groups=%d suppressed=%d, want 0 and 2", len(res.Groups), res.Suppressed)
	}
}

func TestComputeAggregate_CompleteStaysTrueOnTopCut(t *testing.T) {
	spec := AggregateSpec{GroupBy: []string{"d"}, Metrics: []Metric{{OpCount, ""}}, Top: 1}
	res, _ := computeAggregate(append(singleColumnRows("d", "a"), singleColumnRows("d", "b")...), spec, 1)
	if res.Omitted != 1 || !res.Complete {
		t.Fatalf("Omitted=%d Complete=%v, want 1 and true", res.Omitted, res.Complete)
	}
}
