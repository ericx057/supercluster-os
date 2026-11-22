package quality

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestDistributionEmitsValuesOnlyWhenUnredacted(t *testing.T) {
	agg := ColumnAgg{Column: "salary", TotalRows: 1000, HasNumeric: true, Min: 30000, Max: 250000, Quantiles: [3]float64{50000, 80000, 120000}, OutlierCount: 12}

	open := distribution(agg, core.RedactionNone)
	if open.Detail["min"] != 30000 || open.Detail["max"] != 250000 || open.Detail["p50"] != 80000 {
		t.Errorf("unredacted should expose min/max/quantiles: %+v", open.Detail)
	}

	gated := distribution(agg, core.RedactionHash)
	if _, ok := gated.Detail["min"]; ok {
		t.Error("redacted column must NOT emit raw min")
	}
	if _, ok := gated.Detail["max"]; ok {
		t.Error("redacted column must NOT emit raw max")
	}
	if gated.Detail["summarised"] != 1 {
		t.Error("redacted column must be flagged summarised")
	}
	if gated.Detail["outlier_count"] != 12 || gated.Detail["total_rows"] != 1000 {
		t.Errorf("derived stats must survive redaction: %+v", gated.Detail)
	}
}
